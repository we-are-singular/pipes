import { afterEach, describe, expect, it, vi } from "vitest"
import { z } from "zod"
import { defineWorkflow, PipeApi, PipeClient, PipeServer } from "../../../src/index.js"
import { createPipeClient } from "../../../src/runtime/client.js"
import type { RunEngine } from "../../../src/runtime/engine/index.js"
import { MemoryPipeStore } from "../../../src/runtime/stores/memory.js"
import { CounterState, deferred, expectPipeError, waitForStatus } from "./helpers.js"

vi.setConfig({ testTimeout: 30_000 })

describe("runtime/PipeClient", () => {
  let server: PipeServer<any, any> | null = null

  afterEach(async () => {
    await server?.stop()
    server = null
  })

  async function startServer(): Promise<PipeServer<any, any>> {
    server = new PipeServer({
      logger: { level: "silent" },
      workflows: [
        defineWorkflow({
          id: "tally",
          state: CounterState,
          steps: ({ step }) => [
            step("count", {
              run: ({ externalKey, next }) => next({ trace: [externalKey ?? "anonymous"] }),
            }),
            step("record", {
              run: ({ next }) =>
                next(draft => {
                  draft.n += 1
                }),
            }),
          ],
        }),
        // A second workflow whose first step only ends when the test says so, to hold a run in `running`.
        defineWorkflow({
          id: "held",
          state: CounterState,
          steps: ({ step }) => [
            step("block", {
              run: ({ next }) => next({ n: 1 }),
            }),
          ],
        }),
      ],
    })
    await server.start()
    return server
  }

  it("lists workflows with their graph and reports run counts by status and by step", async () => {
    const gate = deferred()
    server = new PipeServer({
      logger: { level: "silent" },
      workflows: [
        defineWorkflow({
          id: "tally",
          state: CounterState,
          steps: ({ step }) => [
            step("count", { run: ({ next }) => next() }),
            step("record", { run: ({ next }) => next() }),
          ],
        }),
        // A workflow whose step ends only when the test says so, which holds its run in `running`.
        defineWorkflow({
          id: "held",
          state: CounterState,
          steps: ({ step }) => [
            step("block", {
              run: async ({ next }) => {
                await gate.promise
                return next()
              },
            }),
          ],
        }),
      ],
    })
    await server.start()
    for (let i = 0; i < 2; i += 1) {
      await server.client.waitForRun((await server.client.trigger("tally", { state: {} })).run.id)
    }
    const active = (await server.client.trigger("held", { state: {} })).run.id
    await waitForStatus(server.client, active, run => run.status === "running")

    const listed = await server.client.listWorkflows()

    expect(listed.map(workflow => [workflow.id, workflow.version, workflow.steps])).toEqual([
      ["tally", "1", ["count", "record"]],
      ["held", "1", ["block"]],
    ])
    expect(listed[0]?.graph).toEqual({
      id: "tally",
      version: "1",
      maxTransitions: 25,
      steps: [
        { id: "count", index: 0 },
        { id: "record", index: 1 },
      ],
      edges: [{ from: "count", to: "record", kind: "next" }],
    })

    // Finished runs count by status only; the active run is also counted on the step it sits on.
    expect(await server.client.getWorkflowSummary("tally")).toEqual({
      status: { pending: 0, running: 0, waiting: 0, sleeping: 0, completed: 2, failed: 0, canceled: 0 },
      steps: [],
    })
    expect(await server.client.getWorkflowSummary("held")).toEqual({
      status: { pending: 0, running: 1, waiting: 0, sleeping: 0, completed: 0, failed: 0, canceled: 0 },
      steps: [{ step: "block", count: 1 }],
    })
    expect((await server.client.getWorkflow("held")).counts).toEqual(await server.client.getWorkflowSummary("held"))

    await expect((server.client as PipeClient).getWorkflow("unknown")).rejects.toMatchObject({
      code: "workflow_not_found",
      status: 404,
    })
    await expect((server.client as PipeClient).getWorkflowSummary("unknown")).rejects.toMatchObject({
      code: "workflow_not_found",
    })

    gate.resolve()
    expect((await server.client.waitForRun(active)).status).toBe("completed")
  })

  it("returns the original run when the same idempotency key is replayed, even under concurrency", async () => {
    server = await startServer()

    const results = await Promise.all(
      Array.from({ length: 6 }, () => server!.client.trigger("tally", { state: {}, idempotencyKey: "order-42" }))
    )

    expect(new Set(results.map(result => result.run.id)).size).toBe(1)
    expect(results.filter(result => result.created)).toHaveLength(1)
    const runs = await server.client.listRuns({ workflowId: "tally" })
    expect(runs.data).toHaveLength(1)
    expect("entityKey" in runs.data[0]!).toBe(false)
    expect("idempotencyHash" in runs.data[0]!).toBe(false)
    // The key is scoped to one workflow.
    const other = await server.client.trigger("held", { state: {}, idempotencyKey: "order-42" })
    expect(other.created).toBe(true)
  })

  it("rejects trigger idempotency replays with different state, startAt, or externalKey, while ignoring key order", async () => {
    const ShapeState = z.object({
      a: z.number().default(1),
      b: z.number().default(2),
      meta: z.object({ x: z.string(), y: z.string() }).optional(),
    })
    server = new PipeServer({
      logger: { level: "silent" },
      workflows: [
        defineWorkflow({
          id: "shaped",
          state: ShapeState,
          steps: ({ step }) => [
            // Mutates state and advances step so we also verify replays compare against original trigger input.
            step("first", { run: ({ next }) => next({ a: 999 }) }),
            step("second", { run: ({ next }) => next() }),
          ],
        }),
      ],
    })
    await server.start()

    const first = await server.client.trigger("shaped", {
      state: { a: 1, b: 2, meta: { x: "one", y: "two" } },
      externalKey: "ext-1",
      startAt: "first",
      idempotencyKey: "shape-key",
    })
    expect(first.created).toBe(true)
    // Wait until the run completes and mutates state to { a: 999 } at step "second".
    const done = await server.client.waitForRun(first.run.id)
    expect(done.state.a).toBe(999)

    // Same payload with reversed object key order (top-level and nested) must replay cleanly without 409.
    const replay = await server.client.trigger("shaped", {
      state: { meta: { y: "two", x: "one" }, b: 2, a: 1 },
      externalKey: "ext-1",
      idempotencyKey: "shape-key",
    })
    expect(replay.created).toBe(false)
    expect(replay.run.id).toBe(first.run.id)

    // Different initial state, startAt, or externalKey under the same idempotencyKey must throw 409.
    const diffState = await server.client
      .trigger("shaped", {
        state: { a: 2, b: 2, meta: { x: "one", y: "two" } },
        externalKey: "ext-1",
        startAt: "first",
        idempotencyKey: "shape-key",
      })
      .catch((error: unknown) => error)
    const diffStart = await server.client
      .trigger("shaped", {
        state: { a: 1, b: 2, meta: { x: "one", y: "two" } },
        externalKey: "ext-1",
        startAt: "second",
        idempotencyKey: "shape-key",
      })
      .catch((error: unknown) => error)
    const diffExternal = await server.client
      .trigger("shaped", {
        state: { a: 1, b: 2, meta: { x: "one", y: "two" } },
        externalKey: "ext-2",
        startAt: "first",
        idempotencyKey: "shape-key",
      })
      .catch((error: unknown) => error)

    expectPipeError(diffState, "idempotency_conflict", 409)
    expectPipeError(diffStart, "idempotency_conflict", 409)
    expectPipeError(diffExternal, "idempotency_conflict", 409)
  })

  it("rejects conflicting concurrent triggers sharing one idempotencyKey and creates only one run", async () => {
    server = await startServer()

    const results = await Promise.allSettled([
      server.client.trigger("tally", { state: { n: 1 }, idempotencyKey: "race-conflict" }),
      server.client.trigger("tally", { state: { n: 2 }, idempotencyKey: "race-conflict" }),
    ])

    const fulfilled = results.filter(r => r.status === "fulfilled")
    const rejected = results.filter(r => r.status === "rejected")
    expect(fulfilled).toHaveLength(1)
    expect(rejected).toHaveLength(1)
    expectPipeError(rejected[0]!.reason, "idempotency_conflict", 409)
    expect((await server.client.listRuns({ workflowId: "tally" })).data).toHaveLength(1)
  })

  it("marks signal delivered when the run parks during the 200ms wake window so immediate replays report delivered: true", async () => {
    const wf = defineWorkflow({
      id: "wake-window",
      state: CounterState,
      steps: ({ step }) => [step("gate", { run: () => {} })],
    })
    const store = new MemoryPipeStore({ namespace: "default" })
    await store.migrate()

    let runSeq = 0
    let sendAttempts = 0
    const engine: RunEngine = {
      async createRun() {
        runSeq += 1
        return { id: `run-${runSeq}` }
      },
      async cancelRun() {},
      async sendSignal({ signal }) {
        sendAttempts += 1
        const runId = signal.split(":")[0]!
        if (sendAttempts === 1) {
          // Run parks AFTER client.signal() read the initial non-waiting record, inside the wake window.
          await store.commitTransition({
            runId,
            seq: 1,
            transition: {
              seq: 1,
              stepKey: "step:gate:v1:a1:w0:i1:e0",
              fromStep: "gate",
              toStep: "gate",
              fromStatus: "running",
              toStatus: "waiting",
              outcome: "wait",
              visit: 1,
              attempt: 1,
              patches: null,
              note: null,
              metrics: null,
              createdAt: "2026-01-01T00:00:01.000Z",
            },
            run: {
              status: "waiting",
              currentStep: "gate",
              state: { n: 0, trace: [] },
              waiting: {
                signal: "approval",
                stepId: "gate",
                waitKey: "wait:gate:v1:w1",
                requestedAt: "2026-01-01T00:00:01.000Z",
                expiresAt: null,
              },
              error: null,
              metrics: { durationMs: 0, stepCount: 0, counters: {} },
              totalTransitions: 1,
              stepVisits: { gate: 1 },
            },
            updatedAt: "2026-01-01T00:00:01.000Z",
            finishedAt: null,
          })
          return []
        }
        return [runId]
      },
    }

    const client = createPipeClient({ store, workflows: [wf], engine })
    const { run } = await client.trigger("wake-window", { state: {} })
    // Run is still `pending` (`waiting: null`) when client.signal() starts, then parks before attempt 2 wakes it.
    const first = await client.signal(run.id, "approval", { b: 2, a: 1 }, { idempotencyKey: "wake-1" })
    const replay = await client.signal(run.id, "approval", { a: 1, b: 2 }, { idempotencyKey: "wake-1" })

    expect(sendAttempts).toBe(2)
    expect(first).toMatchObject({ status: "delivered", delivered: true, duplicate: false })
    expect(replay).toEqual({ ...first, duplicate: true })
    // The waitKey was also recorded on the buffered signal row.
    const consumed = await store.consumeSignal({
      runId: run.id,
      signalName: "approval",
      waitKey: "wait:gate:v1:w1",
      at: "2026-01-01T00:00:02.000Z",
    })
    expect(consumed?.id).toBe(first.id)
  })

  it("starts at a chosen step and rejects a step the workflow does not have", async () => {
    server = await startServer()

    const { run } = await server.client.trigger("tally", { state: {}, startAt: "record" })

    const done = await server.client.waitForRun(run.id)
    expect(done.state).toEqual({ n: 1, trace: [] })
    expect(done.stepVisits).toEqual({ record: 1 })

    const failure = await (server.client as PipeClient)
      .trigger("tally", { state: {}, startAt: "nonexistent" })
      .catch((error: unknown) => error)
    expectPipeError(failure, "invalid_request", 400)
  })

  it("refuses to trigger with a state that fails the workflow's schema, or for an unknown workflow", async () => {
    server = await startServer()

    const invalid = await (server.client as PipeClient)
      .trigger("held", { state: { n: "many" } })
      .catch((error: unknown) => error)
    expectPipeError(invalid, "state_validation_failed")

    const unknown = await (server.client as PipeClient).trigger("nope", { state: {} }).catch((error: unknown) => error)
    expectPipeError(unknown, "workflow_not_found", 404)
    // Nothing was created on the engine side either: the list stays empty.
    expect((await server.client.listRuns()).data).toHaveLength(0)
  })

  it("reports a missing run the same way from every read", async () => {
    server = await startServer()

    for (const read of [
      () => server!.client.getRun("missing"),
      () => server!.client.listSteps("missing"),
      () => server!.client.listHistory("missing"),
      () => server!.client.cancel("missing"),
      () => server!.client.signal("missing", "approval"),
      () => server!.client.retry("missing"),
    ]) {
      await expect(read()).rejects.toMatchObject({ code: "run_not_found", status: 404 })
    }
    // Waiting on a run that does not exist fails at once instead of polling until the timeout.
    await expect(server.client.waitForRun("missing", { timeoutMs: 5_000 })).rejects.toMatchObject({
      code: "run_not_found",
      status: 404,
    })
  })

  it("pages runs newest first without gaps or repeats and filters by workflow, status, step, and key", async () => {
    server = await startServer()
    // Runs created in distinct milliseconds are listed in exact creation order, newest first.
    const created: string[] = []
    for (const externalKey of ["e1", "e2", "e3", "e4", "e5", "h1"]) {
      const workflowId = externalKey === "h1" ? "held" : "tally"
      created.push((await server.client.trigger(workflowId, { state: {}, externalKey })).run.id)
      await new Promise(resolve => setTimeout(resolve, 2))
    }
    for (const runId of created) await server.client.waitForRun(runId)

    // Two at a time, following the cursor to the end.
    const seen: string[] = []
    let page = await server.client.listRuns({}, { limit: 2 })
    seen.push(...page.data.map(run => run.id))
    while (page.pagination.next !== null) {
      page = await server.client.listRuns({}, { limit: 2, cursor: page.pagination.next })
      seen.push(...page.data.map(run => run.id))
    }
    expect(seen).toHaveLength(6)
    expect(new Set(seen).size).toBe(6)
    expect(seen).toEqual(created.toReversed())

    expect((await server.client.listRuns({ workflowId: "held" })).data.map(run => run.id)).toEqual([created[5]])
    expect((await server.client.listRuns({ status: "completed" })).data).toHaveLength(6)
    expect((await server.client.listRuns({ status: "pending" })).data).toHaveLength(0)
    // A finished run stays on the step that finished it, so `step` finds it there.
    expect((await server.client.listRuns({ step: "record" })).data).toHaveLength(5)
    expect((await server.client.listRuns({ step: "count" })).data).toHaveLength(0)
    expect((await server.client.listRuns({ externalKey: "e3" })).data.map(run => run.externalKey)).toEqual(["e3"])
    expect((await server.client.listRuns({ workflowId: "held", externalKey: "e3" })).data).toEqual([])
    const badStatus = await server.client.listRuns({ status: "finished" as never }).catch((error: unknown) => error)
    expectPipeError(badStatus, "invalid_request", 400)
  })

  it("refuses a second run for an external key while the first one exists", async () => {
    server = new PipeServer({
      uniqueExternalKey: true,
      logger: { level: "silent" },
      workflows: [
        defineWorkflow({
          id: "single",
          state: CounterState,
          steps: ({ step }) => [step("only", { run: ({ next }) => next() })],
        }),
      ],
    })
    await server.start()

    const first = await server.client.trigger("single", { state: {}, externalKey: "invoice-7" })
    await server.client.waitForRun(first.run.id)

    const again = await server.client
      .trigger("single", { state: {}, externalKey: "invoice-7" })
      .catch((error: unknown) => error)

    // The key stays taken for the whole history of the workflow, finished runs included.
    expectPipeError(again, "duplicate_external_key", 409)
    expect((await server.client.listRuns()).data).toHaveLength(1)
    // A different key is a different run.
    expect((await server.client.trigger("single", { state: {}, externalKey: "invoice-8" })).created).toBe(true)
  })

  it("gives up waiting on a run that does not finish in time and says what state it was in", async () => {
    server = await startServer()
    const { run } = await server.client.trigger("tally", { state: {} })
    await server.client.waitForRun(run.id)

    const alreadyDone = await server.client.waitForRun(run.id, { timeoutMs: 0 })
    expect(alreadyDone.status).toBe("completed")

    const stuck = await server.client.trigger("tally", { state: {} })
    const failure = await server.client.waitForRun(stuck.run.id, { timeoutMs: 0 }).catch((error: unknown) => error)
    expect(failure).toMatchObject({ code: "run_wait_timeout", details: { runId: stuck.run.id, status: "pending" } })
  })

  it("rejects duplicate workflow IDs and excessive transition budgets in PipeClient.open, PipeApi.open, and createPipeClient", async () => {
    const duplicate = defineWorkflow({
      id: "dup-wf",
      state: CounterState,
      steps: ({ step }) => [step("only", { run: ({ next }) => next() })],
    })
    const unaffordable = defineWorkflow({
      id: "too-many-transitions",
      state: CounterState,
      maxTransitions: 900,
      steps: ({ step }) => [step("only", { run: ({ next }) => next() })],
    })

    const openDupClient = await PipeClient.open({
      workflows: [duplicate, duplicate],
      logger: { level: "silent" },
    }).catch((error: unknown) => error)
    expectPipeError(openDupClient, "invalid_config")

    const openBudgetClient = await PipeClient.open({
      workflows: [unaffordable],
      logger: { level: "silent" },
    }).catch((error: unknown) => error)
    expectPipeError(openBudgetClient, "invalid_config")

    const openDupApi = await PipeApi.open({
      workflows: [duplicate, duplicate],
      allowUnauthenticated: true,
      logger: { level: "silent" },
    }).catch((error: unknown) => error)
    expectPipeError(openDupApi, "invalid_config")

    const openBudgetApi = await PipeApi.open({
      workflows: [unaffordable],
      allowUnauthenticated: true,
      logger: { level: "silent" },
    }).catch((error: unknown) => error)
    expectPipeError(openBudgetApi, "invalid_config")

    const store = new MemoryPipeStore({ namespace: "default" })
    const engine: RunEngine = {
      async createRun() {
        return { id: "run-1" }
      },
      async cancelRun() {},
      async sendSignal() {
        return []
      },
    }
    expect(() => createPipeClient({ store, workflows: [duplicate, duplicate], engine })).toThrow(
      expect.objectContaining({ code: "invalid_config" })
    )
    expect(() => createPipeClient({ store, workflows: [unaffordable], engine })).toThrow(
      expect.objectContaining({ code: "invalid_config" })
    )
  })
})
