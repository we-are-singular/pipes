import { afterAll, beforeAll, describe, expect, it, vi } from "vitest"
import { z } from "zod"
import { defineWorkflow, NonRetriableError, PipeApi, PipeClient, type PipeServer } from "../../../src/index.js"
import { createPipeClient } from "../../../src/runtime/client.js"
import type { RunEngine } from "../../../src/runtime/engine/index.js"
import { MemoryPipeStore } from "../../../src/runtime/stores/memory.js"
import {
  CounterState,
  deferred,
  expectPipeError,
  startPipeServer,
  tempSqliteFile,
  waitForStatus,
  withPipeServer,
} from "./helpers.js"

vi.setConfig({ testTimeout: 30_000 })

describe("runtime/PipeClient", () => {
  describe("shared default server", () => {
    let server: PipeServer<any, any>
    const holdGate = deferred()

    beforeAll(async () => {
      server = await startPipeServer({
        workflows: [
          defineWorkflow({
            id: "tally",
            state: CounterState,
            steps: ({ step }) => [
              step("count", {
                pipe: ({ externalKey, next }) => next({ trace: [externalKey ?? "anonymous"] }),
              }),
              step("record", {
                pipe: ({ next }) =>
                  next(draft => {
                    draft.n += 1
                  }),
              }),
            ],
          }),
          // Holds a run in `running` when triggered with externalKey "hold-for-counts"; otherwise completes at once.
          defineWorkflow({
            id: "held",
            state: CounterState,
            steps: ({ step }) => [
              step("block", {
                run: async ({ externalKey }) => {
                  if (externalKey === "hold-for-counts") await holdGate.promise
                },
                pipe: ({ next }) => next({ n: 1 }),
              }),
            ],
          }),
        ],
      })
    })

    afterAll(async () => {
      await server.stop()
    })

    const waitDone = (runId: string) => server.client.waitForRun(runId, { pollIntervalMs: 10 })

    it("refuses to trigger with a state that fails the workflow's schema, or for an unknown workflow", async () => {
      const invalid = await (server.client as PipeClient)
        .trigger("held", { state: { n: "many" } })
        .catch((error: unknown) => error)
      expectPipeError(invalid, "state_validation_failed")

      const unknown = await (server.client as PipeClient)
        .trigger("nope", { state: {} })
        .catch((error: unknown) => error)
      expectPipeError(unknown, "workflow_not_found", 404)
      // Nothing was created on the engine side either: the list stays empty.
      expect((await server.client.listRuns()).data).toHaveLength(0)
    })

    it("lists workflows with their graph and reports run counts by status and by step", async () => {
      for (let i = 0; i < 2; i += 1) {
        await waitDone((await server.client.trigger("tally", { state: {} })).run.id)
      }
      const active = (await server.client.trigger("held", { state: {}, externalKey: "hold-for-counts" })).run.id
      await waitForStatus(server.client, active, run => run.status === "running")

      const listed = await server.client.listWorkflows()

      expect(listed.map(workflow => [workflow.id, workflow.version, workflow.steps])).toEqual([
        ["tally", "1", ["count", "record"]],
        ["held", "1", ["block"]],
      ])
      expect(listed[0]?.graph).toEqual({
        id: "tally",
        version: "1",
        overlap: "allow",
        maxTransitions: 25,
        steps: [
          { id: "count", index: 0 },
          { id: "record", index: 1 },
        ],
        edges: [{ from: "count", to: "record", kind: "next" }],
      })

      // Finished runs count by status only; the active run is also counted on the step it sits on.
      expect(await server.client.getWorkflowSummary("tally")).toEqual({
        status: { pending: 0, running: 0, waiting: 0, sleeping: 0, completed: 2, stopped: 0, failed: 0, canceled: 0 },
        steps: [],
      })
      expect(await server.client.getWorkflowSummary("held")).toEqual({
        status: { pending: 0, running: 1, waiting: 0, sleeping: 0, completed: 0, stopped: 0, failed: 0, canceled: 0 },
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

      holdGate.resolve()
      expect((await waitDone(active)).status).toBe("completed")
    })

    it("returns the original run when the same idempotency key is replayed, even under concurrency", async () => {
      const results = await Promise.all(
        Array.from({ length: 6 }, () =>
          server.client.trigger("tally", { state: {}, externalKey: "idem-race", idempotencyKey: "order-42" })
        )
      )

      expect(new Set(results.map(result => result.run.id)).size).toBe(1)
      expect(results.filter(result => result.created)).toHaveLength(1)
      const runs = await server.client.listRuns({ workflowId: "tally", externalKey: "idem-race" })
      expect(runs.data).toHaveLength(1)
      expect("entityKey" in runs.data[0]!).toBe(false)
      expect("idempotencyHash" in runs.data[0]!).toBe(false)
      // The key is scoped to one workflow.
      const other = await server.client.trigger("held", { state: {}, idempotencyKey: "order-42" })
      expect(other.created).toBe(true)
    })

    it("rejects conflicting concurrent triggers sharing one idempotencyKey and creates only one run", async () => {
      const before = (await server.client.listRuns({ workflowId: "tally" })).data.length

      const results = await Promise.allSettled([
        server.client.trigger("tally", { state: { n: 1 }, idempotencyKey: "race-conflict" }),
        server.client.trigger("tally", { state: { n: 2 }, idempotencyKey: "race-conflict" }),
      ])

      const fulfilled = results.filter(r => r.status === "fulfilled")
      const rejected = results.filter(r => r.status === "rejected")
      expect(fulfilled).toHaveLength(1)
      expect(rejected).toHaveLength(1)
      expectPipeError(rejected[0]!.reason, "idempotency_conflict", 409)
      expect((await server.client.listRuns({ workflowId: "tally" })).data).toHaveLength(before + 1)
    })

    it("starts at a chosen step and rejects a step the workflow does not have", async () => {
      const { run } = await server.client.trigger("tally", { state: {}, startAt: "record" })

      const done = await waitDone(run.id)
      expect(done.state).toEqual({ n: 1, trace: [] })
      expect(done.stepVisits).toEqual({ record: 1 })

      const failure = await (server.client as PipeClient)
        .trigger("tally", { state: {}, startAt: "nonexistent" })
        .catch((error: unknown) => error)
      expectPipeError(failure, "invalid_request", 400)
    })

    it("reports a missing run the same way from every read", async () => {
      for (const read of [
        () => server.client.getRun("missing"),
        () => server.client.listSteps("missing"),
        () => server.client.listHistory("missing"),
        () => server.client.cancel("missing"),
        () => server.client.signal("missing", "approval"),
        () => server.client.retry("missing"),
      ]) {
        await expect(read()).rejects.toMatchObject({ code: "run_not_found", status: 404 })
      }
      // Waiting on a run that does not exist fails at once instead of polling until the timeout.
      await expect(server.client.waitForRun("missing", { timeoutMs: 5_000 })).rejects.toMatchObject({
        code: "run_not_found",
        status: 404,
      })
    })

    it("gives up waiting on a run that does not finish in time and says what state it was in", async () => {
      const { run } = await server.client.trigger("tally", { state: {} })
      await waitDone(run.id)

      const alreadyDone = await server.client.waitForRun(run.id, { timeoutMs: 0 })
      expect(alreadyDone.status).toBe("completed")

      const stuck = await server.client.trigger("tally", { state: {} })
      const failure = await server.client.waitForRun(stuck.run.id, { timeoutMs: 0 }).catch((error: unknown) => error)
      expect(failure).toMatchObject({ code: "run_wait_timeout", details: { runId: stuck.run.id, status: "pending" } })
    })
  })

  describe("pagination and typed trigger validation", () => {
    let server: PipeServer<any, any>

    beforeAll(async () => {
      const ShapeState = z.object({
        a: z.number().default(1),
        b: z.number().default(2),
        meta: z.object({ x: z.string(), y: z.string() }).optional(),
      })

      server = await startPipeServer({
        workflows: [
          defineWorkflow({
            id: "tally",
            state: CounterState,
            steps: ({ step }) => [
              step("count", {
                pipe: ({ externalKey, next }) => next({ trace: [externalKey ?? "anonymous"] }),
              }),
              step("record", {
                pipe: ({ next }) =>
                  next(draft => {
                    draft.n += 1
                  }),
              }),
            ],
          }),
          defineWorkflow({
            id: "held",
            state: CounterState,
            steps: ({ step }) => [step("block", { pipe: ({ next }) => next({ n: 1 }) })],
          }),
          defineWorkflow({
            id: "shaped",
            state: ShapeState,
            steps: ({ step }) => [
              // Mutates state and advances step so we also verify replays compare against original trigger input.
              step("first", { pipe: ({ next }) => next({ a: 999 }) }),
              step("second", { pipe: ({ next }) => next() }),
            ],
          }),
          defineWorkflow({
            id: "input-wf",
            state: CounterState,
            steps: ({ step }) => [
              step("first", {
                input: z.object({ userId: z.string(), meta: z.object({ a: z.number(), b: z.number() }).optional() }),
                output: z.object({ greeted: z.string() }),
                run: ({ input }) => ({ greeted: `hi ${input.userId}` }),
              }),
              step("second", {
                input: z.object({ greeted: z.string() }),
                output: z.object({ done: z.string() }),
                run: ({ input }) => ({ done: `${input.greeted}!` }),
              }),
            ],
          }),
          defineWorkflow({
            id: "optional-wf",
            state: CounterState,
            steps: ({ step }) => [step("only", { run: () => ({ ok: true }) })],
          }),
        ],
      })
    })

    afterAll(async () => {
      await server.stop()
    })

    const waitDone = (runId: string) => server.client.waitForRun(runId, { pollIntervalMs: 10 })

    it("pages runs newest first without gaps or repeats and filters by workflow, status, step, and key", async () => {
      // Runs created in distinct milliseconds are listed in exact creation order, newest first.
      const created: string[] = []
      for (const externalKey of ["e1", "e2", "e3", "e4", "e5", "h1"]) {
        const workflowId = externalKey === "h1" ? "held" : "tally"
        created.push((await server.client.trigger(workflowId, { state: {}, externalKey })).run.id)
        await new Promise(resolve => setTimeout(resolve, 2))
      }
      await Promise.all(created.map(runId => waitDone(runId)))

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

    it("rejects trigger idempotency replays with different state, startAt, or externalKey, while ignoring key order", async () => {
      const first = await server.client.trigger("shaped", {
        state: { a: 1, b: 2, meta: { x: "one", y: "two" } },
        externalKey: "ext-1",
        startAt: "first",
        idempotencyKey: "shape-key",
      })
      expect(first.created).toBe(true)
      // Wait until the run completes and mutates state to { a: 999 } at step "second".
      const done = await waitDone(first.run.id)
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

    it("eagerly validates trigger input (400 step_input_missing / step_input_invalid) and checks input in idempotency hashing", async () => {
      // 1-arg trigger works when state defaults and steps[0] requires no input.
      const oneArg = await server.client.trigger("optional-wf")
      expect((await waitDone(oneArg.run.id)).output).toEqual({ ok: true })

      const rawClient = server.client as unknown as PipeClient
      // Missing required input fails eagerly with 400 step_input_missing.
      const missing = await rawClient.trigger("input-wf", { state: {} }).catch((error: unknown) => error)
      expectPipeError(missing, "step_input_missing", 400)

      // Schema-invalid input fails eagerly with 400 step_input_invalid.
      const invalid = await rawClient.trigger("input-wf", { input: { userId: 42 } }).catch((error: unknown) => error)
      expectPipeError(invalid, "step_input_invalid", 400)

      // Non-JSON input also fails eagerly with 400 step_input_invalid.
      const nonJson = await rawClient
        .trigger("input-wf", { input: { userId: "u1", meta: new Date() } })
        .catch((error: unknown) => error)
      expectPipeError(nonJson, "step_input_invalid", 400)

      // Missing input for explicit `startAt: "second"` also fails eagerly with 400 step_input_missing.
      const missingStartAt = await rawClient.trigger("input-wf", { startAt: "second" }).catch((error: unknown) => error)
      expectPipeError(missingStartAt, "step_input_missing", 400)

      // Nothing was persisted for any of the rejected triggers.
      expect((await server.client.listRuns({ workflowId: "input-wf" })).data).toHaveLength(0)

      // Valid trigger with idempotencyKey persists input and checks input on replay.
      const first = await server.client.trigger("input-wf", {
        input: { userId: "alice", meta: { a: 1, b: 2 } },
        idempotencyKey: "idem-input-1",
      })
      expect(first.created).toBe(true)
      expect(first.run.input).toEqual({ userId: "alice", meta: { a: 1, b: 2 } })

      // Reordered keys in input replay cleanly without 409.
      const replay = await server.client.trigger("input-wf", {
        input: { meta: { b: 2, a: 1 }, userId: "alice" },
        idempotencyKey: "idem-input-1",
      })
      expect(replay.created).toBe(false)
      expect(replay.run.id).toBe(first.run.id)

      // Different input under the same idempotencyKey throws 409 idempotency_conflict.
      const diffInput = await server.client
        .trigger("input-wf", {
          input: { userId: "bob", meta: { a: 1, b: 2 } },
          idempotencyKey: "idem-input-1",
        })
        .catch((error: unknown) => error)
      expectPipeError(diffInput, "idempotency_conflict", 409)

      const completed = await waitDone(first.run.id)
      expect(completed).toMatchObject({
        status: "completed",
        input: { userId: "alice", meta: { a: 1, b: 2 } },
        output: { done: "hi alice!" },
      })
    })
  })

  describe.concurrent("isolated config and store-level client checks", () => {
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

    it("enforces workflow overlap: 'reject' end-to-end, blocking active overlaps and permitting re-trigger after completion or cancel", async () => {
      await withPipeServer(
        {
          workflows: [
            defineWorkflow({
              id: "gated-active",
              state: CounterState,
              overlap: "reject",
              steps: ({ step }) => [
                step("gate", {
                  pipe: ({ waitFor, signalName, next }) => (signalName === undefined ? waitFor("go") : next({ n: 1 })),
                }),
              ],
            }),
            defineWorkflow({
              id: "other-active",
              state: CounterState,
              overlap: "reject",
              steps: ({ step }) => [step("only", { pipe: ({ next }) => next() })],
            }),
          ],
        },
        async server => {
          const first = await server.client.trigger("gated-active", { externalKey: "entity-1" })
          await waitForStatus(server.client, first.run.id, run => run.status === "waiting")

          // Overlapping active run on the same workflow + externalKey fails with 409 external_key_conflict.
          const conflict = await server.client
            .trigger("gated-active", { externalKey: "entity-1" })
            .catch((error: unknown) => error)
          expectPipeError(conflict, "external_key_conflict", 409)

          // Different workflow with the same externalKey is permitted concurrently.
          const otherWf = await server.client.trigger("other-active", { externalKey: "entity-1" })
          expect((await server.client.waitForRun(otherWf.run.id, { pollIntervalMs: 10 })).status).toBe("completed")

          // A different key on the same workflow is permitted concurrently.
          const otherKey = await server.client.trigger("gated-active", { externalKey: "entity-2" })
          expect(otherKey.created).toBe(true)
          await waitForStatus(server.client, otherKey.run.id, run => run.status === "waiting")
          await server.client.cancel(otherKey.run.id)

          // Once the first run completes, a new run with the same externalKey succeeds.
          await server.client.signal(first.run.id, "go")
          expect((await server.client.waitForRun(first.run.id, { pollIntervalMs: 10 })).status).toBe("completed")

          const second = await server.client.trigger("gated-active", { externalKey: "entity-1" })
          expect(second.created).toBe(true)
          expect(second.run.id).not.toBe(first.run.id)
          await waitForStatus(server.client, second.run.id, run => run.status === "waiting")

          // Canceling also frees the active externalKey.
          await server.client.cancel(second.run.id)
          const third = await server.client.trigger("gated-active", { externalKey: "entity-1" })
          expect(third.created).toBe(true)
          await server.client.signal(third.run.id, "go")
          expect((await server.client.waitForRun(third.run.id, { pollIntervalMs: 10 })).status).toBe("completed")
        }
      )
    })

    it("coexists overlap: 'reject', 'queue', and 'allow' workflows on one PipeServer & SQLite DB, with Zod-normalized key, guards, and retry re-evaluation", async () => {
      const dbPath = tempSqliteFile()
      const EntityState = z.object({ entity: z.string(), attempt: z.number().default(0) })

      let queueInFlight = 0
      let queuePeak = 0

      let allowInFlight = 0
      let allowPeak = 0
      const bothAllowEntered = deferred()
      const releaseAllow = deferred()

      const wfReject = defineWorkflow({
        id: "wf-reject",
        state: z.object({ mode: z.enum(["wait", "fail"]).default("wait") }),
        steps: ({ step }) => [
          step("gate", {
            input: z.object({
              email: z.string().transform(raw => raw.trim().toLowerCase()),
            }),
            run: ({ input, state }) => {
              if (state.mode === "fail") throw new NonRetriableError("Forced failure.", { code: "forced_fail" })
              return { email: input.email }
            },
            pipe: ({ waitFor, signalName, done }) => (signalName === undefined ? waitFor("go") : done()),
          }),
        ],
        key: ({ input }) => input.email,
      })

      const wfQueue = defineWorkflow({
        id: "wf-queue",
        state: EntityState,
        key: ({ state }) => state.entity,
        overlap: "queue",
        steps: ({ step }) => [
          step("work", {
            run: async () => {
              queueInFlight += 1
              queuePeak = Math.max(queuePeak, queueInFlight)
              await new Promise(resolve => setTimeout(resolve, 45))
              queueInFlight -= 1
            },
          }),
        ],
      })

      const wfAllow = defineWorkflow({
        id: "wf-allow",
        state: EntityState,
        key: ({ state }) => state.entity,
        overlap: "allow",
        steps: ({ step }) => [
          step("parallel", {
            run: async () => {
              allowInFlight += 1
              allowPeak = Math.max(allowPeak, allowInFlight)
              if (allowInFlight === 2) bothAllowEntered.resolve()
              await releaseAllow.promise
              allowInFlight -= 1
            },
          }),
        ],
      })

      const wfStateReject = defineWorkflow({
        id: "wf-state-reject",
        state: z.object({ account: z.string(), shouldFail: z.boolean().default(false) }),
        key: ({ state }) => state.account,
        steps: ({ step }) => [
          step("check", {
            run: ({ state }) => {
              if (state.shouldFail) throw new NonRetriableError("Account blocked.", { code: "account_blocked" })
            },
            pipe: ({ waitFor, signalName, done }) => (signalName === undefined ? waitFor("go") : done()),
          }),
        ],
      })

      await withPipeServer(
        {
          database: { sqlite: dbPath },
          workflows: [wfReject, wfQueue, wfAllow, wfStateReject],
          worker: { concurrency: 6 },
        },
        async server => {
          const { client } = server

          // WorkflowInfo.overlap and WorkflowGraph.overlap reflect all three policies.
          const listed = await client.listWorkflows()
          expect(listed.map(w => [w.id, w.overlap, w.graph.overlap])).toEqual([
            ["wf-reject", "reject", "reject"],
            ["wf-queue", "queue", "queue"],
            ["wf-allow", "allow", "allow"],
            ["wf-state-reject", "reject", "reject"],
          ])

          // 1) overlap: "reject" with Zod-normalized email ("ADA@ACME.IO" collides with "ada@acme.io") + re-trigger after complete/cancel/fail.
          const first = await client.trigger("wf-reject", { input: { email: "ada@acme.io" } })
          expect(first.run.externalKey).toBe("ada@acme.io")
          await waitForStatus(client, first.run.id, r => r.status === "waiting")

          expectPipeError(
            await client.trigger("wf-reject", { input: { email: "  ADA@ACME.IO  " } }).catch((err: unknown) => err),
            "external_key_conflict",
            409
          )

          // Explicit externalKey rejected when workflow.key is defined; empty key "" rejected cleanly.
          expectPipeError(
            await client
              .trigger("wf-reject", { input: { email: "other@acme.io" }, externalKey: "manual" })
              .catch((err: unknown) => err),
            "invalid_request",
            400
          )
          expectPipeError(
            await client.trigger("wf-reject", { input: { email: "   " } }).catch((err: unknown) => err),
            "invalid_request",
            400
          )

          // Complete -> re-trigger permitted
          await client.signal(first.run.id, "go", {})
          expect((await client.waitForRun(first.run.id, { pollIntervalMs: 10 })).status).toBe("completed")

          const afterComplete = await client.trigger("wf-reject", { input: { email: "ADA@ACME.IO" } })
          await waitForStatus(client, afterComplete.run.id, r => r.status === "waiting")

          // Cancel -> re-trigger permitted
          await client.cancel(afterComplete.run.id)
          const failedRun = await client.trigger("wf-reject", {
            input: { email: "ada@acme.io" },
            state: { mode: "fail" },
          })
          expect((await client.waitForRun(failedRun.run.id, { pollIntervalMs: 10 })).status).toBe("failed")

          // Fail -> re-trigger permitted
          const afterFail = await client.trigger("wf-reject", { input: { email: "ada@acme.io" } })
          await waitForStatus(client, afterFail.run.id, r => r.status === "waiting")
          await client.signal(afterFail.run.id, "go", {})
          expect((await client.waitForRun(afterFail.run.id, { pollIntervalMs: 10 })).status).toBe("completed")

          // 2) overlap: "queue" serializes overlapping runs via pipes_entity_locks without 409.
          const queuedRuns = await Promise.all([
            client.trigger("wf-queue", { state: { entity: "acct-1" } }),
            client.trigger("wf-queue", { state: { entity: "acct-1" } }),
            client.trigger("wf-queue", { state: { entity: "acct-1" } }),
          ])
          expect(queuedRuns.every(r => r.run.externalKey === "acct-1")).toBe(true)
          await Promise.all(queuedRuns.map(({ run }) => client.waitForRun(run.id, { pollIntervalMs: 10 })))
          expect(queuePeak).toBe(1)

          // 3) overlap: "allow" runs overlapping triggers for the same key concurrently without 409 or lock serialization.
          const allowA = await client.trigger("wf-allow", { state: { entity: "acct-1" } })
          const allowB = await client.trigger("wf-allow", { state: { entity: "acct-1" } })
          expect(allowA.run.externalKey).toBe("acct-1")
          expect(allowB.run.externalKey).toBe("acct-1")
          await bothAllowEntered.promise
          expect(allowPeak).toBe(2)
          releaseAllow.resolve()
          await Promise.all([
            client.waitForRun(allowA.run.id, { pollIntervalMs: 10 }),
            client.waitForRun(allowB.run.id, { pollIntervalMs: 10 }),
          ])

          // 4) retry(runId, { patch }) re-evaluates workflow.key({ input, state }) and enforces overlap: "reject".
          const failedAcct = await client.trigger("wf-state-reject", {
            state: { account: "acct-old", shouldFail: true },
          })
          expect((await client.waitForRun(failedAcct.run.id, { pollIntervalMs: 10 })).status).toBe("failed")

          const activeTarget = await client.trigger("wf-state-reject", { state: { account: "acct-busy" } })
          await waitForStatus(client, activeTarget.run.id, r => r.status === "waiting")

          // Patching state to a key with an active run rejects with 409 external_key_conflict.
          expectPipeError(
            await client
              .retry(failedAcct.run.id, { patch: { account: "acct-busy", shouldFail: false } })
              .catch((err: unknown) => err),
            "external_key_conflict",
            409
          )

          // Patching state to a free key succeeds with the newly derived externalKey.
          const retriedFree = await client.retry(failedAcct.run.id, {
            patch: { account: "acct-free", shouldFail: false },
          })
          expect(retriedFree.externalKey).toBe("acct-free")
          await waitForStatus(client, retriedFree.id, r => r.status === "waiting")
          await Promise.all([client.signal(activeTarget.run.id, "go", {}), client.signal(retriedFree.id, "go", {})])
          await Promise.all([
            client.waitForRun(activeTarget.run.id, { pollIntervalMs: 10 }),
            client.waitForRun(retriedFree.id, { pollIntervalMs: 10 }),
          ])
        }
      )
    })

    it("rejects duplicate workflow IDs and excessive transition budgets in PipeClient.open, PipeApi.open, and createPipeClient", async () => {
      const duplicate = defineWorkflow({
        id: "dup-wf",
        state: CounterState,
        steps: ({ step }) => [step("only", { pipe: ({ next }) => next() })],
      })
      const unaffordable = defineWorkflow({
        id: "too-many-transitions",
        state: CounterState,
        maxTransitions: 900,
        steps: ({ step }) => [step("only", { pipe: ({ next }) => next() })],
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
})
