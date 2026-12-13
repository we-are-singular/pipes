import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { z } from "zod"
import {
  createPipes,
  NonRetriableError,
  type AnyWorkflowDefinition,
  type PipeClient,
  type PipeRun,
} from "../../../src/index.js"
import { workerWorkflows } from "../http/helpers.js"
import { waitForStatus } from "../runtime/helpers.js"

vi.setConfig({ testTimeout: 60_000 })

/**
 * A way to reach a `PipeClient`. `open()` starts a worker for the given workflows and resolves with the
 * client; the suite never learns which transport it is talking to.
 */
export interface ClientHarness {
  readonly name: string
  open(workflows: readonly AnyWorkflowDefinition<any>[]): Promise<PipeClient>
  close(): Promise<void>
}

/** Resolve with the error a promise rejects with, failing the test when it resolves instead. */
async function rejection(promise: Promise<unknown>): Promise<unknown> {
  return promise.then(
    () => {
      throw new Error("Expected the call to reject, but it resolved.")
    },
    (error: unknown) => error
  )
}

/** True while the run is going: the only time it can be canceled, or refused a retry. */
const running = (run: PipeRun): boolean => run.status === "running"

/** A 2-step workflow where step 1 succeeds and step 2 fails, to verify retry `startAt` semantics. */
function stagedFailingWorkflow(): AnyWorkflowDefinition<any> {
  const pipes = createPipes()
  const staged = pipes.workflow({
    id: "staged",
    state: z.object({ prepared: z.number().int().default(0) }),
    steps: ["prepare", "charge"] as const,
  })
  return staged.build([
    staged.step("prepare", {
      run: ({ next }) =>
        next(draft => {
          draft.prepared += 1
        }),
    }),
    staged.step("charge", {
      run: () => {
        throw new NonRetriableError("Charge failed.", { code: "charge_failed" })
      },
    }),
  ])
}

/**
 * Everything a `PipeClient` must do, stated once and run against every transport: in process, over the
 * Node adapter, and over Fastify. A client is a client, wherever the worker is.
 */
export function defineClientParitySuite(harness: ClientHarness): void {
  describe(`${harness.name}: PipeClient parity`, () => {
    let client: PipeClient

    beforeEach(async () => {
      client = await harness.open([...workerWorkflows(), stagedFailingWorkflow()])
    })

    afterEach(async () => {
      await harness.close()
    })

    it("describes workflows and their run counts", async () => {
      const listed = await client.listWorkflows()

      expect(listed.map(workflow => [workflow.id, workflow.steps])).toEqual([
        ["tally", ["count", "record"]],
        ["gated", ["gate"]],
        ["failing", ["boom"]],
        ["holder", ["hold"]],
        ["staged", ["prepare", "charge"]],
      ])
      expect(listed[0]?.graph.steps.map(step => step.id)).toEqual(["count", "record"])

      const detail = await client.getWorkflow("tally")
      expect(detail).toMatchObject({ id: "tally", version: "1", maxTransitions: 25 })
      expect(detail.counts).toEqual({
        status: { pending: 0, running: 0, waiting: 0, sleeping: 0, completed: 0, failed: 0, canceled: 0 },
        steps: [],
      })
      expect(await client.getWorkflowSummary("tally")).toEqual(detail.counts)

      const unknown = await rejection(client.getWorkflow("unknown"))
      expect(unknown).toMatchObject({ name: "PipeError", code: "workflow_not_found", status: 404 })
    })

    it("triggers a run once per idempotency key and reports what it refuses", async () => {
      const first = await client.trigger("tally", { state: { n: 21 }, externalKey: "order-1", idempotencyKey: "once" })
      expect(first.created).toBe(true)
      expect(first.run).toMatchObject({
        workflowId: "tally",
        status: "pending",
        currentStep: "count",
        externalKey: "order-1",
        retriedFromRunId: null,
        state: { n: 21 },
        transitionSeq: 0,
        error: null,
        waiting: null,
      })

      const replay = await client.trigger("tally", { state: { n: 21 }, externalKey: "order-1", idempotencyKey: "once" })
      expect(replay).toEqual({ run: first.run, created: false })

      // Racing calls with one key still add up to exactly one run.
      const racing = await Promise.all(
        Array.from({ length: 5 }, () => client.trigger("tally", { state: { n: 1 }, idempotencyKey: "twice" }))
      )
      expect(new Set(racing.map(result => result.run.id)).size).toBe(1)
      expect(racing.filter(result => result.created)).toHaveLength(1)

      const unknown = await rejection(client.trigger("unknown", { state: {} }))
      expect(unknown).toMatchObject({
        name: "PipeError",
        code: "workflow_not_found",
        status: 404,
        details: { workflowId: "unknown" },
      })

      const invalid = await rejection(client.trigger("tally", { state: { n: "many" } }))
      expect(invalid).toMatchObject({ name: "PipeError", code: "state_validation_failed", status: 400 })
      expect((invalid as { message: string }).message).toContain("Initial state validation failed")

      const badStep = await rejection(client.trigger("tally", { state: {}, startAt: "nowhere" }))
      expect(badStep).toMatchObject({ name: "PipeError", code: "invalid_request", status: 400 })
      const emptyStep = await rejection(client.trigger("tally", { state: {}, startAt: "" }))
      expect(emptyStep).toMatchObject({ name: "PipeError", code: "invalid_request", status: 400 })

      // The run the first call created is the one that executes.
      const done = await client.waitForRun(first.run.id)
      expect(done).toMatchObject({ status: "completed", state: { n: 42 }, totalTransitions: 2 })
    })

    it("reads a run, its steps, and its history", async () => {
      const { run } = await client.trigger("tally", { state: { n: 3 }, externalKey: "k-1" })
      await client.waitForRun(run.id)

      const fresh = await client.getRun(run.id)
      expect(Object.keys(fresh).sort()).toEqual([
        "createdAt",
        "currentStep",
        "error",
        "externalKey",
        "finishedAt",
        "id",
        "metrics",
        "retriedFromRunId",
        "startedAt",
        "state",
        "status",
        "stepVisits",
        "totalTransitions",
        "transitionSeq",
        "updatedAt",
        "waiting",
        "workflowId",
        "workflowVersion",
      ])
      expect(fresh.finishedAt).toEqual(expect.any(String))

      const steps = await client.listSteps(run.id, { limit: 1 })
      expect(steps.data.map(step => [step.stepId, step.directive, step.status])).toEqual([
        ["count", "next", "succeeded"],
      ])
      expect(steps.pagination.next).toEqual(expect.any(String))
      const rest = await client.listSteps(run.id, { limit: 1, cursor: steps.pagination.next ?? undefined })
      expect(rest.data.map(step => step.stepId)).toEqual(["record"])
      expect(rest.pagination).toEqual({ next: null })

      const history = await client.listHistory(run.id)
      expect(history.data.map(transition => [transition.seq, transition.outcome, transition.toStep])).toEqual([
        [0, "created", "count"],
        [1, "next", "record"],
        [2, "next", null],
      ])
      expect(history.pagination).toEqual({ next: null })

      for (const missing of [client.getRun("missing"), client.listSteps("missing"), client.listHistory("missing")]) {
        expect(await rejection(missing)).toMatchObject({ name: "PipeError", code: "run_not_found", status: 404 })
      }
    })

    it("lists runs newest first with filters and a cursor to follow", async () => {
      const created: string[] = []
      for (const [workflowId, externalKey] of [
        ["tally", "a"],
        ["gated", "b"],
        ["tally", "c"],
      ] as const) {
        created.push((await client.trigger(workflowId, { state: {}, externalKey })).run.id)
        await new Promise(resolve => setTimeout(resolve, 2))
      }
      await client.waitForRun(created[0]!)
      await client.waitForRun(created[2]!)

      const first = await client.listRuns({}, { limit: 2 })
      expect(first.data.map(run => run.id)).toEqual([created[2], created[1]])
      const second = await client.listRuns({}, { limit: 2, cursor: first.pagination.next ?? undefined })
      expect(second.data.map(run => run.id)).toEqual([created[0]])
      expect(second.pagination).toEqual({ next: null })

      expect((await client.listRuns({ workflowId: "tally" })).data.map(run => run.id)).toEqual([created[2], created[0]])
      expect((await client.listRuns({ externalKey: "b" })).data.map(run => run.id)).toEqual([created[1]])
      expect((await client.listRuns({ status: "completed" })).data.map(run => run.id)).toEqual([created[2], created[0]])
      expect((await client.listRuns({ workflowId: "gated", externalKey: "a" })).data).toEqual([])

      const badStatus = await rejection(client.listRuns({ status: "finished" as never }))
      expect(badStatus).toMatchObject({ name: "PipeError", code: "invalid_request", status: 400 })
    })

    it("signals runs, whether or not they have reached the wait yet", async () => {
      // Sent before the run gets near its wait: buffered, and consumed the moment the wait starts.
      const early = (await client.trigger("gated", { state: {} })).run
      const buffered = await client.signal(early.id, "approval", { decision: "early" })
      expect(buffered).toMatchObject({ runId: early.id, name: "approval", delivered: false, duplicate: false })
      expect(await client.waitForRun(early.id)).toMatchObject({ status: "completed", state: { decision: "early" } })

      // Sent to a run that is parked: it is woken by this call.
      const parked = (await client.trigger("gated", { state: {} })).run
      await waitForStatus(client, parked.id, run => run.status === "waiting")
      const delivered = await client.signal(parked.id, "approval", { decision: "late" }, { idempotencyKey: "sign-off" })
      expect(delivered).toMatchObject({
        runId: parked.id,
        name: "approval",
        status: "delivered",
        delivered: true,
        duplicate: false,
      })
      const again = await client.signal(parked.id, "approval", { decision: "late" }, { idempotencyKey: "sign-off" })
      expect(again).toMatchObject({ id: delivered.id, delivered: true, duplicate: true })
      const conflict = await rejection(
        client.signal(parked.id, "approval", { decision: "other" }, { idempotencyKey: "sign-off" })
      )
      expect(conflict).toMatchObject({ name: "PipeError", code: "idempotency_conflict", status: 409 })
      expect(await client.waitForRun(parked.id)).toMatchObject({ status: "completed", state: { decision: "late" } })

      // A finished run cannot be signalled any more, but the key that was used still answers.
      const gone = await rejection(client.signal(parked.id, "approval", { decision: "again" }))
      expect(gone).toMatchObject({
        name: "PipeError",
        code: "run_finished",
        status: 410,
        details: { runId: parked.id, status: "completed" },
      })

      expect(await rejection(client.signal("missing", "approval"))).toMatchObject({
        name: "PipeError",
        code: "run_not_found",
        status: 404,
      })
      // A `goto` to a step the workflow does not have is refused on the spot.
      const pending = (await client.trigger("gated", { state: {} })).run
      expect(await rejection(client.signal(pending.id, "approval", {}, { goto: "nowhere" }))).toMatchObject({
        name: "PipeError",
        code: "invalid_request",
        status: 400,
      })
      expect(await rejection(client.signal(pending.id, "approval", {}, { goto: "" }))).toMatchObject({
        name: "PipeError",
        code: "invalid_request",
        status: 400,
      })
    })

    it("cancels runs and reports one that has already finished", async () => {
      const held = (await client.trigger("holder", { state: {} })).run
      await waitForStatus(client, held.id, running)

      const canceled = await client.cancel(held.id)
      expect(canceled).toMatchObject({ id: held.id, status: "canceled", error: null })
      expect(canceled.finishedAt).toEqual(expect.any(String))
      // Canceling again is not an error and does not move the run.
      expect(await client.cancel(held.id)).toMatchObject({ status: "canceled", finishedAt: canceled.finishedAt })
      await client.waitForRun(held.id)

      const finished = (await client.trigger("tally", { state: {} })).run
      await client.waitForRun(finished.id)
      expect(await rejection(client.cancel(finished.id))).toMatchObject({
        name: "PipeError",
        code: "run_finished",
        status: 409,
      })
      expect(await rejection(client.cancel("missing"))).toMatchObject({
        name: "PipeError",
        code: "run_not_found",
        status: 404,
      })
    })

    it("retries a failed or canceled run as a new run linked to the old one", async () => {
      const failed = (await client.trigger("failing", { state: { n: 1 }, externalKey: "order-9" })).run
      expect(await client.waitForRun(failed.id)).toMatchObject({
        status: "failed",
        currentStep: "boom",
        error: { code: "payment_declined", stepId: "boom", retryable: false },
      })

      const retried = await client.retry(failed.id, { patch: { n: 5 }, note: "card fixed" })
      expect(retried).toMatchObject({
        status: "pending",
        retriedFromRunId: failed.id,
        currentStep: "boom",
        externalKey: "order-9",
        state: { n: 5 },
      })
      expect(retried.id).not.toBe(failed.id)
      expect((await client.listHistory(retried.id)).data[0]?.note).toBe("card fixed")
      // The original is history now: untouched by the retry.
      expect(await client.getRun(failed.id)).toMatchObject({ status: "failed", retriedFromRunId: null })

      // A run still going cannot be retried. `holder` runs until it is canceled, so it is still going for
      // sure, unlike the retried run above, which fails again as soon as a worker picks it up.
      const held = (await client.trigger("holder", { state: {} })).run
      await waitForStatus(client, held.id, running)
      expect(await rejection(client.retry(held.id))).toMatchObject({
        name: "PipeError",
        code: "run_not_retryable",
        status: 409,
      })
      await client.cancel(held.id)
      expect(await rejection(client.retry(failed.id, { patch: { n: "many" } }))).toMatchObject({
        name: "PipeError",
        code: "state_validation_failed",
        status: 400,
      })
      expect(await rejection(client.retry("missing"))).toMatchObject({
        name: "PipeError",
        code: "run_not_found",
        status: 404,
      })
    })

    it("retries a multi-step failed run at currentStep when startAt is omitted, steps[0] on null, or a named step", async () => {
      const failed = (await client.trigger("staged", { state: {} })).run
      expect(await client.waitForRun(failed.id)).toMatchObject({
        status: "failed",
        currentStep: "charge",
        state: { prepared: 1 },
        error: { code: "charge_failed", stepId: "charge", retryable: false },
      })

      // Omitted startAt resumes at the failed step (`source.currentStep`), without re-running step 1.
      const resumed = await client.retry(failed.id)
      expect(resumed).toMatchObject({
        status: "pending",
        retriedFromRunId: failed.id,
        currentStep: "charge",
        state: { prepared: 1 },
      })
      expect(await client.waitForRun(resumed.id)).toMatchObject({
        status: "failed",
        currentStep: "charge",
        state: { prepared: 1 },
      })
      expect((await client.listSteps(resumed.id)).data.map(step => step.stepId)).toEqual(["charge"])

      // Explicit `startAt: null` restarts from `steps[0]`.
      const restarted = await client.retry(failed.id, { startAt: null })
      expect(restarted).toMatchObject({
        status: "pending",
        retriedFromRunId: failed.id,
        currentStep: "prepare",
        state: { prepared: 1 },
      })
      expect(await client.waitForRun(restarted.id)).toMatchObject({
        status: "failed",
        currentStep: "charge",
        state: { prepared: 2 },
      })
      expect((await client.listSteps(restarted.id)).data.map(step => step.stepId)).toEqual(["prepare", "charge"])

      // Explicit named step starts at that step.
      const explicit = await client.retry(failed.id, { startAt: "prepare" })
      expect(explicit).toMatchObject({
        status: "pending",
        retriedFromRunId: failed.id,
        currentStep: "prepare",
        state: { prepared: 1 },
      })
      expect(await client.waitForRun(explicit.id)).toMatchObject({
        status: "failed",
        currentStep: "charge",
        state: { prepared: 2 },
      })
      expect((await client.listSteps(explicit.id)).data.map(step => step.stepId)).toEqual(["prepare", "charge"])

      // Invalid startAt values are rejected.
      expect(await rejection(client.retry(failed.id, { startAt: "" }))).toMatchObject({
        name: "PipeError",
        code: "invalid_request",
        status: 400,
      })
      expect(await rejection(client.retry(failed.id, { startAt: "nowhere" }))).toMatchObject({
        name: "PipeError",
        code: "invalid_request",
        status: 400,
      })
    })

    it("waits for a run to end, and gives up on one that does not", async () => {
      const { run } = await client.trigger("tally", { state: { n: 1 } })
      const done = await client.waitForRun(run.id, { pollIntervalMs: 10 })
      expect(done).toMatchObject({ id: run.id, status: "completed", state: { n: 2 } })
      // Already finished: answered on the first poll without waiting for `pollIntervalMs`.
      const immediateStart = Date.now()
      expect(await client.waitForRun(run.id, { timeoutMs: 1_000, pollIntervalMs: 10_000 })).toMatchObject({
        status: "completed",
      })
      expect(Date.now() - immediateStart).toBeLessThan(1_000)

      const held = (await client.trigger("holder", { state: {} })).run
      await waitForStatus(client, held.id, running)
      expect(await rejection(client.waitForRun(held.id, { timeoutMs: 50, pollIntervalMs: 10 }))).toMatchObject({
        name: "PipeError",
        code: "run_wait_timeout",
        details: { runId: held.id, timeoutMs: 50, status: "running" },
      })
      expect(await rejection(client.waitForRun("missing", { timeoutMs: 5_000 }))).toMatchObject({
        name: "PipeError",
        code: "run_not_found",
        status: 404,
      })
      await client.cancel(held.id)
    })

    it("waits for a custom until predicate and times out when it is not satisfied", async () => {
      const { run } = await client.trigger("gated", { state: {} })
      const waiting = await client.waitForRun(run.id, {
        until: candidate => candidate.status === "waiting",
        pollIntervalMs: 10,
      })
      expect(waiting).toMatchObject({ id: run.id, status: "waiting", waiting: { signal: "approval", stepId: "gate" } })

      // Already satisfies `until`: answered on the first poll without waiting for `pollIntervalMs`.
      const immediateStart = Date.now()
      expect(
        await client.waitForRun(run.id, {
          until: candidate => candidate.status === "waiting",
          timeoutMs: 1_000,
          pollIntervalMs: 10_000,
        })
      ).toMatchObject({ id: run.id, status: "waiting" })
      expect(Date.now() - immediateStart).toBeLessThan(1_000)

      // Predicate never satisfied before deadline: rejects with `run_wait_timeout` reporting status and step.
      const timedOut = await rejection(
        client.waitForRun(run.id, {
          until: candidate => candidate.status === "completed",
          timeoutMs: 60,
          pollIntervalMs: 10,
        })
      )
      expect(timedOut).toMatchObject({
        name: "PipeError",
        code: "run_wait_timeout",
        message: `Run "${run.id}" did not satisfy the condition within 60ms (status "waiting", step "gate").`,
        details: { runId: run.id, timeoutMs: 60, status: "waiting", currentStep: "gate" },
      })

      await client.signal(run.id, "approval", { decision: "ok" })
      expect(await client.waitForRun(run.id)).toMatchObject({ status: "completed", state: { decision: "ok" } })
    })
  })
}
