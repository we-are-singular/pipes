import { afterAll, beforeAll, describe, expect, it, vi } from "vitest"
import { z } from "zod"
import {
  defineWorkflow,
  NonRetriableError,
  type AnyWorkflowDefinition,
  type PipeClient,
  type PipeRun,
  type StepAttemptRecord,
} from "../../../src/index.js"
import {
  createWaitResumeWorkflow,
  delayedDirectivesWorkflow,
  typedRetryWorkflow,
  workerWorkflows,
} from "../http/helpers.js"
import { waitForStatus } from "../runtime/helpers.js"

vi.setConfig({ testTimeout: 60_000 })

/** Assert a `StepAttemptRecord` carries clean user `output` with zero internal `DurableStepOutcome` leakage. */
function expectCleanStepAttempt(step: StepAttemptRecord): void {
  expect("outcome" in step).toBe(false)
  if (step.output !== null && typeof step.output === "object") {
    expect(step.output).not.toHaveProperty("kind")
    expect(step.output).not.toHaveProperty("phase")
    expect(step.output).not.toHaveProperty("patches")
    expect(step.output).not.toHaveProperty("directive")
  }
}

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
  return defineWorkflow({
    id: "staged",
    state: z.object({ prepared: z.number().int().default(0) }),
    steps: ({ step }) => [
      step("prepare", {
        pipe: ({ next }) =>
          next(draft => {
            draft.prepared += 1
          }),
      }),
      step("charge", {
        run: () => {
          throw new NonRetriableError("Charge failed.", { code: "charge_failed" })
        },
      }),
    ],
  })
}

/** Workflow accepting either omitted (`undefined`) or explicit `null` input to verify idempotency distinction. */
function nullableInputWorkflow(): AnyWorkflowDefinition<any> {
  return defineWorkflow({
    id: "nullable-input",
    state: z.object({ tag: z.string().default("none") }),
    steps: ({ step }) => [
      step("echo", {
        input: z.string().nullable().optional(),
        run: ({ input }) => ({ received: input === undefined ? "omitted" : input === null ? "null" : input }),
      }),
    ],
  })
}

/** Workflow deriving `externalKey` via `key()` (default `overlap: "reject"`) to verify guard, conflict, and retry re-evaluation. */
function keyedOverlapWorkflow(): AnyWorkflowDefinition<any> {
  return defineWorkflow({
    id: "keyed-reject",
    state: z.object({ done: z.boolean().default(false) }),
    steps: ({ step }) => [
      step("gate", {
        input: z.object({
          email: z.string().transform(raw => raw.trim().toLowerCase()),
          failNow: z.boolean().default(false),
        }),
        run: ({ input }) => {
          if (input.failNow) throw new NonRetriableError("Forced failure.", { code: "forced_failure" })
          return { normalized: input.email }
        },
        pipe: ({ waitFor, signalName, done }) => (signalName === undefined ? waitFor("release") : done({ done: true })),
      }),
    ],
    key: ({ input }) => input.email,
  })
}

/**
 * Everything a `PipeClient` must do, stated once and run against every transport: in process, over the
 * Node adapter, Fastify, Express, and Hono. A client is a client, wherever the worker is.
 */
export function defineClientParitySuite(harness: ClientHarness): void {
  describe(`${harness.name}: PipeClient parity`, () => {
    let client: PipeClient
    let waitResume: ReturnType<typeof createWaitResumeWorkflow>

    beforeAll(async () => {
      waitResume = createWaitResumeWorkflow()
      client = await harness.open([
        ...workerWorkflows(),
        stagedFailingWorkflow(),
        typedRetryWorkflow(),
        waitResume.workflow,
        delayedDirectivesWorkflow(),
        nullableInputWorkflow(),
        keyedOverlapWorkflow(),
      ])
    })

    afterAll(async () => {
      await harness.close()
    })

    const waitDone = (runId: string) => client.waitForRun(runId, { pollIntervalMs: 10 })

    it("describes workflows, metadata, and their run counts", async () => {
      const listed = await client.listWorkflows()

      expect(listed.map(workflow => [workflow.id, workflow.steps, workflow.overlap])).toEqual([
        ["tally", ["count", "record"], "allow"],
        ["gated", ["gate"], "allow"],
        ["failing", ["boom"], "allow"],
        ["holder", ["hold"], "allow"],
        ["staged", ["prepare", "charge"], "allow"],
        ["typed-retry", ["prepare", "charge", "ship"], "allow"],
        ["wait-resume", ["review"], "allow"],
        ["delayed-flow", ["retryStep", "hopStep", "skippedStep", "finishStep"], "allow"],
        ["nullable-input", ["echo"], "allow"],
        ["keyed-reject", ["gate"], "reject"],
      ])
      expect(listed[0]?.meta).toEqual({ category: "math", owner: "billing" })
      expect(listed[0]?.graph.overlap).toBe("allow")
      expect(listed[0]?.graph.steps.map(step => [step.id, step.meta])).toEqual([
        ["count", { kind: "compute" }],
        ["record", { kind: "sink" }],
      ])

      const detail = await client.getWorkflow("tally")
      expect(detail).toMatchObject({
        id: "tally",
        version: "1",
        overlap: "allow",
        maxTransitions: 25,
        meta: { category: "math", owner: "billing" },
      })
      expect(detail.graph.overlap).toBe("allow")
      expect((await client.getWorkflow("keyed-reject")).overlap).toBe("reject")
      expect(detail.graph.steps.map(step => [step.id, step.meta])).toEqual([
        ["count", { kind: "compute" }],
        ["record", { kind: "sink" }],
      ])
      expect(detail.counts).toEqual({
        status: { pending: 0, running: 0, waiting: 0, sleeping: 0, completed: 0, stopped: 0, failed: 0, canceled: 0 },
        steps: [],
      })
      expect(await client.getWorkflowSummary("tally")).toEqual(detail.counts)

      const unknown = await rejection(client.getWorkflow("unknown"))
      expect(unknown).toMatchObject({ name: "PipeError", code: "workflow_not_found", status: 404 })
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
      await waitDone(created[0]!)
      await waitDone(created[2]!)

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

      await client.cancel(created[1]!)
    })

    it("triggers a run once per idempotency key and reports what it refuses", async () => {
      // Optional state defaults to `{}` when the schema permits it.
      const defaulted = await client.trigger("tally")
      expect(defaulted.created).toBe(true)
      expect(defaulted.run.state).toEqual({ n: 0 })
      expect(defaulted.run.input).toBeNull()
      expect(defaulted.run.output).toBeNull()

      const first = await client.trigger("tally", { state: { n: 21 }, externalKey: "order-1", idempotencyKey: "once" })
      expect(first.created).toBe(true)
      expect(first.run).toMatchObject({
        workflowId: "tally",
        status: "pending",
        currentStep: "count",
        externalKey: "order-1",
        retriedFromRunId: null,
        state: { n: 21 },
        input: null,
        output: null,
        transitionSeq: 0,
        error: null,
        waiting: null,
      })

      const replay = await client.trigger("tally", { state: { n: 21 }, externalKey: "order-1", idempotencyKey: "once" })
      expect(replay.created).toBe(false)
      expect(replay.run).toMatchObject({
        id: first.run.id,
        workflowId: "tally",
        externalKey: "order-1",
      })

      // Racing calls with one key still add up to exactly one run.
      const racing = await Promise.all(
        Array.from({ length: 5 }, () => client.trigger("tally", { state: { n: 1 }, idempotencyKey: "twice" }))
      )
      expect(new Set(racing.map(result => result.run.id)).size).toBe(1)
      expect(racing.filter(result => result.created)).toHaveLength(1)

      // Differing `input` under the same idempotency key conflicts with 409.
      const withInput = await client.trigger("typed-retry", {
        input: { orderId: "idem-1", amount: 2 },
        idempotencyKey: "typed-idem",
      })
      expect(withInput.created).toBe(true)
      const sameInputReplay = await client.trigger("typed-retry", {
        input: { orderId: "idem-1", amount: 2 },
        idempotencyKey: "typed-idem",
      })
      expect(sameInputReplay.created).toBe(false)
      expect(sameInputReplay.run).toMatchObject({
        id: withInput.run.id,
        workflowId: "typed-retry",
        input: { orderId: "idem-1", amount: 2 },
      })
      const diffInputConflict = await rejection(
        client.trigger("typed-retry", {
          input: { orderId: "idem-2", amount: 2 },
          idempotencyKey: "typed-idem",
        })
      )
      expect(diffInputConflict).toMatchObject({ name: "PipeError", code: "idempotency_conflict", status: 409 })

      // Eager input validation on trigger.
      const missingInput = await rejection(client.trigger("typed-retry", {}))
      expect(missingInput).toMatchObject({ name: "PipeError", code: "step_input_missing", status: 400 })
      const invalidInput = await rejection(client.trigger("typed-retry", { input: { orderId: "", amount: -1 } }))
      expect(invalidInput).toMatchObject({ name: "PipeError", code: "step_input_invalid", status: 400 })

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

      // Transport parity on malformed state, empty keys, schema-less input, and omitted vs null input idempotency.
      expect(await rejection(client.trigger("tally", { state: null as never }))).toMatchObject({
        name: "PipeError",
        code: "invalid_request",
        status: 400,
      })
      expect(await rejection(client.trigger("tally", { state: [] as never }))).toMatchObject({
        name: "PipeError",
        code: "invalid_request",
        status: 400,
      })
      expect(await rejection(client.trigger("tally", { idempotencyKey: "" }))).toMatchObject({
        name: "PipeError",
        code: "invalid_request",
        status: 400,
      })
      expect(await rejection(client.trigger("tally", { externalKey: "" }))).toMatchObject({
        name: "PipeError",
        code: "invalid_request",
        status: 400,
      })
      expect(await rejection(client.trigger("tally", { input: null }))).toMatchObject({
        name: "PipeError",
        code: "step_input_invalid",
        status: 400,
      })
      const omittedInput = await client.trigger("nullable-input", { idempotencyKey: "omitted-vs-null" })
      expect(omittedInput.created).toBe(true)
      expect(
        await rejection(client.trigger("nullable-input", { input: null, idempotencyKey: "omitted-vs-null" }))
      ).toMatchObject({
        name: "PipeError",
        code: "idempotency_conflict",
        status: 409,
      })
      await waitDone(omittedInput.run.id)

      // The run the first call created is the one that executes.
      const done = await waitDone(first.run.id)
      expect(done).toMatchObject({
        status: "completed",
        state: { n: 42 },
        input: null,
        output: { recorded: 42 },
        totalTransitions: 2,
      })
    })

    it("reads a run, its steps, and its history", async () => {
      const { run } = await client.trigger("tally", { state: { n: 3 }, externalKey: "k-1" })
      await waitDone(run.id)

      const fresh = await client.getRun(run.id)
      expect(Object.keys(fresh).sort()).toEqual([
        "createdAt",
        "currentStep",
        "error",
        "externalKey",
        "finishedAt",
        "id",
        "input",
        "metrics",
        "output",
        "retriedFromRunId",
        "scheduleId",
        "startedAt",
        "state",
        "status",
        "stepVisits",
        "stopAfter",
        "totalTransitions",
        "transitionSeq",
        "updatedAt",
        "waiting",
        "workflowId",
        "workflowVersion",
      ])
      expect(fresh.input).toBeNull()
      expect(fresh.output).toEqual({ recorded: 6 })
      expect(fresh.finishedAt).toEqual(expect.any(String))

      const steps = await client.listSteps(run.id, { limit: 1 })
      expect(steps.data.map(step => [step.stepId, step.directive, step.status, step.input, step.output])).toEqual([
        ["count", "next", "succeeded", null, { doubled: 6 }],
      ])
      expectCleanStepAttempt(steps.data[0]!)
      expect(steps.pagination.next).toEqual(expect.any(String))
      const rest = await client.listSteps(run.id, { limit: 1, cursor: steps.pagination.next ?? undefined })
      expect(rest.data.map(step => [step.stepId, step.directive, step.status, step.input, step.output])).toEqual([
        ["record", "next", "succeeded", { doubled: 6 }, { recorded: 6 }],
      ])
      expectCleanStepAttempt(rest.data[0]!)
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

    it("signals runs, whether or not they have reached the wait yet", async () => {
      // Sent before the run gets near its wait: buffered, and consumed the moment the wait starts.
      const early = (await client.trigger("gated", { state: {} })).run
      const buffered = await client.signal(early.id, "approval", { decision: "early" })
      expect(buffered).toMatchObject({ runId: early.id, name: "approval", delivered: false, duplicate: false })
      expect(await waitDone(early.id)).toMatchObject({ status: "completed", state: { decision: "early" } })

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
      expect(await waitDone(parked.id)).toMatchObject({ status: "completed", state: { decision: "late" } })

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
      expect(await rejection(client.signal(pending.id, "approval", {}, { idempotencyKey: "" }))).toMatchObject({
        name: "PipeError",
        code: "invalid_request",
        status: 400,
      })
      await client.cancel(pending.id)
    })

    it("cancels runs and reports one that has already finished", async () => {
      const held = (await client.trigger("holder", { state: {} })).run
      await waitForStatus(client, held.id, running)

      const canceled = await client.cancel(held.id)
      expect(canceled).toMatchObject({ id: held.id, status: "canceled", error: null })
      expect(canceled.finishedAt).toEqual(expect.any(String))
      // Canceling again is not an error and does not move the run.
      expect(await client.cancel(held.id)).toMatchObject({ status: "canceled", finishedAt: canceled.finishedAt })
      await waitDone(held.id)

      const finished = (await client.trigger("tally", { state: {} })).run
      await waitDone(finished.id)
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
      expect(await waitDone(failed.id)).toMatchObject({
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
      expect(await rejection(client.retry(failed.id, { patch: [] as never }))).toMatchObject({
        name: "PipeError",
        code: "invalid_request",
        status: 400,
      })
      expect(await rejection(client.retry(failed.id, { patch: null as never }))).toMatchObject({
        name: "PipeError",
        code: "invalid_request",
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
      expect(await waitDone(failed.id)).toMatchObject({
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
      expect(await waitDone(resumed.id)).toMatchObject({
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
      expect(await waitDone(restarted.id)).toMatchObject({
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
      expect(await waitDone(explicit.id)).toMatchObject({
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
      expect(await waitDone(run.id)).toMatchObject({ status: "completed", state: { decision: "ok" } })
    })

    it("commits fail() atomic patch with preserved attempt output and supports typed retry input replay/override", async () => {
      const triggered = await client.trigger("typed-retry", { input: { orderId: "o1", amount: 5 } })
      expect(triggered.run).toMatchObject({
        workflowId: "typed-retry",
        input: { orderId: "o1", amount: 5 },
        output: null,
        state: { seen: [], shouldFailCharge: true },
      })

      const failed = await waitDone(triggered.run.id)
      expect(failed).toMatchObject({
        status: "failed",
        currentStep: "charge",
        input: { orderId: "o1", amount: 5 },
        output: null,
        state: {
          seen: ["prepare:inv-o1:500", "failed:tx-inv-o1"],
          shouldFailCharge: true,
        },
        error: {
          code: "card_declined",
          message: "Card declined.",
          stepId: "charge",
          retryable: false,
        },
      })

      // listRuns carries UI-ready input and output fields.
      const listed = await client.listRuns({ workflowId: "typed-retry" })
      expect(listed.data.find(r => r.id === failed.id)).toMatchObject({
        id: failed.id,
        input: { orderId: "o1", amount: 5 },
        output: null,
      })

      // Step attempts preserve clean input & output (including run() output on fail()) with zero internal outcome leak.
      const steps = await client.listSteps(failed.id)
      expect(
        steps.data.map(step => [step.stepId, step.status, step.directive, step.input, step.output, step.errorCode])
      ).toEqual([
        ["prepare", "succeeded", "next", { orderId: "o1", amount: 5 }, { invoiceId: "inv-o1", cents: 500 }, null],
        [
          "charge",
          "failed",
          "fail",
          { invoiceId: "inv-o1", cents: 500 },
          { txId: "tx-inv-o1", cents: 500 },
          "card_declined",
        ],
      ])
      for (const step of steps.data) {
        expectCleanStepAttempt(step)
      }

      const history = await client.listHistory(failed.id)
      expect(history.data.find(t => t.outcome === "fail")).toMatchObject({
        outcome: "fail",
        fromStep: "charge",
        toStatus: "failed",
        note: "declined by issuer",
      })

      // Omitted startAt replays target step's ("charge") last recorded input.
      const replayed = await client.retry(failed.id, { patch: { shouldFailCharge: false } })
      expect(replayed).toMatchObject({
        currentStep: "charge",
        input: { invoiceId: "inv-o1", cents: 500 },
        output: null,
      })
      const replayedDone = await waitDone(replayed.id)
      expect(replayedDone).toMatchObject({
        status: "completed",
        input: { invoiceId: "inv-o1", cents: 500 },
        output: { tracking: "trk-tx-inv-o1" },
      })

      // Explicit `input` override replaces the target step's input.
      const overridden = await client.retry(failed.id, {
        startAt: "charge",
        input: { invoiceId: "inv-custom", cents: 900 },
        patch: { shouldFailCharge: false },
      })
      expect(overridden).toMatchObject({
        currentStep: "charge",
        input: { invoiceId: "inv-custom", cents: 900 },
      })
      const overriddenDone = await waitDone(overridden.id)
      expect(overriddenDone).toMatchObject({
        status: "completed",
        output: { tracking: "trk-tx-inv-custom" },
      })

      // Explicit `startAt: null` replays originalRun.input at steps[0].
      const restarted = await client.retry(failed.id, {
        startAt: null,
        patch: { shouldFailCharge: false },
      })
      expect(restarted).toMatchObject({
        currentStep: "prepare",
        input: { orderId: "o1", amount: 5 },
      })
      const restartedDone = await waitDone(restarted.id)
      expect(restartedDone).toMatchObject({
        status: "completed",
        output: { tracking: "trk-tx-inv-o1" },
      })

      // Eager validation on retry: step that never ran and requires input -> 400 step_input_missing.
      const missingRetryInput = await rejection(client.retry(failed.id, { startAt: "ship" }))
      expect(missingRetryInput).toMatchObject({ name: "PipeError", code: "step_input_missing", status: 400 })

      // Invalid explicit input on retry -> 400 step_input_invalid.
      const invalidRetryInput = await rejection(
        client.retry(failed.id, { startAt: "charge", input: { invoiceId: "", cents: -5 } })
      )
      expect(invalidRetryInput).toMatchObject({ name: "PipeError", code: "step_input_invalid", status: 400 })
    })

    it("resumes waitFor() directly into pipe() on signal without re-executing run()", async () => {
      const { run } = await client.trigger("wait-resume", { input: { item: "doc-1" } })

      const waiting = await client.waitForRun(run.id, {
        until: candidate => candidate.status === "waiting",
        pollIntervalMs: 10,
      })
      expect(waiting).toMatchObject({
        status: "waiting",
        input: { item: "doc-1" },
        output: null,
        state: { note: "waiting:checked:doc-1" },
      })
      expect(waitResume.counts(run.id)).toEqual({ run: 1, pipe: 1 })

      await client.signal(run.id, "approve", { by: "alice" })
      const completed = await waitDone(run.id)
      expect(completed).toMatchObject({
        status: "completed",
        input: { item: "doc-1" },
        output: { computed: "checked:doc-1" },
        state: { note: "done:checked:doc-1", resolvedBy: "alice" },
      })
      expect(waitResume.counts(run.id)).toEqual({ run: 1, pipe: 2 })

      const steps = await client.listSteps(run.id)
      expect(steps.data).toHaveLength(2)
      expect(steps.data.map(step => [step.stepId, step.waitEpoch, step.status, step.directive])).toEqual([
        ["review", 0, "waiting", "wait"],
        ["review", 1, "succeeded", "done"],
      ])
      for (const step of steps.data) {
        expect(step.input).toEqual({ item: "doc-1" })
        expect(step.output).toEqual({ computed: "checked:doc-1" })
        expectCleanStepAttempt(step)
      }
    })

    it("advances cleanly across delayed retry, next, and goto directives with delayMs > 0", async () => {
      const { run } = await client.trigger("delayed-flow", { input: { tag: "go" } })

      const completed = await waitDone(run.id)
      expect(completed).toMatchObject({
        status: "completed",
        input: { tag: "go" },
        output: { final: "ok:go-r2#2" },
        state: {
          trace: ["retry:1", "next:go-r2", "goto:go-r2#2", "done:ok:go-r2#2"],
        },
      })

      const steps = await client.listSteps(run.id)
      expect(
        steps.data.map(step => [step.stepId, step.attempt, step.status, step.directive, step.input, step.output])
      ).toEqual([
        ["retryStep", 1, "succeeded", "retry", { tag: "go" }, { tag: "go", attempt: 1 }],
        ["retryStep", 2, "succeeded", "next", { tag: "go-r2" }, { tag: "go-r2", attempt: 2 }],
        ["hopStep", 1, "succeeded", "goto", { tag: "go-r2", attempt: 2 }, { jumpedFrom: "go-r2#2" }],
        ["finishStep", 1, "succeeded", "done", { summary: "go-r2#2" }, { final: "ok:go-r2#2" }],
      ])
      for (const step of steps.data) {
        expectCleanStepAttempt(step)
      }
    })

    it("enforces workflow key() externalKey guard, empty key rejection, overlap: 'reject', and retry() key re-evaluation", async () => {
      // Explicit externalKey on trigger() is rejected when workflow.key is defined.
      const explicitKeyErr = await rejection(
        client.trigger("keyed-reject", { input: { email: "ada@acme.io" }, externalKey: "manual-key" })
      )
      expect(explicitKeyErr).toMatchObject({ name: "PipeError", code: "invalid_request", status: 400 })

      // Returning "" from workflow.key() rejects cleanly with 400 invalid_request.
      const emptyKeyErr = await rejection(client.trigger("keyed-reject", { input: { email: "   " } }))
      expect(emptyKeyErr).toMatchObject({ name: "PipeError", code: "invalid_request", status: 400 })

      // Zod-normalized email derives externalKey and rejects overlapping active triggers with 409 external_key_conflict.
      const active = await client.trigger("keyed-reject", { input: { email: "  ada@acme.io " } })
      expect(active.run.externalKey).toBe("ada@acme.io")
      await client.waitForRun(active.run.id, { until: run => run.status === "waiting", pollIntervalMs: 10 })

      const conflict = await rejection(client.trigger("keyed-reject", { input: { email: "ADA@ACME.IO" } }))
      expect(conflict).toMatchObject({ name: "PipeError", code: "external_key_conflict", status: 409 })

      // retry() re-evaluates workflow.key({ input, state }) and enforces overlap: "reject".
      const failed = await client.trigger("keyed-reject", { input: { email: "retry-user@acme.io", failNow: true } })
      expect((await waitDone(failed.run.id)).status).toBe("failed")

      const blocker = await client.trigger("keyed-reject", { input: { email: "retry-user@acme.io" } })
      await client.waitForRun(blocker.run.id, { until: run => run.status === "waiting", pollIntervalMs: 10 })

      const retryConflict = await rejection(client.retry(failed.run.id))
      expect(retryConflict).toMatchObject({ name: "PipeError", code: "external_key_conflict", status: 409 })

      // Retrying with a different input re-evaluates key() to a non-conflicting key and succeeds.
      const retriedOther = await client.retry(failed.run.id, {
        input: { email: "REASSIGNED@ACME.IO", failNow: false },
      })
      expect(retriedOther.externalKey).toBe("reassigned@acme.io")
      await client.waitForRun(retriedOther.id, { until: run => run.status === "waiting", pollIntervalMs: 10 })

      // Clean up active runs so shared server state stays tidy.
      await Promise.all([
        client.signal(active.run.id, "release", {}),
        client.signal(blocker.run.id, "release", {}),
        client.signal(retriedOther.id, "release", {}),
      ])
      await Promise.all([waitDone(active.run.id), waitDone(blocker.run.id), waitDone(retriedOther.id)])
    })

    it("supports stopAfter bounded execution, status stopped, reachability validation, idempotency, and retry tri-state", async () => {
      // Single-step execution stops after "count" with status "stopped" without executing "record".
      const single = await client.trigger("tally", {
        state: { n: 5 },
        startAt: "count",
        stopAfter: "count",
        idempotencyKey: "stop-after-idem",
      })
      expect(single.created).toBe(true)
      expect(single.run).toMatchObject({ stopAfter: "count" })

      // Idempotent replay with same stopAfter returns the original run; differing stopAfter conflicts with 409.
      const replay = await client.trigger("tally", {
        state: { n: 5 },
        startAt: "count",
        stopAfter: "count",
        idempotencyKey: "stop-after-idem",
      })
      expect(replay.created).toBe(false)
      expect(replay.run.id).toBe(single.run.id)
      expect(
        await rejection(
          client.trigger("tally", {
            state: { n: 5 },
            startAt: "count",
            stopAfter: null,
            idempotencyKey: "stop-after-idem",
          })
        )
      ).toMatchObject({ name: "PipeError", code: "idempotency_conflict", status: 409 })

      const singleDone = await waitDone(single.run.id)
      expect(singleDone).toMatchObject({
        status: "stopped",
        currentStep: "count",
        stopAfter: "count",
        state: { n: 10 },
        output: { doubled: 10 },
        totalTransitions: 1,
      })
      expect((await client.listRuns({ workflowId: "tally", status: "stopped" })).data.map(r => r.id)).toContain(
        single.run.id
      )
      expect((await client.listSteps(single.run.id)).data.map(step => step.stepId)).toEqual(["count"])
      const singleHistory = await client.listHistory(single.run.id)
      expect(singleHistory.data.at(-1)).toMatchObject({
        outcome: "stopped",
        fromStep: "count",
        toStep: null,
        toStatus: "stopped",
        note: 'Stopped after step "count"',
      })
      // Stopped runs are final (not failed): retry(), cancel(), and signal() all reject cleanly.
      expect(await rejection(client.retry(single.run.id))).toMatchObject({
        name: "PipeError",
        code: "run_not_retryable",
        status: 409,
      })
      expect(await rejection(client.cancel(single.run.id))).toMatchObject({
        name: "PipeError",
        code: "run_finished",
        status: 409,
      })
      expect(await rejection(client.signal(single.run.id, "anything", {}))).toMatchObject({
        name: "PipeError",
        code: "run_finished",
        status: 410,
      })

      // Unknown, empty, and unreachable stopAfter values fail with 400 invalid_request.
      expect(await rejection(client.trigger("tally", { state: {}, stopAfter: "nowhere" }))).toMatchObject({
        name: "PipeError",
        code: "invalid_request",
        status: 400,
      })
      expect(await rejection(client.trigger("tally", { state: {}, stopAfter: "" }))).toMatchObject({
        name: "PipeError",
        code: "invalid_request",
        status: 400,
      })
      expect(
        await rejection(client.trigger("tally", { state: {}, startAt: "record", stopAfter: "count" }))
      ).toMatchObject({
        name: "PipeError",
        code: "invalid_request",
        status: 400,
      })

      // Retry tri-state: omitted inherits persisted stopAfter, null clears it, step ID overrides it.
      const failed = await client.trigger("typed-retry", {
        input: { orderId: "stop-1", amount: 3 },
        stopAfter: "charge",
      })
      const failedDone = await waitDone(failed.run.id)
      expect(failedDone).toMatchObject({
        status: "failed",
        currentStep: "charge",
        stopAfter: "charge",
      })

      // Omitted stopAfter inherits "charge" and stops before "ship" with status "stopped".
      const inherited = await client.retry(failed.run.id, { patch: { shouldFailCharge: false } })
      expect(inherited.stopAfter).toBe("charge")
      const inheritedDone = await waitDone(inherited.id)
      expect(inheritedDone).toMatchObject({
        status: "stopped",
        currentStep: "charge",
        stopAfter: "charge",
        output: { txId: "tx-inv-stop-1", cents: 300 },
      })
      expect((await client.listSteps(inherited.id)).data.map(step => step.stepId)).toEqual(["charge"])

      // Explicit stopAfter: null clears the boundary and runs through "ship" to status "completed".
      const cleared = await client.retry(failed.run.id, {
        patch: { shouldFailCharge: false },
        stopAfter: null,
      })
      expect(cleared.stopAfter).toBeNull()
      const clearedDone = await waitDone(cleared.id)
      expect(clearedDone).toMatchObject({
        status: "completed",
        currentStep: "ship",
        stopAfter: null,
        output: { tracking: "trk-tx-inv-stop-1" },
      })
      expect((await client.listSteps(cleared.id)).data.map(step => step.stepId)).toEqual(["charge", "ship"])

      // Explicit step ID overrides persisted stopAfter; reaching the final step finishes with status "completed".
      const overridden = await client.retry(failed.run.id, {
        patch: { shouldFailCharge: false },
        stopAfter: "ship",
      })
      expect(overridden.stopAfter).toBe("ship")
      const overriddenDone = await waitDone(overridden.id)
      expect(overriddenDone).toMatchObject({
        status: "completed",
        stopAfter: "ship",
        output: { tracking: "trk-tx-inv-stop-1" },
      })

      expect(
        await rejection(
          client.retry(failed.run.id, {
            startAt: "ship",
            input: { txId: "tx-1", cents: 300 },
          })
        )
      ).toMatchObject({
        name: "PipeError",
        code: "invalid_request",
        status: 400,
      })
      expect(await rejection(client.retry(failed.run.id, { stopAfter: "unknown" }))).toMatchObject({
        name: "PipeError",
        code: "invalid_request",
        status: 400,
      })
      expect(await rejection(client.retry(failed.run.id, { stopAfter: "" }))).toMatchObject({
        name: "PipeError",
        code: "invalid_request",
        status: 400,
      })
    })
  })
}
