import { afterEach, beforeEach, describe, expect, it } from "vitest"
import type { MachineTransitionEvent } from "../../../src/core/reducer.js"
import type { DurableStepOutcome } from "../../../src/core/types.js"
import type {
  CommitTransitionParams,
  NewRun,
  NewSignal,
  PipeStore,
  RunProjection,
  StepFinalize,
  StepStart,
} from "../../../src/runtime/store.js"

export interface StoreHarness {
  readonly name: string
  /** Open a store. Every call must yield an isolated namespace so tests never observe each other's rows. */
  open(): Promise<PipeStore>
  close(): Promise<void>
}

function projection(overrides: Partial<RunProjection>): RunProjection {
  return {
    status: "running",
    currentStep: "a",
    state: { n: 0 },
    waiting: null,
    error: null,
    metrics: { durationMs: 0, stepCount: 0, counters: {} },
    totalTransitions: 0,
    stepVisits: { a: 1 },
    ...overrides,
  }
}

function event(seq: number, outcome: MachineTransitionEvent["outcome"]): MachineTransitionEvent {
  return {
    seq,
    stepKey: `step:a:v1:a1:w0:i1:e0`,
    fromStep: "a",
    toStep: "a",
    fromStatus: "running",
    toStatus: "running",
    outcome,
    visit: 1,
    attempt: 1,
    patches: [{ op: "replace", path: ["n"], value: seq }],
    note: null,
    metrics: null,
    createdAt: `2026-01-01T00:00:${String(seq).padStart(2, "0")}.000Z`,
  }
}

function commit(runId: string, seq: number, run: RunProjection, finalize?: StepFinalize): CommitTransitionParams {
  return {
    runId,
    seq,
    transition: event(seq, "next"),
    run,
    updatedAt: `2026-01-01T00:00:${String(seq).padStart(2, "0")}.000Z`,
    finishedAt: null,
    ...(finalize ? { finalize } : {}),
  }
}

function stepStart(stepKey: string, expectedSeq: number): StepStart {
  return {
    stepKey,
    stepId: "a",
    visit: 1,
    attempt: 1,
    infraAttempt: 1,
    waitEpoch: 0,
    expectedSeq,
    stepVisits: { a: 1 },
    startedAt: "2026-01-01T00:00:00.000Z",
  }
}

const finalized = (
  stepKey: string,
  status: StepFinalize["status"],
  overrides: Partial<StepFinalize> = {}
): StepFinalize => ({
  stepKey,
  status,
  directive: "next",
  output: { result: "ok" },
  outcome: null,
  metrics: null,
  errorCode: null,
  errorMessage: null,
  finishedAt: "2026-01-01T00:00:01.000Z",
  ...overrides,
})

let counter = 0

function newRun(overrides: Partial<NewRun> = {}): NewRun {
  counter += 1
  return {
    runId: `run-${counter}`,
    workflowId: "wf",
    workflowVersion: "1",
    externalKey: null,
    retriedFromRunId: null,
    entityKey: null,
    idempotencyKey: null,
    startStep: "a",
    state: { n: 0 },
    ...overrides,
  }
}

const newSignal = (runId: string, overrides: Partial<NewSignal> = {}): NewSignal => ({
  runId,
  signalName: "approval",
  payload: { ok: true },
  patch: null,
  gotoStep: null,
  note: null,
  idempotencyKey: null,
  expiresAt: null,
  ...overrides,
})

/** A valid UTC timestamp `n` seconds after a fixed epoch, so ordering by `n` is ordering by time. */
const createdAt = (seconds: number) => new Date(Date.UTC(2026, 1, 1, 0, 0, 0) + seconds * 1000).toISOString()

const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms))

/** A timestamp `offsetMs` relative to real wall clock (safe across both JS and PostgreSQL DB clocks). */
const wallOffset = (offsetMs: number) => new Date(Date.now() + offsetMs).toISOString()

/** Behaviour every `PipeStore` backend must share, asserted identically against each of them. */
export function defineStoreConformanceSuite(harness: StoreHarness): void {
  describe(`${harness.name}: PipeStore conformance`, () => {
    let store: PipeStore

    beforeEach(async () => {
      store = await harness.open()
    })

    afterEach(async () => {
      await harness.close()
    })

    /** Move a fresh run onto a wait so it counts as parked. */
    const parkOnWait = (runId: string) =>
      store.commitTransition(
        commit(
          runId,
          1,
          projection({
            status: "waiting",
            waiting: {
              signal: "approval",
              stepId: "a",
              waitKey: "wait:a:v1:w1",
              requestedAt: createdAt(1),
              expiresAt: null,
            },
          })
        )
      )

    describe("runs", () => {
      it("creates a pending run with a `created` ledger entry at seq 0", async () => {
        const run = await store.createRun(newRun({ state: { n: 7 }, externalKey: "article-1" }), {
          createdAt: createdAt(5),
          note: "retry note",
        })

        expect(run).toMatchObject({
          status: "pending",
          currentStep: "a",
          state: { n: 7 },
          externalKey: "article-1",
          scheduleId: null,
          stopAfter: null,
          transitionSeq: 0,
          totalTransitions: 0,
          stepVisits: { a: 1 },
          startedAt: null,
          finishedAt: null,
          createdAt: createdAt(5),
        })
        const history = await store.listHistory(run.id)
        expect(history.data).toHaveLength(1)
        expect(history.data[0]).toMatchObject({
          seq: 0,
          outcome: "created",
          fromStep: null,
          toStep: "a",
          toStatus: "pending",
          visit: 1,
          attempt: 1,
          note: "retry note",
        })
        expect(history.pagination.next).toBeNull()
      })

      it("persists scheduleId on scheduled runs and filters listRuns by scheduleId", async () => {
        const manual = await store.createRun(newRun({ runId: "manual-1" }), {
          createdAt: createdAt(1),
          note: null,
        })
        const daily = await store.createRun(newRun({ runId: "sched-daily", scheduleId: "wf:daily" }), {
          createdAt: createdAt(2),
          note: null,
        })
        const hourly = await store.createRun(newRun({ runId: "sched-hourly", scheduleId: "wf:hourly" }), {
          createdAt: createdAt(3),
          note: null,
        })

        expect(manual.scheduleId).toBeNull()
        expect(daily.scheduleId).toBe("wf:daily")
        expect((await store.getRun(daily.id))?.scheduleId).toBe("wf:daily")

        const dailyPage = await store.listRuns({ scheduleId: "wf:daily" })
        expect(dailyPage.data.map(r => r.id)).toEqual([daily.id])
        expect(dailyPage.data[0]?.scheduleId).toBe("wf:daily")

        const hourlyPage = await store.listRuns({ scheduleId: "wf:hourly" })
        expect(hourlyPage.data.map(r => r.id)).toEqual([hourly.id])
      })

      it("persists stopAfter on creation and output on stopped terminal transition", async () => {
        const bounded = await store.createRun(newRun({ runId: "bounded-1", stopAfter: "b" }), {
          createdAt: createdAt(1),
          note: null,
        })
        expect(bounded.stopAfter).toBe("b")

        expect(
          await store.commitTransition({
            runId: bounded.id,
            seq: 1,
            transition: event(1, "stopped"),
            run: projection({ status: "stopped", currentStep: "b", totalTransitions: 1 }),
            finalOutput: { partial: true },
            updatedAt: createdAt(2),
            finishedAt: createdAt(2),
          })
        ).toBe("applied")

        const done = await store.getRun(bounded.id)
        expect(done).toMatchObject({
          status: "stopped",
          stopAfter: "b",
          output: { partial: true },
          finishedAt: createdAt(2),
        })
        const listed = await store.listRuns({ workflowId: "wf", status: "stopped" })
        expect(listed.data.map(r => r.id)).toEqual([bounded.id])
        expect(listed.data[0]).toMatchObject({
          status: "stopped",
          stopAfter: "b",
          output: { partial: true },
        })
        expect((await store.countRuns("wf")).status.stopped).toBe(1)
      })

      it("replays the same run for a repeated idempotency key", async () => {
        const first = await store.createRun(newRun({ idempotencyKey: "idem-1" }), {
          createdAt: createdAt(1),
          note: null,
        })
        const replay = await store.createRun(newRun({ idempotencyKey: "idem-1" }), {
          createdAt: createdAt(2),
          note: null,
        })

        expect(replay.id).toBe(first.id)
        expect((await store.getRunByIdempotencyKey("wf", "idem-1"))?.id).toBe(first.id)
        expect(await store.getRunByIdempotencyKey("wf", "never-used")).toBeNull()
        expect((await store.listRuns({ workflowId: "wf" })).data).toHaveLength(1)
      })

      it("allows concurrent runs with the same externalKey when uniqueKey is omitted or null", async () => {
        const first = await store.createRun(newRun({ externalKey: "order-9" }), {
          createdAt: createdAt(1),
          note: null,
        })
        const second = await store.createRun(newRun({ externalKey: "order-9", uniqueKey: null }), {
          createdAt: createdAt(2),
          note: null,
        })
        expect(second.id).not.toBe(first.id)
        expect((await store.listRuns({ externalKey: "order-9" })).data.map(run => run.id).sort()).toEqual(
          [first.id, second.id].sort()
        )
      })

      it("enforces active uniqueKey uniqueness across active statuses, allows re-trigger after terminal, and scopes per workflow", async () => {
        const activeRun = await store.createRun(
          newRun({ workflowId: "wf", externalKey: "job-1", uniqueKey: "job-1" }),
          {
            createdAt: createdAt(1),
            note: null,
          }
        )

        // Overlapping trigger while `pending` fails with 409 external_key_conflict.
        const pendingConflict = await store
          .createRun(newRun({ workflowId: "wf", externalKey: "job-1", uniqueKey: "job-1" }), {
            createdAt: createdAt(2),
            note: null,
          })
          .catch((cause: unknown) => cause)
        expect(pendingConflict).toMatchObject({ code: "external_key_conflict", status: 409 })

        // Same uniqueKey on a different workflow is allowed concurrently.
        const otherWorkflow = await store.createRun(
          newRun({ workflowId: "other-wf", externalKey: "job-1", uniqueKey: "job-1" }),
          {
            createdAt: createdAt(2),
            note: null,
          }
        )
        expect(otherWorkflow.workflowId).toBe("other-wf")

        // Null uniqueKey never conflicts, even alongside an active run carrying the same externalKey.
        const nullKeyA = await store.createRun(newRun({ workflowId: "wf", externalKey: "job-1", uniqueKey: null }), {
          createdAt: createdAt(2),
          note: null,
        })
        const nullKeyB = await store.createRun(newRun({ workflowId: "wf", externalKey: null, uniqueKey: null }), {
          createdAt: createdAt(2),
          note: null,
        })
        expect(nullKeyA.id).not.toBe(nullKeyB.id)

        // Still blocked while `running`.
        await store.beginStep(activeRun.id, stepStart("step:a:v1:a1:w0:i1:e0", 0))
        await expect(
          store.createRun(newRun({ workflowId: "wf", externalKey: "job-1", uniqueKey: "job-1" }), {
            createdAt: createdAt(3),
            note: null,
          })
        ).rejects.toMatchObject({ code: "external_key_conflict", status: 409 })

        // Still blocked while `waiting`.
        await store.commitTransition(commit(activeRun.id, 1, projection({ status: "waiting" })))
        await expect(
          store.createRun(newRun({ workflowId: "wf", externalKey: "job-1", uniqueKey: "job-1" }), {
            createdAt: createdAt(4),
            note: null,
          })
        ).rejects.toMatchObject({ code: "external_key_conflict", status: 409 })

        // Still blocked while `sleeping`.
        await store.commitTransition(commit(activeRun.id, 2, projection({ status: "sleeping" })))
        await expect(
          store.createRun(newRun({ workflowId: "wf", externalKey: "job-1", uniqueKey: "job-1" }), {
            createdAt: createdAt(5),
            note: null,
          })
        ).rejects.toMatchObject({ code: "external_key_conflict", status: 409 })

        // Completing the run frees the key for a fresh run.
        await store.commitTransition(commit(activeRun.id, 3, projection({ status: "completed", currentStep: null })))
        const afterCompleted = await store.createRun(
          newRun({ workflowId: "wf", externalKey: "job-1", uniqueKey: "job-1" }),
          {
            createdAt: createdAt(6),
            note: null,
          }
        )
        expect(afterCompleted.id).not.toBe(activeRun.id)

        // Failing the run also frees the key.
        await store.failRun(
          afterCompleted.id,
          { code: "step_failed", message: "boom", stepId: "a", retryable: false },
          createdAt(7)
        )
        const afterFailed = await store.createRun(
          newRun({ workflowId: "wf", externalKey: "job-1", uniqueKey: "job-1" }),
          {
            createdAt: createdAt(8),
            note: null,
          }
        )
        expect(afterFailed.id).not.toBe(afterCompleted.id)

        // Canceling the run also frees the key.
        await store.cancelRun(afterFailed.id, createdAt(9))
        const afterCanceled = await store.createRun(
          newRun({ workflowId: "wf", externalKey: "job-1", uniqueKey: "job-1" }),
          {
            createdAt: createdAt(10),
            note: null,
          }
        )
        expect(afterCanceled.id).not.toBe(afterFailed.id)
      })

      it("persists run input/output, step input/clean output, and internal crash-adoption outcome separately", async () => {
        const run = await store.createRun(newRun({ input: { orderId: "ord-1", amount: 99 }, state: { n: 0 } }), {
          createdAt: createdAt(1),
          note: null,
        })
        expect(run.input).toEqual({ orderId: "ord-1", amount: 99 })
        expect(run.output).toBeNull()

        const key = "step:a:v1:a1:w0:i1:e0"
        await store.beginStep(run.id, {
          ...stepStart(key, 0),
          input: { orderId: "ord-1", amount: 99 },
        })
        expect(await store.getStepAttempt(run.id, key)).toMatchObject({
          stepId: "a",
          input: { orderId: "ord-1", amount: 99 },
          output: null,
        })
        expect(await store.getStepOutcome(run.id, key)).toEqual({
          status: "running",
          outcome: null,
          finishedAt: null,
        })
        expect(await store.getStepOutcome(run.id, "missing-step-key")).toBeNull()

        const internalOutcome: DurableStepOutcome = {
          kind: "directive",
          phase: "run",
          directive: { kind: "next", delayMs: 0, note: null },
          input: { orderId: "ord-1", amount: 99 },
          output: { receiptId: "rcpt-42", paid: true },
          state: { n: 1 },
          patches: [{ op: "replace", path: ["n"], value: 1 }],
          metrics: { durationMs: 12, counters: {} },
        }

        // Non-terminal transition must NOT persist `finalOutput` onto `pipes_runs.output`.
        await store.commitTransition({
          ...commit(
            run.id,
            1,
            projection({ status: "running", currentStep: "b", state: { n: 1 } }),
            finalized(key, "succeeded", {
              output: { receiptId: "rcpt-42", paid: true },
              outcome: internalOutcome,
              metrics: { durationMs: 12, counters: {} },
            })
          ),
          finalOutput: { shouldNotPersistYet: true },
        })

        const midRun = await store.getRun(run.id)
        expect(midRun?.input).toEqual({ orderId: "ord-1", amount: 99 })
        expect(midRun?.output).toBeNull()

        // StepAttemptRecord.output is strictly clean user output — never leaking DurableStepOutcome fields.
        const attempt = await store.getStepAttempt(run.id, key)
        expect(attempt?.input).toEqual({ orderId: "ord-1", amount: 99 })
        expect(attempt?.output).toEqual({ receiptId: "rcpt-42", paid: true })
        expect("outcome" in attempt!).toBe(false)
        const attemptOutputObj = attempt!.output as Record<string, unknown>
        expect("kind" in attemptOutputObj).toBe(false)
        expect("directive" in attemptOutputObj).toBe(false)
        expect("patches" in attemptOutputObj).toBe(false)
        expect("state" in attemptOutputObj).toBe(false)

        // listSteps also returns strictly clean step records.
        const listedSteps = (await store.listSteps(run.id)).data
        expect(listedSteps).toHaveLength(1)
        expect(listedSteps[0]?.output).toEqual({ receiptId: "rcpt-42", paid: true })
        expect("outcome" in listedSteps[0]!).toBe(false)

        // Internal crash-adoption lookup returns the full DurableStepOutcome.
        expect(await store.getStepOutcome(run.id, key)).toEqual({
          status: "succeeded",
          outcome: internalOutcome,
          finishedAt: "2026-01-01T00:00:01.000Z",
        })

        // Terminal completion persists `finalOutput` onto `pipes_runs.output`.
        await store.commitTransition({
          ...commit(run.id, 2, projection({ status: "completed", currentStep: "b", state: { n: 2 } })),
          finalOutput: { receiptId: "rcpt-42", total: 99 },
          finishedAt: createdAt(5),
        })

        const completed = await store.getRun(run.id)
        expect(completed?.input).toEqual({ orderId: "ord-1", amount: 99 })
        expect(completed?.output).toEqual({ receiptId: "rcpt-42", total: 99 })
        const listedRuns = (await store.listRuns({ workflowId: "wf" })).data
        expect(listedRuns[0]).toMatchObject({
          id: run.id,
          input: { orderId: "ord-1", amount: 99 },
          output: { receiptId: "rcpt-42", total: 99 },
        })
      })

      it("looks up the latest persisted input per (runId, stepId) via getLastStepInput, including explicit null, validated flag, and finalized input updates", async () => {
        const run = await store.createRun(newRun(), { createdAt: createdAt(1), note: null })

        // Never-run step (and missing run) report `{ found: false, input: undefined, validated: false }`.
        expect(await store.getLastStepInput(run.id, "a")).toEqual({
          found: false,
          input: undefined,
          validated: false,
        })
        expect(await store.getLastStepInput("missing-run", "a")).toEqual({
          found: false,
          input: undefined,
          validated: false,
        })

        // Running (unfinalized) step has `outcome === null`, so `validated` is `false`.
        await store.beginStep(run.id, {
          ...stepStart("step:a:v1:a1:w0:i1:e0", 0),
          stepId: "a",
          visit: 1,
          input: { version: 1 },
          startedAt: createdAt(2),
        })
        expect(await store.getLastStepInput(run.id, "a")).toEqual({
          found: true,
          input: { version: 1 },
          validated: false,
        })
        expect(await store.getLastStepInput(run.id, "b")).toEqual({
          found: false,
          input: undefined,
          validated: false,
        })

        // Finalizing with `input` and a non-null `outcome` updates `pipes_step_attempts.input` and marks `validated: true`.
        const validatedOutcome: DurableStepOutcome = {
          kind: "directive",
          phase: "run",
          directive: { kind: "next", delayMs: null, note: null },
          input: { version: 100 },
          state: { n: 1 },
          patches: [{ op: "replace", path: ["n"], value: 1 }],
          metrics: null,
        }
        await store.commitTransition(
          commit(
            run.id,
            1,
            projection({ status: "running", currentStep: "a", state: { n: 1 } }),
            finalized("step:a:v1:a1:w0:i1:e0", "succeeded", {
              input: { version: 100 },
              outcome: validatedOutcome,
            })
          )
        )
        expect(await store.getStepAttempt(run.id, "step:a:v1:a1:w0:i1:e0")).toMatchObject({
          input: { version: 100 },
        })
        expect(await store.getLastStepInput(run.id, "a")).toEqual({
          found: true,
          input: { version: 100 },
          validated: true,
        })

        // An input-validation failure (`step_input_invalid` / `step_input_missing`) keeps `validated: false`.
        await store.beginStep(run.id, {
          ...stepStart("step:a:v2:a1:w0:i1:e0", 1),
          stepId: "a",
          visit: 2,
          input: { version: "bad" },
          startedAt: createdAt(3),
        })
        await store.commitTransition(
          commit(
            run.id,
            2,
            projection({ status: "running", currentStep: "a", state: { n: 2 } }),
            finalized("step:a:v2:a1:w0:i1:e0", "failed", {
              directive: null,
              output: null,
              outcome: {
                kind: "failed",
                phase: "run",
                error: { code: "step_input_invalid", message: "bad input", stepId: "a", retryable: false },
                metrics: null,
              },
              errorCode: "step_input_invalid",
              errorMessage: "bad input",
            })
          )
        )
        expect(await store.getLastStepInput(run.id, "a")).toEqual({
          found: true,
          input: { version: "bad" },
          validated: false,
        })

        // An explicit `null` input on the latest attempt is returned as `{ found: true, input: null, validated: false }`.
        await store.beginStep(run.id, {
          ...stepStart("step:a:v3:a1:w0:i1:e0", 2),
          stepId: "a",
          visit: 3,
          input: null,
          startedAt: createdAt(4),
        })
        expect(await store.getLastStepInput(run.id, "a")).toEqual({
          found: true,
          input: null,
          validated: false,
        })
      })

      it("flips a run to running when a step starts and records a running ledger row", async () => {
        const run = await store.createRun(newRun(), { createdAt: createdAt(1), note: null })

        expect(await store.beginStep(run.id, stepStart("step:a:v1:a1:w0:i1:e0", 0))).toBe(true)

        const started = await store.getRun(run.id)
        expect(started).toMatchObject({ status: "running", currentStep: "a", startedAt: "2026-01-01T00:00:00.000Z" })
        expect(await store.getStepAttempt(run.id, "step:a:v1:a1:w0:i1:e0")).toMatchObject({
          stepId: "a",
          stepKey: "step:a:v1:a1:w0:i1:e0",
          visit: 1,
          attempt: 1,
          infraAttempt: 1,
          waitEpoch: 0,
          status: "running",
          directive: null,
          finishedAt: null,
        })
      })

      it("keeps one ledger row per step key when the same step starts again", async () => {
        const run = await store.createRun(newRun(), { createdAt: createdAt(1), note: null })
        await store.beginStep(run.id, stepStart("step:a:v1:a1:w0:i1:e0", 0))
        const first = await store.getStepAttempt(run.id, "step:a:v1:a1:w0:i1:e0")

        expect(await store.beginStep(run.id, stepStart("step:a:v1:a1:w0:i1:e0", 0))).toBe(true)

        const steps = await store.listSteps(run.id)
        expect(steps.data).toHaveLength(1)
        expect(steps.data[0]?.id).toBe(first?.id)
      })

      it("refuses to start a step on a run that is terminal or ahead of the driver", async () => {
        const run = await store.createRun(newRun(), { createdAt: createdAt(1), note: null })
        await store.commitTransition(
          commit(run.id, 1, projection({ currentStep: "b", stepVisits: { a: 1, b: 1 }, state: { n: 1 } }))
        )

        expect(await store.beginStep(run.id, stepStart("step:a:v1:a1:w0:i1:e0", 0))).toBe(false)

        await store.cancelRun(run.id, createdAt(9))
        expect(await store.beginStep(run.id, stepStart("step:b:v2:a1:w0:i1:e0", 1))).toBe(false)
        expect(await store.beginStep("missing-run", stepStart("step:b:v2:a1:w0:i1:e0", 0))).toBe(false)
      })
    })

    describe("projection fencing", () => {
      it("applies a transition and moves the projection to its seq", async () => {
        const run = await store.createRun(newRun(), { createdAt: createdAt(1), note: null })
        await store.beginStep(run.id, stepStart("step:a:v1:a1:w0:i1:e0", 0))

        const result = await store.commitTransition(
          commit(
            run.id,
            1,
            projection({
              status: "waiting",
              currentStep: "a",
              state: { n: 1 },
              waiting: {
                signal: "approval",
                stepId: "a",
                waitKey: "wait:a:v1:w1",
                requestedAt: createdAt(3),
                expiresAt: createdAt(4),
              },
              totalTransitions: 1,
            }),
            finalized("step:a:v1:a1:w0:i1:e0", "waiting")
          )
        )

        expect(result).toBe("applied")
        expect(await store.getRun(run.id)).toMatchObject({
          status: "waiting",
          state: { n: 1 },
          waiting: { signal: "approval", waitKey: "wait:a:v1:w1" },
          totalTransitions: 1,
          transitionSeq: 1,
          finishedAt: null,
        })
        expect(await store.getStepAttempt(run.id, "step:a:v1:a1:w0:i1:e0")).toMatchObject({
          status: "waiting",
          directive: "next",
          finishedAt: "2026-01-01T00:00:01.000Z",
        })
        expect((await store.listHistory(run.id)).data.map(t => t.seq)).toEqual([0, 1])
      })

      it("treats re-committing the same seq as a duplicate and writes nothing", async () => {
        const run = await store.createRun(newRun(), { createdAt: createdAt(1), note: null })

        expect(await store.commitTransition(commit(run.id, 1, projection({ state: { n: 1 } })))).toBe("applied")
        expect(await store.commitTransition(commit(run.id, 1, projection({ state: { n: 999 } })))).toBe("duplicate")

        expect((await store.getRun(run.id))?.state).toEqual({ n: 1 })
        expect((await store.listHistory(run.id)).data).toHaveLength(2)
      })

      it("ignores stale projection updates that carry a lower transition_seq", async () => {
        const run = await store.createRun(newRun(), { createdAt: createdAt(1), note: null })
        await store.commitTransition(commit(run.id, 1, projection({ state: { n: 1 } })))
        await store.commitTransition(commit(run.id, 2, projection({ status: "waiting", state: { n: 2 } })))

        const stale = await store.commitTransition(
          commit(run.id, 1, projection({ state: { n: 1 }, currentStep: "stale" }))
        )

        expect(stale).toBe("rejected")
        expect(await store.getRun(run.id)).toMatchObject({
          transitionSeq: 2,
          currentStep: "a",
          status: "waiting",
          state: { n: 2 },
        })
        expect((await store.listHistory(run.id)).data.map(t => t.seq)).toEqual([0, 1, 2])
      })

      it("rejects transitions for missing, canceled, or finished runs", async () => {
        expect(await store.commitTransition(commit("missing-run", 1, projection({})))).toBe("rejected")

        const canceled = await store.createRun(newRun(), { createdAt: createdAt(1), note: null })
        await store.cancelRun(canceled.id, createdAt(9))
        expect(await store.commitTransition(commit(canceled.id, 1, projection({})))).toBe("rejected")

        const done = await store.createRun(newRun(), { createdAt: createdAt(1), note: null })
        await store.commitTransition(
          commit(done.id, 1, projection({ status: "completed", currentStep: null }), undefined)
        )
        expect(await store.commitTransition(commit(done.id, 2, projection({})))).toBe("rejected")
        expect(await store.getRun(done.id)).toMatchObject({ status: "completed", finishedAt: null })
      })

      it("expires buffered signals and releases the entity lock when a run reaches a terminal state", async () => {
        const run = await store.createRun(newRun({ entityKey: "entity-1" }), { createdAt: createdAt(1), note: null })
        await store.enqueueSignal(newSignal(run.id), createdAt(2))
        expect(await store.acquireRunLock({ runId: run.id, leaseMs: 60_000 })).toEqual({
          kind: "granted",
          fencingToken: 1,
        })

        await store.commitTransition(
          commit(run.id, 1, projection({ status: "completed", currentStep: null }), undefined)
        )

        expect(await store.listPendingSignals({ limit: 10, olderThan: wallOffset(60_000) })).toHaveLength(0)
        const heir = await store.createRun(newRun({ entityKey: "entity-1" }), { createdAt: createdAt(3), note: null })
        expect(await store.acquireRunLock({ runId: heir.id, leaseMs: 60_000 })).toEqual({
          kind: "granted",
          fencingToken: 1,
        })
        expect(await store.acquireRunLock({ runId: run.id, leaseMs: 60_000 })).toEqual({ kind: "none" })
      })

      it("parks a step without emitting a transition and marks engine failures", async () => {
        const run = await store.createRun(newRun(), { createdAt: createdAt(1), note: null })
        await store.beginStep(run.id, stepStart("step:a:v1:a1:w0:i1:e0", 0))

        expect(await store.parkStep(run.id, finalized("step:a:v1:a1:w0:i1:e0", "sleeping"), 0)).toBe(true)
        expect(await store.getRun(run.id)).toMatchObject({ status: "sleeping", transitionSeq: 0 })
        expect(await store.getStepAttempt(run.id, "step:a:v1:a1:w0:i1:e0")).toMatchObject({ status: "sleeping" })

        expect(await store.parkStep(run.id, finalized("step:a:v1:a1:w0:i1:e0", "sleeping"), 0)).toBe(true)

        const error = { code: "engine_error", message: "boom", stepId: null, retryable: false }
        expect(await store.failRun(run.id, error, createdAt(8))).toBe(true)
        expect(await store.getRun(run.id)).toMatchObject({ status: "failed", error, finishedAt: createdAt(8) })
        expect((await store.getStepAttempt(run.id, "step:a:v1:a1:w0:i1:e0"))?.status).toBe("sleeping")
        expect(await store.failRun(run.id, error, createdAt(9))).toBe(false)
        expect(await store.parkStep(run.id, finalized("step:a:v1:a1:w0:i1:e0", "sleeping"), 0)).toBe(false)
      })
    })

    describe("cancel", () => {
      it("cancels durably, idempotently, and cleans up steps, signals, and locks", async () => {
        const run = await store.createRun(newRun({ entityKey: "entity-1" }), { createdAt: createdAt(1), note: null })
        await store.beginStep(run.id, stepStart("step:a:v1:a1:w0:i1:e0", 0))
        await store.enqueueSignal(newSignal(run.id), createdAt(2))
        await store.acquireRunLock({ runId: run.id, leaseMs: 60_000 })

        const canceled = await store.cancelRun(run.id, createdAt(9))

        expect(canceled).toMatchObject({ status: "canceled", finishedAt: createdAt(9), waiting: null })
        expect((await store.cancelRun(run.id, createdAt(10))).status).toBe("canceled")
        expect(await store.getStepAttempt(run.id, "step:a:v1:a1:w0:i1:e0")).toMatchObject({
          status: "canceled",
          finishedAt: createdAt(9),
        })
        expect(await store.listPendingSignals({ limit: 10, olderThan: wallOffset(60_000) })).toHaveLength(0)

        const next = await store.createRun(newRun({ entityKey: "entity-1" }), { createdAt: createdAt(3), note: null })
        expect(await store.acquireRunLock({ runId: next.id, leaseMs: 60_000 })).toEqual({
          kind: "granted",
          fencingToken: 1,
        })
      })

      it("reports a missing run as 404 and a finished run as 409", async () => {
        await expect(store.cancelRun("missing-run", createdAt(9))).rejects.toMatchObject({
          code: "run_not_found",
          status: 404,
        })

        const done = await store.createRun(newRun(), { createdAt: createdAt(1), note: null })
        await store.commitTransition(commit(done.id, 1, projection({ status: "completed", currentStep: null })))
        await expect(store.cancelRun(done.id, createdAt(9))).rejects.toMatchObject({
          code: "run_finished",
          status: 409,
        })
      })
    })

    describe("pagination", () => {
      it("pages runs by (created_at, id) with no skips or duplicates, even across timestamp ties", async () => {
        // 25 runs where runs sharing a second tie on created_at; ordering must then fall back to id.
        const created: { id: string; createdAt: string }[] = []
        for (let i = 0; i < 25; i += 1) {
          const at = createdAt(60 - Math.floor(i / 5))
          created.push({ id: (await store.createRun(newRun(), { createdAt: at, note: null })).id, createdAt: at })
        }
        const expected = created
          .sort((x, y) => y.createdAt.localeCompare(x.createdAt) || y.id.localeCompare(x.id))
          .map(run => run.id)

        const collected: string[] = []
        let cursor: string | undefined
        let pages = 0
        do {
          const page = await store.listRuns({ workflowId: "wf" }, { limit: 7, cursor })
          pages += 1
          collected.push(...page.data.map(run => run.id))
          // A new run arriving mid-pagination must not shift the remaining pages.
          if (pages === 2) await store.createRun(newRun(), { createdAt: createdAt(99), note: null })
          cursor = page.pagination.next ?? undefined
        } while (cursor)

        expect(pages).toBe(4)
        expect(collected).toEqual(expected)
        expect(new Set(collected).size).toBe(25)
      })

      it("filters runs and validates pagination input", async () => {
        const waiting = await store.createRun(newRun(), { createdAt: createdAt(1), note: null })
        await store.commitTransition(commit(waiting.id, 1, projection({ status: "waiting" })))
        const keyed = await store.createRun(
          newRun({
            externalKey: "k-1",
            workflowId: "other",
            entityKey: "entity-internal",
            idempotencyKey: "idem-internal",
            idempotencyHash: "hash-internal",
          }),
          {
            createdAt: createdAt(2),
            note: null,
          }
        )

        expect((await store.listRuns({ workflowId: "wf", status: "waiting" })).data.map(run => run.id)).toEqual([
          waiting.id,
        ])
        expect((await store.listRuns({ workflowId: "wf", step: "a" })).data).toHaveLength(1)
        const keyedPage = await store.listRuns({ externalKey: "k-1" })
        expect(keyedPage.data.map(run => run.id)).toEqual([keyed.id])
        // listRuns returns public PipeRun records without internal entityKey or idempotencyHash fields.
        expect("entityKey" in keyedPage.data[0]!).toBe(false)
        expect("idempotencyHash" in keyedPage.data[0]!).toBe(false)
        expect((await store.listRuns({}, { limit: 1 })).pagination.next).not.toBeNull()

        await expect(store.listRuns({}, { limit: 201 })).rejects.toMatchObject({ code: "invalid_request", status: 400 })
        await expect(store.listRuns({}, { cursor: "not-a-cursor" })).rejects.toMatchObject({
          code: "invalid_cursor",
          status: 400,
        })
      })

      it("counts runs by status and active runs by current step", async () => {
        const waiting = await store.createRun(newRun(), { createdAt: createdAt(1), note: null })
        await store.commitTransition(commit(waiting.id, 1, projection({ status: "waiting" })))
        const moved = await store.createRun(newRun(), { createdAt: createdAt(2), note: null })
        await store.commitTransition(commit(moved.id, 1, projection({ currentStep: "b", stepVisits: { a: 1, b: 1 } })))
        const done = await store.createRun(newRun(), { createdAt: createdAt(3), note: null })
        await store.commitTransition(commit(done.id, 1, projection({ status: "completed", currentStep: null })))
        await store.createRun(newRun({ workflowId: "other" }), { createdAt: createdAt(4), note: null })

        expect(await store.countRuns("wf")).toEqual({
          status: { pending: 0, running: 1, waiting: 1, sleeping: 0, completed: 1, stopped: 0, failed: 0, canceled: 0 },
          steps: [
            { step: "a", count: 1 },
            { step: "b", count: 1 },
          ],
        })
      })

      it("pages step attempts and history in ledger order", async () => {
        const run = await store.createRun(newRun(), { createdAt: createdAt(1), note: null })
        // All three attempts share a start timestamp, so their order is decided by the id tie-break.
        for (const key of ["step:a:v1:a1:w0:i1:e0", "step:a:v2:a1:w0:i1:e0", "step:a:v3:a1:w0:i1:e0"]) {
          await store.beginStep(run.id, { ...stepStart(key, 0), startedAt: createdAt(10) })
        }

        const steps: string[] = []
        let cursor: string | undefined
        do {
          const page = await store.listSteps(run.id, { limit: 2, cursor })
          steps.push(...page.data.map(step => step.stepKey))
          cursor = page.pagination.next ?? undefined
        } while (cursor)
        expect(steps).toEqual(["step:a:v1:a1:w0:i1:e0", "step:a:v2:a1:w0:i1:e0", "step:a:v3:a1:w0:i1:e0"])

        await store.commitTransition(commit(run.id, 1, projection({})))
        await store.commitTransition(commit(run.id, 2, projection({})))
        const first = await store.listHistory(run.id, { limit: 2 })
        expect(first.data.map(t => t.seq)).toEqual([0, 1])
        const rest = await store.listHistory(run.id, { limit: 2, cursor: first.pagination.next ?? undefined })
        expect(rest.data.map(t => t.seq)).toEqual([2])
        expect(rest.pagination.next).toBeNull()
        expect((await store.listHistory(run.id)).data[1]?.patches).toEqual([{ op: "replace", path: ["n"], value: 1 }])
      })
    })

    describe("signal buffer", () => {
      it("buffers signals once per idempotency key and consumes them oldest first", async () => {
        const run = await store.createRun(newRun(), { createdAt: createdAt(1), note: null })

        const first = await store.enqueueSignal(
          newSignal(run.id, { idempotencyKey: "sig-1", payload: { order: 1 } }),
          createdAt(2)
        )
        const replay = await store.enqueueSignal(
          newSignal(run.id, { idempotencyKey: "sig-1", payload: { order: 999 } }),
          createdAt(3)
        )
        const second = await store.enqueueSignal(
          newSignal(run.id, { idempotencyKey: "sig-2", payload: { order: 2 } }),
          createdAt(4)
        )

        expect(replay).toEqual({ signal: first.signal, duplicate: true })
        expect(first.duplicate).toBe(false)
        expect(first.signal).toMatchObject({
          runId: run.id,
          signalName: "approval",
          payload: { order: 1 },
          status: "pending",
        })

        const taken = [
          await store.consumeSignal({ runId: run.id, signalName: "approval", waitKey: "w1", at: createdAt(5) }),
          await store.consumeSignal({ runId: run.id, signalName: "approval", waitKey: "w2", at: createdAt(6) }),
          await store.consumeSignal({ runId: run.id, signalName: "approval", waitKey: "w3", at: createdAt(7) }),
        ]
        expect(taken.map(signal => (signal === null ? null : signal.id))).toEqual([
          first.signal.id,
          second.signal.id,
          null,
        ])
        expect(taken[0]?.status).toBe("delivered")
      })

      it("buffers a signal once when the same idempotency key arrives concurrently", async () => {
        const run = await store.createRun(newRun(), { createdAt: createdAt(1), note: null })

        // Several callers send the same key at once, as two requests carrying one key would.
        const sends = await Promise.all(
          Array.from({ length: 4 }, (_, i) =>
            store.enqueueSignal(newSignal(run.id, { idempotencyKey: "sig-once", payload: { sender: i } }), createdAt(2))
          )
        )

        // Exactly one was buffered. Every other sender is told so, and shown the one that won.
        const winners = sends.filter(result => !result.duplicate)
        expect(winners).toHaveLength(1)
        for (const loser of sends.filter(result => result.duplicate)) {
          expect(loser.signal.id).toBe(winners[0]!.signal.id)
        }
        const buffered = await store.findSignal(run.id, "approval", "sig-once")
        expect(buffered?.id).toBe(winners[0]!.signal.id)
      })

      it("hands the same signal back when the same wait consumes again (crash recovery)", async () => {
        const run = await store.createRun(newRun(), { createdAt: createdAt(1), note: null })
        await store.enqueueSignal(newSignal(run.id, { payload: { order: 1 } }), createdAt(2))
        await store.enqueueSignal(newSignal(run.id, { payload: { order: 2 } }), createdAt(3))

        const first = await store.consumeSignal({
          runId: run.id,
          signalName: "approval",
          waitKey: "w1",
          at: createdAt(4),
        })
        const again = await store.consumeSignal({
          runId: run.id,
          signalName: "approval",
          waitKey: "w1",
          at: createdAt(5),
        })

        expect(again?.id).toBe(first?.id)
        expect(
          (await store.consumeSignal({ runId: run.id, signalName: "approval", waitKey: "w2", at: createdAt(6) }))
            ?.payload
        ).toEqual({ order: 2 })
        expect(
          await store.consumeSignal({ runId: run.id, signalName: "approval", waitKey: "w3", at: createdAt(7) })
        ).toBeNull()
      })

      it("delivers each buffered signal to exactly one of several concurrent consumers", async () => {
        const run = await store.createRun(newRun(), { createdAt: createdAt(1), note: null })
        await store.enqueueSignal(newSignal(run.id), wallOffset(0))

        const results = await Promise.all(
          ["w1", "w2", "w3", "w4"].map(waitKey =>
            store.consumeSignal({ runId: run.id, signalName: "approval", waitKey, at: wallOffset(0) })
          )
        )

        expect(results.filter(signal => signal !== null)).toHaveLength(1)
      })

      it("never lets concurrent consumers of the same waitKey consume two different pending signals", async () => {
        const run = await store.createRun(newRun(), { createdAt: createdAt(1), note: null })
        const first = await store.enqueueSignal(newSignal(run.id, { payload: { order: 1 } }), wallOffset(0))
        await sleep(5)
        const second = await store.enqueueSignal(newSignal(run.id, { payload: { order: 2 } }), wallOffset(0))

        const results = await Promise.all(
          Array.from({ length: 4 }, () =>
            store.consumeSignal({ runId: run.id, signalName: "approval", waitKey: "w-same", at: wallOffset(0) })
          )
        )

        expect(results.every(signal => signal?.id === first.signal.id)).toBe(true)
        const next = await store.consumeSignal({
          runId: run.id,
          signalName: "approval",
          waitKey: "w-next",
          at: wallOffset(0),
        })
        expect(next?.id).toBe(second.signal.id)
      })

      it("skips expired signals on consume and sweep, and marks overdue pending rows expired", async () => {
        const run = await store.createRun(newRun(), { createdAt: createdAt(1), note: null })
        await parkOnWait(run.id)

        const overdue = await store.enqueueSignal(
          newSignal(run.id, { idempotencyKey: "sig-overdue", payload: { tag: "old" }, expiresAt: wallOffset(-10_000) }),
          wallOffset(-20_000)
        )
        await sleep(5)
        const active = await store.enqueueSignal(
          newSignal(run.id, { idempotencyKey: "sig-active", payload: { tag: "fresh" }, expiresAt: wallOffset(60_000) }),
          wallOffset(0)
        )
        await sleep(5)
        const eternal = await store.enqueueSignal(
          newSignal(run.id, { idempotencyKey: "sig-eternal", payload: { tag: "forever" }, expiresAt: null }),
          wallOffset(0)
        )

        // Pending sweep list skips the expired signal while still listing valid ones.
        const listed = await store.listPendingSignals({ limit: 10, olderThan: wallOffset(60_000) })
        expect(listed.map(signal => signal.id)).toEqual([active.signal.id, eternal.signal.id])

        // consumeSignal skips the overdue head signal and delivers the next valid signal.
        const consumed = await store.consumeSignal({
          runId: run.id,
          signalName: "approval",
          waitKey: "w-valid",
          at: wallOffset(0),
        })
        expect(consumed?.id).toBe(active.signal.id)

        // Maintenance expiry marks overdue pending signals as expired without touching eternal/delivered ones.
        expect(await store.expireOverdueSignals()).toBe(1)
        expect(await store.expireOverdueSignals()).toBe(0)
        expect((await store.findSignal(run.id, "approval", "sig-overdue"))?.status).toBe("expired")
        expect((await store.findSignal(run.id, "approval", "sig-active"))?.status).toBe("delivered")
        expect((await store.findSignal(run.id, "approval", "sig-eternal"))?.status).toBe("pending")
        expect(overdue.signal.id).not.toBe(active.signal.id)

        // Caller-supplied clock overrides wall time for both pending visibility and overdue expiry.
        const future = await store.enqueueSignal(
          newSignal(run.id, { idempotencyKey: "sig-future", payload: { tag: "soon" }, expiresAt: wallOffset(30_000) }),
          wallOffset(0)
        )
        expect(
          (await store.listPendingSignals({ limit: 10, now: wallOffset(60_000) })).map(signal => signal.id)
        ).toEqual([eternal.signal.id])
        expect(await store.expireOverdueSignals(wallOffset(60_000))).toBe(1)
        expect((await store.findSignal(run.id, "approval", "sig-future"))?.status).toBe("expired")
        expect(future.signal.id).not.toBe(eternal.signal.id)
      })

      it("supports marking a signal delivered without a waitKey and backfilling waitKey later", async () => {
        const run = await store.createRun(newRun(), { createdAt: createdAt(1), note: null })
        const queued = await store.enqueueSignal(
          newSignal(run.id, { idempotencyKey: "sig-nowait", payload: { ok: true } }),
          wallOffset(0)
        )

        await store.markSignalDelivered(queued.signal.id, null, wallOffset(0))
        expect((await store.findSignal(run.id, "approval", "sig-nowait"))?.status).toBe("delivered")

        await store.markSignalDelivered(queued.signal.id, "wait:a:v1:w1", wallOffset(0))
        const replayed = await store.consumeSignal({
          runId: run.id,
          signalName: "approval",
          waitKey: "wait:a:v1:w1",
          at: wallOffset(0),
        })
        expect(replayed?.id).toBe(queued.signal.id)
      })

      it("finds a buffered signal by its idempotency key, whatever became of it", async () => {
        const run = await store.createRun(newRun(), { createdAt: createdAt(1), note: null })
        const first = await store.enqueueSignal(
          newSignal(run.id, { idempotencyKey: "k1", payload: { ok: false } }),
          createdAt(2)
        )

        expect(await store.findSignal(run.id, "approval", "k1")).toEqual(first.signal)
        // The key is scoped to one signal name, and an unused key finds nothing.
        expect(await store.findSignal(run.id, "review", "k1")).toBeNull()
        expect(await store.findSignal(run.id, "approval", "k2")).toBeNull()

        await store.markSignalDelivered(first.signal.id, "wait:a:v1:w1", createdAt(3))
        expect(await store.findSignal(run.id, "approval", "k1")).toMatchObject({
          id: first.signal.id,
          status: "delivered",
        })
      })

      it("ignores signals queued for a different name", async () => {
        const run = await store.createRun(newRun(), { createdAt: createdAt(1), note: null })
        await store.enqueueSignal(newSignal(run.id, { signalName: "review" }), createdAt(2))

        expect(
          await store.consumeSignal({ runId: run.id, signalName: "approval", waitKey: "w1", at: createdAt(3) })
        ).toBeNull()
      })

      it("marks engine-delivered signals and expires pending ones by scope", async () => {
        const run = await store.createRun(newRun(), { createdAt: createdAt(1), note: null })
        const other = await store.createRun(newRun(), { createdAt: createdAt(1), note: null })
        await parkOnWait(other.id)
        const approval = await store.enqueueSignal(newSignal(run.id), createdAt(2))
        await store.enqueueSignal(newSignal(run.id, { signalName: "review" }), createdAt(2))
        await store.enqueueSignal(newSignal(other.id), createdAt(2))

        await store.markSignalDelivered(approval.signal.id, "wait:a:v1:w1", createdAt(3))
        await store.markSignalDelivered(approval.signal.id, "wait:somewhere-else", createdAt(4))
        expect(
          await store.consumeSignal({
            runId: run.id,
            signalName: "approval",
            waitKey: "wait:a:v1:w1",
            at: createdAt(4),
          })
        )?.toMatchObject({ id: approval.signal.id, status: "delivered" })
        // The second mark must not have stolen the signal: a different wait key cannot pick it up again.
        expect(
          await store.consumeSignal({
            runId: run.id,
            signalName: "approval",
            waitKey: "wait:somewhere-else",
            at: createdAt(4),
          })
        ).toBeNull()

        expect(await store.expireSignals(run.id, "review")).toBe(1)
        expect(await store.expireSignals(run.id, "review")).toBe(0)
        // Only the other run's signal is still pending.
        expect(await store.listPendingSignals({ limit: 10, olderThan: wallOffset(60_000) })).toHaveLength(1)
        expect(await store.expireSignals(run.id, null)).toBe(0)
        // Signals queued for another run are untouched.
        expect(
          await store.consumeSignal({ runId: other.id, signalName: "approval", waitKey: "w9", at: wallOffset(0) })
        ).not.toBeNull()
      })

      it("lists only pending signals of waiting runs, older than the cutoff, oldest first, up to the limit", async () => {
        const run = await store.createRun(newRun(), { createdAt: createdAt(1), note: null })
        const active = await store.createRun(newRun(), { createdAt: createdAt(1), note: null })
        await parkOnWait(run.id)
        // A run that has not reached its wait drains its buffer itself, so it is never listed for wake-up.
        await store.enqueueSignal(newSignal(active.id), wallOffset(0))
        const first = await store.enqueueSignal(newSignal(run.id, { signalName: "review" }), wallOffset(0))
        await sleep(20)
        const second = await store.enqueueSignal(newSignal(run.id), wallOffset(0))
        await sleep(60)
        const third = await store.enqueueSignal(newSignal(run.id), wallOffset(0))

        // `minAgeMs` excludes the signal just enqueued while returning the two older ones in FIFO order.
        const pending = await store.listPendingSignals({ limit: 10, minAgeMs: 40 })
        expect(pending.map(signal => [signal.signalName, signal.id])).toEqual([
          ["review", first.signal.id],
          ["approval", second.signal.id],
        ])

        const limited = await store.listPendingSignals({ limit: 1, olderThan: wallOffset(60_000) })
        expect(limited.map(signal => [signal.signalName, signal.id])).toEqual([["review", first.signal.id]])
        expect(third.signal.id).not.toBe(second.signal.id)
      })
    })

    describe("entity locks", () => {
      it("skips locking for runs without an entity key", async () => {
        const run = await store.createRun(newRun(), { createdAt: createdAt(1), note: null })
        expect(await store.acquireRunLock({ runId: run.id, leaseMs: 60_000 })).toEqual({ kind: "none" })
        expect(await store.acquireRunLock({ runId: "missing-run", leaseMs: 60_000 })).toEqual({ kind: "none" })
      })

      it("grants to one run, is owner-reentrant, and releases for the next run", async () => {
        const owner = await store.createRun(newRun({ entityKey: "site-1" }), { createdAt: createdAt(1), note: null })
        const rival = await store.createRun(newRun({ entityKey: "site-1" }), { createdAt: createdAt(1), note: null })

        expect(await store.acquireRunLock({ runId: owner.id, leaseMs: 60_000 })).toEqual({
          kind: "granted",
          fencingToken: 1,
        })
        expect(await store.acquireRunLock({ runId: rival.id, leaseMs: 60_000 })).toEqual({ kind: "busy" })
        expect(await store.acquireRunLock({ runId: owner.id, leaseMs: 60_000 })).toEqual({
          kind: "granted",
          fencingToken: 1,
        })

        // A release with the wrong token must not free someone else's lock.
        await store.releaseRunLock({ runId: owner.id, fencingToken: 99 })
        expect(await store.acquireRunLock({ runId: rival.id, leaseMs: 60_000 })).toEqual({ kind: "busy" })

        await store.releaseRunLock({ runId: owner.id, fencingToken: 1 })
        // A clean handoff leaves no stale owner to fence, so the next owner starts a fresh lease.
        expect(await store.acquireRunLock({ runId: rival.id, leaseMs: 60_000 })).toEqual({
          kind: "granted",
          fencingToken: 1,
        })
        await store.releaseRunLock({ runId: rival.id, fencingToken: 1 })
      })

      it("takes over an expired lease with a new fencing token that shuts the stale owner out", async () => {
        const owner = await store.createRun(newRun({ entityKey: "site-1" }), { createdAt: createdAt(1), note: null })
        const heir = await store.createRun(newRun({ entityKey: "site-1" }), { createdAt: createdAt(1), note: null })
        await store.acquireRunLock({ runId: owner.id, leaseMs: 150 })

        // Renewing before the lease lapses keeps rivals locked out past the original lease.
        await sleep(30)
        expect(await store.renewRunLock({ runId: owner.id, fencingToken: 1, leaseMs: 180 })).toBe(true)
        await sleep(50)
        expect(await store.acquireRunLock({ runId: heir.id, leaseMs: 150 })).toEqual({ kind: "busy" })

        await sleep(170)
        expect(await store.acquireRunLock({ runId: heir.id, leaseMs: 2_000 })).toEqual({
          kind: "granted",
          fencingToken: 2,
        })

        expect(await store.renewRunLock({ runId: owner.id, fencingToken: 1, leaseMs: 5_000 })).toBe(false)
        await store.releaseRunLock({ runId: owner.id, fencingToken: 1 })
        const third = await store.createRun(newRun({ entityKey: "site-1" }), { createdAt: createdAt(1), note: null })
        expect(await store.acquireRunLock({ runId: third.id, leaseMs: 2_000 })).toEqual({ kind: "busy" })
      })
    })
  })
}
