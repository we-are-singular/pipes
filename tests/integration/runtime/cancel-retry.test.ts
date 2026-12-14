import { afterAll, beforeAll, describe, expect, it, vi } from "vitest"
import { z } from "zod"
import {
  defineWorkflow,
  NonRetriableError,
  PipeClient,
  PipeError,
  type PipeServer,
  type RunEvent,
} from "../../../src/index.js"
import { deferred, expectPipeError, startPipeServer, tempSqliteFile, waitForStatus, withPipeServer } from "./helpers.js"

vi.setConfig({ testTimeout: 30_000 })

const JobState = z.object({
  n: z.number().int().default(0),
  trace: z.array(z.string()).default([]),
})

/** `a` -> `b` -> `c`. Every step appends its name to the state's trace; `b` fails while `fail(externalKey)` says so. */
function buildThreeStep(fail: (key: string | null) => boolean, ran?: Map<string, string[]>) {
  const visit = (key: string | null, stepName: string) => {
    if (!ran || !key) return
    const list = ran.get(key) ?? []
    list.push(stepName)
    ran.set(key, list)
  }
  return defineWorkflow({
    id: "three-step",
    state: JobState,
    steps: ({ step }) => [
      step("a", {
        run: ({ externalKey }) => {
          visit(externalKey, "a")
        },
        pipe: ({ next }) =>
          next(draft => {
            draft.trace.push("a")
          }),
      }),
      step("b", {
        run: ({ externalKey }) => {
          visit(externalKey, "b")
          if (fail(externalKey)) throw new NonRetriableError("Payment declined.", { code: "payment_declined" })
        },
        pipe: ({ next }) =>
          next(draft => {
            draft.trace.push("b")
          }),
      }),
      step("c", {
        run: ({ externalKey }) => {
          visit(externalKey, "c")
        },
        pipe: ({ next }) =>
          next(draft => {
            draft.trace.push("c")
          }),
      }),
    ],
  })
}

describe("runtime/cancel and retry", () => {
  describe("shared server", () => {
    let server: PipeServer<any, any>

    // Per-test trackers keyed by externalKey so all workflows can share one PipeServer cleanly.
    const stubbornTrackers = new Map<
      string,
      {
        started: ReturnType<typeof deferred<void>>
        finished: ReturnType<typeof deferred<void>>
        observed: { aborted: boolean; reason: string | null }[]
      }
    >()
    const threeStepFailKeys = new Set<string>()
    const threeStepRan = new Map<string, string[]>()

    const canceledHold: { release?: () => void; block: boolean } = { block: true }
    const mixedStarted = deferred()
    const mixedHold = deferred()
    let mixedExecutions = 0
    const backoffMs = 150
    const flakyStartedAt: number[] = []
    let failTypedStepB = true

    beforeAll(async () => {
      const stubbornWf = defineWorkflow({
        id: "stubborn",
        state: JobState,
        steps: ({ step }) => [
          step("work", {
            run: async ({ externalKey, signal }) => {
              const tracker = externalKey ? stubbornTrackers.get(externalKey) : undefined
              tracker?.started.resolve()
              const reason = await new Promise<unknown>(resolve => {
                signal.addEventListener("abort", () => resolve(signal.reason), { once: true })
              })
              tracker?.observed.push({
                aborted: signal.aborted,
                reason:
                  reason instanceof PipeError
                    ? ((reason.details as { reason?: string } | undefined)?.reason ?? null)
                    : null,
              })
              // Work that outlives the abort, ending in a result that must never be applied.
              await new Promise(resolve => setTimeout(resolve, 50))
              tracker?.finished.resolve()
            },
            pipe: ({ next }) => next({ n: 99 }),
          }),
        ],
      })

      const parkedWf = defineWorkflow({
        id: "parked",
        state: JobState,
        steps: ({ step }) => [
          step("gate", {
            pipe: ({ waitFor, signalName, next }) => (signalName === undefined ? waitFor("go") : next({ n: 1 })),
          }),
        ],
      })

      const canceledWf = defineWorkflow({
        id: "canceled",
        state: JobState,
        steps: ({ step }) => [
          // The first incarnation finishes only when the test releases it, after the run was canceled.
          step("hold", {
            run: async () => {
              if (canceledHold.block) {
                await new Promise<void>(resolve => {
                  canceledHold.release = resolve
                })
              }
              return { n: 1 }
            },
            pipe: ({ output, next }) => next({ n: output.n }),
          }),
        ],
      })

      const mixedWf = defineWorkflow({
        id: "mixed",
        state: JobState,
        steps: ({ step }) => [
          step("only", {
            // Only the first run is held in `running`, for as long as the test needs.
            run: async () => {
              if (mixedExecutions++ === 0) {
                mixedStarted.resolve()
                await mixedHold.promise
              }
            },
          }),
        ],
      })

      const flakyReviewWf = defineWorkflow({
        id: "flaky-review",
        state: JobState,
        steps: ({ step }) => [
          step("review", {
            maxAttempts: 3,
            pipe: ({ waitFor, retry, next }) => {
              const runSoFar = flakyStartedAt.push(Date.now())
              // Back off, park for a signal, and once woken back off again before getting it right.
              if (runSoFar === 1 || runSoFar === 3) return retry({ delayMs: backoffMs })
              if (runSoFar === 2) return waitFor("go")
              return next()
            },
          }),
        ],
      })

      const typedRetryWf = defineWorkflow({
        id: "typed-retry",
        state: JobState,
        steps: ({ step }) => [
          step("a", {
            input: z.object({ seed: z.number().int() }),
            output: z.object({ token: z.string() }),
            run: ({ input }) => ({ token: `tok-${input.seed}` }),
            pipe: ({ input, next }) =>
              next(d => {
                d.trace.push(`a:${input.seed}`)
              }),
          }),
          step("b", {
            input: z.object({ token: z.string() }),
            output: z.object({ verdict: z.string() }),
            run: ({ input }) => {
              if (failTypedStepB) throw new NonRetriableError("B failed", { code: "b_failed" })
              return { verdict: `ok:${input.token}` }
            },
            pipe: ({ input, next }) =>
              next(d => {
                d.trace.push(`b:${input.token}`)
              }),
          }),
          step("c", {
            input: z.object({ verdict: z.string() }),
            output: z.object({ final: z.string() }),
            run: ({ input }) => ({ final: `done:${input.verdict}` }),
            pipe: ({ input, next }) =>
              next(d => {
                d.trace.push(`c:${input.verdict}`)
              }),
          }),
        ],
      })

      server = await startPipeServer({
        workflows: [
          stubbornWf,
          parkedWf,
          buildThreeStep(key => key !== null && threeStepFailKeys.has(key), threeStepRan),
          canceledWf,
          mixedWf,
          flakyReviewWf,
          typedRetryWf,
        ],
      })
    })

    afterAll(async () => {
      await server.stop()
    })

    const waitDone = (runId: string) => server.client.waitForRun(runId, { pollIntervalMs: 10 })

    it("cancels a running step: aborts its signal and never lets a late result undo the cancel", async () => {
      const cancelEvents: string[] = []
      const postCommitEvents: string[] = []
      const key = "stubborn-1"
      const tracker = {
        started: deferred(),
        finished: deferred(),
        observed: [] as { aborted: boolean; reason: string | null }[],
      }
      stubbornTrackers.set(key, tracker)

      const offCancel = server.hooks.hook("workflow:cancel", (event: RunEvent) => {
        if (event.externalKey === key) cancelEvents.push(`${event.runId}:${event.status}`)
      })
      const offComplete = server.hooks.hook("workflow:complete", event => {
        if (event.externalKey === key) postCommitEvents.push("workflow:complete")
      })
      const offAfter = server.hooks.hook("step:after", event => {
        if (event.externalKey === key) postCommitEvents.push("step:after")
      })
      const offTransition = server.hooks.hook("step:transition", event => {
        if (event.externalKey === key) postCommitEvents.push("step:transition")
      })

      try {
        const { run } = await server.client.trigger("stubborn", { state: {}, externalKey: key })
        await tracker.started.promise
        await waitForStatus(server.client, run.id, candidate => candidate.status === "running")

        const canceled = await server.client.cancel(run.id)

        expect(canceled).toMatchObject({ id: run.id, status: "canceled", currentStep: "work", error: null })
        expect(canceled.finishedAt).not.toBeNull()
        expect(tracker.observed).toEqual([{ aborted: true, reason: "cancel" }])
        expect(cancelEvents).toEqual([`${run.id}:canceled`])

        // The step finishes later and offers a result; the run stays canceled and never emits completion hooks.
        await tracker.finished.promise
        await new Promise(resolve => setTimeout(resolve, 60))
        const settled = await server.client.getRun(run.id)
        expect(settled).toMatchObject({
          status: "canceled",
          transitionSeq: 0,
          state: { n: 0, trace: [] },
          finishedAt: canceled.finishedAt,
        })
        expect(postCommitEvents).toEqual([])
        expect((await server.client.listSteps(run.id)).data.map(step => [step.stepId, step.status])).toEqual([
          ["work", "canceled"],
        ])
      } finally {
        offCancel()
        offComplete()
        offAfter()
        offTransition()
        stubbornTrackers.delete(key)
      }
    })

    it("reports a repeated cancel of the same run without announcing it twice", async () => {
      const cancelEvents: string[] = []
      const key = "stubborn-repeat"
      const tracker = {
        started: deferred(),
        finished: deferred(),
        observed: [] as { aborted: boolean; reason: string | null }[],
      }
      stubbornTrackers.set(key, tracker)
      const offCancel = server.hooks.hook("workflow:cancel", event => {
        if (event.externalKey === key) cancelEvents.push("canceled")
      })

      try {
        const { run } = await server.client.trigger("stubborn", { state: {}, externalKey: key })
        await tracker.started.promise

        const first = await server.client.cancel(run.id)
        const second = await server.client.cancel(run.id)

        expect(second.status).toBe("canceled")
        expect(second.finishedAt).toBe(first.finishedAt)
        expect(cancelEvents).toEqual(["canceled"])
        await tracker.finished.promise
      } finally {
        offCancel()
        stubbornTrackers.delete(key)
      }
    })

    it("cancels a run parked on a wait, which can then no longer receive signals", async () => {
      const { run } = await server.client.trigger("parked", { state: {} })
      await waitForStatus(server.client, run.id, candidate => candidate.status === "waiting")

      const canceled = await server.client.cancel(run.id)

      expect(canceled).toMatchObject({ status: "canceled", waiting: null, currentStep: "gate" })
      expectPipeError(
        await server.client.signal(run.id, "go", { ok: true }).catch((error: unknown) => error),
        "run_finished",
        410
      )
      // The engine side was canceled too: nothing is left to wake, so the run cannot move.
      await new Promise(resolve => setTimeout(resolve, 80))
      expect((await server.client.getRun(run.id)).status).toBe("canceled")
    })

    it("refuses to cancel a run that already finished", async () => {
      const { run } = await server.client.trigger("three-step", { state: {}, externalKey: "finish-ok" })
      await waitDone(run.id)

      const failure = await server.client.cancel(run.id).catch((error: unknown) => error)

      expectPipeError(failure, "run_finished", 409)
      expect((await server.client.getRun(run.id)).status).toBe("completed")
    })

    it("retries a failed run as a new, linked run that starts from the step that failed", async () => {
      const key = "retry-failed"
      threeStepFailKeys.add(key)
      const { run: failedRun } = await server.client.trigger("three-step", { state: {}, externalKey: key })
      const failed = await waitDone(failedRun.id)
      expect(failed).toMatchObject({ status: "failed", currentStep: "b", state: { trace: ["a"] } })
      const failedHistory = (await server.client.listHistory(failedRun.id)).data.length
      threeStepFailKeys.delete(key)

      const retried = await server.client.retry(failedRun.id)

      expect(retried).toMatchObject({
        status: "pending",
        retriedFromRunId: failedRun.id,
        workflowId: "three-step",
        currentStep: "b",
        // The state is the one the failed run stopped with.
        state: { n: 0, trace: ["a"] },
      })
      expect(retried.id).not.toBe(failedRun.id)
      const done = await waitDone(retried.id)
      expect(done).toMatchObject({ status: "completed", state: { trace: ["a", "b", "c"] } })
      // `a` ran once in the failed run and was not repeated in the retry.
      expect(threeStepRan.get(key)).toEqual(["a", "b", "b", "c"])

      // The failed run is history, untouched by the retry.
      const original = await server.client.getRun(failedRun.id)
      expect(original).toMatchObject({ status: "failed", currentStep: "b", retriedFromRunId: null })
      expect((await server.client.listHistory(failedRun.id)).data).toHaveLength(failedHistory)
      const firstEntry = (await server.client.listHistory(retried.id)).data[0]
      expect(firstEntry).toMatchObject({ outcome: "created", note: `Retry of run "${failedRun.id}".` })
    })

    it("retries with a corrected state, a chosen start step, and a note", async () => {
      const key = "retry-corrected"
      threeStepFailKeys.add(key)
      const { run } = await server.client.trigger("three-step", { state: {}, externalKey: key })
      await waitDone(run.id)
      threeStepFailKeys.delete(key)

      const retried = await server.client.retry(run.id, {
        patch: { n: 5 },
        startAt: "a",
        note: "Operator restart after fixing the card.",
      })

      expect(retried).toMatchObject({ currentStep: "a", state: { n: 5, trace: ["a"] } })
      const done = await waitDone(retried.id)
      // Starting again from `a` runs `a` a second time on top of the trace the failed run left behind.
      expect(done.state).toEqual({ n: 5, trace: ["a", "a", "b", "c"] })
      expect(threeStepRan.get(key)).toEqual(["a", "b", "a", "b", "c"])
      expect((await server.client.listHistory(retried.id)).data[0]?.note).toBe(
        "Operator restart after fixing the card."
      )
    })

    it("retries a canceled run from the step it was canceled on", async () => {
      const { run } = await server.client.trigger("canceled", { state: {} })
      await waitForStatus(server.client, run.id, candidate => candidate.status === "running")
      await server.client.cancel(run.id)
      canceledHold.release?.()
      canceledHold.block = false

      const retried = await server.client.retry(run.id)

      expect(retried).toMatchObject({ status: "pending", currentStep: "hold", retriedFromRunId: run.id })
      expect((await waitDone(retried.id)).state).toEqual({ n: 1, trace: [] })
    })

    it("rejects a retry whose patch fails the state schema or whose start step does not exist", async () => {
      const key = "retry-invalid"
      threeStepFailKeys.add(key)
      const { run } = await server.client.trigger("three-step", { state: {}, externalKey: key })
      await waitDone(run.id)

      const badPatch = await server.client
        .retry(run.id, { patch: { n: "many" as unknown as number } })
        .catch((error: unknown) => error)
      const badStep = await server.client.retry(run.id, { startAt: "nope" }).catch((error: unknown) => error)

      expectPipeError(badPatch, "state_validation_failed")
      expectPipeError(badStep, "invalid_request", 400)
      expect((await server.client.listRuns({ workflowId: "three-step", externalKey: key })).data).toHaveLength(1)
    })

    it("refuses to retry a run that has neither failed nor been canceled", async () => {
      const running = (await server.client.trigger("mixed", { state: {} })).run
      await mixedStarted.promise
      const finished = (await server.client.trigger("mixed", { state: {} })).run
      await waitDone(finished.id)
      const stillRunning = await server.client.getRun(running.id)
      expect(stillRunning.status).toBe("running")

      // `pending`, `running`, `waiting`, and `sleeping` are all "not failed or canceled"; so is `completed`.
      for (const [runId, status] of [
        [running.id, "running"],
        [finished.id, "completed"],
      ] as const) {
        const failure = await server.client.retry(runId).catch((error: unknown) => error)
        expect(failure).toMatchObject({ code: "run_not_retryable", status: 409, details: { status } })
      }

      mixedHold.resolve()
      expect((await waitDone(running.id)).status).toBe("completed")
    })

    it("waits out a backoff again when the step retries after it was woken from a wait", async () => {
      const { run } = await server.client.trigger("flaky-review", { state: {} })
      await waitForStatus(server.client, run.id, candidate => candidate.status === "waiting")

      await server.client.signal(run.id, "go")
      const done = await waitDone(run.id)

      expect(done.status).toBe("completed")
      expect(flakyStartedAt).toHaveLength(4)
      // Generous with the wake-up, strict about the backoff: a skipped one shows up as a few milliseconds.
      expect(flakyStartedAt[1]! - flakyStartedAt[0]!).toBeGreaterThanOrEqual(backoffMs - 30)
      expect(flakyStartedAt[3]! - flakyStartedAt[2]!).toBeGreaterThanOrEqual(backoffMs - 30)
    })

    it("replays original run input at steps[0], replays getLastStepInput at startAt, accepts input overrides, and rejects missing/invalid retry input eagerly", async () => {
      const { run } = await server.client.trigger("typed-retry", { input: { seed: 7 } })
      const failed = await waitDone(run.id)
      expect(failed).toMatchObject({ status: "failed", currentStep: "b", input: { seed: 7 } })

      // Step "c" never ran and requires `{ verdict: string }` -> eager 400 step_input_missing.
      const missingForNeverRun = await server.client.retry(run.id, { startAt: "c" }).catch((error: unknown) => error)
      expectPipeError(missingForNeverRun, "step_input_missing", 400)

      // Invalid explicit input override -> eager 400 step_input_invalid.
      const invalidOverride = await server.client
        .retry(run.id, { startAt: "b", input: { token: 123 } })
        .catch((error: unknown) => error)
      expectPipeError(invalidOverride, "step_input_invalid", 400)

      failTypedStepB = false

      // Default retry resumes at "b" and automatically replays `getLastStepInput(run.id, "b")` (`{ token: "tok-7" }`).
      const replayedB = await server.client.retry(run.id)
      const doneB = await waitDone(replayedB.id)
      expect(doneB).toMatchObject({
        status: "completed",
        input: { token: "tok-7" },
        output: { final: "done:ok:tok-7" },
        state: { trace: ["a:7", "b:tok-7", "c:ok:tok-7"] },
      })

      // Explicit `startAt: "a"` without `input` replays `originalRun.input` (`{ seed: 7 }`).
      const replayedA = await server.client.retry(run.id, { startAt: "a" })
      const doneA = await waitDone(replayedA.id)
      expect(doneA).toMatchObject({
        status: "completed",
        input: { seed: 7 },
        output: { final: "done:ok:tok-7" },
        state: { trace: ["a:7", "a:7", "b:tok-7", "c:ok:tok-7"] },
      })

      // Explicit `input` override replaces the stored input for `startAt: "c"` (even though "c" never ran).
      const overrideC = await server.client.retry(run.id, {
        startAt: "c",
        input: { verdict: "manual" },
      })
      const doneC = await waitDone(overrideC.id)
      expect(doneC).toMatchObject({
        status: "completed",
        input: { verdict: "manual" },
        output: { final: "done:manual" },
        state: { trace: ["a:7", "c:manual"] },
      })
    })
  })

  it("lets a retried run keep its externalKey under overlap: 'reject' after failure and blocks overlapping triggers while active", async () => {
    let failing = true
    const workflow = defineWorkflow({
      id: "three-step-reject",
      state: JobState,
      overlap: "reject",
      steps: ({ step }) => [
        step("a", {
          pipe: ({ next }) =>
            next(draft => {
              draft.trace.push("a")
            }),
        }),
        step("b", {
          run: () => {
            if (failing) throw new NonRetriableError("Payment declined.", { code: "payment_declined" })
          },
          pipe: ({ waitFor, signalName, next }) =>
            signalName === undefined
              ? waitFor("release")
              : next(draft => {
                  draft.trace.push("b")
                }),
        }),
      ],
    })
    await withPipeServer({ workflows: [workflow] }, async server => {
      const { run } = await server.client.trigger("three-step-reject", { state: {}, externalKey: "order-1" })
      expect((await server.client.waitForRun(run.id, { pollIntervalMs: 10 })).status).toBe("failed")
      failing = false

      // After terminal failure, retry reuses the externalKey and becomes the active run for "order-1".
      const retried = await server.client.retry(run.id)
      expect(retried.externalKey).toBe("order-1")
      await waitForStatus(server.client, retried.id, current => current.status === "waiting")

      // While the retried run is active, a competing trigger for the same key is rejected with 409 external_key_conflict.
      expectPipeError(
        await server.client
          .trigger("three-step-reject", { state: {}, externalKey: "order-1" })
          .catch((error: unknown) => error),
        "external_key_conflict",
        409
      )

      await server.client.signal(retried.id, "release", {})
      expect((await server.client.waitForRun(retried.id, { pollIntervalMs: 10 })).status).toBe("completed")

      // Once completed, a fresh run for the same key succeeds.
      const fresh = await server.client.trigger("three-step-reject", { state: {}, externalKey: "order-1" })
      expect(fresh.created).toBe(true)
      await server.client.cancel(fresh.run.id)
    })
  })

  it("evaluates workflow.key() with entry step input on mid-workflow retry and accepts explicit externalKey on mid-workflow trigger", async () => {
    let failPay = true
    const claimWf = defineWorkflow({
      id: "claim-flow",
      state: z.object({ paid: z.boolean().default(false) }),
      steps: ({ step }) => [
        step("screen", {
          input: z.object({ claimId: z.string().transform(s => s.trim().toLowerCase()) }),
          output: z.object({ amountCents: z.number() }),
          run: () => ({ amountCents: 4200 }),
        }),
        step("pay", {
          input: z.object({ amountCents: z.number() }),
          output: z.object({ receipt: z.string() }),
          run: ({ input }) => {
            if (failPay) throw new NonRetriableError("Declined.", { code: "payment_declined" })
            return { receipt: `rcpt:${input.amountCents}` }
          },
          pipe: ({ done }) => done({ paid: true }),
        }),
      ],
      key: ({ input }) => `claim:${input.claimId}`,
    })

    await withPipeServer({ workflows: [claimWf] }, async server => {
      // Entry trigger derives key from steps[0].input, then fails on mid-workflow step "pay".
      const first = await server.client.trigger("claim-flow", { input: { claimId: "  CLM-99 " } })
      expect(first.run.externalKey).toBe("claim:clm-99")
      const failed = await server.client.waitForRun(first.run.id, { pollIntervalMs: 10 })
      expect(failed).toMatchObject({ status: "failed", currentStep: "pay" })

      // Retrying from step "pay" must pass steps[0]'s recorded input to workflow.key(), not "pay"'s PaymentOrder input.
      failPay = false
      const retried = await server.client.retry(first.run.id)
      expect(retried.externalKey).toBe("claim:clm-99")
      expect(await server.client.waitForRun(retried.id, { pollIntervalMs: 10 })).toMatchObject({
        status: "completed",
        output: { receipt: "rcpt:4200" },
        state: { paid: true },
      })

      // Mid-workflow trigger with startAt: "pay" skips entry key() and honors explicit externalKey.
      const midTrigger = await server.client.trigger("claim-flow", {
        startAt: "pay",
        input: { amountCents: 9900 },
        externalKey: "claim:mid-direct",
      })
      expect(midTrigger.run.externalKey).toBe("claim:mid-direct")
      expect(await server.client.waitForRun(midTrigger.run.id, { pollIntervalMs: 10 })).toMatchObject({
        status: "completed",
        output: { receipt: "rcpt:9900" },
      })
    })
  })

  it("never double-transforms non-idempotent same-shape input schemas across fail->retry, pending-cancel->retry, and mid-workflow steps", async () => {
    let failStepA = true
    let failStepB = true
    const observedA: number[] = []
    const observedB: number[] = []
    const transformWf = defineWorkflow({
      id: "same-shape-transform",
      state: JobState,
      steps: ({ step }) => [
        step("scale-a", {
          input: z.number().transform(n => n * 100),
          output: z.number(),
          run: ({ input }) => {
            observedA.push(input)
            if (failStepA) throw new NonRetriableError("Fail scale-a", { code: "scale_a_failed" })
            return input / 100
          },
        }),
        step("scale-b", {
          input: z.number().transform(n => n * 100),
          output: z.number(),
          run: ({ input }) => {
            observedB.push(input)
            if (failStepB) throw new NonRetriableError("Fail scale-b", { code: "scale_b_failed" })
            return input
          },
        }),
      ],
    })

    // 1) trigger(5) -> pending-cancel -> retry() (using PipeClient.open with no worker so run stays pending)
    const dbPath = tempSqliteFile()
    const directClient = await PipeClient.open({
      workflows: [transformWf],
      database: { sqlite: dbPath },
      logger: { level: "silent" },
    })
    let pendingRetriedId: string
    try {
      const { run: pending } = await directClient.trigger("same-shape-transform", { input: 5 })
      expect(pending.input).toBe(500)
      await directClient.cancel(pending.id)
      const pendingRetried = await directClient.retry(pending.id)
      expect(pendingRetried.input).toBe(500)
      pendingRetriedId = pendingRetried.id
    } finally {
      await directClient.close()
    }

    await withPipeServer({ workflows: [transformWf], database: { sqlite: dbPath } }, async server => {
      // The pending-canceled retry runs scale-a with 500 (never 50000) and fails scale-a.
      const firstFailed = await server.client.waitForRun(pendingRetriedId, { pollIntervalMs: 10 })
      expect(firstFailed.status).toBe("failed")
      expect(observedA).toEqual([500])
      expect((await server.client.listSteps(pendingRetriedId)).data[0]?.input).toBe(500)

      // 2) trigger(5) -> fail at scale-a -> retry() -> scale-a receives 500 (never 50000),
      //    then scale-b receives 5 -> transforms once to 500, fails, and listSteps records 500!
      failStepA = false
      const retriedA = await server.client.retry(pendingRetriedId)
      expect(retriedA.input).toBe(500)
      const failedAtB = await server.client.waitForRun(retriedA.id, { pollIntervalMs: 10 })
      expect(failedAtB).toMatchObject({ status: "failed", currentStep: "scale-b" })
      expect(observedA).toEqual([500, 500])
      expect(observedB).toEqual([500])

      // Both scale-a AND mid-workflow scale-b record their validated/transformed input (500) in listSteps().
      const stepsAtB = (await server.client.listSteps(retriedA.id)).data
      expect(stepsAtB.map(s => [s.stepId, s.input])).toEqual([
        ["scale-a", 500],
        ["scale-b", 500],
      ])

      // 3) retry() from failed mid-workflow scale-b -> receives 500 (never 50000)!
      failStepB = false
      const retriedB = await server.client.retry(retriedA.id)
      expect(retriedB.input).toBe(500)
      const completed = await server.client.waitForRun(retriedB.id, { pollIntervalMs: 10 })
      expect(completed).toMatchObject({ status: "completed", input: 500, output: 500 })
      expect(observedB).toEqual([500, 500])
    })
  })
})
