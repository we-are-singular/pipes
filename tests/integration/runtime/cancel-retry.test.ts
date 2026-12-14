import { afterEach, describe, expect, it, vi } from "vitest"
import { z } from "zod"
import { defineWorkflow, NonRetriableError, PipeError, PipeServer, type RunEvent } from "../../../src/index.js"
import { deferred, expectPipeError, waitForStatus } from "./helpers.js"

vi.setConfig({ testTimeout: 30_000 })

const JobState = z.object({
  n: z.number().int().default(0),
  trace: z.array(z.string()).default([]),
})

describe("runtime/cancel and retry", () => {
  let server: PipeServer<any, any> | null = null

  afterEach(async () => {
    await server?.stop()
    server = null
  })

  /** A step that notices it was aborted but keeps working a little, then returns a result anyway. */
  function buildStubborn() {
    const started = deferred()
    const observed: { aborted: boolean; reason: string | null }[] = []
    const workflows = [
      defineWorkflow({
        id: "stubborn",
        state: JobState,
        steps: ({ step }) => [
          step("work", {
            run: async ({ signal, next }) => {
              started.resolve()
              const reason = await new Promise<unknown>(resolve => {
                signal.addEventListener("abort", () => resolve(signal.reason), { once: true })
              })
              observed.push({
                aborted: signal.aborted,
                reason:
                  reason instanceof PipeError
                    ? ((reason.details as { reason?: string } | undefined)?.reason ?? null)
                    : null,
              })
              // Work that outlives the abort, ending in a result that must never be applied.
              await new Promise(resolve => setTimeout(resolve, 120))
              return next({ n: 99 })
            },
          }),
        ],
      }),
    ]
    return { workflows, started, observed }
  }

  /** `a` -> `b` -> `c`. Every step appends its name to the state's trace; `b` fails while `fail()` says so. */
  function buildThreeStep(fail: () => boolean) {
    const ran: string[] = []
    const visit = (stepName: string) => {
      ran.push(stepName)
    }
    const workflows = [
      defineWorkflow({
        id: "three-step",
        state: JobState,
        steps: ({ step }) => [
          step("a", {
            run: ({ next }) => {
              visit("a")
              return next(draft => {
                draft.trace.push("a")
              })
            },
          }),
          step("b", {
            run: ({ next }) => {
              visit("b")
              if (fail()) throw new NonRetriableError("Payment declined.", { code: "payment_declined" })
              return next(draft => {
                draft.trace.push("b")
              })
            },
          }),
          step("c", {
            run: ({ next }) => {
              visit("c")
              return next(draft => {
                draft.trace.push("c")
              })
            },
          }),
        ],
      }),
    ]
    return { workflows, ran }
  }

  it("cancels a running step: aborts its signal and never lets a late result undo the cancel", async () => {
    const cancelEvents: string[] = []
    const postCommitEvents: string[] = []
    const { workflows, started, observed } = buildStubborn()
    server = new PipeServer({
      logger: { level: "silent" },
      workflows,
      hooks: {
        "workflow:cancel": (event: RunEvent) => cancelEvents.push(`${event.runId}:${event.status}`),
        "workflow:complete": () => postCommitEvents.push("workflow:complete"),
        "step:after": () => postCommitEvents.push("step:after"),
        "step:transition": () => postCommitEvents.push("step:transition"),
      },
    })
    await server.start()
    const { run } = await server.client.trigger("stubborn", { state: {} })
    await started.promise
    await waitForStatus(server.client, run.id, candidate => candidate.status === "running")

    const canceled = await server.client.cancel(run.id)

    expect(canceled).toMatchObject({ id: run.id, status: "canceled", currentStep: "work", error: null })
    expect(canceled.finishedAt).not.toBeNull()
    expect(observed).toEqual([{ aborted: true, reason: "cancel" }])
    expect(cancelEvents).toEqual([`${run.id}:canceled`])

    // The step finishes later and offers a result; the run stays canceled and never emits completion hooks.
    await new Promise(resolve => setTimeout(resolve, 400))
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
  })

  it("reports a repeated cancel of the same run without announcing it twice", async () => {
    const cancelEvents: string[] = []
    const { workflows, started } = buildStubborn()
    server = new PipeServer({
      logger: { level: "silent" },
      workflows,
      hooks: { "workflow:cancel": () => cancelEvents.push("canceled") },
    })
    await server.start()
    const { run } = await server.client.trigger("stubborn", { state: {} })
    await started.promise

    const first = await server.client.cancel(run.id)
    const second = await server.client.cancel(run.id)

    expect(second.status).toBe("canceled")
    expect(second.finishedAt).toBe(first.finishedAt)
    expect(cancelEvents).toEqual(["canceled"])
  })

  it("cancels a run parked on a wait, which can then no longer receive signals", async () => {
    server = new PipeServer({
      logger: { level: "silent" },
      workflows: [
        defineWorkflow({
          id: "parked",
          state: JobState,
          steps: ({ step }) => [
            step("gate", {
              run: ({ waitFor, signalName, next }) => (signalName === null ? waitFor("go") : next({ n: 1 })),
            }),
          ],
        }),
      ],
    })
    await server.start()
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
    await new Promise(resolve => setTimeout(resolve, 300))
    expect((await server.client.getRun(run.id)).status).toBe("canceled")
  })

  it("refuses to cancel a run that already finished", async () => {
    const { workflows } = buildThreeStep(() => false)
    server = new PipeServer({ logger: { level: "silent" }, workflows })
    await server.start()
    const { run } = await server.client.trigger("three-step", { state: {} })
    await server.client.waitForRun(run.id)

    const failure = await server.client.cancel(run.id).catch((error: unknown) => error)

    expectPipeError(failure, "run_finished", 409)
    expect((await server.client.getRun(run.id)).status).toBe("completed")
  })

  it("retries a failed run as a new, linked run that starts from the step that failed", async () => {
    let failing = true
    const { workflows, ran } = buildThreeStep(() => failing)
    server = new PipeServer({ logger: { level: "silent" }, workflows })
    await server.start()
    const { run: failedRun } = await server.client.trigger("three-step", { state: {} })
    const failed = await server.client.waitForRun(failedRun.id)
    expect(failed).toMatchObject({ status: "failed", currentStep: "b", state: { trace: ["a"] } })
    const failedHistory = (await server.client.listHistory(failedRun.id)).data.length
    failing = false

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
    const done = await server.client.waitForRun(retried.id)
    expect(done).toMatchObject({ status: "completed", state: { trace: ["a", "b", "c"] } })
    // `a` ran once in the failed run and was not repeated in the retry.
    expect(ran).toEqual(["a", "b", "b", "c"])

    // The failed run is history, untouched by the retry.
    const original = await server.client.getRun(failedRun.id)
    expect(original).toMatchObject({ status: "failed", currentStep: "b", retriedFromRunId: null })
    expect((await server.client.listHistory(failedRun.id)).data).toHaveLength(failedHistory)
    const firstEntry = (await server.client.listHistory(retried.id)).data[0]
    expect(firstEntry).toMatchObject({ outcome: "created", note: `Retry of run "${failedRun.id}".` })
  })

  it("retries with a corrected state, a chosen start step, and a note", async () => {
    let failing = true
    const { workflows, ran } = buildThreeStep(() => failing)
    server = new PipeServer({ logger: { level: "silent" }, workflows })
    await server.start()
    const { run } = await server.client.trigger("three-step", { state: {} })
    await server.client.waitForRun(run.id)
    failing = false

    const retried = await server.client.retry(run.id, {
      patch: { n: 5 },
      startAt: "a",
      note: "Operator restart after fixing the card.",
    })

    expect(retried).toMatchObject({ currentStep: "a", state: { n: 5, trace: ["a"] } })
    const done = await server.client.waitForRun(retried.id)
    // Starting again from `a` runs `a` a second time on top of the trace the failed run left behind.
    expect(done.state).toEqual({ n: 5, trace: ["a", "a", "b", "c"] })
    expect(ran).toEqual(["a", "b", "a", "b", "c"])
    expect((await server.client.listHistory(retried.id)).data[0]?.note).toBe("Operator restart after fixing the card.")
  })

  it("retries a canceled run from the step it was canceled on", async () => {
    const firstIncarnation: { release?: () => void } = {}
    let block = true
    server = new PipeServer({
      logger: { level: "silent" },
      workflows: [
        defineWorkflow({
          id: "canceled",
          state: JobState,
          steps: ({ step }) => [
            // The first incarnation finishes only when the test releases it, after the run was canceled.
            step("hold", {
              run: async () => {
                if (block) {
                  await new Promise<void>(resolve => {
                    firstIncarnation.release = resolve
                  })
                }
                return { n: 1 }
              },
            }),
          ],
        }),
      ],
    })
    await server.start()
    const { run } = await server.client.trigger("canceled", { state: {} })
    await waitForStatus(server.client, run.id, candidate => candidate.status === "running")
    await server.client.cancel(run.id)
    firstIncarnation.release?.()
    block = false

    const retried = await server.client.retry(run.id)

    expect(retried).toMatchObject({ status: "pending", currentStep: "hold", retriedFromRunId: run.id })
    expect((await server.client.waitForRun(retried.id)).state).toEqual({ n: 1, trace: [] })
  })

  it("rejects a retry whose patch fails the state schema or whose start step does not exist", async () => {
    const { workflows } = buildThreeStep(() => true)
    server = new PipeServer({ logger: { level: "silent" }, workflows })
    await server.start()
    const { run } = await server.client.trigger("three-step", { state: {} })
    await server.client.waitForRun(run.id)

    const badPatch = await server.client
      .retry(run.id, { patch: { n: "many" as unknown as number } })
      .catch((error: unknown) => error)
    const badStep = await server.client.retry(run.id, { startAt: "nope" }).catch((error: unknown) => error)

    expectPipeError(badPatch, "state_validation_failed")
    expectPipeError(badStep, "invalid_request", 400)
    expect((await server.client.listRuns({ workflowId: "three-step" })).data).toHaveLength(1)
  })

  it("refuses to retry a run that has neither failed nor been canceled", async () => {
    const started = deferred()
    const hold = deferred()
    let executions = 0
    server = new PipeServer({
      logger: { level: "silent" },
      workflows: [
        defineWorkflow({
          id: "mixed",
          state: JobState,
          steps: ({ step }) => [
            step("only", {
              // Only the first run is held in `running`, for as long as the test needs.
              run: async ({ next }) => {
                if (executions++ === 0) {
                  started.resolve()
                  await hold.promise
                }
                return next()
              },
            }),
          ],
        }),
      ],
    })
    await server.start()
    const running = (await server.client.trigger("mixed", { state: {} })).run
    await started.promise
    const finished = (await server.client.trigger("mixed", { state: {} })).run
    await server.client.waitForRun(finished.id)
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

    hold.resolve()
    expect((await server.client.waitForRun(running.id)).status).toBe("completed")
  })

  it("lets a retried run keep its external key even when keys are unique", async () => {
    let failing = true
    const { workflows } = buildThreeStep(() => failing)
    server = new PipeServer({ logger: { level: "silent" }, uniqueExternalKey: true, workflows })
    await server.start()
    const { run } = await server.client.trigger("three-step", { state: {}, externalKey: "order-1" })
    await server.client.waitForRun(run.id)
    failing = false

    // A retry continues the same piece of work; it is not a second run competing for the key.
    const retried = await server.client.retry(run.id)

    expect(retried.externalKey).toBe("order-1")
    expect((await server.client.waitForRun(retried.id)).status).toBe("completed")
    // A genuinely new run for the key is still refused.
    expectPipeError(
      await server.client.trigger("three-step", { state: {}, externalKey: "order-1" }).catch((error: unknown) => error),
      "duplicate_external_key",
      409
    )
  })

  it("waits out a backoff again when the step retries after it was woken from a wait", async () => {
    const backoffMs = 1_000
    // When each run of `review` began.
    const startedAt: number[] = []
    const workflows = [
      defineWorkflow({
        id: "flaky-review",
        state: JobState,
        steps: ({ step }) => [
          step("review", {
            maxAttempts: 3,
            run: ({ waitFor, retry, next }) => {
              const runSoFar = startedAt.push(Date.now())
              // Back off, park for a signal, and once woken back off again before getting it right.
              if (runSoFar === 1 || runSoFar === 3) return retry({ delayMs: backoffMs })
              if (runSoFar === 2) return waitFor("go")
              return next()
            },
          }),
        ],
      }),
    ]
    server = new PipeServer({ logger: { level: "silent" }, workflows })
    await server.start()
    const { run } = await server.client.trigger("flaky-review", { state: {} })
    await waitForStatus(server.client, run.id, candidate => candidate.status === "waiting")

    await server.client.signal(run.id, "go")
    const done = await server.client.waitForRun(run.id)

    expect(done.status).toBe("completed")
    expect(startedAt).toHaveLength(4)
    // Generous with the wake-up, strict about the backoff: a skipped one shows up as a few milliseconds.
    expect(startedAt[1]! - startedAt[0]!).toBeGreaterThanOrEqual(backoffMs - 100)
    expect(startedAt[3]! - startedAt[2]!).toBeGreaterThanOrEqual(backoffMs - 100)
  })
})
