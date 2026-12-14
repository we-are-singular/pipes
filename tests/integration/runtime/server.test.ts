import { createServer as createNetServer } from "node:net"
import { LoggerClass } from "@we-are-singular/logger"
import { afterAll, beforeAll, describe, expect, expectTypeOf, it, vi } from "vitest"
import { z } from "zod"
import {
  defineContext,
  defineStep,
  defineWorkflow,
  NonRetriableError,
  PipeClient,
  PipeServer,
  type PipeCtxInfo,
  type PipeRun,
  type RunEvent,
  type StepEvent,
  type TransitionEvent,
} from "../../../src/index.js"
import { CounterState, expectPipeError, rejectOnAbort, tempSqliteFile, waitForStatus } from "./helpers.js"

vi.setConfig({ testTimeout: 30_000 })

interface AppCtx {
  readonly factor: number
  readonly disposals: string[]
  readonly [Symbol.asyncDispose]?: () => Promise<void>
}

describe("runtime/PipeServer", () => {
  describe("workflow execution", () => {
    let server: PipeServer<any, any>

    // Per-workflow execution traces populated by the single test that triggers each workflow.
    const linearCalls: string[] = []
    const earlyExitRan: string[] = []
    const failDirectiveRan: string[] = []
    const flakyAttempts: number[] = []
    const flakyStartedAt: number[] = []
    const fetchSeen: { infraAttempt: number; attempt: number; at: number }[] = []
    let billingExecutions = 0
    const delayedExecutions: string[] = []
    const pacedExecutions: string[] = []

    beforeAll(async () => {
      const LinearState = z.object({ value: z.number(), label: z.string().optional() })
      const linearStep = defineStep<z.infer<typeof LinearState>, { factor: number }>()

      const linearWf = defineWorkflow({
        id: "linear",
        state: LinearState,
        steps: [
          linearStep({
            id: "double",
            run: ({ state, ctx, recordMetrics }) => {
              linearCalls.push("double")
              recordMetrics({ counters: { passes: 1 } })
              return { doubled: state.value * ctx.factor }
            },
            pipe: ({ output, next }) => next({ value: output.doubled }),
          }),
          linearStep({
            id: "label",
            run: ({ state }) => ({ label: `v${state.value}` }),
            pipe: ({ output, next }) => next({ label: output.label }),
          }),
          linearStep({
            id: "finish",
            run: ({ state, recordMetrics }) => {
              linearCalls.push("finish")
              recordMetrics({ counters: { passes: 1 } })
              return { finalLabel: state.label }
            },
            pipe: ({ next }) => next(),
          }),
        ],
      })

      const earlyExitWf = defineWorkflow({
        id: "early-exit",
        state: CounterState,
        steps: ({ step }) => [
          step("a", {
            run: () => {
              earlyExitRan.push("a")
            },
            pipe: ({ next }) =>
              next(draft => {
                draft.trace.push("a")
              }),
          }),
          step("b", {
            output: z.object({ reason: z.string() }),
            run: () => {
              earlyExitRan.push("b")
              return { reason: "short-circuited" }
            },
            pipe: ({ done }) =>
              done(
                draft => {
                  draft.trace.push("b")
                },
                { note: "finished early at b" }
              ),
          }),
          step("c", {
            run: () => {
              earlyExitRan.push("c")
            },
          }),
        ],
      })

      const failDirectiveWf = defineWorkflow({
        id: "fail-directive",
        state: CounterState,
        steps: ({ step }) => [
          step("score", {
            output: z.object({ score: z.number() }),
            run: () => {
              failDirectiveRan.push("score")
              return { score: 42 }
            },
            pipe: ({ output, fail }) =>
              fail("Score below threshold", {
                code: "low_score",
                patch: draft => {
                  draft.n = output.score
                  draft.trace.push("rejected")
                },
                note: "threshold is 50",
              }),
          }),
          step("publish", {
            run: () => {
              failDirectiveRan.push("publish")
            },
          }),
        ],
      })

      const countdownWf = defineWorkflow({
        id: "countdown",
        state: CounterState,
        steps: ({ step }) => [
          step("check", {
            pipe: ({ state, goto, done }) =>
              state.n < 3
                ? goto("bump")
                : done(draft => {
                    draft.trace.push("done")
                  }),
          }),
          step("bump", {
            pipe: ({ goto }) =>
              goto("check", {
                patch: draft => {
                  draft.n += 1
                },
              }),
          }),
        ],
      })

      const flakyWf = defineWorkflow({
        id: "flaky",
        state: CounterState,
        steps: ({ step }) => [
          step("poll", {
            maxAttempts: 3,
            onExhausted: { goto: "fallback" },
            run: ({ attempt, recordMetrics }) => {
              flakyAttempts.push(attempt)
              flakyStartedAt.push(Date.now())
              recordMetrics({ counters: { polls: 1 } })
              return { pollAttempt: attempt }
            },
            pipe: ({ attempt, retry }) => retry({ note: `not ready on attempt ${attempt}`, delayMs: 25 }),
          }),
          step("fallback", {
            pipe: ({ next }) =>
              next(draft => {
                draft.trace.push("fallback")
              }),
          }),
          step("finish", { pipe: ({ next }) => next() }),
        ],
      })

      const fetchWf = defineWorkflow({
        id: "fetch",
        state: CounterState,
        steps: ({ step }) => [
          step("fetch", {
            retryPolicy: {
              maximumAttempts: 3,
              initialIntervalMs: 30,
              backoffCoefficient: 2,
              maximumIntervalMs: 1_000,
            },
            run: async ({ infraAttempt, attempt }) => {
              fetchSeen.push({ infraAttempt, attempt, at: Date.now() })
              if (infraAttempt === 1) throw new Error("ECONNRESET")
              return { ok: true }
            },
            pipe: ({ next }) =>
              next(draft => {
                draft.trace.push("fetched")
              }),
          }),
          step("save", { pipe: ({ next }) => next() }),
        ],
      })

      const billingWf = defineWorkflow({
        id: "billing",
        state: CounterState,
        steps: ({ step }) => [
          step("bill", {
            retryPolicy: { maximumAttempts: 5 },
            run: () => {
              billingExecutions += 1
              throw new NonRetriableError("Invoice is not approved.", { code: "invoice_not_approved" })
            },
          }),
          step("collect", { pipe: ({ next }) => next() }),
        ],
      })

      const delayedDirectivesWf = defineWorkflow({
        id: "delayed-directives",
        state: CounterState,
        steps: ({ step }) => [
          step("first", {
            output: z.object({ tag: z.string() }),
            run: () => {
              delayedExecutions.push("first")
              return { tag: "from-first" }
            },
            pipe: ({ output, next }) =>
              next(
                draft => {
                  draft.trace.push(output.tag)
                },
                { delayMs: 100 }
              ),
          }),
          step("second", {
            input: z.object({ tag: z.string() }),
            output: z.object({ passed: z.string() }),
            run: ({ input }) => {
              delayedExecutions.push("second")
              return { passed: `${input.tag}->second` }
            },
            pipe: ({ output, goto }) =>
              goto("final", {
                input: { summary: output.passed },
                patch: draft => {
                  draft.trace.push("second")
                },
                delayMs: 100,
              }),
          }),
          step("skipped", {
            run: () => {
              delayedExecutions.push("skipped")
            },
            pipe: ({ done }) => done(),
          }),
          step("final", {
            input: z.object({ summary: z.string() }),
            output: z.object({ completedSummary: z.string() }),
            run: ({ input }) => {
              delayedExecutions.push("final")
              return { completedSummary: `${input.summary}->final` }
            },
            // Last-step next with delayMs > 0 exercises delayed completion (`pendingCompletion`).
            pipe: ({ next }) =>
              next(
                draft => {
                  draft.n = 99
                  draft.trace.push("final")
                },
                { delayMs: 100 }
              ),
          }),
        ],
      })

      const pacedWf = defineWorkflow({
        id: "paced",
        state: CounterState,
        steps: ({ step }) => [
          step("a", {
            run: () => {
              pacedExecutions.push("a")
            },
          }),
          step("pause1", {
            run: () => {
              pacedExecutions.push("pause1")
            },
            pipe: ({ next }) => next(undefined, { delayMs: 50 }),
          }),
          step("b", {
            run: () => {
              pacedExecutions.push("b")
            },
          }),
          step("pause2", {
            run: () => {
              pacedExecutions.push("pause2")
            },
            pipe: ({ next }) => next(undefined, { delayMs: 50 }),
          }),
          step("c", {
            run: () => {
              pacedExecutions.push("c")
            },
          }),
        ],
      })

      const observedWf = defineWorkflow({
        id: "observed",
        state: CounterState,
        steps: ({ step }) => [
          step("only", {
            retryPolicy: { maximumAttempts: 2, initialIntervalMs: 10 },
            run: ({ infraAttempt }) => {
              if (infraAttempt === 1) throw new Error("transient glitch")
            },
            pipe: ({ next }) => next({ n: 1 }),
          }),
        ],
      })

      server = new PipeServer<any, any>({
        workflows: [
          linearWf,
          earlyExitWf,
          failDirectiveWf,
          countdownWf,
          flakyWf,
          fetchWf,
          billingWf,
          delayedDirectivesWf,
          pacedWf,
          observedWf,
        ],
        ctx: () => ({ factor: 3 }),
        logger: { level: "silent" },
      })
      await server.start()
    })

    afterAll(async () => {
      await server.stop()
    })

    const waitDone = (runId: string) => server.client.waitForRun(runId, { pollIntervalMs: 10 })

    it("runs a multi-step workflow from trigger to completion", async () => {
      const { run, created } = await server.client.trigger("linear", { state: { value: 2 }, externalKey: "k-1" })
      expect(created).toBe(true)
      expect(run).toMatchObject({ status: "pending", currentStep: "double", state: { value: 2 }, externalKey: "k-1" })

      const done = await waitDone(run.id)

      expect(done.status).toBe("completed")
      expect(done.state).toEqual({ value: 6, label: "v6" })
      expect(done.output).toEqual({ finalLabel: "v6" })
      expect(done.metrics.counters).toEqual({ passes: 2 })
      expect(done.metrics.stepCount).toBe(3)
      expect(linearCalls).toEqual(["double", "finish"])
      // `next()` on the final step completes the run, so every transition here is a plain `next`.
      const history = await server.client.listHistory(run.id)
      expect(history.data.map(t => t.outcome)).toEqual(["created", "next", "next", "next"])
      expect(history.data.map(t => t.toStep)).toEqual(["double", "label", "finish", null])
      // The diff behind the first step's patch is recorded on its transition.
      expect(history.data[1]?.patches).toEqual([{ op: "replace", path: ["value"], value: 6 }])
      const steps = await server.client.listSteps(run.id)
      expect(steps.data.map(s => [s.stepId, s.status, s.directive, s.output])).toEqual([
        ["double", "succeeded", "next", { doubled: 6 }],
        ["label", "succeeded", "next", { label: "v6" }],
        ["finish", "succeeded", "next", { finalLabel: "v6" }],
      ])
    })

    it("completes immediately on done(patch, { note }) with run.output set and never runs the steps after it", async () => {
      const { run } = await server.client.trigger("early-exit", { state: {} })
      const done = await waitDone(run.id)

      // A finished run stays pointed at the step that finished it and persists its output.
      expect(done).toMatchObject({
        status: "completed",
        currentStep: "b",
        state: { n: 0, trace: ["a", "b"] },
        output: { reason: "short-circuited" },
      })
      expect(earlyExitRan).toEqual(["a", "b"])
      const history = (await server.client.listHistory(run.id)).data
      expect(history.map(t => t.outcome)).toEqual(["created", "next", "done"])
      expect(history[2]?.note).toBe("finished early at b")
    })

    it("commits patch and note atomically on fail(), preserves run() output on the attempt, and terminates as failed", async () => {
      const workflowFailEvents: { workflowId: string; externalKey: string | null; code: string | undefined }[] = []
      const stepAfterEvents: { workflowId: string; externalKey: string | null; directive: string | null }[] = []
      const offAfter = server.hooks.hook("step:after", event => {
        if (event.workflowId === "fail-directive") {
          stepAfterEvents.push({
            workflowId: event.workflowId,
            externalKey: event.externalKey,
            directive: event.outcome.kind === "directive" ? event.outcome.directive.kind : null,
          })
        }
      })
      const offFail = server.hooks.hook("workflow:fail", event => {
        if (event.workflowId === "fail-directive") {
          workflowFailEvents.push({
            workflowId: event.workflowId,
            externalKey: event.externalKey,
            code: event.error?.code,
          })
        }
      })
      try {
        const { run } = await server.client.trigger("fail-directive", { state: {}, externalKey: "cand-9" })
        const failed = await waitDone(run.id)

        expect(failed).toMatchObject({
          status: "failed",
          currentStep: "score",
          state: { n: 42, trace: ["rejected"] },
          output: null,
          error: {
            code: "low_score",
            message: "Score below threshold",
            stepId: "score",
            retryable: false,
          },
        })
        expect(failDirectiveRan).toEqual(["score"])
        expect(stepAfterEvents).toEqual([{ workflowId: "fail-directive", externalKey: "cand-9", directive: "fail" }])
        expect(workflowFailEvents).toEqual([{ workflowId: "fail-directive", externalKey: "cand-9", code: "low_score" }])

        const steps = (await server.client.listSteps(run.id)).data
        expect(steps).toHaveLength(1)
        expect(steps[0]).toMatchObject({
          stepId: "score",
          status: "failed",
          directive: "fail",
          output: { score: 42 },
          errorCode: "low_score",
          errorMessage: "Score below threshold",
        })
        const history = (await server.client.listHistory(run.id)).data
        expect(history.map(t => t.outcome)).toEqual(["created", "fail"])
        expect(history[1]?.note).toBe("threshold is 50")
        expect(history[1]?.patches).toHaveLength(2)
        expect(history[1]?.patches).toEqual(
          expect.arrayContaining([
            { op: "replace", path: ["n"], value: 42 },
            { op: "add", path: ["trace", 0], value: "rejected" },
          ])
        )
      } finally {
        offAfter()
        offFail()
      }
    })

    it("loops between two steps with goto() until a condition is met, counting one visit per arrival", async () => {
      const { run } = await server.client.trigger("countdown", { state: { n: 0 } })
      const done = await waitDone(run.id)

      // `check` is entered at n = 0, 1, 2, 3; `bump` runs once for each of the first three.
      expect(done).toMatchObject({
        status: "completed",
        currentStep: "check",
        state: { n: 3, trace: ["done"] },
        stepVisits: { check: 4, bump: 3 },
        totalTransitions: 7,
      })
      const hops = (await server.client.listHistory(run.id)).data.map(t => [t.fromStep, t.toStep, t.outcome])
      expect(hops).toEqual([
        [null, "check", "created"],
        ["check", "bump", "goto"],
        ["bump", "check", "goto"],
        ["check", "bump", "goto"],
        ["bump", "check", "goto"],
        ["check", "bump", "goto"],
        ["bump", "check", "goto"],
        ["check", null, "done"],
      ])
    })

    it("re-runs a step on retry({ delayMs }) with a backoff and escalates through onExhausted", async () => {
      const { run } = await server.client.trigger("flaky", { state: {} })
      const done = await waitDone(run.id)

      expect(flakyAttempts).toEqual([1, 2, 3])
      // Each retry parked for the requested delay before the next attempt began.
      expect(flakyStartedAt[1]! - flakyStartedAt[0]!).toBeGreaterThanOrEqual(20)
      expect(flakyStartedAt[2]! - flakyStartedAt[1]!).toBeGreaterThanOrEqual(20)
      expect(done).toMatchObject({
        status: "completed",
        state: { n: 0, trace: ["fallback"] },
        error: null,
        metrics: { counters: { polls: 3 } },
      })
      const history = (await server.client.listHistory(run.id)).data
      expect(history.map(t => t.outcome)).toEqual(["created", "retry", "retry", "exhausted", "next", "next"])
      expect(history[1]?.note).toBe("not ready on attempt 1")
      expect(history[3]).toMatchObject({ fromStep: "poll", toStep: "fallback" })
      // Delayed retry attempts record status "succeeded" with their clean output preserved.
      const pollSteps = (await server.client.listSteps(run.id)).data.filter(s => s.stepId === "poll")
      expect(pollSteps.map(s => [s.attempt, s.status, s.directive, s.output])).toEqual([
        [1, "succeeded", "retry", { pollAttempt: 1 }],
        [2, "succeeded", "retry", { pollAttempt: 2 }],
        [3, "succeeded", "retry", { pollAttempt: 3 }],
      ])
    })

    it("retries an uncaught error on its retry policy and records every infrastructure attempt", async () => {
      const { run } = await server.client.trigger("fetch", { state: {} })
      const done = await waitDone(run.id)

      // An infrastructure retry is a new attempt at the same semantic try; the first delay is the policy's interval.
      expect(fetchSeen.map(s => [s.infraAttempt, s.attempt])).toEqual([
        [1, 1],
        [2, 1],
      ])
      expect(fetchSeen[1]!.at - fetchSeen[0]!.at).toBeGreaterThanOrEqual(30)
      expect(done.status).toBe("completed")
      const steps = (await server.client.listSteps(run.id)).data
      expect(steps.map(s => [s.stepId, s.infraAttempt, s.status, s.errorCode])).toEqual([
        ["fetch", 1, "failed", "uncaught_error"],
        ["fetch", 2, "succeeded", null],
        ["save", 1, "succeeded", null],
      ])
      // Infrastructure retries move nothing forward by themselves.
      expect(done.totalTransitions).toBe(2)
    })

    it("fails a run at once on NonRetriableError, whatever the retry policy allows", async () => {
      const { run } = await server.client.trigger("billing", { state: {} })
      const failed = await waitDone(run.id)

      expect(failed).toMatchObject({
        status: "failed",
        currentStep: "bill",
        error: { code: "invoice_not_approved", message: "Invoice is not approved.", stepId: "bill", retryable: false },
      })
      expect(billingExecutions).toBe(1)
      expect((await server.client.listSteps(run.id)).data.map(s => s.stepId)).toEqual(["bill"])
    })

    it("parks in sleeping on delayed next(), goto({ input, delayMs }), and last-step next({ delayMs }) while keeping step status succeeded and clean output", async () => {
      const { run } = await server.client.trigger("delayed-directives", { state: {} })
      const sleepingFirst = await waitForStatus(server.client, run.id, candidate => candidate.status === "sleeping")
      expect(sleepingFirst.state.trace).toContain("from-first")

      // Also observe the last step sleeping before delayed completion settles.
      const sleepingFinal = await waitForStatus(
        server.client,
        run.id,
        candidate => candidate.status === "sleeping" && candidate.state.n === 99
      )
      expect(sleepingFinal.output).toBeNull()

      const done = await waitDone(run.id)
      expect(done).toMatchObject({
        status: "completed",
        state: { n: 99, trace: ["from-first", "second", "final"] },
        output: { completedSummary: "from-first->second->final" },
      })
      expect(delayedExecutions).toEqual(["first", "second", "final"])

      const steps = (await server.client.listSteps(run.id)).data
      expect(steps.map(s => [s.stepId, s.status, s.directive, s.output])).toEqual([
        ["first", "succeeded", "next", { tag: "from-first" }],
        ["second", "succeeded", "goto", { passed: "from-first->second" }],
        ["final", "succeeded", "next", { completedSummary: "from-first->second->final" }],
      ])
    })

    it("executes every step exactly once across the replays that follow each delayed wake-up", async () => {
      const { run } = await server.client.trigger("paced", { state: {} })

      expect((await waitDone(run.id)).status).toBe("completed")
      expect(pacedExecutions).toEqual(["a", "pause1", "b", "pause2", "c"])
    })

    it("fires enriched lifecycle hooks in execution order with workflowId and externalKey, keeping throwing hooks isolated", async () => {
      const events: string[] = []
      const offs = [
        server.hooks.hook("workflow:start", (event: RunEvent) => {
          if (event.workflowId === "observed") events.push(`start:${event.workflowId}:${event.externalKey}`)
        }),
        server.hooks.hook("step:before", (event: StepEvent) => {
          if (event.workflowId === "observed") {
            events.push(`before:${event.workflowId}:${event.externalKey}:${event.stepId}:${event.infraAttempt}`)
            throw new Error("notifier is down")
          }
        }),
        server.hooks.hook("step:error", event => {
          if (event.workflowId === "observed") {
            events.push(`error:${event.workflowId}:${event.externalKey}:${event.stepId}:${event.error.code}`)
          }
        }),
        server.hooks.hook("step:after", (event: StepEvent & { readonly outcome: { readonly kind: string } }) => {
          if (event.workflowId === "observed") {
            events.push(`after:${event.workflowId}:${event.externalKey}:${event.stepId}:${event.outcome.kind}`)
          }
        }),
        server.hooks.hook("step:transition", (event: TransitionEvent) => {
          if (event.workflowId === "observed") {
            events.push(`transition:${event.workflowId}:${event.externalKey}:${event.outcome}`)
          }
        }),
        server.hooks.hook("workflow:complete", event => {
          if (event.workflowId === "observed") events.push(`complete:${event.workflowId}:${event.externalKey}`)
        }),
      ]
      try {
        const { run } = await server.client.trigger("observed", { state: {}, externalKey: "obs-1" })

        expect((await waitDone(run.id)).status).toBe("completed")
        expect(events).toEqual([
          "start:observed:obs-1",
          "before:observed:obs-1:only:1",
          "transition:observed:obs-1:infra_retry",
          "error:observed:obs-1:only:uncaught_error",
          "before:observed:obs-1:only:2",
          "transition:observed:obs-1:next",
          "after:observed:obs-1:only:directive",
          "complete:observed:obs-1",
        ])
      } finally {
        for (const off of offs) off()
      }
    })

    it("shares the server's resolved logger instance with server.api()", async () => {
      const errorSpy = vi.spyOn(server.logger, "error")
      vi.spyOn(server.client, "listWorkflows").mockRejectedValueOnce(new Error("unexpected catalog crash"))
      const api = server.api({ allowUnauthenticated: true })

      const response = await api.request("/v1/workflows")

      expect(response.status).toBe(500)
      expect(errorSpy).toHaveBeenCalledWith(
        "Unhandled error while serving the Pipes API",
        expect.objectContaining({ error: "unexpected catalog crash" })
      )
    })
  })

  // Kept sequential because both tests use `vi.spyOn` and Vitest restores all mocks after each test.
  describe("mocked lifecycle edge cases", () => {
    it("bounds worker drain on failed start() rollback when an in-flight step ignores abort", async () => {
      const started = Promise.withResolvers<void>()
      const hold = Promise.withResolvers<void>()
      let abortReason: unknown = null

      const blocker = createNetServer()
      await new Promise<void>(resolve => blocker.listen(0, "127.0.0.1", resolve))
      const { port } = blocker.address() as { port: number }
      const auth = { type: "bearer", token: "secret" } as const

      const active = new PipeServer({
        workflows: [
          defineWorkflow({
            id: "stubborn-rollback",
            state: CounterState,
            steps: ({ step }) => [
              step("hang", {
                run: async ({ signal }) => {
                  signal.addEventListener("abort", () => {
                    abortReason = signal.reason
                  })
                  started.resolve()
                  await hold.promise
                },
              }),
            ],
          }),
        ],
        http: { port, auth },
        worker: { shutdownMs: 120 },
        logger: { level: "silent" },
      })

      // Wrap api.listen so a step is deterministically in flight before the HTTP bind fails.
      const originalApi = active.api.bind(active)
      vi.spyOn(active, "api").mockImplementation(options => {
        const api = originalApi(options)
        const originalListen = api.listen.bind(api)
        vi.spyOn(api, "listen").mockImplementation(async listenOptions => {
          await active.client.trigger("stubborn-rollback", { state: {} })
          await started.promise
          return originalListen(listenOptions)
        })
        return api
      })

      const beforeFail = Date.now()
      try {
        const failure = await active.start().catch((error: unknown) => error)
        const elapsedMs = Date.now() - beforeFail

        expectPipeError(failure, "http_listen_failed")
        expectPipeError(abortReason, "run_aborted")
        expect(abortReason).toMatchObject({ details: { reason: "shutdown" } })
        expect(elapsedMs).toBeLessThan(3000)
        expect(active.isRunning).toBe(false)
        expect(() => active.client).toThrow(expect.objectContaining({ code: "server_not_started" }))
      } finally {
        hold.resolve()
        await active.stop()
        await new Promise<void>(resolve => blocker.close(() => resolve()))
      }
    })

    it("completes stop() and emits server:stopped even when logger.flush() fails", async () => {
      const events: string[] = []
      const logger = new LoggerClass({ level: "silent" })
      vi.spyOn(logger, "flush").mockImplementation(callback => {
        callback?.(new Error("stdout broken pipe"))
      })
      const active = new PipeServer({
        workflows: [
          defineWorkflow({
            id: "flush-fail",
            state: CounterState,
            steps: ({ step }) => [step("only", { pipe: ({ next }) => next() })],
          }),
        ],
        logger,
        hooks: { "server:stopped": () => events.push("stopped") },
      })
      await active.start()
      try {
        await expect(active.stop()).resolves.toBeUndefined()
        expect(active.isRunning).toBe(false)
        expect(events).toEqual(["stopped"])
      } finally {
        await active.stop()
      }
    })
  })

  describe.concurrent("isolated context and server lifecycles", () => {
    // Longest lifecycle test first so it overlaps with the 1-2s tests under Vitest's concurrency slots.
    it("serializes stop(); start() without awaiting and runs pending work on restart without yielding", async () => {
      const database = tempSqliteFile()
      const workflows = [
        defineWorkflow({
          id: "restartable",
          state: CounterState,
          steps: ({ step }) => [step("only", { pipe: ({ next }) => next({ n: 7 }) })],
        }),
      ]
      const active = new PipeServer({ database, workflows, logger: { level: "silent" } })
      await active.start()
      try {
        // Trigger stop() and start() back-to-back without awaiting stop().
        const stopping = active.stop()
        const restarting = active.start()
        await Promise.all([stopping, restarting])

        expect(active.isRunning).toBe(true)
        const { run } = await active.client.trigger("restartable", { state: {} })
        const done = await active.client.waitForRun(run.id, { pollIntervalMs: 10 })
        expect(done).toMatchObject({ status: "completed", state: { n: 7 } })
        // The step executed on the first attempt without a spurious shutdown_yield sleeping row.
        expect((await active.client.listSteps(run.id)).data.map(s => s.status)).toEqual(["succeeded"])

        // Multi-step interleavings also settle in call order without orphaned resources.
        const s1 = active.stop()
        const r1 = active.start()
        const s2 = active.stop()
        await Promise.all([s1, r1, s2])
        expect(active.isRunning).toBe(false)

        const r2 = active.start()
        const s3 = active.stop()
        const r3 = active.start()
        await Promise.all([r2, s3, r3])
        expect(active.isRunning).toBe(true)
      } finally {
        await active.stop()
      }
    })

    it("disposes per-step ctx() after every step attempt, whether the step returned or threw", async () => {
      const events: string[] = []
      const disposals: string[] = []
      const ctx = defineContext((info: PipeCtxInfo): AppCtx => {
        events.push(`create:${info.stepId}`)
        return {
          factor: 2,
          disposals,
          async [Symbol.asyncDispose]() {
            disposals.push(info.stepId)
            events.push(`dispose:${info.stepId}`)
          },
        }
      })
      const step = defineStep<z.infer<typeof CounterState>, AppCtx>()
      const wf = defineWorkflow({
        id: "resources",
        state: CounterState,
        steps: [
          step({
            id: "ok",
            run: async ({ ctx: app }) => {
              await new Promise(resolve => setTimeout(resolve, 5))
              return { factor: app.factor }
            },
            pipe: ({ output, next }) => next({ n: output.factor }),
          }),
          step({
            id: "boom",
            // Two tries: the first throws, the second passes.
            retryPolicy: { maximumAttempts: 2, initialIntervalMs: 5 },
            run: async ({ infraAttempt }) => {
              if (infraAttempt === 1) throw new Error("disk hiccup")
            },
          }),
          step({
            id: "fatal",
            run: async () => {
              throw new NonRetriableError("nope", { code: "nope" })
            },
          }),
          step({ id: "never", pipe: ({ next }) => next() }),
        ],
      })
      const active = new PipeServer({
        workflows: [wf],
        ctx,
        logger: { level: "silent" },
      })
      await active.start()
      try {
        const { run } = await active.client.trigger("resources", { state: {} })

        expect((await active.client.waitForRun(run.id, { pollIntervalMs: 10 })).status).toBe("failed")
        expect(events).toEqual([
          "create:ok",
          "dispose:ok",
          "create:boom",
          "dispose:boom",
          "create:boom",
          "dispose:boom",
          "create:fatal",
          "dispose:fatal",
        ])
        expect(disposals).toEqual(["ok", "boom", "boom", "fatal"])
      } finally {
        await active.stop()
      }
    })

    it("shares static defineContext({ ... }) across step attempts without per-step disposal and disposes once on stop()", async () => {
      const events: string[] = []
      const staticResource = {
        factor: 5,
        seenSteps: [] as string[],
        async [Symbol.asyncDispose]() {
          events.push("dispose:static")
        },
      }
      const step = defineStep<z.infer<typeof CounterState>, typeof staticResource>()
      const wf = defineWorkflow({
        id: "static-ctx-wf",
        state: CounterState,
        steps: [
          step({
            id: "first",
            run: ({ ctx }) => {
              ctx.seenSteps.push("first")
              events.push("run:first")
              return { factor: ctx.factor }
            },
            pipe: ({ output, next }) => next({ n: output.factor }),
          }),
          step({
            id: "second",
            run: ({ ctx, state }) => {
              ctx.seenSteps.push("second")
              events.push("run:second")
              return { total: state.n + ctx.factor }
            },
            pipe: ({ output, done }) => done({ n: output.total }),
          }),
        ],
      })

      const active = new PipeServer({
        workflows: [wf],
        ctx: defineContext(staticResource),
        logger: { level: "silent" },
      })
      await active.start()
      try {
        const { run } = await active.client.trigger("static-ctx-wf", { state: { n: 0 } })
        const done = await active.client.waitForRun(run.id, { pollIntervalMs: 10 })
        expect(done.state.n).toBe(10)
        expect(staticResource.seenSteps).toEqual(["first", "second"])
        // Must NOT have been disposed between steps or after the run completed!
        expect(events).toEqual(["run:first", "run:second"])

        await active.stop()
        expect(events).toEqual(["run:first", "run:second", "dispose:static"])
      } finally {
        await active.stop()
      }
    })

    it("memoizes two-tier defineContext() once per start/stop cycle under singleflight and resets on restart", async () => {
      const database = tempSqliteFile()
      const serverLogger = new LoggerClass({ level: "silent" })
      const lifecycleLog: string[] = []
      let outerCount = 0

      const twoTierCtx = defineContext(async ({ logger }) => {
        expect(logger).toBe(serverLogger)
        outerCount += 1
        const cycle = outerCount
        lifecycleLog.push(`outer:${cycle}`)
        await new Promise(r => setTimeout(r, 40))

        const inner = ({ stepId, runId }: PipeCtxInfo) => ({
          cycle,
          tag: `${cycle}:${stepId}`,
          async [Symbol.asyncDispose]() {
            lifecycleLog.push(`step-dispose:${cycle}:${stepId}:${runId.slice(0, 4)}`)
          },
        })
        Object.assign(inner, {
          async [Symbol.asyncDispose]() {
            lifecycleLog.push(`inner-dispose:${cycle}`)
          },
        })
        return inner
      })

      const step = defineStep<
        z.infer<typeof CounterState>,
        { cycle: number; tag: string; [Symbol.asyncDispose]: () => Promise<void> }
      >()
      const wf = defineWorkflow({
        id: "two-tier-wf",
        state: CounterState,
        steps: [
          step({
            id: "s1",
            pipe: ({ ctx, next }) => next({ n: ctx.cycle, trace: [ctx.tag] }),
          }),
          step({
            id: "s2",
            pipe: ({ ctx, state, done }) => done({ trace: [...state.trace, ctx.tag] }),
          }),
        ],
      })

      const active = new PipeServer({
        database,
        workflows: [wf],
        ctx: twoTierCtx,
        logger: serverLogger,
        worker: { concurrency: 4 },
      })
      await active.start()
      try {
        // Concurrent runs share one singleflight outer setup.
        const [a, b, c] = await Promise.all([
          active.client.trigger("two-tier-wf", { state: {} }),
          active.client.trigger("two-tier-wf", { state: {} }),
          active.client.trigger("two-tier-wf", { state: {} }),
        ])
        const [doneA, doneB, doneC] = await Promise.all([
          active.client.waitForRun(a.run.id, { pollIntervalMs: 10 }),
          active.client.waitForRun(b.run.id, { pollIntervalMs: 10 }),
          active.client.waitForRun(c.run.id, { pollIntervalMs: 10 }),
        ])

        expect(outerCount).toBe(1)
        expect(doneA.state).toEqual({ n: 1, trace: ["1:s1", "1:s2"] })
        expect(doneB.state).toEqual({ n: 1, trace: ["1:s1", "1:s2"] })
        expect(doneC.state).toEqual({ n: 1, trace: ["1:s1", "1:s2"] })
        expect(lifecycleLog.filter(entry => entry.startsWith("step-dispose:1:"))).toHaveLength(6)
        expect(lifecycleLog).not.toContain("inner-dispose:1")

        // Stop disposes the cached inner closure and resets the cache.
        await active.stop()
        expect(lifecycleLog).toContain("inner-dispose:1")

        // Restarting re-runs outer setup (cycle 2).
        await active.start()
        const restarted = await active.client.trigger("two-tier-wf", { state: {} })
        const doneRestarted = await active.client.waitForRun(restarted.run.id, { pollIntervalMs: 10 })
        expect(outerCount).toBe(2)
        expect(doneRestarted.state).toEqual({ n: 2, trace: ["2:s1", "2:s2"] })

        await active.stop()
        expect(lifecycleLog).toContain("inner-dispose:2")
      } finally {
        await active.stop()
      }
    })

    it("disposes outer two-tier resources returned via Object.assign(innerFn, { [Symbol.asyncDispose] }) on server.stop()", async () => {
      let outerCreated = 0
      let outerDisposed = 0

      const twoTierAssigned = defineContext(async () => {
        outerCreated += 1
        const poolId = `pool-${outerCreated}`
        return Object.assign((info: PipeCtxInfo) => ({ poolId, stepTag: `${poolId}:${info.stepId}` }), {
          async [Symbol.asyncDispose]() {
            outerDisposed += 1
          },
        })
      })

      const step = defineStep<z.infer<typeof CounterState>, { poolId: string; stepTag: string }>()
      const wf = defineWorkflow({
        id: "assigned-two-tier",
        state: CounterState,
        steps: [
          step({
            id: "first",
            pipe: ({ ctx, next }) => next({ n: 1, trace: [ctx.stepTag] }),
          }),
          step({
            id: "second",
            pipe: ({ ctx, state, done }) => done({ trace: [...state.trace, ctx.stepTag] }),
          }),
        ],
      })

      const active = new PipeServer({
        workflows: [wf],
        ctx: twoTierAssigned,
        logger: { level: "silent" },
      })
      await active.start()
      try {
        const { run } = await active.client.trigger("assigned-two-tier", { state: {} })
        const completed = await active.client.waitForRun(run.id, { pollIntervalMs: 10 })

        expect(completed.status).toBe("completed")
        expect(completed.state).toEqual({ n: 1, trace: ["pool-1:first", "pool-1:second"] })
        expect(outerCreated).toBe(1)
        expect(outerDisposed).toBe(0)

        await active.stop()
        expect(outerDisposed).toBe(1)
      } finally {
        await active.stop()
      }
    })

    it("fails immediately with definition_error without retrying when a two-tier outer ctx reads per-step properties", async () => {
      let outerInvocations = 0
      const brokenTwoTier = defineContext(async ({ signal }) => {
        outerInvocations += 1
        expect(signal.aborted).toBe(false)
        return () => ({ ok: true })
      })
      const step = defineStep<z.infer<typeof CounterState>, { ok: boolean }>()
      const wf = defineWorkflow({
        id: "broken-two-tier",
        state: CounterState,
        steps: [
          step({
            id: "only",
            retryPolicy: { maximumAttempts: 4, initialIntervalMs: 10 },
            pipe: ({ next }) => next(),
          }),
        ],
      })

      const active = new PipeServer({
        workflows: [wf],
        ctx: brokenTwoTier,
        logger: { level: "silent" },
      })
      await active.start()
      try {
        const { run } = await active.client.trigger("broken-two-tier", { state: {} })
        const failed = await active.client.waitForRun(run.id, { pollIntervalMs: 10 })

        expect(outerInvocations).toBe(1)
        expect(failed).toMatchObject({
          status: "failed",
          currentStep: "only",
          error: { code: "definition_error", stepId: "only", retryable: false },
        })
      } finally {
        await active.stop()
      }
    })

    it("recovers when two-tier outer setup rejects transiently on attempt 1 and retries under step retryPolicy", async () => {
      let outerAttempts = 0
      const flakyTwoTier = defineContext(async () => {
        outerAttempts += 1
        const current = outerAttempts
        await new Promise(r => setTimeout(r, 25))
        if (current === 1) {
          throw new Error("vault temporarily unreachable")
        }
        return ({ stepId }: PipeCtxInfo) => ({ initAttempt: current, stepId })
      })

      const step = defineStep<z.infer<typeof CounterState>, { initAttempt: number; stepId: string }>()
      const wf = defineWorkflow({
        id: "flaky-two-tier",
        state: CounterState,
        steps: [
          step({
            id: "boot",
            retryPolicy: { maximumAttempts: 2, initialIntervalMs: 15 },
            pipe: ({ ctx, done }) => done({ n: ctx.initAttempt, trace: [`${ctx.initAttempt}:${ctx.stepId}`] }),
          }),
        ],
      })

      const active = new PipeServer({
        workflows: [wf],
        ctx: flakyTwoTier,
        logger: { level: "silent" },
        worker: { concurrency: 2 },
      })
      await active.start()
      try {
        const [first, second] = await Promise.all([
          active.client.trigger("flaky-two-tier", { state: {} }),
          active.client.trigger("flaky-two-tier", { state: {} }),
        ])
        const [doneFirst, doneSecond] = await Promise.all([
          active.client.waitForRun(first.run.id, { pollIntervalMs: 10 }),
          active.client.waitForRun(second.run.id, { pollIntervalMs: 10 }),
        ])

        expect(outerAttempts).toBe(2)
        expect(doneFirst).toMatchObject({ status: "completed", state: { n: 2, trace: ["2:boot"] } })
        expect(doneSecond).toMatchObject({ status: "completed", state: { n: 2, trace: ["2:boot"] } })
      } finally {
        await active.stop()
      }
    })

    it("fails immediately without retrying when two-tier outer setup throws NonRetriableError", async () => {
      let outerAttempts = 0
      const fatalTwoTier = defineContext(async () => {
        outerAttempts += 1
        throw new NonRetriableError("Invalid API credentials", { code: "invalid_credentials" })
      })

      const wf = defineWorkflow({
        id: "fatal-two-tier",
        state: CounterState,
        steps: ({ step }) => [
          step("boot", {
            retryPolicy: { maximumAttempts: 4, initialIntervalMs: 10 },
            pipe: ({ done }) => done(),
          }),
        ],
      })

      const active = new PipeServer({
        workflows: [wf],
        ctx: fatalTwoTier,
        logger: { level: "silent" },
      })
      await active.start()
      try {
        const { run } = await active.client.trigger("fatal-two-tier", { state: {} })
        const failed = await active.client.waitForRun(run.id, { pollIntervalMs: 10 })

        expect(outerAttempts).toBe(1)
        expect(failed).toMatchObject({
          status: "failed",
          currentStep: "boot",
          error: {
            code: "invalid_credentials",
            message: "Invalid API credentials",
            stepId: "boot",
            retryable: false,
          },
        })
      } finally {
        await active.stop()
      }
    })

    it("serves typed PipeClient.http<typeof server>() end-to-end against a running PipeServer", async () => {
      const auth = { type: "bearer", token: "v2-secret" } as const
      const wf = defineWorkflow({
        id: "typed-http",
        state: CounterState,
        steps: ({ step }) => [step("inc", { pipe: ({ state, done }) => done({ n: state.n + 10, trace: ["http"] }) })],
      })
      const active = new PipeServer({
        workflows: [wf],
        http: { port: 0, auth },
        logger: { level: "silent" },
      })
      await active.start()
      try {
        const remote = PipeClient.http<typeof active>({
          baseUrl: active.address!.url,
          token: "v2-secret",
        })
        const { run } = await remote.trigger("typed-http", { state: { n: 32 } })
        expectTypeOf(run).toEqualTypeOf<PipeRun<z.infer<typeof CounterState>, "inc", null, null>>()

        const done = await remote.waitForRun<"typed-http">(run.id, { pollIntervalMs: 10 })
        expect(done.state).toEqual({ n: 42, trace: ["http"] })
      } finally {
        await active.stop()
      }
    })

    it("stops mid-step without failing the run and finishes it after a restart", async () => {
      const database = tempSqliteFile()
      let firstIncarnation = true
      const tailSignalStates: boolean[] = []
      const workflows = [
        defineWorkflow({
          id: "resumable",
          state: CounterState,
          steps: ({ step }) => [
            step("block", {
              // The first time this step runs, it works until the server asks it to yield.
              run: async ({ signal }) => {
                if (firstIncarnation) await rejectOnAbort(signal)
              },
              pipe: ({ next }) =>
                next(draft => {
                  draft.trace.push("block")
                }),
            }),
            step("tail", {
              run: ({ signal }) => {
                tailSignalStates.push(signal.aborted)
              },
            }),
          ],
        }),
      ]
      const lifecycle: string[] = []
      let active = new PipeServer<any, any>({
        database,
        workflows,
        logger: { level: "silent" },
        hooks: {
          "server:stopping": () => lifecycle.push("stopping"),
          "server:stopped": () => lifecycle.push("stopped"),
        },
      })
      await active.start()
      let runId: string
      try {
        const { run } = await active.client.trigger("resumable", { state: {} })
        runId = run.id
        const running = await waitForStatus(active.client, runId, candidate => candidate.status === "running")
        expect(running.currentStep).toBe("block")

        const stoppedAt = Date.now()
        await active.stop()

        expect(Date.now() - stoppedAt).toBeLessThan(5_000)
        expect(active.isRunning).toBe(false)
        expect(lifecycle).toEqual(["stopping", "stopped"])
      } finally {
        await active.stop()
      }
      firstIncarnation = false

      // The same database, a new server: the parked run is picked up and completed.
      active = new PipeServer({ database, workflows, logger: { level: "silent" } })
      await active.start()
      try {
        const done = await active.client.waitForRun(runId, { pollIntervalMs: 10 })

        expect(done).toMatchObject({
          status: "completed",
          error: null,
          state: { n: 0, trace: ["block"] },
          currentStep: "tail",
        })
        // The step started over on the new server with a signal that had not been aborted.
        expect(tailSignalStates).toEqual([false])
        const steps = (await active.client.listSteps(runId)).data
        expect(steps.map(s => [s.stepId, s.status])).toEqual([
          ["block", "sleeping"],
          ["block", "succeeded"],
          ["tail", "succeeded"],
        ])
      } finally {
        await active.stop()
      }
    })

    it("treats start() and stop() as idempotent and refuses to hand out a client before it runs", async () => {
      const active = new PipeServer({
        workflows: [
          defineWorkflow({
            id: "noop",
            state: CounterState,
            steps: ({ step }) => [step("only", { pipe: ({ next }) => next() })],
          }),
        ],
        logger: { level: "silent" },
      })
      try {
        expect(active.isRunning).toBe(false)
        expect(() => active.client).toThrow(expect.objectContaining({ code: "server_not_started" }))
        await active.stop()

        const first = active.start()
        expect(active.start()).toBe(first)
        await first
        expect(active.isRunning).toBe(true)

        const stopping = active.stop()
        expect(active.stop()).toBe(stopping)
        await stopping
        expect(active.isRunning).toBe(false)
        await active.stop()

        // A stopped server can be started again.
        await active.start()
        expect(active.isRunning).toBe(true)
      } finally {
        await active.stop()
      }
    })

    it("rolls back everything it opened when the database cannot be opened", async () => {
      const active = new PipeServer({
        database: { sqlite: "/nonexistent-directory/pipes/state.db" },
        workflows: [
          defineWorkflow({
            id: "noop",
            state: CounterState,
            steps: ({ step }) => [step("only", { pipe: ({ next }) => next() })],
          }),
        ],
        logger: { level: "silent" },
      })

      const failure = await active.start().catch((error: unknown) => error)

      expectPipeError(failure, "database_unavailable")
      expect(active.isRunning).toBe(false)
      await expect(active.stop()).resolves.toBeUndefined()
    })

    it("rolls back everything it opened when its HTTP port is taken, and hands out nothing afterwards", async () => {
      const blocker = createNetServer()
      await new Promise<void>(resolve => blocker.listen(0, "127.0.0.1", resolve))
      const { port } = blocker.address() as { port: number }
      const auth = { type: "bearer", token: "secret" } as const
      const active = new PipeServer({
        workflows: [
          defineWorkflow({
            id: "noop",
            state: CounterState,
            steps: ({ step }) => [step("only", { pipe: ({ next }) => next() })],
          }),
        ],
        http: { port, auth },
        logger: { level: "silent" },
      })

      try {
        const failure = await active.start().catch((error: unknown) => error)
        await new Promise<void>(resolve => blocker.close(() => resolve()))

        expectPipeError(failure, "http_listen_failed")
        expect(active.isRunning).toBe(false)
        expect(active.address).toBeNull()
        // Everything was closed again, so nothing may be handed out over it.
        expect(() => active.client).toThrow(expect.objectContaining({ code: "server_not_started" }))
        expect(() => active.api({ auth })).toThrow(expect.objectContaining({ code: "server_not_started" }))

        // The rollback leaves the server as it was, so it can still be started.
        await active.start()
        expect(active.isRunning).toBe(true)
      } finally {
        await active.stop()
      }
    })

    it("preserves caller-owned static ctx during failed-start rollback so a subsequent start() succeeds, then disposes once on stop()", async () => {
      const blocker = createNetServer()
      await new Promise<void>(resolve => blocker.listen(0, "127.0.0.1", resolve))
      const { port } = blocker.address() as { port: number }
      const auth = { type: "bearer", token: "secret" } as const

      let disposed = 0
      const sharedResource = {
        value: 42,
        async [Symbol.asyncDispose]() {
          disposed += 1
        },
      }
      const step = defineStep<z.infer<typeof CounterState>, typeof sharedResource>()
      const wf = defineWorkflow({
        id: "static-rollback",
        state: CounterState,
        steps: [
          step({
            id: "read",
            pipe: ({ ctx, done }) => done({ n: ctx.value }),
          }),
        ],
      })

      const active = new PipeServer({
        workflows: [wf],
        ctx: defineContext(sharedResource),
        http: { port, auth },
        logger: { level: "silent" },
      })
      try {
        const failure = await active.start().catch((error: unknown) => error)
        await new Promise<void>(resolve => blocker.close(() => resolve()))

        expectPipeError(failure, "http_listen_failed")
        expect(disposed).toBe(0)

        await active.start()
        const { run } = await active.client.trigger("static-rollback", { state: {} })
        const completed = await active.client.waitForRun(run.id, { pollIntervalMs: 10 })
        expect(completed).toMatchObject({ status: "completed", state: { n: 42 } })
        expect(disposed).toBe(0)

        await active.stop()
        expect(disposed).toBe(1)
      } finally {
        await active.stop()
      }
    })

    it("refuses duplicate workflows and a transition budget the engine cannot record", () => {
      const built = defineWorkflow({
        id: "same",
        state: CounterState,
        steps: ({ step }) => [step("only", { pipe: ({ next }) => next() })],
      })
      const unaffordable = defineWorkflow({
        id: "hungry",
        state: CounterState,
        maxTransitions: 900,
        steps: ({ step }) => [step("loop", { pipe: ({ next }) => next() })],
      })

      expect(() => new PipeServer({ workflows: [built, built] })).toThrow(
        expect.objectContaining({ code: "invalid_config" })
      )
      expect(() => new PipeServer({ workflows: [unaffordable] })).toThrow(
        expect.objectContaining({ code: "invalid_config", details: expect.objectContaining({ workflowId: "hungry" }) })
      )
    })

    it("infers application context and workflow tuple directly on new PipeServer({ workflows, ctx }) with zero type args", async () => {
      const step = defineStep<z.infer<typeof CounterState>, AppCtx>()
      const wf = defineWorkflow({
        id: "bound",
        state: CounterState,
        steps: [
          step({
            id: "double",
            pipe: ({ ctx: app, next }) =>
              next(draft => {
                draft.n *= app.factor
              }),
          }),
        ],
      })
      const bound = new PipeServer({
        workflows: [wf],
        ctx: defineContext(() => ({ factor: 2, disposals: [] })),
        logger: { level: "silent" },
      })
      expect(bound).toBeInstanceOf(PipeServer)
      await bound.start()
      try {
        const { run } = await bound.client.trigger("bound", { state: { n: 21 } })

        expect((await bound.client.waitForRun(run.id, { pollIntervalMs: 10 })).state).toEqual({ n: 42, trace: [] })
      } finally {
        await bound.stop()
      }
    })

    it("closes PipeApi listeners created via server.api() when server.stop() runs", async () => {
      const active = new PipeServer({
        workflows: [
          defineWorkflow({
            id: "api-tracked",
            state: CounterState,
            steps: ({ step }) => [step("only", { pipe: ({ next }) => next() })],
          }),
        ],
        logger: { level: "silent" },
      })
      await active.start()
      try {
        const api = active.api({ allowUnauthenticated: true })
        await api.listen({ port: 0 })
        const url = api.address!.url
        expect((await fetch(`${url}/health`)).status).toBe(200)

        await active.stop()

        expect(api.address).toBeNull()
        await expect(fetch(`${url}/health`)).rejects.toThrow()
      } finally {
        await active.stop()
      }
    })
  })
})
