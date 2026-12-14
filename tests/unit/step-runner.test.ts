import { createNoopLogger } from "@we-are-singular/logger"
import { describe, expect, it } from "vitest"
import { z } from "zod"
import { createStepHelpers } from "../../src/core/directives.js"
import {
  createInitialMachineState,
  reduceSignalReceived,
  reduceStepOutcome,
  reduceWaitTimeout,
} from "../../src/core/reducer.js"
import { validateInitialState } from "../../src/core/state.js"
import { executeStepAttempt, type StepAbortReason } from "../../src/core/step-runner.js"
import { NonRetriableError, PipeError, defineStep, defineWorkflow } from "../../src/index.js"

const State = z.object({
  id: z.string(),
  value: z.number().default(0),
  note: z.string().optional(),
})

const TS = "2026-12-12T00:00:00.000Z"

describe("core/step-runner", () => {
  it("evaluates input -> run -> output -> pipe -> Immer -> Standard Schema and aggregates generic metrics cleanly", async () => {
    const step = defineStep<z.infer<typeof State>, { multiplier: number }>()
    const compute = step({
      id: "compute",
      input: z.object({ factor: z.number().default(2) }),
      output: z.object({ doubled: z.number() }),
      run: async ({ input, state, ctx, recordMetrics }) => {
        recordMetrics({
          counters: { llmCalls: 1, inputTokens: 120 },
          spans: [{ name: "llm.draft", durationMs: 40, attrs: { model: "test-model" } }],
          meta: { traceRef: "tr_1" },
        })
        return { doubled: state.value * ctx.multiplier * input.factor }
      },
      pipe: ({ input, output, next, recordMetrics }) => {
        recordMetrics({
          counters: { llmCalls: 1, outputTokens: 80 },
          spans: [{ name: "qa.check", durationMs: 5 }],
          meta: { passed: true },
        })
        return next(
          draft => {
            draft.value = output.doubled
            draft.note = `computed:x${input.factor}`
          },
          { note: "ok" }
        )
      },
    })
    const finish = step({ id: "finish", run: () => {} })
    const built = defineWorkflow({ id: "calc", state: State, steps: [compute, finish] })
    const init = await validateInitialState(State, { id: "r1", value: 7 })
    const machine = createInitialMachineState(built, init, { input: {} })

    const outcome = await executeStepAttempt({
      workflow: built,
      step: built.stepMap.compute,
      machine,
      runId: "run_1",
      externalKey: "r1",
      ctx: { multiplier: 3 },
      logger: createNoopLogger(),
      signal: new AbortController().signal,
    })

    expect(outcome.kind).toBe("directive")
    if (outcome.kind === "directive") {
      expect(outcome.phase).toBe("run")
      expect(outcome.input).toEqual({ factor: 2 })
      expect(outcome.output).toEqual({ doubled: 42 })
      expect(outcome.directive).toEqual({ kind: "next", delayMs: null, note: "ok" })
      expect(outcome.state).toEqual({ id: "r1", value: 42, note: "computed:x2" })
      expect(outcome.metrics?.counters).toEqual({ llmCalls: 2, inputTokens: 120, outputTokens: 80 })
      expect(outcome.metrics?.spans).toHaveLength(2)
      expect(outcome.metrics?.meta).toEqual({ traceRef: "tr_1", passed: true })
    }
    // Critical invariant: crossing JSON serialization must preserve the exact outcome cleanly.
    expect(JSON.parse(JSON.stringify(outcome))).toEqual(outcome)
  })

  it("defaults run-only steps to next() forwarding output and supports pipe-only steps with output undefined", async () => {
    const built = defineWorkflow({
      id: "run-and-pipe-only",
      state: State,
      steps: ({ step }) => [
        step("produce", {
          run: ({ state }) => ({ summary: `${state.id}:${state.value}` }),
        }),
        step("routeOnly", {
          pipe: ({ input, output, next }) => {
            expect(output).toBeUndefined()
            return next({ note: `forwarded:${JSON.stringify(input)}` })
          },
        }),
      ],
    })
    const init = await validateInitialState(State, { id: "r1", value: 9 })

    const out1 = await executeStepAttempt({
      workflow: built,
      step: built.stepMap.produce,
      machine: createInitialMachineState(built, init, { startAt: "produce" }),
      runId: "run_1",
      externalKey: null,
      ctx: {},
      logger: createNoopLogger(),
      signal: new AbortController().signal,
    })
    expect(out1.kind).toBe("directive")
    if (out1.kind === "directive") {
      expect(out1.directive).toEqual({ kind: "next", delayMs: null, note: null })
      expect(out1.output).toEqual({ summary: "r1:9" })
    }

    const m2 = reduceStepOutcome(built, createInitialMachineState(built, init), out1, TS).machine
    expect(m2.currentStep).toBe("routeOnly")
    expect(m2.activeInput).toEqual({ summary: "r1:9" })

    const out2 = await executeStepAttempt({
      workflow: built,
      step: built.stepMap.routeOnly,
      machine: m2,
      runId: "run_1",
      externalKey: null,
      ctx: {},
      logger: createNoopLogger(),
      signal: new AbortController().signal,
    })
    expect(out2.kind).toBe("directive")
    if (out2.kind === "directive") {
      expect(out2.output).toBeUndefined()
      expect(out2.state.note).toBe('forwarded:{"summary":"r1:9"}')
    }
  })

  it("validates step.input and step.output terminally before running downstream handlers", async () => {
    let runCalls = 0
    let pipeCalls = 0
    const retryPolicy = { maximumAttempts: 3, initialIntervalMs: 100 }
    const built = defineWorkflow({
      id: "io-validation",
      state: State,
      steps: ({ step }) => [
        step("needsInput", {
          retryPolicy,
          input: z.object({ topic: z.string().min(2) }),
          run: ({ input }) => {
            runCalls += 1
            return { ok: input.topic }
          },
        }),
        step("badSchemaOut", {
          retryPolicy,
          output: z.object({ ok: z.boolean() }),
          run: () => ({ ok: "nope" as unknown as boolean }),
          pipe: ({ next }) => {
            pipeCalls += 1
            return next()
          },
        }),
        step("badJsonOut", {
          retryPolicy,
          run: () => ({ when: new Date() }),
          pipe: ({ next }) => {
            pipeCalls += 1
            return next()
          },
        }),
        step("runReturnsDirective", {
          retryPolicy,
          run: () => createStepHelpers().next() as unknown as void,
        }),
        step("pipeReturnsPlain", {
          retryPolicy,
          pipe: () => ({ notADirective: true }) as unknown as ReturnType<ReturnType<typeof createStepHelpers>["next"]>,
        }),
      ],
    })
    const init = await validateInitialState(State, { id: "r1" })

    // Missing required input -> step_input_missing (non-retriable) before calling run()
    const missingRes = await executeStepAttempt({
      workflow: built,
      step: built.stepMap.needsInput,
      machine: createInitialMachineState(built, init, { startAt: "needsInput" }),
      runId: "run_1",
      externalKey: null,
      ctx: {},
      logger: createNoopLogger(),
      signal: new AbortController().signal,
    })
    expect(missingRes).toMatchObject({ kind: "failed", error: { code: "step_input_missing", retryable: false } })

    // Invalid schema input -> step_input_invalid (non-retriable) before calling run()
    const invalidRes = await executeStepAttempt({
      workflow: built,
      step: built.stepMap.needsInput,
      machine: createInitialMachineState(built, init, { startAt: "needsInput", input: { topic: "x" } }),
      runId: "run_1",
      externalKey: null,
      ctx: {},
      logger: createNoopLogger(),
      signal: new AbortController().signal,
    })
    expect(invalidRes).toMatchObject({ kind: "failed", error: { code: "step_input_invalid", retryable: false } })

    // Non-JSON input -> step_input_invalid before calling run()
    const nonJsonInRes = await executeStepAttempt({
      workflow: built,
      step: built.stepMap.needsInput,
      machine: createInitialMachineState(built, init, { startAt: "needsInput", input: { topic: "ok", d: new Date() } }),
      runId: "run_1",
      externalKey: null,
      ctx: {},
      logger: createNoopLogger(),
      signal: new AbortController().signal,
    })
    expect(nonJsonInRes).toMatchObject({ kind: "failed", error: { code: "step_input_invalid", retryable: false } })
    expect(runCalls).toBe(0)

    // Invalid schema output -> step_output_invalid before calling pipe()
    const badOutRes = await executeStepAttempt({
      workflow: built,
      step: built.stepMap.badSchemaOut,
      machine: createInitialMachineState(built, init, { startAt: "badSchemaOut" }),
      runId: "run_1",
      externalKey: null,
      ctx: {},
      logger: createNoopLogger(),
      signal: new AbortController().signal,
    })
    expect(badOutRes).toMatchObject({ kind: "failed", error: { code: "step_output_invalid", retryable: false } })

    // Non-JSON output -> step_output_invalid before calling pipe()
    const badJsonOutRes = await executeStepAttempt({
      workflow: built,
      step: built.stepMap.badJsonOut,
      machine: createInitialMachineState(built, init, { startAt: "badJsonOut" }),
      runId: "run_1",
      externalKey: null,
      ctx: {},
      logger: createNoopLogger(),
      signal: new AbortController().signal,
    })
    expect(badJsonOutRes).toMatchObject({ kind: "failed", error: { code: "step_output_invalid", retryable: false } })
    expect(pipeCalls).toBe(0)

    // run() returning branded directive -> invalid_directive
    const runDirRes = await executeStepAttempt({
      workflow: built,
      step: built.stepMap.runReturnsDirective,
      machine: createInitialMachineState(built, init, { startAt: "runReturnsDirective" }),
      runId: "run_1",
      externalKey: null,
      ctx: {},
      logger: createNoopLogger(),
      signal: new AbortController().signal,
    })
    expect(runDirRes).toMatchObject({ kind: "failed", error: { code: "invalid_directive", retryable: false } })

    // pipe() returning plain object -> invalid_directive
    const pipePlainRes = await executeStepAttempt({
      workflow: built,
      step: built.stepMap.pipeReturnsPlain,
      machine: createInitialMachineState(built, init, { startAt: "pipeReturnsPlain" }),
      runId: "run_1",
      externalKey: null,
      ctx: {},
      logger: createNoopLogger(),
      signal: new AbortController().signal,
    })
    expect(pipePlainRes).toMatchObject({ kind: "failed", error: { code: "invalid_directive", retryable: false } })
  })

  it("resumes directly into pipe() without re-running run() across chained waitFor() and onTimeout: retry", async () => {
    let runCalls = 0
    const pipeObserved: Array<{
      input: unknown
      output: unknown
      signalName: string | undefined
      signalData: unknown
      timedOutSignal: string | undefined
    }> = []

    const built = defineWorkflow({
      id: "wait-pipe-resume",
      state: State,
      steps: ({ step }) => [
        step("gate", {
          input: z.object({ prompt: z.string() }),
          output: z.object({ draft: z.string() }),
          run: ({ input }) => {
            runCalls += 1
            return { draft: `draft:${input.prompt}` }
          },
          pipe: ({ input, output, signalName, signalData, timedOutSignal, waitFor, next }) => {
            pipeObserved.push({ input, output, signalName, signalData, timedOutSignal })
            if (!signalName && !timedOutSignal) {
              return waitFor("first_approval", { timeoutMs: 5_000, onTimeout: "retry" })
            }
            if (timedOutSignal === "first_approval") {
              return waitFor("second_approval", { timeoutMs: 5_000, onTimeout: "fail" })
            }
            return next({ note: `${output.draft}:${signalName}:${JSON.stringify(signalData)}` })
          },
        }),
      ],
    })
    const init = await validateInitialState(State, { id: "r1" })
    const m0 = createInitialMachineState(built, init, { input: { prompt: "hello" } })

    // Initial run -> parks on first_approval
    const out1 = await executeStepAttempt({
      workflow: built,
      step: built.stepMap.gate,
      machine: m0,
      runId: "run_1",
      externalKey: null,
      ctx: {},
      logger: createNoopLogger(),
      signal: new AbortController().signal,
    })
    expect(out1.kind).toBe("directive")
    expect(runCalls).toBe(1)

    const waited1 = reduceStepOutcome(built, m0, out1, TS).machine
    expect(waited1.status).toBe("waiting")
    expect(waited1.resumePhase).toBe("pipe")
    expect(waited1.parkedOutput).toEqual({ draft: "draft:hello" })

    // Timeout with onTimeout: "retry" -> enters pipe() directly with timedOutSignal, does NOT re-run run()
    const timedOut = reduceWaitTimeout(built, waited1, "2026-12-12T00:00:05.000Z").machine
    expect(timedOut.resumePhase).toBe("pipe")
    expect(timedOut.timedOutSignal).toBe("first_approval")

    const out2 = await executeStepAttempt({
      workflow: built,
      step: built.stepMap.gate,
      machine: timedOut,
      runId: "run_1",
      externalKey: null,
      ctx: {},
      logger: createNoopLogger(),
      signal: new AbortController().signal,
    })
    expect(out2.kind).toBe("directive")
    if (out2.kind === "directive") {
      expect(out2.phase).toBe("pipe")
      expect(out2.output).toEqual({ draft: "draft:hello" })
      expect(out2.directive).toMatchObject({ kind: "wait", signal: "second_approval" })
    }
    expect(runCalls).toBe(1)

    // Chained waitFor -> signal received -> enters pipe() directly again, still runCalls === 1
    const waited2 = reduceStepOutcome(built, timedOut, out2, "2026-12-12T00:00:06.000Z").machine
    const signaled = reduceSignalReceived(
      built,
      waited2,
      { name: "second_approval", data: { approved: true }, nextState: waited2.state, patches: null },
      "2026-12-12T00:00:07.000Z"
    ).machine
    expect(signaled.resumePhase).toBe("pipe")

    const out3 = await executeStepAttempt({
      workflow: built,
      step: built.stepMap.gate,
      machine: signaled,
      runId: "run_1",
      externalKey: null,
      ctx: {},
      logger: createNoopLogger(),
      signal: new AbortController().signal,
    })
    expect(runCalls).toBe(1)
    expect(out3).toMatchObject({
      kind: "directive",
      phase: "pipe",
      input: { prompt: "hello" },
      output: { draft: "draft:hello" },
      state: { note: 'draft:hello:second_approval:{"approved":true}' },
    })

    expect(pipeObserved).toEqual([
      {
        input: { prompt: "hello" },
        output: { draft: "draft:hello" },
        signalName: undefined,
        signalData: undefined,
        timedOutSignal: undefined,
      },
      {
        input: { prompt: "hello" },
        output: { draft: "draft:hello" },
        signalName: undefined,
        signalData: undefined,
        timedOutSignal: "first_approval",
      },
      {
        input: { prompt: "hello" },
        output: { draft: "draft:hello" },
        signalName: "second_approval",
        signalData: { approved: true },
        timedOutSignal: undefined,
      },
    ])
  })

  it("handles fail() atomically with patch, note, default/custom code, and preserved run() output", async () => {
    const built = defineWorkflow({
      id: "fail-directive",
      state: State,
      steps: ({ step }) => [
        step("defaultFail", {
          run: () => ({ score: 12, reason: "too_low" }),
          pipe: ({ output, fail }) =>
            fail("Score rejected", {
              patch: { value: output.score, note: output.reason },
              note: "guardrail triggered",
            }),
        }),
        step("customFail", {
          run: () => ({ verdict: "blocked" }),
          pipe: ({ fail }) => fail("Policy block", { code: "policy_denied", patch: { note: "denied" } }),
        }),
        step("blankCodeFail", {
          pipe: ({ fail }) => fail("Broken code", { code: "   " }),
        }),
      ],
    })
    const init = await validateInitialState(State, { id: "r1" })

    const outDefault = await executeStepAttempt({
      workflow: built,
      step: built.stepMap.defaultFail,
      machine: createInitialMachineState(built, init, { startAt: "defaultFail" }),
      runId: "run_1",
      externalKey: null,
      ctx: {},
      logger: createNoopLogger(),
      signal: new AbortController().signal,
    })
    expect(outDefault).toMatchObject({
      kind: "directive",
      phase: "run",
      output: { score: 12, reason: "too_low" },
      directive: {
        kind: "fail",
        code: "step_failed",
        message: "Score rejected",
        note: "guardrail triggered",
      },
      state: { id: "r1", value: 12, note: "too_low" },
    })

    const outCustom = await executeStepAttempt({
      workflow: built,
      step: built.stepMap.customFail,
      machine: createInitialMachineState(built, init, { startAt: "customFail" }),
      runId: "run_1",
      externalKey: null,
      ctx: {},
      logger: createNoopLogger(),
      signal: new AbortController().signal,
    })
    expect(outCustom).toMatchObject({
      kind: "directive",
      output: { verdict: "blocked" },
      directive: { kind: "fail", code: "policy_denied", message: "Policy block", note: null },
      state: { id: "r1", note: "denied" },
    })

    const outBlank = await executeStepAttempt({
      workflow: built,
      step: built.stepMap.blankCodeFail,
      machine: createInitialMachineState(built, init, { startAt: "blankCodeFail" }),
      runId: "run_1",
      externalKey: null,
      ctx: {},
      logger: createNoopLogger(),
      signal: new AbortController().signal,
    })
    expect(outBlank).toMatchObject({ kind: "failed", error: { code: "invalid_directive", retryable: false } })
  })

  it("owns retries via retryPolicy and aborts retries immediately on NonRetriableError or definition_error", async () => {
    const built = defineWorkflow({
      id: "retry-test",
      state: State,
      steps: ({ step }) => [
        step("flaky", {
          retryPolicy: { maximumAttempts: 3, initialIntervalMs: 500, backoffCoefficient: 2 },
          run: () => {
            throw new Error("upstream 503")
          },
        }),
        step("fatal", {
          retryPolicy: { maximumAttempts: 3, initialIntervalMs: 500 },
          run: () => {
            throw new NonRetriableError("Lead does not exist", { code: "not_found" })
          },
        }),
        step("defErr", {
          retryPolicy: { maximumAttempts: 3, initialIntervalMs: 500 },
          run: () => {
            throw new PipeError("Bad context definition", { code: "definition_error" })
          },
        }),
      ],
    })
    const init = await validateInitialState(State, { id: "r1" })

    const out1 = await executeStepAttempt({
      workflow: built,
      step: built.stepMap.flaky,
      machine: createInitialMachineState(built, init, { startAt: "flaky" }),
      runId: "run_1",
      externalKey: null,
      ctx: {},
      logger: createNoopLogger(),
      signal: new AbortController().signal,
    })
    expect(out1).toMatchObject({ kind: "infra_retry", delayMs: 500, error: { retryable: true } })

    const outFatal = await executeStepAttempt({
      workflow: built,
      step: built.stepMap.fatal,
      machine: createInitialMachineState(built, init, { startAt: "fatal" }),
      runId: "run_1",
      externalKey: null,
      ctx: {},
      logger: createNoopLogger(),
      signal: new AbortController().signal,
    })
    expect(outFatal).toMatchObject({ kind: "failed", error: { code: "not_found", retryable: false } })

    const outDefErr = await executeStepAttempt({
      workflow: built,
      step: built.stepMap.defErr,
      machine: createInitialMachineState(built, init, { startAt: "defErr" }),
      runId: "run_1",
      externalKey: null,
      ctx: {},
      logger: createNoopLogger(),
      signal: new AbortController().signal,
    })
    expect(outDefErr).toMatchObject({ kind: "failed", error: { code: "definition_error", retryable: false } })
  })

  it("classifies shutdown, cancel, lease_lost, and timeout aborts accurately", async () => {
    const built = defineWorkflow({
      id: "abort-test",
      state: State,
      steps: ({ step }) => [
        step("work", {
          retryPolicy: { maximumAttempts: 2, initialIntervalMs: 100 },
          run: async ({ signal }) => {
            signal.throwIfAborted()
          },
        }),
      ],
    })
    const init = await validateInitialState(State, { id: "r1" })
    const machine = createInitialMachineState(built, init)

    const runWithAbort = async (reason: StepAbortReason) => {
      const controller = new AbortController()
      controller.abort(new Error(reason))
      return executeStepAttempt({
        workflow: built,
        step: built.stepMap.work,
        machine,
        runId: "run_1",
        externalKey: null,
        ctx: {},
        logger: createNoopLogger(),
        signal: controller.signal,
        getAbortReason: () => reason,
      })
    }

    expect((await runWithAbort("shutdown")).kind).toBe("shutdown_yield")
    expect(await runWithAbort("cancel")).toMatchObject({ kind: "aborted", reason: "cancel" })
    expect(await runWithAbort("lease_lost")).toMatchObject({ kind: "aborted", reason: "lease_lost" })
    expect(await runWithAbort("timeout")).toMatchObject({
      kind: "infra_retry",
      error: { code: "step_timeout", retryable: true },
    })
  })

  it("fails immediately without infra_retry on invalid delayMs, waitFor args, non-JSON wait meta, or non-JSON directive inputs", async () => {
    const retryPolicy = { maximumAttempts: 3, initialIntervalMs: 100 }
    const built = defineWorkflow({
      id: "directive-errors",
      state: State,
      steps: ({ step }) => [
        step("badNextNeg", {
          retryPolicy,
          input: z.unknown(),
          pipe: ({ next }) => next(undefined, { delayMs: -1 }),
        }),
        step("badNextNaN", { retryPolicy, pipe: ({ next }) => next(undefined, { delayMs: Number.NaN }) }),
        step("badGotoInf", {
          retryPolicy,
          pipe: ({ goto }) => goto("badNextNeg", { delayMs: Number.POSITIVE_INFINITY }),
        }),
        step("badRetryNeg", { retryPolicy, pipe: ({ retry }) => retry({ delayMs: -1 }) }),
        step("badWaitTimeout", {
          retryPolicy,
          pipe: ({ waitFor }) => waitFor("approval", { timeoutMs: 1e16 }),
        }),
        step("badMeta", {
          retryPolicy,
          pipe: ({ waitFor }) => waitFor("approval", { meta: { at: new Date() } }),
        }),
        step("badGotoInput", {
          retryPolicy,
          pipe: ({ goto }) => goto("badNextNeg", { input: { at: new Date() } }),
        }),
        step("badRetryInput", {
          retryPolicy,
          input: z.unknown(),
          pipe: ({ retry }) => retry({ input: { bad: Number.NaN } }),
        }),
      ],
    })
    const init = await validateInitialState(State, { id: "r1" })

    for (const [stepId, expectedCode] of [
      ["badNextNeg", "invalid_directive"],
      ["badNextNaN", "invalid_directive"],
      ["badGotoInf", "invalid_directive"],
      ["badRetryNeg", "invalid_directive"],
      ["badWaitTimeout", "invalid_directive"],
      ["badMeta", "state_not_serializable"],
      ["badGotoInput", "step_input_invalid"],
      ["badRetryInput", "step_input_invalid"],
    ] as const) {
      const outcome = await executeStepAttempt({
        workflow: built,
        step: built.stepMap[stepId],
        machine: createInitialMachineState(built, init, { startAt: stepId }),
        runId: "run_1",
        externalKey: null,
        ctx: {},
        logger: createNoopLogger(),
        signal: new AbortController().signal,
      })
      expect(outcome, `stepId=${stepId}`).toMatchObject({
        kind: "failed",
        error: { code: expectedCode, retryable: false },
      })
    }
  })

  it("exposes deterministic history ledger to both run() and pipe()", async () => {
    const step = defineStep<z.infer<typeof State>>()
    const first = step({
      id: "first",
      output: z.object({ answer: z.number() }),
      run: () => ({ answer: 42 }),
    })
    const second = step({
      id: "second",
      run: ({ history }) => {
        const lastFirst = history.last(first)
        const allRun = history.all()
        return {
          sawAnswer: lastFirst?.ok ? lastFirst.output.answer : -1,
          totalPrior: allRun.length,
        }
      },
      pipe: ({ output, history, done }) => {
        const lastById = history.last("first")
        return done({
          value: output.sawAnswer,
          note: `prior=${output.totalPrior}:byId=${lastById?.ok ? "ok" : "no"}`,
        })
      },
    })
    const wf = defineWorkflow({ id: "history-runner", state: State, steps: [first, second] })
    const init = await validateInitialState(State, { id: "r1" })
    const m0 = createInitialMachineState(wf, init)
    const o1 = await executeStepAttempt({
      workflow: wf,
      step: wf.stepMap.first,
      machine: m0,
      runId: "run_1",
      externalKey: null,
      ctx: {},
      logger: createNoopLogger(),
      signal: new AbortController().signal,
    })
    const m1 = reduceStepOutcome(wf, m0, o1, TS).machine
    const o2 = await executeStepAttempt({
      workflow: wf,
      step: wf.stepMap.second,
      machine: m1,
      runId: "run_1",
      externalKey: null,
      ctx: {},
      logger: createNoopLogger(),
      signal: new AbortController().signal,
    })
    expect(o2).toMatchObject({
      kind: "directive",
      state: { value: 42, note: "prior=1:byId=ok" },
      directive: { kind: "done" },
    })
  })

  it("avoids double-validating transforming step.input schemas across inputValidated, bare retry, and bare goto", async () => {
    const TransformingInput = z.string().transform(raw => ({ normalized: raw.trim().toUpperCase() }))
    const built = defineWorkflow({
      id: "transform-input",
      state: State,
      steps: ({ step }) => [
        step("first", {
          input: TransformingInput,
          run: ({ input, attempt }) => ({ seen: input.normalized, attempt }),
          pipe: ({ output, attempt, retry, next }) =>
            attempt === 1 ? retry({ note: "retry once" }) : next({ note: output.seen }),
        }),
        step("second", {
          pipe: ({ visit, goto, done }) => (visit === 1 ? goto("first") : done()),
        }),
      ],
    })
    const init = await validateInitialState(State, { id: "r1" })

    // 1. Pre-validated transformed input (inputValidated: true) does not re-run z.string() validation
    const m0 = createInitialMachineState(built, init, {
      input: { normalized: "HELLO" },
      inputValidated: true,
    })
    const o1 = await executeStepAttempt({
      workflow: built,
      step: built.stepMap.first,
      machine: m0,
      runId: "run_1",
      externalKey: null,
      ctx: {},
      logger: createNoopLogger(),
      signal: new AbortController().signal,
    })
    expect(o1).toMatchObject({ kind: "directive", output: { seen: "HELLO", attempt: 1 } })

    // 2. Bare retry() preserves activeInputValidated: true and passes { normalized: "HELLO" } without double-transform
    const mRetry = reduceStepOutcome(built, m0, o1, TS).machine
    expect(mRetry.activeInputValidated).toBe(true)
    const o2 = await executeStepAttempt({
      workflow: built,
      step: built.stepMap.first,
      machine: mRetry,
      runId: "run_1",
      externalKey: null,
      ctx: {},
      logger: createNoopLogger(),
      signal: new AbortController().signal,
    })
    expect(o2).toMatchObject({ kind: "directive", output: { seen: "HELLO", attempt: 2 }, state: { note: "HELLO" } })

    // 3. Bare goto("first") from second replays transformed input with activeInputValidated: true
    const mSecond = reduceStepOutcome(built, mRetry, o2, TS).machine
    const o3 = await executeStepAttempt({
      workflow: built,
      step: built.stepMap.second,
      machine: mSecond,
      runId: "run_1",
      externalKey: null,
      ctx: {},
      logger: createNoopLogger(),
      signal: new AbortController().signal,
    })
    const mBack = reduceStepOutcome(built, mSecond, o3, TS).machine
    expect(mBack.currentStep).toBe("first")
    expect(mBack.activeInputValidated).toBe(true)
    const o4 = await executeStepAttempt({
      workflow: built,
      step: built.stepMap.first,
      machine: mBack,
      runId: "run_1",
      externalKey: null,
      ctx: {},
      logger: createNoopLogger(),
      signal: new AbortController().signal,
    })
    expect(o4).toMatchObject({ kind: "directive", output: { seen: "HELLO", attempt: 1 } })
  })
})
