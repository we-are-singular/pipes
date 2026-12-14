import { createNoopLogger } from "@we-are-singular/logger"
import { describe, expect, it } from "vitest"
import { z } from "zod"
import { createInitialMachineState, reduceStepOutcome, reduceWaitTimeout } from "../../src/core/reducer.js"
import { validateInitialState } from "../../src/core/state.js"
import { executeStepAttempt, type StepAbortReason } from "../../src/core/step-runner.js"
import { NonRetriableError, PipeError, defineStep, defineWorkflow } from "../../src/index.js"

const State = z.object({
  id: z.string(),
  value: z.number().default(0),
  note: z.string().optional(),
})

describe("core/step-runner", () => {
  it("evaluates run -> decide -> Immer -> Standard Schema and aggregates generic metrics cleanly", async () => {
    const step = defineStep<z.infer<typeof State>, { multiplier: number }>()
    const compute = step({
      id: "compute",
      output: z.object({ doubled: z.number() }),
      run: async ({ state, ctx, recordMetrics }) => {
        recordMetrics({
          counters: { llmCalls: 1, inputTokens: 120 },
          spans: [{ name: "llm.draft", durationMs: 40, attrs: { model: "test-model" } }],
          meta: { traceRef: "tr_1" },
        })
        return { doubled: state.value * ctx.multiplier }
      },
      decide: ({ output, next, recordMetrics }) => {
        recordMetrics({
          counters: { llmCalls: 1, outputTokens: 80 },
          spans: [{ name: "qa.check", durationMs: 5 }],
          meta: { passed: true },
        })
        return next(draft => {
          draft.value = output.doubled
          draft.note = "computed"
        })
      },
    })
    const finish = step({ id: "finish", run: () => {} })
    const built = defineWorkflow({ id: "calc", state: State, steps: [compute, finish] })
    const init = await validateInitialState(State, { id: "r1", value: 7 })
    const machine = createInitialMachineState(built, init)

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
      expect(outcome.directive).toEqual({ kind: "next" })
      expect(outcome.state).toEqual({ id: "r1", value: 21, note: "computed" })
      expect(outcome.metrics?.counters).toEqual({ llmCalls: 2, inputTokens: 120, outputTokens: 80 })
      expect(outcome.metrics?.spans).toHaveLength(2)
      expect(outcome.metrics?.meta).toEqual({ traceRef: "tr_1", passed: true })
    }
    // Critical invariant: crossing JSON serialization must preserve the exact outcome cleanly.
    expect(JSON.parse(JSON.stringify(outcome))).toEqual(outcome)
  })

  it("handles direct steps returning partial state patches, void, and rejects invalid outputs/directives", async () => {
    const built = defineWorkflow({
      id: "direct",
      state: State,
      steps: ({ step }) => [
        step("patch", { run: () => ({ value: 42 }) }),
        step("badOut", {
          output: z.object({ ok: z.boolean() }),
          run: () => ({ ok: "nope" as unknown as boolean }),
          decide: ({ next }) => next(),
        }),
        step("badDirect", {
          run: () => 123 as unknown as void,
        }),
      ],
    })
    const init = await validateInitialState(State, { id: "r1" })

    const okRes = await executeStepAttempt({
      workflow: built,
      step: built.stepMap.patch,
      machine: createInitialMachineState(built, init, { startAt: "patch" }),
      runId: "run_1",
      externalKey: null,
      ctx: {},
      logger: createNoopLogger(),
      signal: new AbortController().signal,
    })
    expect(okRes.kind === "directive" && okRes.state.value).toBe(42)

    const badOutRes = await executeStepAttempt({
      workflow: built,
      step: built.stepMap.badOut,
      machine: createInitialMachineState(built, init, { startAt: "badOut" }),
      runId: "run_1",
      externalKey: null,
      ctx: {},
      logger: createNoopLogger(),
      signal: new AbortController().signal,
    })
    expect(badOutRes).toMatchObject({ kind: "failed", error: { code: "output_validation_failed", retryable: false } })

    const badDirectRes = await executeStepAttempt({
      workflow: built,
      step: built.stepMap.badDirect,
      machine: createInitialMachineState(built, init, { startAt: "badDirect" }),
      runId: "run_1",
      externalKey: null,
      ctx: {},
      logger: createNoopLogger(),
      signal: new AbortController().signal,
    })
    expect(badDirectRes).toMatchObject({ kind: "failed", error: { code: "invalid_directive", retryable: false } })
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

  it("fails immediately without infra_retry on invalid directive arguments or non-JSON wait meta", async () => {
    const retryPolicy = { maximumAttempts: 3, initialIntervalMs: 100 }
    const built = defineWorkflow({
      id: "directive-errors",
      state: State,
      steps: ({ step }) => [
        step("badRetry", { retryPolicy, run: ({ retry }) => retry({ delayMs: -1 }) }),
        step("badWaitTimeout", {
          retryPolicy,
          run: ({ waitFor }) => waitFor("approval", { timeoutMs: 1e16 }),
        }),
        step("badSleep", { retryPolicy, run: ({ sleep }) => sleep(-10) }),
        step("badMeta", {
          retryPolicy,
          run: ({ waitFor }) => waitFor("approval", { meta: { at: new Date() } }),
        }),
      ],
    })
    const init = await validateInitialState(State, { id: "r1" })

    for (const [stepId, expectedCode] of [
      ["badRetry", "invalid_directive"],
      ["badWaitTimeout", "invalid_directive"],
      ["badSleep", "invalid_directive"],
      ["badMeta", "state_not_serializable"],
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
      expect(outcome).toMatchObject({ kind: "failed", error: { code: expectedCode, retryable: false } })
    }
  })

  it("threads timedOutSignal into both step.run() and step.decide()", async () => {
    const observed: {
      phase: "run" | "decide"
      signalName: string | null
      timedOutSignal: string | null
    }[] = []
    const built = defineWorkflow({
      id: "timeout-ctx",
      state: State,
      steps: ({ step }) => [
        step("gate", {
          run: ({ signalName, timedOutSignal }) => {
            observed.push({ phase: "run", signalName, timedOutSignal })
            return { timedOut: timedOutSignal !== null }
          },
          decide: ({ output, signalName, timedOutSignal, next }) => {
            observed.push({ phase: "decide", signalName, timedOutSignal })
            return next({ note: output.timedOut ? `timed_out:${timedOutSignal}` : "fresh" })
          },
        }),
      ],
    })
    const init = await validateInitialState(State, { id: "r1" })
    const initialMachine = createInitialMachineState(built, init)

    const initialOutcome = await executeStepAttempt({
      workflow: built,
      step: built.stepMap.gate,
      machine: initialMachine,
      runId: "run_1",
      externalKey: null,
      ctx: {},
      logger: createNoopLogger(),
      signal: new AbortController().signal,
    })
    expect(initialOutcome).toMatchObject({ kind: "directive", state: { note: "fresh" } })

    const waited = reduceStepOutcome(
      built,
      initialMachine,
      {
        kind: "directive",
        directive: { kind: "wait", signal: "approval", timeoutMs: 5_000, onTimeout: "retry" },
        state: init,
        patches: [],
        metrics: null,
      },
      "2026-12-12T00:00:00.000Z"
    )
    const timedOutMachine = reduceWaitTimeout(built, waited.machine, "2026-12-12T00:00:05.000Z").machine

    const retryOutcome = await executeStepAttempt({
      workflow: built,
      step: built.stepMap.gate,
      machine: timedOutMachine,
      runId: "run_1",
      externalKey: null,
      ctx: {},
      logger: createNoopLogger(),
      signal: new AbortController().signal,
    })
    expect(retryOutcome).toMatchObject({ kind: "directive", state: { note: "timed_out:approval" } })
    expect(observed).toEqual([
      { phase: "run", signalName: null, timedOutSignal: null },
      { phase: "decide", signalName: null, timedOutSignal: null },
      { phase: "run", signalName: null, timedOutSignal: "approval" },
      { phase: "decide", signalName: null, timedOutSignal: "approval" },
    ])
  })
})
