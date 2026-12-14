import type { LoggerClass } from "@we-are-singular/logger"
import { assertValidDelayMs, createStepHelpers, isPipeDirective, type StepDirective } from "./directives.js"
import { NonRetriableError, PipeError, getErrorMessage, isNonRetriableError } from "./errors.js"
import { computeRetryBackoffMs, createStepHistory, type WorkflowMachineState } from "./reducer.js"
import {
  applyStatePatch,
  assertJsonSerializable,
  assertJsonValueSerializable,
  validateStandardSchema,
} from "./state.js"
import {
  DEFAULT_STEP_RETRY_POLICY,
  type AnyStepDefinition,
  type StepBaseConfig,
  type StepPipeContext,
  type StepRunContext,
} from "./step.js"
import type { DurableStepOutcome, ResolvedDirective, RunError, StepExecutionPhase, StepMetrics } from "./types.js"
import type { WorkflowDefinition } from "./workflow.js"

export type StepAbortReason = "cancel" | "timeout" | "shutdown" | "lease_lost"

export interface ExecuteStepParams<TState extends object, TAppCtx, TStepIds extends readonly string[]> {
  // oxlint-disable-next-line typescript/no-explicit-any
  readonly workflow: WorkflowDefinition<TState, TAppCtx, TStepIds, string, any, any, any, any, any, any, any>
  readonly step: AnyStepDefinition<TAppCtx, TStepIds[number]>
  readonly machine: WorkflowMachineState<TState, TStepIds[number]>
  readonly runId: string
  readonly externalKey: string | null
  readonly ctx: TAppCtx
  readonly logger: LoggerClass
  readonly signal: AbortSignal
  readonly getAbortReason?: () => StepAbortReason | null
  readonly nowMs?: () => number
  /** Skip re-running `step.input` schema validation when `machine.activeInput` was already validated/transformed. */
  readonly inputAlreadyValidated?: boolean
}

function mergeStepMetrics(base: StepMetrics, partial: StepMetrics): StepMetrics {
  let counters: Record<string, number> | undefined
  if (base.counters || partial.counters) {
    counters = { ...base.counters }
    if (partial.counters) {
      for (const [k, v] of Object.entries(partial.counters)) {
        counters[k] = (counters[k] ?? 0) + v
      }
    }
  }
  return {
    ...(partial.durationMs !== undefined
      ? { durationMs: partial.durationMs }
      : base.durationMs !== undefined
        ? { durationMs: base.durationMs }
        : {}),
    ...(counters ? { counters } : {}),
    ...(base.spans || partial.spans ? { spans: [...(base.spans ?? []), ...(partial.spans ?? [])] } : {}),
    ...(base.meta || partial.meta ? { meta: { ...base.meta, ...partial.meta } } : {}),
  }
}

function finalizeMetrics(
  collected: StepMetrics,
  startedAtMs: number,
  nowMs: () => number,
  fallbackOnInvalid = false
): StepMetrics {
  const durationMs = collected.durationMs ?? Math.max(0, Math.round(nowMs() - startedAtMs))
  const finalized: StepMetrics = { ...collected, durationMs }
  try {
    return assertJsonSerializable(finalized as unknown as Record<string, unknown>, "$.metrics") as StepMetrics
  } catch (error) {
    if (fallbackOnInvalid) return { durationMs }
    throw error
  }
}

/**
 * Non-directive `DurableStepOutcome` variants produced when a step attempt does not complete normally.
 * Independent of `TState`/`TStepId`, so a classified failure is assignable to every outcome type.
 */
export type StepFailureOutcome = Exclude<
  DurableStepOutcome<Record<string, unknown>, string>,
  { readonly kind: "directive" }
>

/**
 * Classify a thrown error into a `DurableStepOutcome` using the step's retry policy and abort state.
 * Shared by `executeStepAttempt` and the runtime (so failures around a step, e.g. a throwing `ctx()`
 * factory, follow the same retry, `NonRetriableError`, and abort rules as failures inside the step).
 */
export function classifyStepFailure(params: {
  readonly error: unknown
  readonly step: StepBaseConfig<string> & { readonly id: string }
  readonly infraAttempt: number
  readonly abortReason: StepAbortReason | null
  readonly metrics: StepMetrics | null
  readonly phase?: StepExecutionPhase
  readonly input?: unknown
  readonly output?: unknown
}): StepFailureOutcome {
  const { error, step, infraAttempt, abortReason, metrics, phase, input, output } = params
  const shared = {
    ...(phase !== undefined ? { phase } : {}),
    ...(input !== undefined ? { input } : {}),
  }
  if (abortReason === "shutdown") return { kind: "shutdown_yield", ...shared, metrics }
  if (abortReason === "cancel" || abortReason === "lease_lost") {
    return { kind: "aborted", reason: abortReason, ...shared, metrics }
  }

  const isTimeout = abortReason === "timeout"
  const isDefinitionError = !isTimeout && error instanceof PipeError && error.code === "definition_error"
  const nonRetriable = (!isTimeout && isNonRetriableError(error)) || isDefinitionError
  const code = isTimeout
    ? "step_timeout"
    : isDefinitionError
      ? "definition_error"
      : !isTimeout && isNonRetriableError(error)
        ? error.code
        : "uncaught_error"
  const message = getErrorMessage(error)
  const maxAttempts = step.retryPolicy?.maximumAttempts ?? DEFAULT_STEP_RETRY_POLICY.maximumAttempts
  const withOutput = { ...shared, ...(output !== undefined ? { output } : {}) }

  if (!nonRetriable && infraAttempt < maxAttempts) {
    const retryError: RunError = { code, message, stepId: step.id, retryable: true }
    return {
      kind: "infra_retry",
      ...withOutput,
      delayMs: computeRetryBackoffMs(step.retryPolicy, infraAttempt),
      error: retryError,
      metrics,
    }
  }

  const fatalError: RunError = { code, message, stepId: step.id, retryable: false }
  return { kind: "failed", ...withOutput, error: fatalError, metrics }
}

/**
 * Execute one step attempt (`phase: "run"` validates input -> runs optional `run()` -> validates output ->
 * runs optional `pipe()`, defaulting to `next()`; `phase: "pipe"` skips `run()` on `waitFor()` wakeup
 * and resumes directly into `pipe()` with preserved `input` and `output`).
 *
 * Catches user exceptions so `pipes` retains complete retry, `NonRetriableError`, and abort
 * classification independent of OpenWorkflow's internal error serialization.
 */
export async function executeStepAttempt<TState extends object, TAppCtx, TStepIds extends readonly string[]>(
  params: ExecuteStepParams<TState, TAppCtx, TStepIds>
): Promise<DurableStepOutcome<TState, TStepIds[number]>> {
  const { workflow, step, machine, runId, externalKey, ctx, logger, signal } = params
  const nowMs = params.nowMs ?? Date.now
  const startedAtMs = nowMs()
  const phase: StepExecutionPhase = machine.resumePhase
  const inputAlreadyValidated = params.inputAlreadyValidated ?? machine.activeInputValidated
  const helpers = createStepHelpers<TState, TStepIds[number]>()
  const history = createStepHistory(machine.history)

  let collectedMetrics: StepMetrics = {}
  const recordMetrics = (partial: StepMetrics): void => {
    collectedMetrics = mergeStepMetrics(collectedMetrics, partial)
  }

  // Track only JSON-validated input/output so failure outcomes never carry unserializable payloads.
  let safeInput: unknown = phase === "pipe" ? machine.activeInput : undefined
  let safeOutput: unknown = phase === "pipe" ? machine.parkedOutput : undefined

  try {
    let resolvedInput: unknown
    let resolvedOutput: unknown

    if (phase === "run") {
      const rawInput = machine.activeInput
      if (rawInput !== undefined) {
        assertJsonValueSerializable(rawInput, "$.input", "step_input_invalid")
      }
      if (step.input && !inputAlreadyValidated) {
        const validatedInput = await validateStandardSchema(step.input, rawInput, (msg, issues) =>
          rawInput === undefined
            ? new NonRetriableError(`Step "${step.id}" requires input: ${msg}`, {
                code: "step_input_missing",
                details: issues,
              })
            : new NonRetriableError(`Step "${step.id}" input validation failed: ${msg}`, {
                code: "step_input_invalid",
                details: issues,
              })
        )
        resolvedInput =
          validatedInput !== undefined
            ? assertJsonValueSerializable(validatedInput, "$.input", "step_input_invalid")
            : undefined
      } else {
        resolvedInput =
          rawInput !== undefined ? assertJsonValueSerializable(rawInput, "$.input", "step_input_invalid") : undefined
      }
      safeInput = resolvedInput

      const runCtx: StepRunContext<TState, TAppCtx, unknown, TStepIds[number]> = {
        input: resolvedInput,
        state: machine.state,
        ctx,
        history,
        runId,
        workflowId: workflow.id,
        externalKey,
        stepId: step.id,
        attempt: machine.attempt,
        infraAttempt: machine.infraAttempt,
        visit: machine.visit,
        signal,
        logger,
        recordMetrics,
      }

      if (step.run) {
        const rawOutput = await step.run(runCtx)
        if (isPipeDirective(rawOutput)) {
          throw new NonRetriableError(
            `Step "${step.id}" run() cannot return a control directive; return directives from pipe() instead.`,
            { code: "invalid_directive" }
          )
        }
        resolvedOutput = rawOutput
      } else {
        resolvedOutput = undefined
      }

      if (step.output) {
        resolvedOutput = await validateStandardSchema(
          step.output,
          resolvedOutput,
          (msg, issues) =>
            new NonRetriableError(`Step "${step.id}" output validation failed: ${msg}`, {
              code: "step_output_invalid",
              details: issues,
            })
        )
      }
      if (resolvedOutput !== undefined) {
        resolvedOutput = assertJsonValueSerializable(resolvedOutput, "$.output", "step_output_invalid")
      }
      safeOutput = resolvedOutput
    } else {
      // `phase === "pipe"`: skip `step.input` re-validation and `step.run()` completely.
      if (!step.pipe) {
        throw new PipeError(`Step "${step.id}" cannot resume into pipe phase without a pipe() handler.`, {
          code: "definition_error",
        })
      }
      resolvedInput = machine.activeInput
      resolvedOutput = machine.parkedOutput
    }

    let directive: StepDirective<TState, TStepIds[number]>
    if (step.pipe) {
      const pipeCtx: StepPipeContext<TState, TAppCtx, unknown, unknown, TStepIds[number], TStepIds[number]> = {
        input: resolvedInput,
        output: resolvedOutput,
        state: machine.state,
        ctx,
        history,
        runId,
        workflowId: workflow.id,
        externalKey,
        stepId: step.id,
        attempt: machine.attempt,
        infraAttempt: machine.infraAttempt,
        visit: machine.visit,
        signalName: machine.signalName ?? undefined,
        signalData: machine.signalData,
        timedOutSignal: machine.timedOutSignal ?? undefined,
        signal,
        logger,
        recordMetrics,
        ...helpers,
      }
      const verdict = await step.pipe(pipeCtx)
      if (!isPipeDirective<TState, TStepIds[number]>(verdict)) {
        throw new NonRetriableError(
          `Step "${step.id}" pipe() must return a control directive (next, goto, retry, waitFor, done, fail).`,
          { code: "invalid_directive" }
        )
      }
      directive = verdict
    } else {
      directive = helpers.next()
    }

    let resolved: ResolvedDirective<TStepIds[number]>
    switch (directive.kind) {
      case "next": {
        assertValidDelayMs("next", directive.delayMs)
        resolved = { kind: "next", delayMs: directive.delayMs ?? null, note: directive.note ?? null }
        break
      }
      case "done": {
        resolved = { kind: "done", note: directive.note ?? null }
        break
      }
      case "goto": {
        assertValidDelayMs("goto", directive.delayMs)
        const gotoInput =
          directive.hasInput && directive.input !== undefined
            ? assertJsonValueSerializable(directive.input, "$.directive.input", "step_input_invalid")
            : directive.input
        resolved = {
          kind: "goto",
          to: directive.to,
          hasInput: directive.hasInput,
          ...(directive.hasInput && gotoInput !== undefined ? { input: gotoInput } : {}),
          delayMs: directive.delayMs ?? null,
          note: directive.note ?? null,
        }
        break
      }
      case "retry": {
        assertValidDelayMs("retry", directive.delayMs)
        const retryInput =
          directive.hasInput && directive.input !== undefined
            ? assertJsonValueSerializable(directive.input, "$.directive.input", "step_input_invalid")
            : directive.input
        resolved = {
          kind: "retry",
          hasInput: directive.hasInput,
          ...(directive.hasInput && retryInput !== undefined ? { input: retryInput } : {}),
          delayMs: directive.delayMs ?? null,
          note: directive.note ?? null,
        }
        break
      }
      case "wait": {
        const meta =
          directive.meta !== undefined
            ? assertJsonSerializable(directive.meta as Record<string, unknown>, "$.waiting.meta")
            : undefined
        resolved = {
          kind: "wait",
          signal: directive.signal,
          ...(meta !== undefined ? { meta } : {}),
          timeoutMs: directive.timeoutMs,
          onTimeout: directive.onTimeout,
        }
        const hasDeclarative =
          (step.signals !== undefined && Object.hasOwn(step.signals, directive.signal)) ||
          (workflow.signals !== undefined && Object.hasOwn(workflow.signals, directive.signal))
        if (directive.schema && !hasDeclarative) {
          logger.warn(
            `Inline waitFor("${directive.signal}", { schema }) is ignored across resumes; declare it in workflow or step "signals" instead.`,
            { signal: directive.signal }
          )
        }
        break
      }
      case "fail": {
        const code = directive.code.trim()
        if (!code) {
          throw new NonRetriableError("fail code must be a non-empty string", { code: "invalid_directive" })
        }
        resolved = {
          kind: "fail",
          code,
          message: directive.message,
          note: directive.note ?? null,
        }
        break
      }
    }

    const { state: nextState, patches } = await applyStatePatch({
      currentState: machine.state,
      patch: directive.patch,
      schema: workflow.state,
    })

    return {
      kind: "directive",
      phase,
      directive: resolved,
      ...(resolvedInput !== undefined ? { input: resolvedInput } : {}),
      ...(resolvedOutput !== undefined ? { output: resolvedOutput } : {}),
      state: nextState as TState,
      patches,
      metrics: finalizeMetrics(collectedMetrics, startedAtMs, nowMs),
    }
  } catch (error) {
    const metrics = finalizeMetrics(collectedMetrics, startedAtMs, nowMs, true)
    const abortReason = signal.aborted ? (params.getAbortReason?.() ?? null) : null
    return classifyStepFailure({
      error,
      step,
      infraAttempt: machine.infraAttempt,
      abortReason,
      metrics,
      phase,
      input: safeInput,
      output: safeOutput,
    })
  }
}
