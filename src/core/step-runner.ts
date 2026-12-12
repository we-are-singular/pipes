import type { LoggerClass } from "@we-are-singular/logger"
import { createStepHelpers, isPipeDirective, type StepDirective } from "./directives.js"
import { NonRetriableError, getErrorMessage, isNonRetriableError } from "./errors.js"
import { computeRetryBackoffMs, type WorkflowMachineState } from "./reducer.js"
import { applyStatePatch, assertJsonSerializable, isPlainObject, validateStandardSchema } from "./state.js"
import { DEFAULT_STEP_RETRY_POLICY, type StepDefinition, type StepRunContext } from "./step.js"
import type { DurableStepOutcome, ResolvedDirective, RunError, StatePatch, StepMetrics } from "./types.js"
import type { WorkflowDefinition } from "./workflow.js"

export type StepAbortReason = "cancel" | "timeout" | "shutdown" | "lease_lost"

export interface ExecuteStepParams<
  TState extends Record<string, unknown>,
  TAppCtx,
  TStepIds extends readonly string[],
> {
  readonly workflow: WorkflowDefinition<TState, TAppCtx, TStepIds>
  readonly step: StepDefinition<TState, TAppCtx, TStepIds[number], unknown>
  readonly machine: WorkflowMachineState<TState, TStepIds[number]>
  readonly runId: string
  readonly externalKey: string | null
  readonly ctx: TAppCtx
  readonly logger: LoggerClass
  readonly signal: AbortSignal
  readonly getAbortReason?: () => StepAbortReason | null
  readonly nowMs?: () => number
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
  } catch (err) {
    if (fallbackOnInvalid) return { durationMs }
    throw err
  }
}

function inferAbortReason(signal: AbortSignal): StepAbortReason | null {
  if (!signal.aborted) return null
  const reason: unknown = signal.reason
  const text = reason instanceof Error ? reason.message : typeof reason === "string" ? reason : ""
  if (text.includes("shutdown")) return "shutdown"
  if (text.includes("lease_lost")) return "lease_lost"
  if (text.includes("cancel")) return "cancel"
  if (text.includes("timeout") || (reason instanceof Error && reason.name === "TimeoutError")) return "timeout"
  return null
}

/**
 * Execute one step attempt (`run` -> optional `output` schema -> optional `decide` -> Immer patch
 * -> Standard Schema state validation) and return a purely JSON-serializable `DurableStepOutcome`.
 *
 * Catches user exceptions so `pipes` retains complete retry, `NonRetriableError`, and abort
 * classification independent of OpenWorkflow's internal error serialization.
 */
export async function executeStepAttempt<
  TState extends Record<string, unknown>,
  TAppCtx,
  TStepIds extends readonly string[],
>(params: ExecuteStepParams<TState, TAppCtx, TStepIds>): Promise<DurableStepOutcome<TState, TStepIds[number]>> {
  const { workflow, step, machine, runId, externalKey, ctx, logger, signal } = params
  const nowMs = params.nowMs ?? Date.now
  const startedAtMs = nowMs()
  const helpers = createStepHelpers<TState, TStepIds[number]>()

  let collectedMetrics: StepMetrics = {}
  const runCtx: StepRunContext<TState, TAppCtx, TStepIds[number]> = {
    runId,
    workflowId: workflow.id,
    externalKey,
    stepId: step.id,
    state: machine.state,
    ctx,
    logger,
    attempt: machine.attempt,
    infraAttempt: machine.infraAttempt,
    visit: machine.visit,
    signalData: machine.signalData,
    signalName: machine.signalName,
    signal,
    recordMetrics: partial => {
      collectedMetrics = mergeStepMetrics(collectedMetrics, partial)
    },
    ...helpers,
  }

  try {
    const runResult = await step.run(runCtx)

    let directive: StepDirective<TState, TStepIds[number]>
    if (isPipeDirective<TState, TStepIds[number]>(runResult)) {
      directive = runResult
    } else if (step.decide) {
      const validatedOutput = step.output
        ? await validateStandardSchema(
            step.output,
            runResult,
            (msg, issues) =>
              new NonRetriableError(`Step "${step.id}" output validation failed: ${msg}`, {
                code: "output_validation_failed",
                details: issues,
              })
          )
        : runResult
      const verdict = await step.decide({ ...runCtx, output: validatedOutput })
      if (!isPipeDirective<TState, TStepIds[number]>(verdict)) {
        throw new NonRetriableError(
          `Step "${step.id}" decide() must return a control directive (next, done, goto, retry, waitFor, sleep).`,
          { code: "invalid_directive" }
        )
      }
      directive = verdict
    } else if (runResult === undefined || runResult === null) {
      directive = helpers.next()
    } else if (typeof runResult === "function" || isPlainObject(runResult)) {
      directive = helpers.next(runResult as StatePatch<TState>)
    } else {
      throw new NonRetriableError(
        `Step "${step.id}" without decide() returned unsupported type "${typeof runResult}".`,
        { code: "invalid_directive" }
      )
    }

    const { state: nextState, patches } = await applyStatePatch({
      currentState: machine.state,
      patch: directive.patch,
      schema: workflow.state,
    })

    let resolved: ResolvedDirective<TStepIds[number]>
    switch (directive.kind) {
      case "next":
      case "done":
        resolved = { kind: directive.kind }
        break
      case "goto":
        resolved = { kind: "goto", to: directive.to, note: directive.note ?? null }
        break
      case "retry":
        resolved = { kind: "retry", note: directive.note ?? null, delayMs: directive.delayMs ?? null }
        break
      case "wait":
        resolved = {
          kind: "wait",
          signal: directive.signal,
          ...(directive.meta ? { meta: directive.meta } : {}),
          timeoutMs: directive.timeoutMs,
          onTimeout: directive.onTimeout,
        }
        break
      case "sleep":
        resolved = { kind: "sleep", durationMs: directive.durationMs }
        break
    }

    return {
      kind: "directive",
      directive: resolved,
      state: nextState as TState,
      patches,
      metrics: finalizeMetrics(collectedMetrics, startedAtMs, nowMs),
    }
  } catch (error) {
    const metrics = finalizeMetrics(collectedMetrics, startedAtMs, nowMs, true)
    const abortReason = signal.aborted ? (params.getAbortReason?.() ?? inferAbortReason(signal)) : null

    if (abortReason === "shutdown") return { kind: "shutdown_yield", metrics }
    if (abortReason === "cancel" || abortReason === "lease_lost") {
      return { kind: "aborted", reason: abortReason, metrics }
    }

    const isTimeout = abortReason === "timeout"
    const nonRetriable = !isTimeout && isNonRetriableError(error)
    const code = isTimeout ? "step_timeout" : nonRetriable ? error.code : "uncaught_error"
    const message = getErrorMessage(error)
    const maxAttempts = step.retryPolicy?.maximumAttempts ?? DEFAULT_STEP_RETRY_POLICY.maximumAttempts

    if (!nonRetriable && machine.infraAttempt < maxAttempts) {
      const retryError: RunError = { code, message, stepId: step.id, retryable: true }
      return {
        kind: "infra_retry",
        delayMs: computeRetryBackoffMs(step.retryPolicy, machine.infraAttempt),
        error: retryError,
        metrics,
      }
    }

    const fatalError: RunError = { code, message, stepId: step.id, retryable: false }
    return { kind: "failed", error: fatalError, metrics }
  }
}
