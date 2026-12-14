import { classifyStepFailure, executeStepAttempt } from "../../core/step-runner.js"
import type { DurableStepOutcome } from "../../core/types.js"
import { emitHook } from "../hooks.js"
import { createStepLogger } from "../logger.js"
import type { StepFinalize } from "../store.js"
import { disposeAsyncResource, type AcquiredStepContext } from "./context-lifecycle.js"
import {
  ABANDONED,
  retryStoreOp,
  runEventOfMachine,
  stepEventOf,
  type AnyWorkflow,
  type Machine,
  type RunDriverDependencies,
  type RunInput,
} from "./lifecycle.js"

/** What a memoized engine step produced. `at` is the only clock reading and is persisted with the event. */
export interface StepProduced {
  readonly at: string
  readonly outcome: DurableStepOutcome
}

/** What one execution of a step observed, for the code that runs right after it. */
export interface StepCapture {
  /** True when no user code ran because a committed outcome from an earlier incarnation was adopted. */
  adopted: boolean
}

export function attemptStatusOf(outcome: DurableStepOutcome): StepFinalize["status"] {
  switch (outcome.kind) {
    case "directive":
      if (outcome.directive.kind === "wait") return "waiting"
      if (outcome.directive.kind === "fail") return "failed"
      // Cursor-movement and completion directives (including `delayMs > 0`) record `"succeeded"` so `history.last()` sees `{ ok: true, output }`.
      return "succeeded"
    case "shutdown_yield":
      return "sleeping"
    case "aborted":
      return "canceled"
    default:
      return "failed"
  }
}

export function attemptErrorOf(outcome: DurableStepOutcome): {
  errorCode: string | null
  errorMessage: string | null
} {
  if (outcome.kind === "infra_retry" || outcome.kind === "failed") {
    return { errorCode: outcome.error.code, errorMessage: outcome.error.message }
  }
  if (outcome.kind === "directive" && outcome.directive.kind === "fail") {
    return { errorCode: outcome.directive.code, errorMessage: outcome.directive.message }
  }
  return { errorCode: null, errorMessage: null }
}

/** Build the step ledger finalization record for a completed step execution event. */
export function finalizeOfStep(stepKey: string, event: StepProduced): StepFinalize {
  const { outcome } = event
  return {
    stepKey,
    status: attemptStatusOf(outcome),
    directive: outcome.kind === "directive" ? outcome.directive.kind : null,
    ...("input" in outcome && outcome.input !== undefined ? { input: outcome.input } : {}),
    output: "output" in outcome ? (outcome.output ?? null) : null,
    outcome,
    metrics: outcome.metrics,
    ...attemptErrorOf(outcome),
    finishedAt: event.at,
  }
}

/** Execute one step attempt. Only ever called from inside its memoized engine step. */
export async function executeStep(params: {
  readonly workflow: AnyWorkflow
  readonly deps: RunDriverDependencies
  readonly runId: string
  readonly run: RunInput
  readonly stepKey: string
  readonly before: Machine
  readonly capture: StepCapture
  readonly now: () => string
}): Promise<StepProduced> {
  const { workflow, deps, runId, run, stepKey, before, capture, now } = params
  const definition = workflow.stepMap[before.currentStep!]!
  // Draining: no user code starts. The reducer parks the run and the next claim resumes at execEpoch + 1.
  if (deps.isShuttingDown()) {
    return {
      at: now(),
      outcome: {
        kind: "shutdown_yield",
        phase: before.resumePhase,
        ...(before.activeInput !== undefined ? { input: before.activeInput } : {}),
        metrics: null,
      },
    }
  }

  // Crash recovery: a previous incarnation of this step key committed an outcome, but the engine
  // never memoized it. Reuse the internal `pipes_step_attempts.outcome` rather than running side-effecting user code again.
  const prior = await retryStoreOp(deps.logger, runId, "getStepOutcome", () =>
    deps.store.getStepOutcome(runId, stepKey)
  )
  if (prior && prior.status !== "running" && prior.outcome !== null) {
    capture.adopted = true
    return { at: prior.finishedAt ?? now(), outcome: prior.outcome }
  }

  // Register before `beginStep` so cancels arriving during the store write are observed immediately.
  const runSignal = deps.aborts.register(runId)
  const earlyAbort = (): StepProduced | null => {
    if (!runSignal.aborted) return null
    const reason = deps.aborts.reason(runId)
    if (reason === "shutdown") {
      return {
        at: now(),
        outcome: {
          kind: "shutdown_yield",
          phase: before.resumePhase,
          ...(before.activeInput !== undefined ? { input: before.activeInput } : {}),
          metrics: null,
        },
      }
    }
    if (reason === "lease_lost") return { at: now(), outcome: { kind: "aborted", reason: "lease_lost", metrics: null } }
    return { at: now(), outcome: ABANDONED }
  }
  const abortedBeforeBegin = earlyAbort()
  if (abortedBeforeBegin) return abortedBeforeBegin

  const startedAt = now()
  const begun = await retryStoreOp(deps.logger, runId, "beginStep", () =>
    deps.store.beginStep(runId, {
      stepKey,
      stepId: definition.id,
      visit: before.visit,
      attempt: before.attempt,
      infraAttempt: before.infraAttempt,
      waitEpoch: before.waitEpoch,
      input: before.activeInput,
      expectedSeq: before.transitionSeq,
      stepVisits: before.stepVisits,
      startedAt,
    })
  )
  // The run is gone, terminal, or already ahead of this execution: nothing may be done to it.
  if (!begun) return { at: startedAt, outcome: ABANDONED }
  const abortedAfterBegin = earlyAbort()
  if (abortedAfterBegin) return abortedAfterBegin

  if (before.transitionSeq === 0) {
    await emitHook(deps.hooks, deps.logger, "workflow:start", runEventOfMachine(runId, run, before))
  }
  await emitHook(deps.hooks, deps.logger, "step:before", stepEventOf(runId, run, stepKey, before))

  const stepLogger = createStepLogger(deps.logger, {
    workflowId: workflow.id,
    stepId: definition.id,
    runId,
    externalKey: run.externalKey,
    attempt: before.attempt,
    visit: before.visit,
  })
  const timeoutMs = definition.timeoutMs ?? deps.stepTimeoutMs
  let timeoutController: AbortController | null = null
  let timeoutTimer: NodeJS.Timeout | null = null
  let signal: AbortSignal = runSignal
  if (timeoutMs > 0) {
    timeoutController = new AbortController()
    timeoutTimer = setTimeout(() => {
      timeoutController?.abort(new Error(`Step "${definition.id}" timed out after ${timeoutMs}ms.`))
    }, timeoutMs)
    timeoutTimer.unref()
    signal = AbortSignal.any([runSignal, timeoutController.signal])
  }
  const abortReason = () =>
    runSignal.aborted ? deps.aborts.reason(runId) : timeoutController?.signal.aborted ? "timeout" : null

  let acquiredCtx: AcquiredStepContext | undefined
  try {
    let outcome: DurableStepOutcome | undefined
    if (deps.ctx) {
      try {
        acquiredCtx = await deps.ctx.acquire({
          runId,
          workflowId: workflow.id,
          stepId: definition.id,
          externalKey: run.externalKey,
          signal,
          logger: stepLogger,
        })
      } catch (error) {
        // A failing factory follows the step's own retry policy. Letting it escape would fail the
        // whole engine run while `pipes_runs` still showed the run as running.
        outcome = classifyStepFailure({
          error,
          step: definition,
          infraAttempt: before.infraAttempt,
          abortReason: abortReason(),
          metrics: null,
          phase: before.resumePhase,
          input: before.activeInput,
          output: before.resumePhase === "pipe" ? before.parkedOutput : undefined,
        })
      }
    }
    outcome ??= await executeStepAttempt({
      workflow,
      step: definition,
      machine: before,
      runId,
      externalKey: run.externalKey,
      ctx: acquiredCtx?.value,
      logger: stepLogger,
      signal,
      getAbortReason: abortReason,
      inputAlreadyValidated: before.activeInputValidated,
    })
    return { at: now(), outcome }
  } finally {
    if (timeoutTimer !== null) clearTimeout(timeoutTimer)
    if (acquiredCtx?.disposePerStep) {
      await disposeAsyncResource(acquiredCtx.value, deps.logger, "ctx() disposal failed", {
        workflowId: workflow.id,
        stepId: definition.id,
        runId,
      })
    }
  }
}
