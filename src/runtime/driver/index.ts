import { freeze } from "immer"
import { getErrorMessage, PipeError } from "../../core/errors.js"
import {
  createInitialMachineState,
  reduceSleepCompleted,
  reduceStepOutcome,
  stepKeyOf,
  type ReducerNextAction,
} from "../../core/reducer.js"
import type { RunError } from "../../core/types.js"
import { SINGLE_ATTEMPT_POLICY } from "../engine/budget.js"
import { emitHook, runEventOf } from "../hooks.js"
import { signalAddress, type SignalEnvelope } from "../store.js"
import { ContextLifecycle } from "./context-lifecycle.js"
import {
  commitTransition,
  durable,
  fireHooks,
  isRunInput,
  milliseconds,
  retryStoreOp,
  stepEventOf,
  type AnyWorkflow,
  type Machine,
  type Reduced,
  type RunDriverDependencies,
  type RunInput,
  type RunParams,
  type RunResult,
  type StepApi,
} from "./lifecycle.js"
import { executeStep, finalizeOfStep, type StepCapture, type StepProduced } from "./step-execution.js"
import { failedWaitFinalize, reduceWait, resolveWait, type WaitProduced } from "./wait-resolution.js"

export { ContextLifecycle }
export type { AnyWorkflow, RunDriverDependencies, RunInput, RunResult }

/** Unwrap a `PipeError` thrown directly or via OpenWorkflow's `StepError.cause`; returns `null` for unwind errors. */
function extractPipeError(error: unknown): PipeError | null {
  if (error instanceof PipeError) return error
  if (error instanceof Error && error.cause instanceof PipeError) return error.cause
  return null
}

/** Project a driver `PipeError` onto `pipes_runs` before OpenWorkflow flattens it to `engine_error`. */
async function recordDriverFailure(
  deps: Pick<RunDriverDependencies, "store" | "hooks" | "logger">,
  runId: string,
  error: PipeError,
  stepId: string | null,
  at: string
): Promise<void> {
  const failure: RunError = { code: error.code, message: error.message, stepId, retryable: false }
  const failed = await deps.store.failRun(runId, failure, at).catch(storeError => {
    deps.logger.warn("Driver failure projection failed", {
      runId,
      code: error.code,
      error: getErrorMessage(storeError),
    })
    return false
  })
  if (!failed) return
  const record = await deps.store.getRun(runId).catch(() => null)
  if (record) await emitHook(deps.hooks, deps.logger, "workflow:fail", runEventOf(record))
}

/**
 * Build the OpenWorkflow workflow function for one pipes workflow.
 *
 * The function body is only a trampoline loop over the pure reducer: by itself it reads no table, no
 * clock, and no randomness. Every durable action goes through `durable()`, which runs side-effecting
 * work inside a memoized `step.run` whose returned event is plain JSON. `step.sleep` and
 * `step.waitForSignal` are never wrapped in `try/catch`: the engine parks the run by unwinding them.
 */
export function createRunDriver(workflow: AnyWorkflow, deps: RunDriverDependencies) {
  const now = (): string => new Date().toISOString()

  return async function drive(params: RunParams): Promise<RunResult> {
    const runId = params.run.id
    let currentStepId: string | null = null
    try {
      if (!isRunInput(params.input)) {
        throw new PipeError(`Run "${runId}" has malformed input.`, { code: "invalid_run_input" })
      }
      return await driveRun(params.step, runId, params.input, stepId => {
        currentStepId = stepId
      })
    } catch (error) {
      const pipeError = extractPipeError(error)
      if (pipeError) await recordDriverFailure(deps, runId, pipeError, currentStepId, now())
      throw error
    } finally {
      deps.onExecutionEnded?.(runId)
    }
  }

  async function driveRun(
    step: StepApi,
    runId: string,
    run: RunInput,
    onStepChange: (stepId: string | null) => void
  ): Promise<RunResult> {
    let machine: Machine = createInitialMachineState(workflow, freeze(run.state, true), {
      startAt: run.startAt ?? undefined,
      stopAfter: run.stopAfter ?? undefined,
      input: run.input,
      inputValidated: run.inputValidated,
    })
    onStepChange(machine.currentStep)
    let action: ReducerNextAction = { kind: "execute_step", stepKey: stepKeyOf(machine) }
    /** Step key of the step that last executed: the ledger row a failed wait resolution finalizes. */
    let parkedStepKey: string | null = null

    while (action.kind !== "halt") {
      switch (action.kind) {
        case "execute_step": {
          const before = machine
          const { stepKey } = action
          parkedStepKey = stepKey
          const capture: StepCapture = { adopted: false }
          const reduced: Reduced = await durable<StepProduced>(
            step,
            stepKey,
            () => executeStep({ workflow, deps, runId, run, stepKey, before, capture, now }),
            event => reduceStepOutcome(workflow, before, event.outcome, event.at),
            async (event, result) => {
              const finalize = finalizeOfStep(stepKey, event)
              if (event.outcome.kind === "shutdown_yield") {
                await retryStoreOp(deps.logger, runId, "parkStep", () =>
                  deps.store.parkStep(runId, finalize, before.transitionSeq)
                )
                return result
              }
              // Stale cancel/lease_lost exits cleanly without writing to `pipes_runs` or `pipes_step_attempts`.
              if (event.outcome.kind === "aborted") return result
              const { reduced: committed, status } = await commitTransition(
                workflow,
                deps,
                runId,
                result,
                before,
                event.at,
                finalize
              )
              if (status === "applied" && !capture.adopted) {
                await fireHooks(deps, runId, run, committed, {
                  event: stepEventOf(runId, run, stepKey, before),
                  outcome: event.outcome,
                })
              }
              return committed
            }
          )
          machine = reduced.machine
          onStepChange(machine.currentStep)
          action = reduced.action
          break
        }

        case "wait_signal": {
          const before = machine
          const { waitKey, signal: signalName, timeoutMs } = action
          // Phase 1 (memoized): take the oldest buffered signal before parking so early signals are never dropped.
          const polled = await step.run<{ at: string; envelope: SignalEnvelope | null }>(
            { name: `${waitKey}:poll`, retryPolicy: SINGLE_ATTEMPT_POLICY },
            async () => {
              const at = now()
              const envelope = await retryStoreOp(deps.logger, runId, "consumeSignal", () =>
                deps.store.consumeSignal({ runId, signalName, waitKey, at })
              )
              return { at, envelope }
            }
          )
          let envelope = polled.envelope
          if (envelope === null) {
            // Phase 2: park on the engine until a signal is delivered or the wait times out. Never wrapped in try/catch.
            const received = await step.waitForSignal({
              name: waitKey,
              signal: signalAddress(runId, signalName),
              timeout: timeoutMs,
            })
            envelope = (received?.data ?? null) as SignalEnvelope | null
          }
          const reduced: Reduced = await durable<WaitProduced>(
            step,
            `${waitKey}:resolve`,
            () =>
              resolveWait({
                workflow,
                store: deps.store,
                logger: deps.logger,
                runId,
                waitKey,
                signalName,
                envelope,
                before,
                now,
              }),
            event => reduceWait(workflow, event, before),
            async (event, result) => {
              const finalize = failedWaitFinalize(parkedStepKey, before, result, event.at)
              const { reduced: committed, status } = await commitTransition(
                workflow,
                deps,
                runId,
                result,
                before,
                event.at,
                finalize
              )
              if (status === "applied") {
                if (event.kind === "signal") {
                  await emitHook(deps.hooks, deps.logger, "wait:resolved", {
                    runId,
                    workflowId: run.workflowId,
                    externalKey: run.externalKey,
                    signal: event.signalName,
                    data: event.data,
                  })
                }
                if (event.kind === "timeout") {
                  await emitHook(deps.hooks, deps.logger, "wait:timeout", {
                    runId,
                    workflowId: run.workflowId,
                    externalKey: run.externalKey,
                    signal: event.signalName,
                    stepId: before.waiting?.stepId ?? before.currentStep!,
                  })
                }
                await fireHooks(deps, runId, run, committed)
              }
              return committed
            }
          )
          machine = reduced.machine
          onStepChange(machine.currentStep)
          action = reduced.action
          break
        }

        case "sleep": {
          const before = machine
          const { reason, sleepKey, durationMs } = action
          // Never wrapped in try/catch: the engine parks the run by unwinding this call with a private error.
          await step.sleep(sleepKey, milliseconds(durationMs))
          const reduced: Reduced = before.pendingCompletion
            ? await durable<{ readonly at: string }>(
                step,
                `${sleepKey}:resumed`,
                async () => ({ at: now() }),
                event => reduceSleepCompleted(workflow, before, reason, event.at),
                async (event, result) => {
                  const { reduced: committed, status } = await commitTransition(
                    workflow,
                    deps,
                    runId,
                    result,
                    before,
                    event.at
                  )
                  if (status === "applied") await fireHooks(deps, runId, run, committed)
                  return committed
                }
              )
            : reduceSleepCompleted(workflow, before, reason, "")
          machine = reduced.machine
          onStepChange(machine.currentStep)
          action = reduced.action
          break
        }

        case "yield_shutdown": {
          // Never wrapped in try/catch: the engine parks the run by unwinding this call with a private error.
          await step.sleep(action.sleepKey, milliseconds(action.durationMs))
          const resumed = reduceSleepCompleted(workflow, machine, "shutdown", "")
          machine = resumed.machine
          onStepChange(machine.currentStep)
          action = resumed.action
          break
        }
      }
    }

    return { status: machine.status, transitionSeq: machine.transitionSeq }
  }
}
