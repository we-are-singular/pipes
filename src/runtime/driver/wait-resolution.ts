import type { LoggerClass } from "@we-are-singular/logger"
import type { Patch as ImmerPatch } from "immer"
import { PipeError, getErrorMessage } from "../../core/errors.js"
import { reduceSignalReceived, reduceStepOutcome, reduceWaitTimeout } from "../../core/reducer.js"
import { applyStatePatch, isPlainObject, validateStandardSchema } from "../../core/state.js"
import type { RunError } from "../../core/types.js"
import type { PipeStore, SignalEnvelope, StepFinalize } from "../store.js"
import { retryStoreOp, type AnyWorkflow, type Machine, type Reduced } from "./lifecycle.js"

export type WaitProduced =
  | { readonly at: string; readonly kind: "timeout"; readonly signalName: string }
  | { readonly at: string; readonly kind: "invalid"; readonly signalName: string; readonly error: RunError }
  | {
      readonly at: string
      readonly kind: "signal"
      readonly signalName: string
      readonly data: unknown
      readonly state: Record<string, unknown>
      readonly patches: readonly ImmerPatch[]
      readonly goto: string | null
      readonly note: string | null
    }

function isEnvelope(value: unknown): value is SignalEnvelope {
  return (
    isPlainObject(value) &&
    typeof value.id === "string" &&
    typeof value.signalName === "string" &&
    "payload" in value &&
    "patch" in value &&
    "gotoStep" in value &&
    "note" in value
  )
}

/** Resolve a parked wait. Only ever called from inside its memoized engine step. */
export async function resolveWait(params: {
  readonly workflow: AnyWorkflow
  readonly store: PipeStore
  readonly logger: LoggerClass
  readonly runId: string
  readonly waitKey: string
  readonly signalName: string
  readonly envelope: SignalEnvelope | null
  readonly before: Machine
  readonly now: () => string
}): Promise<WaitProduced> {
  const { workflow, store, logger, runId, waitKey, signalName, envelope, before, now } = params
  const at = now()
  const invalid = (code: string, message: string): WaitProduced => ({
    at,
    kind: "invalid",
    signalName,
    error: { code, message, stepId: before.currentStep!, retryable: false },
  })

  if (envelope !== null && !isEnvelope(envelope)) {
    return invalid("signal_validation_failed", `Signal "${signalName}" arrived with a malformed payload.`)
  }
  let source: SignalEnvelope | null = envelope
  if (!source) {
    // The engine timed out. One last look at the buffer closes the window between the worker's own
    // poll and its park, where a signal could have landed without waking anyone.
    source = await retryStoreOp(logger, runId, "consumeSignal", () =>
      store.consumeSignal({ runId, signalName, waitKey, at })
    )
  }
  if (!source) {
    await retryStoreOp(logger, runId, "expireSignals", () => store.expireSignals(runId, signalName))
    return { at, kind: "timeout", signalName }
  }
  const deliveredId = source.id
  await retryStoreOp(logger, runId, "markSignalDelivered", () => store.markSignalDelivered(deliveredId, waitKey, at))

  if (source.gotoStep !== null && !workflow.steps.includes(source.gotoStep)) {
    return invalid("invalid_directive", `Signal "${signalName}" targeted unknown step "${source.gotoStep}".`)
  }
  let data = source.payload
  // Resolve schemas declaratively from the step or workflow spec so any worker node validates identically.
  const stepSignals = before.currentStep ? workflow.stepMap[before.currentStep]?.signals : undefined
  const schema =
    stepSignals !== undefined && Object.hasOwn(stepSignals, signalName)
      ? stepSignals[signalName]
      : workflow.signals !== undefined && Object.hasOwn(workflow.signals, signalName)
        ? workflow.signals[signalName]
        : undefined
  if (schema) {
    try {
      data = await validateStandardSchema(
        schema,
        data,
        message => new PipeError(message, { code: "signal_validation_failed" })
      )
    } catch (error) {
      return invalid(
        "signal_validation_failed",
        `Signal "${signalName}" payload failed validation: ${getErrorMessage(error)}`
      )
    }
  }
  try {
    const applied = source.patch
      ? await applyStatePatch({
          currentState: before.state,
          patch: source.patch,
          schema: workflow.state,
        })
      : { state: before.state, patches: [] }
    return {
      at,
      kind: "signal",
      signalName,
      data,
      state: applied.state,
      patches: applied.patches,
      goto: source.gotoStep,
      note: source.note,
    }
  } catch (error) {
    return invalid(
      "state_validation_failed",
      `Patch from signal "${signalName}" failed validation: ${getErrorMessage(error)}`
    )
  }
}

export function reduceWait(workflow: AnyWorkflow, event: WaitProduced, before: Machine): Reduced {
  switch (event.kind) {
    case "timeout":
      return reduceWaitTimeout(workflow, before, event.at)
    case "invalid":
      return reduceStepOutcome(
        workflow,
        before,
        {
          kind: "failed",
          phase: before.resumePhase,
          ...(before.activeInput !== undefined ? { input: before.activeInput } : {}),
          ...(before.parkedOutput !== undefined ? { output: before.parkedOutput } : {}),
          error: event.error,
          metrics: null,
        },
        event.at
      )
    default:
      return reduceSignalReceived(
        workflow,
        before,
        {
          name: event.signalName,
          data: event.data,
          nextState: event.state,
          patches: event.patches,
          goto: event.goto ?? undefined,
          note: event.note,
        },
        event.at
      )
  }
}

/** Finalize the waiting step attempt as failed when a wait times out or receives an invalid signal. */
export function failedWaitFinalize(
  parkedStepKey: string | null,
  before: Machine,
  result: Reduced,
  at: string
): StepFinalize | undefined {
  if (result.machine.status !== "failed" || parkedStepKey === null) return undefined
  // An escalation wait parked by a `maxVisits` transition out of `before.currentStep` belongs to
  // `before.waiting.stepId`; preserve the source step's already-succeeded attempt row intact.
  if (before.waiting && before.waiting.stepId !== before.currentStep) return undefined
  const error = result.machine.error
  return {
    stepKey: parkedStepKey,
    status: "failed",
    directive: "wait",
    output: before.parkedOutput === undefined ? null : before.parkedOutput,
    outcome: null,
    metrics: null,
    errorCode: error?.code ?? null,
    errorMessage: error?.message ?? null,
    finishedAt: at,
  }
}
