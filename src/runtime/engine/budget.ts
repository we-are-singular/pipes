import { PipeError } from "../../core/errors.js"

/**
 * OpenWorkflow must never retry on its own. Given to every workflow definition and every `step.run`, it
 * makes each engine attempt a single try, so `pipes` owns step retries and decides what is retriable.
 */
export const SINGLE_ATTEMPT_POLICY = { maximumAttempts: 1 } as const

/**
 * OpenWorkflow refuses to record more step attempts than this for one run, which is what bounds
 * `maxTransitions`. At most three attempts fall between one transition and the next: a parked wait costs a
 * poll of buffered signals, the park itself, and the resolution. A wait records two transitions for those
 * three and the step that asked for it, so two attempts per transition is the real ceiling. Three is
 * budgeted, to stay clear of the limit.
 */
export const ENGINE_STEP_LIMIT = 1000
const ENGINE_STEPS_PER_TRANSITION = 3
/** Headroom for retry backoff sleeps, shutdown yields, and the engine's own bookkeeping. */
const ENGINE_STEP_HEADROOM = 100

/** Largest `maxTransitions` a workflow can declare before a run could exhaust the engine's step budget. */
const MAX_TRANSITIONS = Math.floor((ENGINE_STEP_LIMIT - ENGINE_STEP_HEADROOM) / ENGINE_STEPS_PER_TRANSITION)

/**
 * Highest `maxTransitions` a workflow may declare on this engine, or a `PipeError` explaining the limit
 * when it is too high. Fails at startup instead of letting a long run die mid-flight on an engine limit.
 */
export function assertTransitionBudget(workflow: { readonly id: string; readonly maxTransitions: number }): number {
  if (
    !Number.isInteger(workflow.maxTransitions) ||
    workflow.maxTransitions < 1 ||
    workflow.maxTransitions > MAX_TRANSITIONS
  ) {
    throw new PipeError(
      `Workflow "${workflow.id}" declares maxTransitions ${String(workflow.maxTransitions)}, but this engine supports at most ${MAX_TRANSITIONS}.`,
      {
        code: "invalid_config",
        details: { workflowId: workflow.id, maxTransitions: workflow.maxTransitions, limit: MAX_TRANSITIONS },
      }
    )
  }
  return workflow.maxTransitions
}
