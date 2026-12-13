import { PipeError } from "../core/errors.js"
import type { StepAbortReason } from "../core/step-runner.js"

/** Why pipes aborted a run's `AbortSignal`. Users only ever see the standard `AbortSignal`. */
export type AbortReason = StepAbortReason

const ABORT_CODE = "run_aborted"

/** The `AbortSignal.reason` pipes aborts with. Carries the typed reason in `details`. */
function createAbortReason(reason: AbortReason): PipeError {
  return new PipeError(`Run aborted (${reason})`, { code: ABORT_CODE, details: { reason } })
}

/**
 * Tracks the runs this process is actively executing and aborts them with typed internal reasons.
 *
 * Cancellation is only "instant" in-process: `client.cancel()` commits durably first, then publishes on
 * the `ControlBus`, and every node that holds the run aborts it here.
 */
export class AbortRegistry {
  readonly #controllers = new Map<string, AbortController>()
  readonly #reasons = new Map<string, AbortReason>()

  /** Number of runs currently tracked. */
  get size(): number {
    return this.#controllers.size
  }

  /** Run ids currently tracked, including ones already aborted but not yet released. */
  activeRunIds(): IterableIterator<string> {
    return this.#controllers.keys()
  }

  has(runId: string): boolean {
    return this.#controllers.has(runId)
  }

  /** The signal steps of this run must honour. Registering twice returns the same signal. */
  register(runId: string): AbortSignal {
    let controller = this.#controllers.get(runId)
    if (!controller) {
      controller = new AbortController()
      this.#controllers.set(runId, controller)
    }
    return controller.signal
  }

  /** Why this run was aborted, or `null` while it is still running. */
  reason(runId: string): AbortReason | null {
    return this.#reasons.get(runId) ?? null
  }

  /** Abort a run if it is tracked and still running. Returns whether this call triggered the abort. */
  abort(runId: string, reason: AbortReason): boolean {
    const controller = this.#controllers.get(runId)
    if (!controller || controller.signal.aborted) return false
    this.#reasons.set(runId, reason)
    controller.abort(createAbortReason(reason))
    return true
  }

  /** Abort every tracked run (server shutdown). Returns how many runs were aborted. */
  abortAll(reason: AbortReason): number {
    let aborted = 0
    for (const runId of this.#controllers.keys()) {
      if (this.abort(runId, reason)) aborted += 1
    }
    return aborted
  }

  /** Stop tracking a run once its execution ended. A no-op for unknown runs. */
  release(runId: string): void {
    this.#controllers.delete(runId)
    this.#reasons.delete(runId)
  }
}
