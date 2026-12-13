import { isTerminalStatus, type Backend, type SerializedError, type WorkflowRun } from "openworkflow/backend"

/** How soon a run is offered again after this node failed it right after claiming it. */
const CLAIM_FAILURE_RETRY_MS = 250

export type ClaimDecision =
  | { readonly action: "run" }
  /** Hand the run straight back; it becomes claimable again after `retryInMs`. */
  | { readonly action: "release"; readonly retryInMs: number }

/** Hooks the engine guard wraps around the raw backend. All are optional. */
export interface EngineGuard {
  /** This node just claimed a run. Called before any workflow code runs. */
  onClaimed?: (run: WorkflowRun, workerId: string) => Promise<ClaimDecision>
  /** The engine extended this node's lease on a run (heartbeat). */
  onLeaseExtended?: (runId: string) => void
  /** Another worker took the run over, or the run left `running` while this node still held it. */
  onLeaseLost?: (runId: string) => void
  /** The engine terminally failed a run. Used to reconcile the projection so it is never left non-terminal. */
  onRunFailed?: (runId: string, error: SerializedError) => void
}

/**
 * True when the run no longer exists or has finished. Unexpected backend/database query errors are
 * rethrown rather than swallowed as "gone" so real outages remain observable.
 */
export async function isGoneOrFinished(backend: Backend, runId: string): Promise<boolean> {
  const run = await backend.getWorkflowRun({ workflowRunId: runId })
  return run === null || isTerminalStatus(run.status)
}

/**
 * Wrap the engine backend in a transparent proxy so pipes can observe the claim/lease/failure lifecycle
 * that OpenWorkflow does not expose, without touching the workflow body:
 *
 * - claim-time entity locking (a busy entity releases the run instead of occupying a worker slot),
 * - lease heartbeats to renew entity locks and detect a lost lease,
 * - terminal engine failures projected onto `pipes_runs`.
 *
 * Everything not listed here is forwarded to the real backend untouched.
 */
export function guardBackend(inner: Backend, guard: EngineGuard): Backend {
  const release = async (runId: string, workerId: string, retryInMs: number): Promise<void> => {
    try {
      await inner.sleepWorkflowRun({ workflowRunId: runId, workerId, availableAt: new Date(Date.now() + retryInMs) })
    } catch (error) {
      if (await isGoneOrFinished(inner, runId)) return
      throw error
    }
  }

  const overrides: Partial<Backend> = {
    async claimWorkflowRun(params) {
      const run = await inner.claimWorkflowRun(params)
      if (!run) return null
      let decision: ClaimDecision = { action: "run" }
      try {
        decision = (await guard.onClaimed?.(run, params.workerId)) ?? decision
      } catch (error) {
        // Never leave a run claimed but unexecuted: hand it back and let the lease logic retry later.
        await release(run.id, params.workerId, CLAIM_FAILURE_RETRY_MS).catch(() => {})
        throw error
      }
      if (decision.action === "release") {
        await release(run.id, params.workerId, decision.retryInMs)
        return null
      }
      return run
    },

    async extendWorkflowRunLease(params) {
      try {
        const run = await inner.extendWorkflowRunLease(params)
        guard.onLeaseExtended?.(params.workflowRunId)
        return run
      } catch (error) {
        // Only a run this worker provably no longer owns counts as a lost lease. An unreachable database
        // is not evidence of that, and aborting healthy work over it would re-run steps for nothing.
        const run = await inner.getWorkflowRun({ workflowRunId: params.workflowRunId }).catch(() => undefined)
        if (run && (run.status !== "running" || run.workerId !== params.workerId)) {
          guard.onLeaseLost?.(params.workflowRunId)
        }
        throw error
      }
    },

    async failWorkflowRun(params) {
      const run = await inner.failWorkflowRun(params)
      if (run.status === "failed") guard.onRunFailed?.(params.workflowRunId, params.error)
      return run
    },
  }

  return new Proxy(inner, {
    get(target, property) {
      const override = overrides[property as keyof Backend]
      if (override) return override
      const value: unknown = Reflect.get(target, property, target)
      return typeof value === "function" ? value.bind(target) : value
    },
  })
}
