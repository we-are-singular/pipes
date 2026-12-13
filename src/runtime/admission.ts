import type { WorkflowRun } from "openworkflow/backend"
import type { AbortRegistry } from "./abort-registry.js"
import type { ClaimDecision, PipeConnection, RunEngine } from "./engine/index.js"
import { isTerminalRun, type PipeStore } from "./store.js"

/** How long a claimed run waits for a projection that its trigger has not written yet. */
const PROJECTION_WAIT_MS = 100
/** An engine run this old without a projection came from a trigger that died; it is cancelled. */
const ORPHAN_RUN_AGE_MS = 30_000
/** How often a run whose entity is busy is offered to the engine again. */
const ENTITY_LOCK_RETRY_MS = 250

export interface RunAdmissionDependencies {
  readonly aborts: AbortRegistry
  readonly leaseDurationMs: number
  readonly engine: () => RunEngine | null
  readonly store: () => PipeStore | null
  readonly onWarn: (message: string, error: unknown, runId?: string) => void
}

/**
 * Coordinates claim-time admission and per-entity lease locks for a `PipeServer` worker.
 *
 * Runs before any workflow code executes so runs blocked on a busy entity release their claim
 * instead of occupying a worker slot, renews held locks alongside engine heartbeats, and serializes
 * lock releases so a quickly re-claimed run never races its own prior release.
 */
export class RunAdmissionController {
  readonly #deps: RunAdmissionDependencies
  /** Fencing token of the entity lock this node holds per run. */
  readonly #locks = new Map<string, number>()
  /** Lock releases still in flight, so a re-claimed run never races its own release. */
  readonly #releases = new Map<string, Promise<void>>()

  constructor(deps: RunAdmissionDependencies) {
    this.#deps = deps
  }

  /**
   * Decide whether this node should execute a claimed run or hand it back to the engine.
   * Cleans up orphan and already-terminal engine runs before acquiring any entity lock.
   */
  async admit(connection: PipeConnection, run: WorkflowRun): Promise<ClaimDecision> {
    // Never let a run race the release of its own previous lock (same run, re-claimed).
    await this.#releases.get(run.id)?.catch(() => {})
    const record = await connection.store.getRun(run.id)
    if (!record) {
      // The engine assigns run ids, so `trigger` creates the engine run first and the projection right
      // after. Wait for it. An engine run this old without one came from a trigger that died in between.
      if (Date.now() - run.createdAt.getTime() > ORPHAN_RUN_AGE_MS) {
        await this.#deps
          .engine()
          ?.cancelRun(run.id)
          .catch(error => this.#deps.onWarn("Orphan cleanup failed", error, run.id))
      }
      return { action: "release", retryInMs: PROJECTION_WAIT_MS }
    }
    if (isTerminalRun(record.status)) {
      // Finished or canceled while its engine run stayed claimable, because the engine-side cancel failed.
      await this.#deps
        .engine()
        ?.cancelRun(run.id)
        .catch(error => this.#deps.onWarn("Engine cancel failed", error, run.id))
      return { action: "release", retryInMs: PROJECTION_WAIT_MS }
    }
    if (record.entityKey === null) return { action: "run" }

    const grant = await connection.store.acquireRunLock({
      runId: run.id,
      leaseMs: this.#deps.leaseDurationMs,
    })
    if (grant.kind === "busy") return { action: "release", retryInMs: ENTITY_LOCK_RETRY_MS }
    if (grant.kind === "granted") this.#locks.set(run.id, grant.fencingToken)
    return { action: "run" }
  }

  /** Keep the entity lock alive for as long as the engine keeps this node's lease on the run. */
  renew(connection: PipeConnection, runId: string): void {
    const fencingToken = this.#locks.get(runId)
    if (fencingToken === undefined) return
    const leaseMs = this.#deps.leaseDurationMs
    void connection.store
      .renewRunLock({ runId, fencingToken, leaseMs })
      .then(renewed => {
        // The lock expired and another run took the entity: step aside exactly as if the lease were lost.
        if (!renewed) this.loseLease(runId)
      })
      .catch(error => this.#deps.onWarn("Entity lock renewal failed", error, runId))
  }

  /**
   * Drop local lock ownership and signal the active step to abort with `lease_lost`. The driver
   * exits cleanly without writing to `pipes_runs` so a stale node cannot overwrite a newer claim.
   */
  loseLease(runId: string): void {
    this.#locks.delete(runId)
    this.#deps.aborts.abort(runId, "lease_lost")
  }

  /**
   * Called once per execution, whether it returned or threw. Parking (wait, sleep, backoff) and
   * finishing both end the execution, which is when a run must stop holding its entity.
   */
  release(runId: string): void {
    this.#deps.aborts.release(runId)
    const fencingToken = this.#locks.get(runId)
    const store = this.#deps.store()
    if (fencingToken === undefined || !store) return
    this.#locks.delete(runId)
    const pending: Promise<void> = store
      .releaseRunLock({ runId, fencingToken })
      .catch(error => this.#deps.onWarn("Entity lock release failed", error, runId))
      .finally(() => {
        if (this.#releases.get(runId) === pending) this.#releases.delete(runId)
      })
    this.#releases.set(runId, pending)
  }

  /** Forget all locally tracked lock tokens when the server disconnects or stops. */
  clear(): void {
    this.#locks.clear()
  }
}
