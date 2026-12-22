import type { MachineTransitionEvent } from "../core/reducer.js"
import {
  ACTIVE_RUN_STATUSES,
  TERMINAL_RUN_STATUSES,
  type DurableStepOutcome,
  type PipeRun,
  type RunError,
  type RunStatus,
  type StepAttemptRecord,
  type StepMetrics,
  type TransitionRecord,
} from "../core/types.js"
import { fail } from "./errors.js"
import type { Page, PageRequest } from "./pagination.js"

const TERMINAL_RUN_STATUS_SET: ReadonlySet<RunStatus> = new Set(TERMINAL_RUN_STATUSES)
/** Every status, active first: the order run counts come back in. */
const RUN_STATUSES: readonly RunStatus[] = [...ACTIVE_RUN_STATUSES, ...TERMINAL_RUN_STATUSES]

/** The active statuses as an SQL list, for the stores' `IN (...)`. */
export const ACTIVE_RUN_STATUSES_SQL = `(${ACTIVE_RUN_STATUSES.map(status => `'${status}'`).join(", ")})`

/** Run counts before any run is counted: one zero per status. */
export function emptyRunCounts(): Record<RunStatus, number> {
  return Object.fromEntries(RUN_STATUSES.map(status => [status, 0])) as Record<RunStatus, number>
}

export function isTerminalRun(status: RunStatus): boolean {
  return TERMINAL_RUN_STATUS_SET.has(status)
}

/** True for terminal statuses that persist the final step's output on `pipes_runs.output`. */
export function hasRunOutput(status: RunStatus): boolean {
  return status === "completed" || status === "stopped"
}

/** Type guard for the four active and four terminal statuses a `PipeRun` can have. */
export function isRunStatus(value: unknown): value is RunStatus {
  return typeof value === "string" && RUN_STATUSES.includes(value as RunStatus)
}

/** The failures every store reports the same way. */
export function externalKeyConflict(run: NewRun): never {
  const key = run.externalKey ?? run.uniqueKey ?? null
  throw fail(
    "external_key_conflict",
    `An active run with externalKey "${key}" already exists for workflow "${run.workflowId}".`,
    409,
    { workflowId: run.workflowId, externalKey: key }
  )
}

export function runNotFound(runId: string): never {
  throw fail("run_not_found", `Run "${runId}" was not found.`, 404)
}

export function runFinished(runId: string, status: RunStatus): never {
  throw fail("run_finished", `Run "${runId}" already finished with status "${status}".`, 409, { runId, status })
}

/**
 * Engine signal a run parks on while waiting for `name`. One address per run and signal name, so a
 * delivered signal can only ever wake the run it was sent to.
 */
export function signalAddress(runId: string, signalName: string): string {
  return `${runId}:${signalName}`
}

/** A `PipeRun` plus internal bookkeeping columns. Never returned directly by `PipeClient`. */
export interface RunRecord extends PipeRun {
  readonly entityKey: string | null
  readonly idempotencyHash: string | null
}

/** The run as callers see it: the stored record without internal bookkeeping fields. */
export function toPipeRun(record: RunRecord): PipeRun {
  const { entityKey: _entityKey, idempotencyHash: _idempotencyHash, ...run } = record
  return run
}

/** The part of a run the reducer owns: what a commit writes onto `pipes_runs`. */
export type RunProjection = Pick<
  RunRecord,
  "status" | "currentStep" | "state" | "waiting" | "error" | "metrics" | "totalTransitions" | "stepVisits"
>

export interface NewRun {
  readonly runId: string
  readonly workflowId: string
  readonly workflowVersion: string
  readonly externalKey: string | null
  /** Per-workflow active uniqueness key (`overlap: "reject"`), or `null` when active collisions are not rejected. */
  readonly uniqueKey?: string | null
  readonly retriedFromRunId: string | null
  /** OpenWorkflow schedule ID when triggered by a cron schedule, or `null` for manual/retried runs. */
  readonly scheduleId?: string | null
  /** Step boundary after which outgoing transitions halt the run with `status: "stopped"`, or `null`. */
  readonly stopAfter?: string | null
  /** Entity key used to serialize overlapping runs (`overlap: "queue"`), or `null` when the run is not serialized. */
  readonly entityKey: string | null
  readonly idempotencyKey: string | null
  /** Canonical request fingerprint stored with `idempotencyKey` to detect conflicting replays. */
  readonly idempotencyHash?: string | null
  readonly startStep: string
  /** Validated, JSON-serializable initial state. */
  readonly state: Record<string, unknown>
  /** Optional validated workflow primer input (stored as `null` when omitted or `undefined`). */
  readonly input?: unknown
}

export interface CreateRunOptions {
  readonly createdAt: string
  /** Note recorded on the run's `created` transition (e.g. the `retry()` note). */
  readonly note: string | null
}

export interface ListRunsFilter {
  readonly workflowId?: string
  readonly status?: RunStatus
  readonly step?: string
  readonly externalKey?: string
  readonly scheduleId?: string
}

export interface WorkflowRunCounts {
  readonly status: Readonly<Record<RunStatus, number>>
  /** Active (non-terminal) runs currently sitting on each step, most crowded first. */
  readonly steps: readonly { readonly step: string; readonly count: number }[]
}

/** Ledger row written when a step starts executing. */
export interface StepStart {
  readonly stepKey: string
  readonly stepId: string
  readonly visit: number
  readonly attempt: number
  readonly infraAttempt: number
  readonly waitEpoch: number
  /** Clean JSON input payload passed into this step attempt (stored as `null` when omitted or `undefined`). */
  readonly input?: unknown
  /** Last transition the driver has reduced; refuses to write over a newer projection. */
  readonly expectedSeq: number
  readonly stepVisits: Readonly<Record<string, number>>
  readonly startedAt: string
}

/** Final state of a step ledger row. */
export interface StepFinalize {
  readonly stepKey: string
  readonly status: Exclude<StepAttemptRecord["status"], "running">
  readonly directive: StepAttemptRecord["directive"]
  /** Optional validated/transformed input to persist onto `pipes_step_attempts.input` upon finalization. */
  readonly input?: unknown
  /** Clean JSON user output produced by `step.run()` (never raw `DurableStepOutcome`), or `null`. */
  readonly output: unknown
  /** Internal `DurableStepOutcome` persisted for crash-recovery adoption, or `null`. */
  readonly outcome?: DurableStepOutcome | null
  readonly metrics: StepMetrics | null
  readonly errorCode: string | null
  readonly errorMessage: string | null
  readonly finishedAt: string
}

/** Internal step attempt outcome fetched during crash recovery (never exposed on `StepAttemptRecord`). */
export interface StepOutcomeRecord {
  readonly status: StepAttemptRecord["status"]
  readonly outcome: DurableStepOutcome | null
  readonly finishedAt: string | null
}

/** Result of looking up the latest persisted step input for `(runId, stepId)`. */
export interface LastStepInputResult {
  readonly found: boolean
  readonly input: unknown
  /** True when the latest attempt row persisted a validated outcome (not an input validation failure). */
  readonly validated: boolean
}

export type CommitResult = "applied" | "duplicate" | "rejected"

export interface CommitTransitionParams {
  readonly runId: string
  readonly seq: number
  readonly transition: MachineTransitionEvent
  readonly run: RunProjection
  /** Final workflow output persisted to `pipes_runs.output` when `run.status` is `"completed"` or `"stopped"`. */
  readonly finalOutput?: unknown
  readonly updatedAt: string
  readonly finishedAt: string | null
  /** Overwrites the ledger row of a step that already started (e.g. a parked step failing on wait timeout). */
  readonly finalize?: StepFinalize
}

export type SignalStatus = "pending" | "delivered" | "expired"

export interface NewSignal {
  readonly runId: string
  readonly signalName: string
  readonly payload: unknown
  /** Plain partial state object applied when the signal is consumed. */
  readonly patch: Record<string, unknown> | null
  readonly gotoStep: string | null
  readonly note: string | null
  readonly idempotencyKey: string | null
  readonly expiresAt: string | null
}

/** JSON-only signal record. Crosses OpenWorkflow's signal payload, so it must stay plain data. */
export interface SignalEnvelope {
  readonly id: string
  readonly runId: string
  readonly signalName: string
  readonly payload: unknown
  readonly patch: Record<string, unknown> | null
  readonly gotoStep: string | null
  readonly note: string | null
  readonly status: SignalStatus
  readonly createdAt: string
}

export interface EnqueueSignalResult {
  readonly signal: SignalEnvelope
  /** True when an earlier call already enqueued the same `idempotencyKey`. */
  readonly duplicate: boolean
}

export type EntityLockGrant =
  /** The run has nothing to serialize (no `entityKey`, or already terminal). */
  | { readonly kind: "none" }
  | { readonly kind: "granted"; readonly fencingToken: number }
  /** Another run currently owns the entity. */
  | { readonly kind: "busy" }

/**
 * Durable companion storage for the OpenWorkflow engine: `pipes_runs`, `pipes_step_attempts`,
 * `pipes_transitions`, `pipes_signal_buffer`, and `pipes_entity_locks`.
 *
 * Every method is atomic. The engine owns replay and claiming; the store owns the queryable
 * projection (fenced by the monotonic `transition_seq`), the signal buffer, and entity locks.
 */
export interface PipeStore {
  readonly namespace: string

  /** Apply pending, idempotent schema migrations. */
  migrate(): Promise<void>
  /** Verify the database answers a trivial query. */
  ping(): Promise<void>
  close(): Promise<void>

  /**
   * Create the run, or answer with one that is already there: the run this id was given to, or the one an
   * earlier call made under the same `idempotencyKey`. The caller tells a replay from a creation by
   * comparing the id it asked for with the id it got back.
   *
   * Throws `external_key_conflict` when `uniqueKey` is set and another active run for the same workflow
   * already holds it.
   */
  createRun(run: NewRun, options: CreateRunOptions): Promise<RunRecord>
  getRun(runId: string): Promise<RunRecord | null>
  getRunByIdempotencyKey(workflowId: string, idempotencyKey: string): Promise<RunRecord | null>
  listRuns(filter: ListRunsFilter, params?: PageRequest): Promise<Page<PipeRun>>
  countRuns(workflowId: string): Promise<WorkflowRunCounts>

  /** Marks a step as running and flips the run to `running`. Returns `false` when the run is gone, terminal, or ahead of the driver. */
  beginStep(runId: string, start: StepStart): Promise<boolean>
  /**
   * Append one transition and move the projection forward in a single transaction.
   * - `"applied"`: the transition advanced the projection.
   * - `"duplicate"`: this exact `seq` was already committed (safe to continue; nothing was written).
   * - `"rejected"`: the run is gone or terminal, or a newer transition already won. Stop working on it.
   */
  commitTransition(params: CommitTransitionParams): Promise<CommitResult>
  /** Finalize a step without emitting a transition (a step paused by `shutdown_yield`). */
  parkStep(runId: string, finalize: StepFinalize, expectedSeq: number): Promise<boolean>
  /** Mark a non-terminal run `failed` (engine-level failure the driver could not project). */
  failRun(runId: string, error: RunError, at: string): Promise<boolean>
  /** Durable cancel. Throws `run_not_found` / `run_finished`; idempotent when already canceled. */
  cancelRun(runId: string, at: string): Promise<RunRecord>

  getStepAttempt(runId: string, stepKey: string): Promise<StepAttemptRecord | null>
  /** Internal crash-recovery lookup returning persisted `pipes_step_attempts.outcome` without exposing it on `StepAttemptRecord`. */
  getStepOutcome(runId: string, stepKey: string): Promise<StepOutcomeRecord | null>
  /** Return the latest persisted attempt's `input` for `(runId, stepId)`, ordered by `started_at DESC, id DESC`. */
  getLastStepInput(runId: string, stepId: string): Promise<LastStepInputResult>
  listSteps(runId: string, params?: PageRequest): Promise<Page<StepAttemptRecord>>
  listHistory(runId: string, params?: PageRequest): Promise<Page<TransitionRecord>>

  /**
   * The signal already buffered under `idempotencyKey` for this run and name, whatever became of it. Lets
   * a sender that retries after a timeout learn the original outcome, even once the run has finished.
   */
  findSignal(runId: string, signalName: string, idempotencyKey: string): Promise<SignalEnvelope | null>
  /** Buffer a signal for a run. At-most-once per `(runId, signalName, idempotencyKey)`. */
  enqueueSignal(signal: NewSignal, at: string): Promise<EnqueueSignalResult>
  /**
   * Atomically take the oldest pending signal for `signalName`. Idempotent per `waitKey`: re-running
   * the same wait (crash recovery) returns the same envelope instead of consuming a second signal.
   */
  consumeSignal(params: {
    readonly runId: string
    readonly signalName: string
    readonly waitKey: string
    readonly at: string
  }): Promise<SignalEnvelope | null>
  markSignalDelivered(signalId: string, waitKey: string | null, at: string): Promise<void>
  /** Expire pending signals of a run (all of them, or only one signal name). Returns the number expired. */
  expireSignals(runId: string, signalName: string | null): Promise<number>
  /** Mark pending signals whose `expiresAt` has passed as `expired`. Returns the number expired. */
  expireOverdueSignals(at?: string): Promise<number>
  /**
   * Buffered signals still waiting for their run, oldest first, excluding expired rows. Only runs parked
   * on a wait are included: they are the ones a re-delivery can wake, while every other run drains its
   * buffer itself when it next reaches a wait.
   */
  listPendingSignals(params: {
    readonly limit: number
    readonly olderThan?: string
    readonly minAgeMs?: number
    readonly now?: string
  }): Promise<SignalEnvelope[]>

  acquireRunLock(params: { readonly runId: string; readonly leaseMs: number }): Promise<EntityLockGrant>
  renewRunLock(params: {
    readonly runId: string
    readonly fencingToken: number
    readonly leaseMs: number
  }): Promise<boolean>
  releaseRunLock(params: { readonly runId: string; readonly fencingToken: number }): Promise<void>
}
