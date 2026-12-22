import type { DurableStepOutcome, RunError, RunStatus, StepAttemptRecord, TransitionRecord } from "../../core/types.js"
import type { KeysetRow } from "../pagination.js"
import type { RunRecord, SignalEnvelope, SignalStatus, StepOutcomeRecord } from "../store.js"
import type { StoreDialect } from "./schema.js"

/** How a store dialect returns JSON columns: raw JSON text (SQLite) or already-parsed values (PostgreSQL `jsonb`). */
export type JsonEncoding = StoreDialect["json"]

/** Timestamp column value as returned by SQLite (`TEXT`) or PostgreSQL (`timestamptz` -> `Date`). */
export type RawTimestamp = string | Date

/** Canonical `SELECT` column list for `pipes_runs` (excludes internal-only `namespace_id`, `idempotency_key`, and `unique_key`). */
export const RUN_COLUMNS = `"run_id", "workflow_id", "workflow_version", "external_key", "retried_from_run_id",
  "schedule_id", "stop_after", "entity_key", "idempotency_hash", "status", "current_step", "state", "input", "output", "waiting", "error", "metrics",
  "step_visits", "total_transitions", "transition_seq", "created_at", "updated_at", "started_at", "finished_at"`

/** Canonical `SELECT` column list for `pipes_step_attempts` (excludes internal crash-adoption `outcome`). */
export const STEP_COLUMNS = `"id", "run_id", "step_id", "step_key", "visit", "attempt", "infra_attempt", "wait_epoch",
  "status", "directive", "input", "output", "metrics", "error_code", "error_message", "started_at", "finished_at", "created_at"`

/** Internal `SELECT` column list for crash-recovery adoption of `pipes_step_attempts.outcome`. */
export const STEP_OUTCOME_COLUMNS = `"status", "outcome", "finished_at"`

/** Canonical `SELECT` and `INSERT` column list for `pipes_transitions` (after `"namespace_id"`). */
export const TRANSITION_COLUMNS = `"id", "run_id", "seq", "step_key", "from_step", "to_step", "from_status", "to_status",
  "outcome", "visit", "attempt", "patches", "note", "metrics", "created_at"`

/** Canonical `SELECT` column list for `pipes_signal_buffer`. */
export const SIGNAL_COLUMNS = `"id", "run_id", "signal_name", "payload", "patch", "goto_step", "note", "status",
  "created_at"`

export interface RawRunRow {
  readonly run_id: string
  readonly workflow_id: string
  readonly workflow_version: string
  readonly external_key: string | null
  readonly retried_from_run_id: string | null
  readonly schedule_id: string | null
  readonly stop_after: string | null
  readonly entity_key: string | null
  readonly idempotency_hash: string | null
  readonly status: RunStatus
  readonly current_step: string | null
  readonly state: unknown
  readonly input: unknown
  readonly output: unknown
  readonly waiting: unknown
  readonly error: unknown
  readonly metrics: unknown
  readonly step_visits: unknown
  readonly total_transitions: number
  readonly transition_seq: number
  readonly created_at: RawTimestamp
  readonly updated_at: RawTimestamp
  readonly started_at: RawTimestamp | null
  readonly finished_at: RawTimestamp | null
}

export interface RawStepRow {
  readonly id: string
  readonly run_id: string
  readonly step_id: string
  readonly step_key: string
  readonly visit: number
  readonly attempt: number
  readonly infra_attempt: number
  readonly wait_epoch: number
  readonly status: StepAttemptRecord["status"]
  readonly directive: StepAttemptRecord["directive"]
  readonly input: unknown
  readonly output: unknown
  readonly metrics: unknown
  readonly error_code: string | null
  readonly error_message: string | null
  readonly started_at: RawTimestamp
  readonly finished_at: RawTimestamp | null
  readonly created_at: RawTimestamp
}

export interface RawStepOutcomeRow {
  readonly status: StepAttemptRecord["status"]
  readonly outcome: unknown
  readonly finished_at: RawTimestamp | null
}

export interface RawTransitionRow {
  readonly id: string
  readonly run_id: string
  readonly seq: number
  readonly step_key: string | null
  readonly from_step: string | null
  readonly to_step: string | null
  readonly from_status: RunStatus | null
  readonly to_status: RunStatus
  readonly outcome: TransitionRecord["outcome"]
  readonly visit: number
  readonly attempt: number
  readonly patches: unknown
  readonly note: string | null
  readonly metrics: unknown
  readonly created_at: RawTimestamp
}

export interface RawSignalRow {
  readonly id: string
  readonly run_id: string
  readonly signal_name: string
  readonly payload: unknown
  readonly patch: unknown
  readonly goto_step: string | null
  readonly note: string | null
  readonly status: SignalStatus
  readonly created_at: RawTimestamp
}

/**
 * Normalize a JSON column value across SQLite (`TEXT`) and PostgreSQL (`jsonb`).
 * Explicit `encoding` prevents double-parsing string payloads/outputs already decoded by `postgres.js`.
 */
export function asJsonValue(value: unknown, encoding: JsonEncoding): unknown {
  if (value === null || value === undefined) return null
  return encoding === "TEXT" && typeof value === "string" ? JSON.parse(value) : value
}

/** Normalize a timestamp column value across SQLite (`TEXT`) and PostgreSQL (`timestamptz` -> `Date`). */
export function asIsoString(value: RawTimestamp): string
export function asIsoString(value: RawTimestamp | null): string | null
export function asIsoString(value: RawTimestamp | null): string | null {
  if (value === null) return null
  return value instanceof Date ? value.toISOString() : value
}

export function mapRun(raw: RawRunRow, json: JsonEncoding): RunRecord {
  return {
    id: raw.run_id,
    workflowId: raw.workflow_id,
    workflowVersion: raw.workflow_version,
    externalKey: raw.external_key,
    retriedFromRunId: raw.retried_from_run_id,
    scheduleId: raw.schedule_id,
    stopAfter: raw.stop_after,
    entityKey: raw.entity_key,
    idempotencyHash: raw.idempotency_hash,
    status: raw.status,
    currentStep: raw.current_step,
    state: asJsonValue(raw.state, json) as Record<string, unknown>,
    input: asJsonValue(raw.input, json),
    output: asJsonValue(raw.output, json),
    waiting: asJsonValue(raw.waiting, json) as RunRecord["waiting"],
    error: asJsonValue(raw.error, json) as RunError | null,
    metrics: asJsonValue(raw.metrics, json) as RunRecord["metrics"],
    stepVisits: asJsonValue(raw.step_visits, json) as Record<string, number>,
    totalTransitions: raw.total_transitions,
    transitionSeq: raw.transition_seq,
    createdAt: asIsoString(raw.created_at),
    updatedAt: asIsoString(raw.updated_at),
    startedAt: asIsoString(raw.started_at),
    finishedAt: asIsoString(raw.finished_at),
  }
}

export function mapStep(raw: RawStepRow, json: JsonEncoding): StepAttemptRecord {
  return {
    id: raw.id,
    runId: raw.run_id,
    stepId: raw.step_id,
    stepKey: raw.step_key,
    visit: raw.visit,
    attempt: raw.attempt,
    infraAttempt: raw.infra_attempt,
    waitEpoch: raw.wait_epoch,
    status: raw.status,
    directive: raw.directive,
    input: asJsonValue(raw.input, json),
    output: asJsonValue(raw.output, json),
    metrics: asJsonValue(raw.metrics, json) as StepAttemptRecord["metrics"],
    errorCode: raw.error_code,
    errorMessage: raw.error_message,
    startedAt: asIsoString(raw.started_at),
    finishedAt: asIsoString(raw.finished_at),
  }
}

export function mapStepOutcome(raw: RawStepOutcomeRow, json: JsonEncoding): StepOutcomeRecord {
  return {
    status: raw.status,
    outcome: asJsonValue(raw.outcome, json) as DurableStepOutcome | null,
    finishedAt: asIsoString(raw.finished_at),
  }
}

export function mapTransition(raw: RawTransitionRow, json: JsonEncoding): TransitionRecord {
  return {
    id: raw.id,
    runId: raw.run_id,
    seq: raw.seq,
    stepKey: raw.step_key,
    fromStep: raw.from_step,
    toStep: raw.to_step,
    fromStatus: raw.from_status,
    toStatus: raw.to_status,
    outcome: raw.outcome,
    visit: raw.visit,
    attempt: raw.attempt,
    patches: asJsonValue(raw.patches, json) as TransitionRecord["patches"],
    note: raw.note,
    metrics: asJsonValue(raw.metrics, json) as TransitionRecord["metrics"],
    createdAt: asIsoString(raw.created_at),
  }
}

export function mapSignal(raw: RawSignalRow, json: JsonEncoding): SignalEnvelope {
  return {
    id: raw.id,
    runId: raw.run_id,
    signalName: raw.signal_name,
    payload: asJsonValue(raw.payload, json),
    patch: asJsonValue(raw.patch, json) as Record<string, unknown> | null,
    gotoStep: raw.goto_step,
    note: raw.note,
    status: raw.status,
    createdAt: asIsoString(raw.created_at),
  }
}

/** Keyset cursor position extracted from a raw `pipes_runs` row. */
export function runCursor(raw: Pick<RawRunRow, "created_at" | "run_id">): KeysetRow {
  return { createdAt: asIsoString(raw.created_at), id: raw.run_id }
}

/** Keyset cursor position extracted from a raw `pipes_step_attempts` row. */
export function stepCursor(raw: Pick<RawStepRow, "created_at" | "id">): KeysetRow {
  return { createdAt: asIsoString(raw.created_at), id: raw.id }
}
