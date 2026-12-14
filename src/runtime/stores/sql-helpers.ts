import type { RunStatus } from "../../core/types.js"
import { fail } from "../errors.js"
import {
  decodeKeyset,
  decodeSeq,
  resolveLimit,
  takeKeysetPage,
  takeSeqPage,
  type KeysetCursor,
  type KeysetRow,
  type Page,
  type PageRequest,
} from "../pagination.js"
import {
  emptyRunCounts,
  isTerminalRun,
  runFinished,
  runNotFound,
  type ListRunsFilter,
  type RunRecord,
} from "../store.js"
import {
  RUN_IDEMPOTENCY_INDEX,
  SIGNAL_CONSUMED_BY_INDEX,
  SIGNAL_IDEMPOTENCY_INDEX,
  UNIQUE_ACTIVE_EXTERNAL_KEY_INDEX,
  UNIQUE_EXTERNAL_KEY_INDEX,
} from "./schema.js"

const POSTGRES_UNIQUE_VIOLATION = "23505"

/**
 * The expected sequence for the one write that must land whatever the driver has already committed: a
 * failure the engine itself reported. No committed sequence can reach it, so the fence lets the write through.
 */
export const ANY_SEQUENCE = Number.MAX_SAFE_INTEGER

/** Known unique constraints raised by SQLite or PostgreSQL companion stores. */
export type StoreUniqueViolation =
  | "run_pkey"
  | "run_idempotency"
  | "run_external_key"
  | "run_active_external_key"
  | "signal_idempotency"
  | "signal_consumed_by"

/** How `cancelRun` ended, decided inside its transaction before throwing outside the transaction boundary. */
export type CancelOutcome =
  | { readonly kind: "canceled"; readonly run: RunRecord }
  | { readonly kind: "missing" }
  | { readonly kind: "finished"; readonly status: RunStatus }

export interface RunFilterEntry {
  readonly column: "workflow_id" | "status" | "current_step" | "external_key"
  readonly value: string
}

/** Decode cursor and validated page size for keyset-paginated queries (`fetchLimit = limit + 1`). */
export function resolveKeysetPageRequest(params: PageRequest = {}): {
  readonly cursor: KeysetCursor | null
  readonly limit: number
  readonly fetchLimit: number
} {
  const cursor = decodeKeyset(params.cursor)
  const limit = resolveLimit(params.limit)
  return { cursor, limit, fetchLimit: limit + 1 }
}

/** Decode cursor and validated page size for sequence-paginated queries (`fetchLimit = limit + 1`). */
export function resolveSeqPageRequest(params: PageRequest = {}): {
  readonly after: number | null
  readonly limit: number
  readonly fetchLimit: number
} {
  const after = decodeSeq(params.cursor)
  const limit = resolveLimit(params.limit)
  return { after, limit, fetchLimit: limit + 1 }
}

/** Slice an over-fetched keyset batch into a page and map each returned row. */
export function buildKeysetPage<TRow, TItem>(
  rows: readonly TRow[],
  limit: number,
  position: (row: TRow) => KeysetRow,
  map: (row: TRow) => TItem
): Page<TItem> {
  const page = takeKeysetPage(rows, limit, position)
  return { data: page.data.map(map), pagination: page.pagination }
}

/** Slice an over-fetched sequence batch into a page and map each returned row. */
export function buildSeqPage<TRow, TItem>(
  rows: readonly TRow[],
  limit: number,
  seqOf: (row: TRow) => number,
  map: (row: TRow) => TItem
): Page<TItem> {
  const page = takeSeqPage(rows, limit, seqOf)
  return { data: page.data.map(map), pagination: page.pagination }
}

/** Extract the active equality filters for `listRuns` in deterministic column order. */
export function runFilterEntries(filter: ListRunsFilter): RunFilterEntry[] {
  const entries: RunFilterEntry[] = []
  if (filter.workflowId !== undefined) entries.push({ column: "workflow_id", value: filter.workflowId })
  if (filter.status !== undefined) entries.push({ column: "status", value: filter.status })
  if (filter.step !== undefined) entries.push({ column: "current_step", value: filter.step })
  if (filter.externalKey !== undefined) entries.push({ column: "external_key", value: filter.externalKey })
  return entries
}

/** Fold `GROUP BY status` count rows into a complete zero-initialized `Record<RunStatus, number>`. */
export function aggregateRunStatusCounts(
  rows: readonly { readonly status: RunStatus; readonly count: number }[]
): Record<RunStatus, number> {
  const status = emptyRunCounts()
  for (const row of rows) {
    if (Object.hasOwn(status, row.status)) status[row.status] = row.count
  }
  return status
}

/** Evaluate whether a driver may still write to a run at `expectedSeq`. */
export function evaluateFence(
  run: { readonly status: RunStatus; readonly transition_seq: number } | null | undefined,
  expectedSeq: number
): "ok" | "duplicate" | "rejected" {
  if (!run || isTerminalRun(run.status) || run.transition_seq > expectedSeq) return "rejected"
  return run.transition_seq === expectedSeq ? "duplicate" : "ok"
}

/** Translate a transactional `cancelRun` decision into the store's public return or error contract. */
export function resolveCancelOutcome(runId: string, outcome: CancelOutcome): RunRecord {
  if (outcome.kind === "missing") runNotFound(runId)
  if (outcome.kind === "finished") runFinished(runId, outcome.status)
  return outcome.run
}

/** Compute the effective `now` and optional `created_at <= cutoff` boundary for JS-clock stores. */
export function resolvePendingSignalWindow(params: {
  readonly olderThan?: string
  readonly minAgeMs?: number
  readonly now?: string
}): { readonly now: string; readonly cutoff: string | undefined } {
  const now = params.now ?? new Date().toISOString()
  const cutoff =
    params.minAgeMs !== undefined ? new Date(Date.parse(now) - params.minAgeMs).toISOString() : params.olderThan
  return { now, cutoff }
}

/** Classify a database unique-constraint error from PostgreSQL (`23505`) or SQLite, or `null` if unrelated. */
export function classifyUniqueViolation(error: unknown): StoreUniqueViolation | null {
  if ((error as { code?: unknown } | null)?.code === POSTGRES_UNIQUE_VIOLATION) {
    const constraint = (error as { constraint_name?: unknown }).constraint_name
    if (constraint === UNIQUE_EXTERNAL_KEY_INDEX) return "run_external_key"
    if (constraint === UNIQUE_ACTIVE_EXTERNAL_KEY_INDEX) return "run_active_external_key"
    if (constraint === "pipes_runs_pkey") return "run_pkey"
    if (constraint === RUN_IDEMPOTENCY_INDEX) return "run_idempotency"
    if (constraint === SIGNAL_IDEMPOTENCY_INDEX) return "signal_idempotency"
    if (constraint === SIGNAL_CONSUMED_BY_INDEX) return "signal_consumed_by"
    return null
  }
  if (error instanceof Error && error.message.includes("UNIQUE constraint failed:")) {
    if (error.message.includes("pipes_runs.external_key")) return "run_external_key"
    if (error.message.includes("pipes_runs.idempotency_key")) return "run_idempotency"
    if (error.message.includes("pipes_runs.run_id")) return "run_pkey"
    if (error.message.includes("pipes_signal_buffer.idempotency_key")) return "signal_idempotency"
    if (error.message.includes("pipes_signal_buffer.consumed_by")) return "signal_consumed_by"
  }
  return null
}

/** Throw a descriptive conflict error when enabling `uniqueExternalKey: true` on a database with duplicate keys. */
export function duplicateExternalKeyIndexConflict(): never {
  throw fail(
    "duplicate_external_key",
    "Cannot enable uniqueExternalKey: existing runs contain duplicate (workflow_id, external_key) values.",
    409
  )
}

/** Throw a descriptive conflict error when enabling `uniqueExternalKey: "active"` with overlapping active runs. */
export function activeExternalKeyIndexConflict(): never {
  throw fail(
    "external_key_conflict",
    'Cannot enable uniqueExternalKey: "active": existing active runs contain duplicate (workflow_id, external_key) values.',
    409
  )
}
