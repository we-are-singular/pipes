import { DatabaseSync, type StatementSync } from "node:sqlite"
import { createEmptyRunMetrics } from "../../core/reducer.js"
import type { PipeRun, RunError, RunStatus, StepAttemptRecord, TransitionRecord } from "../../core/types.js"
import { DEFAULT_NAMESPACE } from "../database.js"
import { createId } from "../id.js"
import type { Page, PageRequest } from "../pagination.js"
import {
  ACTIVE_RUN_STATUSES_SQL,
  duplicateExternalKey,
  externalKeyConflict,
  isTerminalRun,
  toPipeRun,
  type CommitResult,
  type CommitTransitionParams,
  type CreateRunOptions,
  type EnqueueSignalResult,
  type EntityLockGrant,
  type LastStepInputResult,
  type ListRunsFilter,
  type NewRun,
  type NewSignal,
  type PipeStore,
  type RunProjection,
  type RunRecord,
  type SignalEnvelope,
  type StepFinalize,
  type StepOutcomeRecord,
  type StepStart,
  type UniqueExternalKeyMode,
  type WorkflowRunCounts,
} from "../store.js"
import {
  RUN_COLUMNS,
  SIGNAL_COLUMNS,
  STEP_COLUMNS,
  STEP_OUTCOME_COLUMNS,
  TRANSITION_COLUMNS,
  asJsonValue,
  mapRun,
  mapSignal,
  mapStep,
  mapStepOutcome,
  mapTransition,
  runCursor,
  stepCursor,
  type RawRunRow,
  type RawSignalRow,
  type RawStepOutcomeRow,
  type RawStepRow,
  type RawTransitionRow,
} from "./mapping.js"
import {
  MIGRATIONS_TABLE,
  UNIQUE_ACTIVE_EXTERNAL_KEY_INDEX,
  UNIQUE_EXTERNAL_KEY_INDEX,
  createUniqueActiveExternalKeySql,
  createUniqueExternalKeySql,
  pipesMigrations,
  type StoreDialect,
} from "./schema.js"
import {
  ANY_SEQUENCE,
  activeExternalKeyIndexConflict,
  aggregateRunStatusCounts,
  buildKeysetPage,
  buildSeqPage,
  classifyUniqueViolation,
  duplicateExternalKeyIndexConflict,
  evaluateFence,
  resolveCancelOutcome,
  resolveKeysetPageRequest,
  resolvePendingSignalWindow,
  resolveSeqPageRequest,
  runFilterEntries,
  type CancelOutcome,
} from "./sql-helpers.js"

const DIALECT: StoreDialect = { schemaPrefix: "", json: "TEXT", timestamp: "TEXT" }
const JSON_ENCODING = DIALECT.json

/** Values `node:sqlite` accepts as positional parameters (its `SQLInputValue`, which the module does not export). */
type SqlParam = null | number | bigint | string | Uint8Array

const SELECT_RUN = `SELECT ${RUN_COLUMNS} FROM "pipes_runs" WHERE "namespace_id" = ? AND "run_id" = ?`
const SELECT_SIGNAL = `SELECT ${SIGNAL_COLUMNS} FROM "pipes_signal_buffer"`

const SELECT_RUN_BY_IDEMPOTENCY_KEY = `SELECT ${RUN_COLUMNS} FROM "pipes_runs"
  WHERE "namespace_id" = ? AND "workflow_id" = ? AND "idempotency_key" = ?`

const SELECT_SIGNAL_BY_IDEMPOTENCY_KEY = `${SELECT_SIGNAL}
  WHERE "namespace_id" = ? AND "run_id" = ? AND "signal_name" = ? AND "idempotency_key" = ?`

interface RawLockRow {
  owner_run_id: string
  fencing_token: number
  expires_at: string
}

function stringify(value: unknown): string | null {
  return value === null || value === undefined ? null : JSON.stringify(value)
}

export interface SqlitePipeStoreOptions {
  readonly namespace?: string
  readonly uniqueExternalKey?: UniqueExternalKeyMode
}

/**
 * `node:sqlite` companion store for `:memory:` or file databases. Enables WAL and a 5s busy timeout so
 * it can share a file with the OpenWorkflow engine connection; `BEGIN IMMEDIATE` serializes writers.
 */
export class SqlitePipeStore implements PipeStore {
  readonly namespace: string
  readonly #uniqueExternalKey: UniqueExternalKeyMode
  readonly #db: DatabaseSync
  readonly #statements = new Map<string, StatementSync>()

  constructor(path: string, options: SqlitePipeStoreOptions = {}) {
    this.namespace = options.namespace ?? DEFAULT_NAMESPACE
    this.#uniqueExternalKey = options.uniqueExternalKey ?? false
    this.#db = new DatabaseSync(path)
    this.#db.exec("PRAGMA busy_timeout = 5000")
    if (path !== ":memory:") this.#db.exec("PRAGMA journal_mode = WAL")
  }

  async migrate(): Promise<void> {
    this.#db.exec(`CREATE TABLE IF NOT EXISTS "${MIGRATIONS_TABLE}" ("version" INTEGER NOT NULL PRIMARY KEY)`)
    this.#transaction(() => {
      const applied = new Set(
        this.#allRows<{ version: number }>(`SELECT "version" FROM "${MIGRATIONS_TABLE}"`).map(row => row.version)
      )
      pipesMigrations(DIALECT).forEach((statements, index) => {
        const version = index + 1
        if (applied.has(version)) return
        for (const sql of statements) this.#db.exec(sql)
        this.#execute(`INSERT INTO "${MIGRATIONS_TABLE}" ("version") VALUES (?)`, version)
      })
      // Additive only: enabling uniqueExternalKey creates the requested index, while default false never drops existing indexes.
      if (this.#uniqueExternalKey === true) {
        try {
          this.#db.exec(createUniqueExternalKeySql(DIALECT))
        } catch (error) {
          if (classifyUniqueViolation(error) === "run_external_key") duplicateExternalKeyIndexConflict()
          throw error
        }
      } else if (this.#uniqueExternalKey === "active") {
        try {
          this.#db.exec(createUniqueActiveExternalKeySql(DIALECT))
        } catch (error) {
          if (classifyUniqueViolation(error) === "run_external_key") activeExternalKeyIndexConflict()
          throw error
        }
      }
    })
  }

  async ping(): Promise<void> {
    this.#firstRow<{ one: number }>("SELECT 1 AS one")
  }

  async close(): Promise<void> {
    this.#statements.clear()
    this.#db.close()
  }

  async createRun(run: NewRun, options: CreateRunOptions): Promise<RunRecord> {
    try {
      return this.#transaction(() => {
        const byId = this.#firstRow<RawRunRow>(SELECT_RUN, this.namespace, run.runId)
        // This engine run is projected already: an earlier attempt of the same call got there first.
        if (byId) return mapRun(byId, JSON_ENCODING)
        if (run.idempotencyKey !== null) {
          const byKey = this.#firstRow<RawRunRow>(
            SELECT_RUN_BY_IDEMPOTENCY_KEY,
            this.namespace,
            run.workflowId,
            run.idempotencyKey
          )
          if (byKey) return mapRun(byKey, JSON_ENCODING)
        }

        this.#execute(
          `INSERT INTO "pipes_runs" ("namespace_id", "idempotency_key", ${RUN_COLUMNS})
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?, ?, NULL, NULL, NULL, ?, ?, 0, 0, ?, ?, NULL, NULL)`,
          this.namespace,
          run.idempotencyKey,
          run.runId,
          run.workflowId,
          run.workflowVersion,
          run.externalKey,
          run.retriedFromRunId,
          run.entityKey,
          run.idempotencyHash ?? null,
          run.startStep,
          stringify(run.state),
          stringify(run.input),
          stringify(createEmptyRunMetrics()),
          stringify({ [run.startStep]: 1 }),
          options.createdAt,
          options.createdAt
        )
        this.#execute(
          `INSERT INTO "pipes_transitions" ("namespace_id", ${TRANSITION_COLUMNS})
           VALUES (?, ?, ?, 0, NULL, NULL, ?, NULL, 'pending', 'created', 1, 1, NULL, ?, NULL, ?)`,
          this.namespace,
          createId(),
          run.runId,
          run.startStep,
          options.note,
          options.createdAt
        )
        return mapRun(this.#firstRow<RawRunRow>(SELECT_RUN, this.namespace, run.runId)!, JSON_ENCODING)
      })
    } catch (error) {
      if (classifyUniqueViolation(error) === "run_external_key") this.#throwExternalKeyViolation(run)
      throw error
    }
  }

  async getRun(runId: string): Promise<RunRecord | null> {
    const row = this.#firstRow<RawRunRow>(SELECT_RUN, this.namespace, runId)
    return row ? mapRun(row, JSON_ENCODING) : null
  }

  async getRunByIdempotencyKey(workflowId: string, idempotencyKey: string): Promise<RunRecord | null> {
    const row = this.#firstRow<RawRunRow>(SELECT_RUN_BY_IDEMPOTENCY_KEY, this.namespace, workflowId, idempotencyKey)
    return row ? mapRun(row, JSON_ENCODING) : null
  }

  async listRuns(filter: ListRunsFilter, params?: PageRequest): Promise<Page<PipeRun>> {
    const { cursor, limit, fetchLimit } = resolveKeysetPageRequest(params)
    const conditions = ['"namespace_id" = ?']
    const values: SqlParam[] = [this.namespace]
    for (const entry of runFilterEntries(filter)) {
      conditions.push(`"${entry.column}" = ?`)
      values.push(entry.value)
    }
    if (cursor) {
      conditions.push('("created_at", "run_id") < (?, ?)')
      values.push(cursor.createdAt, cursor.id)
    }
    const rows = this.#allRows<RawRunRow>(
      `SELECT ${RUN_COLUMNS} FROM "pipes_runs" WHERE ${conditions.join(" AND ")}
       ORDER BY "created_at" DESC, "run_id" DESC LIMIT ?`,
      ...values,
      fetchLimit
    )
    return buildKeysetPage(rows, limit, runCursor, row => toPipeRun(mapRun(row, JSON_ENCODING)))
  }

  async countRuns(workflowId: string): Promise<WorkflowRunCounts> {
    const status = aggregateRunStatusCounts(
      this.#allRows<{ status: RunStatus; count: number }>(
        `SELECT "status", COUNT(*) AS "count" FROM "pipes_runs"
         WHERE "namespace_id" = ? AND "workflow_id" = ? GROUP BY "status"`,
        this.namespace,
        workflowId
      )
    )
    const steps = this.#allRows<{ step: string; count: number }>(
      `SELECT "current_step" AS "step", COUNT(*) AS "count" FROM "pipes_runs"
       WHERE "namespace_id" = ? AND "workflow_id" = ? AND "status" IN ${ACTIVE_RUN_STATUSES_SQL} AND "current_step" IS NOT NULL
       GROUP BY "current_step" ORDER BY "count" DESC, "current_step" ASC`,
      this.namespace,
      workflowId
    )
    return { status, steps }
  }

  async beginStep(runId: string, start: StepStart): Promise<boolean> {
    return this.#transaction(() => {
      if (this.#fence(runId, start.expectedSeq) === "rejected") return false
      // A step key executes once per run. The upsert only fires when a previous incarnation never
      // finished (crash), in which case its ledger row is reset; `id` and `created_at` are kept.
      this.#execute(
        `INSERT INTO "pipes_step_attempts" ("namespace_id", "run_id", "step_key", "id", "step_id", "visit", "attempt",
          "infra_attempt", "wait_epoch", "status", "input", "started_at", "created_at")
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'running', ?, ?, ?)
         ON CONFLICT ("namespace_id", "run_id", "step_key") DO UPDATE SET
          "step_id" = excluded."step_id", "visit" = excluded."visit", "attempt" = excluded."attempt",
          "infra_attempt" = excluded."infra_attempt", "wait_epoch" = excluded."wait_epoch", "status" = 'running',
          "directive" = NULL, "input" = excluded."input", "output" = NULL, "outcome" = NULL, "metrics" = NULL,
          "error_code" = NULL, "error_message" = NULL, "started_at" = excluded."started_at", "finished_at" = NULL`,
        this.namespace,
        runId,
        start.stepKey,
        createId(),
        start.stepId,
        start.visit,
        start.attempt,
        start.infraAttempt,
        start.waitEpoch,
        stringify(start.input),
        start.startedAt,
        start.startedAt
      )
      this.#execute(
        `UPDATE "pipes_runs" SET "status" = 'running', "current_step" = ?, "step_visits" = ?, "waiting" = NULL,
          "started_at" = COALESCE("started_at", ?), "updated_at" = ? WHERE "namespace_id" = ? AND "run_id" = ?`,
        start.stepId,
        stringify(start.stepVisits),
        start.startedAt,
        start.startedAt,
        this.namespace,
        runId
      )
      return true
    })
  }

  async commitTransition(params: CommitTransitionParams): Promise<CommitResult> {
    return this.#transaction(() => {
      const fence = this.#fence(params.runId, params.seq)
      if (fence !== "ok") return fence

      const t = params.transition
      this.#execute(
        `INSERT INTO "pipes_transitions" ("namespace_id", ${TRANSITION_COLUMNS})
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        this.namespace,
        createId(),
        params.runId,
        params.seq,
        t.stepKey,
        t.fromStep,
        t.toStep,
        t.fromStatus,
        t.toStatus,
        t.outcome,
        t.visit,
        t.attempt,
        stringify(t.patches),
        t.note,
        stringify(t.metrics),
        t.createdAt
      )
      const finalOutput =
        params.run.status === "completed" ? (params.finalOutput === undefined ? null : params.finalOutput) : null
      this.#project(params.runId, params.seq, params.run, finalOutput, params.updatedAt, params.finishedAt)
      if (params.finalize) this.#finalize(params.runId, params.finalize)
      if (isTerminalRun(params.run.status)) this.#terminate(params.runId)
      return "applied"
    })
  }

  async parkStep(runId: string, finalize: StepFinalize, expectedSeq: number): Promise<boolean> {
    return this.#transaction(() => {
      if (this.#fence(runId, expectedSeq) === "rejected") return false
      this.#finalize(runId, finalize)
      this.#execute(
        `UPDATE "pipes_runs" SET "status" = 'sleeping', "updated_at" = ? WHERE "namespace_id" = ? AND "run_id" = ?`,
        finalize.finishedAt,
        this.namespace,
        runId
      )
      return true
    })
  }

  async failRun(runId: string, error: RunError, at: string): Promise<boolean> {
    return this.#transaction(() => {
      if (this.#fence(runId, ANY_SEQUENCE) === "rejected") return false
      this.#execute(
        `UPDATE "pipes_runs" SET "status" = 'failed', "waiting" = NULL, "error" = ?, "finished_at" = ?, "updated_at" = ?
          WHERE "namespace_id" = ? AND "run_id" = ?`,
        stringify(error),
        at,
        at,
        this.namespace,
        runId
      )
      this.#execute(
        `UPDATE "pipes_step_attempts" SET "status" = 'failed', "error_code" = ?, "error_message" = ?, "finished_at" = ?
          WHERE "namespace_id" = ? AND "run_id" = ? AND "status" = 'running'`,
        error.code,
        error.message,
        at,
        this.namespace,
        runId
      )
      this.#terminate(runId)
      return true
    })
  }

  async cancelRun(runId: string, at: string): Promise<RunRecord> {
    const outcome = this.#transaction((): CancelOutcome => {
      const row = this.#firstRow<RawRunRow>(SELECT_RUN, this.namespace, runId)
      if (!row) return { kind: "missing" }
      if (row.status === "canceled") return { kind: "canceled", run: mapRun(row, JSON_ENCODING) }
      if (isTerminalRun(row.status)) return { kind: "finished", status: row.status }

      this.#execute(
        `UPDATE "pipes_runs" SET "status" = 'canceled', "waiting" = NULL, "finished_at" = ?, "updated_at" = ?
          WHERE "namespace_id" = ? AND "run_id" = ?`,
        at,
        at,
        this.namespace,
        runId
      )
      this.#execute(
        `UPDATE "pipes_step_attempts" SET "status" = 'canceled', "finished_at" = ?
          WHERE "namespace_id" = ? AND "run_id" = ? AND "status" = 'running'`,
        at,
        this.namespace,
        runId
      )
      this.#terminate(runId)
      return {
        kind: "canceled",
        run: mapRun(this.#firstRow<RawRunRow>(SELECT_RUN, this.namespace, runId)!, JSON_ENCODING),
      }
    })

    return resolveCancelOutcome(runId, outcome)
  }

  async getStepAttempt(runId: string, stepKey: string): Promise<StepAttemptRecord | null> {
    const row = this.#firstRow<RawStepRow>(
      `SELECT ${STEP_COLUMNS} FROM "pipes_step_attempts"
       WHERE "namespace_id" = ? AND "run_id" = ? AND "step_key" = ?`,
      this.namespace,
      runId,
      stepKey
    )
    return row ? mapStep(row, JSON_ENCODING) : null
  }

  async getStepOutcome(runId: string, stepKey: string): Promise<StepOutcomeRecord | null> {
    const row = this.#firstRow<RawStepOutcomeRow>(
      `SELECT ${STEP_OUTCOME_COLUMNS} FROM "pipes_step_attempts"
       WHERE "namespace_id" = ? AND "run_id" = ? AND "step_key" = ?`,
      this.namespace,
      runId,
      stepKey
    )
    return row ? mapStepOutcome(row, JSON_ENCODING) : null
  }

  async getLastStepInput(runId: string, stepId: string): Promise<LastStepInputResult> {
    const row = this.#firstRow<{
      readonly input: unknown
      readonly outcome: unknown
      readonly error_code: string | null
    }>(
      `SELECT "input", "outcome", "error_code" FROM "pipes_step_attempts"
       WHERE "namespace_id" = ? AND "run_id" = ? AND "step_id" = ?
       ORDER BY "started_at" DESC, "id" DESC LIMIT 1`,
      this.namespace,
      runId,
      stepId
    )
    if (!row) return { found: false, input: undefined, validated: false }
    const validated =
      row.outcome !== null && row.error_code !== "step_input_invalid" && row.error_code !== "step_input_missing"
    return { found: true, input: asJsonValue(row.input, JSON_ENCODING), validated }
  }

  async listSteps(runId: string, params?: PageRequest): Promise<Page<StepAttemptRecord>> {
    const { cursor, limit, fetchLimit } = resolveKeysetPageRequest(params)
    const values: SqlParam[] = [this.namespace, runId]
    let sql = `SELECT ${STEP_COLUMNS} FROM "pipes_step_attempts" WHERE "namespace_id" = ? AND "run_id" = ?`
    if (cursor) {
      sql += ` AND ("created_at", "id") > (?, ?)`
      values.push(cursor.createdAt, cursor.id)
    }
    const rows = this.#allRows<RawStepRow>(`${sql} ORDER BY "created_at" ASC, "id" ASC LIMIT ?`, ...values, fetchLimit)
    return buildKeysetPage(rows, limit, stepCursor, row => mapStep(row, JSON_ENCODING))
  }

  async listHistory(runId: string, params?: PageRequest): Promise<Page<TransitionRecord>> {
    const { after, limit, fetchLimit } = resolveSeqPageRequest(params)
    const values: SqlParam[] = [this.namespace, runId]
    let sql = `SELECT ${TRANSITION_COLUMNS}
      FROM "pipes_transitions" WHERE "namespace_id" = ? AND "run_id" = ?`
    if (after !== null) {
      sql += ` AND "seq" > ?`
      values.push(after)
    }
    const rows = this.#allRows<RawTransitionRow>(`${sql} ORDER BY "seq" ASC LIMIT ?`, ...values, fetchLimit)
    return buildSeqPage(
      rows,
      limit,
      row => row.seq,
      row => mapTransition(row, JSON_ENCODING)
    )
  }

  async findSignal(runId: string, signalName: string, idempotencyKey: string): Promise<SignalEnvelope | null> {
    return this.#signalByIdempotencyKey(runId, signalName, idempotencyKey)
  }

  async enqueueSignal(signal: NewSignal, at: string): Promise<EnqueueSignalResult> {
    return this.#transaction(() => {
      if (signal.idempotencyKey !== null) {
        const existing = this.#signalByIdempotencyKey(signal.runId, signal.signalName, signal.idempotencyKey)
        if (existing) return { signal: existing, duplicate: true }
      }
      const id = createId()
      this.#execute(
        `INSERT INTO "pipes_signal_buffer" ("namespace_id", "id", "run_id", "signal_name", "payload", "patch",
          "goto_step", "note", "idempotency_key", "status", "expires_at", "created_at")
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?)`,
        this.namespace,
        id,
        signal.runId,
        signal.signalName,
        stringify(signal.payload),
        stringify(signal.patch),
        signal.gotoStep,
        signal.note,
        signal.idempotencyKey,
        signal.expiresAt,
        at
      )
      return {
        signal: mapSignal(
          this.#firstRow<RawSignalRow>(`${SELECT_SIGNAL} WHERE "namespace_id" = ? AND "id" = ?`, this.namespace, id)!,
          JSON_ENCODING
        ),
        duplicate: false,
      }
    })
  }

  async consumeSignal(params: {
    readonly runId: string
    readonly signalName: string
    readonly waitKey: string
    readonly at: string
  }): Promise<SignalEnvelope | null> {
    return this.#transaction(() => {
      // A previous incarnation of this exact wait already took a signal: hand it back instead of taking another.
      const alreadyTaken = this.#firstRow<RawSignalRow>(
        `${SELECT_SIGNAL} WHERE "namespace_id" = ? AND "run_id" = ? AND "consumed_by" = ? AND "status" = 'delivered'
         ORDER BY "created_at" ASC, "id" ASC LIMIT 1`,
        this.namespace,
        params.runId,
        params.waitKey
      )
      if (alreadyTaken) return mapSignal(alreadyTaken, JSON_ENCODING)

      const next = this.#firstRow<RawSignalRow>(
        `${SELECT_SIGNAL} WHERE "namespace_id" = ? AND "run_id" = ? AND "signal_name" = ? AND "status" = 'pending'
           AND ("expires_at" IS NULL OR "expires_at" > ?)
         ORDER BY "created_at" ASC, "id" ASC LIMIT 1`,
        this.namespace,
        params.runId,
        params.signalName,
        params.at
      )
      if (!next) return null
      this.#execute(
        `UPDATE "pipes_signal_buffer" SET "status" = 'delivered', "consumed_by" = ?, "delivered_at" = ?
          WHERE "namespace_id" = ? AND "id" = ?`,
        params.waitKey,
        params.at,
        this.namespace,
        next.id
      )
      return mapSignal({ ...next, status: "delivered" }, JSON_ENCODING)
    })
  }

  async markSignalDelivered(signalId: string, waitKey: string | null, at: string): Promise<void> {
    if (waitKey === null) {
      this.#execute(
        `UPDATE "pipes_signal_buffer"
          SET "status" = 'delivered', "delivered_at" = COALESCE("delivered_at", ?)
          WHERE "namespace_id" = ? AND "id" = ? AND "status" = 'pending'`,
        at,
        this.namespace,
        signalId
      )
      return
    }
    this.#execute(
      `UPDATE "pipes_signal_buffer"
        SET "status" = 'delivered',
            "consumed_by" = COALESCE("consumed_by", ?),
            "delivered_at" = COALESCE("delivered_at", ?)
        WHERE "namespace_id" = ? AND "id" = ?
          AND ("status" = 'pending' OR ("status" = 'delivered' AND "consumed_by" IS NULL))
          AND NOT EXISTS (
            SELECT 1 FROM "pipes_signal_buffer" AS existing
            WHERE existing."namespace_id" = "pipes_signal_buffer"."namespace_id"
              AND existing."run_id" = "pipes_signal_buffer"."run_id"
              AND existing."consumed_by" = ?
          )`,
      waitKey,
      at,
      this.namespace,
      signalId,
      waitKey
    )
  }

  async expireSignals(runId: string, signalName: string | null): Promise<number> {
    const values: SqlParam[] = [this.namespace, runId]
    let sql = `UPDATE "pipes_signal_buffer" SET "status" = 'expired'
               WHERE "namespace_id" = ? AND "run_id" = ? AND "status" = 'pending'`
    if (signalName !== null) {
      sql += ` AND "signal_name" = ?`
      values.push(signalName)
    }
    return this.#execute(sql, ...values)
  }

  async expireOverdueSignals(at: string = new Date().toISOString()): Promise<number> {
    return this.#execute(
      `UPDATE "pipes_signal_buffer" SET "status" = 'expired'
       WHERE "namespace_id" = ? AND "status" = 'pending' AND "expires_at" IS NOT NULL AND "expires_at" <= ?`,
      this.namespace,
      at
    )
  }

  async listPendingSignals(params: {
    readonly limit: number
    readonly olderThan?: string
    readonly minAgeMs?: number
    readonly now?: string
  }): Promise<SignalEnvelope[]> {
    const { now, cutoff } = resolvePendingSignalWindow(params)
    const conditions = [
      '"namespace_id" = ?',
      "\"status\" = 'pending'",
      '("expires_at" IS NULL OR "expires_at" > ?)',
      '"run_id" IN (SELECT "run_id" FROM "pipes_runs" WHERE "namespace_id" = ? AND "status" = \'waiting\')',
    ]
    const values: SqlParam[] = [this.namespace, now, this.namespace]
    if (cutoff !== undefined) {
      conditions.push('"created_at" <= ?')
      values.push(cutoff)
    }
    return this.#allRows<RawSignalRow>(
      // Only a run parked on a wait can be woken by a re-delivery; anything else consumes its buffer itself.
      `${SELECT_SIGNAL} WHERE ${conditions.join(" AND ")}
       ORDER BY "created_at" ASC, "id" ASC LIMIT ?`,
      ...values,
      params.limit
    ).map(row => mapSignal(row, JSON_ENCODING))
  }

  async acquireRunLock(params: { readonly runId: string; readonly leaseMs: number }): Promise<EntityLockGrant> {
    return this.#transaction(() => {
      const run = this.#firstRow<{ entity_key: string | null; status: RunStatus }>(
        `SELECT "entity_key", "status" FROM "pipes_runs" WHERE "namespace_id" = ? AND "run_id" = ?`,
        this.namespace,
        params.runId
      )
      if (!run || run.entity_key === null || isTerminalRun(run.status)) return { kind: "none" }

      const nowMs = Date.now()
      const now = new Date(nowMs).toISOString()
      const expiresAt = new Date(nowMs + params.leaseMs).toISOString()
      const existing = this.#firstRow<RawLockRow>(
        `SELECT "owner_run_id", "fencing_token", "expires_at" FROM "pipes_entity_locks"
         WHERE "namespace_id" = ? AND "entity_key" = ?`,
        this.namespace,
        run.entity_key
      )
      if (!existing) {
        this.#execute(
          `INSERT INTO "pipes_entity_locks" ("namespace_id", "entity_key", "owner_run_id", "fencing_token", "expires_at")
           VALUES (?, ?, ?, 1, ?)`,
          this.namespace,
          run.entity_key,
          params.runId,
          expiresAt
        )
        return { kind: "granted", fencingToken: 1 }
      }
      // Owner-reentrant: the same run re-acquires on every wake (park -> claim).
      if (existing.owner_run_id === params.runId) {
        this.#setLockExpiry(run.entity_key, expiresAt)
        return { kind: "granted", fencingToken: existing.fencing_token }
      }
      if (existing.expires_at > now) return { kind: "busy" }

      // Lease expired: take over with a new fencing token so the stale owner can no longer renew or release.
      const fencingToken = existing.fencing_token + 1
      this.#execute(
        `UPDATE "pipes_entity_locks" SET "owner_run_id" = ?, "fencing_token" = ?, "expires_at" = ?
          WHERE "namespace_id" = ? AND "entity_key" = ?`,
        params.runId,
        fencingToken,
        expiresAt,
        this.namespace,
        run.entity_key
      )
      return { kind: "granted", fencingToken }
    })
  }

  async renewRunLock(params: {
    readonly runId: string
    readonly fencingToken: number
    readonly leaseMs: number
  }): Promise<boolean> {
    const nowMs = Date.now()
    return (
      this.#execute(
        `UPDATE "pipes_entity_locks" SET "expires_at" = ?
          WHERE "namespace_id" = ? AND "owner_run_id" = ? AND "fencing_token" = ? AND "expires_at" > ?
            AND "entity_key" = (SELECT "entity_key" FROM "pipes_runs" WHERE "namespace_id" = ? AND "run_id" = ?)`,
        new Date(nowMs + params.leaseMs).toISOString(),
        this.namespace,
        params.runId,
        params.fencingToken,
        new Date(nowMs).toISOString(),
        this.namespace,
        params.runId
      ) > 0
    )
  }

  async releaseRunLock(params: { readonly runId: string; readonly fencingToken: number }): Promise<void> {
    this.#execute(
      `DELETE FROM "pipes_entity_locks"
       WHERE "namespace_id" = ? AND "owner_run_id" = ? AND "fencing_token" = ?
         AND "entity_key" = (SELECT "entity_key" FROM "pipes_runs" WHERE "namespace_id" = ? AND "run_id" = ?)`,
      this.namespace,
      params.runId,
      params.fencingToken,
      this.namespace,
      params.runId
    )
  }

  /** Decide whether the driver may still write to the run at `expectedSeq`. */
  #fence(runId: string, expectedSeq: number): "ok" | "duplicate" | "rejected" {
    const run = this.#firstRow<Pick<RawRunRow, "status" | "transition_seq">>(
      `SELECT "status", "transition_seq" FROM "pipes_runs" WHERE "namespace_id" = ? AND "run_id" = ?`,
      this.namespace,
      runId
    )
    return evaluateFence(run, expectedSeq)
  }

  #project(
    runId: string,
    seq: number,
    projection: RunProjection,
    finalOutput: unknown,
    updatedAt: string,
    finishedAt: string | null
  ): void {
    this.#execute(
      `UPDATE "pipes_runs" SET "status" = ?, "current_step" = ?, "state" = ?, "output" = ?, "waiting" = ?, "error" = ?,
        "metrics" = ?, "step_visits" = ?, "total_transitions" = ?, "transition_seq" = ?, "updated_at" = ?, "finished_at" = ?
       WHERE "namespace_id" = ? AND "run_id" = ?`,
      projection.status,
      projection.currentStep,
      stringify(projection.state),
      projection.status === "completed" ? stringify(finalOutput) : null,
      stringify(projection.waiting),
      stringify(projection.error),
      stringify(projection.metrics),
      stringify(projection.stepVisits),
      projection.totalTransitions,
      seq,
      updatedAt,
      finishedAt,
      this.namespace,
      runId
    )
  }

  #finalize(runId: string, finalize: StepFinalize): void {
    if (Object.hasOwn(finalize, "input")) {
      this.#execute(
        `UPDATE "pipes_step_attempts" SET "status" = ?, "directive" = ?, "input" = ?, "output" = ?, "outcome" = ?,
          "metrics" = ?, "error_code" = ?, "error_message" = ?, "finished_at" = ?
         WHERE "namespace_id" = ? AND "run_id" = ? AND "step_key" = ?`,
        finalize.status,
        finalize.directive,
        stringify(finalize.input),
        stringify(finalize.output),
        stringify(finalize.outcome),
        stringify(finalize.metrics),
        finalize.errorCode,
        finalize.errorMessage,
        finalize.finishedAt,
        this.namespace,
        runId,
        finalize.stepKey
      )
      return
    }
    this.#execute(
      `UPDATE "pipes_step_attempts" SET "status" = ?, "directive" = ?, "output" = ?, "outcome" = ?, "metrics" = ?,
        "error_code" = ?, "error_message" = ?, "finished_at" = ?
       WHERE "namespace_id" = ? AND "run_id" = ? AND "step_key" = ?`,
      finalize.status,
      finalize.directive,
      stringify(finalize.output),
      stringify(finalize.outcome),
      stringify(finalize.metrics),
      finalize.errorCode,
      finalize.errorMessage,
      finalize.finishedAt,
      this.namespace,
      runId,
      finalize.stepKey
    )
  }

  /** Map SQLite's column-only unique error on `pipes_runs.external_key` to the active vs global conflict code. */
  #throwExternalKeyViolation(run: NewRun): never {
    const indexes = this.#allRows<{ readonly name: string }>(
      `SELECT "name" FROM "sqlite_master" WHERE "type" = 'index' AND "tbl_name" = 'pipes_runs' AND "name" IN (?, ?)`,
      UNIQUE_EXTERNAL_KEY_INDEX,
      UNIQUE_ACTIVE_EXTERNAL_KEY_INDEX
    ).map(row => row.name)
    const hasGlobal = indexes.includes(UNIQUE_EXTERNAL_KEY_INDEX)
    const hasActive = indexes.includes(UNIQUE_ACTIVE_EXTERNAL_KEY_INDEX)

    if (hasGlobal && hasActive) {
      // Both additive indexes exist: query whether an active run conflicts to distinguish active vs historical collisions.
      const activeConflict =
        run.externalKey !== null
          ? this.#firstRow<{ readonly one: number }>(
              `SELECT 1 AS "one" FROM "pipes_runs"
               WHERE "namespace_id" = ? AND "workflow_id" = ? AND "external_key" = ?
                 AND "status" IN ${ACTIVE_RUN_STATUSES_SQL}
               LIMIT 1`,
              this.namespace,
              run.workflowId,
              run.externalKey
            )
          : undefined
      if (activeConflict) externalKeyConflict(run)
      duplicateExternalKey(run)
    }
    if (hasActive) externalKeyConflict(run)
    if (hasGlobal) duplicateExternalKey(run)
    if (this.#uniqueExternalKey === "active") externalKeyConflict(run)
    duplicateExternalKey(run)
  }

  /** Terminal bookkeeping: expire buffered signals and drop the entity lock in the same transaction. */
  #terminate(runId: string): void {
    this.#execute(
      `UPDATE "pipes_signal_buffer" SET "status" = 'expired'
       WHERE "namespace_id" = ? AND "run_id" = ? AND "status" = 'pending'`,
      this.namespace,
      runId
    )
    this.#execute(
      `DELETE FROM "pipes_entity_locks" WHERE "namespace_id" = ? AND "owner_run_id" = ?`,
      this.namespace,
      runId
    )
  }

  #setLockExpiry(entityKey: string, expiresAt: string): void {
    this.#execute(
      `UPDATE "pipes_entity_locks" SET "expires_at" = ? WHERE "namespace_id" = ? AND "entity_key" = ?`,
      expiresAt,
      this.namespace,
      entityKey
    )
  }

  #stmt(sql: string): StatementSync {
    let stmt = this.#statements.get(sql)
    if (!stmt) {
      stmt = this.#db.prepare(sql)
      this.#statements.set(sql, stmt)
    }
    return stmt
  }

  /** The signal a sender already buffered under an idempotency key, if any. */
  #signalByIdempotencyKey(runId: string, signalName: string, idempotencyKey: string): SignalEnvelope | null {
    const row = this.#firstRow<RawSignalRow>(
      SELECT_SIGNAL_BY_IDEMPOTENCY_KEY,
      this.namespace,
      runId,
      signalName,
      idempotencyKey
    )
    return row ? mapSignal(row, JSON_ENCODING) : null
  }

  /** Run a statement that matches at most one row: that row, or `undefined` when it matches none. */
  // oxlint-disable-next-line typescript/no-unnecessary-type-parameters
  #firstRow<T>(sql: string, ...params: SqlParam[]): T | undefined {
    return this.#stmt(sql).get(...params) as unknown as T | undefined
  }

  /** Run a statement and return every row it matches. */
  #allRows<T>(sql: string, ...params: SqlParam[]): T[] {
    return this.#stmt(sql).all(...params) as unknown as T[]
  }

  /** Run a statement that writes, and return how many rows it changed. */
  #execute(sql: string, ...params: SqlParam[]): number {
    return Number(this.#stmt(sql).run(...params).changes)
  }

  /** Run `fn` inside a write transaction. `BEGIN IMMEDIATE` takes the writer lock up front, so writers serialize. */
  #transaction<T>(fn: () => T): T {
    this.#db.exec("BEGIN IMMEDIATE")
    try {
      const result = fn()
      this.#db.exec("COMMIT")
      return result
    } catch (error) {
      try {
        this.#db.exec("ROLLBACK")
      } catch {
        // The failed statement may have already rolled the transaction back.
      }
      throw error
    }
  }
}
