import type postgres from "postgres"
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
  resolveSeqPageRequest,
  runFilterEntries,
  type CancelOutcome,
} from "./sql-helpers.js"

const JSON_ENCODING = "jsonb" as const

type Sql = postgres.Sql<{}>
type Tx = postgres.TransactionSql<{}>
/** The pool or a transaction handle: both expose the tagged template and its helpers. */
type Q = Sql | Tx
type Fragment = postgres.Fragment
/** Argument of `sql.json()`, which the driver does not export as a named type. */
type JsonValue = Parameters<Q["json"]>[0]

function quoteIdentifier(name: string): string {
  return `"${name.replace(/"/g, '""')}"`
}

/** A schema-qualified name for the functions that take one as text: `"schema"."name"`. */
function qualified(schema: string, name: string): string {
  return `${quoteIdentifier(schema)}.${quoteIdentifier(name)}`
}

function typed<T>(rows: unknown): T[] {
  return rows as T[]
}

/** Bind a JSON value to a `jsonb` column, or SQL `NULL`. */
function jsonbOrNull(q: Q, value: unknown): postgres.Parameter | null {
  return value === null || value === undefined ? null : q.json(value)
}

export interface PostgresPipeStoreOptions {
  readonly schema?: string
  readonly namespace?: string
  readonly uniqueExternalKey?: UniqueExternalKeyMode
}

/**
 * PostgreSQL companion store over a shared `postgres.js` pool. Multi-node safe: signal consumption
 * uses `FOR UPDATE SKIP LOCKED`, entity locks and migrations run under advisory transaction locks, and
 * uniqueness is enforced by indexes. The pool belongs to the caller and is never ended here.
 *
 * This module is loaded lazily so SQLite-only deployments never need the `postgres` driver installed.
 */
export class PostgresPipeStore implements PipeStore {
  readonly namespace: string
  readonly #sql: Sql
  readonly #uniqueExternalKey: UniqueExternalKeyMode
  readonly #dialect: StoreDialect
  readonly #schema: string | null
  readonly #runs: string
  readonly #steps: string
  readonly #transitions: string
  readonly #signals: string
  readonly #locks: string
  readonly #migrations: string

  constructor(sql: Sql, options: PostgresPipeStoreOptions = {}) {
    this.namespace = options.namespace ?? DEFAULT_NAMESPACE
    this.#sql = sql
    this.#uniqueExternalKey = options.uniqueExternalKey ?? false
    this.#schema = options.schema ?? null
    const schemaPrefix = this.#schema ? `${quoteIdentifier(this.#schema)}.` : ""
    this.#dialect = { schemaPrefix, json: JSON_ENCODING, timestamp: "timestamptz" }
    this.#runs = `${schemaPrefix}"pipes_runs"`
    this.#steps = `${schemaPrefix}"pipes_step_attempts"`
    this.#transitions = `${schemaPrefix}"pipes_transitions"`
    this.#signals = `${schemaPrefix}"pipes_signal_buffer"`
    this.#locks = `${schemaPrefix}"pipes_entity_locks"`
    this.#migrations = `${schemaPrefix}"${MIGRATIONS_TABLE}"`
  }

  async migrate(): Promise<void> {
    const schema = this.#schema ?? "public"
    await this.#sql.begin(async tx => {
      // One migrator per schema at a time. The lock is transaction-scoped, so it is released on commit or
      // rollback, and it is taken before any DDL: `CREATE SCHEMA IF NOT EXISTS` itself races when two
      // nodes bootstrap concurrently.
      await tx`SELECT pg_advisory_xact_lock(hashtext(${`pipes:migrations:${schema}`}))`

      // Existence checks instead of `IF NOT EXISTS` keep steady-state startups free of server notices.
      if (this.#schema) {
        const [namespace] =
          await tx`SELECT EXISTS (SELECT 1 FROM "pg_namespace" WHERE "nspname" = ${this.#schema}) AS "exists"`
        if (namespace?.exists === false) await tx`CREATE SCHEMA ${tx.unsafe(quoteIdentifier(this.#schema))}`
      }
      // Quoted, or PostgreSQL folds the schema's name to lower case and a name with capitals is not found.
      const [migrationsTable] = await tx`SELECT to_regclass(${qualified(schema, MIGRATIONS_TABLE)}) AS "name"`
      if (migrationsTable?.name === null) {
        await tx`CREATE TABLE ${tx.unsafe(this.#migrations)} ("version" INTEGER NOT NULL PRIMARY KEY)`
      }

      const applied = new Set(
        typed<{ version: number }>(await tx`SELECT "version" FROM ${tx.unsafe(this.#migrations)}`).map(
          row => row.version
        )
      )
      for (const [index, statements] of pipesMigrations(this.#dialect).entries()) {
        const version = index + 1
        if (applied.has(version)) continue
        for (const sql of statements) await tx.unsafe(sql)
        await tx`INSERT INTO ${tx.unsafe(this.#migrations)} ("version") VALUES (${version})`
      }

      // Additive only: enabling uniqueExternalKey creates the requested index, while default false never drops existing indexes.
      if (this.#uniqueExternalKey === true) {
        const [index] = await tx`SELECT to_regclass(${qualified(schema, UNIQUE_EXTERNAL_KEY_INDEX)}) AS "name"`
        if (index?.name === null) {
          try {
            await tx.unsafe(createUniqueExternalKeySql(this.#dialect))
          } catch (error) {
            if (classifyUniqueViolation(error) === "run_external_key") duplicateExternalKeyIndexConflict()
            throw error
          }
        }
      } else if (this.#uniqueExternalKey === "active") {
        const [index] = await tx`SELECT to_regclass(${qualified(schema, UNIQUE_ACTIVE_EXTERNAL_KEY_INDEX)}) AS "name"`
        if (index?.name === null) {
          try {
            await tx.unsafe(createUniqueActiveExternalKeySql(this.#dialect))
          } catch (error) {
            if (classifyUniqueViolation(error) === "run_active_external_key") activeExternalKeyIndexConflict()
            throw error
          }
        }
      }
    })
  }

  async ping(): Promise<void> {
    await this.#sql`SELECT 1`
  }

  async close(): Promise<void> {}

  async createRun(run: NewRun, options: CreateRunOptions): Promise<RunRecord> {
    try {
      const row = await this.#sql.begin(async (tx): Promise<RawRunRow> => {
        const byId = await this.#selectRun(tx, run.runId)
        // This engine run is projected already: an earlier attempt of the same call got there first.
        if (byId) return byId
        if (run.idempotencyKey !== null) {
          const byKey = await this.#selectRunByIdempotencyKey(tx, run.workflowId, run.idempotencyKey)
          if (byKey) return byKey
        }

        await tx`INSERT INTO ${tx.unsafe(this.#runs)} ("namespace_id", "idempotency_key", ${tx.unsafe(RUN_COLUMNS)})
          VALUES (
            ${this.namespace}, ${run.idempotencyKey}, ${run.runId}, ${run.workflowId}, ${run.workflowVersion},
            ${run.externalKey}, ${run.retriedFromRunId}, ${run.entityKey}, ${run.idempotencyHash ?? null}, 'pending',
            ${run.startStep}, ${tx.json(run.state)}, ${jsonbOrNull(tx, run.input)}, NULL, NULL, NULL,
            ${tx.json(createEmptyRunMetrics())}, ${tx.json({ [run.startStep]: 1 })}, 0, 0, ${options.createdAt},
            ${options.createdAt}, NULL, NULL
          )`
        await tx`INSERT INTO ${tx.unsafe(this.#transitions)} ("namespace_id", ${tx.unsafe(TRANSITION_COLUMNS)})
          VALUES (
            ${this.namespace}, ${createId()}, ${run.runId}, 0, NULL, NULL, ${run.startStep}, NULL, 'pending',
            'created', 1, 1, NULL, ${options.note}, NULL, ${options.createdAt}
          )`
        return this.#requireRun(tx, run.runId)
      })
      return mapRun(row, JSON_ENCODING)
    } catch (error) {
      const violation = classifyUniqueViolation(error)
      if (violation === "run_external_key") duplicateExternalKey(run)
      if (violation === "run_active_external_key") externalKeyConflict(run)
      // This very run was projected by an earlier attempt of the same call: answer with it.
      if (violation === "run_pkey") return mapRun(await this.#requireRun(this.#sql, run.runId), JSON_ENCODING)
      if (violation === "run_idempotency") {
        return mapRun(
          await this.#requireRunByIdempotencyKey(this.#sql, run.workflowId, run.idempotencyKey!),
          JSON_ENCODING
        )
      }
      throw error
    }
  }

  async getRun(runId: string): Promise<RunRecord | null> {
    const row = await this.#selectRun(this.#sql, runId)
    return row ? mapRun(row, JSON_ENCODING) : null
  }

  async getRunByIdempotencyKey(workflowId: string, idempotencyKey: string): Promise<RunRecord | null> {
    const row = await this.#selectRunByIdempotencyKey(this.#sql, workflowId, idempotencyKey)
    return row ? mapRun(row, JSON_ENCODING) : null
  }

  async listRuns(filter: ListRunsFilter, params?: PageRequest): Promise<Page<PipeRun>> {
    const { cursor, limit, fetchLimit } = resolveKeysetPageRequest(params)
    const q = this.#sql
    const where: Fragment[] = [q`"namespace_id" = ${this.namespace}`]
    for (const entry of runFilterEntries(filter)) {
      where.push(q`${q.unsafe(`"${entry.column}"`)} = ${entry.value}`)
    }
    if (cursor) where.push(q`("created_at", "run_id") < (${cursor.createdAt}, ${cursor.id})`)

    const rows = typed<RawRunRow>(
      await q`SELECT ${q.unsafe(RUN_COLUMNS)} FROM ${q.unsafe(this.#runs)}
      WHERE ${q` AND `.join(where)} ORDER BY "created_at" DESC, "run_id" DESC LIMIT ${fetchLimit}`
    )
    return buildKeysetPage(rows, limit, runCursor, row => toPipeRun(mapRun(row, JSON_ENCODING)))
  }

  async countRuns(workflowId: string): Promise<WorkflowRunCounts> {
    const q = this.#sql
    const status = aggregateRunStatusCounts(
      typed<{ status: RunStatus; count: number }>(
        await q`SELECT "status", COUNT(*)::int4 AS "count"
        FROM ${q.unsafe(this.#runs)} WHERE "namespace_id" = ${this.namespace} AND "workflow_id" = ${workflowId}
        GROUP BY "status"`
      )
    )
    const steps = typed<{ step: string; count: number }>(
      await q`SELECT "current_step" AS "step", COUNT(*)::int4 AS "count"
      FROM ${q.unsafe(this.#runs)}
      WHERE "namespace_id" = ${this.namespace} AND "workflow_id" = ${workflowId}
        AND "status" IN ${q.unsafe(ACTIVE_RUN_STATUSES_SQL)} AND "current_step" IS NOT NULL
      GROUP BY "current_step" ORDER BY "count" DESC, "current_step" ASC`
    )
    return { status, steps }
  }

  async beginStep(runId: string, start: StepStart): Promise<boolean> {
    return this.#sql.begin(async (tx): Promise<boolean> => {
      if (!(await this.#fence(tx, runId, start.expectedSeq))) return false
      // A step key executes once per run. The upsert only fires when a previous incarnation never
      // finished (crash), in which case its ledger row is reset; `id` and `created_at` are kept.
      await tx`INSERT INTO ${tx.unsafe(this.#steps)} (
        "namespace_id", "run_id", "step_key", "id", "step_id", "visit", "attempt", "infra_attempt", "wait_epoch",
        "status", "input", "started_at", "created_at"
      ) VALUES (
        ${this.namespace}, ${runId}, ${start.stepKey}, ${createId()}, ${start.stepId}, ${start.visit},
        ${start.attempt}, ${start.infraAttempt}, ${start.waitEpoch}, 'running', ${jsonbOrNull(tx, start.input)},
        ${start.startedAt}, ${start.startedAt}
      )
      ON CONFLICT ("namespace_id", "run_id", "step_key") DO UPDATE SET
        "step_id" = excluded."step_id", "visit" = excluded."visit", "attempt" = excluded."attempt",
        "infra_attempt" = excluded."infra_attempt", "wait_epoch" = excluded."wait_epoch", "status" = 'running',
        "directive" = NULL, "input" = excluded."input", "output" = NULL, "outcome" = NULL, "metrics" = NULL,
        "error_code" = NULL, "error_message" = NULL, "started_at" = excluded."started_at", "finished_at" = NULL`
      await tx`UPDATE ${tx.unsafe(this.#runs)} SET "status" = 'running', "current_step" = ${start.stepId},
        "step_visits" = ${tx.json(start.stepVisits)}, "waiting" = NULL,
        "started_at" = COALESCE("started_at", ${start.startedAt}), "updated_at" = ${start.startedAt}
        WHERE "namespace_id" = ${this.namespace} AND "run_id" = ${runId}`
      return true
    })
  }

  async commitTransition(params: CommitTransitionParams): Promise<CommitResult> {
    return this.#sql.begin(async (tx): Promise<CommitResult> => {
      const fence = await this.#lockRun(tx, params.runId, params.seq)
      if (fence !== "ok") return fence

      const t = params.transition
      await tx`INSERT INTO ${tx.unsafe(this.#transitions)} ("namespace_id", ${tx.unsafe(TRANSITION_COLUMNS)})
        VALUES (
          ${this.namespace}, ${createId()}, ${params.runId}, ${params.seq}, ${t.stepKey}, ${t.fromStep}, ${t.toStep},
          ${t.fromStatus}, ${t.toStatus}, ${t.outcome}, ${t.visit}, ${t.attempt}, ${jsonbOrNull(tx, t.patches)},
          ${t.note}, ${jsonbOrNull(tx, t.metrics)}, ${t.createdAt}
        )`
      const finalOutput =
        params.run.status === "completed" ? (params.finalOutput === undefined ? null : params.finalOutput) : null
      await this.#project(tx, params.runId, params.seq, params.run, finalOutput, params.updatedAt, params.finishedAt)
      if (params.finalize) await this.#finalize(tx, params.runId, params.finalize)
      if (isTerminalRun(params.run.status)) await this.#terminate(tx, params.runId)
      return "applied"
    })
  }

  async parkStep(runId: string, finalize: StepFinalize, expectedSeq: number): Promise<boolean> {
    return this.#sql.begin(async (tx): Promise<boolean> => {
      if (!(await this.#fence(tx, runId, expectedSeq))) return false
      await this.#finalize(tx, runId, finalize)
      await tx`UPDATE ${tx.unsafe(this.#runs)} SET "status" = 'sleeping', "updated_at" = ${finalize.finishedAt}
        WHERE "namespace_id" = ${this.namespace} AND "run_id" = ${runId}`
      return true
    })
  }

  async failRun(runId: string, error: RunError, at: string): Promise<boolean> {
    return this.#sql.begin(async (tx): Promise<boolean> => {
      if (!(await this.#fence(tx, runId, ANY_SEQUENCE))) return false
      await tx`UPDATE ${tx.unsafe(this.#runs)} SET "status" = 'failed', "waiting" = NULL, "error" = ${tx.json(error)},
        "finished_at" = ${at}, "updated_at" = ${at}
        WHERE "namespace_id" = ${this.namespace} AND "run_id" = ${runId}`
      await tx`UPDATE ${tx.unsafe(this.#steps)} SET "status" = 'failed', "error_code" = ${error.code},
        "error_message" = ${error.message}, "finished_at" = ${at}
        WHERE "namespace_id" = ${this.namespace} AND "run_id" = ${runId} AND "status" = 'running'`
      await this.#terminate(tx, runId)
      return true
    })
  }

  async cancelRun(runId: string, at: string): Promise<RunRecord> {
    const outcome = await this.#sql.begin(async (tx): Promise<CancelOutcome> => {
      const row = await this.#selectRun(tx, runId, true)
      if (!row) return { kind: "missing" }
      if (row.status === "canceled") return { kind: "canceled", run: mapRun(row, JSON_ENCODING) }
      if (isTerminalRun(row.status)) return { kind: "finished", status: row.status }

      await tx`UPDATE ${tx.unsafe(this.#runs)} SET "status" = 'canceled', "waiting" = NULL, "finished_at" = ${at},
        "updated_at" = ${at} WHERE "namespace_id" = ${this.namespace} AND "run_id" = ${runId}`
      await tx`UPDATE ${tx.unsafe(this.#steps)} SET "status" = 'canceled', "finished_at" = ${at}
        WHERE "namespace_id" = ${this.namespace} AND "run_id" = ${runId} AND "status" = 'running'`
      await this.#terminate(tx, runId)
      return { kind: "canceled", run: mapRun(await this.#requireRun(tx, runId), JSON_ENCODING) }
    })

    return resolveCancelOutcome(runId, outcome)
  }

  async getStepAttempt(runId: string, stepKey: string): Promise<StepAttemptRecord | null> {
    const rows = typed<RawStepRow>(
      await this.#sql`SELECT ${this.#sql.unsafe(STEP_COLUMNS)}
      FROM ${this.#sql.unsafe(this.#steps)}
      WHERE "namespace_id" = ${this.namespace} AND "run_id" = ${runId} AND "step_key" = ${stepKey}`
    )
    return rows[0] ? mapStep(rows[0], JSON_ENCODING) : null
  }

  async getStepOutcome(runId: string, stepKey: string): Promise<StepOutcomeRecord | null> {
    const rows = typed<RawStepOutcomeRow>(
      await this.#sql`SELECT ${this.#sql.unsafe(STEP_OUTCOME_COLUMNS)}
      FROM ${this.#sql.unsafe(this.#steps)}
      WHERE "namespace_id" = ${this.namespace} AND "run_id" = ${runId} AND "step_key" = ${stepKey}`
    )
    return rows[0] ? mapStepOutcome(rows[0], JSON_ENCODING) : null
  }

  async getLastStepInput(runId: string, stepId: string): Promise<LastStepInputResult> {
    const rows = typed<{
      readonly input: unknown
      readonly outcome: unknown
      readonly error_code: string | null
    }>(
      await this.#sql`SELECT "input", "outcome", "error_code" FROM ${this.#sql.unsafe(this.#steps)}
      WHERE "namespace_id" = ${this.namespace} AND "run_id" = ${runId} AND "step_id" = ${stepId}
      ORDER BY "started_at" DESC, "id" DESC LIMIT 1`
    )
    if (!rows[0]) return { found: false, input: undefined, validated: false }
    const validated =
      rows[0].outcome !== null &&
      rows[0].error_code !== "step_input_invalid" &&
      rows[0].error_code !== "step_input_missing"
    return { found: true, input: asJsonValue(rows[0].input, JSON_ENCODING), validated }
  }

  async listSteps(runId: string, params?: PageRequest): Promise<Page<StepAttemptRecord>> {
    const { cursor, limit, fetchLimit } = resolveKeysetPageRequest(params)
    const q = this.#sql
    const after = cursor ? q`AND ("created_at", "id") > (${cursor.createdAt}, ${cursor.id})` : q``
    const rows = typed<RawStepRow>(
      await q`SELECT ${q.unsafe(STEP_COLUMNS)} FROM ${q.unsafe(this.#steps)}
      WHERE "namespace_id" = ${this.namespace} AND "run_id" = ${runId} ${after}
      ORDER BY "created_at" ASC, "id" ASC LIMIT ${fetchLimit}`
    )
    return buildKeysetPage(rows, limit, stepCursor, row => mapStep(row, JSON_ENCODING))
  }

  async listHistory(runId: string, params?: PageRequest): Promise<Page<TransitionRecord>> {
    const { after, limit, fetchLimit } = resolveSeqPageRequest(params)
    const q = this.#sql
    const condition = after === null ? q`` : q`AND "seq" > ${after}`
    const rows = typed<RawTransitionRow>(
      await q`SELECT ${q.unsafe(TRANSITION_COLUMNS)} FROM ${q.unsafe(this.#transitions)}
      WHERE "namespace_id" = ${this.namespace} AND "run_id" = ${runId} ${condition}
      ORDER BY "seq" ASC LIMIT ${fetchLimit}`
    )
    return buildSeqPage(
      rows,
      limit,
      row => row.seq,
      row => mapTransition(row, JSON_ENCODING)
    )
  }

  async findSignal(runId: string, signalName: string, idempotencyKey: string): Promise<SignalEnvelope | null> {
    const existing = await this.#selectSignalByIdempotencyKey(this.#sql, runId, signalName, idempotencyKey)
    return existing ? mapSignal(existing, JSON_ENCODING) : null
  }

  async enqueueSignal(signal: NewSignal, _at: string): Promise<EnqueueSignalResult> {
    try {
      return await this.#enqueueSignal(signal)
    } catch (error) {
      // Lost a race against a concurrent send with the same key: that one is the signal, so replay it.
      if (classifyUniqueViolation(error) !== "signal_idempotency" || signal.idempotencyKey === null) throw error
      const winner = await this.findSignal(signal.runId, signal.signalName, signal.idempotencyKey)
      if (winner === null) throw error
      return { signal: winner, duplicate: true }
    }
  }

  async #enqueueSignal(signal: NewSignal): Promise<EnqueueSignalResult> {
    return this.#sql.begin(async (tx): Promise<EnqueueSignalResult> => {
      if (signal.idempotencyKey !== null) {
        const existing = await this.#selectSignalByIdempotencyKey(
          tx,
          signal.runId,
          signal.signalName,
          signal.idempotencyKey
        )
        if (existing) return { signal: mapSignal(existing, JSON_ENCODING), duplicate: true }
      }
      const id = createId()
      // Use PostgreSQL's clock for `created_at` so sender clock skew across nodes never breaks FIFO ordering.
      await tx`INSERT INTO ${tx.unsafe(this.#signals)} (
        "namespace_id", "id", "run_id", "signal_name", "payload", "patch", "goto_step", "note", "idempotency_key",
        "status", "expires_at", "created_at"
      ) VALUES (
        ${this.namespace}, ${id}, ${signal.runId}, ${signal.signalName}, ${tx.json(signal.payload as JsonValue)},
        ${jsonbOrNull(tx, signal.patch)}, ${signal.gotoStep}, ${signal.note}, ${signal.idempotencyKey}, 'pending',
        ${signal.expiresAt}, clock_timestamp()
      )`
      return { signal: mapSignal(await this.#requireSignal(tx, id), JSON_ENCODING), duplicate: false }
    })
  }

  async consumeSignal(params: {
    readonly runId: string
    readonly signalName: string
    readonly waitKey: string
    readonly at: string
  }): Promise<SignalEnvelope | null> {
    try {
      const row = await this.#sql.begin(async (tx): Promise<RawSignalRow | null> => {
        // Serialize concurrent consumers of the exact same waitKey so two incarnations can never each
        // claim a different pending signal through FOR UPDATE SKIP LOCKED.
        await tx`SELECT pg_advisory_xact_lock(hashtext(${`${this.namespace}:signal:${params.runId}:${params.waitKey}`}))`

        // A previous incarnation of this exact wait already took a signal: hand it back instead of taking another.
        const taken = typed<RawSignalRow>(
          await tx`SELECT ${tx.unsafe(SIGNAL_COLUMNS)} FROM ${tx.unsafe(this.#signals)}
          WHERE "namespace_id" = ${this.namespace} AND "run_id" = ${params.runId} AND "consumed_by" = ${params.waitKey}
            AND "status" = 'delivered'
          ORDER BY "created_at" ASC, "id" ASC LIMIT 1`
        )[0]
        if (taken) return taken

        // One statement, so the claim is atomic: competing waitKeys skip locked rows instead of double-delivering.
        const consumed = typed<RawSignalRow>(
          await tx`WITH candidate AS (
            SELECT "id" FROM ${tx.unsafe(this.#signals)}
            WHERE "namespace_id" = ${this.namespace} AND "run_id" = ${params.runId}
              AND "signal_name" = ${params.signalName} AND "status" = 'pending'
              AND ("expires_at" IS NULL OR "expires_at" > clock_timestamp())
            ORDER BY "created_at" ASC, "id" ASC
            LIMIT 1
            FOR UPDATE SKIP LOCKED
          )
          UPDATE ${tx.unsafe(this.#signals)} SET "status" = 'delivered', "consumed_by" = ${params.waitKey},
            "delivered_at" = clock_timestamp()
          WHERE "namespace_id" = ${this.namespace} AND "id" = (SELECT "id" FROM candidate)
          RETURNING ${tx.unsafe(SIGNAL_COLUMNS)}`
        )[0]
        return consumed ?? null
      })
      return row ? mapSignal(row, JSON_ENCODING) : null
    } catch (error) {
      // Guard against a concurrent markSignalDelivered committing the same waitKey outside the advisory lock.
      if (classifyUniqueViolation(error) !== "signal_consumed_by") throw error
      const taken = typed<RawSignalRow>(
        await this.#sql`SELECT ${this.#sql.unsafe(SIGNAL_COLUMNS)} FROM ${this.#sql.unsafe(this.#signals)}
        WHERE "namespace_id" = ${this.namespace} AND "run_id" = ${params.runId} AND "consumed_by" = ${params.waitKey}
          AND "status" = 'delivered'
        ORDER BY "created_at" ASC, "id" ASC LIMIT 1`
      )[0]
      return taken ? mapSignal(taken, JSON_ENCODING) : null
    }
  }

  async markSignalDelivered(signalId: string, waitKey: string | null, _at: string): Promise<void> {
    const q = this.#sql
    if (waitKey === null) {
      await q`UPDATE ${q.unsafe(this.#signals)}
        SET "status" = 'delivered', "delivered_at" = COALESCE("delivered_at", clock_timestamp())
        WHERE "namespace_id" = ${this.namespace} AND "id" = ${signalId} AND "status" = 'pending'`
      return
    }
    try {
      await q`UPDATE ${q.unsafe(this.#signals)} AS target
        SET "status" = 'delivered',
            "consumed_by" = COALESCE(target."consumed_by", ${waitKey}),
            "delivered_at" = COALESCE(target."delivered_at", clock_timestamp())
        WHERE target."namespace_id" = ${this.namespace}
          AND target."id" = ${signalId}
          AND (target."status" = 'pending' OR (target."status" = 'delivered' AND target."consumed_by" IS NULL))
          AND NOT EXISTS (
            SELECT 1 FROM ${q.unsafe(this.#signals)} AS existing
            WHERE existing."namespace_id" = target."namespace_id"
              AND existing."run_id" = target."run_id"
              AND existing."consumed_by" = ${waitKey}
          )`
    } catch (error) {
      if (classifyUniqueViolation(error) === "signal_consumed_by") return
      throw error
    }
  }

  async expireSignals(runId: string, signalName: string | null): Promise<number> {
    const q = this.#sql
    const scope = signalName === null ? q`` : q`AND "signal_name" = ${signalName}`
    return typed<{ id: string }>(
      await q`UPDATE ${q.unsafe(this.#signals)} SET "status" = 'expired'
      WHERE "namespace_id" = ${this.namespace} AND "run_id" = ${runId} AND "status" = 'pending' ${scope}
      RETURNING "id"`
    ).length
  }

  async expireOverdueSignals(at?: string): Promise<number> {
    const q = this.#sql
    const now = at === undefined ? q`clock_timestamp()` : q`${at}::timestamptz`
    return typed<{ id: string }>(
      await q`UPDATE ${q.unsafe(this.#signals)} SET "status" = 'expired'
      WHERE "namespace_id" = ${this.namespace}
        AND "status" = 'pending'
        AND "expires_at" IS NOT NULL
        AND "expires_at" <= ${now}
      RETURNING "id"`
    ).length
  }

  async listPendingSignals(params: {
    readonly limit: number
    readonly olderThan?: string
    readonly minAgeMs?: number
    readonly now?: string
  }): Promise<SignalEnvelope[]> {
    // Only a run parked on a wait can be woken by a re-delivery; anything else consumes its buffer itself.
    // The unqualified columns inside the subquery bind to `pipes_runs`, the innermost FROM.
    const q = this.#sql
    const now = params.now === undefined ? q`clock_timestamp()` : q`${params.now}::timestamptz`
    const ageFilter =
      params.minAgeMs !== undefined
        ? q`AND "created_at" <= ${now} - (${params.minAgeMs}::double precision * interval '1 millisecond')`
        : params.olderThan !== undefined
          ? q`AND "created_at" <= ${params.olderThan}`
          : q``
    return typed<RawSignalRow>(
      await q`SELECT ${q.unsafe(SIGNAL_COLUMNS)} FROM ${q.unsafe(this.#signals)}
      WHERE "namespace_id" = ${this.namespace} AND "status" = 'pending' ${ageFilter}
        AND ("expires_at" IS NULL OR "expires_at" > ${now})
        AND "run_id" IN (SELECT "run_id" FROM ${q.unsafe(this.#runs)}
          WHERE "namespace_id" = ${this.namespace} AND "status" = 'waiting')
      ORDER BY "created_at" ASC, "id" ASC LIMIT ${params.limit}`
    ).map(row => mapSignal(row, JSON_ENCODING))
  }

  async acquireRunLock(params: { readonly runId: string; readonly leaseMs: number }): Promise<EntityLockGrant> {
    return this.#sql.begin(async (tx): Promise<EntityLockGrant> => {
      const [initial] = typed<{ entity_key: string | null; status: RunStatus }>(
        await tx`SELECT "entity_key", "status" FROM ${tx.unsafe(this.#runs)}
        WHERE "namespace_id" = ${this.namespace} AND "run_id" = ${params.runId}`
      )
      if (!initial || initial.entity_key === null || isTerminalRun(initial.status)) return { kind: "none" }

      // Serialize acquirers of one entity, including the "no row yet" case that a row lock cannot cover.
      await tx`SELECT pg_advisory_xact_lock(hashtext(${`${this.namespace}:${initial.entity_key}`}))`
      // Re-check run status under FOR SHARE before touching pipes_entity_locks (same lock order as cancelRun and
      // commitTransition: pipes_runs before pipes_entity_locks) so a concurrent termination cannot leave an orphan lock.
      const [run] = typed<{ entity_key: string | null; status: RunStatus }>(
        await tx`SELECT "entity_key", "status" FROM ${tx.unsafe(this.#runs)}
        WHERE "namespace_id" = ${this.namespace} AND "run_id" = ${params.runId} FOR SHARE`
      )
      if (!run || run.entity_key === null || isTerminalRun(run.status)) return { kind: "none" }
      // Evaluate lease expiry against PostgreSQL's clock so node clock skew cannot steal or stall locks.
      const [existing] = typed<{ owner_run_id: string; fencing_token: number; active: boolean }>(
        await tx`SELECT "owner_run_id", "fencing_token", ("expires_at" > clock_timestamp()) AS "active"
        FROM ${tx.unsafe(this.#locks)} WHERE "namespace_id" = ${this.namespace} AND "entity_key" = ${run.entity_key}
        FOR UPDATE`
      )
      if (!existing) {
        await tx`INSERT INTO ${tx.unsafe(this.#locks)}
          ("namespace_id", "entity_key", "owner_run_id", "fencing_token", "expires_at")
          VALUES (${this.namespace}, ${run.entity_key}, ${params.runId}, 1,
            clock_timestamp() + (${params.leaseMs}::double precision * interval '1 millisecond'))`
        return { kind: "granted", fencingToken: 1 }
      }
      // Owner-reentrant: the same run re-acquires on every wake (park -> claim).
      if (existing.owner_run_id === params.runId) {
        await tx`UPDATE ${tx.unsafe(this.#locks)}
          SET "expires_at" = clock_timestamp() + (${params.leaseMs}::double precision * interval '1 millisecond')
          WHERE "namespace_id" = ${this.namespace} AND "entity_key" = ${run.entity_key}`
        return { kind: "granted", fencingToken: existing.fencing_token }
      }
      if (existing.active) return { kind: "busy" }

      // Lease expired: take over with a new fencing token so the stale owner can no longer renew or release.
      const fencingToken = existing.fencing_token + 1
      await tx`UPDATE ${tx.unsafe(this.#locks)} SET "owner_run_id" = ${params.runId}, "fencing_token" = ${fencingToken},
        "expires_at" = clock_timestamp() + (${params.leaseMs}::double precision * interval '1 millisecond')
        WHERE "namespace_id" = ${this.namespace} AND "entity_key" = ${run.entity_key}`
      return { kind: "granted", fencingToken }
    })
  }

  async renewRunLock(params: {
    readonly runId: string
    readonly fencingToken: number
    readonly leaseMs: number
  }): Promise<boolean> {
    const q = this.#sql
    return (
      typed<{ entity_key: string }>(
        await q`UPDATE ${q.unsafe(this.#locks)}
        SET "expires_at" = clock_timestamp() + (${params.leaseMs}::double precision * interval '1 millisecond')
        WHERE "namespace_id" = ${this.namespace} AND "owner_run_id" = ${params.runId}
          AND "fencing_token" = ${params.fencingToken} AND "expires_at" > clock_timestamp()
          AND "entity_key" = (SELECT "entity_key" FROM ${q.unsafe(this.#runs)}
            WHERE "namespace_id" = ${this.namespace} AND "run_id" = ${params.runId})
        RETURNING "entity_key"`
      ).length > 0
    )
  }

  async releaseRunLock(params: { readonly runId: string; readonly fencingToken: number }): Promise<void> {
    const q = this.#sql
    await q`DELETE FROM ${q.unsafe(this.#locks)}
      WHERE "namespace_id" = ${this.namespace} AND "owner_run_id" = ${params.runId}
        AND "fencing_token" = ${params.fencingToken}
        AND "entity_key" = (SELECT "entity_key" FROM ${q.unsafe(this.#runs)}
          WHERE "namespace_id" = ${this.namespace} AND "run_id" = ${params.runId})`
  }

  async #selectRun(q: Q, runId: string, forUpdate = false): Promise<RawRunRow | null> {
    const lock = forUpdate ? q`FOR UPDATE` : q``
    return (
      typed<RawRunRow>(
        await q`SELECT ${q.unsafe(RUN_COLUMNS)} FROM ${q.unsafe(this.#runs)}
        WHERE "namespace_id" = ${this.namespace} AND "run_id" = ${runId} ${lock}`
      )[0] ?? null
    )
  }

  async #selectRunByIdempotencyKey(q: Q, workflowId: string, idempotencyKey: string): Promise<RawRunRow | null> {
    return (
      typed<RawRunRow>(
        await q`SELECT ${q.unsafe(RUN_COLUMNS)} FROM ${q.unsafe(this.#runs)}
        WHERE "namespace_id" = ${this.namespace} AND "workflow_id" = ${workflowId}
          AND "idempotency_key" = ${idempotencyKey}`
      )[0] ?? null
    )
  }

  /** The signal a sender already buffered under an idempotency key, if any. */
  async #selectSignalByIdempotencyKey(
    q: Q,
    runId: string,
    signalName: string,
    idempotencyKey: string
  ): Promise<RawSignalRow | null> {
    return (
      typed<RawSignalRow>(
        await q`SELECT ${q.unsafe(SIGNAL_COLUMNS)} FROM ${q.unsafe(this.#signals)}
        WHERE "namespace_id" = ${this.namespace} AND "run_id" = ${runId} AND "signal_name" = ${signalName}
          AND "idempotency_key" = ${idempotencyKey}`
      )[0] ?? null
    )
  }

  async #requireRun(q: Q, runId: string): Promise<RawRunRow> {
    const row = await this.#selectRun(q, runId)
    if (!row) throw new Error(`pipes_runs row "${runId}" disappeared mid-transaction`)
    return row
  }

  async #requireRunByIdempotencyKey(q: Q, workflowId: string, idempotencyKey: string): Promise<RawRunRow> {
    const row = await this.#selectRunByIdempotencyKey(q, workflowId, idempotencyKey)
    if (!row) throw new Error(`pipes_runs row for idempotency key "${idempotencyKey}" disappeared`)
    return row
  }

  async #requireSignal(q: Q, signalId: string): Promise<RawSignalRow> {
    const row = typed<RawSignalRow>(
      await q`SELECT ${q.unsafe(SIGNAL_COLUMNS)} FROM ${q.unsafe(this.#signals)}
      WHERE "namespace_id" = ${this.namespace} AND "id" = ${signalId}`
    )[0]
    if (!row) throw new Error(`pipes_signal_buffer row "${signalId}" disappeared mid-transaction`)
    return row
  }

  /**
   * Weaker fence for writes that do not append a transition (step start, park, engine failure): the run
   * must exist, be non-terminal, and not be ahead of `expectedSeq`. Being exactly at `expectedSeq` is
   * the normal case here, unlike for `commitTransition`, where it means the transition already exists.
   */
  async #fence(q: Tx, runId: string, expectedSeq: number): Promise<boolean> {
    return (await this.#lockRun(q, runId, expectedSeq)) !== "rejected"
  }

  /**
   * Lock the run row and decide whether the driver may still write to it: the run must be present,
   * non-terminal, and its projection must not be ahead of `expectedSeq`.
   */
  async #lockRun(q: Tx, runId: string, expectedSeq: number): Promise<"ok" | "duplicate" | "rejected"> {
    const [run] = typed<Pick<RawRunRow, "status" | "transition_seq">>(
      await q`SELECT "status", "transition_seq" FROM ${q.unsafe(this.#runs)}
      WHERE "namespace_id" = ${this.namespace} AND "run_id" = ${runId} FOR UPDATE`
    )
    return evaluateFence(run, expectedSeq)
  }

  async #project(
    q: Tx,
    runId: string,
    seq: number,
    projection: RunProjection,
    finalOutput: unknown,
    updatedAt: string,
    finishedAt: string | null
  ): Promise<void> {
    await q`UPDATE ${q.unsafe(this.#runs)} SET "status" = ${projection.status}, "current_step" = ${projection.currentStep},
      "state" = ${q.json(projection.state)},
      "output" = ${projection.status === "completed" ? jsonbOrNull(q, finalOutput) : null},
      "waiting" = ${jsonbOrNull(q, projection.waiting)},
      "error" = ${jsonbOrNull(q, projection.error)}, "metrics" = ${q.json(projection.metrics)},
      "step_visits" = ${q.json(projection.stepVisits)}, "total_transitions" = ${projection.totalTransitions},
      "transition_seq" = ${seq}, "updated_at" = ${updatedAt}, "finished_at" = ${finishedAt}
      WHERE "namespace_id" = ${this.namespace} AND "run_id" = ${runId}`
  }

  async #finalize(q: Tx, runId: string, finalize: StepFinalize): Promise<void> {
    const inputClause = Object.hasOwn(finalize, "input") ? q`"input" = ${jsonbOrNull(q, finalize.input)},` : q``
    await q`UPDATE ${q.unsafe(this.#steps)} SET "status" = ${finalize.status}, "directive" = ${finalize.directive},
      ${inputClause}
      "output" = ${jsonbOrNull(q, finalize.output)}, "outcome" = ${jsonbOrNull(q, finalize.outcome)},
      "metrics" = ${jsonbOrNull(q, finalize.metrics)},
      "error_code" = ${finalize.errorCode}, "error_message" = ${finalize.errorMessage},
      "finished_at" = ${finalize.finishedAt}
      WHERE "namespace_id" = ${this.namespace} AND "run_id" = ${runId} AND "step_key" = ${finalize.stepKey}`
  }

  /** Terminal bookkeeping: expire buffered signals and drop the entity lock in the same transaction. */
  async #terminate(q: Tx, runId: string): Promise<void> {
    await q`UPDATE ${q.unsafe(this.#signals)} SET "status" = 'expired'
      WHERE "namespace_id" = ${this.namespace} AND "run_id" = ${runId} AND "status" = 'pending'`
    await q`DELETE FROM ${q.unsafe(this.#locks)}
      WHERE "namespace_id" = ${this.namespace} AND "owner_run_id" = ${runId}`
  }
}
