/**
 * SQL dialect differences between the SQLite and PostgreSQL companion stores. Everything else in the
 * schema is identical, so both stores generate their DDL from this one definition.
 */
export interface StoreDialect {
  /** Quoted, dotted schema prefix for table names (e.g. `"pipes".`), or `""` for SQLite. */
  readonly schemaPrefix: string
  readonly json: "TEXT" | "jsonb"
  readonly timestamp: "TEXT" | "timestamptz"
}

export const MIGRATIONS_TABLE = "pipes_migrations"
/**
 * Index names as PostgreSQL reports them in a unique violation. SQLite reports the column list instead,
 * so only the external-key one is matched by name there.
 */
export const UNIQUE_EXTERNAL_KEY_INDEX = "pipes_runs_unique_external_key_idx"
export const UNIQUE_ACTIVE_EXTERNAL_KEY_INDEX = "pipes_runs_unique_active_external_key_idx"
export const RUN_IDEMPOTENCY_INDEX = "pipes_runs_idempotency_idx"
export const SIGNAL_IDEMPOTENCY_INDEX = "pipes_signal_buffer_idempotency_idx"
export const SIGNAL_CONSUMED_BY_INDEX = "pipes_signal_buffer_consumed_by_idx"

/**
 * IMMUTABLE AFTER RELEASE: Shipped migration entries (`[0]` = v1, `[1]` = v2, ...) MUST NEVER be edited,
 * reordered, or deleted. Deployed databases record only integer version numbers in `pipes_migrations` and
 * skip already-applied versions permanently. Every schema change MUST append a new entry to the end of this
 * array and register its locked SHA-256 digest in `tests/unit/runtime/schema.test.ts`.
 *
 * Versioned, idempotent DDL. Index `n` holds the statements of schema version `n + 1`.
 *
 * `pipes_runs` is the queryable projection fenced by `transition_seq`; `pipes_step_attempts` and
 * `pipes_transitions` are per-run ledgers keyed by `step_key` and `seq`; `pipes_signal_buffer` is the
 * durable FIFO signal queue; `pipes_entity_locks` serializes runs that share a `concurrencyKey`.
 */
export function pipesMigrations(d: StoreDialect): readonly (readonly string[])[] {
  const s = d.schemaPrefix
  const j = d.json
  const t = d.timestamp

  const runs = `${s}"pipes_runs"`
  const steps = `${s}"pipes_step_attempts"`
  const transitions = `${s}"pipes_transitions"`
  const signals = `${s}"pipes_signal_buffer"`
  const locks = `${s}"pipes_entity_locks"`

  return [
    [
      `CREATE TABLE IF NOT EXISTS ${runs} (
        "namespace_id" TEXT NOT NULL,
        "run_id" TEXT NOT NULL,
        "workflow_id" TEXT NOT NULL,
        "workflow_version" TEXT NOT NULL,
        "external_key" TEXT,
        "retried_from_run_id" TEXT,
        "entity_key" TEXT,
        "idempotency_key" TEXT,
        "status" TEXT NOT NULL,
        "current_step" TEXT,
        "state" ${j} NOT NULL,
        "waiting" ${j},
        "error" ${j},
        "metrics" ${j} NOT NULL,
        "step_visits" ${j} NOT NULL,
        "total_transitions" INTEGER NOT NULL,
        "transition_seq" INTEGER NOT NULL,
        "created_at" ${t} NOT NULL,
        "updated_at" ${t} NOT NULL,
        "started_at" ${t},
        "finished_at" ${t},
        PRIMARY KEY ("namespace_id", "run_id")
      )`,
      `CREATE UNIQUE INDEX IF NOT EXISTS "${RUN_IDEMPOTENCY_INDEX}" ON ${runs}
        ("namespace_id", "workflow_id", "idempotency_key") WHERE "idempotency_key" IS NOT NULL`,
      `CREATE INDEX IF NOT EXISTS "pipes_runs_created_idx" ON ${runs} ("namespace_id", "created_at", "run_id")`,
      `CREATE INDEX IF NOT EXISTS "pipes_runs_workflow_created_idx" ON ${runs} ("namespace_id", "workflow_id", "created_at", "run_id")`,
      `CREATE INDEX IF NOT EXISTS "pipes_runs_external_key_idx" ON ${runs} ("namespace_id", "workflow_id", "external_key")`,
      `CREATE INDEX IF NOT EXISTS "pipes_runs_status_idx" ON ${runs} ("namespace_id", "status")`,

      `CREATE TABLE IF NOT EXISTS ${steps} (
        "namespace_id" TEXT NOT NULL,
        "run_id" TEXT NOT NULL,
        "step_key" TEXT NOT NULL,
        "id" TEXT NOT NULL,
        "step_id" TEXT NOT NULL,
        "visit" INTEGER NOT NULL,
        "attempt" INTEGER NOT NULL,
        "infra_attempt" INTEGER NOT NULL,
        "wait_epoch" INTEGER NOT NULL,
        "status" TEXT NOT NULL,
        "directive" TEXT,
        "output" ${j},
        "metrics" ${j},
        "error_code" TEXT,
        "error_message" TEXT,
        "started_at" ${t} NOT NULL,
        "finished_at" ${t},
        "created_at" ${t} NOT NULL,
        PRIMARY KEY ("namespace_id", "run_id", "step_key")
      )`,
      `CREATE INDEX IF NOT EXISTS "pipes_step_attempts_list_idx" ON ${steps} ("namespace_id", "run_id", "created_at", "id")`,

      `CREATE TABLE IF NOT EXISTS ${transitions} (
        "namespace_id" TEXT NOT NULL,
        "run_id" TEXT NOT NULL,
        "seq" INTEGER NOT NULL,
        "id" TEXT NOT NULL,
        "step_key" TEXT,
        "from_step" TEXT,
        "to_step" TEXT,
        "from_status" TEXT,
        "to_status" TEXT NOT NULL,
        "outcome" TEXT NOT NULL,
        "visit" INTEGER NOT NULL,
        "attempt" INTEGER NOT NULL,
        "patches" ${j},
        "note" TEXT,
        "metrics" ${j},
        "created_at" ${t} NOT NULL,
        PRIMARY KEY ("namespace_id", "run_id", "seq")
      )`,

      `CREATE TABLE IF NOT EXISTS ${signals} (
        "namespace_id" TEXT NOT NULL,
        "id" TEXT NOT NULL,
        "run_id" TEXT NOT NULL,
        "signal_name" TEXT NOT NULL,
        "payload" ${j} NOT NULL,
        "patch" ${j},
        "goto_step" TEXT,
        "note" TEXT,
        "idempotency_key" TEXT,
        "status" TEXT NOT NULL,
        "consumed_by" TEXT,
        "expires_at" ${t},
        "created_at" ${t} NOT NULL,
        "delivered_at" ${t},
        PRIMARY KEY ("namespace_id", "id")
      )`,
      `CREATE UNIQUE INDEX IF NOT EXISTS "${SIGNAL_IDEMPOTENCY_INDEX}" ON ${signals}
        ("namespace_id", "run_id", "signal_name", "idempotency_key") WHERE "idempotency_key" IS NOT NULL`,
      `CREATE INDEX IF NOT EXISTS "pipes_signal_buffer_consume_idx" ON ${signals}
        ("namespace_id", "run_id", "signal_name", "status", "created_at", "id")`,
      `CREATE INDEX IF NOT EXISTS "pipes_signal_buffer_sweep_idx" ON ${signals} ("status", "created_at")`,

      `CREATE TABLE IF NOT EXISTS ${locks} (
        "namespace_id" TEXT NOT NULL,
        "entity_key" TEXT NOT NULL,
        "owner_run_id" TEXT NOT NULL,
        "fencing_token" INTEGER NOT NULL,
        "expires_at" ${t} NOT NULL,
        PRIMARY KEY ("namespace_id", "entity_key")
      )`,
    ],
    [
      // Version 2: trigger idempotency conflict detection, atomic per-wait signal consumption, and overdue expiry index.
      `ALTER TABLE ${runs} ADD COLUMN "idempotency_hash" TEXT`,
      // Deduplicate any pre-v2 duplicate consumed_by rows (keeping the oldest delivered row per waitKey) before
      // creating the unique partial index so upgrades from v1 never fail on historical collisions.
      `UPDATE ${signals} SET "consumed_by" = NULL
        WHERE "consumed_by" IS NOT NULL
          AND EXISTS (
            SELECT 1 FROM ${signals} AS older
            WHERE older."namespace_id" = ${signals}."namespace_id"
              AND older."run_id" = ${signals}."run_id"
              AND older."consumed_by" = ${signals}."consumed_by"
              AND (
                (CASE WHEN older."status" = 'delivered' THEN 0 ELSE 1 END) < (CASE WHEN ${signals}."status" = 'delivered' THEN 0 ELSE 1 END)
                OR (
                  (CASE WHEN older."status" = 'delivered' THEN 0 ELSE 1 END) = (CASE WHEN ${signals}."status" = 'delivered' THEN 0 ELSE 1 END)
                  AND (older."created_at" < ${signals}."created_at" OR (older."created_at" = ${signals}."created_at" AND older."id" < ${signals}."id"))
                )
              )
          )`,
      `CREATE UNIQUE INDEX IF NOT EXISTS "${SIGNAL_CONSUMED_BY_INDEX}" ON ${signals}
        ("namespace_id", "run_id", "consumed_by") WHERE "consumed_by" IS NOT NULL`,
      `CREATE INDEX IF NOT EXISTS "pipes_signal_buffer_expires_idx" ON ${signals}
        ("namespace_id", "expires_at") WHERE "status" = 'pending' AND "expires_at" IS NOT NULL`,
    ],
    [
      // Version 3 (003_inputs_outputs_and_outcome): persist workflow/step inputs, clean outputs, and internal crash-adoption outcome.
      `ALTER TABLE ${runs} ADD COLUMN "input" ${j}`,
      `ALTER TABLE ${runs} ADD COLUMN "output" ${j}`,
      `ALTER TABLE ${steps} ADD COLUMN "input" ${j}`,
      `ALTER TABLE ${steps} ADD COLUMN "outcome" ${j}`,
    ],
  ]
}

/**
 * Deployment-wide additive switch for `(workflow_id, external_key)` uniqueness. Retried runs are excluded
 * so a lineage keeps its business key. Created only when `uniqueExternalKey: true`; never dropped implicitly
 * when a node opens with default `uniqueExternalKey: false`.
 */
export function createUniqueExternalKeySql(d: StoreDialect): string {
  return (
    `CREATE UNIQUE INDEX IF NOT EXISTS "${UNIQUE_EXTERNAL_KEY_INDEX}" ON ${d.schemaPrefix}"pipes_runs" ("namespace_id", "workflow_id", "external_key") ` +
    `WHERE "external_key" IS NOT NULL AND "retried_from_run_id" IS NULL`
  )
}

/**
 * Deployment-wide additive switch for active-only `(workflow_id, external_key)` uniqueness. Prevents
 * overlapping active runs while allowing new runs once prior runs reach a terminal status. Created only
 * when `uniqueExternalKey: "active"`; never dropped implicitly when a node opens with default `false`.
 */
export function createUniqueActiveExternalKeySql(d: StoreDialect): string {
  return (
    `CREATE UNIQUE INDEX IF NOT EXISTS "${UNIQUE_ACTIVE_EXTERNAL_KEY_INDEX}" ON ${d.schemaPrefix}"pipes_runs" ("namespace_id", "workflow_id", "external_key") ` +
    `WHERE "external_key" IS NOT NULL AND "status" IN ('pending', 'running', 'waiting', 'sleeping')`
  )
}
