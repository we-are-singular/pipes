import postgres from "postgres"
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest"
import { PipeError } from "../../../src/core/errors.js"
import { PostgresPipeStore } from "../../../src/runtime/stores/postgres.js"
import {
  MIGRATIONS_TABLE,
  pipesMigrations,
  SIGNAL_CONSUMED_BY_INDEX,
  UNIQUE_ACTIVE_EXTERNAL_KEY_INDEX,
  UNIQUE_EXTERNAL_KEY_INDEX,
} from "../../../src/runtime/stores/schema.js"
import type { PipeStore, UniqueExternalKeyMode } from "../../../src/runtime/store.js"
import { defineStoreConformanceSuite, type StoreHarness } from "../store/conformance.js"

const url = process.env.TEST_DATABASE_URL
if (!url && process.env.CI) {
  throw new Error("TEST_DATABASE_URL must be set in CI so PostgreSQL integration suites are never silently skipped.")
}
/** Safe inside the suite: it is skipped entirely when the variable is unset. */
const databaseUrl = () => url as string
// Skipped cleanly when unset locally; CI fails loudly above.
const describePostgres = url ? describe : describe.skip

const SCHEMA = "pipes_store_conformance"
const SCHEMA_UNIQUE = "pipes_store_conformance_unique"
const SCHEMA_UNIQUE_ACTIVE = "pipes_store_conformance_unique_active"

describePostgres("PostgresPipeStore", () => {
  let admin: postgres.Sql<{}>
  let sql: postgres.Sql<{}> | undefined
  let store: PipeStore | undefined

  beforeAll(async () => {
    // `onnotice` keeps `DROP ... IF EXISTS` notices out of the test output.
    admin = postgres(databaseUrl(), { max: 1, onnotice: () => {} })
    // Start from empty schemas so repeated local runs never observe stale rows or indexes.
    await admin`DROP SCHEMA IF EXISTS ${admin.identifier(SCHEMA)} CASCADE`
    await admin`DROP SCHEMA IF EXISTS ${admin.identifier(SCHEMA_UNIQUE)} CASCADE`
    await admin`DROP SCHEMA IF EXISTS ${admin.identifier(SCHEMA_UNIQUE_ACTIVE)} CASCADE`
  })

  afterAll(async () => {
    await admin`DROP SCHEMA IF EXISTS ${admin.identifier(SCHEMA)} CASCADE`
    await admin`DROP SCHEMA IF EXISTS ${admin.identifier(SCHEMA_UNIQUE)} CASCADE`
    await admin`DROP SCHEMA IF EXISTS ${admin.identifier(SCHEMA_UNIQUE_ACTIVE)} CASCADE`
    await admin.end()
  })

  const harness: StoreHarness = {
    name: "PostgresPipeStore",
    async open(options) {
      sql = postgres(databaseUrl(), { max: 4, onnotice: () => {} })
      // Use isolated schemas for additive unique indexes so uniqueExternalKey: false/true/"active" never interfere.
      const schema =
        options?.uniqueExternalKey === "active"
          ? SCHEMA_UNIQUE_ACTIVE
          : options?.uniqueExternalKey === true
            ? SCHEMA_UNIQUE
            : SCHEMA
      store = new PostgresPipeStore(sql, {
        schema,
        namespace: `ns-${Math.random()}`,
        uniqueExternalKey: options?.uniqueExternalKey,
      })
      await store.migrate()
      return store
    },
    async close() {
      await store?.close()
      await sql?.end()
      store = undefined
      sql = undefined
    },
  }

  defineStoreConformanceSuite(harness)

  let pool: postgres.Sql<{}>

  beforeEach(() => {
    pool = postgres(databaseUrl(), { max: 8, onnotice: () => {} })
  })

  afterEach(async () => {
    await pool.end()
  })

  it("lets many nodes migrate the same schema concurrently without errors", async () => {
    const stores = Array.from(
      { length: 6 },
      () => new PostgresPipeStore(pool, { schema: "pipes_concurrent_bootstrap", namespace: "ns-boot" })
    )

    await Promise.all(stores.map(each => each.migrate()))

    const versions =
      await pool`SELECT version FROM ${pool.identifier("pipes_concurrent_bootstrap", "pipes_migrations")} ORDER BY version`
    expect(versions.map(row => row.version)).toEqual([1, 2, 3])
    await pool`DROP SCHEMA ${pool.identifier("pipes_concurrent_bootstrap")} CASCADE`
  })

  it("upgrades an existing v1 schema cleanly through v2 to v3 without losing existing runs", async () => {
    const schema = "pipes_upgrade_v1_v2"
    await admin`DROP SCHEMA IF EXISTS ${admin.identifier(schema)} CASCADE`
    await pool`CREATE SCHEMA ${pool.identifier(schema)}`
    await pool.unsafe(`CREATE TABLE "${schema}"."${MIGRATIONS_TABLE}" ("version" INTEGER NOT NULL PRIMARY KEY)`)
    const v1 = pipesMigrations({ schemaPrefix: `"${schema}".`, json: "jsonb", timestamp: "timestamptz" })[0]!
    for (const statement of v1) await pool.unsafe(statement)
    await pool`INSERT INTO ${pool.identifier(schema, MIGRATIONS_TABLE)} ("version") VALUES (1)`
    await pool.unsafe(`
      INSERT INTO "${schema}"."pipes_runs" (
        "namespace_id", "run_id", "workflow_id", "workflow_version", "external_key", "retried_from_run_id",
        "entity_key", "idempotency_key", "status", "current_step", "state", "waiting", "error", "metrics",
        "step_visits", "total_transitions", "transition_seq", "created_at", "updated_at", "started_at", "finished_at"
      ) VALUES (
        'default', 'legacy-pg-run', 'wf', '1', NULL, NULL, NULL, 'legacy-key', 'pending', 'a', '{"n":1}'::jsonb,
        NULL, NULL, '{"durationMs":0,"stepCount":0,"counters":{}}'::jsonb, '{"a":1}'::jsonb, 0, 0,
        '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:00.000Z', NULL, NULL
      )
    `)

    await pool.unsafe(`
      INSERT INTO "${schema}"."pipes_signal_buffer" (
        "namespace_id", "id", "run_id", "signal_name", "payload", "patch", "goto_step", "note",
        "idempotency_key", "status", "consumed_by", "expires_at", "created_at", "delivered_at"
      ) VALUES
        ('default', 'pg-sig-1', 'legacy-pg-run', 'approval', '{"seq":1}'::jsonb, NULL, NULL, NULL, NULL, 'delivered', 'wait:a:v1:w1', NULL, '2026-01-01T00:00:01.000Z', '2026-01-01T00:00:01.000Z'),
        ('default', 'pg-sig-2', 'legacy-pg-run', 'approval', '{"seq":2}'::jsonb, NULL, NULL, NULL, NULL, 'delivered', 'wait:a:v1:w1', NULL, '2026-01-01T00:00:01.000Z', '2026-01-01T00:00:01.000Z'),
        ('default', 'pg-sig-3', 'legacy-pg-run', 'approval', '{"seq":3}'::jsonb, NULL, NULL, NULL, NULL, 'delivered', 'wait:a:v1:w1', NULL, '2026-01-01T00:00:02.000Z', '2026-01-01T00:00:02.000Z')
    `)

    const upgraded = new PostgresPipeStore(pool, { schema, namespace: "default" })
    await upgraded.migrate()

    const versions = await pool`SELECT version FROM ${pool.identifier(schema, MIGRATIONS_TABLE)} ORDER BY version`
    expect(versions.map(row => row.version)).toEqual([1, 2, 3])
    const [consumedIdx] = await pool`SELECT to_regclass(${`"${schema}"."${SIGNAL_CONSUMED_BY_INDEX}"`}) AS "name"`
    expect(consumedIdx?.name).not.toBeNull()

    const sigRows = await pool.unsafe(`SELECT "id", "consumed_by" FROM "${schema}"."pipes_signal_buffer" ORDER BY "id"`)
    expect(sigRows).toEqual([
      { id: "pg-sig-1", consumed_by: "wait:a:v1:w1" },
      { id: "pg-sig-2", consumed_by: null },
      { id: "pg-sig-3", consumed_by: null },
    ])
    expect(
      await upgraded.consumeSignal({
        runId: "legacy-pg-run",
        signalName: "approval",
        waitKey: "wait:a:v1:w1",
        at: "2026-01-01T00:00:03.000Z",
      })
    ).toMatchObject({ id: "pg-sig-1", payload: { seq: 1 } })

    expect(await upgraded.getRun("legacy-pg-run")).toMatchObject({
      id: "legacy-pg-run",
      idempotencyHash: null,
      state: { n: 1 },
      input: null,
      output: null,
    })
    const fresh = await upgraded.createRun(
      {
        runId: "v3-pg-run",
        workflowId: "wf",
        workflowVersion: "1",
        externalKey: null,
        retriedFromRunId: null,
        entityKey: null,
        idempotencyKey: "v3-key",
        idempotencyHash: "hash-v3",
        startStep: "a",
        state: { n: 2 },
        input: { primer: "pg" },
      },
      { createdAt: "2026-01-01T00:00:01.000Z", note: null }
    )
    expect(fresh.idempotencyHash).toBe("hash-v3")
    expect(fresh.input).toEqual({ primer: "pg" })
    expect(fresh.output).toBeNull()

    await admin`DROP SCHEMA ${admin.identifier(schema)} CASCADE`
  })

  it("keeps working when the schema's name has capitals in it", async () => {
    const schema = "PipesMixedCase"
    await admin`DROP SCHEMA IF EXISTS ${admin.identifier(schema)} CASCADE`
    const open = (uniqueExternalKey: UniqueExternalKeyMode) =>
      new PostgresPipeStore(pool, { schema, namespace: "ns-mixed-case", uniqueExternalKey })

    // First boot creates everything. A second boot must find it, not try to create it again.
    const first = open(true)
    await first.migrate()
    await first.close()
    const second = open(true)
    await second.migrate()
    await second.close()

    // Active uniqueness index is also created cleanly under mixed-case schema identifiers.
    const active = open("active")
    await active.migrate()
    await active.close()

    // Opening a later connection with default uniqueExternalKey: false must NEVER drop existing unique indexes.
    const off = open(false)
    await off.migrate()
    await off.close()
    const [preserved] = await pool`SELECT to_regclass(${`"${schema}"."${UNIQUE_EXTERNAL_KEY_INDEX}"`}) AS "name"`
    expect(preserved?.name).not.toBeNull()
    const [preservedActive] =
      await pool`SELECT to_regclass(${`"${schema}"."${UNIQUE_ACTIVE_EXTERNAL_KEY_INDEX}"`}) AS "name"`
    expect(preservedActive?.name).not.toBeNull()

    await admin`DROP SCHEMA ${admin.identifier(schema)} CASCADE`
  })

  it("fails with a descriptive duplicate_external_key PipeError when enabling uniqueExternalKey on duplicate runs", async () => {
    const schema = "pipes_dup_extkey_conflict"
    await admin`DROP SCHEMA IF EXISTS ${admin.identifier(schema)} CASCADE`
    try {
      const lax = new PostgresPipeStore(pool, { schema, namespace: "default", uniqueExternalKey: false })
      await lax.migrate()
      for (const runId of ["pg-dup-1", "pg-dup-2"]) {
        await lax.createRun(
          {
            runId,
            workflowId: "wf",
            workflowVersion: "1",
            externalKey: "shared-key",
            retriedFromRunId: null,
            entityKey: null,
            idempotencyKey: null,
            startStep: "a",
            state: {},
          },
          { createdAt: "2026-01-01T00:00:00.000Z", note: null }
        )
      }
      await lax.close()

      const strict = new PostgresPipeStore(pool, { schema, namespace: "default", uniqueExternalKey: true })
      await expect(strict.migrate()).rejects.toSatisfy(
        (error: unknown) =>
          error instanceof PipeError && error.code === "duplicate_external_key" && error.status === 409
      )
      await strict.close()

      const active = new PostgresPipeStore(pool, { schema, namespace: "default", uniqueExternalKey: "active" })
      await expect(active.migrate()).rejects.toSatisfy(
        (error: unknown) => error instanceof PipeError && error.code === "external_key_conflict" && error.status === 409
      )
      await active.close()
    } finally {
      await admin`DROP SCHEMA IF EXISTS ${admin.identifier(schema)} CASCADE`
    }
  })

  it("never ends a pool it does not own", async () => {
    const borrowed = new PostgresPipeStore(pool, { schema: SCHEMA, namespace: "ns-ownership" })
    await borrowed.migrate()

    await borrowed.close()

    // The caller's pool must still be usable: closing the store is a no-op for the pool.
    const answer = (await pool`SELECT 1 AS answer`) as unknown as { answer: number }[]
    expect(answer[0]?.answer).toBe(1)
  })

  it("uses PostgreSQL clock_timestamp() for signal FIFO ordering even when sender clocks are skewed", async () => {
    const pgStore = new PostgresPipeStore(pool, { schema: SCHEMA, namespace: `ns-fifo-${Math.random()}` })
    await pgStore.migrate()
    const now = new Date().toISOString()
    const run = await pgStore.createRun(
      {
        runId: `run-fifo-${Math.random()}`,
        workflowId: "wf",
        workflowVersion: "1",
        externalKey: null,
        retriedFromRunId: null,
        entityKey: null,
        idempotencyKey: null,
        startStep: "a",
        state: {},
      },
      { createdAt: now, note: null }
    )

    // First sender's JS clock is 70 years ahead; second sender's JS clock is 6 years behind.
    const first = await pgStore.enqueueSignal(
      {
        runId: run.id,
        signalName: "approval",
        payload: { seq: 1 },
        patch: null,
        gotoStep: null,
        note: null,
        idempotencyKey: null,
        expiresAt: null,
      },
      "2099-01-01T00:00:00.000Z"
    )
    await new Promise(resolve => setTimeout(resolve, 10))
    const second = await pgStore.enqueueSignal(
      {
        runId: run.id,
        signalName: "approval",
        payload: { seq: 2 },
        patch: null,
        gotoStep: null,
        note: null,
        idempotencyKey: null,
        expiresAt: null,
      },
      "2020-01-01T00:00:00.000Z"
    )

    const consumed1 = await pgStore.consumeSignal({ runId: run.id, signalName: "approval", waitKey: "w1", at: now })
    const consumed2 = await pgStore.consumeSignal({ runId: run.id, signalName: "approval", waitKey: "w2", at: now })

    expect(consumed1?.id).toBe(first.signal.id)
    expect(consumed2?.id).toBe(second.signal.id)
    expect(Date.parse(first.signal.createdAt)).toBeLessThan(Date.parse(second.signal.createdAt))
  })

  it("evaluates run lock leases against PostgreSQL clock_timestamp() regardless of JS Date.now() skew", async () => {
    const pgStore = new PostgresPipeStore(pool, { schema: SCHEMA, namespace: `ns-clock-${Math.random()}` })
    await pgStore.migrate()
    const now = new Date().toISOString()
    const owner = await pgStore.createRun(
      {
        runId: `run-owner-${Math.random()}`,
        workflowId: "wf",
        workflowVersion: "1",
        externalKey: null,
        retriedFromRunId: null,
        entityKey: "entity-skew",
        idempotencyKey: null,
        startStep: "a",
        state: {},
      },
      { createdAt: now, note: null }
    )
    const rival = await pgStore.createRun(
      {
        runId: `run-rival-${Math.random()}`,
        workflowId: "wf",
        workflowVersion: "1",
        externalKey: null,
        retriedFromRunId: null,
        entityKey: "entity-skew",
        idempotencyKey: null,
        startStep: "a",
        state: {},
      },
      { createdAt: now, note: null }
    )

    expect(await pgStore.acquireRunLock({ runId: owner.id, leaseMs: 5_000 })).toEqual({
      kind: "granted",
      fencingToken: 1,
    })

    // Skew JS Date.now() +1 hour forward: Postgres clock must still treat the 5s lease as active.
    const realNow = Date.now()
    const spy = vi.spyOn(Date, "now").mockReturnValue(realNow + 3_600_000)
    try {
      expect(await pgStore.acquireRunLock({ runId: rival.id, leaseMs: 5_000 })).toEqual({ kind: "busy" })
      expect(await pgStore.renewRunLock({ runId: owner.id, fencingToken: 1, leaseMs: 5_000 })).toBe(true)
    } finally {
      spy.mockRestore()
    }
  })

  it("atomically consumes at most one signal when many connections race on the exact same waitKey", async () => {
    const pgStore = new PostgresPipeStore(pool, { schema: SCHEMA, namespace: `ns-samewait-${Math.random()}` })
    await pgStore.migrate()
    const now = new Date().toISOString()
    const run = await pgStore.createRun(
      {
        runId: `run-race-${Math.random()}`,
        workflowId: "wf",
        workflowVersion: "1",
        externalKey: null,
        retriedFromRunId: null,
        entityKey: null,
        idempotencyKey: null,
        startStep: "a",
        state: {},
      },
      { createdAt: now, note: null }
    )

    const queued: { readonly signal: { readonly id: string } }[] = []
    for (const seq of [1, 2, 3]) {
      queued.push(
        await pgStore.enqueueSignal(
          {
            runId: run.id,
            signalName: "approval",
            payload: { seq },
            patch: null,
            gotoStep: null,
            note: null,
            idempotencyKey: null,
            expiresAt: null,
          },
          now
        )
      )
      await new Promise(resolve => setTimeout(resolve, 5))
    }

    const racers = await Promise.all(
      Array.from({ length: 6 }, () =>
        pgStore.consumeSignal({ runId: run.id, signalName: "approval", waitKey: "wait:step:v1:w1", at: now })
      )
    )

    // Every racer got the exact same oldest signal; signals 2 and 3 remain untouched in FIFO order.
    expect(racers.every(signal => signal?.id === queued[0]!.signal.id)).toBe(true)
    expect(
      (await pgStore.consumeSignal({ runId: run.id, signalName: "approval", waitKey: "wait:step:v1:w2", at: now }))?.id
    ).toBe(queued[1]!.signal.id)
    expect(
      (await pgStore.consumeSignal({ runId: run.id, signalName: "approval", waitKey: "wait:step:v1:w3", at: now }))?.id
    ).toBe(queued[2]!.signal.id)
  })

  it("completes concurrent sql.begin() commits, entity locks, and signal ops under maxConnections: 2 without deadlock", async () => {
    const tinyPool = postgres(databaseUrl(), { max: 2, onnotice: () => {} })
    const pgStore = new PostgresPipeStore(tinyPool, {
      schema: SCHEMA,
      namespace: `ns-pool-sat-${Math.random()}`,
    })
    try {
      await pgStore.migrate()
      const now = new Date().toISOString()
      const runCount = 12
      const entityGroups = ["entity-a", "entity-b", "entity-c"] as const

      // Saturate the 2-connection pool with 12 concurrent createRun transactions.
      const runs = await Promise.all(
        Array.from({ length: runCount }, (_, index) =>
          pgStore.createRun(
            {
              runId: `run-sat-${index}`,
              workflowId: "wf-sat",
              workflowVersion: "1",
              externalKey: `ext-${index}`,
              retriedFromRunId: null,
              entityKey: entityGroups[index % entityGroups.length]!,
              idempotencyKey: `idem-${index}`,
              idempotencyHash: `hash-${index}`,
              startStep: "a",
              state: { index },
            },
            { createdAt: now, note: null }
          )
        )
      )
      expect(runs).toHaveLength(runCount)

      // Interleave heavy concurrent transactions: entity locks, step commits, signal enqueue/consume, and reads.
      const lockGrants = await Promise.all(runs.map(run => pgStore.acquireRunLock({ runId: run.id, leaseMs: 10_000 })))

      const grantedByEntity = new Map<string, { readonly runId: string; readonly fencingToken: number }>()
      for (const [index, grant] of lockGrants.entries()) {
        if (grant.kind === "granted") {
          const entity = entityGroups[index % entityGroups.length]!
          expect(grantedByEntity.has(entity)).toBe(false)
          grantedByEntity.set(entity, { runId: runs[index]!.id, fencingToken: grant.fencingToken })
        }
      }
      expect(grantedByEntity.size).toBe(entityGroups.length)

      // Run parallel transactions across all 12 runs while renewing locks and hammering signals on 2 connections.
      const [commitResults, renewResults, signalResults, page, counts] = await Promise.all([
        Promise.all(
          runs.map(async (run, index) => {
            const started = await pgStore.beginStep(run.id, {
              stepKey: "a:v1:a1:i1",
              stepId: "a",
              visit: 1,
              attempt: 1,
              infraAttempt: 1,
              waitEpoch: 0,
              expectedSeq: 0,
              stepVisits: { a: 1 },
              startedAt: now,
            })
            expect(started).toBe(true)
            return pgStore.commitTransition({
              runId: run.id,
              seq: 1,
              transition: {
                seq: 1,
                stepKey: "a:v1:a1:i1",
                fromStep: "a",
                toStep: "b",
                fromStatus: "running",
                toStatus: "running",
                outcome: "next",
                visit: 1,
                attempt: 1,
                patches: null,
                note: `step-${index}`,
                metrics: null,
                createdAt: now,
              },
              run: {
                status: "running",
                currentStep: "b",
                state: { index, doneA: true },
                waiting: null,
                error: null,
                metrics: { durationMs: 1, stepCount: 1, counters: {} },
                totalTransitions: 1,
                stepVisits: { a: 1, b: 1 },
              },
              updatedAt: now,
              finishedAt: null,
              finalize: {
                stepKey: "a:v1:a1:i1",
                status: "succeeded",
                directive: "next",
                output: '{"literal":"json-string"}',
                metrics: null,
                errorCode: null,
                errorMessage: null,
                finishedAt: now,
              },
            })
          })
        ),
        Promise.all(
          [...grantedByEntity.values()].map(owner =>
            pgStore.renewRunLock({ runId: owner.runId, fencingToken: owner.fencingToken, leaseMs: 10_000 })
          )
        ),
        Promise.all(
          runs.map(async (run, index) => {
            const enqueued = await pgStore.enqueueSignal(
              {
                runId: run.id,
                signalName: "tick",
                payload: index % 2 === 0 ? `raw-string-${index}` : { index },
                patch: null,
                gotoStep: null,
                note: null,
                idempotencyKey: `sig-${index}`,
                expiresAt: null,
              },
              now
            )
            const consumed = await pgStore.consumeSignal({
              runId: run.id,
              signalName: "tick",
              waitKey: `wait:${index}`,
              at: now,
            })
            return { enqueued, consumed }
          })
        ),
        pgStore.listRuns({ workflowId: "wf-sat" }, { limit: 20 }),
        pgStore.countRuns("wf-sat"),
      ])

      expect(commitResults).toEqual(Array(runCount).fill("applied"))
      expect(renewResults).toEqual(Array(entityGroups.length).fill(true))
      for (const [index, result] of signalResults.entries()) {
        expect(result.enqueued.duplicate).toBe(false)
        expect(result.consumed?.id).toBe(result.enqueued.signal.id)
        expect(result.consumed?.payload).toEqual(index % 2 === 0 ? `raw-string-${index}` : { index })
      }
      expect(page.data).toHaveLength(runCount)
      expect(counts.status.pending + counts.status.running).toBe(runCount)

      // String outputs in jsonb must round-trip verbatim without double JSON.parse().
      const attempt = await pgStore.getStepAttempt(runs[0]!.id, "a:v1:a1:i1")
      expect(attempt?.output).toBe('{"literal":"json-string"}')

      // Releasing every granted lock lets rival runs take over cleanly on the same 2-connection pool.
      await Promise.all(
        [...grantedByEntity.values()].map(owner =>
          pgStore.releaseRunLock({ runId: owner.runId, fencingToken: owner.fencingToken })
        )
      )
      const rivalGrants = await Promise.all(
        entityGroups.map((_, groupIndex) =>
          pgStore.acquireRunLock({ runId: runs[groupIndex + entityGroups.length]!.id, leaseMs: 10_000 })
        )
      )
      expect(rivalGrants.every(grant => grant.kind === "granted")).toBe(true)
    } finally {
      await pgStore.close()
      await tinyPool.end()
    }
  })

  it("never leaves an orphaned entity lock when acquireRunLock races with cancelRun", async () => {
    const pgStore = new PostgresPipeStore(pool, { schema: SCHEMA, namespace: `ns-lock-cancel-${Math.random()}` })
    await pgStore.migrate()
    const now = new Date().toISOString()

    for (let i = 0; i < 15; i += 1) {
      const entityKey = `entity-race-${i}`
      const target = await pgStore.createRun(
        {
          runId: `run-target-${i}`,
          workflowId: "wf",
          workflowVersion: "1",
          externalKey: null,
          retriedFromRunId: null,
          entityKey,
          idempotencyKey: null,
          startStep: "a",
          state: {},
        },
        { createdAt: now, note: null }
      )
      const rival = await pgStore.createRun(
        {
          runId: `run-rival-${i}`,
          workflowId: "wf",
          workflowVersion: "1",
          externalKey: null,
          retriedFromRunId: null,
          entityKey,
          idempotencyKey: null,
          startStep: "a",
          state: {},
        },
        { createdAt: now, note: null }
      )

      await Promise.all([
        pgStore.acquireRunLock({ runId: target.id, leaseMs: 30_000 }),
        pgStore.cancelRun(target.id, now),
      ])

      // Regardless of race winner, target is canceled and rival MUST be able to acquire the entity lock immediately.
      expect(await pgStore.acquireRunLock({ runId: rival.id, leaseMs: 30_000 })).toEqual({
        kind: "granted",
        fencingToken: 1,
      })
    }
  })
})
