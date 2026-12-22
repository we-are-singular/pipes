import { spawn } from "node:child_process"
import { mkdtempSync, rmSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { DatabaseSync } from "node:sqlite"
import { afterEach, describe, expect, it } from "vitest"
import { PipeError } from "../../../src/core/errors.js"
import { MIGRATIONS_TABLE, pipesMigrations, UNIQUE_ACTIVE_KEY_INDEX } from "../../../src/runtime/stores/schema.js"
import { SqlitePipeStore } from "../../../src/runtime/stores/sqlite.js"
import type { PipeStore } from "../../../src/runtime/store.js"
import { defineStoreConformanceSuite, type StoreHarness } from "./conformance.js"

let store: PipeStore | undefined
const directories: string[] = []

function sqliteHarness(name: string, path: () => string): StoreHarness {
  return {
    name,
    async open() {
      store = new SqlitePipeStore(path(), {
        namespace: `ns-${Math.random()}`,
      })
      await store.migrate()
      return store
    },
    async close() {
      await store?.close()
      store = undefined
    },
  }
}

/** A fresh database file per opened store, so every test starts from an empty database. */
function newDatabaseFile(): string {
  const directory = mkdtempSync(join(tmpdir(), "pipes-store-"))
  directories.push(directory)
  return join(directory, "state.db")
}

afterEach(() => {
  for (const directory of directories.splice(0)) rmSync(directory, { recursive: true, force: true })
})

defineStoreConformanceSuite(sqliteHarness("SqlitePipeStore (:memory:)", () => ":memory:"))
defineStoreConformanceSuite(sqliteHarness("SqlitePipeStore (temp file)", newDatabaseFile))

describe("SqlitePipeStore", () => {
  it("enables WAL on file databases", async () => {
    const path = newDatabaseFile()
    const opened = new SqlitePipeStore(path)
    await opened.migrate()

    // WAL is persistent, so an independent connection can observe it.
    const inspector = new DatabaseSync(path)
    expect(Object.values(inspector.prepare("PRAGMA journal_mode").get() ?? {})).toEqual(["wal"])
    inspector.close()
    await opened.close()
  })

  it("waits out a write lock held by another process instead of failing with SQLITE_BUSY", async () => {
    const path = newDatabaseFile()
    const holder = new SqlitePipeStore(path)
    await holder.migrate()

    // `node:sqlite` is synchronous: a blocked write stalls the event loop, so the lock holder must be
    // a separate process for it to ever be released. This mirrors a real multi-process deployment.
    const blocker = spawn(
      process.execPath,
      [
        "--input-type=module",
        "-e",
        [
          'import { DatabaseSync } from "node:sqlite"',
          "const db = new DatabaseSync(process.argv[1])",
          'db.exec("BEGIN IMMEDIATE")',
          'console.log("locked")',
          'setTimeout(() => { db.exec("COMMIT"); db.close() }, 200)',
        ].join("; "),
        path,
      ],
      { stdio: ["ignore", "pipe", "inherit"] }
    )
    await new Promise<void>((resolve, reject) => {
      blocker.stdout.on("data", (chunk: Buffer) => {
        if (chunk.toString().includes("locked")) resolve()
      })
      blocker.on("exit", code => reject(new Error(`lock holder exited early with code ${String(code)}`)))
    })

    const startedAt = Date.now()
    try {
      const run = await holder.createRun(
        {
          runId: "run-1",
          workflowId: "wf",
          workflowVersion: "1",
          externalKey: null,
          retriedFromRunId: null,
          entityKey: null,
          idempotencyKey: null,
          startStep: "a",
          state: {},
        },
        { createdAt: "2026-01-01T00:00:00.000Z", note: null }
      )

      expect(run.id).toBe("run-1")
      expect(Date.now() - startedAt).toBeGreaterThanOrEqual(120)
    } finally {
      blocker.kill()
      await holder.close()
    }
  })

  it("applies migrations idempotently across restarts", async () => {
    const path = newDatabaseFile()
    const first = new SqlitePipeStore(path)
    await first.migrate()
    await first.migrate()
    await first.close()

    const reopened = new SqlitePipeStore(path)
    await reopened.migrate()
    await reopened.close()

    const inspector = new DatabaseSync(path)
    expect(inspector.prepare("SELECT version FROM pipes_migrations ORDER BY version").all()).toEqual([
      { version: 1 },
      { version: 2 },
      { version: 3 },
      { version: 4 },
      { version: 5 },
      { version: 6 },
    ])
    inspector.close()
  })

  it("upgrades an existing v1 database cleanly through v2 and v3 to v4 without losing existing runs or step attempts", async () => {
    const path = newDatabaseFile()
    const seed = new DatabaseSync(path)
    seed.exec(`CREATE TABLE IF NOT EXISTS "${MIGRATIONS_TABLE}" ("version" INTEGER NOT NULL PRIMARY KEY)`)
    for (const sql of pipesMigrations({ schemaPrefix: "", json: "TEXT", timestamp: "TEXT" })[0]!) {
      seed.exec(sql)
    }
    seed.prepare(`INSERT INTO "${MIGRATIONS_TABLE}" ("version") VALUES (1)`).run()
    seed
      .prepare(
        `INSERT INTO "pipes_runs" ("namespace_id", "run_id", "workflow_id", "workflow_version", "external_key",
           "retried_from_run_id", "entity_key", "idempotency_key", "status", "current_step", "state", "waiting",
           "error", "metrics", "step_visits", "total_transitions", "transition_seq", "created_at", "updated_at",
           "started_at", "finished_at")
         VALUES ('default', 'legacy-run', 'wf', '1', NULL, NULL, NULL, 'legacy-key', 'pending', 'a', '{"n":1}',
           NULL, NULL, '{"durationMs":0,"stepCount":0,"counters":{}}', '{"a":1}', 0, 0,
           '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:00.000Z', NULL, NULL)`
      )
      .run()
    seed
      .prepare(
        `INSERT INTO "pipes_step_attempts" ("namespace_id", "run_id", "step_key", "id", "step_id", "visit", "attempt",
           "infra_attempt", "wait_epoch", "status", "directive", "output", "metrics", "error_code", "error_message",
           "started_at", "finished_at", "created_at")
         VALUES ('default', 'legacy-run', 'step:a:v1:a1:w0:i1:e0', 'attempt-legacy', 'a', 1, 1, 1, 0, 'succeeded',
           'next', '{"legacy":true}', NULL, NULL, NULL,
           '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:01.000Z', '2026-01-01T00:00:00.000Z')`
      )
      .run()
    seed
      .prepare(
        `INSERT INTO "pipes_signal_buffer" ("namespace_id", "id", "run_id", "signal_name", "payload", "patch",
           "goto_step", "note", "idempotency_key", "status", "consumed_by", "expires_at", "created_at", "delivered_at")
         VALUES
           ('default', 'sig-1', 'legacy-run', 'approval', '{"seq":1}', NULL, NULL, NULL, NULL, 'delivered', 'wait:a:v1:w1', NULL, '2026-01-01T00:00:01.000Z', '2026-01-01T00:00:01.000Z'),
           ('default', 'sig-2', 'legacy-run', 'approval', '{"seq":2}', NULL, NULL, NULL, NULL, 'delivered', 'wait:a:v1:w1', NULL, '2026-01-01T00:00:01.000Z', '2026-01-01T00:00:01.000Z'),
           ('default', 'sig-3', 'legacy-run', 'approval', '{"seq":3}', NULL, NULL, NULL, NULL, 'delivered', 'wait:a:v1:w1', NULL, '2026-01-01T00:00:02.000Z', '2026-01-01T00:00:02.000Z')`
      )
      .run()
    seed.close()

    const upgraded = new SqlitePipeStore(path, { namespace: "default" })
    await upgraded.migrate()
    try {
      const legacy = await upgraded.getRun("legacy-run")
      expect(legacy).toMatchObject({
        id: "legacy-run",
        idempotencyHash: null,
        state: { n: 1 },
        input: null,
        output: null,
      })

      // Legacy v1/v2 step attempts read cleanly with null `input` and null internal `outcome`.
      const legacyAttempt = await upgraded.getStepAttempt("legacy-run", "step:a:v1:a1:w0:i1:e0")
      expect(legacyAttempt).toMatchObject({
        stepId: "a",
        input: null,
        output: { legacy: true },
        status: "succeeded",
      })
      expect(await upgraded.getStepOutcome("legacy-run", "step:a:v1:a1:w0:i1:e0")).toEqual({
        status: "succeeded",
        outcome: null,
        finishedAt: "2026-01-01T00:00:01.000Z",
      })

      // Duplicate pre-v2 consumed_by rows are deduplicated deterministically, keeping the oldest delivered row.
      const replayed = await upgraded.consumeSignal({
        runId: "legacy-run",
        signalName: "approval",
        waitKey: "wait:a:v1:w1",
        at: "2026-01-01T00:00:03.000Z",
      })
      expect(replayed).toMatchObject({ id: "sig-1", payload: { seq: 1 } })

      const fresh = await upgraded.createRun(
        {
          runId: "v3-run",
          workflowId: "wf",
          workflowVersion: "1",
          externalKey: null,
          retriedFromRunId: null,
          entityKey: null,
          idempotencyKey: "v3-key",
          idempotencyHash: "abc123",
          startStep: "a",
          state: { n: 2 },
          input: { primer: "hello" },
        },
        { createdAt: "2026-01-01T00:00:01.000Z", note: null }
      )
      expect(fresh.idempotencyHash).toBe("abc123")
      expect(fresh.input).toEqual({ primer: "hello" })
      expect(fresh.output).toBeNull()
    } finally {
      await upgraded.close()
    }

    const inspector = new DatabaseSync(path)
    expect(inspector.prepare("SELECT version FROM pipes_migrations ORDER BY version").all()).toEqual([
      { version: 1 },
      { version: 2 },
      { version: 3 },
      { version: 4 },
      { version: 5 },
      { version: 6 },
    ])
    const runColumns = (inspector.prepare("PRAGMA table_info('pipes_runs')").all() as { name: string }[]).map(
      col => col.name
    )
    expect(runColumns).toContain("input")
    expect(runColumns).toContain("output")
    expect(runColumns).toContain("unique_key")
    expect(runColumns).toContain("stop_after")
    const stepColumns = (inspector.prepare("PRAGMA table_info('pipes_step_attempts')").all() as { name: string }[]).map(
      col => col.name
    )
    expect(stepColumns).toContain("input")
    expect(stepColumns).toContain("outcome")
    expect(
      inspector.prepare("SELECT name FROM sqlite_master WHERE type = 'index' AND name = ?").get(UNIQUE_ACTIVE_KEY_INDEX)
    ).toEqual({ name: UNIQUE_ACTIVE_KEY_INDEX })
    expect(inspector.prepare("SELECT id, consumed_by FROM pipes_signal_buffer ORDER BY id").all()).toEqual([
      { id: "sig-1", consumed_by: "wait:a:v1:w1" },
      { id: "sig-2", consumed_by: null },
      { id: "sig-3", consumed_by: null },
    ])
    inspector.close()
  })

  it("upgrades an existing v2 database through v3 to v4, preserving runs and step attempts while enabling v3/v4 columns and active index", async () => {
    const path = newDatabaseFile()
    const seed = new DatabaseSync(path)
    seed.exec(`CREATE TABLE IF NOT EXISTS "${MIGRATIONS_TABLE}" ("version" INTEGER NOT NULL PRIMARY KEY)`)
    const migrations = pipesMigrations({ schemaPrefix: "", json: "TEXT", timestamp: "TEXT" })
    for (const sql of migrations[0]!) seed.exec(sql)
    for (const sql of migrations[1]!) seed.exec(sql)
    seed.prepare(`INSERT INTO "${MIGRATIONS_TABLE}" ("version") VALUES (1), (2)`).run()
    seed
      .prepare(
        `INSERT INTO "pipes_runs" ("namespace_id", "run_id", "workflow_id", "workflow_version", "external_key",
           "retried_from_run_id", "entity_key", "idempotency_key", "idempotency_hash", "status", "current_step",
           "state", "waiting", "error", "metrics", "step_visits", "total_transitions", "transition_seq",
           "created_at", "updated_at", "started_at", "finished_at")
         VALUES ('default', 'v2-run', 'wf', '1', 'ext-v2', NULL, NULL, NULL, NULL, 'completed', 'a', '{"n":5}',
           NULL, NULL, '{"durationMs":0,"stepCount":1,"counters":{}}', '{"a":1}', 1, 1,
           '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:01.000Z', '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:01.000Z')`
      )
      .run()
    seed
      .prepare(
        `INSERT INTO "pipes_step_attempts" ("namespace_id", "run_id", "step_key", "id", "step_id", "visit", "attempt",
           "infra_attempt", "wait_epoch", "status", "directive", "output", "metrics", "error_code", "error_message",
           "started_at", "finished_at", "created_at")
         VALUES ('default', 'v2-run', 'step:a:v1:a1:w0:i1:e0', 'attempt-v2', 'a', 1, 1, 1, 0, 'succeeded',
           'next', '{"v2":true}', NULL, NULL, NULL,
           '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:01.000Z', '2026-01-01T00:00:00.000Z')`
      )
      .run()
    seed.close()

    const upgraded = new SqlitePipeStore(path, { namespace: "default" })
    await upgraded.migrate()
    try {
      expect(await upgraded.getRun("v2-run")).toMatchObject({
        id: "v2-run",
        status: "completed",
        state: { n: 5 },
        input: null,
        output: null,
      })
      expect(await upgraded.getStepAttempt("v2-run", "step:a:v1:a1:w0:i1:e0")).toMatchObject({
        stepId: "a",
        input: null,
        output: { v2: true },
      })

      // Active uniqueKey works immediately after upgrade to v4.
      const next = await upgraded.createRun(
        {
          runId: "v4-after-v2",
          workflowId: "wf",
          workflowVersion: "1",
          externalKey: "ext-v2",
          uniqueKey: "ext-v2",
          retriedFromRunId: null,
          entityKey: null,
          idempotencyKey: null,
          startStep: "a",
          state: { n: 6 },
          input: { ticket: 9 },
        },
        { createdAt: "2026-01-01T00:00:02.000Z", note: null }
      )
      expect(next.input).toEqual({ ticket: 9 })
    } finally {
      await upgraded.close()
    }

    const inspector = new DatabaseSync(path)
    expect(inspector.prepare("SELECT version FROM pipes_migrations ORDER BY version").all()).toEqual([
      { version: 1 },
      { version: 2 },
      { version: 3 },
      { version: 4 },
      { version: 5 },
      { version: 6 },
    ])
    expect(
      inspector.prepare("SELECT name FROM sqlite_master WHERE type = 'index' AND name = ?").get(UNIQUE_ACTIVE_KEY_INDEX)
    ).toEqual({ name: UNIQUE_ACTIVE_KEY_INDEX })
    inspector.close()
  })

  it("upgrades an existing v3 database cleanly to v4, preserving v3 runs and adding unique_key + UNIQUE_ACTIVE_KEY_INDEX", async () => {
    const path = newDatabaseFile()
    const seed = new DatabaseSync(path)
    seed.exec(`CREATE TABLE IF NOT EXISTS "${MIGRATIONS_TABLE}" ("version" INTEGER NOT NULL PRIMARY KEY)`)
    const migrations = pipesMigrations({ schemaPrefix: "", json: "TEXT", timestamp: "TEXT" })
    for (const sql of migrations[0]!) seed.exec(sql)
    for (const sql of migrations[1]!) seed.exec(sql)
    for (const sql of migrations[2]!) seed.exec(sql)
    seed.prepare(`INSERT INTO "${MIGRATIONS_TABLE}" ("version") VALUES (1), (2), (3)`).run()
    // Seed two active v3 runs sharing the same external_key: upgrading to v4 must never fail because unique_key defaults to NULL.
    for (const runId of ["v3-active-1", "v3-active-2"]) {
      seed
        .prepare(
          `INSERT INTO "pipes_runs" ("namespace_id", "run_id", "workflow_id", "workflow_version", "external_key",
             "retried_from_run_id", "entity_key", "idempotency_key", "idempotency_hash", "status", "current_step",
             "state", "input", "output", "waiting", "error", "metrics", "step_visits", "total_transitions",
             "transition_seq", "created_at", "updated_at", "started_at", "finished_at")
           VALUES ('default', ?, 'wf', '1', 'legacy-shared', NULL, NULL, NULL, NULL, 'running', 'a', '{"n":3}',
             '{"email":"ada@acme.io"}', NULL, NULL, NULL, '{"durationMs":0,"stepCount":0,"counters":{}}', '{"a":1}',
             0, 0, '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:00.000Z', NULL)`
        )
        .run(runId)
    }
    seed.close()

    const upgraded = new SqlitePipeStore(path, { namespace: "default" })
    await upgraded.migrate()
    try {
      expect(await upgraded.getRun("v3-active-1")).toMatchObject({
        id: "v3-active-1",
        externalKey: "legacy-shared",
        input: { email: "ada@acme.io" },
        state: { n: 3 },
      })
      expect(await upgraded.getRun("v3-active-2")).toMatchObject({
        id: "v3-active-2",
        externalKey: "legacy-shared",
        input: { email: "ada@acme.io" },
      })

      // New v4 runs using uniqueKey enforce active uniqueness via UNIQUE_ACTIVE_KEY_INDEX.
      const activeV4 = await upgraded.createRun(
        {
          runId: "v4-unique-1",
          workflowId: "wf",
          workflowVersion: "1",
          externalKey: "legacy-shared",
          uniqueKey: "legacy-shared",
          retriedFromRunId: null,
          entityKey: null,
          idempotencyKey: null,
          startStep: "a",
          state: { n: 4 },
        },
        { createdAt: "2026-01-01T00:00:01.000Z", note: null }
      )
      await expect(
        upgraded.createRun(
          {
            runId: "v4-unique-2",
            workflowId: "wf",
            workflowVersion: "1",
            externalKey: "legacy-shared",
            uniqueKey: "legacy-shared",
            retriedFromRunId: null,
            entityKey: null,
            idempotencyKey: null,
            startStep: "a",
            state: { n: 5 },
          },
          { createdAt: "2026-01-01T00:00:02.000Z", note: null }
        )
      ).rejects.toSatisfy(
        (error: unknown) => error instanceof PipeError && error.code === "external_key_conflict" && error.status === 409
      )

      // Terminal completion frees uniqueKey for a subsequent run.
      await upgraded.cancelRun(activeV4.id, "2026-01-01T00:00:03.000Z")
      const retriggered = await upgraded.createRun(
        {
          runId: "v4-unique-3",
          workflowId: "wf",
          workflowVersion: "1",
          externalKey: "legacy-shared",
          uniqueKey: "legacy-shared",
          retriedFromRunId: null,
          entityKey: null,
          idempotencyKey: null,
          startStep: "a",
          state: { n: 6 },
        },
        { createdAt: "2026-01-01T00:00:04.000Z", note: null }
      )
      expect(retriggered.id).toBe("v4-unique-3")
    } finally {
      await upgraded.close()
    }

    const inspector = new DatabaseSync(path)
    expect(inspector.prepare("SELECT version FROM pipes_migrations ORDER BY version").all()).toEqual([
      { version: 1 },
      { version: 2 },
      { version: 3 },
      { version: 4 },
      { version: 5 },
      { version: 6 },
    ])
    const runColumns = (inspector.prepare("PRAGMA table_info('pipes_runs')").all() as { name: string }[]).map(
      col => col.name
    )
    expect(runColumns).toContain("unique_key")
    expect(runColumns).toContain("stop_after")
    expect(
      inspector.prepare("SELECT name FROM sqlite_master WHERE type = 'index' AND name = ?").get(UNIQUE_ACTIVE_KEY_INDEX)
    ).toEqual({ name: UNIQUE_ACTIVE_KEY_INDEX })
    inspector.close()
  })

  it("scopes UNIQUE_ACTIVE_KEY_INDEX per namespace and workflow while keeping uniqueKey: null runs concurrent", async () => {
    const path = newDatabaseFile()
    const nsA = new SqlitePipeStore(path, { namespace: "tenant-a" })
    const nsB = new SqlitePipeStore(path, { namespace: "tenant-b" })
    await nsA.migrate()
    await nsB.migrate()

    try {
      // Same (workflowId, uniqueKey) in two different namespaces is permitted concurrently.
      const runA = await nsA.createRun(
        {
          runId: "run-ns-a",
          workflowId: "wf",
          workflowVersion: "1",
          externalKey: "shared-ext",
          uniqueKey: "shared-ext",
          retriedFromRunId: null,
          entityKey: null,
          idempotencyKey: null,
          startStep: "a",
          state: {},
        },
        { createdAt: "2026-01-01T00:00:00.000Z", note: null }
      )
      const runB = await nsB.createRun(
        {
          runId: "run-ns-b",
          workflowId: "wf",
          workflowVersion: "1",
          externalKey: "shared-ext",
          uniqueKey: "shared-ext",
          retriedFromRunId: null,
          entityKey: null,
          idempotencyKey: null,
          startStep: "a",
          state: {},
        },
        { createdAt: "2026-01-01T00:00:00.000Z", note: null }
      )
      expect(runA.id).toBe("run-ns-a")
      expect(runB.id).toBe("run-ns-b")

      // Duplicate active uniqueKey within the same namespace fails with 409 external_key_conflict.
      await expect(
        nsA.createRun(
          {
            runId: "run-ns-a-dup",
            workflowId: "wf",
            workflowVersion: "1",
            externalKey: "shared-ext",
            uniqueKey: "shared-ext",
            retriedFromRunId: null,
            entityKey: null,
            idempotencyKey: null,
            startStep: "a",
            state: {},
          },
          { createdAt: "2026-01-01T00:00:01.000Z", note: null }
        )
      ).rejects.toSatisfy(
        (error: unknown) => error instanceof PipeError && error.code === "external_key_conflict" && error.status === 409
      )

      // A run with uniqueKey: null coexists even with the same externalKey and workflowId.
      const nonUnique = await nsA.createRun(
        {
          runId: "run-ns-a-allow",
          workflowId: "wf",
          workflowVersion: "1",
          externalKey: "shared-ext",
          uniqueKey: null,
          retriedFromRunId: null,
          entityKey: null,
          idempotencyKey: null,
          startStep: "a",
          state: {},
        },
        { createdAt: "2026-01-01T00:00:02.000Z", note: null }
      )
      expect(nonUnique.id).toBe("run-ns-a-allow")
    } finally {
      await nsA.close()
      await nsB.close()
    }

    const inspector = new DatabaseSync(path)
    const activeIndex = inspector
      .prepare("SELECT name FROM sqlite_master WHERE type = 'index' AND name = ?")
      .get(UNIQUE_ACTIVE_KEY_INDEX)
    inspector.close()
    expect(activeIndex).toEqual({ name: UNIQUE_ACTIVE_KEY_INDEX })
  })

  it("upgrades an existing v5 database cleanly to v6, defaulting legacy runs to stopAfter: null", async () => {
    const path = newDatabaseFile()
    const seed = new DatabaseSync(path)
    seed.exec(`CREATE TABLE IF NOT EXISTS "${MIGRATIONS_TABLE}" ("version" INTEGER NOT NULL PRIMARY KEY)`)
    const migrations = pipesMigrations({ schemaPrefix: "", json: "TEXT", timestamp: "TEXT" })
    for (let i = 0; i < 5; i += 1) {
      for (const sql of migrations[i]!) seed.exec(sql)
    }
    seed.prepare(`INSERT INTO "${MIGRATIONS_TABLE}" ("version") VALUES (1), (2), (3), (4), (5)`).run()
    seed
      .prepare(
        `INSERT INTO "pipes_runs" ("namespace_id", "run_id", "workflow_id", "workflow_version", "external_key",
           "retried_from_run_id", "schedule_id", "entity_key", "idempotency_key", "idempotency_hash", "unique_key",
           "status", "current_step", "state", "input", "output", "waiting", "error", "metrics", "step_visits",
           "total_transitions", "transition_seq", "created_at", "updated_at", "started_at", "finished_at")
         VALUES ('default', 'v5-run', 'wf', '1', 'ext-v5', NULL, 'wf:daily', NULL, NULL, NULL, NULL,
           'completed', 'a', '{"n":9}', NULL, '{"done":true}', NULL, NULL, '{"durationMs":0,"stepCount":1,"counters":{}}',
           '{"a":1}', 1, 1, '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:01.000Z', '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:01.000Z')`
      )
      .run()
    seed.close()

    const upgraded = new SqlitePipeStore(path, { namespace: "default" })
    await upgraded.migrate()
    try {
      expect(await upgraded.getRun("v5-run")).toMatchObject({
        id: "v5-run",
        scheduleId: "wf:daily",
        stopAfter: null,
      })
      const createdV6 = await upgraded.createRun(
        {
          runId: "v6-run",
          workflowId: "wf",
          workflowVersion: "1",
          externalKey: null,
          retriedFromRunId: null,
          stopAfter: "b",
          entityKey: null,
          idempotencyKey: null,
          startStep: "a",
          state: { n: 10 },
        },
        { createdAt: "2026-01-01T00:00:02.000Z", note: null }
      )
      expect(createdV6).toMatchObject({ id: "v6-run", stopAfter: "b" })
    } finally {
      await upgraded.close()
    }
  })
})
