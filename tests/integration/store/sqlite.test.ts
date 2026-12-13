import { spawn } from "node:child_process"
import { mkdtempSync, rmSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { DatabaseSync } from "node:sqlite"
import { afterEach, describe, expect, it } from "vitest"
import { PipeError } from "../../../src/core/errors.js"
import { MIGRATIONS_TABLE, pipesMigrations, UNIQUE_EXTERNAL_KEY_INDEX } from "../../../src/runtime/stores/schema.js"
import { SqlitePipeStore } from "../../../src/runtime/stores/sqlite.js"
import type { PipeStore } from "../../../src/runtime/store.js"
import { defineStoreConformanceSuite, type StoreHarness } from "./conformance.js"

let store: PipeStore | undefined
const directories: string[] = []

function sqliteHarness(name: string, path: () => string): StoreHarness {
  return {
    name,
    async open(options) {
      store = new SqlitePipeStore(path(), {
        namespace: `ns-${Math.random()}`,
        uniqueExternalKey: options?.uniqueExternalKey,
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
          'setTimeout(() => { db.exec("COMMIT"); db.close() }, 600)',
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
      expect(Date.now() - startedAt).toBeGreaterThanOrEqual(400)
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
    ])
    inspector.close()
  })

  it("upgrades an existing v1 database cleanly to v2 without losing existing runs", async () => {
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
      expect(legacy).toMatchObject({ id: "legacy-run", idempotencyHash: null, state: { n: 1 } })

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
          runId: "v2-run",
          workflowId: "wf",
          workflowVersion: "1",
          externalKey: null,
          retriedFromRunId: null,
          entityKey: null,
          idempotencyKey: "v2-key",
          idempotencyHash: "abc123",
          startStep: "a",
          state: { n: 2 },
        },
        { createdAt: "2026-01-01T00:00:01.000Z", note: null }
      )
      expect(fresh.idempotencyHash).toBe("abc123")
    } finally {
      await upgraded.close()
    }

    const inspector = new DatabaseSync(path)
    expect(inspector.prepare("SELECT version FROM pipes_migrations ORDER BY version").all()).toEqual([
      { version: 1 },
      { version: 2 },
    ])
    expect(inspector.prepare("SELECT id, consumed_by FROM pipes_signal_buffer ORDER BY id").all()).toEqual([
      { id: "sig-1", consumed_by: "wait:a:v1:w1" },
      { id: "sig-2", consumed_by: null },
      { id: "sig-3", consumed_by: null },
    ])
    inspector.close()
  })

  it("preserves an existing uniqueExternalKey index when a later connection opens with default uniqueExternalKey: false", async () => {
    const path = newDatabaseFile()
    const strict = new SqlitePipeStore(path, { namespace: "default", uniqueExternalKey: true })
    await strict.migrate()
    await strict.close()

    const defaultStore = new SqlitePipeStore(path, { namespace: "default" })
    await defaultStore.migrate()
    await defaultStore.close()

    const inspector = new DatabaseSync(path)
    const index = inspector
      .prepare("SELECT name FROM sqlite_master WHERE type = 'index' AND name = ?")
      .get(UNIQUE_EXTERNAL_KEY_INDEX)
    inspector.close()
    expect(index).toEqual({ name: UNIQUE_EXTERNAL_KEY_INDEX })
  })

  it("fails with a descriptive duplicate_external_key PipeError when enabling uniqueExternalKey on duplicate runs", async () => {
    const path = newDatabaseFile()
    const lax = new SqlitePipeStore(path, { namespace: "default", uniqueExternalKey: false })
    await lax.migrate()
    for (const runId of ["dup-1", "dup-2"]) {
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

    const strict = new SqlitePipeStore(path, { namespace: "default", uniqueExternalKey: true })
    try {
      await expect(strict.migrate()).rejects.toSatisfy(
        (error: unknown) =>
          error instanceof PipeError && error.code === "duplicate_external_key" && error.status === 409
      )
    } finally {
      await strict.close()
    }
  })
})
