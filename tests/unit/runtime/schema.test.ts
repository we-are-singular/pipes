import { createHash } from "node:crypto"
import { describe, expect, it } from "vitest"
import {
  createUniqueActiveExternalKeySql,
  createUniqueExternalKeySql,
  pipesMigrations,
  type StoreDialect,
} from "../../../src/runtime/stores/schema.js"

const SQLITE_DIALECT: StoreDialect = { schemaPrefix: "", json: "TEXT", timestamp: "TEXT" }
const POSTGRES_DIALECT: StoreDialect = { schemaPrefix: '"pipes".', json: "jsonb", timestamp: "timestamptz" }

/**
 * Locked SHA-256 digests of every shipped migration version.
 *
 * NEVER update an existing entry here to silence a failure — shipped migrations are immutable because
 * deployed databases skip already-applied version numbers permanently. To evolve the schema, append a
 * new migration entry to `pipesMigrations()` and append its digest below.
 */
const LOCKED_SQLITE_MIGRATION_HASHES: readonly string[] = [
  // Version 1
  "87e9bcb019c86bc34052f20ad90c6f5d4a5fc483389875aa3f9e31e70a9f995a",
  // Version 2
  "4edd331a754ebca37297a0e231f8fa376a229fb080ab17b8ea3d0f3c445d1d1a",
  // Version 3
  "fabb10731ec9103f1527a95988e7e8026d20913a6193b0ba7cc4af5cd737b295",
]

const LOCKED_POSTGRES_MIGRATION_HASHES: readonly string[] = [
  // Version 1
  "6c8affd58f90d66c796d9bfbdec1ebed3cfaab46f8803813b06dfabfac2bf7ae",
  // Version 2
  "245bba4c8ce67753725e16b66752ff52745c2413f3abcb196d75a146f538732f",
  // Version 3
  "5bc425963ac53aa580988a2e811cd874fcb68c610b9ffde39092546211ff114a",
]

function sha256Statements(statements: readonly string[]): string {
  return createHash("sha256").update(JSON.stringify(statements)).digest("hex")
}

describe("pipesMigrations immutability", () => {
  it("keeps every shipped SQLite migration version identical to its locked SHA-256 digest", () => {
    const migrations = pipesMigrations(SQLITE_DIALECT)
    expect(migrations).toHaveLength(LOCKED_SQLITE_MIGRATION_HASHES.length)
    for (const [index, expectedHash] of LOCKED_SQLITE_MIGRATION_HASHES.entries()) {
      expect(sha256Statements(migrations[index]!)).toBe(expectedHash)
    }
  })

  it("keeps every shipped PostgreSQL migration version identical to its locked SHA-256 digest", () => {
    const migrations = pipesMigrations(POSTGRES_DIALECT)
    expect(migrations).toHaveLength(LOCKED_POSTGRES_MIGRATION_HASHES.length)
    for (const [index, expectedHash] of LOCKED_POSTGRES_MIGRATION_HASHES.entries()) {
      expect(sha256Statements(migrations[index]!)).toBe(expectedHash)
    }
  })

  it("qualifies external-key index creation on the target table per dialect", () => {
    expect(createUniqueExternalKeySql(SQLITE_DIALECT)).toContain('ON "pipes_runs"')
    expect(createUniqueExternalKeySql(POSTGRES_DIALECT)).toContain('ON "pipes"."pipes_runs"')
    const sqliteActive = createUniqueActiveExternalKeySql(SQLITE_DIALECT)
    const postgresActive = createUniqueActiveExternalKeySql(POSTGRES_DIALECT)
    expect(sqliteActive).toContain('"pipes_runs_unique_active_external_key_idx"')
    expect(sqliteActive).toContain('ON "pipes_runs"')
    expect(sqliteActive).toContain(`status" IN ('pending', 'running', 'waiting', 'sleeping')`)
    expect(postgresActive).toContain('"pipes_runs_unique_active_external_key_idx"')
    expect(postgresActive).toContain('ON "pipes"."pipes_runs"')
    expect(postgresActive).toContain(`status" IN ('pending', 'running', 'waiting', 'sleeping')`)
  })
})
