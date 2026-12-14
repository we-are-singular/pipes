import { createHash } from "node:crypto"
import { describe, expect, it } from "vitest"
import { pipesMigrations, UNIQUE_ACTIVE_KEY_INDEX, type StoreDialect } from "../../../src/runtime/stores/schema.js"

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
  // Version 4
  "1a251863affadd9e59c0cbf942a871169aa0c53c210a4418e09e157924d9e8ec",
]

const LOCKED_POSTGRES_MIGRATION_HASHES: readonly string[] = [
  // Version 1
  "6c8affd58f90d66c796d9bfbdec1ebed3cfaab46f8803813b06dfabfac2bf7ae",
  // Version 2
  "245bba4c8ce67753725e16b66752ff52745c2413f3abcb196d75a146f538732f",
  // Version 3
  "5bc425963ac53aa580988a2e811cd874fcb68c610b9ffde39092546211ff114a",
  // Version 4
  "75313b1030f603aef1b11951d6bca92b0392d829654085bd96e49318ca740105",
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

  it("qualifies migration v4 unique_key column and partial unique index per dialect", () => {
    const sqliteV4 = pipesMigrations(SQLITE_DIALECT)[3]!
    const postgresV4 = pipesMigrations(POSTGRES_DIALECT)[3]!
    expect(sqliteV4[0]).toBe('ALTER TABLE "pipes_runs" ADD COLUMN "unique_key" TEXT')
    expect(sqliteV4[1]).toContain(`"${UNIQUE_ACTIVE_KEY_INDEX}"`)
    expect(sqliteV4[1]).toContain('ON "pipes_runs"')
    expect(sqliteV4[1]).toContain('"unique_key" IS NOT NULL')
    expect(sqliteV4[1]).toContain(`"status" IN ('pending', 'running', 'waiting', 'sleeping')`)

    expect(postgresV4[0]).toBe('ALTER TABLE "pipes"."pipes_runs" ADD COLUMN "unique_key" TEXT')
    expect(postgresV4[1]).toContain(`"${UNIQUE_ACTIVE_KEY_INDEX}"`)
    expect(postgresV4[1]).toContain('ON "pipes"."pipes_runs"')
    expect(postgresV4[1]).toContain('"unique_key" IS NOT NULL')
    expect(postgresV4[1]).toContain(`"status" IN ('pending', 'running', 'waiting', 'sleeping')`)
  })
})
