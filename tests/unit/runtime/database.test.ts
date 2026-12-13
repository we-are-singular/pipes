import { describe, expect, it } from "vitest"
import { parseDatabaseConfig } from "../../../src/runtime/database.js"

const postgresDefaults = {
  kind: "postgres",
  schema: "pipes",
  namespace: "default",
  runMigrations: true,
  listen: true,
  listenUrl: null,
  maxConnections: 10,
}

describe("runtime/database", () => {
  it("defaults to an in-memory SQLite database", () => {
    expect(parseDatabaseConfig(undefined)).toEqual({ kind: "sqlite", path: ":memory:", namespace: "default" })
  })

  it("accepts a bare PostgreSQL URL or a SQLite path", () => {
    expect(parseDatabaseConfig("postgresql://user:pass@db:5432/app")).toEqual({
      ...postgresDefaults,
      url: "postgresql://user:pass@db:5432/app",
    })
    expect(parseDatabaseConfig("./.pipes/state.db")).toEqual({
      kind: "sqlite",
      path: "./.pipes/state.db",
      namespace: "default",
    })
  })

  it("fills PostgreSQL option defaults and honours overrides", () => {
    expect(parseDatabaseConfig({ postgresUrl: "postgres://db/app" })).toEqual({
      ...postgresDefaults,
      url: "postgres://db/app",
    })
    expect(
      parseDatabaseConfig({
        postgresUrl: "postgres://db/app",
        schema: "team_pipelines",
        namespace: "tenant-7",
        runMigrations: false,
        listen: false,
        listenUrl: "postgres://direct:5432/app",
        maxConnections: 4,
      })
    ).toEqual({
      kind: "postgres",
      url: "postgres://db/app",
      schema: "team_pipelines",
      namespace: "tenant-7",
      runMigrations: false,
      listen: false,
      listenUrl: "postgres://direct:5432/app",
      maxConnections: 4,
    })
    expect(parseDatabaseConfig({ sqlite: "/data/pipes.db", namespace: "edge" })).toEqual({
      kind: "sqlite",
      path: "/data/pipes.db",
      namespace: "edge",
    })
  })

  it("fails fast on configurations the stores could not use", () => {
    const invalid: Parameters<typeof parseDatabaseConfig>[0][] = [
      "",
      "mysql://db/app",
      { postgresUrl: "not-a-url" },
      { postgresUrl: "postgres://db/app", listenUrl: "http://direct" },
      { postgresUrl: "postgres://db/app", schema: "9bad" },
      { postgresUrl: "postgres://db/app", schema: "has dash" },
      { postgresUrl: "postgres://db/app", schema: "s".repeat(64) },
      { postgresUrl: "postgres://db/app", namespace: "" },
      { postgresUrl: "postgres://db/app", maxConnections: 0 },
      { postgresUrl: "postgres://db/app", maxConnections: 1_001 },
      { postgresUrl: "postgres://db/app", listen: "yes" },
      { sqlite: "" },
      { sqlite: "ftp://host/db" },
      { namespace: "orphan" },
      null,
      42,
    ] as unknown as Parameters<typeof parseDatabaseConfig>[0][]

    for (const config of invalid) {
      let thrown: unknown
      try {
        parseDatabaseConfig(config)
      } catch (error) {
        thrown = error
      }
      expect(thrown).toMatchObject({ name: "PipeError", code: "invalid_config" })
    }
  })
})
