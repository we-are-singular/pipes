import { fail } from "./errors.js"

export interface PostgresDatabaseOptions {
  readonly postgresUrl: string
  /** Postgres schema holding both the `pipes_*` tables and the OpenWorkflow engine tables (default: `"pipes"`). */
  readonly schema?: string
  /** Logical namespace isolating runs inside one database (default: `"default"`). */
  readonly namespace?: string
  /**
   * Run the OpenWorkflow engine's own migrations when connecting to it (default: `true`). The `pipes_*`
   * tables are migrated on every open, whatever this says.
   */
  readonly runMigrations?: boolean
  /**
   * Subscribe to the `LISTEN`/`NOTIFY` cancel bus (default: `true`). Set to `false` behind PgBouncer
   * transaction pooling, or provide `listenUrl` so the bus can use a direct connection.
   */
  readonly listen?: boolean
  /** Optional direct, unpooled URL used only for the `LISTEN`/`NOTIFY` control bus (default: `postgresUrl`). */
  readonly listenUrl?: string
  /** Maximum connections in the `pipes_*` store pool (default: `10`). The engine keeps a pool of its own. */
  readonly maxConnections?: number
}

export interface SqliteDatabaseOptions {
  /** `":memory:"` or a file path. */
  readonly sqlite: string
  /** Logical namespace isolating runs inside one database (default: `"default"`). */
  readonly namespace?: string
}

/** PostgreSQL URL, SQLite path, or an explicit options object. */
export type DatabaseConfig = string | PostgresDatabaseOptions | SqliteDatabaseOptions

export type ResolvedDatabaseConfig =
  | {
      readonly kind: "postgres"
      readonly url: string
      readonly schema: string
      readonly namespace: string
      readonly runMigrations: boolean
      readonly listen: boolean
      readonly listenUrl: string | null
      readonly maxConnections: number
    }
  | {
      readonly kind: "sqlite"
      readonly path: string
      readonly namespace: string
    }

const DEFAULT_POSTGRES_SCHEMA = "pipes"
export const DEFAULT_NAMESPACE = "default"
const DEFAULT_MAX_CONNECTIONS = 10

/** Postgres identifiers are at most 63 bytes and must start with a letter or underscore. */
const POSTGRES_IDENTIFIER = /^[a-zA-Z_][a-zA-Z0-9_]*$/
const POSTGRES_IDENTIFIER_MAX_BYTES = 63
const NAMESPACE = /^[a-z0-9][a-z0-9._-]{0,99}$/i
const POSTGRES_URL = /^postgres(?:ql)?:\/\//i
const URL_SCHEME = /^[a-z][a-z0-9+.-]*:\/\//i

function configError(message: string): never {
  throw fail("invalid_config", message)
}

function assertNamespace(namespace: unknown): string {
  if (typeof namespace !== "string" || !NAMESPACE.test(namespace)) {
    configError(
      `Invalid database namespace ${JSON.stringify(namespace)}. Use 1-100 characters: letters, digits, ".", "_", or "-".`
    )
  }
  return namespace
}

function assertPostgresUrl(url: unknown, field: string): string {
  if (typeof url !== "string" || !POSTGRES_URL.test(url)) {
    configError(`${field} must be a PostgreSQL connection URL (postgres:// or postgresql://).`)
  }
  return url
}

/** Validate and normalise a `DatabaseConfig`, failing fast on values the stores could not use. */
export function parseDatabaseConfig(config: DatabaseConfig | undefined): ResolvedDatabaseConfig {
  if (config === undefined) return { kind: "sqlite", path: ":memory:", namespace: DEFAULT_NAMESPACE }

  if (typeof config === "string") {
    if (POSTGRES_URL.test(config)) {
      return {
        kind: "postgres",
        url: config,
        schema: DEFAULT_POSTGRES_SCHEMA,
        namespace: DEFAULT_NAMESPACE,
        runMigrations: true,
        listen: true,
        listenUrl: null,
        maxConnections: DEFAULT_MAX_CONNECTIONS,
      }
    }
    if (URL_SCHEME.test(config))
      configError(`Unsupported database URL "${config}". Use a PostgreSQL URL or a SQLite path.`)
    if (config.trim() === "") configError("SQLite database path must be a non-empty string.")
    return { kind: "sqlite", path: config, namespace: DEFAULT_NAMESPACE }
  }

  if (config === null || typeof config !== "object")
    configError("database must be a string or a DatabaseConfig object.")

  if ("postgresUrl" in config) {
    const options = config
    const url = assertPostgresUrl(options.postgresUrl, "postgresUrl")
    const listenUrl = options.listenUrl === undefined ? null : assertPostgresUrl(options.listenUrl, "listenUrl")
    const schema = options.schema ?? DEFAULT_POSTGRES_SCHEMA
    if (
      typeof schema !== "string" ||
      !POSTGRES_IDENTIFIER.test(schema) ||
      Buffer.byteLength(schema, "utf8") > POSTGRES_IDENTIFIER_MAX_BYTES
    ) {
      configError(`Invalid Postgres schema ${JSON.stringify(schema)}. Use letters, digits, or "_" (max 63 bytes).`)
    }
    const maxConnections = options.maxConnections ?? DEFAULT_MAX_CONNECTIONS
    if (!Number.isInteger(maxConnections) || maxConnections < 1 || maxConnections > 1000) {
      configError(`maxConnections must be an integer between 1 and 1000, received ${String(options.maxConnections)}.`)
    }
    for (const flag of ["runMigrations", "listen"] as const) {
      if (options[flag] !== undefined && typeof options[flag] !== "boolean") {
        configError(`database.${flag} must be a boolean when provided.`)
      }
    }
    return {
      kind: "postgres",
      url,
      schema,
      namespace: assertNamespace(options.namespace ?? DEFAULT_NAMESPACE),
      runMigrations: options.runMigrations ?? true,
      listen: options.listen ?? true,
      listenUrl,
      maxConnections,
    }
  }

  if ("sqlite" in config) {
    const options = config
    if (typeof options.sqlite !== "string" || options.sqlite.trim() === "") {
      configError('database.sqlite must be a non-empty path (":memory:" or a file path).')
    }
    if (URL_SCHEME.test(options.sqlite)) {
      configError(`Unsupported database URL "${options.sqlite}". Use a PostgreSQL URL or a SQLite path.`)
    }
    return { kind: "sqlite", path: options.sqlite, namespace: assertNamespace(options.namespace ?? DEFAULT_NAMESPACE) }
  }

  return configError("database must specify either postgresUrl or sqlite.")
}
