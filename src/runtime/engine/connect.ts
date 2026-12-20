import type { LoggerClass } from "@we-are-singular/logger"
import type { Backend } from "openworkflow/backend"
import { BackendSqlite } from "openworkflow/sqlite"
import type { Notice } from "postgres"
import { PipeError } from "../../core/errors.js"
import { controlChannel } from "../control-bus.js"
import type { ResolvedDatabaseConfig } from "../database.js"
import type { PipeStore } from "../store.js"
import { MemoryPipeStore } from "../stores/memory.js"
import { SqlitePipeStore } from "../stores/sqlite.js"

/** Seconds postgres.js waits for queries already queued on a pool before ending it. */
const POOL_END_TIMEOUT_SECONDS = 5
/** Nothing is waited for on a pool whose open failed: whatever is queued there is abandoned. */
const FAILED_OPEN_END_TIMEOUT_SECONDS = 0
/** Tiny pool cap for the hidden OpenWorkflow schedule dispatcher (poll + enqueue + trigger closure). */
const SCHEDULE_POOL_MAX_CONNECTIONS = 2

/**
 * Internal OpenWorkflow namespace isolating cron schedule metadata and trigger closures from user runs.
 * Guaranteed collision-free because user-configured namespaces disallow `:`.
 */
export function scheduleNamespace(namespace: string): string {
  return `${namespace}:__schedules`
}

export interface PipeConnectionOptions {
  readonly logger: LoggerClass
}

/** A database plus its OpenWorkflow engine backend and the `pipes_*` companion store. */
export interface PipeConnection {
  readonly config: ResolvedDatabaseConfig
  readonly store: PipeStore
  /**
   * Raw engine backend. `stop()` is reserved for the connection owner: on PostgreSQL it ends the pool,
   * which would take down every other user sharing this connection.
   */
  readonly backend: Backend
  /** `LISTEN`/`NOTIFY` control channel for this schema and namespace. */
  readonly channel: string
  close(): Promise<void>
}

/**
 * Open the engine backend and companion store for a resolved database config, running migrations.
 * The PostgreSQL modules are imported on demand so SQLite deployments never load the `postgres` driver.
 */
export async function openPipeConnection(
  config: ResolvedDatabaseConfig,
  options: PipeConnectionOptions
): Promise<PipeConnection> {
  const channel = controlChannel(config.kind === "postgres" ? config.schema : "", config.namespace)
  return config.kind === "sqlite" ? openSqlite(config, channel) : openPostgres(config, options, channel)
}

/** Owned OpenWorkflow schedule backend handle with bounded resource teardown. */
export interface ScheduleConnection {
  readonly backend: Backend
  close(): Promise<void>
}

/**
 * Open an isolated OpenWorkflow backend scoped to `<namespace>:__schedules` for cron metadata and trigger
 * closures. Reuses the already-migrated OpenWorkflow tables on file SQLite and PostgreSQL so scheduled
 * ticks never wait behind queued user runs in the main namespace.
 */
export async function openScheduleBackend(
  config: ResolvedDatabaseConfig,
  options: PipeConnectionOptions
): Promise<ScheduleConnection> {
  const namespaceId = scheduleNamespace(config.namespace)
  if (config.kind === "sqlite") {
    try {
      const backend = BackendSqlite.connect(config.path, {
        namespaceId,
        // `:memory:` opens a private in-memory database solely for OpenWorkflow's schedule loop; file SQLite
        // shares the main database file which was already migrated by `openPipeConnection`.
        runMigrations: config.path === ":memory:",
      })
      return {
        backend,
        close: () => backend.stop(),
      }
    } catch (error) {
      throw new PipeError(`Failed to open SQLite schedule backend at "${config.path}".`, {
        code: "database_unavailable",
        cause: error,
      })
    }
  }

  const [{ BackendPostgres }, { default: postgres }] = await Promise.all([
    import("openworkflow/postgres"),
    import("postgres"),
  ])
  let pool: ReturnType<typeof postgres> | undefined
  try {
    const ownedPool = postgres(config.url, {
      max: SCHEDULE_POOL_MAX_CONNECTIONS,
      // OpenWorkflow's PostgreSQL backend expects camelCased columns from postgres.js.
      transform: { column: { from: postgres.toCamel } },
      onnotice: (notice: Notice) => options.logger.debug("Postgres schedule notice", { notice: notice.message }),
    })
    pool = ownedPool
    const backend = BackendPostgres.fromPool(ownedPool, { namespaceId, schema: config.schema })
    return {
      backend,
      // Close the caller-owned pool directly with a bounded timeout instead of relying on `fromPool().stop()`.
      close: () => ownedPool.end({ timeout: POOL_END_TIMEOUT_SECONDS }),
    }
  } catch (error) {
    await pool?.end({ timeout: FAILED_OPEN_END_TIMEOUT_SECONDS }).catch(() => {})
    throw new PipeError(`Failed to open PostgreSQL schedule backend for schema "${config.schema}".`, {
      code: "database_unavailable",
      cause: error,
    })
  }
}

async function openSqlite(
  config: Extract<ResolvedDatabaseConfig, { readonly kind: "sqlite" }>,
  channel: string
): Promise<PipeConnection> {
  // Whichever comes up is closed again if the other fails to.
  let backend: Backend | undefined
  let store: PipeStore | undefined
  try {
    backend = BackendSqlite.connect(config.path, { namespaceId: config.namespace })
    // `:memory:` pairs the engine's private in-memory database with the in-memory companion store;
    // a file database opens its own connection and relies on WAL to share the file with the engine.
    const storeOptions = { namespace: config.namespace }
    store =
      config.path === ":memory:" ? new MemoryPipeStore(storeOptions) : new SqlitePipeStore(config.path, storeOptions)
    await store.migrate()
    const engine = backend
    const companion = store
    return {
      config,
      store: companion,
      backend: engine,
      channel,
      close: async () => {
        try {
          await engine.stop()
        } finally {
          await companion.close()
        }
      },
    }
  } catch (error) {
    await backend?.stop().catch(() => {})
    await store?.close().catch(() => {})
    throw new PipeError(`Failed to open SQLite database at "${config.path}".`, {
      code: "database_unavailable",
      cause: error,
    })
  }
}

async function openPostgres(
  config: Extract<ResolvedDatabaseConfig, { readonly kind: "postgres" }>,
  options: PipeConnectionOptions,
  channel: string
): Promise<PipeConnection> {
  // Both modules import `postgres` at the top level, so they must stay behind a dynamic import.
  const [{ BackendPostgres }, { default: postgres }, { PostgresPipeStore }] = await Promise.all([
    import("openworkflow/postgres"),
    import("postgres"),
    import("../stores/postgres.js"),
  ])

  let backend: Backend | undefined
  let pool: ReturnType<typeof postgres> | undefined
  try {
    // `connect` applies the engine's migrations and creates its pool the way the engine backend needs
    // it (it reads camelCased columns), so the store gets a plain pool of its own instead of sharing it.
    backend = await BackendPostgres.connect(config.url, {
      namespaceId: config.namespace,
      schema: config.schema,
      runMigrations: config.runMigrations,
    })
    const storePool = postgres(config.url, {
      max: config.maxConnections,
      onnotice: (notice: Notice) => options.logger.debug("Postgres notice", { notice: notice.message }),
    })
    pool = storePool
    const store = new PostgresPipeStore(storePool, {
      schema: config.schema,
      namespace: config.namespace,
    })
    await store.migrate()
    const engine = backend
    return {
      config,
      store,
      backend: engine,
      channel,
      close: async () => {
        // Both pools were created here, which makes this connection their owner.
        try {
          await engine.stop()
        } finally {
          await store.close()
          await storePool.end({ timeout: POOL_END_TIMEOUT_SECONDS })
        }
      },
    }
  } catch (error) {
    await backend?.stop().catch(() => {})
    await pool?.end({ timeout: FAILED_OPEN_END_TIMEOUT_SECONDS }).catch(() => {})
    throw new PipeError(`Failed to connect to PostgreSQL for schema "${config.schema}".`, {
      code: "database_unavailable",
      cause: error,
    })
  }
}
