import type { LoggerClass } from "@we-are-singular/logger"
import { defineWorkflow as defineEngineWorkflow, Worker, type Workflow as EngineWorkflow } from "openworkflow"
import type { Backend, SerializedError } from "openworkflow/backend"
import type { PipeContextDefinition, PipeContextInput, RegisteredAppCtx } from "../core/context.js"
import { getErrorMessage, PipeError } from "../core/errors.js"
import type { RunError } from "../core/types.js"
import type { AnyWorkflowDefinition, WorkflowCtxCarrier, WorkflowScheduleEntry } from "../core/workflow.js"
import { PipeApi, type PipeApiAddress, type PipeApiListenOptions, type PipeApiOptions } from "../http/api.js"
import { AbortRegistry } from "./abort-registry.js"
import { RunAdmissionController } from "./admission.js"
import {
  assertWorkflowSet,
  createPipeClient,
  triggerScheduledRun,
  validateWorkflowSchedules,
  type PipeClient,
} from "./client.js"
import { openControlBus, PostgresNotifyControlBus, type ControlBus } from "./control-bus.js"
import { parseDatabaseConfig, type DatabaseConfig, type ResolvedDatabaseConfig } from "./database.js"
import { ContextLifecycle, createRunDriver, type AnyWorkflow, type RunInput, type RunResult } from "./driver/index.js"
import {
  connectionEngine,
  guardBackend,
  openPipeConnection,
  openScheduleBackend,
  SINGLE_ATTEMPT_POLICY,
  type EngineGuard,
  type PipeConnection,
  type RunEngine,
  type ScheduleConnection,
} from "./engine/index.js"
import { fail } from "./errors.js"
import { createPipeHooks, emitHook, runEventOf, type PipeHookRegistry, type PipeHooks } from "./hooks.js"
import { flushLogger, resolveLogger, toEngineLogger, type PipeLogger } from "./logger.js"
import { signalAddress, type RunRecord } from "./store.js"

export type { AnyWorkflowDefinition }

/**
 * Context input accepted by `PipeServerOptions.ctx`: a `defineContext(...)` definition or a raw static
 * object, per-step factory, or two-tier memoized closure.
 */
export type PipeServerCtxValue<TAppCtx extends object> = PipeContextDefinition<TAppCtx> | PipeContextInput<TAppCtx>

type ResolvedServerCtxValue<TAppCtx extends object> = [TAppCtx] extends [Record<string, never>]
  ? PipeServerCtxValue<object>
  : PipeServerCtxValue<TAppCtx>

export interface PipeServerBaseOptions<
  TAppCtx extends object = RegisteredAppCtx,
  TWorkflows extends readonly AnyWorkflowDefinition<TAppCtx>[] = readonly AnyWorkflowDefinition<TAppCtx>[],
> {
  readonly workflows: TWorkflows & readonly WorkflowCtxCarrier<TAppCtx>[]
  readonly database?: DatabaseConfig
  /** Application context definition (`defineContext(...)`) or raw static/factory/two-tier `ctx`. */
  readonly ctx?: ResolvedServerCtxValue<NoInfer<TAppCtx>>
  readonly logger?: PipeLogger
  /** Handlers registered before the server starts. `server.hooks` accepts more at any time. */
  readonly hooks?: Partial<PipeHooks>
  readonly worker?: {
    /** Workflow runs this node executes at once (default: `4`). */
    readonly concurrency?: number
    /** How long a claimed run stays ours without a heartbeat (default: `60_000`). */
    readonly leaseDurationMs?: number
    /** How often this node re-reads durable cancels it may have missed (default: `15_000`). */
    readonly cancelCheckMs?: number
    /** Ceiling on a single step attempt; `0` disables it (default: `300_000`). */
    readonly stepTimeoutMs?: number
    /** How long `stop()` waits for in-flight steps to yield (default: `30_000`). */
    readonly shutdownMs?: number
  }
  /** Let the server handle `SIGINT` and `SIGTERM`: stop gracefully, then exit. Default: `false`. */
  readonly handleSignals?: boolean
  /**
   * Also serve the HTTP control plane from this server, on its own connection and worker. `false` serves
   * nothing. Like any `PipeApi`, it needs `auth` or an explicit `allowUnauthenticated`.
   */
  readonly http?: false | PipeApiListenOptions
}

export type PipeServerCtxRequirement<TAppCtx extends object> = [Record<string, never>] extends [TAppCtx]
  ? { readonly ctx?: ResolvedServerCtxValue<TAppCtx> }
  : { readonly ctx: PipeServerCtxValue<TAppCtx> }

export type PipeServerOptions<
  TAppCtx extends object = RegisteredAppCtx,
  TWorkflows extends readonly AnyWorkflowDefinition<TAppCtx>[] = readonly AnyWorkflowDefinition<TAppCtx>[],
> = PipeServerBaseOptions<TAppCtx, TWorkflows> & PipeServerCtxRequirement<NoInfer<TAppCtx>>

/** Engine-side bookkeeping that is not part of the public `PipeServerOptions`. */
interface ResolvedWorkerOptions {
  readonly concurrency: number
  readonly leaseDurationMs: number
  readonly cancelCheckMs: number
  readonly stepTimeoutMs: number
  readonly shutdownMs: number
}

const DEFAULT_CONCURRENCY = 4
const DEFAULT_LEASE_MS = 60_000
const DEFAULT_CANCEL_CHECK_MS = 15_000
const DEFAULT_STEP_TIMEOUT_MS = 300_000
const DEFAULT_SHUTDOWN_MS = 30_000

/** How often buffered signals are re-offered to runs parked on a wait. */
const SIGNAL_SWEEP_MS = 1_000
/** A signal younger than this is still being woken by its sender; leave it to them. */
const SIGNAL_SWEEP_MIN_AGE_MS = 500
const SIGNAL_SWEEP_BATCH = 100
/** Bounded retries for the hidden schedule trigger closure; safe because `trigger` uses `schedule:<runId>` idempotency. */
const SCHEDULE_TRIGGER_RETRY_POLICY = {
  initialInterval: "1s",
  backoffCoefficient: 2,
  maximumInterval: "10s",
  maximumAttempts: 3,
} as const
const SCHEDULE_RECONCILE_PAGE_SIZE = 100

const SHUTDOWN_SIGNALS = ["SIGINT", "SIGTERM"] as const

type ServerState = "created" | "starting" | "running" | "stopping" | "stopped"

function positiveInteger(value: number | undefined, fallback: number, name: string): number {
  const resolved = value ?? fallback
  if (!Number.isInteger(resolved) || resolved < 1) {
    throw fail("invalid_config", `worker.${name} must be a positive integer, received ${String(value)}.`)
  }
  return resolved
}

function nonNegativeInteger(value: number | undefined, fallback: number, name: string): number {
  const resolved = value ?? fallback
  if (!Number.isInteger(resolved) || resolved < 0) {
    throw fail("invalid_config", `worker.${name} must be a non-negative integer, received ${String(value)}.`)
  }
  return resolved
}

/** Pipes-style error code for a failure the engine reported. */
function engineErrorCode(error: SerializedError): string {
  // Driver `PipeError`s are projected directly onto `pipes_runs` before the engine fails the run.
  // This fallback covers engine-originated codes (e.g. `STEP_LIMIT_EXCEEDED`) and unexpected crashes.
  return typeof error.code === "string" ? error.code.toLowerCase() : "engine_error"
}

/**
 * Executes workflows on OpenWorkflow and keeps `pipes_*` in step with it.
 *
 * One server owns one database connection, one worker, and one control-bus subscription. Several servers
 * can share a PostgreSQL database: the engine hands each run to exactly one of them, and cancels travel
 * between them over the control bus.
 */
export class PipeServer<
  TAppCtx extends object = RegisteredAppCtx,
  const TWorkflows extends readonly AnyWorkflowDefinition<TAppCtx>[] = readonly AnyWorkflowDefinition<TAppCtx>[],
> {
  readonly hooks: PipeHookRegistry
  readonly logger: LoggerClass

  readonly #options: PipeServerOptions<TAppCtx, TWorkflows>
  readonly #config: ResolvedDatabaseConfig
  readonly #workerOptions: ResolvedWorkerOptions
  readonly #ctxLifecycle: ContextLifecycle
  readonly #aborts = new AbortRegistry()
  readonly #admission: RunAdmissionController
  // oxlint-disable-next-line typescript/no-explicit-any
  readonly #apis = new Set<PipeApi<any>>()
  #connection: PipeConnection | null = null
  #engine: RunEngine | null = null
  #worker: Worker | null = null
  #scheduleConnection: ScheduleConnection | null = null
  #scheduleWorker: Worker | null = null
  #bus: ControlBus | null = null
  #client: PipeClient<TWorkflows> | null = null
  #api: PipeApi<TWorkflows> | null = null
  #state: ServerState = "created"
  #lifecycle: Promise<void> = Promise.resolve()
  #lastOpKind: "start" | "stop" | null = null
  #startPromise: Promise<this> | null = null
  #stopPromise: Promise<void> | null = null
  #stopping = false
  #sweeping = false
  #timers: NodeJS.Timeout[] = []
  #signalHandler: ((signal: NodeJS.Signals) => void) | null = null

  constructor(options: PipeServerOptions<TAppCtx, TWorkflows>) {
    this.#config = parseDatabaseConfig(options.database)
    this.#workerOptions = {
      concurrency: positiveInteger(options.worker?.concurrency, DEFAULT_CONCURRENCY, "concurrency"),
      leaseDurationMs: positiveInteger(options.worker?.leaseDurationMs, DEFAULT_LEASE_MS, "leaseDurationMs"),
      cancelCheckMs: positiveInteger(options.worker?.cancelCheckMs, DEFAULT_CANCEL_CHECK_MS, "cancelCheckMs"),
      stepTimeoutMs: nonNegativeInteger(options.worker?.stepTimeoutMs, DEFAULT_STEP_TIMEOUT_MS, "stepTimeoutMs"),
      shutdownMs: positiveInteger(options.worker?.shutdownMs, DEFAULT_SHUTDOWN_MS, "shutdownMs"),
    }
    assertWorkflowSet(options.workflows)
    this.#options = options
    this.hooks = createPipeHooks(options.hooks)
    this.logger = resolveLogger(options.logger)
    this.#ctxLifecycle = new ContextLifecycle(options.ctx, this.logger)
    this.#admission = new RunAdmissionController({
      aborts: this.#aborts,
      leaseDurationMs: this.#workerOptions.leaseDurationMs,
      engine: () => this.#engine,
      store: () => this.#connection?.store ?? null,
      onWarn: (message, error, runId) => this.#warn(message, error, runId),
    })
  }

  /** True between `start()` resolving and `stop()` beginning. */
  get isRunning(): boolean {
    return this.#state === "running"
  }

  /** Where the `http` option is serving the API, or `null` when this server serves nothing. */
  get address(): PipeApiAddress | null {
    return this.#api?.address ?? null
  }

  /**
   * The HTTP control plane over this server's own connection: a worker on the same process answers it,
   * so a cancel stops a step at once. Takes the same authentication options as `PipeApi`, and refuses to
   * build without them. The API is not listening until you call `listen()` on it; the `http` option does
   * that at the end of `start()`.
   */
  api(options: PipeApiOptions = {}): PipeApi<TWorkflows> {
    const connection = this.#connection
    const client = this.#client
    if (!connection || !client) {
      throw new PipeError("PipeServer.api() needs a running server. Call start() first.", {
        code: "server_not_started",
      })
    }
    const api = new PipeApi<TWorkflows>({
      ...options,
      client,
      logger: options.logger ?? this.logger,
      ready: async () => {
        await connection.store.ping()
        return { worker: { running: this.isRunning, activeRuns: this.#aborts.size } }
      },
    })
    this.#apis.add(api)
    return api
  }

  /**
   * A client over this server's own connection. Cancels take effect on this node immediately.
   * Only available while the server is running.
   */
  get client(): PipeClient<TWorkflows> {
    if (!this.#client) {
      throw new PipeError("PipeServer.client is available after start() resolves.", { code: "server_not_started" })
    }
    return this.#client
  }

  /**
   * Open the database, subscribe to the control bus, and start the worker. If anything fails, everything
   * already opened is closed again and the server stays stopped. Calling it again while running is a no-op.
   */
  start(): Promise<this> {
    if (this.#lastOpKind === "start" && this.#startPromise) return this.#startPromise
    if (!this.#lastOpKind && this.#state === "running") return Promise.resolve(this)
    // Chain every lifecycle transition onto one tail so arbitrary interleavings
    // (`stop(); start()`, `stop(); start(); stop()`, `start(); stop(); start()`) run in call order.
    const promise = this.#lifecycle
      .then(() => this.#start())
      .finally(() => {
        if (this.#startPromise === promise) {
          this.#startPromise = null
          if (this.#lastOpKind === "start") this.#lastOpKind = null
        }
      })
    this.#lastOpKind = "start"
    this.#startPromise = promise
    this.#lifecycle = promise.then(
      () => undefined,
      () => undefined
    )
    return promise
  }

  /**
   * Stop picking up new work, let in-flight steps yield, drain the worker, and close everything this
   * server opened. Safe to call more than once and at any time; repeated calls share one shutdown.
   */
  stop(): Promise<void> {
    if (this.#lastOpKind === "stop" && this.#stopPromise) return this.#stopPromise
    if (!this.#lastOpKind && (this.#state === "created" || this.#state === "stopped")) return Promise.resolve()
    // When idle and running, mark stopping immediately so concurrent callers see teardown right away.
    if (!this.#lastOpKind && this.#state === "running") {
      this.#state = "stopping"
      this.#stopping = true
    }
    const promise = this.#lifecycle
      .then(() => this.#stop())
      .finally(() => {
        if (this.#stopPromise === promise) {
          this.#stopPromise = null
          if (this.#lastOpKind === "stop") this.#lastOpKind = null
        }
      })
    this.#lastOpKind = "stop"
    this.#stopPromise = promise
    this.#lifecycle = promise.then(
      () => undefined,
      () => undefined
    )
    return promise
  }

  async #start(): Promise<this> {
    if (this.#state === "running") return this
    this.#state = "starting"
    // Reset before opening resources or starting the worker so freshly claimed runs never yield.
    this.#stopping = false
    let connection: PipeConnection | null = null
    let bus: ControlBus | null = null
    let worker: Worker | null = null
    let scheduleConnection: ScheduleConnection | null = null
    let scheduleWorker: Worker | null = null
    try {
      const hasSchedules = this.#options.workflows.some(workflow => workflow.schedules.length > 0)
      if (hasSchedules) await validateWorkflowSchedules(this.#options.workflows)

      connection = await openPipeConnection(this.#config, {
        logger: this.logger,
      })
      // Assign connection and engine before starting the worker so claim admission and release hooks
      // always observe live resources, including during start rollback.
      this.#connection = connection
      this.#engine = connectionEngine(connection)
      bus = this.#openBus(connection)
      this.#bus = bus
      await this.#connectBus(bus)
      this.#client = createPipeClient({
        store: connection.store,
        workflows: this.#options.workflows,
        engine: this.#engine,
        hooks: this.hooks,
        logger: this.logger,
        onCanceled: run => this.#announceCancel(run),
      })
      worker = this.#createWorker(connection)
      this.#worker = worker
      await worker.start()
      if (hasSchedules) {
        // Isolate OpenWorkflow schedule metadata and trigger closures in `<namespace>:__schedules` so
        // cron ticks never wait behind queued user runs and never pollute the main OpenWorkflow workspace.
        scheduleConnection = await openScheduleBackend(this.#config, { logger: this.logger })
        this.#scheduleConnection = scheduleConnection
        await this.#reconcileSchedules(scheduleConnection.backend)
        scheduleWorker = this.#createScheduleWorker(scheduleConnection.backend)
        this.#scheduleWorker = scheduleWorker
        await scheduleWorker.start()
      }
      // The HTTP server binds last: it is the step most likely to fail (a taken port), and by then there
      // is a worker, a bus, and a connection to roll back.
      let api: PipeApi<TWorkflows> | null = null
      if (this.#options.http) {
        api = this.api(this.#options.http)
        await api.listen(this.#options.http)
        this.#api = api
      }
      this.#startMaintenance()
      this.#installSignalHandlers()
      this.#state = "running"
      this.logger.info("PipeServer started", {
        workflows: this.#options.workflows.map(workflow => workflow.id),
        database: connection.config.kind,
        concurrency: this.#workerOptions.concurrency,
        ...(api?.address ? { http: api.address.url } : {}),
      })
      await emitHook(this.hooks, this.logger, "server:ready")
      return this
    } catch (error) {
      // Atomic start: undo in reverse order with bounded worker drain so a failed start never hangs.
      this.#stopping = true
      this.#clearTimers()
      this.#removeSignalHandlers()
      for (const tracked of [...this.#apis]) {
        await this.#quietly("HTTP server close failed during rollback", () => tracked.close())
      }
      await this.#drainWorker(scheduleWorker)
      this.#aborts.abortAll("shutdown")
      await this.#drainWorker(worker)
      if (worker) {
        await this.#quietly("Context disposal failed during rollback", () =>
          this.#ctxLifecycle.close({ disposeStatic: false })
        )
      }
      await this.#quietly("Schedule backend close failed during rollback", () => scheduleConnection?.close())
      await this.#quietly("Control bus close failed during rollback", () => bus?.close())
      await this.#quietly("Connection close failed during rollback", () => connection?.close())
      this.#forgetResources()
      this.#state = "stopped"
      throw error
    }
  }

  async #stop(): Promise<void> {
    const connection = this.#connection
    const worker = this.#worker
    const scheduleWorker = this.#scheduleWorker
    const scheduleConnection = this.#scheduleConnection
    const bus = this.#bus
    const apis = [...this.#apis]
    if (!connection || (this.#state !== "running" && this.#state !== "stopping")) {
      this.#state = "stopped"
      return
    }
    this.#state = "stopping"
    this.#stopping = true
    this.#clearTimers()
    this.#removeSignalHandlers()
    // Stop taking requests on every API created from this server before draining workers or closing DB.
    for (const api of apis) {
      await this.#quietly("HTTP server close failed", () => api.close())
    }
    await emitHook(this.hooks, this.logger, "server:stopping")

    // Drain the schedule dispatcher before aborting active runs so no new cron ticks fire during teardown.
    await this.#drainWorker(scheduleWorker)

    // Steps see `shutdown` on their AbortSignal and yield; the run is parked and resumed later.
    const aborted = this.#aborts.abortAll("shutdown")
    this.logger.info("PipeServer stopping", { activeRuns: aborted })
    await this.#drainWorker(worker)
    await this.#quietly("Context disposal failed", () => this.#ctxLifecycle.close())

    await this.#quietly("Schedule backend close failed", () => scheduleConnection?.close())
    await this.#quietly("Control bus close failed", () => bus?.close())
    await this.#quietly("Connection close failed", () => connection.close())
    this.#forgetResources()

    this.#state = "stopped"
    await this.#quietly("Logger flush failed", () => flushLogger(this.logger))
    await emitHook(this.hooks, this.logger, "server:stopped")
  }

  /**
   * Forget a connection that is closing or closed. Until the next start hands out fresh ones, there is no
   * client, API, or worker to give anyone, and no lock this node still holds.
   */
  #forgetResources(): void {
    this.#apis.clear()
    this.#api = null
    this.#bus = null
    this.#scheduleWorker = null
    this.#scheduleConnection = null
    this.#worker = null
    this.#engine = null
    this.#client = null
    this.#connection = null
    this.#admission.clear()
  }

  /** Run `action`, logging a failure instead of throwing: shutdown must always reach its end. */
  async #quietly(message: string, action: () => Promise<void> | undefined): Promise<void> {
    try {
      await action()
    } catch (error) {
      this.logger.error(message, { error: getErrorMessage(error) })
    }
  }

  #warn(message: string, error: unknown, runId?: string): void {
    this.logger.warn(message, { ...(runId ? { runId } : {}), error: getErrorMessage(error) })
  }

  /** Wait for in-flight executions to end, giving up once `shutdownMs` has elapsed. */
  async #drainWorker(worker: Worker | null): Promise<void> {
    if (!worker) return
    const { shutdownMs } = this.#workerOptions
    let timer: NodeJS.Timeout | undefined
    const timeout = new Promise<"timeout">(resolve => {
      timer = setTimeout(() => resolve("timeout"), shutdownMs)
    })
    const drained = worker.stop().then(
      () => "drained" as const,
      error => {
        this.logger.error("Worker stop failed", { error: getErrorMessage(error) })
        return "failed" as const
      }
    )
    const outcome = await Promise.race([drained, timeout])
    if (timer) clearTimeout(timer)
    if (outcome === "timeout") {
      this.logger.error(
        `Worker did not drain within ${shutdownMs}ms. In-flight runs are left to their leases: another worker resumes them once theirs expires.`,
        { shutdownMs }
      )
    }
  }

  /** Wrap the engine backend so claims, heartbeats, and failures are routed through this server. */
  #createWorker(connection: PipeConnection): Worker {
    const guard: EngineGuard = {
      onClaimed: run => this.#admission.admit(connection, run),
      onLeaseExtended: runId => this.#admission.renew(connection, runId),
      onLeaseLost: runId => this.#admission.loseLease(runId),
      onRunFailed: (runId, error) => void this.#onEngineFailed(connection, runId, error),
    }
    const workflows = this.#options.workflows.map(workflow =>
      defineEngineWorkflow<RunInput, RunResult, RunInput>(
        // OpenWorkflow must never retry a run on its own: pipes owns retries, and a thrown driver error
        // is a bug or an outage that replaying user code would only make worse.
        { name: workflow.id, version: workflow.version, retryPolicy: SINGLE_ATTEMPT_POLICY },
        createRunDriver(workflow as unknown as AnyWorkflow, {
          store: connection.store,
          hooks: this.hooks,
          logger: this.logger,
          aborts: this.#aborts,
          ctx: this.#ctxLifecycle,
          stepTimeoutMs: this.#workerOptions.stepTimeoutMs,
          isShuttingDown: () => this.#stopping,
          onExecutionEnded: runId => this.#admission.release(runId),
        })
      )
    )
    // The worker erases the input and output types of the workflows it may run.
    return new Worker({
      backend: guardBackend(connection.backend, guard),
      workflows: workflows as unknown as EngineWorkflow<unknown, unknown, unknown>[],
      concurrency: this.#workerOptions.concurrency,
      leaseDurationMs: this.#workerOptions.leaseDurationMs,
      logger: toEngineLogger(this.logger),
    })
  }

  /**
   * Delete stale schedules in `<namespace>:__schedules` for workflows registered on this server so removed
   * or renamed schedules do not trigger infinite `MISSING_DEFINITION_RETRY_POLICY` retries in OpenWorkflow.
   * Schedules belonging to workflows not registered on this server are left untouched.
   */
  async #reconcileSchedules(scheduleBackend: Backend): Promise<void> {
    const registeredWorkflowIds = new Set(this.#options.workflows.map(workflow => workflow.id))
    const activeScheduleIds = new Set(
      this.#options.workflows.flatMap(workflow => workflow.schedules.map(entry => entry.id))
    )
    let after: string | undefined
    for (;;) {
      const page = await scheduleBackend.listWorkflowSchedules({
        limit: SCHEDULE_RECONCILE_PAGE_SIZE,
        ...(after !== undefined ? { after } : {}),
      })
      for (const existing of page.data) {
        if (registeredWorkflowIds.has(existing.workflowName) && !activeScheduleIds.has(existing.id)) {
          await scheduleBackend.deleteWorkflowSchedule({ workflowScheduleId: existing.id })
        }
      }
      if (!page.pagination.next) break
      after = page.pagination.next
    }
  }

  /**
   * Lightweight OpenWorkflow schedule dispatcher running on `<namespace>:__schedules`.
   * Each tick only calls `triggerScheduledRun()`, putting the real Pipes run at the front of the main queue.
   */
  #createScheduleWorker(scheduleBackend: Backend): Worker {
    type ScheduleTickInput = { readonly scheduleId: string }
    type ScheduleTickOutput = { readonly runId: string | null; readonly skipped?: boolean }

    // Register every workflow on this server (including 0-schedule workflows, which upsert nothing) so
    // any residual in-flight tick enqueued before a workflow dropped its schedules terminates cleanly.
    const scheduleWorkflows = this.#options.workflows.map(workflow => {
      const entriesById = new Map<string, WorkflowScheduleEntry>(
        workflow.schedules.map(entry => [entry.id, entry] as const)
      )
      return defineEngineWorkflow<ScheduleTickInput, ScheduleTickOutput, ScheduleTickInput>(
        {
          name: workflow.id,
          retryPolicy: SCHEDULE_TRIGGER_RETRY_POLICY,
          schedules: workflow.schedules.map(entry => ({
            id: entry.id,
            cron: entry.cron,
            timezone: entry.timezone,
            input: { scheduleId: entry.id },
          })),
        },
        async ({ input, step, run }) =>
          // Pass `SCHEDULE_TRIGGER_RETRY_POLICY` to `step.run` directly: OpenWorkflow enforces retries on
          // the step's retry policy when a step throws, ignoring the workflow-level policy once exhausted.
          step.run({ name: "trigger", retryPolicy: SCHEDULE_TRIGGER_RETRY_POLICY }, async () => {
            const entry = entriesById.get(input.scheduleId)
            if (!entry) {
              // During rolling deploys, an older pod may claim a tick for a newly added/renamed schedule;
              // only complete as skipped once the schedule row is actually gone from `workflow_schedules`.
              const persisted = await scheduleBackend.getWorkflowSchedule({ workflowScheduleId: input.scheduleId })
              if (persisted !== null) {
                throw new PipeError(
                  `Schedule "${input.scheduleId}" for workflow "${workflow.id}" is not registered on this node.`,
                  { code: "workflow_not_found" }
                )
              }
              this.logger.info("Skipping removed schedule tick", {
                workflowId: workflow.id,
                scheduleId: input.scheduleId,
              })
              return { runId: null, skipped: true }
            }
            const client = this.#client
            if (!client) {
              throw new PipeError("PipeServer client is unavailable during scheduled trigger.", {
                code: "server_not_started",
              })
            }
            try {
              const result = await triggerScheduledRun(client, {
                workflowId: workflow.id,
                entry,
                scheduleRunId: run.id,
              })
              return { runId: result.run.id }
            } catch (error) {
              if (error instanceof PipeError && error.code === "external_key_conflict") {
                const externalKey =
                  (error.details as { readonly externalKey?: unknown } | undefined)?.externalKey ?? entry.externalKey
                this.logger.info("Scheduled run skipped due to overlap conflict", {
                  workflowId: workflow.id,
                  scheduleId: entry.id,
                  externalKey,
                })
                return { runId: null, skipped: true }
              }
              this.logger.error("Scheduled workflow trigger failed", {
                workflowId: workflow.id,
                scheduleId: entry.id,
                error: getErrorMessage(error),
              })
              throw error
            }
          })
      )
    })

    return new Worker({
      backend: scheduleBackend,
      workflows: scheduleWorkflows as unknown as EngineWorkflow<unknown, unknown, unknown>[],
      concurrency: 1,
      leaseDurationMs: this.#workerOptions.leaseDurationMs,
      logger: toEngineLogger(this.logger),
    })
  }

  /**
   * The engine gave up on a run before the driver could record it (the driver itself threw, or the run
   * outlived the engine's step budget). Fail the projection to match, so no run is left non-terminal.
   */
  async #onEngineFailed(connection: PipeConnection, runId: string, error: SerializedError): Promise<void> {
    const failure: RunError = {
      code: engineErrorCode(error),
      message: error.message,
      stepId: null,
      retryable: false,
    }
    const failed = await connection.store.failRun(runId, failure, new Date().toISOString()).catch(storeError => {
      this.#warn("Engine failure reconciliation failed", storeError, runId)
      return false
    })
    if (!failed) return
    this.logger.error("Workflow engine failed a run", { runId, code: failure.code, message: failure.message })
    const record = await connection.store.getRun(runId).catch(() => null)
    if (record) await emitHook(this.hooks, this.logger, "workflow:fail", runEventOf(record))
  }

  /** A cancel just became durable: stop the step if it runs here, and tell every other node. */
  async #announceCancel(run: RunRecord): Promise<void> {
    this.#aborts.abort(run.id, "cancel")
    // A missed message is not fatal: every node also re-reads durable cancels on its fallback poll.
    await this.#bus?.publish({ type: "cancel", runId: run.id })
  }

  /** Abort a locally running execution after a remote cancel and emit `workflow:cancel` on this node. */
  async #handleRemoteCancel(runId: string, knownRecord?: RunRecord): Promise<void> {
    if (!this.#aborts.abort(runId, "cancel")) return
    const record =
      knownRecord ??
      (await this.#connection?.store.getRun(runId).catch(error => {
        this.#warn("Loading remotely canceled run failed", error, runId)
        return null
      }))
    if (record?.status === "canceled") {
      await emitHook(this.hooks, this.logger, "workflow:cancel", runEventOf(record))
    }
  }

  #openBus(connection: PipeConnection): ControlBus {
    const bus = openControlBus(connection, {
      onDisconnect: error => this.#warn("Control bus disconnected; cancels rely on the fallback poll", error),
      onReconnect: () => this.logger.info("Control bus reconnected"),
      onHandlerError: error => this.#warn("Control bus handler failed", error),
    })
    bus.subscribe(message => {
      if (message.type === "cancel") void this.#handleRemoteCancel(message.runId)
    })
    return bus
  }

  /** Open the `LISTEN` connection. A bus that cannot connect is logged, not fatal: cancels still arrive by polling. */
  async #connectBus(bus: ControlBus): Promise<void> {
    if (!(bus instanceof PostgresNotifyControlBus)) return
    await bus.start().catch(error => this.#warn("Control bus unavailable; cancels rely on the fallback poll", error))
  }

  #startMaintenance(): void {
    const every = (ms: number, task: () => Promise<void>): void => {
      const timer = setInterval(() => {
        // Not awaited, and it must not be what takes the process down: a rejection that escaped the
        // task's own handling is logged, like every other best-effort side effect here.
        void task().catch(error => this.#warn("Maintenance task failed", error))
      }, ms)
      // Maintenance must never be what keeps a process alive.
      timer.unref()
      this.#timers.push(timer)
    }
    every(this.#workerOptions.cancelCheckMs, () => this.#pollDurableCancels())
    every(SIGNAL_SWEEP_MS, () => this.#sweepBufferedSignals())
  }

  #clearTimers(): void {
    for (const timer of this.#timers) clearInterval(timer)
    this.#timers = []
  }

  /** The control bus is fast but best-effort; the durable status is the source of truth. */
  async #pollDurableCancels(): Promise<void> {
    const store = this.#connection?.store
    if (!store) return
    for (const runId of this.#aborts.activeRunIds()) {
      const record = await store.getRun(runId).catch(error => {
        this.#warn("Cancel fallback poll failed", error, runId)
        return null
      })
      if (record?.status === "canceled") await this.#handleRemoteCancel(runId, record)
    }
  }

  /**
   * A signal can be left buffered when its run parked a moment too late for the sender's wake-up. The
   * engine only delivers to runs that are already parked, so re-offer such signals until they land.
   */
  async #sweepBufferedSignals(): Promise<void> {
    const engine = this.#engine
    const store = this.#connection?.store
    // One sweep at a time: a slow database must not make them pile up.
    if (!engine || !store || this.#sweeping) return
    this.#sweeping = true
    try {
      await store.expireOverdueSignals().catch(error => {
        this.#warn("Overdue signal expiry failed", error)
        return 0
      })
      const signals = await store
        .listPendingSignals({ limit: SIGNAL_SWEEP_BATCH, minAgeMs: SIGNAL_SWEEP_MIN_AGE_MS })
        .catch(error => {
          this.#warn("Signal sweep failed", error)
          return []
        })
      for (const signal of signals) {
        await engine
          .sendSignal({
            signal: signalAddress(signal.runId, signal.signalName),
            data: signal,
            idempotencyKey: signal.id,
          })
          .catch(error => this.#warn("Signal re-delivery failed", error, signal.runId))
      }
    } finally {
      this.#sweeping = false
    }
  }

  #installSignalHandlers(): void {
    if (!this.#options.handleSignals) return
    const handler = (signal: NodeJS.Signals): void => {
      void this.stop()
        .catch(error => this.logger.error("Shutdown failed", { error: getErrorMessage(error) }))
        .then(() => {
          // Restore the default disposition, so the process ends exactly as it would have without a handler.
          this.#removeSignalHandlers()
          process.kill(process.pid, signal)
        })
    }
    this.#signalHandler = handler
    // `once`: a second signal during a slow shutdown falls through to the default and forces an exit.
    for (const name of SHUTDOWN_SIGNALS) process.once(name, handler)
  }

  #removeSignalHandlers(): void {
    const handler = this.#signalHandler
    if (!handler) return
    for (const name of SHUTDOWN_SIGNALS) process.removeListener(name, handler)
    this.#signalHandler = null
  }
}
