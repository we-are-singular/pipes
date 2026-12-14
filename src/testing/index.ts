import type { RegisteredAppCtx } from "../core/context.js"
import type { RunStatus } from "../core/types.js"
import type { AnyWorkflowDefinition } from "../core/workflow.js"
import type {
  PipeClient,
  RetryOptionsFor,
  RunForWorkflow,
  SignalOptionsFor,
  SignalPayloadFor,
  SignalReceipt,
  TriggerOptions,
  TriggerOptionsFor,
  WorkflowIdArg,
} from "../runtime/client.js"
import { PIPE_HOOK_NAMES, type PipeHookName, type PipeHooks, type PipeHookRegistry } from "../runtime/hooks.js"
import { resolveLogger, type PipeLogger } from "../runtime/logger.js"
import {
  PipeServer,
  type PipeServerBaseOptions,
  type PipeServerCtxRequirement,
  type PipeServerOptions,
} from "../runtime/server.js"

export type HookArgs<K extends PipeHookName> = Parameters<PipeHooks[K]>

/** One lifecycle hook delivery, as the server handed it to its handlers. */
export interface HookEvent<K extends PipeHookName = PipeHookName> {
  /** Position of this delivery among all hook deliveries, starting at 0. */
  readonly index: number
  readonly hook: K
  readonly args: HookArgs<K>
}

export interface WaitOptions {
  /** Give up after this long (default: `10_000`). */
  readonly timeoutMs?: number
}

export interface HookWaitOptions {
  /**
   * Only count deliveries recorded at or after this position in `events`. The default of `0` resolves at
   * once when the hook has already fired, which spares a test the race against the server.
   */
  readonly after?: number
  /** Give up after this long (default: `5_000`). */
  readonly timeoutMs?: number
}

export type TestServerOptions<
  TAppCtx extends object = RegisteredAppCtx,
  TWorkflows extends readonly AnyWorkflowDefinition<TAppCtx>[] = readonly AnyWorkflowDefinition<TAppCtx>[],
> = Omit<PipeServerBaseOptions<TAppCtx, TWorkflows>, "database" | "handleSignals" | "hooks" | "logger"> & {
  /**
   * `":memory:"` (the default) starts every test from nothing. Pass a file path to keep the data across a
   * `stop()` and a restart, for example to test recovery.
   */
  readonly database?: string
  /** Silent unless you ask otherwise. */
  readonly logger?: PipeLogger
} & PipeServerCtxRequirement<NoInfer<TAppCtx>>

/** What `trigger` takes besides the state, which it takes on its own. */
export type TestTriggerOptions<TStepId extends string = string> = Omit<TriggerOptions<unknown, TStepId>, "state">

type TestTriggerStateFor<
  // oxlint-disable-next-line typescript/no-explicit-any
  TWorkflows extends readonly AnyWorkflowDefinition<any>[],
  TId extends WorkflowIdArg<TWorkflows>,
> = TriggerOptionsFor<TWorkflows, TId>["state"]

type TestTriggerOptionsFor<
  // oxlint-disable-next-line typescript/no-explicit-any
  TWorkflows extends readonly AnyWorkflowDefinition<any>[],
  TId extends WorkflowIdArg<TWorkflows>,
> = Omit<TriggerOptionsFor<TWorkflows, TId>, "state">

/** How a waiting test is answered: with the delivery it waited for, or with why it never came. */
type WaiterOutcome = { readonly event: HookEvent } | { readonly error: Error }

interface HookWaiter {
  readonly name: PipeHookName
  readonly after: number
  settle(outcome: WaiterOutcome): void
  readonly timer: NodeJS.Timeout
}

const DEFAULT_RUN_TIMEOUT_MS = 10_000
const DEFAULT_HOOK_TIMEOUT_MS = 5_000
const RUN_POLL_MS = 25

/**
 * A `PipeServer` on an in-memory database, with the waiting a test would otherwise hand-roll: poll a run
 * until it is in the wanted state, await a lifecycle hook, and read back what the hooks were handed.
 * Started by `createTestServer`.
 *
 * Waiting is done by polling on real timers, so do not use fake timers in a test that waits.
 */
class TestPipeServer<
  TAppCtx extends object = RegisteredAppCtx,
  const TWorkflows extends readonly AnyWorkflowDefinition<TAppCtx>[] = readonly AnyWorkflowDefinition<TAppCtx>[],
> {
  readonly server: PipeServer<TAppCtx, TWorkflows>
  readonly #log: HookEvent[] = []
  readonly #waiters = new Set<HookWaiter>()

  constructor(server: PipeServer<TAppCtx, TWorkflows>) {
    this.server = server
    // One handler per hook records the delivery, then tells any test waiting for it. The registry is
    // read through a looser type: every hook gets the same recorder, whatever its payload.
    const hooks = server.hooks as unknown as {
      hook(name: PipeHookName, handler: (...args: never[]) => void): () => void
    }
    for (const name of PIPE_HOOK_NAMES) {
      hooks.hook(name, (...args) => this.#deliver(name, args as HookArgs<typeof name>))
    }
  }

  /** This server's client. */
  get client(): PipeClient<TWorkflows> {
    return this.server.client
  }

  /** The server's own registry, for registering handlers that do more than record. */
  get hooks(): PipeHookRegistry {
    return this.server.hooks
  }

  /** Every lifecycle hook delivered so far, in the order it was delivered. */
  get events(): readonly HookEvent[] {
    return this.#log
  }

  /** Start a run and resolve with it in its pending state. */
  async trigger<TId extends WorkflowIdArg<TWorkflows>>(
    workflowId: TId,
    state: TestTriggerStateFor<TWorkflows, TId>,
    options?: TestTriggerOptionsFor<TWorkflows, TId>
  ): Promise<RunForWorkflow<TWorkflows, TId>> {
    const triggerOpts = { state, ...options } as TriggerOptionsFor<TWorkflows, TId>
    return (await this.client.trigger(workflowId, triggerOpts)).run
  }

  /** Send a signal, exactly as `PipeClient.signal` does. */
  signal<const TSignal extends string = string>(
    runId: string,
    name: TSignal,
    data?: SignalPayloadFor<TWorkflows, NoInfer<TSignal>>,
    options?: SignalOptionsFor<TWorkflows>
  ): Promise<SignalReceipt> {
    return this.client.signal(runId, name, data, options)
  }

  /** Cancel a run, exactly as `PipeClient.cancel` does. */
  cancel(runId: string): Promise<RunForWorkflow<TWorkflows, WorkflowIdArg<TWorkflows>>> {
    return this.client.cancel(runId)
  }

  /** Retry a failed or canceled run, exactly as `PipeClient.retry` does. */
  retry(
    runId: string,
    options?: RetryOptionsFor<TWorkflows>
  ): Promise<RunForWorkflow<TWorkflows, WorkflowIdArg<TWorkflows>>> {
    return this.client.retry(runId, options)
  }

  /** Resolve with the run as soon as it reaches `target` status or satisfies `target(run)`. */
  waitFor<TId extends WorkflowIdArg<TWorkflows> = WorkflowIdArg<TWorkflows>>(
    runId: string,
    target: RunStatus | ((run: RunForWorkflow<TWorkflows, TId>) => boolean),
    options: WaitOptions = {}
  ): Promise<RunForWorkflow<TWorkflows, TId>> {
    const until = typeof target === "string" ? (run: RunForWorkflow<TWorkflows, TId>) => run.status === target : target
    return this.client.waitForRun<TId>(runId, {
      until,
      timeoutMs: options.timeoutMs ?? DEFAULT_RUN_TIMEOUT_MS,
      pollIntervalMs: RUN_POLL_MS,
    })
  }

  /** Resolve once the run is `completed`, `failed`, or `canceled`, with its final state. */
  waitForEnd<TId extends WorkflowIdArg<TWorkflows> = WorkflowIdArg<TWorkflows>>(
    runId: string,
    options?: WaitOptions
  ): Promise<RunForWorkflow<TWorkflows, TId>> {
    return this.client.waitForRun<TId>(runId, {
      timeoutMs: options?.timeoutMs ?? DEFAULT_RUN_TIMEOUT_MS,
      pollIntervalMs: RUN_POLL_MS,
    })
  }

  /** Every delivery of one hook so far, oldest first. */
  hooksOf<K extends PipeHookName>(name: K): readonly HookEvent<K>[] {
    return this.#log.filter((event): event is HookEvent<K> => event.hook === name)
  }

  /**
   * Resolve with the first delivery of `name` recorded at or after `after`. A hook that has already fired
   * resolves at once; otherwise the promise settles when the server next delivers it.
   */
  waitForHook<K extends PipeHookName>(name: K, options: HookWaitOptions = {}): Promise<HookEvent<K>> {
    const timeoutMs = options.timeoutMs ?? DEFAULT_HOOK_TIMEOUT_MS
    const after = options.after ?? 0
    const fired = this.hooksOf(name).find(event => event.index >= after)
    if (fired) return Promise.resolve(fired)
    return new Promise<HookEvent<K>>((resolve, reject) => {
      const waiter: HookWaiter = {
        name,
        after,
        settle: outcome => {
          if ("error" in outcome) reject(outcome.error)
          else resolve(outcome.event as HookEvent<K>)
        },
        timer: setTimeout(
          () =>
            this.#settle(waiter, {
              error: new Error(`Hook "${name}" was not delivered within ${timeoutMs}ms.`),
            }),
          timeoutMs
        ),
      }
      this.#waiters.add(waiter)
    })
  }

  /** Stop the server. Waits still outstanding are rejected, so no test hangs on a server that is gone. */
  async stop(): Promise<void> {
    await this.server.stop()
    for (const waiter of [...this.#waiters]) {
      this.#settle(waiter, {
        error: new Error(`Test server stopped before hook "${waiter.name}" was delivered.`),
      })
    }
  }

  #settle(waiter: HookWaiter, outcome: WaiterOutcome): void {
    if (!this.#waiters.delete(waiter)) return
    clearTimeout(waiter.timer)
    waiter.settle(outcome)
  }

  #deliver<K extends PipeHookName>(name: K, args: HookArgs<K>): void {
    const event: HookEvent<K> = { index: this.#log.length, hook: name, args }
    this.#log.push(event)
    for (const waiter of [...this.#waiters]) {
      if (waiter.name === name && waiter.after <= event.index) this.#settle(waiter, { event })
    }
  }
}

export type { TestPipeServer }

/**
 * Start a `TestPipeServer`: a `PipeServer` on an in-memory database, with waiting helpers for tests.
 * Resolves once its worker is polling.
 */
export async function createTestServer<
  TAppCtx extends object = RegisteredAppCtx,
  const TWorkflows extends readonly AnyWorkflowDefinition<TAppCtx>[] = readonly AnyWorkflowDefinition<TAppCtx>[],
>(options: TestServerOptions<TAppCtx, TWorkflows>): Promise<TestPipeServer<TAppCtx, TWorkflows>> {
  const { database = ":memory:", logger, ...rest } = options
  const serverOptions = {
    ...rest,
    database: { sqlite: database },
    logger: resolveLogger(logger ?? { level: "silent" }),
  } as unknown as PipeServerOptions<TAppCtx, TWorkflows>
  const test = new TestPipeServer<TAppCtx, TWorkflows>(new PipeServer<TAppCtx, TWorkflows>(serverOptions))
  // Recording is attached before the server starts, so `server:ready` is in `events` like every other
  // delivery.
  await test.server.start()
  return test
}
