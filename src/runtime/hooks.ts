import type { LoggerClass } from "@we-are-singular/logger"
import { createHooks, type Hookable, type HookKeys } from "hookable"
import { getErrorMessage } from "../core/errors.js"
import type { RunRecord } from "./store.js"
import type { DurableStepOutcome, PipeRun, RunError, TransitionRecord, WaitInfo } from "../core/types.js"

/** Read-only view of a run handed to lifecycle hooks. Never mutate it; read a fresh `PipeRun` instead. */
export type RunEvent = Omit<
  PipeRun,
  "id" | "workflowVersion" | "createdAt" | "startedAt" | "updatedAt" | "finishedAt"
> & {
  readonly runId: string
}

/** View of a stored run for hooks fired outside the driver, such as a cancel or an engine-level failure. */
export function runEventOf(record: RunRecord): RunEvent {
  return {
    runId: record.id,
    workflowId: record.workflowId,
    externalKey: record.externalKey,
    retriedFromRunId: record.retriedFromRunId,
    scheduleId: record.scheduleId,
    stopAfter: record.stopAfter,
    status: record.status,
    currentStep: record.currentStep,
    state: record.state,
    input: record.input,
    output: record.output,
    waiting: record.waiting,
    error: record.error,
    metrics: record.metrics,
    totalTransitions: record.totalTransitions,
    stepVisits: record.stepVisits,
    transitionSeq: record.transitionSeq,
  }
}

/**
 * A transition about to be committed. Shaped like a `TransitionRecord` minus its database id, which is
 * assigned by the store after the hook has run, plus workflow routing metadata.
 */
export type TransitionEvent = Omit<TransitionRecord, "id"> & {
  readonly workflowId: string
  readonly externalKey: string | null
}

/** Identifies one step attempt. */
export interface StepEvent {
  readonly runId: string
  readonly workflowId: string
  readonly externalKey: string | null
  readonly stepId: string
  readonly stepKey: string
  readonly visit: number
  readonly attempt: number
  readonly infraAttempt: number
}

/** Payload emitted when a run parks on `waitFor(...)`. */
export interface WaitParkedEvent {
  readonly runId: string
  readonly workflowId: string
  readonly externalKey: string | null
  readonly waiting: WaitInfo
}

/** Payload emitted when a parked wait resolves with a signal. */
export interface WaitResolvedEvent {
  readonly runId: string
  readonly workflowId: string
  readonly externalKey: string | null
  readonly signal: string
  readonly data: unknown
}

/** Payload emitted when a parked wait times out. */
export interface WaitTimeoutEvent {
  readonly runId: string
  readonly workflowId: string
  readonly externalKey: string | null
  readonly signal: string
  readonly stepId: string
}

/**
 * Hook handlers may be synchronous or async; returning a promise is awaited before the run moves on.
 * Modeling sync and async signatures as a union of functions (rather than `() => void | Promise<void>`)
 * satisfies `hookable`'s `HookCallback`, avoids `no-misused-promises` on `async` handlers, and still
 * lets single-expression handlers like `event => log.push(event)` omit block braces.
 */
type HookHandler<TArgs extends readonly unknown[] = []> =
  | ((...args: TArgs) => void)
  | ((...args: TArgs) => Promise<void>)

/**
 * Typed lifecycle hooks. Registration is plain `hookable`: `server.hooks.hook("step:error", fn)`.
 *
 * Delivery is at-least-once: a hook fires on the node that does the work, after that work is committed,
 * so a crash between the two can replay it. Handlers that side-effect must therefore be idempotent.
 * A throwing handler is logged and never fails the run.
 */
export interface PipeHooks {
  "server:ready": HookHandler
  "server:stopping": HookHandler
  "server:stopped": HookHandler
  "workflow:start": HookHandler<[event: RunEvent]>
  "workflow:complete": HookHandler<[event: RunEvent]>
  "workflow:stop": HookHandler<[event: RunEvent]>
  "workflow:fail": HookHandler<[event: RunEvent]>
  "workflow:cancel": HookHandler<[event: RunEvent]>
  "step:before": HookHandler<[event: StepEvent]>
  "step:after": HookHandler<[event: StepEvent & { readonly outcome: DurableStepOutcome }]>
  "step:error": HookHandler<[event: StepEvent & { readonly error: RunError }]>
  "step:transition": HookHandler<[event: TransitionEvent]>
  "wait:parked": HookHandler<[event: WaitParkedEvent]>
  "wait:resolved": HookHandler<[event: WaitResolvedEvent]>
  "wait:timeout": HookHandler<[event: WaitTimeoutEvent]>
}

export type PipeHookName = HookKeys<PipeHooks>
export type PipeHookRegistry = Hookable<PipeHooks>

/** Canonical list of every lifecycle hook name emitted by `PipeServer` and `PipeClient`. */
export const PIPE_HOOK_NAMES = [
  "server:ready",
  "server:stopping",
  "server:stopped",
  "workflow:start",
  "workflow:complete",
  "workflow:stop",
  "workflow:fail",
  "workflow:cancel",
  "step:before",
  "step:after",
  "step:error",
  "step:transition",
  "wait:parked",
  "wait:resolved",
  "wait:timeout",
] as const satisfies readonly PipeHookName[]

/** Create the typed hook registry, optionally seeded with handlers. */
export function createPipeHooks(handlers?: Partial<PipeHooks>): PipeHookRegistry {
  const hooks = createHooks<PipeHooks>()
  if (handlers) hooks.addHooks(handlers)
  return hooks
}

/**
 * Call every handler registered for a hook, in registration order, isolating failures: a throwing
 * handler is logged as a warning, the remaining handlers still run, and the caller is never rejected.
 */
export async function emitHook<K extends PipeHookName>(
  hooks: PipeHookRegistry,
  logger: LoggerClass,
  name: K,
  ...args: Parameters<PipeHooks[K]>
): Promise<void> {
  await hooks.callHookWith(
    async (handlers, hookArgs, hookName) => {
      for (const handler of handlers) {
        try {
          await handler(...hookArgs)
        } catch (error) {
          logger.warn("Lifecycle hook failed", { hook: hookName, error: getErrorMessage(error) })
        }
      }
    },
    name,
    args
  )
}
