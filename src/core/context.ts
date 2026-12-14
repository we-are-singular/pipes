import type { LoggerClass } from "@we-are-singular/logger"
import { PipeError } from "./errors.js"

/** Cross-bundle brand identifying a `PipeContextDefinition` produced by `defineContext()`. */
export const PIPE_CONTEXT_BRAND = Symbol.for("pipes/context")

/**
 * Augment via `declare module "@we-are-singular/pipes" { interface PipeRegister { ctx: InferContext<typeof ctx>; meta?: WorkflowMeta; stepMeta?: StepMeta } }`
 * so `defineStep`, `defineWorkflow`, `PipeServer`, and `PipeClient` infer application context and
 * metadata shapes project-wide without repeating generics.
 */
// oxlint-disable-next-line typescript/no-empty-interface
export interface PipeRegister {}

/**
 * Project-wide application context resolved from `PipeRegister`, defaulting to the `Record<string, never>`
 * context-free sentinel (distinct from `{}` so `PipeServer` can tell context-free workflows from typed ones).
 */
export type RegisteredAppCtx = PipeRegister extends { readonly ctx: infer TCtx extends object }
  ? TCtx
  : Record<string, never>

/** Project-wide workflow metadata resolved from `PipeRegister`, defaulting to `Readonly<Record<string, unknown>>`. */
export type RegisteredWorkflowMeta = PipeRegister extends { readonly meta?: infer TMeta }
  ? "meta" extends keyof PipeRegister
    ? Exclude<TMeta, undefined> extends object
      ? Exclude<TMeta, undefined>
      : Readonly<Record<string, unknown>>
    : Readonly<Record<string, unknown>>
  : Readonly<Record<string, unknown>>

/** Project-wide step metadata resolved from `PipeRegister`, defaulting to `Readonly<Record<string, unknown>>`. */
export type RegisteredStepMeta = PipeRegister extends { readonly stepMeta?: infer TStepMeta }
  ? "stepMeta" extends keyof PipeRegister
    ? Exclude<TStepMeta, undefined> extends object
      ? Exclude<TStepMeta, undefined>
      : Readonly<Record<string, unknown>>
    : Readonly<Record<string, unknown>>
  : Readonly<Record<string, unknown>>

export interface PipeCtxInfo {
  readonly runId: string
  readonly workflowId: string
  readonly stepId: string
  readonly externalKey: string | null
  /** Aborted on cancel, step timeout, shutdown, or a lost lease. */
  readonly signal: AbortSignal
  /** Step-scoped child logger bound with the workflow, step, and run identifiers (or `server.logger` in outer two-tier setup). */
  readonly logger: LoggerClass
}

type MaybePromise<T> = T | Promise<T>
type MaybeDisposable<T extends object> = T & { readonly [Symbol.asyncDispose]?: () => PromiseLike<void> | void }

/**
 * Non-function, non-thenable context object shape (excludes callables, construct-only class constructors,
 * and promises so runtime `typeof === "function"` dispatch and async factory overloads stay unambiguous).
 */
type StaticContextObject<T extends object> = T extends
  | ((...args: never[]) => unknown)
  | (abstract new (...args: never[]) => unknown)
  | PromiseLike<unknown>
  ? never
  : T

/**
 * Builds the per-step application context. Return a resource with `[Symbol.asyncDispose]` to have it
 * released after the step, whether the step succeeded or threw. If the factory itself throws, it owns
 * cleaning up any resources it already acquired.
 */
export type PipeCtxFactory<TAppCtx extends object = RegisteredAppCtx> = (
  info: PipeCtxInfo
) =>
  | (MaybeDisposable<TAppCtx> & StaticContextObject<TAppCtx>)
  | Promise<MaybeDisposable<TAppCtx> & StaticContextObject<TAppCtx>>

export type PipeContextInput<TAppCtx extends object> =
  | (MaybeDisposable<TAppCtx> & StaticContextObject<TAppCtx>)
  | ((
      info: PipeCtxInfo
    ) => MaybePromise<
      | (MaybeDisposable<TAppCtx> & StaticContextObject<TAppCtx>)
      | ((info: PipeCtxInfo) => MaybePromise<MaybeDisposable<TAppCtx> & StaticContextObject<TAppCtx>>)
    >)

export interface PipeContextDefinition<TAppCtx extends object = Record<string, never>> {
  readonly [PIPE_CONTEXT_BRAND]: true
  readonly resolve: PipeContextInput<TAppCtx>
}

export type InferContext<T> =
  T extends PipeContextDefinition<infer TCtx>
    ? TCtx
    : T extends (info: PipeCtxInfo) => infer R
      ? Awaited<R> extends (info: PipeCtxInfo) => infer TInner
        ? Awaited<TInner>
        : Awaited<R>
      : Awaited<T>

/** Type guard recognizing branded `PipeContextDefinition` objects created by `defineContext()`. */
export function isPipeContextDefinition(value: unknown): value is PipeContextDefinition<object> {
  return (
    typeof value === "object" && value !== null && Reflect.get(value, PIPE_CONTEXT_BRAND) === true && "resolve" in value
  )
}

/**
 * Define an application context for `PipeServer` in any of three lifecycle shapes:
 * 1. Static object (`defineContext({ db })`): shared across steps; top-level `[Symbol.asyncDispose]` runs once on `server.stop()`.
 * 2. Per-step factory (`defineContext(({ signal, logger }) => ({ ... }))`): runs per step attempt; top-level `[Symbol.asyncDispose]` runs in per-step `finally`.
 * 3. Two-tier memoized closure (`defineContext(async () => { ...; return ({ signal, logger }) => ({ ... }) })`): outer setup runs once per `PipeServer` start/stop cycle under a singleflight lock; inner closure runs per step attempt.
 */
export function defineContext<TAppCtx extends object>(
  factory: (
    info: PipeCtxInfo
  ) => MaybePromise<
    (info: PipeCtxInfo) => MaybePromise<MaybeDisposable<TAppCtx> & StaticContextObject<NoInfer<TAppCtx>>>
  >
): PipeContextDefinition<TAppCtx>
export function defineContext<TAppCtx extends object>(
  factory: (info: PipeCtxInfo) => Promise<MaybeDisposable<TAppCtx> & StaticContextObject<NoInfer<TAppCtx>>>
): PipeContextDefinition<TAppCtx>
export function defineContext<TAppCtx extends object>(
  factory: (info: PipeCtxInfo) => MaybeDisposable<TAppCtx> & StaticContextObject<NoInfer<TAppCtx>>
): PipeContextDefinition<TAppCtx>
export function defineContext<TAppCtx extends object>(
  input: MaybeDisposable<TAppCtx> & StaticContextObject<NoInfer<TAppCtx>>
): PipeContextDefinition<TAppCtx>
export function defineContext<TAppCtx extends object>(input: PipeContextInput<TAppCtx>): PipeContextDefinition<TAppCtx>
export function defineContext<TAppCtx extends object>(
  input: PipeContextInput<TAppCtx>
): PipeContextDefinition<TAppCtx> {
  if ((typeof input !== "object" || input === null) && typeof input !== "function") {
    throw new PipeError("defineContext() requires a context object or factory function.", {
      code: "definition_error",
    })
  }
  return {
    [PIPE_CONTEXT_BRAND]: true,
    resolve: input,
  }
}
