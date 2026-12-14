import type { StandardSchemaV1 } from "@standard-schema/spec"
import type { LoggerClass } from "@we-are-singular/logger"
import type { Draft } from "immer"
import type { RegisteredAppCtx } from "./context.js"
import type { BrandedPipeDirective, ExtractDirectiveGoto, StepDirective, StepHelpers } from "./directives.js"
import { PipeError } from "./errors.js"
import type { DeepReadonly, ExhaustedPolicy, SignalSchemas, StatePatch, StepMetrics, StepRetryPolicy } from "./types.js"

/** Default uncaught-error retry policy: 1 attempt total (no silent double-billing on LLM steps). */
export const DEFAULT_STEP_RETRY_POLICY: Readonly<Required<StepRetryPolicy>> = {
  maximumAttempts: 1,
  initialIntervalMs: 1_000,
  backoffCoefficient: 2,
  maximumIntervalMs: 60_000,
}

/** Type-only phantom key carrying literal `goto` targets captured across a step definition. */
export const PIPE_STEP_GOTO_BRAND = Symbol.for("pipes/step-goto")
/** Type-only phantom key carrying concrete step-scoped `signals` maps captured on a step definition. */
export const PIPE_STEP_SIGNALS_BRAND = Symbol.for("pipes/step-signals")

/** Per-step execution context exposed to `step.run()`. */
export interface StepRunContext<
  TState extends object = Record<string, unknown>,
  TAppCtx = RegisteredAppCtx,
  TStepId extends string = string,
  TCurrentStepId extends string = TStepId,
> extends StepHelpers<TState, TStepId> {
  readonly runId: string
  readonly workflowId: string
  readonly externalKey: string | null
  readonly stepId: TCurrentStepId
  /** Deeply readonly, Immer-frozen workflow state. */
  readonly state: DeepReadonly<TState>
  /** Dynamic per-step context resolved by `PipeServer`'s `ctx` definition. */
  readonly ctx: TAppCtx
  /** Scoped `@we-are-singular/logger` child bound with `{ workflowId, stepId, runId, attempt, visit }`. */
  readonly logger: LoggerClass
  /** 1-based semantic retry attempt within the current visit. */
  readonly attempt: number
  /** 1-based infrastructure retry attempt for this step execution. */
  readonly infraAttempt: number
  /** 1-based total visits to this step across this run. */
  readonly visit: number
  /** Signal payload delivered to wake this step from `waitFor(...)`, cleared on subsequent hops. */
  readonly signalData: unknown
  /** Signal name that woke this step from `waitFor(...)`, or `null`. */
  readonly signalName: string | null
  /** Signal name whose `waitFor(...)` timed out before this step entered or resumed, or `null`. */
  readonly timedOutSignal: string | null
  /** Standard Web `AbortSignal` fired on timeout, cancel, shutdown, or lease loss. */
  readonly signal: AbortSignal
  /** Record or merge step telemetry (additive counters, spans, metadata). */
  recordMetrics(metrics: StepMetrics): void
}

/** Per-step evaluation context exposed to `step.decide()`, carrying typed `output` from `run()`. */
export interface StepDecideContext<
  TState extends object = Record<string, unknown>,
  TAppCtx = RegisteredAppCtx,
  TOutput = unknown,
  TStepId extends string = string,
  TCurrentStepId extends string = TStepId,
> extends StepRunContext<TState, TAppCtx, TStepId, TCurrentStepId> {
  readonly output: TOutput
}

/** Common configuration fields shared across all step overloads. */
export interface StepBaseConfig<
  TStepId extends string = string,
  TSignals extends SignalSchemas | undefined = SignalSchemas | undefined,
> {
  readonly label?: string
  readonly meta?: Readonly<Record<string, unknown>>
  /** Max total semantic attempts per step visit, including the initial run (default: workflow default or 3). */
  readonly maxAttempts?: number
  /** Max total visits to this step across one run (default: workflow default or 5). */
  readonly maxVisits?: number
  /** Escalation policy when `maxAttempts` or `maxVisits` is exceeded (`maxTransitions` is always a hard fail cap). */
  readonly onExhausted?: ExhaustedPolicy<TStepId>
  /** Uncaught-error retry policy (defaults to `{ maximumAttempts: 1 }`). */
  readonly retryPolicy?: StepRetryPolicy
  /** Optional per-step execution timeout in milliseconds. */
  readonly timeoutMs?: number
  /**
   * Step-scoped signal payload schemas keyed by signal name. Overrides workflow-level `signals[name]`
   * for waits parked on this step so any worker node validates deterministically on resume.
   */
  readonly signals?: TSignals
}

export type StepGotoUnion<TRunResult, TDecideResult, TExhaustedGoto extends string> =
  | ExtractDirectiveGoto<Awaited<TRunResult>>
  | ExtractDirectiveGoto<Awaited<TDecideResult>>
  | TExhaustedGoto

export interface SchemaDecidedStepConfig<
  TState extends object,
  TAppCtx,
  TStepId extends string,
  TOutputSchema extends StandardSchemaV1,
  TRunResult =
    | Promise<StandardSchemaV1.InferInput<TOutputSchema> | StepDirective<TState, TStepId>>
    | StandardSchemaV1.InferInput<TOutputSchema>
    | StepDirective<TState, TStepId>,
  TDecideResult = Promise<StepDirective<TState, TStepId>> | StepDirective<TState, TStepId>,
  TExhaustedGoto extends TStepId = TStepId,
  TCurrentStepId extends string = TStepId,
  TSignals extends SignalSchemas | undefined = SignalSchemas | undefined,
> extends StepBaseConfig<TExhaustedGoto, TSignals> {
  readonly output: TOutputSchema
  readonly run: (args: StepRunContext<TState, TAppCtx, TStepId, TCurrentStepId>) => TRunResult
  readonly decide: (
    args: StepDecideContext<TState, TAppCtx, StandardSchemaV1.InferOutput<TOutputSchema>, TStepId, TCurrentStepId>
  ) => TDecideResult
}

export interface DecidedStepConfig<
  TState extends object,
  TAppCtx,
  TStepId extends string,
  TRunResult,
  TDecideResult = Promise<StepDirective<TState, TStepId>> | StepDirective<TState, TStepId>,
  TExhaustedGoto extends TStepId = TStepId,
  TCurrentStepId extends string = TStepId,
  TSignals extends SignalSchemas | undefined = SignalSchemas | undefined,
> extends StepBaseConfig<TExhaustedGoto, TSignals> {
  readonly output?: undefined
  readonly run: (args: StepRunContext<TState, TAppCtx, TStepId, TCurrentStepId>) => TRunResult
  readonly decide: (
    args: StepDecideContext<
      TState,
      TAppCtx,
      Exclude<Awaited<NoInfer<TRunResult>>, BrandedPipeDirective>,
      TStepId,
      TCurrentStepId
    >
  ) => TDecideResult
}

export interface DirectStepConfig<
  TState extends object,
  TAppCtx,
  TStepId extends string,
  TRunResult =
    | Promise<StepDirective<TState, TStepId> | StatePatch<TState> | void>
    | StepDirective<TState, TStepId>
    | StatePatch<TState>
    | void,
  TExhaustedGoto extends TStepId = TStepId,
  TCurrentStepId extends string = TStepId,
  TSignals extends SignalSchemas | undefined = SignalSchemas | undefined,
> extends StepBaseConfig<TExhaustedGoto, TSignals> {
  readonly output?: undefined
  readonly decide?: undefined
  readonly run: (
    args: StepRunContext<TState, TAppCtx, TStepId, TCurrentStepId>
  ) => TRunResult | ((draft: Draft<TState>) => void | TState) | Promise<(draft: Draft<TState>) => void | TState>
}

/** Normalized runtime representation of a declared workflow step. */
export interface StepDefinition<
  TState extends object = Record<string, unknown>,
  TAppCtx = RegisteredAppCtx,
  TStepId extends string = string,
  TOutput = unknown,
  TId extends TStepId = TStepId,
  TGoto extends string = string,
  TSignals extends SignalSchemas | undefined = SignalSchemas | undefined,
> extends StepBaseConfig<TStepId, TSignals> {
  readonly [PIPE_STEP_GOTO_BRAND]?: readonly [TGoto]
  readonly [PIPE_STEP_SIGNALS_BRAND]?: readonly [TSignals]
  readonly id: TId
  readonly output?: StandardSchemaV1<unknown, TOutput>
  run(args: StepRunContext<TState, TAppCtx, TStepId>): unknown
  decide?(
    args: StepDecideContext<TState, TAppCtx, TOutput, TStepId>
  ): Promise<StepDirective<TState, TStepId>> | StepDirective<TState, TStepId>
}

/** Bound step builder produced by `defineStep<TState>()` (or `defineStep<TState, TAppCtx>()`). */
export interface BoundStateStep<TState extends object = Record<string, unknown>, TAppCtx = RegisteredAppCtx> {
  <
    const TId extends string,
    TOutputSchema extends StandardSchemaV1,
    TRunResult extends
      | Promise<StandardSchemaV1.InferInput<TOutputSchema> | StepDirective<TState, string>>
      | StandardSchemaV1.InferInput<TOutputSchema>
      | StepDirective<TState, string>,
    TDecideResult extends Promise<StepDirective<TState, string>> | StepDirective<TState, string>,
    const TExhaustedGoto extends string = never,
    TSignals extends SignalSchemas | undefined = undefined,
  >(
    config: { readonly id: TId; readonly state?: undefined } & SchemaDecidedStepConfig<
      TState,
      TAppCtx,
      string,
      TOutputSchema,
      TRunResult,
      TDecideResult,
      TExhaustedGoto,
      TId,
      TSignals
    >
  ): StepDefinition<
    TState,
    TAppCtx,
    string,
    StandardSchemaV1.InferOutput<TOutputSchema>,
    TId,
    NoInfer<StepGotoUnion<TRunResult, TDecideResult, TExhaustedGoto>>,
    TSignals
  >

  <
    const TId extends string,
    TRunResult,
    TDecideResult extends Promise<StepDirective<TState, string>> | StepDirective<TState, string>,
    const TExhaustedGoto extends string = never,
    TSignals extends SignalSchemas | undefined = undefined,
  >(
    config: { readonly id: TId; readonly state?: undefined } & DecidedStepConfig<
      TState,
      TAppCtx,
      string,
      TRunResult,
      TDecideResult,
      TExhaustedGoto,
      TId,
      TSignals
    >
  ): StepDefinition<
    TState,
    TAppCtx,
    string,
    Exclude<Awaited<TRunResult>, BrandedPipeDirective>,
    TId,
    NoInfer<StepGotoUnion<TRunResult, TDecideResult, TExhaustedGoto>>,
    TSignals
  >

  <
    const TId extends string,
    TRunResult extends
      | Promise<StepDirective<TState, string> | StatePatch<TState> | void>
      | StepDirective<TState, string>
      | StatePatch<TState>
      | void = void,
    const TExhaustedGoto extends string = never,
    TSignals extends SignalSchemas | undefined = undefined,
  >(
    config: { readonly id: TId; readonly state?: undefined } & DirectStepConfig<
      TState,
      TAppCtx,
      string,
      TRunResult,
      TExhaustedGoto,
      TId,
      TSignals
    >
  ): StepDefinition<
    TState,
    TAppCtx,
    string,
    void,
    TId,
    NoInfer<StepGotoUnion<TRunResult, never, TExhaustedGoto>>,
    TSignals
  >
}

/** Valid identifier pattern shared by workflow IDs and step IDs. */
export const ID_RE = /^[a-z0-9][a-z0-9._-]{0,119}$/i

function defError(message: string): PipeError {
  return new PipeError(message, { code: "definition_error" })
}

/** Validate that declarative signal schema keys are non-empty and carry no leading or trailing whitespace. */
export function validateSignalSchemas(signals: SignalSchemas | undefined, owner: string): void {
  if (signals === undefined) return
  for (const signalName of Object.keys(signals)) {
    const trimmed = signalName.trim()
    if (!trimmed) {
      throw defError(`${owner} signals map contains an empty signal name.`)
    }
    if (trimmed !== signalName) {
      throw defError(`${owner} signals map key "${signalName}" must not have leading or trailing whitespace.`)
    }
  }
}

/** Trim `onExhausted.waitFor` so stored escalation policies match normalized runtime signal names. */
export function normalizeExhaustedPolicy<TStepId extends string>(
  policy: ExhaustedPolicy<TStepId> | undefined
): ExhaustedPolicy<TStepId> | undefined {
  if (!policy || typeof policy !== "object" || !("waitFor" in policy)) return policy
  return { ...policy, waitFor: policy.waitFor.trim() }
}

/** Assert that a step configuration satisfies static invariants. */
export function validateStepConfig(id: string, config: StepBaseConfig<string> & { readonly run?: unknown }): void {
  if (!id || !ID_RE.test(id)) throw defError(`Invalid step id "${id}".`)
  if (typeof config.run !== "function") throw defError(`Step "${id}" must define a run() function.`)
  if (config.maxAttempts !== undefined && (!Number.isInteger(config.maxAttempts) || config.maxAttempts < 1)) {
    throw defError(`Step "${id}" maxAttempts must be a positive integer.`)
  }
  if (config.maxVisits !== undefined && (!Number.isInteger(config.maxVisits) || config.maxVisits < 1)) {
    throw defError(`Step "${id}" maxVisits must be a positive integer.`)
  }
  if (config.timeoutMs !== undefined && (!Number.isFinite(config.timeoutMs) || config.timeoutMs <= 0)) {
    throw defError(`Step "${id}" timeoutMs must be a positive finite number.`)
  }
  if (config.retryPolicy !== undefined) {
    const { maximumAttempts, initialIntervalMs, backoffCoefficient, maximumIntervalMs } = config.retryPolicy
    if (!Number.isInteger(maximumAttempts) || maximumAttempts < 1) {
      throw defError(`Step "${id}" retryPolicy.maximumAttempts must be a positive integer.`)
    }
    if (initialIntervalMs !== undefined && (!Number.isFinite(initialIntervalMs) || initialIntervalMs <= 0)) {
      throw defError(`Step "${id}" retryPolicy.initialIntervalMs must be a positive finite number.`)
    }
    if (backoffCoefficient !== undefined && (!Number.isFinite(backoffCoefficient) || backoffCoefficient <= 0)) {
      throw defError(`Step "${id}" retryPolicy.backoffCoefficient must be a positive finite number.`)
    }
    if (maximumIntervalMs !== undefined && (!Number.isFinite(maximumIntervalMs) || maximumIntervalMs <= 0)) {
      throw defError(`Step "${id}" retryPolicy.maximumIntervalMs must be a positive finite number.`)
    }
  }
  if (
    config.onExhausted &&
    typeof config.onExhausted === "object" &&
    "waitFor" in config.onExhausted &&
    !config.onExhausted.waitFor.trim()
  ) {
    throw defError(`Step "${id}" onExhausted.waitFor signal name must be non-empty.`)
  }
  validateSignalSchemas(config.signals, `Step "${id}"`)
}

/** Validate and normalize a raw step configuration into a `StepDefinition`. */
export function createStepDefinition(
  raw: StepDefinition<object, unknown, string, unknown, string, string>
): StepDefinition<object, unknown, string, unknown, string, string> {
  if (typeof raw !== "object" || raw === null) {
    throw defError("Step configuration must be an object.")
  }
  validateStepConfig(raw.id, raw)
  return {
    ...raw,
    ...(raw.onExhausted !== undefined ? { onExhausted: normalizeExhaustedPolicy(raw.onExhausted) } : {}),
  }
}

/**
 * Define a workflow step in one of three forms:
 * 1. `const step = defineStep<TicketState>()` (0-arg generic binder for multi-file steps)
 * 2. `defineStep({ id, state: TicketStateSchema, ... })` (1-arg with Standard Schema)
 * 3. `defineStep({ id, run: ... })` (1-arg stateless step)
 */
export function defineStep<
  TState extends object = Record<string, unknown>,
  TAppCtx = RegisteredAppCtx,
>(): BoundStateStep<TState, TAppCtx>
export function defineStep<
  TStateSchema extends StandardSchemaV1<unknown, object>,
  const TId extends string,
  TOutputSchema extends StandardSchemaV1,
  TRunResult extends
    | Promise<
        StandardSchemaV1.InferInput<TOutputSchema> | StepDirective<StandardSchemaV1.InferOutput<TStateSchema>, string>
      >
    | StandardSchemaV1.InferInput<TOutputSchema>
    | StepDirective<StandardSchemaV1.InferOutput<TStateSchema>, string>,
  TDecideResult extends
    | Promise<StepDirective<StandardSchemaV1.InferOutput<TStateSchema>, string>>
    | StepDirective<StandardSchemaV1.InferOutput<TStateSchema>, string>,
  const TExhaustedGoto extends string = never,
  TSignals extends SignalSchemas | undefined = undefined,
>(
  config: { readonly id: TId; readonly state: TStateSchema } & SchemaDecidedStepConfig<
    StandardSchemaV1.InferOutput<TStateSchema>,
    RegisteredAppCtx,
    string,
    TOutputSchema,
    TRunResult,
    TDecideResult,
    TExhaustedGoto,
    TId,
    TSignals
  >
): StepDefinition<
  StandardSchemaV1.InferOutput<TStateSchema>,
  RegisteredAppCtx,
  string,
  StandardSchemaV1.InferOutput<TOutputSchema>,
  TId,
  NoInfer<StepGotoUnion<TRunResult, TDecideResult, TExhaustedGoto>>,
  TSignals
>
export function defineStep<
  TStateSchema extends StandardSchemaV1<unknown, object>,
  const TId extends string,
  TRunResult,
  TDecideResult extends
    | Promise<StepDirective<StandardSchemaV1.InferOutput<TStateSchema>, string>>
    | StepDirective<StandardSchemaV1.InferOutput<TStateSchema>, string>,
  const TExhaustedGoto extends string = never,
  TSignals extends SignalSchemas | undefined = undefined,
>(
  config: { readonly id: TId; readonly state: TStateSchema } & DecidedStepConfig<
    StandardSchemaV1.InferOutput<TStateSchema>,
    RegisteredAppCtx,
    string,
    TRunResult,
    TDecideResult,
    TExhaustedGoto,
    TId,
    TSignals
  >
): StepDefinition<
  StandardSchemaV1.InferOutput<TStateSchema>,
  RegisteredAppCtx,
  string,
  Exclude<Awaited<TRunResult>, BrandedPipeDirective>,
  TId,
  NoInfer<StepGotoUnion<TRunResult, TDecideResult, TExhaustedGoto>>,
  TSignals
>
export function defineStep<
  TStateSchema extends StandardSchemaV1<unknown, object>,
  const TId extends string,
  TRunResult extends
    | Promise<
        | StepDirective<StandardSchemaV1.InferOutput<TStateSchema>, string>
        | StatePatch<StandardSchemaV1.InferOutput<TStateSchema>>
        | void
      >
    | StepDirective<StandardSchemaV1.InferOutput<TStateSchema>, string>
    | StatePatch<StandardSchemaV1.InferOutput<TStateSchema>>
    | void = void,
  const TExhaustedGoto extends string = never,
  TSignals extends SignalSchemas | undefined = undefined,
>(
  config: { readonly id: TId; readonly state: TStateSchema } & DirectStepConfig<
    StandardSchemaV1.InferOutput<TStateSchema>,
    RegisteredAppCtx,
    string,
    TRunResult,
    TExhaustedGoto,
    TId,
    TSignals
  >
): StepDefinition<
  StandardSchemaV1.InferOutput<TStateSchema>,
  RegisteredAppCtx,
  string,
  void,
  TId,
  NoInfer<StepGotoUnion<TRunResult, never, TExhaustedGoto>>,
  TSignals
>
export function defineStep<
  const TId extends string,
  TOutputSchema extends StandardSchemaV1,
  TRunResult extends
    | Promise<StandardSchemaV1.InferInput<TOutputSchema> | StepDirective<Record<string, unknown>, string>>
    | StandardSchemaV1.InferInput<TOutputSchema>
    | StepDirective<Record<string, unknown>, string>,
  TDecideResult extends
    | Promise<StepDirective<Record<string, unknown>, string>>
    | StepDirective<Record<string, unknown>, string>,
  const TExhaustedGoto extends string = never,
  TSignals extends SignalSchemas | undefined = undefined,
>(
  config: { readonly id: TId; readonly state?: undefined } & SchemaDecidedStepConfig<
    Record<string, unknown>,
    RegisteredAppCtx,
    string,
    TOutputSchema,
    TRunResult,
    TDecideResult,
    TExhaustedGoto,
    TId,
    TSignals
  >
): StepDefinition<
  Record<string, unknown>,
  RegisteredAppCtx,
  string,
  StandardSchemaV1.InferOutput<TOutputSchema>,
  TId,
  NoInfer<StepGotoUnion<TRunResult, TDecideResult, TExhaustedGoto>>,
  TSignals
>
export function defineStep<
  const TId extends string,
  TRunResult,
  TDecideResult extends
    | Promise<StepDirective<Record<string, unknown>, string>>
    | StepDirective<Record<string, unknown>, string>,
  const TExhaustedGoto extends string = never,
  TSignals extends SignalSchemas | undefined = undefined,
>(
  config: { readonly id: TId; readonly state?: undefined } & DecidedStepConfig<
    Record<string, unknown>,
    RegisteredAppCtx,
    string,
    TRunResult,
    TDecideResult,
    TExhaustedGoto,
    TId,
    TSignals
  >
): StepDefinition<
  Record<string, unknown>,
  RegisteredAppCtx,
  string,
  Exclude<Awaited<TRunResult>, BrandedPipeDirective>,
  TId,
  NoInfer<StepGotoUnion<TRunResult, TDecideResult, TExhaustedGoto>>,
  TSignals
>
export function defineStep<
  const TId extends string,
  TRunResult extends
    | Promise<StepDirective<Record<string, unknown>, string> | StatePatch<Record<string, unknown>> | void>
    | StepDirective<Record<string, unknown>, string>
    | StatePatch<Record<string, unknown>>
    | void = void,
  const TExhaustedGoto extends string = never,
  TSignals extends SignalSchemas | undefined = undefined,
>(
  config: { readonly id: TId; readonly state?: undefined } & DirectStepConfig<
    Record<string, unknown>,
    RegisteredAppCtx,
    string,
    TRunResult,
    TExhaustedGoto,
    TId,
    TSignals
  >
): StepDefinition<
  Record<string, unknown>,
  RegisteredAppCtx,
  string,
  void,
  TId,
  NoInfer<StepGotoUnion<TRunResult, never, TExhaustedGoto>>,
  TSignals
>
export function defineStep(
  ...args: readonly [StepDefinition<object, unknown, string, unknown, string, string>?]
): unknown {
  if (args.length === 0) {
    return (config: StepDefinition<object, unknown, string, unknown, string, string>) => createStepDefinition(config)
  }
  return createStepDefinition(args[0]!)
}
