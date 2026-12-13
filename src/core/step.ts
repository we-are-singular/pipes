import type { StandardSchemaV1 } from "@standard-schema/spec"
import type { LoggerClass } from "@we-are-singular/logger"
import type { BrandedPipeDirective, StepDirective, StepHelpers } from "./directives.js"
import { PipeError } from "./errors.js"
import type { DeepReadonly, ExhaustedPolicy, SignalSchemas, StatePatch, StepMetrics, StepRetryPolicy } from "./types.js"

/** Default uncaught-error retry policy: 1 attempt total (no silent double-billing on LLM steps). */
export const DEFAULT_STEP_RETRY_POLICY: Readonly<Required<StepRetryPolicy>> = {
  maximumAttempts: 1,
  initialIntervalMs: 1_000,
  backoffCoefficient: 2,
  maximumIntervalMs: 60_000,
}

/** Per-step execution context exposed to `step.run()`. */
export interface StepRunContext<
  TState extends Record<string, unknown>,
  TAppCtx,
  TStepId extends string,
> extends StepHelpers<TState, TStepId> {
  readonly runId: string
  readonly workflowId: string
  readonly externalKey: string | null
  readonly stepId: TStepId
  /** Deeply readonly, Immer-frozen workflow state. */
  readonly state: DeepReadonly<TState>
  /** Dynamic per-step context returned by `PipeServer`'s `ctx()` factory. */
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
  TState extends Record<string, unknown>,
  TAppCtx,
  TOutput,
  TStepId extends string,
> extends StepRunContext<TState, TAppCtx, TStepId> {
  readonly output: TOutput
}

/** Common configuration fields shared across all step overloads. */
export interface StepBaseConfig<TStepId extends string> {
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
  readonly signals?: SignalSchemas
}

export interface SchemaDecidedStepConfig<
  TState extends Record<string, unknown>,
  TAppCtx,
  TStepId extends string,
  TOutputSchema extends StandardSchemaV1,
> extends StepBaseConfig<TStepId> {
  readonly output: TOutputSchema
  readonly run: (
    args: StepRunContext<TState, TAppCtx, TStepId>
  ) =>
    | Promise<StandardSchemaV1.InferInput<TOutputSchema> | StepDirective<TState, TStepId>>
    | StandardSchemaV1.InferInput<TOutputSchema>
    | StepDirective<TState, TStepId>
  readonly decide: (
    args: StepDecideContext<TState, TAppCtx, StandardSchemaV1.InferOutput<TOutputSchema>, TStepId>
  ) => Promise<StepDirective<TState, TStepId>> | StepDirective<TState, TStepId>
}

export interface DecidedStepConfig<
  TState extends Record<string, unknown>,
  TAppCtx,
  TStepId extends string,
  TRunResult,
> extends StepBaseConfig<TStepId> {
  readonly output?: undefined
  readonly run: (args: StepRunContext<TState, TAppCtx, TStepId>) => TRunResult
  readonly decide: (
    args: StepDecideContext<TState, TAppCtx, Exclude<Awaited<NoInfer<TRunResult>>, BrandedPipeDirective>, TStepId>
  ) => Promise<StepDirective<TState, TStepId>> | StepDirective<TState, TStepId>
}

export interface DirectStepConfig<
  TState extends Record<string, unknown>,
  TAppCtx,
  TStepId extends string,
> extends StepBaseConfig<TStepId> {
  readonly output?: undefined
  readonly decide?: undefined
  readonly run: (
    args: StepRunContext<TState, TAppCtx, TStepId>
  ) =>
    | Promise<StepDirective<TState, TStepId> | StatePatch<TState> | void>
    | StepDirective<TState, TStepId>
    | StatePatch<TState>
    | void
}

/** Normalized runtime representation of a declared workflow step. */
export interface StepDefinition<
  TState extends Record<string, unknown> = Record<string, unknown>,
  TAppCtx = unknown,
  TStepId extends string = string,
  TOutput = unknown,
  TId extends TStepId = TStepId,
> extends StepBaseConfig<TStepId> {
  readonly id: TId
  readonly output?: StandardSchemaV1<unknown, TOutput>
  run(args: StepRunContext<TState, TAppCtx, TStepId>): unknown
  decide?(
    args: StepDecideContext<TState, TAppCtx, TOutput, TStepId>
  ): Promise<StepDirective<TState, TStepId>> | StepDirective<TState, TStepId>
}

/** Shared callable interface for `defineStep` bound to a fixed `TAppCtx`. */
export interface BoundDefineStep<TAppCtx> {
  <
    TStateSchema extends StandardSchemaV1<unknown, Record<string, unknown>>,
    const TId extends string = string,
    TOutputSchema extends StandardSchemaV1 = never,
  >(
    config: { readonly id: TId; readonly state: TStateSchema } & SchemaDecidedStepConfig<
      StandardSchemaV1.InferOutput<TStateSchema>,
      TAppCtx,
      string,
      TOutputSchema
    >
  ): StepDefinition<
    StandardSchemaV1.InferOutput<TStateSchema>,
    TAppCtx,
    string,
    StandardSchemaV1.InferOutput<TOutputSchema>,
    TId
  >
  <
    TStateSchema extends StandardSchemaV1<unknown, Record<string, unknown>>,
    const TId extends string = string,
    TRunResult = unknown,
  >(
    config: { readonly id: TId; readonly state: TStateSchema } & DecidedStepConfig<
      StandardSchemaV1.InferOutput<TStateSchema>,
      TAppCtx,
      string,
      TRunResult
    >
  ): StepDefinition<
    StandardSchemaV1.InferOutput<TStateSchema>,
    TAppCtx,
    string,
    Exclude<Awaited<TRunResult>, BrandedPipeDirective>,
    TId
  >
  <TStateSchema extends StandardSchemaV1<unknown, Record<string, unknown>>, const TId extends string = string>(
    config: { readonly id: TId; readonly state: TStateSchema } & DirectStepConfig<
      StandardSchemaV1.InferOutput<TStateSchema>,
      TAppCtx,
      string
    >
  ): StepDefinition<StandardSchemaV1.InferOutput<TStateSchema>, TAppCtx, string, void, TId>
  <
    TState extends Record<string, unknown> = Record<string, unknown>,
    const TId extends string = string,
    TOutputSchema extends StandardSchemaV1 = StandardSchemaV1,
  >(
    config: { readonly id: TId; readonly state?: undefined } & SchemaDecidedStepConfig<
      TState,
      TAppCtx,
      string,
      TOutputSchema
    >
  ): StepDefinition<TState, TAppCtx, string, StandardSchemaV1.InferOutput<TOutputSchema>, TId>
  <
    TState extends Record<string, unknown> = Record<string, unknown>,
    const TId extends string = string,
    TRunResult = unknown,
  >(
    config: { readonly id: TId; readonly state?: undefined } & DecidedStepConfig<TState, TAppCtx, string, TRunResult>
  ): StepDefinition<TState, TAppCtx, string, Exclude<Awaited<TRunResult>, BrandedPipeDirective>, TId>
  <TState extends Record<string, unknown> = Record<string, unknown>, const TId extends string = string>(
    config: { readonly id: TId; readonly state?: undefined } & DirectStepConfig<TState, TAppCtx, string>
  ): StepDefinition<TState, TAppCtx, string, void, TId>
}

const STEP_ID_RE = /^[a-z0-9][a-z0-9._-]{0,119}$/i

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
  if (!id || !STEP_ID_RE.test(id)) throw defError(`Invalid step id "${id}".`)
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

/**
 * Define a standalone step for single-file workflows. Pass `state: StateSchema` to infer `state`
 * and patches without angle brackets; prefer `workflow.step(...)` for typed `goto()` step IDs.
 */
export const defineStep: BoundDefineStep<Record<string, never>> = ((
  config: StepDefinition<Record<string, unknown>, unknown, string, unknown, string>
): StepDefinition<Record<string, unknown>, unknown, string, unknown, string> => {
  validateStepConfig(config.id, config)
  return {
    ...config,
    ...(config.onExhausted !== undefined ? { onExhausted: normalizeExhaustedPolicy(config.onExhausted) } : {}),
  }
}) as BoundDefineStep<Record<string, never>>
