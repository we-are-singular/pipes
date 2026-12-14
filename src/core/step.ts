import type { StandardSchemaV1 } from "@standard-schema/spec"
import type { LoggerClass } from "@we-are-singular/logger"
import type { RegisteredAppCtx, RegisteredStepMeta } from "./context.js"
import type {
  CanDirectiveDone,
  CanDirectiveNext,
  ExtractDirectiveGoto,
  ExtractDirectiveGotoInputs,
  NextDirective,
  StepDirective,
  StepHelpers,
} from "./directives.js"
import { PipeError } from "./errors.js"
import type {
  DeepReadonly,
  ExhaustedPolicy,
  PIPE_STEP_INPUT_BRAND,
  PIPE_STEP_OUTPUT_BRAND,
  PIPE_STEP_RAW_INPUT_BRAND,
  SignalSchemas,
  StepHistory,
  StepMetrics,
  StepRef,
  StepRetryPolicy,
} from "./types.js"

/** Default uncaught-error retry policy: 1 attempt total (no silent double-billing on LLM steps). */
export const DEFAULT_STEP_RETRY_POLICY: Readonly<Required<StepRetryPolicy>> = {
  maximumAttempts: 1,
  initialIntervalMs: 1_000,
  backoffCoefficient: 2,
  maximumIntervalMs: 60_000,
}

/** Type-only contravariant phantom key carrying a step's required state slice. */
export const PIPE_STEP_STATE_BRAND = Symbol.for("pipes/step-state")
/** Type-only contravariant phantom key carrying a step's required application context. */
export const PIPE_STEP_CTX_BRAND = Symbol.for("pipes/step-ctx")
/** Type-only phantom key carrying literal `goto` targets captured across a step definition. */
export const PIPE_STEP_GOTO_BRAND = Symbol.for("pipes/step-goto")
/** Type-only phantom key carrying explicit `[target, input]` pairs captured on `goto(target, { input })`. */
export const PIPE_STEP_GOTO_INPUTS_BRAND = Symbol.for("pipes/step-goto-inputs")
/** Type-only phantom key indicating whether the step can advance linearly via `next()`. */
export const PIPE_STEP_CAN_NEXT_BRAND = Symbol.for("pipes/step-can-next")
/** Type-only phantom key indicating whether the step can complete the workflow early via `done()`. */
export const PIPE_STEP_CAN_DONE_BRAND = Symbol.for("pipes/step-can-done")
/** Type-only phantom key carrying concrete step-scoped `signals` maps captured on a step definition. */
export const PIPE_STEP_SIGNALS_BRAND = Symbol.for("pipes/step-signals")

/** Extract `InferInput` from an optional Standard Schema, defaulting to `void`. */
export type InferStepSchemaInput<TSchema extends StandardSchemaV1 | undefined> = TSchema extends StandardSchemaV1
  ? StandardSchemaV1.InferInput<TSchema>
  : void

/** Extract `InferOutput` from an optional Standard Schema, defaulting to `void`. */
export type InferStepSchemaOutput<TSchema extends StandardSchemaV1 | undefined> = TSchema extends StandardSchemaV1
  ? StandardSchemaV1.InferOutput<TSchema>
  : void

/** Per-step execution context exposed to `step.run()` — read-only `state`, typed `input`, zero directives. */
export interface StepRunContext<
  TState extends object = Record<string, unknown>,
  TAppCtx = RegisteredAppCtx,
  TInput = void,
  TCurrentStepId extends string = string,
  TSteps extends readonly StepRef[] = readonly StepRef[],
> {
  /** Validated input payload for this step (or `undefined` when no `input` schema is declared). */
  readonly input: TInput
  /** Deeply readonly, Immer-frozen workflow state (or required slice). */
  readonly state: DeepReadonly<TState>
  /** Dynamic per-step context resolved by `PipeServer`'s `ctx` definition. */
  readonly ctx: TAppCtx
  /** Minimal 2-method read-only execution ledger (`history.last`, `history.all`). */
  readonly history: StepHistory<TSteps>
  readonly runId: string
  readonly workflowId: string
  readonly externalKey: string | null
  readonly stepId: TCurrentStepId
  /** 1-based semantic retry attempt within the current visit. */
  readonly attempt: number
  /** 1-based infrastructure retry attempt for this step execution. */
  readonly infraAttempt: number
  /** 1-based total visits to this step across this run. */
  readonly visit: number
  /** Standard Web `AbortSignal` fired on timeout, cancel, shutdown, or lease loss. */
  readonly signal: AbortSignal
  /** Scoped `@we-are-singular/logger` child bound with `{ workflowId, stepId, runId, attempt, visit }`. */
  readonly logger: LoggerClass
  /** Record or merge step telemetry (additive counters, spans, metadata). */
  recordMetrics(metrics: StepMetrics): void
}

/** Filters out `undefined` and wide `Record<string, StandardSchemaV1>` index signatures, keeping concrete signal maps. */
export type ConcreteSignalMap<T> =
  T extends Readonly<Record<string, StandardSchemaV1>> ? (string extends keyof T ? never : T) : never

/** Merges workflow-level and step-level declarative signal schemas, with step schemas overriding workflow schemas. */
export type MergedSignalSchemas<
  TWorkflowSignals extends SignalSchemas | undefined,
  TStepSignals extends SignalSchemas | undefined,
> = [ConcreteSignalMap<TWorkflowSignals>] extends [never]
  ? [ConcreteSignalMap<TStepSignals>] extends [never]
    ? undefined
    : ConcreteSignalMap<TStepSignals>
  : [ConcreteSignalMap<TStepSignals>] extends [never]
    ? ConcreteSignalMap<TWorkflowSignals>
    : {
        readonly [
          K in keyof ConcreteSignalMap<TWorkflowSignals> | keyof ConcreteSignalMap<TStepSignals>
        ]: K extends keyof ConcreteSignalMap<TStepSignals>
          ? ConcreteSignalMap<TStepSignals>[K]
          : K extends keyof ConcreteSignalMap<TWorkflowSignals>
            ? ConcreteSignalMap<TWorkflowSignals>[K]
            : never
      }

type SignalMapKeys<T> = [ConcreteSignalMap<T>] extends [never] ? never : keyof ConcreteSignalMap<T> & string

/**
 * Discriminated `signalName` / `signalData` fields for `StepPipeContext`.
 * Narrows `signalData` automatically when concrete `signals` schemas are declared; otherwise falls back to `unknown`.
 */
export type StepPipeSignalFields<TSignals extends SignalSchemas | undefined = undefined> = [
  SignalMapKeys<TSignals>,
] extends [never]
  ? {
      /** Signal name that woke this step from `waitFor(...)`, or `undefined`. */
      readonly signalName: string | undefined
      /** Signal payload delivered to wake this step from `waitFor(...)`, cleared on subsequent hops. */
      readonly signalData: unknown
    }
  :
      | {
          /** Signal name that woke this step from `waitFor(...)`, or `undefined`. */
          readonly signalName: undefined
          /** Signal payload delivered to wake this step from `waitFor(...)`, cleared on subsequent hops. */
          readonly signalData: undefined
        }
      | {
          [K in SignalMapKeys<TSignals>]: {
            /** Signal name that woke this step from `waitFor(...)`, or `undefined`. */
            readonly signalName: K
            /** Signal payload delivered to wake this step from `waitFor(...)`, cleared on subsequent hops. */
            readonly signalData: StandardSchemaV1.InferOutput<ConcreteSignalMap<TSignals>[K]>
          }
        }[SignalMapKeys<TSignals>]

interface StepPipeContextBase<
  TState extends object = Record<string, unknown>,
  TAppCtx = RegisteredAppCtx,
  TInput = void,
  TOutput = void,
  TStepId extends string = string,
  TCurrentStepId extends string = TStepId,
  TSteps extends readonly StepRef[] = readonly StepRef[],
  TRetryInput = TInput,
>
  extends StepRunContext<TState, TAppCtx, TInput, TCurrentStepId, TSteps>, StepHelpers<TState, TStepId, TRetryInput> {
  /** Validated output returned by `step.run()` (or `undefined` when `run` is omitted). */
  readonly output: TOutput
  /** Signal name whose `waitFor(...)` timed out before this step resumed, or `undefined`. */
  readonly timedOutSignal: string | undefined
}

/** Per-step routing and state-mutation context exposed to `step.pipe()`. */
export type StepPipeContext<
  TState extends object = Record<string, unknown>,
  TAppCtx = RegisteredAppCtx,
  TInput = void,
  TOutput = void,
  TStepId extends string = string,
  TCurrentStepId extends string = TStepId,
  TSteps extends readonly StepRef[] = readonly StepRef[],
  TRetryInput = TInput,
  TSignals extends SignalSchemas | undefined = undefined,
> = StepPipeContextBase<TState, TAppCtx, TInput, TOutput, TStepId, TCurrentStepId, TSteps, TRetryInput> &
  StepPipeSignalFields<TSignals>

/** Common configuration fields shared across all step overloads. */
export interface StepBaseConfig<
  TStepId extends string = string,
  TSignals extends SignalSchemas | undefined = SignalSchemas | undefined,
> {
  readonly label?: string
  readonly meta?: RegisteredStepMeta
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

export type StepGotoUnion<TPipeResult, TExhaustedGoto extends string> =
  | ExtractDirectiveGoto<Awaited<TPipeResult>>
  | TExhaustedGoto

/** Step configuration with an explicit `output` Standard Schema, `run()`, and optional `pipe()`. */
export interface SchemaRunStepConfig<
  TState extends object,
  TAppCtx,
  TStepId extends string,
  TInputSchema extends StandardSchemaV1 | undefined,
  TOutputSchema extends StandardSchemaV1,
  TPipeResult = Promise<StepDirective<TState, TStepId>> | StepDirective<TState, TStepId>,
  TExhaustedGoto extends TStepId = TStepId,
  TCurrentStepId extends string = TStepId,
  TSignals extends SignalSchemas | undefined = SignalSchemas | undefined,
  TPipeSignals extends SignalSchemas | undefined = TSignals,
> extends StepBaseConfig<TExhaustedGoto, TSignals> {
  readonly input?: TInputSchema
  readonly output: TOutputSchema
  readonly run: (
    args: StepRunContext<TState, TAppCtx, InferStepSchemaOutput<TInputSchema>, TCurrentStepId>
  ) => StandardSchemaV1.InferInput<TOutputSchema> | Promise<StandardSchemaV1.InferInput<TOutputSchema>>
  readonly pipe?: (
    args: StepPipeContext<
      TState,
      TAppCtx,
      InferStepSchemaOutput<TInputSchema>,
      StandardSchemaV1.InferOutput<TOutputSchema>,
      TStepId,
      TCurrentStepId,
      readonly StepRef[],
      InferStepSchemaInput<TInputSchema>,
      NoInfer<TPipeSignals>
    >
  ) => TPipeResult
}

/** Step configuration with `run()` (inferred or `void` output) and optional `pipe()`. */
export interface RunStepConfig<
  TState extends object,
  TAppCtx,
  TStepId extends string,
  TInputSchema extends StandardSchemaV1 | undefined,
  TRunResult,
  TPipeResult = Promise<StepDirective<TState, TStepId>> | StepDirective<TState, TStepId>,
  TExhaustedGoto extends TStepId = TStepId,
  TCurrentStepId extends string = TStepId,
  TSignals extends SignalSchemas | undefined = SignalSchemas | undefined,
  TPipeSignals extends SignalSchemas | undefined = TSignals,
> extends StepBaseConfig<TExhaustedGoto, TSignals> {
  readonly input?: TInputSchema
  readonly output?: undefined
  readonly run: (
    args: StepRunContext<TState, TAppCtx, InferStepSchemaOutput<TInputSchema>, TCurrentStepId>
  ) => TRunResult
  readonly pipe?: (
    args: StepPipeContext<
      TState,
      TAppCtx,
      InferStepSchemaOutput<TInputSchema>,
      Awaited<NoInfer<TRunResult>>,
      TStepId,
      TCurrentStepId,
      readonly StepRef[],
      InferStepSchemaInput<TInputSchema>,
      NoInfer<TPipeSignals>
    >
  ) => TPipeResult
}

/** Pure routing or wait step configuration with `pipe()` only (`run` omitted; `output` is `void`). */
export interface PipeOnlyStepConfig<
  TState extends object,
  TAppCtx,
  TStepId extends string,
  TInputSchema extends StandardSchemaV1 | undefined,
  TPipeResult = Promise<StepDirective<TState, TStepId>> | StepDirective<TState, TStepId>,
  TExhaustedGoto extends TStepId = TStepId,
  TCurrentStepId extends string = TStepId,
  TSignals extends SignalSchemas | undefined = SignalSchemas | undefined,
  TPipeSignals extends SignalSchemas | undefined = TSignals,
> extends StepBaseConfig<TExhaustedGoto, TSignals> {
  readonly input?: TInputSchema
  readonly output?: undefined
  readonly run?: undefined
  readonly pipe: (
    args: StepPipeContext<
      TState,
      TAppCtx,
      InferStepSchemaOutput<TInputSchema>,
      void,
      TStepId,
      TCurrentStepId,
      readonly StepRef[],
      InferStepSchemaInput<TInputSchema>,
      NoInfer<TPipeSignals>
    >
  ) => TPipeResult
}

/** Normalized runtime representation of a declared workflow step. */
export interface StepDefinition<
  TState extends object = Record<string, unknown>,
  TAppCtx = RegisteredAppCtx,
  TStepId extends string = string,
  TInputOut = unknown,
  TOutput = unknown,
  TId extends TStepId = TStepId,
  TGoto extends string = string,
  TSignals extends SignalSchemas | undefined = SignalSchemas | undefined,
  TInputIn = TInputOut,
  TGotoInputs = unknown,
  TCanNext extends boolean = boolean,
  TCanDone extends boolean = boolean,
>
  extends StepBaseConfig<TStepId, TSignals>, StepRef<TId, TInputOut, TOutput> {
  readonly [PIPE_STEP_STATE_BRAND]?: (state: TState) => void
  readonly [PIPE_STEP_CTX_BRAND]?: (ctx: TAppCtx) => void
  readonly [PIPE_STEP_INPUT_BRAND]?: readonly [TInputOut]
  readonly [PIPE_STEP_RAW_INPUT_BRAND]?: readonly [TInputIn]
  readonly [PIPE_STEP_OUTPUT_BRAND]?: readonly [TOutput]
  readonly [PIPE_STEP_GOTO_BRAND]?: readonly [TGoto]
  readonly [PIPE_STEP_GOTO_INPUTS_BRAND]?: readonly [TGotoInputs]
  readonly [PIPE_STEP_CAN_NEXT_BRAND]?: readonly [TCanNext]
  readonly [PIPE_STEP_CAN_DONE_BRAND]?: readonly [TCanDone]
  readonly [PIPE_STEP_SIGNALS_BRAND]?: readonly [TSignals]
  readonly id: TId
  readonly input?: StandardSchemaV1<TInputIn, TInputOut>
  readonly output?: StandardSchemaV1<unknown, TOutput>
  run?(args: StepRunContext<TState, TAppCtx, TInputOut, TId>): unknown
  pipe?(
    args: StepPipeContext<TState, TAppCtx, TInputOut, TOutput, TStepId, TId, readonly StepRef[], TInputIn>
  ): Promise<StepDirective<TState, TStepId>> | StepDirective<TState, TStepId>
}

/** Structural supertype for any normalized `StepDefinition` (used across workflow composition and runtime execution). */
// oxlint-disable-next-line typescript/no-explicit-any
export type AnyStepDefinition<TAppCtx = any, TStepId extends string = string> = StepDefinition<
  // oxlint-disable-next-line typescript/no-explicit-any
  any,
  TAppCtx,
  TStepId,
  // oxlint-disable-next-line typescript/no-explicit-any
  any,
  // oxlint-disable-next-line typescript/no-explicit-any
  any,
  TStepId,
  string,
  SignalSchemas | undefined,
  // oxlint-disable-next-line typescript/no-explicit-any
  any,
  // oxlint-disable-next-line typescript/no-explicit-any
  any,
  boolean,
  boolean
>

/** Bound step builder produced by `defineStep<TStepState>()` (or `defineStep<TStepState, TAppCtx>()`). */
export interface BoundStateStep<TState extends object = Record<string, unknown>, TAppCtx = RegisteredAppCtx> {
  <
    const TId extends string,
    TOutputSchema extends StandardSchemaV1,
    TInputSchema extends StandardSchemaV1 | undefined = undefined,
    TPipeResult extends Promise<StepDirective<TState, string>> | StepDirective<TState, string> = NextDirective<TState>,
    const TExhaustedGoto extends string = never,
    TSignals extends SignalSchemas | undefined = undefined,
  >(
    config: { readonly id: TId; readonly state?: undefined } & SchemaRunStepConfig<
      TState,
      TAppCtx,
      string,
      TInputSchema,
      TOutputSchema,
      TPipeResult,
      TExhaustedGoto,
      TId,
      TSignals
    >
  ): StepDefinition<
    TState,
    TAppCtx,
    string,
    InferStepSchemaOutput<TInputSchema>,
    StandardSchemaV1.InferOutput<TOutputSchema>,
    TId,
    NoInfer<StepGotoUnion<TPipeResult, TExhaustedGoto>>,
    TSignals,
    InferStepSchemaInput<TInputSchema>,
    NoInfer<ExtractDirectiveGotoInputs<Awaited<TPipeResult>>>,
    NoInfer<CanDirectiveNext<Awaited<TPipeResult>>>,
    NoInfer<CanDirectiveDone<Awaited<TPipeResult>>>
  >

  <
    const TId extends string,
    TRunResult,
    TInputSchema extends StandardSchemaV1 | undefined = undefined,
    TPipeResult extends Promise<StepDirective<TState, string>> | StepDirective<TState, string> = NextDirective<TState>,
    const TExhaustedGoto extends string = never,
    TSignals extends SignalSchemas | undefined = undefined,
  >(
    config: { readonly id: TId; readonly state?: undefined } & RunStepConfig<
      TState,
      TAppCtx,
      string,
      TInputSchema,
      TRunResult,
      TPipeResult,
      TExhaustedGoto,
      TId,
      TSignals
    >
  ): StepDefinition<
    TState,
    TAppCtx,
    string,
    InferStepSchemaOutput<TInputSchema>,
    Awaited<TRunResult>,
    TId,
    NoInfer<StepGotoUnion<TPipeResult, TExhaustedGoto>>,
    TSignals,
    InferStepSchemaInput<TInputSchema>,
    NoInfer<ExtractDirectiveGotoInputs<Awaited<TPipeResult>>>,
    NoInfer<CanDirectiveNext<Awaited<TPipeResult>>>,
    NoInfer<CanDirectiveDone<Awaited<TPipeResult>>>
  >

  <
    const TId extends string,
    TPipeResult extends Promise<StepDirective<TState, string>> | StepDirective<TState, string>,
    TInputSchema extends StandardSchemaV1 | undefined = undefined,
    const TExhaustedGoto extends string = never,
    TSignals extends SignalSchemas | undefined = undefined,
  >(
    config: { readonly id: TId; readonly state?: undefined } & PipeOnlyStepConfig<
      TState,
      TAppCtx,
      string,
      TInputSchema,
      TPipeResult,
      TExhaustedGoto,
      TId,
      TSignals
    >
  ): StepDefinition<
    TState,
    TAppCtx,
    string,
    InferStepSchemaOutput<TInputSchema>,
    void,
    TId,
    NoInfer<StepGotoUnion<TPipeResult, TExhaustedGoto>>,
    TSignals,
    InferStepSchemaInput<TInputSchema>,
    NoInfer<ExtractDirectiveGotoInputs<Awaited<TPipeResult>>>,
    NoInfer<CanDirectiveNext<Awaited<TPipeResult>>>,
    NoInfer<CanDirectiveDone<Awaited<TPipeResult>>>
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
export function validateStepConfig(
  id: string,
  config: StepBaseConfig<string> & {
    readonly run?: unknown
    readonly pipe?: unknown
    readonly output?: unknown
  }
): void {
  if (!id || !ID_RE.test(id)) throw defError(`Invalid step id "${id}".`)
  const hasRun = config.run !== undefined
  const hasPipe = config.pipe !== undefined
  if (!hasRun && !hasPipe) {
    throw defError(`Step "${id}" must define at least one of run() or pipe().`)
  }
  if (hasRun && typeof config.run !== "function") {
    throw defError(`Step "${id}" run must be a function.`)
  }
  if (hasPipe && typeof config.pipe !== "function") {
    throw defError(`Step "${id}" pipe must be a function.`)
  }
  if (config.output !== undefined && !hasRun) {
    throw defError(`Step "${id}" cannot declare an output schema without a run() function.`)
  }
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
export function createStepDefinition(raw: AnyStepDefinition): AnyStepDefinition {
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
 * 1. `const step = defineStep<TicketSlice>()` (0-arg generic binder for multi-file and slice steps)
 * 2. `defineStep({ id, state: TicketStateSchema, ... })` (1-arg with Standard Schema)
 * 3. `defineStep({ id, run: ... })` or `defineStep({ id, pipe: ... })` (1-arg stateless step)
 */
export function defineStep<
  TState extends object = Record<string, unknown>,
  TAppCtx = RegisteredAppCtx,
>(): BoundStateStep<TState, TAppCtx>
export function defineStep<
  TStateSchema extends StandardSchemaV1<unknown, object>,
  const TId extends string,
  TOutputSchema extends StandardSchemaV1,
  TInputSchema extends StandardSchemaV1 | undefined = undefined,
  TPipeResult extends
    | Promise<StepDirective<StandardSchemaV1.InferOutput<TStateSchema>, string>>
    | StepDirective<StandardSchemaV1.InferOutput<TStateSchema>, string> = NextDirective<
    StandardSchemaV1.InferOutput<TStateSchema>
  >,
  const TExhaustedGoto extends string = never,
  TSignals extends SignalSchemas | undefined = undefined,
>(
  config: { readonly id: TId; readonly state: TStateSchema } & SchemaRunStepConfig<
    StandardSchemaV1.InferOutput<TStateSchema>,
    RegisteredAppCtx,
    string,
    TInputSchema,
    TOutputSchema,
    TPipeResult,
    TExhaustedGoto,
    TId,
    TSignals
  >
): StepDefinition<
  StandardSchemaV1.InferOutput<TStateSchema>,
  RegisteredAppCtx,
  string,
  InferStepSchemaOutput<TInputSchema>,
  StandardSchemaV1.InferOutput<TOutputSchema>,
  TId,
  NoInfer<StepGotoUnion<TPipeResult, TExhaustedGoto>>,
  TSignals,
  InferStepSchemaInput<TInputSchema>,
  NoInfer<ExtractDirectiveGotoInputs<Awaited<TPipeResult>>>,
  NoInfer<CanDirectiveNext<Awaited<TPipeResult>>>,
  NoInfer<CanDirectiveDone<Awaited<TPipeResult>>>
>
export function defineStep<
  TStateSchema extends StandardSchemaV1<unknown, object>,
  const TId extends string,
  TRunResult,
  TInputSchema extends StandardSchemaV1 | undefined = undefined,
  TPipeResult extends
    | Promise<StepDirective<StandardSchemaV1.InferOutput<TStateSchema>, string>>
    | StepDirective<StandardSchemaV1.InferOutput<TStateSchema>, string> = NextDirective<
    StandardSchemaV1.InferOutput<TStateSchema>
  >,
  const TExhaustedGoto extends string = never,
  TSignals extends SignalSchemas | undefined = undefined,
>(
  config: { readonly id: TId; readonly state: TStateSchema } & RunStepConfig<
    StandardSchemaV1.InferOutput<TStateSchema>,
    RegisteredAppCtx,
    string,
    TInputSchema,
    TRunResult,
    TPipeResult,
    TExhaustedGoto,
    TId,
    TSignals
  >
): StepDefinition<
  StandardSchemaV1.InferOutput<TStateSchema>,
  RegisteredAppCtx,
  string,
  InferStepSchemaOutput<TInputSchema>,
  Awaited<TRunResult>,
  TId,
  NoInfer<StepGotoUnion<TPipeResult, TExhaustedGoto>>,
  TSignals,
  InferStepSchemaInput<TInputSchema>,
  NoInfer<ExtractDirectiveGotoInputs<Awaited<TPipeResult>>>,
  NoInfer<CanDirectiveNext<Awaited<TPipeResult>>>,
  NoInfer<CanDirectiveDone<Awaited<TPipeResult>>>
>
export function defineStep<
  TStateSchema extends StandardSchemaV1<unknown, object>,
  const TId extends string,
  TPipeResult extends
    | Promise<StepDirective<StandardSchemaV1.InferOutput<TStateSchema>, string>>
    | StepDirective<StandardSchemaV1.InferOutput<TStateSchema>, string>,
  TInputSchema extends StandardSchemaV1 | undefined = undefined,
  const TExhaustedGoto extends string = never,
  TSignals extends SignalSchemas | undefined = undefined,
>(
  config: { readonly id: TId; readonly state: TStateSchema } & PipeOnlyStepConfig<
    StandardSchemaV1.InferOutput<TStateSchema>,
    RegisteredAppCtx,
    string,
    TInputSchema,
    TPipeResult,
    TExhaustedGoto,
    TId,
    TSignals
  >
): StepDefinition<
  StandardSchemaV1.InferOutput<TStateSchema>,
  RegisteredAppCtx,
  string,
  InferStepSchemaOutput<TInputSchema>,
  void,
  TId,
  NoInfer<StepGotoUnion<TPipeResult, TExhaustedGoto>>,
  TSignals,
  InferStepSchemaInput<TInputSchema>,
  NoInfer<ExtractDirectiveGotoInputs<Awaited<TPipeResult>>>,
  NoInfer<CanDirectiveNext<Awaited<TPipeResult>>>,
  NoInfer<CanDirectiveDone<Awaited<TPipeResult>>>
>
export function defineStep<
  const TId extends string,
  TOutputSchema extends StandardSchemaV1,
  TInputSchema extends StandardSchemaV1 | undefined = undefined,
  TPipeResult extends
    | Promise<StepDirective<Record<string, unknown>, string>>
    | StepDirective<Record<string, unknown>, string> = NextDirective<Record<string, unknown>>,
  const TExhaustedGoto extends string = never,
  TSignals extends SignalSchemas | undefined = undefined,
>(
  config: { readonly id: TId; readonly state?: undefined } & SchemaRunStepConfig<
    Record<string, unknown>,
    RegisteredAppCtx,
    string,
    TInputSchema,
    TOutputSchema,
    TPipeResult,
    TExhaustedGoto,
    TId,
    TSignals
  >
): StepDefinition<
  Record<string, unknown>,
  RegisteredAppCtx,
  string,
  InferStepSchemaOutput<TInputSchema>,
  StandardSchemaV1.InferOutput<TOutputSchema>,
  TId,
  NoInfer<StepGotoUnion<TPipeResult, TExhaustedGoto>>,
  TSignals,
  InferStepSchemaInput<TInputSchema>,
  NoInfer<ExtractDirectiveGotoInputs<Awaited<TPipeResult>>>,
  NoInfer<CanDirectiveNext<Awaited<TPipeResult>>>,
  NoInfer<CanDirectiveDone<Awaited<TPipeResult>>>
>
export function defineStep<
  const TId extends string,
  TRunResult,
  TInputSchema extends StandardSchemaV1 | undefined = undefined,
  TPipeResult extends
    | Promise<StepDirective<Record<string, unknown>, string>>
    | StepDirective<Record<string, unknown>, string> = NextDirective<Record<string, unknown>>,
  const TExhaustedGoto extends string = never,
  TSignals extends SignalSchemas | undefined = undefined,
>(
  config: { readonly id: TId; readonly state?: undefined } & RunStepConfig<
    Record<string, unknown>,
    RegisteredAppCtx,
    string,
    TInputSchema,
    TRunResult,
    TPipeResult,
    TExhaustedGoto,
    TId,
    TSignals
  >
): StepDefinition<
  Record<string, unknown>,
  RegisteredAppCtx,
  string,
  InferStepSchemaOutput<TInputSchema>,
  Awaited<TRunResult>,
  TId,
  NoInfer<StepGotoUnion<TPipeResult, TExhaustedGoto>>,
  TSignals,
  InferStepSchemaInput<TInputSchema>,
  NoInfer<ExtractDirectiveGotoInputs<Awaited<TPipeResult>>>,
  NoInfer<CanDirectiveNext<Awaited<TPipeResult>>>,
  NoInfer<CanDirectiveDone<Awaited<TPipeResult>>>
>
export function defineStep<
  const TId extends string,
  TPipeResult extends
    | Promise<StepDirective<Record<string, unknown>, string>>
    | StepDirective<Record<string, unknown>, string>,
  TInputSchema extends StandardSchemaV1 | undefined = undefined,
  const TExhaustedGoto extends string = never,
  TSignals extends SignalSchemas | undefined = undefined,
>(
  config: { readonly id: TId; readonly state?: undefined } & PipeOnlyStepConfig<
    Record<string, unknown>,
    RegisteredAppCtx,
    string,
    TInputSchema,
    TPipeResult,
    TExhaustedGoto,
    TId,
    TSignals
  >
): StepDefinition<
  Record<string, unknown>,
  RegisteredAppCtx,
  string,
  InferStepSchemaOutput<TInputSchema>,
  void,
  TId,
  NoInfer<StepGotoUnion<TPipeResult, TExhaustedGoto>>,
  TSignals,
  InferStepSchemaInput<TInputSchema>,
  NoInfer<ExtractDirectiveGotoInputs<Awaited<TPipeResult>>>,
  NoInfer<CanDirectiveNext<Awaited<TPipeResult>>>,
  NoInfer<CanDirectiveDone<Awaited<TPipeResult>>>
>
export function defineStep(...args: readonly [AnyStepDefinition?]): unknown {
  if (args.length === 0) {
    return (config: AnyStepDefinition) => createStepDefinition(config)
  }
  return createStepDefinition(args[0]!)
}
