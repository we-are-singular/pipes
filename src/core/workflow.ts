import type { StandardSchemaV1 } from "@standard-schema/spec"
import { CronExpressionParser } from "cron-parser"
import type { RegisteredAppCtx, RegisteredWorkflowMeta } from "./context.js"
import type {
  CanDirectiveDone,
  CanDirectiveNext,
  ExtractDirectiveGotoInputs,
  NextDirective,
  StepDirective,
} from "./directives.js"
import { PipeError } from "./errors.js"
import { assertJsonSerializable, assertJsonValueSerializable, isPlainObject } from "./state.js"
import {
  ID_RE,
  createStepDefinition,
  normalizeExhaustedPolicy,
  validateSignalSchemas,
  validateStepConfig,
  type AnyStepDefinition,
  type ConcreteSignalMap,
  type InferStepSchemaInput,
  type InferStepSchemaOutput,
  type MergedSignalSchemas,
  type PIPE_STEP_CAN_DONE_BRAND,
  type PIPE_STEP_CAN_NEXT_BRAND,
  type PIPE_STEP_CTX_BRAND,
  type PIPE_STEP_GOTO_BRAND,
  type PIPE_STEP_GOTO_INPUTS_BRAND,
  type PIPE_STEP_SIGNALS_BRAND,
  type PIPE_STEP_STATE_BRAND,
  type PipeOnlyStepConfig,
  type RunStepConfig,
  type SchemaRunStepConfig,
  type StepBaseConfig,
  type StepDefinition,
  type StepGotoUnion,
} from "./step.js"
import type {
  DeepReadonly,
  ExhaustedPolicy,
  PIPE_STEP_INPUT_BRAND,
  PIPE_STEP_OUTPUT_BRAND,
  PIPE_STEP_RAW_INPUT_BRAND,
  SignalSchemas,
  WorkflowGraph,
  WorkflowGraphEdge,
  WorkflowGraphNode,
  WorkflowOverlap,
  WorkflowScheduleInfo,
} from "./types.js"

export const DEFAULT_MAX_TRANSITIONS = 25
export const DEFAULT_MAX_ATTEMPTS = 3
export const DEFAULT_MAX_VISITS = 5

/** Type-only contravariant phantom brand ensuring `PipeServer`'s `ctx` satisfies every workflow's `TAppCtx`. */
declare const PIPE_WORKFLOW_CTX_BRAND: unique symbol
/** Type-only phantom brand carrying step-scoped `signals` maps so `PipeClient.signal` and `InferSignalPayload` type them. */
declare const PIPE_WORKFLOW_STEP_SIGNALS_BRAND: unique symbol
/** Type-only phantom brand carrying the workflow's entry input type (`steps[0].input` raw input). */
export const PIPE_WORKFLOW_INPUT_BRAND = Symbol.for("pipes/workflow-input")
/** Type-only phantom brand carrying the workflow's validated entry input type (`steps[0].input` output). */
declare const PIPE_WORKFLOW_INPUT_OUTPUT_BRAND: unique symbol
/** Type-only phantom brand carrying the workflow's completion output type (last step / `done()` union). */
export const PIPE_WORKFLOW_OUTPUT_BRAND = Symbol.for("pipes/workflow-output")
/** Type-only phantom brand carrying per-step raw input types keyed by step ID (for `startAt` typing). */
export const PIPE_WORKFLOW_STEP_INPUTS_BRAND = Symbol.for("pipes/workflow-step-inputs")
/** Type-only phantom brand carrying per-step validated output types keyed by step ID (for `stopAfter` typing). */
export const PIPE_WORKFLOW_STEP_OUTPUTS_BRAND = Symbol.for("pipes/workflow-step-outputs")

/** Normalizes the `Record<string, never>` context-free sentinel to `object` so mixed workflow tuples keep typed `TAppCtx`. */
type WorkflowCtxBrandInput<TAppCtx> = [TAppCtx] extends [Record<string, never>] ? object : TAppCtx

/** Structural carrier used by `PipeServer` to infer `TAppCtx` from registered workflows. */
export interface WorkflowCtxCarrier<TAppCtx> {
  readonly [PIPE_WORKFLOW_CTX_BRAND]?: (ctx: TAppCtx) => void
}

export interface WorkflowDefaults<TStepId extends string = string> {
  readonly maxAttempts: number
  readonly maxVisits: number
  readonly onExhausted: ExhaustedPolicy<TStepId>
}

type IsAny<T> = 0 extends 1 & T ? true : false

type ScheduleStateField<TStateIn> =
  IsAny<TStateIn> extends true
    ? // oxlint-disable-next-line typescript/no-explicit-any
      { readonly state?: any }
    : Record<string, never> extends TStateIn
      ? { readonly state?: TStateIn }
      : { readonly state: TStateIn }

type ScheduleInputField<TInput> =
  IsAny<TInput> extends true
    ? // oxlint-disable-next-line typescript/no-explicit-any
      { readonly input?: any }
    : [TInput] extends [never]
      ? { readonly input: never }
      : [TInput] extends [void]
        ? { readonly input?: undefined }
        : undefined extends TInput
          ? { readonly input?: Exclude<TInput, void> | undefined }
          : { readonly input: TInput }

type AllowsBareScheduleString<TStateIn, TInput> = (
  IsAny<TStateIn> extends true ? true : Record<string, never> extends TStateIn ? true : false
) extends true
  ? IsAny<TInput> extends true
    ? true
    : [TInput] extends [never]
      ? false
      : [TInput] extends [void]
        ? true
        : undefined extends TInput
          ? true
          : false
  : false

/** Declarative cron schedule object accepted by `defineWorkflow({ schedule })`. */
export type WorkflowScheduleConfig<
  TStateIn = Record<string, unknown>,
  TInput = unknown,
> = ScheduleStateField<TStateIn> &
  ScheduleInputField<TInput> & {
    /** Optional per-workflow schedule name (namespaced as `<workflowId>:<id>` in OpenWorkflow). */
    readonly id?: string
    /** Standard 5-field or 6-field (seconds) cron expression without randomized `H` tokens. */
    readonly cron: string
    /** IANA timezone (default: `"UTC"`). */
    readonly timezone?: string
    /** Optional static `externalKey` passed to `trigger()` (disallowed when `workflow.key()` is defined). */
    readonly externalKey?: string | null
  }

type WorkflowScheduleItem<TStateIn, TInput> =
  AllowsBareScheduleString<TStateIn, TInput> extends true
    ? string | WorkflowScheduleConfig<TStateIn, TInput>
    : WorkflowScheduleConfig<TStateIn, TInput>

/** Single cron schedule or readonly list accepted by `defineWorkflow({ schedule })`. */
export type WorkflowScheduleInput<TStateIn = Record<string, unknown>, TInput = unknown> =
  | WorkflowScheduleItem<TStateIn, TInput>
  | readonly WorkflowScheduleItem<TStateIn, TInput>[]

/** Normalized schedule entry stored on `WorkflowDefinition.schedules`. */
export interface WorkflowScheduleEntry {
  readonly id: string
  readonly cron: string
  readonly timezone: string
  readonly state?: Record<string, unknown>
  readonly input?: unknown
  readonly externalKey: string | null
}

/** Executable workflow definition registered on `PipeServer`, `PipeApi`, and `PipeClient`. */
export interface WorkflowDefinition<
  TStateOut extends object = Record<string, unknown>,
  TAppCtx = RegisteredAppCtx,
  TStepIds extends readonly string[] = readonly string[],
  TId extends string = string,
  TStateIn = TStateOut,
  TSignals extends SignalSchemas | undefined = SignalSchemas | undefined,
  TStepSignals extends SignalSchemas | undefined = SignalSchemas | undefined,
  TInput = unknown,
  TOutput = unknown,
  TStepInputs extends Readonly<Record<string, unknown>> = Readonly<Record<string, unknown>>,
  TInputOut = TInput,
  TStepOutputs extends Readonly<Record<string, unknown>> = Readonly<Record<string, unknown>>,
> {
  readonly [PIPE_WORKFLOW_CTX_BRAND]?: (ctx: WorkflowCtxBrandInput<TAppCtx>) => void
  readonly [PIPE_WORKFLOW_STEP_SIGNALS_BRAND]?: readonly [TStepSignals]
  readonly [PIPE_WORKFLOW_INPUT_BRAND]?: readonly [TInput]
  readonly [PIPE_WORKFLOW_INPUT_OUTPUT_BRAND]?: readonly [TInputOut]
  readonly [PIPE_WORKFLOW_OUTPUT_BRAND]?: readonly [TOutput]
  readonly [PIPE_WORKFLOW_STEP_INPUTS_BRAND]?: readonly [TStepInputs]
  readonly [PIPE_WORKFLOW_STEP_OUTPUTS_BRAND]?: readonly [TStepOutputs]
  readonly id: TId
  readonly version: string
  readonly state: StandardSchemaV1<TStateIn, TStateOut>
  readonly steps: TStepIds
  readonly stepMap: Readonly<Record<TStepIds[number], AnyStepDefinition<TAppCtx, TStepIds[number]>>>
  readonly maxTransitions: number
  /** Optional declarative entity key derived from validated entry `input` and initial `state`. */
  readonly key?: (args: { readonly input: TInputOut; readonly state: DeepReadonly<TStateOut> }) => string | null
  /** Overlap policy for concurrent runs sharing `(namespaceId, workflowId, externalKey)`. */
  readonly overlap: WorkflowOverlap
  /** Normalized declarative cron schedules registered when this workflow runs on `PipeServer`. */
  readonly schedules: readonly WorkflowScheduleEntry[]
  readonly signals?: TSignals
  readonly defaults: WorkflowDefaults<TStepIds[number]>
  readonly meta?: RegisteredWorkflowMeta
  toGraph(): WorkflowGraph
}

/**
 * Any executable workflow compatible with `TAppCtx`, whatever its state schema, step IDs, inputs, outputs, or signals.
 * Context-free workflows (`Record<string, never>`) can also run on servers with a richer `TAppCtx`.
 */
// oxlint-disable-next-line typescript/no-explicit-any
export type AnyWorkflowDefinition<TAppCtx = any> =
  // oxlint-disable-next-line typescript/no-explicit-any
  | WorkflowDefinition<any, TAppCtx, any, string, any, any, any, any, any, any, any, any>
  // oxlint-disable-next-line typescript/no-explicit-any
  | WorkflowDefinition<any, Record<string, never>, any, string, any, any, any, any, any, any, any, any>

/** Extract the workflow entry input type (`steps[0].input` raw input) from a `WorkflowDefinition`. */
export type WorkflowInputOf<TWf> = TWf extends { readonly [PIPE_WORKFLOW_INPUT_BRAND]?: readonly [unknown] }
  ? NonNullable<TWf[typeof PIPE_WORKFLOW_INPUT_BRAND]>[0]
  : unknown

/** Extract the workflow entry validated input type (`steps[0].input` output) from a `WorkflowDefinition`. */
export type WorkflowInputOutputOf<TWf> = TWf extends {
  readonly [PIPE_WORKFLOW_INPUT_OUTPUT_BRAND]?: readonly [unknown]
}
  ? NonNullable<TWf[typeof PIPE_WORKFLOW_INPUT_OUTPUT_BRAND]>[0]
  : unknown

/** Extract the workflow completion output type from a `WorkflowDefinition`. */
export type WorkflowOutputOf<TWf> = TWf extends { readonly [PIPE_WORKFLOW_OUTPUT_BRAND]?: readonly [unknown] }
  ? NonNullable<TWf[typeof PIPE_WORKFLOW_OUTPUT_BRAND]>[0]
  : unknown

/** Extract the raw input type accepted by `TStepId` in `TWf` (for `startAt` trigger typing). */
export type WorkflowStepInputOf<TWf, TStepId extends string> = TWf extends {
  readonly [PIPE_WORKFLOW_STEP_INPUTS_BRAND]?: readonly [Readonly<Record<string, unknown>>]
}
  ? TStepId extends keyof NonNullable<TWf[typeof PIPE_WORKFLOW_STEP_INPUTS_BRAND]>[0]
    ? NonNullable<TWf[typeof PIPE_WORKFLOW_STEP_INPUTS_BRAND]>[0][TStepId]
    : unknown
  : unknown

/** Extract the validated output type produced by `TStepId` in `TWf` (for `stopAfter` trigger typing). */
export type WorkflowStepOutputOf<TWf, TStepId extends string> = TWf extends {
  readonly [PIPE_WORKFLOW_STEP_OUTPUTS_BRAND]?: readonly [Readonly<Record<string, unknown>>]
}
  ? TStepId extends keyof NonNullable<TWf[typeof PIPE_WORKFLOW_STEP_OUTPUTS_BRAND]>[0]
    ? NonNullable<TWf[typeof PIPE_WORKFLOW_STEP_OUTPUTS_BRAND]>[0][TStepId]
    : unknown
  : unknown

type WorkflowByIdInTuple<
  // oxlint-disable-next-line typescript/no-explicit-any
  TWorkflows extends readonly AnyWorkflowDefinition<any>[],
  TId extends string,
> = Extract<TWorkflows[number], { readonly id: TId }>

/**
 * Infer the entry input type of a `WorkflowDefinition` (or workflow `TId` within a workflow tuple).
 * For `PipeServer`/`PipeApi`/`PipeClient` sources, `PipeClient` extends this via `ExtractWorkflows<TSource>`.
 */
export type InferWorkflowInput<
  TSource,
  TId extends string = TSource extends readonly { readonly id: infer TIds extends string }[]
    ? TIds
    : TSource extends { readonly id: infer TSingleId extends string }
      ? TSingleId
      : string,
> =
  // oxlint-disable-next-line typescript/no-explicit-any
  TSource extends readonly AnyWorkflowDefinition<any>[]
    ? WorkflowInputOf<WorkflowByIdInTuple<TSource, TId>>
    : // oxlint-disable-next-line typescript/no-explicit-any
      TSource extends AnyWorkflowDefinition<any>
      ? WorkflowInputOf<TSource>
      : unknown

/**
 * Infer the completion output type of a `WorkflowDefinition` (or workflow `TId` within a workflow tuple).
 */
export type InferWorkflowOutput<
  TSource,
  TId extends string = TSource extends readonly { readonly id: infer TIds extends string }[]
    ? TIds
    : TSource extends { readonly id: infer TSingleId extends string }
      ? TSingleId
      : string,
> =
  // oxlint-disable-next-line typescript/no-explicit-any
  TSource extends readonly AnyWorkflowDefinition<any>[]
    ? WorkflowOutputOf<WorkflowByIdInTuple<TSource, TId>>
    : // oxlint-disable-next-line typescript/no-explicit-any
      TSource extends AnyWorkflowDefinition<any>
      ? WorkflowOutputOf<TSource>
      : unknown

/** Inline `step(id, config)` helper passed to `defineWorkflow({ steps: ({ step }) => [...] })`. */
export interface WorkflowInlineStep<
  TState extends object,
  TAppCtx = RegisteredAppCtx,
  TWorkflowSignals extends SignalSchemas | undefined = undefined,
> {
  <
    const TId extends string,
    TOutputSchema extends StandardSchemaV1,
    TInputSchema extends StandardSchemaV1 | undefined = undefined,
    TPipeResult extends Promise<StepDirective<TState, string>> | StepDirective<TState, string> = NextDirective<TState>,
    const TExhaustedGoto extends string = never,
    TSignals extends SignalSchemas | undefined = undefined,
  >(
    id: TId,
    config: SchemaRunStepConfig<
      TState,
      TAppCtx,
      string,
      TInputSchema,
      TOutputSchema,
      TPipeResult,
      TExhaustedGoto,
      TId,
      TSignals,
      MergedSignalSchemas<TWorkflowSignals, TSignals>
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
    id: TId,
    config: RunStepConfig<
      TState,
      TAppCtx,
      string,
      TInputSchema,
      TRunResult,
      TPipeResult,
      TExhaustedGoto,
      TId,
      TSignals,
      MergedSignalSchemas<TWorkflowSignals, TSignals>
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
    id: TId,
    config: PipeOnlyStepConfig<
      TState,
      TAppCtx,
      string,
      TInputSchema,
      TPipeResult,
      TExhaustedGoto,
      TId,
      TSignals,
      MergedSignalSchemas<TWorkflowSignals, TSignals>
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

export interface WorkflowInlineHelpers<
  TState extends object,
  TAppCtx = RegisteredAppCtx,
  TWorkflowSignals extends SignalSchemas | undefined = undefined,
> {
  readonly step: WorkflowInlineStep<TState, TAppCtx, TWorkflowSignals>
}

type StepIdsOfTuple<TSteps extends readonly { readonly id: string }[]> = {
  readonly [K in keyof TSteps]: TSteps[K] extends { readonly id: infer TId extends string } ? TId : never
}

/** Keeps string literal types and strips wide `string` so dynamic targets pass compile-time validation. */
type LiteralOnly<T extends string> = string extends T ? never : T

type NormalizeVoid<T> = [T] extends [void] ? undefined : T

type StepIdOf<TStep> = TStep extends { readonly id: infer TId extends string } ? TId : string

type StepStateOf<TStep> = TStep extends { readonly [PIPE_STEP_STATE_BRAND]?: (state: infer TState) => void }
  ? TState
  : Record<string, unknown>

type StepRawInputOf<TStep> = TStep extends { readonly [PIPE_STEP_RAW_INPUT_BRAND]?: readonly [unknown] }
  ? NonNullable<TStep[typeof PIPE_STEP_RAW_INPUT_BRAND]>[0]
  : void

type StepInputOutputOf<TStep> = TStep extends { readonly [PIPE_STEP_INPUT_BRAND]?: readonly [unknown] }
  ? NonNullable<TStep[typeof PIPE_STEP_INPUT_BRAND]>[0]
  : void

type StepOutputOf<TStep> = TStep extends { readonly [PIPE_STEP_OUTPUT_BRAND]?: readonly [unknown] }
  ? NonNullable<TStep[typeof PIPE_STEP_OUTPUT_BRAND]>[0]
  : unknown

type StepCanNextOf<TStep> = TStep extends { readonly [PIPE_STEP_CAN_NEXT_BRAND]?: readonly [boolean] }
  ? NonNullable<TStep[typeof PIPE_STEP_CAN_NEXT_BRAND]>[0]
  : true

type StepCanDoneOf<TStep> = TStep extends { readonly [PIPE_STEP_CAN_DONE_BRAND]?: readonly [boolean] }
  ? NonNullable<TStep[typeof PIPE_STEP_CAN_DONE_BRAND]>[0]
  : false

type StepGotoOfDef<TStep> = TStep extends { readonly [PIPE_STEP_GOTO_BRAND]?: readonly [string] }
  ? LiteralOnly<NonNullable<TStep[typeof PIPE_STEP_GOTO_BRAND]>[0]>
  : never

type CollectStepsGoto<TSteps extends readonly unknown[]> = StepGotoOfDef<TSteps[number]>

type StepGotoInputsOfDef<TStep> = TStep extends { readonly [PIPE_STEP_GOTO_INPUTS_BRAND]?: readonly [unknown] }
  ? Extract<NonNullable<TStep[typeof PIPE_STEP_GOTO_INPUTS_BRAND]>[0], readonly [string, unknown]>
  : never

type CollectStepsGotoInputs<TSteps extends readonly unknown[]> = StepGotoInputsOfDef<TSteps[number]>

/** Extracts concrete step-scoped `signals` maps so they flow into `PipeClient.signal` and `InferSignalPayload`. */
type StepSignalsOf<TStep> = TStep extends { readonly [PIPE_STEP_SIGNALS_BRAND]?: readonly [SignalSchemas | undefined] }
  ? ConcreteSignalMap<NonNullable<TStep[typeof PIPE_STEP_SIGNALS_BRAND]>[0]>
  : never

type CollectStepSignals<TSteps extends readonly unknown[]> = [StepSignalsOf<TSteps[number]>] extends [never]
  ? undefined
  : StepSignalsOf<TSteps[number]>

/** Extracts a step's required application context, ignoring the `Record<string, never>` context-free sentinel. */
type StepAppCtxOf<TStep> = TStep extends { readonly [PIPE_STEP_CTX_BRAND]?: (ctx: infer TCtx) => void }
  ? [Record<string, never>] extends [TCtx]
    ? never
    : TCtx
  : never

type UnionToIntersection<U> = (U extends unknown ? (arg: U) => void : never) extends (arg: infer I) => void ? I : never

type InferStepsAppCtx<TSteps extends readonly unknown[]> = [StepAppCtxOf<TSteps[number]>] extends [never]
  ? RegisteredAppCtx
  : UnionToIntersection<StepAppCtxOf<TSteps[number]>>

type FirstElement<T extends readonly unknown[]> = T extends readonly [infer TFirst, ...unknown[]] ? TFirst : never
type LastElement<T extends readonly unknown[]> = T extends readonly [...unknown[], infer TLast] ? TLast : never

type InferStepsWorkflowInput<TSteps extends readonly unknown[]> = [FirstElement<TSteps>] extends [never]
  ? unknown
  : StepRawInputOf<FirstElement<TSteps>>

type InferStepsWorkflowInputOutput<TSteps extends readonly unknown[]> = [FirstElement<TSteps>] extends [never]
  ? unknown
  : StepInputOutputOf<FirstElement<TSteps>>

type StepDoneOutputs<TSteps extends readonly unknown[]> = TSteps[number] extends infer S
  ? S extends unknown
    ? StepCanDoneOf<S> extends true
      ? StepOutputOf<S>
      : never
    : never
  : never

type LastStepOutput<TSteps extends readonly unknown[]> = [LastElement<TSteps>] extends [never]
  ? unknown
  : StepCanNextOf<LastElement<TSteps>> extends false
    ? never
    : StepOutputOf<LastElement<TSteps>>

type InferStepsWorkflowOutput<TSteps extends readonly unknown[]> = [
  StepDoneOutputs<TSteps> | LastStepOutput<TSteps>,
] extends [never]
  ? unknown
  : StepDoneOutputs<TSteps> | LastStepOutput<TSteps>

type InferStepInputsMap<TSteps extends readonly { readonly id: string }[]> = {
  readonly [K in TSteps[number]["id"]]: StepRawInputOf<Extract<TSteps[number], { readonly id: K }>>
}

type InferStepOutputsMap<TSteps extends readonly { readonly id: string }[]> = {
  readonly [K in TSteps[number]["id"]]: StepOutputOf<Extract<TSteps[number], { readonly id: K }>>
}

type InvalidStepStateIds<TStateOut extends object, TStep> = TStep extends { readonly id: infer TId extends string }
  ? StepStateOf<TStep> extends infer TStepState extends object
    ? Record<string, unknown> extends TStepState
      ? never
      : TStateOut extends TStepState
        ? never
        : TId
    : never
  : never

/** Structural state-slice check: every step's required `TStepState` must be satisfied by `TStateOut` (or be stateless). */
type ValidateStepStates<TStateOut extends object, TSteps extends readonly unknown[]> = [
  InvalidStepStateIds<NoInfer<TStateOut>, NoInfer<TSteps>[number]>,
] extends [never]
  ? unknown
  : Readonly<
      Record<
        `Step(s) require state incompatible with workflow state: ${InvalidStepStateIds<NoInfer<TStateOut>, NoInfer<TSteps>[number]>}`,
        never
      >
    >

type InvalidLinearHandoffMessage<TFrom, TTo> =
  StepCanNextOf<TFrom> extends false
    ? never
    : [StepRawInputOf<TTo>] extends [void]
      ? never
      : [NormalizeVoid<StepOutputOf<TFrom>>] extends [StepRawInputOf<TTo>]
        ? never
        : `Incompatible linear handoff: step "${StepIdOf<TFrom>}" output is not assignable to step "${StepIdOf<TTo>}" input`

type CollectLinearHandoffErrors<TSteps extends readonly unknown[]> = TSteps extends readonly [
  infer TFirst,
  infer TSecond,
  ...infer TRest,
]
  ? InvalidLinearHandoffMessage<TFirst, TSecond> | CollectLinearHandoffErrors<[TSecond, ...TRest]>
  : never

/** Compile-time linear `steps[i].output -> steps[i + 1].input` assignability verification. */
type ValidateLinearHandoffs<TSteps extends readonly unknown[]> = [CollectLinearHandoffErrors<NoInfer<TSteps>>] extends [
  never,
]
  ? unknown
  : Readonly<Record<CollectLinearHandoffErrors<NoInfer<TSteps>>, never>>

type InvalidGotoTargets<TDeclaredIds extends string, TGoto extends string> = Exclude<LiteralOnly<TGoto>, TDeclaredIds>

/** Emits a single labeled compile-time error when any literal `goto()` target is not a declared step ID. */
type ValidateWorkflowGoto<TDeclaredIds extends string, TGoto extends string> = [
  InvalidGotoTargets<NoInfer<TDeclaredIds>, NoInfer<TGoto>>,
] extends [never]
  ? unknown
  : Readonly<
      Record<`Unknown goto() target step(s): ${InvalidGotoTargets<NoInfer<TDeclaredIds>, NoInfer<TGoto>>}`, never>
    >

type InvalidGotoInputMessages<TSteps extends readonly unknown[], TPair> = TPair extends readonly [
  infer TTo extends string,
  infer TInput,
]
  ? LiteralOnly<TTo> extends never
    ? never
    : Extract<TSteps[number], { readonly id: TTo }> extends never
      ? never
      : [NormalizeVoid<TInput>] extends [StepRawInputOf<Extract<TSteps[number], { readonly id: TTo }>>]
        ? never
        : `Incompatible goto("${TTo}", { input }) payload: input is not assignable to step "${TTo}" input`
  : never

/** Compile-time verification that explicit `goto(target, { input })` payloads match `target`'s `input` schema. */
type ValidateGotoInputs<TSteps extends readonly unknown[]> = [
  InvalidGotoInputMessages<NoInfer<TSteps>, CollectStepsGotoInputs<NoInfer<TSteps>>>,
] extends [never]
  ? unknown
  : Readonly<Record<InvalidGotoInputMessages<NoInfer<TSteps>, CollectStepsGotoInputs<NoInfer<TSteps>>>, never>>

/** Rejects empty step lists (`readonly []` / `never[]`) while allowing separately declared non-empty step arrays. */
type ValidateNonEmptySteps<TSteps extends readonly unknown[]> = [NoInfer<TSteps>[number]] extends [never]
  ? Readonly<Record<"Workflow must declare at least one step", never>>
  : unknown

/** Rejects array/tuple root workflow states at compile time (`state` must be a plain JSON object). */
type ValidateWorkflowState<TStateOut extends object> = 0 extends 1 & NoInfer<TStateOut>
  ? unknown
  : [Extract<NoInfer<TStateOut>, readonly unknown[]>] extends [never]
    ? unknown
    : Readonly<Record<"Workflow state must be a plain JSON object, not an array", never>>

/** Structural carrier capturing `steps[0]`'s validated and raw input types while preserving tuple inference and empty-array checks. */
type EntryStepInputCarrier<TInputOut, TRawInput = unknown> = readonly [
  {
    readonly [PIPE_STEP_INPUT_BRAND]?: readonly [TInputOut]
    readonly [PIPE_STEP_RAW_INPUT_BRAND]?: readonly [TRawInput]
  }?,
  ...unknown[],
]

type IsUninferredFlatSteps<T> = [readonly AnyStepDefinition[]] extends [T] ? true : false

type ResolvedWorkflowSteps<
  TFlatSteps extends readonly AnyStepDefinition[],
  TInlineSteps extends readonly AnyStepDefinition[],
> = IsUninferredFlatSteps<TFlatSteps> extends true ? TInlineSteps : TFlatSteps

export interface WorkflowOptions<
  TStateOut extends object,
  TStateIn,
  TId extends string,
  TSignals extends SignalSchemas | undefined,
  TSteps extends readonly AnyStepDefinition[],
  TDefaultExhaustedGoto extends string = never,
  TInlineSteps extends readonly AnyStepDefinition[] = TSteps,
  TKeyInput = InferStepsWorkflowInputOutput<NoInfer<TSteps>>,
  TScheduleRawInput = InferStepsWorkflowInput<NoInfer<TSteps>>,
> {
  readonly id: TId
  /** Workflow schema/logic version passed to OpenWorkflow (default: `"1"`). */
  readonly version?: string
  readonly state: StandardSchemaV1<TStateIn, TStateOut>
  /**
   * Ordered steps as an array (`[intake, draft, review]`) or an inline callback
   * (`({ step }) => [step("draft", ...), step("review", ...)]`).
   */
  readonly steps:
    | TSteps
    | ((
        helpers: WorkflowInlineHelpers<NoInfer<TStateOut>, RegisteredAppCtx, NoInfer<TSignals>>
      ) => TInlineSteps & EntryStepInputCarrier<TKeyInput, TScheduleRawInput>)
  /** Hard safety cap on total transitions across one run (default: `25`). */
  readonly maxTransitions?: number
  /**
   * Optional declarative entity key derived from validated entry `input` and initial `state`.
   * Defaults `overlap` to `"reject"` when defined (otherwise `"allow"`).
   */
  readonly key?: (args: {
    readonly input: IsUninferredFlatSteps<NoInfer<TSteps>> extends true
      ? NoInfer<TKeyInput>
      : InferStepsWorkflowInputOutput<NoInfer<TSteps>>
    readonly state: DeepReadonly<NoInfer<TStateOut>>
  }) => string | null
  /**
   * Overlap policy for runs sharing `(namespaceId, workflowId, externalKey)`.
   * Defaults to `"reject"` when `key` is defined, or `"allow"` when `key` is omitted.
   */
  readonly overlap?: WorkflowOverlap
  /**
   * Optional declarative cron schedule(s) executed by `PipeServer` via OpenWorkflow's schedule engine.
   * Bare cron strings compile only when both `state` and `steps[0].input` are optional.
   */
  readonly schedule?: WorkflowScheduleInput<
    NoInfer<TStateIn>,
    IsUninferredFlatSteps<NoInfer<TSteps>> extends true
      ? NoInfer<TScheduleRawInput>
      : InferStepsWorkflowInput<NoInfer<TSteps>>
  >
  /** Declarative signal payload schemas keyed by signal name, validated deterministically on any worker node. */
  readonly signals?: TSignals
  readonly defaults?: Partial<WorkflowDefaults<TDefaultExhaustedGoto>>
  readonly meta?: RegisteredWorkflowMeta
}

const VALID_OVERLAPS: ReadonlySet<string> = new Set<WorkflowOverlap>(["reject", "queue", "allow"])
const RANDOMIZED_CRON_TOKEN_RE = /\bH\b/i

function defError(message: string): PipeError {
  return new PipeError(message, { code: "definition_error" })
}

/** Validate cron syntax, IANA timezone, and future occurrence eagerly using `cron-parser` (matching OpenWorkflow). */
function parseScheduleTiming(
  cron: unknown,
  timezone: unknown,
  owner: string
): { readonly cron: string; readonly timezone: string } {
  if (typeof cron !== "string") {
    throw defError(`${owner} cron must be a 5-field or 6-field cron expression string.`)
  }
  const trimmed = cron.trim()
  const fields = trimmed === "" ? [] : trimmed.split(/\s+/)
  // OpenWorkflow rejects 7-field crons and Jenkins-style randomized `H` tokens that `cron-parser` accepts.
  if ((fields.length !== 5 && fields.length !== 6) || RANDOMIZED_CRON_TOKEN_RE.test(trimmed)) {
    throw defError(`${owner} cron "${cron}" must have 5 or 6 fields without randomized "H" tokens.`)
  }
  if (typeof timezone !== "string" || timezone.trim() === "") {
    throw defError(`${owner} timezone must be a non-empty IANA timezone string.`)
  }
  let resolvedTimezone: string
  try {
    resolvedTimezone = new Intl.DateTimeFormat("en-US", { timeZone: timezone }).resolvedOptions().timeZone
  } catch {
    throw defError(`${owner} timezone "${timezone}" is not a valid IANA timezone.`)
  }
  try {
    // Reject syntax errors (e.g. "99 99 * * *") and impossible dates (e.g. Feb 31) at definition time.
    CronExpressionParser.parse(trimmed, { tz: resolvedTimezone }).next()
  } catch (error) {
    throw defError(`${owner} has invalid cron "${cron}": ${(error as Error).message}`)
  }
  return { cron: trimmed, timezone: resolvedTimezone }
}

/** Normalize and statically validate `defineWorkflow({ schedule })` entries before any server boots. */
function normalizeSchedules(
  workflowId: string,
  rawSchedule: unknown,
  hasKeyFn: boolean
): readonly WorkflowScheduleEntry[] {
  if (rawSchedule === undefined) return []
  const rawItems: readonly unknown[] = Array.isArray(rawSchedule) ? rawSchedule : [rawSchedule]
  if (rawItems.length === 0) return []

  const entries: WorkflowScheduleEntry[] = []
  const seenIds = new Set<string>()

  for (let index = 0; index < rawItems.length; index += 1) {
    const raw = rawItems[index]
    const owner = `Workflow "${workflowId}" schedule[${index}]`

    if (typeof raw === "string") {
      const id = rawItems.length === 1 ? workflowId : `${workflowId}:${index}`
      if (seenIds.has(id)) throw defError(`Workflow "${workflowId}" has duplicate schedule id "${id}".`)
      seenIds.add(id)
      const timing = parseScheduleTiming(raw, "UTC", owner)
      entries.push({
        id,
        cron: timing.cron,
        timezone: timing.timezone,
        externalKey: null,
      })
      continue
    }

    if (!isPlainObject(raw)) {
      throw defError(`${owner} must be a cron string or schedule object.`)
    }

    let id: string
    if (raw.id !== undefined) {
      if (typeof raw.id !== "string" || !ID_RE.test(raw.id)) {
        throw defError(`${owner} has invalid id ${JSON.stringify(raw.id)}.`)
      }
      // Namespace explicit IDs per workflow so two workflows declaring `id: "daily"` never collide in OpenWorkflow.
      id = `${workflowId}:${raw.id}`
    } else {
      id = rawItems.length === 1 ? workflowId : `${workflowId}:${index}`
    }
    if (seenIds.has(id)) throw defError(`Workflow "${workflowId}" has duplicate schedule id "${id}".`)
    seenIds.add(id)

    const timing = parseScheduleTiming(raw.cron, raw.timezone ?? "UTC", owner)
    const cron = timing.cron
    const timezone = timing.timezone

    let state: Record<string, unknown> | undefined
    if (raw.state !== undefined) {
      if (!isPlainObject(raw.state)) {
        throw defError(`${owner} state must be a plain JSON object.`)
      }
      try {
        state = assertJsonSerializable(raw.state, "$.state")
      } catch (error) {
        throw defError(`${owner} state is not JSON-serializable: ${(error as Error).message}`)
      }
    }

    let input: unknown
    if (raw.input !== undefined) {
      try {
        input = assertJsonValueSerializable(raw.input, "$.input")
      } catch (error) {
        throw defError(`${owner} input is not JSON-serializable: ${(error as Error).message}`)
      }
    }

    let externalKey: string | null = null
    if (raw.externalKey !== undefined && raw.externalKey !== null) {
      if (hasKeyFn) {
        throw defError(
          `${owner} cannot specify externalKey because workflow "${workflowId}" defines a declarative key() function.`
        )
      }
      if (typeof raw.externalKey !== "string" || raw.externalKey.trim() === "") {
        throw defError(`${owner} externalKey must be a non-empty string or null.`)
      }
      externalKey = raw.externalKey
    }

    entries.push({
      id,
      cron,
      timezone,
      ...(state !== undefined ? { state } : {}),
      ...(input !== undefined ? { input } : {}),
      externalKey,
    })
  }

  return entries
}

function validateExhaustedPolicy(
  policy: ExhaustedPolicy<string> | undefined,
  stepSet: ReadonlySet<string>,
  owner: string
): void {
  if (!policy || policy === "fail") return
  if ("goto" in policy && !stepSet.has(policy.goto)) {
    throw defError(`${owner} onExhausted.goto references unknown step "${policy.goto}".`)
  }
  if ("waitFor" in policy && !policy.waitFor.trim()) {
    throw defError(`${owner} onExhausted.waitFor signal name must be non-empty.`)
  }
}

function buildWorkflowGraph(
  spec: {
    readonly id: string
    readonly version: string
    readonly maxTransitions: number
    readonly overlap: WorkflowOverlap
    readonly steps: readonly string[]
    readonly schedules: readonly WorkflowScheduleEntry[]
    readonly meta?: RegisteredWorkflowMeta
  },
  stepMap: Readonly<Record<string, StepBaseConfig<string>>>
): WorkflowGraph {
  const steps: WorkflowGraphNode[] = spec.steps.map((id, index) => {
    const def = stepMap[id]
    return {
      id,
      index,
      ...(def?.label ? { label: def.label } : {}),
      ...(def?.meta ? { meta: def.meta } : {}),
      ...(def?.maxAttempts !== undefined ? { maxAttempts: def.maxAttempts } : {}),
      ...(def?.maxVisits !== undefined ? { maxVisits: def.maxVisits } : {}),
      ...(def?.timeoutMs !== undefined ? { timeoutMs: def.timeoutMs } : {}),
    }
  })

  const edges: WorkflowGraphEdge[] = []
  for (let i = 0; i < spec.steps.length - 1; i += 1) {
    edges.push({ from: spec.steps[i]!, to: spec.steps[i + 1]!, kind: "next" })
  }
  for (const id of spec.steps) {
    const exhausted = stepMap[id]?.onExhausted
    if (exhausted && typeof exhausted === "object" && "goto" in exhausted) {
      edges.push({ from: id, to: exhausted.goto, kind: "exhausted" })
    }
  }

  const schedules: readonly WorkflowScheduleInfo[] | undefined =
    spec.schedules.length > 0 ? spec.schedules.map(({ id, cron, timezone }) => ({ id, cron, timezone })) : undefined

  return {
    id: spec.id,
    version: spec.version,
    maxTransitions: spec.maxTransitions,
    overlap: spec.overlap,
    steps,
    edges,
    ...(schedules ? { schedules } : {}),
    ...(spec.meta ? { meta: spec.meta } : {}),
  }
}

/**
 * Determine whether `targetStep` is reachable from `startStep` along static workflow graph edges
 * (`next` edges, per-step `onExhausted.goto` edges, and `defaults.onExhausted.goto` when not overridden).
 */
export function isStepReachable(
  workflow: {
    readonly steps: readonly string[]
    readonly stepMap: Readonly<Record<string, Pick<StepBaseConfig<string>, "onExhausted">>>
    readonly defaults: Pick<WorkflowDefaults<string>, "onExhausted">
    toGraph(): WorkflowGraph
  },
  startStep: string,
  targetStep: string
): boolean {
  if (startStep === targetStep) return workflow.steps.includes(startStep)
  const graph = workflow.toGraph()
  const adjacency = new Map<string, string[]>()
  const addEdge = (from: string, to: string): void => {
    const list = adjacency.get(from)
    if (list) list.push(to)
    else adjacency.set(from, [to])
  }
  for (const edge of graph.edges) addEdge(edge.from, edge.to)
  const defaultExhausted = workflow.defaults.onExhausted
  if (typeof defaultExhausted === "object" && "goto" in defaultExhausted) {
    for (const stepId of workflow.steps) {
      if (workflow.stepMap[stepId]?.onExhausted === undefined) {
        addEdge(stepId, defaultExhausted.goto)
      }
    }
  }
  const visited = new Set<string>([startStep])
  const queue: string[] = [startStep]
  while (queue.length > 0) {
    const current = queue.shift()!
    for (const next of adjacency.get(current) ?? []) {
      if (next === targetStep) return true
      if (!visited.has(next)) {
        visited.add(next)
        queue.push(next)
      }
    }
  }
  return false
}

/**
 * Define an executable workflow from either an array of `StepDefinition`s (`steps: [intake, draft]`)
 * or an inline callback (`steps: ({ step }) => [step("intake", ...), step("draft", ...)]`).
 */
export function defineWorkflow<
  TStateOut extends object,
  TStateIn = TStateOut,
  const TId extends string = string,
  TSignals extends SignalSchemas | undefined = undefined,
  TKeyInput = unknown,
  TScheduleRawInput = unknown,
  const TFlatSteps extends readonly AnyStepDefinition[] = readonly AnyStepDefinition[],
  const TInlineSteps extends readonly AnyStepDefinition[] = readonly AnyStepDefinition[],
  const TDefaultExhaustedGoto extends string = never,
>(
  options: WorkflowOptions<
    TStateOut,
    TStateIn,
    TId,
    TSignals,
    TFlatSteps,
    TDefaultExhaustedGoto,
    TInlineSteps,
    TKeyInput,
    TScheduleRawInput
  > &
    ValidateWorkflowState<TStateOut> &
    ValidateNonEmptySteps<ResolvedWorkflowSteps<TFlatSteps, TInlineSteps>> &
    ValidateStepStates<TStateOut, ResolvedWorkflowSteps<TFlatSteps, TInlineSteps>> &
    ValidateLinearHandoffs<ResolvedWorkflowSteps<TFlatSteps, TInlineSteps>> &
    ValidateWorkflowGoto<
      StepIdsOfTuple<ResolvedWorkflowSteps<TFlatSteps, TInlineSteps>>[number],
      CollectStepsGoto<ResolvedWorkflowSteps<TFlatSteps, TInlineSteps>> | LiteralOnly<TDefaultExhaustedGoto>
    > &
    ValidateGotoInputs<ResolvedWorkflowSteps<TFlatSteps, TInlineSteps>>
): WorkflowDefinition<
  TStateOut,
  InferStepsAppCtx<ResolvedWorkflowSteps<TFlatSteps, TInlineSteps>>,
  StepIdsOfTuple<ResolvedWorkflowSteps<TFlatSteps, TInlineSteps>>,
  TId,
  TStateIn,
  TSignals,
  CollectStepSignals<ResolvedWorkflowSteps<TFlatSteps, TInlineSteps>>,
  InferStepsWorkflowInput<ResolvedWorkflowSteps<TFlatSteps, TInlineSteps>>,
  InferStepsWorkflowOutput<ResolvedWorkflowSteps<TFlatSteps, TInlineSteps>>,
  InferStepInputsMap<ResolvedWorkflowSteps<TFlatSteps, TInlineSteps>>,
  InferStepsWorkflowInputOutput<ResolvedWorkflowSteps<TFlatSteps, TInlineSteps>>,
  InferStepOutputsMap<ResolvedWorkflowSteps<TFlatSteps, TInlineSteps>>
> {
  if (!options.id || !ID_RE.test(options.id)) throw defError(`Invalid workflow id "${options.id}".`)
  const version = (options.version ?? "1").trim()
  if (!version) throw defError(`Workflow "${options.id}" version must be non-empty.`)

  const inlineStep = (id: string, config: Record<string, unknown>) =>
    createStepDefinition({ ...config, id } as AnyStepDefinition)

  const resolvedSteps =
    typeof options.steps === "function"
      ? options.steps({ step: inlineStep as unknown as WorkflowInlineStep<TStateOut, RegisteredAppCtx, TSignals> })
      : options.steps

  if (!Array.isArray(resolvedSteps) || resolvedSteps.length === 0) {
    throw defError(`Workflow "${options.id}" must declare at least one step.`)
  }

  const stepIds: string[] = []
  const stepSet = new Set<string>()
  type TResolvedSteps = ResolvedWorkflowSteps<TFlatSteps, TInlineSteps>
  const normalizedSteps = new Map<
    string,
    AnyStepDefinition<InferStepsAppCtx<TResolvedSteps>, StepIdsOfTuple<TResolvedSteps>[number]>
  >()

  for (const rawStep of resolvedSteps) {
    if (!rawStep || typeof rawStep !== "object") {
      throw defError(`Workflow "${options.id}" contains an invalid step definition.`)
    }
    const stepId = rawStep.id
    if (!stepId || !ID_RE.test(stepId)) {
      throw defError(`Workflow "${options.id}" contains invalid step id "${String(stepId)}".`)
    }
    if (stepSet.has(stepId)) {
      throw defError(`Workflow "${options.id}" contains duplicate step id "${stepId}".`)
    }
    validateStepConfig(stepId, rawStep)
    stepSet.add(stepId)
    stepIds.push(stepId)
  }

  const maxTransitions = options.maxTransitions ?? DEFAULT_MAX_TRANSITIONS
  if (!Number.isInteger(maxTransitions) || maxTransitions < 1) {
    throw defError(`Workflow "${options.id}" maxTransitions must be a positive integer.`)
  }
  if (options.key !== undefined && typeof options.key !== "function") {
    throw defError(`Workflow "${options.id}" key must be a function.`)
  }
  const rawOverlap: unknown = options.overlap === undefined ? (options.key ? "reject" : "allow") : options.overlap
  if (typeof rawOverlap !== "string" || !VALID_OVERLAPS.has(rawOverlap)) {
    throw defError(
      `Workflow "${options.id}" overlap must be one of "reject", "queue", or "allow", received "${String(rawOverlap)}".`
    )
  }
  const overlap = rawOverlap as WorkflowOverlap
  const schedules = normalizeSchedules(options.id, options.schedule, options.key !== undefined)

  const defaults: WorkflowDefaults<StepIdsOfTuple<TResolvedSteps>[number]> = {
    maxAttempts: options.defaults?.maxAttempts ?? DEFAULT_MAX_ATTEMPTS,
    maxVisits: options.defaults?.maxVisits ?? DEFAULT_MAX_VISITS,
    onExhausted: (normalizeExhaustedPolicy(options.defaults?.onExhausted) ?? "fail") as ExhaustedPolicy<
      StepIdsOfTuple<TResolvedSteps>[number]
    >,
  }
  if (!Number.isInteger(defaults.maxAttempts) || defaults.maxAttempts < 1) {
    throw defError(`Workflow "${options.id}" defaults.maxAttempts must be a positive integer.`)
  }
  if (!Number.isInteger(defaults.maxVisits) || defaults.maxVisits < 1) {
    throw defError(`Workflow "${options.id}" defaults.maxVisits must be a positive integer.`)
  }
  validateExhaustedPolicy(defaults.onExhausted, stepSet, `Workflow "${options.id}" defaults`)
  validateSignalSchemas(options.signals, `Workflow "${options.id}"`)

  for (const rawStep of resolvedSteps) {
    validateExhaustedPolicy(rawStep.onExhausted, stepSet, `Step "${rawStep.id}" in workflow "${options.id}"`)
    normalizedSteps.set(rawStep.id, {
      ...rawStep,
      ...(rawStep.onExhausted !== undefined ? { onExhausted: normalizeExhaustedPolicy(rawStep.onExhausted) } : {}),
    })
  }

  const steps = stepIds as unknown as StepIdsOfTuple<TResolvedSteps>
  const stepMap = Object.fromEntries(normalizedSteps.entries()) as Readonly<
    Record<
      StepIdsOfTuple<TResolvedSteps>[number],
      AnyStepDefinition<InferStepsAppCtx<TResolvedSteps>, StepIdsOfTuple<TResolvedSteps>[number]>
    >
  >

  return {
    id: options.id,
    version,
    state: options.state,
    steps,
    stepMap,
    maxTransitions,
    ...(options.key
      ? {
          key: options.key as unknown as (args: {
            readonly input: InferStepsWorkflowInputOutput<TResolvedSteps>
            readonly state: DeepReadonly<TStateOut>
          }) => string | null,
        }
      : {}),
    overlap,
    schedules,
    ...(options.signals !== undefined ? { signals: { ...options.signals } } : {}),
    defaults,
    ...(options.meta ? { meta: { ...options.meta } } : {}),
    toGraph: () =>
      buildWorkflowGraph(
        { id: options.id, version, maxTransitions, overlap, steps: stepIds, schedules, meta: options.meta },
        stepMap
      ),
  }
}
