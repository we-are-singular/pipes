import type { StandardSchemaV1 } from "@standard-schema/spec"
import type { RegisteredAppCtx } from "./context.js"
import type { BrandedPipeDirective, StepDirective } from "./directives.js"
import { PipeError } from "./errors.js"
import {
  ID_RE,
  createStepDefinition,
  normalizeExhaustedPolicy,
  validateSignalSchemas,
  validateStepConfig,
  type PIPE_STEP_GOTO_BRAND,
  type PIPE_STEP_SIGNALS_BRAND,
  type DecidedStepConfig,
  type DirectStepConfig,
  type SchemaDecidedStepConfig,
  type StepBaseConfig,
  type StepDefinition,
  type StepGotoUnion,
} from "./step.js"
import type {
  DeepReadonly,
  ExhaustedPolicy,
  SignalSchemas,
  StatePatch,
  WorkflowGraph,
  WorkflowGraphEdge,
  WorkflowGraphNode,
} from "./types.js"

export const DEFAULT_MAX_TRANSITIONS = 25
export const DEFAULT_MAX_ATTEMPTS = 3
export const DEFAULT_MAX_VISITS = 5

/** Type-only contravariant phantom brand ensuring `PipeServer`'s `ctx` satisfies every workflow's `TAppCtx`. */
declare const PIPE_WORKFLOW_CTX_BRAND: unique symbol
/** Type-only phantom brand carrying step-scoped `signals` maps so `PipeClient.signal` and `InferSignalPayload` type them. */
declare const PIPE_WORKFLOW_STEP_SIGNALS_BRAND: unique symbol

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

/** Executable workflow definition registered on `PipeServer`, `PipeApi`, and `PipeClient`. */
export interface WorkflowDefinition<
  TStateOut extends object = Record<string, unknown>,
  TAppCtx = RegisteredAppCtx,
  TStepIds extends readonly string[] = readonly string[],
  TId extends string = string,
  TStateIn = TStateOut,
  TSignals extends SignalSchemas | undefined = SignalSchemas | undefined,
  TStepSignals extends SignalSchemas | undefined = SignalSchemas | undefined,
> {
  readonly [PIPE_WORKFLOW_CTX_BRAND]?: (ctx: WorkflowCtxBrandInput<TAppCtx>) => void
  readonly [PIPE_WORKFLOW_STEP_SIGNALS_BRAND]?: readonly [TStepSignals]
  readonly id: TId
  readonly version: string
  readonly state: StandardSchemaV1<TStateIn, TStateOut>
  readonly steps: TStepIds
  readonly stepMap: Readonly<Record<TStepIds[number], StepDefinition<TStateOut, TAppCtx, TStepIds[number], unknown>>>
  readonly maxTransitions: number
  readonly concurrencyKey?: (state: DeepReadonly<TStateOut>) => string | null
  readonly signals?: TSignals
  readonly defaults: WorkflowDefaults<TStepIds[number]>
  readonly meta?: Readonly<Record<string, unknown>>
  toGraph(): WorkflowGraph
}

/**
 * Any executable workflow compatible with `TAppCtx`, whatever its state schema, step IDs, or signals.
 * Context-free workflows (`Record<string, never>`) can also run on servers with a richer `TAppCtx`.
 */
// oxlint-disable-next-line typescript/no-explicit-any
export type AnyWorkflowDefinition<TAppCtx = any> =
  // oxlint-disable-next-line typescript/no-explicit-any
  | WorkflowDefinition<any, TAppCtx, any, string, any, any, any>
  // oxlint-disable-next-line typescript/no-explicit-any
  | WorkflowDefinition<any, Record<string, never>, any, string, any, any, any>

/** Inline `step(id, config)` helper passed to `defineWorkflow({ steps: ({ step }) => [...] })`. */
export interface WorkflowInlineStep<TState extends object, TAppCtx = RegisteredAppCtx> {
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
    id: TId,
    config: SchemaDecidedStepConfig<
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
    id: TId,
    config: DecidedStepConfig<TState, TAppCtx, string, TRunResult, TDecideResult, TExhaustedGoto, TId, TSignals>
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
    id: TId,
    config: DirectStepConfig<TState, TAppCtx, string, TRunResult, TExhaustedGoto, TId, TSignals>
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

export interface WorkflowInlineHelpers<TState extends object, TAppCtx = RegisteredAppCtx> {
  readonly step: WorkflowInlineStep<TState, TAppCtx>
}

/** Step definition compatible with `TStateOut` (either matching the workflow state or stateless). */
// oxlint-disable-next-line typescript/no-explicit-any
type AnyStepForState<TStateOut extends object> =
  // oxlint-disable-next-line typescript/no-explicit-any
  | StepDefinition<TStateOut, any, string, any, string, string, SignalSchemas | undefined>
  // oxlint-disable-next-line typescript/no-explicit-any
  | StepDefinition<Record<string, unknown>, any, string, any, string, string, SignalSchemas | undefined>

type StepIdsOfTuple<TSteps extends readonly { readonly id: string }[]> = {
  readonly [K in keyof TSteps]: TSteps[K] extends { readonly id: infer TId extends string } ? TId : never
}

/** Keeps string literal types and strips wide `string` so dynamic targets pass compile-time validation. */
type LiteralOnly<T extends string> = string extends T ? never : T

type StepGotoOfDef<TStep> = TStep extends { readonly [PIPE_STEP_GOTO_BRAND]?: readonly [string] }
  ? LiteralOnly<NonNullable<TStep[typeof PIPE_STEP_GOTO_BRAND]>[0]>
  : never

type CollectStepsGoto<TSteps extends readonly unknown[]> = StepGotoOfDef<TSteps[number]>

type ConcreteSignalMap<T> =
  T extends Readonly<Record<string, StandardSchemaV1>> ? (string extends keyof T ? never : T) : never

/** Extracts concrete step-scoped `signals` maps so they flow into `PipeClient.signal` and `InferSignalPayload`. */
type StepSignalsOf<TStep> = TStep extends { readonly [PIPE_STEP_SIGNALS_BRAND]?: readonly [SignalSchemas | undefined] }
  ? ConcreteSignalMap<NonNullable<TStep[typeof PIPE_STEP_SIGNALS_BRAND]>[0]>
  : never

type CollectStepSignals<TSteps extends readonly unknown[]> = [StepSignalsOf<TSteps[number]>] extends [never]
  ? undefined
  : StepSignalsOf<TSteps[number]>

/** Extracts a step's required application context, ignoring the `Record<string, never>` context-free sentinel. */
type StepAppCtxOf<TStep> =
  // oxlint-disable-next-line typescript/no-explicit-any
  TStep extends StepDefinition<any, infer TCtx, any, any, any, any, any>
    ? [Record<string, never>] extends [TCtx]
      ? never
      : TCtx
    : never

type UnionToIntersection<U> = (U extends unknown ? (arg: U) => void : never) extends (arg: infer I) => void ? I : never

type InferStepsAppCtx<TSteps extends readonly unknown[]> = [StepAppCtxOf<TSteps[number]>] extends [never]
  ? RegisteredAppCtx
  : UnionToIntersection<StepAppCtxOf<TSteps[number]>>

type InvalidGotoTargets<TDeclaredIds extends string, TGoto extends string> = Exclude<LiteralOnly<TGoto>, TDeclaredIds>

/** Emits a single labeled compile-time error when any literal `goto()` target is not a declared step ID. */
type ValidateWorkflowGoto<TDeclaredIds extends string, TGoto extends string> = [
  InvalidGotoTargets<NoInfer<TDeclaredIds>, NoInfer<TGoto>>,
] extends [never]
  ? unknown
  : Readonly<
      Record<`Unknown goto() target step(s): ${InvalidGotoTargets<NoInfer<TDeclaredIds>, NoInfer<TGoto>>}`, never>
    >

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

export interface WorkflowOptions<
  TStateOut extends object,
  TStateIn,
  TId extends string,
  TSignals extends SignalSchemas | undefined,
  TSteps extends readonly AnyStepForState<TStateOut>[],
  TDefaultExhaustedGoto extends string = never,
> {
  readonly id: TId
  /** Workflow schema/logic version passed to OpenWorkflow (default: `"1"`). */
  readonly version?: string
  readonly state: StandardSchemaV1<TStateIn, TStateOut>
  /**
   * Ordered steps as an array (`[intake, draft, review]`) or an inline callback
   * (`({ step }) => [step("draft", ...), step("review", ...)]`).
   */
  readonly steps: TSteps | ((helpers: WorkflowInlineHelpers<NoInfer<TStateOut>, RegisteredAppCtx>) => TSteps)
  /** Hard safety cap on total transitions across one run (default: `25`). */
  readonly maxTransitions?: number
  /** Optional entity lock key derived from initial state to serialize concurrent runs per entity. */
  readonly concurrencyKey?: (state: DeepReadonly<NoInfer<TStateOut>>) => string | null
  /** Declarative signal payload schemas keyed by signal name, validated deterministically on any worker node. */
  readonly signals?: TSignals
  readonly defaults?: Partial<WorkflowDefaults<TDefaultExhaustedGoto>>
  readonly meta?: Readonly<Record<string, unknown>>
}

function defError(message: string): PipeError {
  return new PipeError(message, { code: "definition_error" })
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
    readonly steps: readonly string[]
    readonly meta?: Readonly<Record<string, unknown>>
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

  return {
    id: spec.id,
    version: spec.version,
    maxTransitions: spec.maxTransitions,
    steps,
    edges,
    ...(spec.meta ? { meta: spec.meta } : {}),
  }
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
  const TSteps extends readonly AnyStepForState<NoInfer<TStateOut>>[] = readonly AnyStepForState<NoInfer<TStateOut>>[],
  const TDefaultExhaustedGoto extends string = never,
>(
  options: WorkflowOptions<TStateOut, TStateIn, TId, TSignals, TSteps, TDefaultExhaustedGoto> &
    ValidateWorkflowState<TStateOut> &
    ValidateNonEmptySteps<TSteps> &
    ValidateWorkflowGoto<StepIdsOfTuple<TSteps>[number], CollectStepsGoto<TSteps> | LiteralOnly<TDefaultExhaustedGoto>>
): WorkflowDefinition<
  TStateOut,
  InferStepsAppCtx<TSteps>,
  StepIdsOfTuple<TSteps>,
  TId,
  TStateIn,
  TSignals,
  CollectStepSignals<TSteps>
> {
  if (!options.id || !ID_RE.test(options.id)) throw defError(`Invalid workflow id "${options.id}".`)
  const version = (options.version ?? "1").trim()
  if (!version) throw defError(`Workflow "${options.id}" version must be non-empty.`)

  const inlineStep = (id: string, config: Record<string, unknown>) =>
    createStepDefinition({ ...config, id } as unknown as StepDefinition<
      object,
      unknown,
      string,
      unknown,
      string,
      string
    >)

  const resolvedSteps =
    typeof options.steps === "function"
      ? options.steps({ step: inlineStep as unknown as WorkflowInlineStep<TStateOut, RegisteredAppCtx> })
      : options.steps

  if (!Array.isArray(resolvedSteps) || resolvedSteps.length === 0) {
    throw defError(`Workflow "${options.id}" must declare at least one step.`)
  }

  const stepIds: string[] = []
  const stepSet = new Set<string>()
  const normalizedSteps = new Map<
    string,
    StepDefinition<TStateOut, InferStepsAppCtx<TSteps>, StepIdsOfTuple<TSteps>[number], unknown>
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

  const defaults: WorkflowDefaults<StepIdsOfTuple<TSteps>[number]> = {
    maxAttempts: options.defaults?.maxAttempts ?? DEFAULT_MAX_ATTEMPTS,
    maxVisits: options.defaults?.maxVisits ?? DEFAULT_MAX_VISITS,
    onExhausted: (normalizeExhaustedPolicy(options.defaults?.onExhausted) ?? "fail") as ExhaustedPolicy<
      StepIdsOfTuple<TSteps>[number]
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

  const steps = stepIds as unknown as StepIdsOfTuple<TSteps>
  const stepMap = Object.fromEntries(normalizedSteps.entries()) as Readonly<
    Record<
      StepIdsOfTuple<TSteps>[number],
      StepDefinition<TStateOut, InferStepsAppCtx<TSteps>, StepIdsOfTuple<TSteps>[number], unknown>
    >
  >

  return {
    id: options.id,
    version,
    state: options.state,
    steps,
    stepMap,
    maxTransitions,
    ...(options.concurrencyKey ? { concurrencyKey: options.concurrencyKey } : {}),
    ...(options.signals !== undefined ? { signals: { ...options.signals } } : {}),
    defaults,
    ...(options.meta ? { meta: { ...options.meta } } : {}),
    toGraph: () =>
      buildWorkflowGraph({ id: options.id, version, maxTransitions, steps: stepIds, meta: options.meta }, stepMap),
  }
}
