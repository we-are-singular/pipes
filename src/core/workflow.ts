import type { StandardSchemaV1 } from "@standard-schema/spec"
import type { BrandedPipeDirective } from "./directives.js"
import { PipeError } from "./errors.js"
import {
  defineStep,
  normalizeExhaustedPolicy,
  validateSignalSchemas,
  validateStepConfig,
  type BoundDefineStep,
  type DecidedStepConfig,
  type DirectStepConfig,
  type SchemaDecidedStepConfig,
  type StepBaseConfig,
  type StepDefinition,
} from "./step.js"
import type {
  DeepReadonly,
  ExhaustedPolicy,
  SignalSchemas,
  WorkflowGraph,
  WorkflowGraphEdge,
  WorkflowGraphNode,
} from "./types.js"

const WORKFLOW_ID_RE = /^[a-z0-9][a-z0-9._-]{0,119}$/i

export const DEFAULT_MAX_TRANSITIONS = 25
export const DEFAULT_MAX_ATTEMPTS = 3
export const DEFAULT_MAX_VISITS = 5

export interface WorkflowDefaults<TStepId extends string = string> {
  readonly maxAttempts: number
  readonly maxVisits: number
  readonly onExhausted: ExhaustedPolicy<TStepId>
}

export interface WorkflowSpecOptions<
  TState extends Record<string, unknown>,
  TStepIds extends readonly [string, ...string[]],
> {
  readonly id: string
  /** Workflow schema/logic version passed to OpenWorkflow (default: `"1"`). */
  readonly version?: string
  readonly state: StandardSchemaV1<unknown, TState>
  readonly steps: TStepIds
  /** Hard safety cap on total transitions across one run (default: `25`). */
  readonly maxTransitions?: number
  /** Optional entity lock key derived from initial state to serialize concurrent runs per entity. */
  readonly concurrencyKey?: (state: DeepReadonly<TState>) => string | null
  /** Declarative signal payload schemas keyed by signal name, validated deterministically on any worker node. */
  readonly signals?: SignalSchemas
  readonly defaults?: Partial<WorkflowDefaults<TStepIds[number]>>
  readonly meta?: Readonly<Record<string, unknown>>
}

/** Pure TypeScript workflow contract safe to import in web apps and `PipeApi` (zero step code). */
export interface WorkflowSpec<
  TState extends Record<string, unknown> = Record<string, unknown>,
  TStepIds extends readonly string[] = readonly string[],
> {
  readonly id: string
  readonly version: string
  readonly state: StandardSchemaV1<unknown, TState>
  readonly steps: TStepIds
  readonly maxTransitions: number
  readonly concurrencyKey?: (state: DeepReadonly<TState>) => string | null
  readonly signals?: SignalSchemas
  readonly defaults: WorkflowDefaults<TStepIds[number]>
  readonly meta?: Readonly<Record<string, unknown>>
  toGraph(): WorkflowGraph
}

/** Executable workflow definition registered on `PipeServer`. */
export interface WorkflowDefinition<
  TState extends Record<string, unknown> = Record<string, unknown>,
  TAppCtx = unknown,
  TStepIds extends readonly string[] = readonly string[],
> extends WorkflowSpec<TState, TStepIds> {
  readonly stepMap: Readonly<Record<TStepIds[number], StepDefinition<TState, TAppCtx, TStepIds[number], unknown>>>
}

/**
 * Any `WorkflowSpec`, whatever its state type and step ids. The state type only appears in
 * contravariant positions (`concurrencyKey`), so a concrete spec is not assignable to the defaulted
 * `WorkflowSpec`, and erasing it takes `any`.
 */
// oxlint-disable-next-line typescript/no-explicit-any
export type AnyWorkflowSpec = WorkflowSpec<any, any>

type MissingSteps<Declared extends string, Provided extends string> = Exclude<Declared, Provided>

/** Pure-TS `WorkflowSpec` extended with typed `.step()` and `.build()` helpers. */
export interface WorkflowBuilder<
  TState extends Record<string, unknown>,
  TAppCtx,
  TStepIds extends readonly [string, ...string[]],
> extends WorkflowSpec<TState, TStepIds> {
  step<const TId extends TStepIds[number], TOutputSchema extends StandardSchemaV1>(
    id: TId,
    config: SchemaDecidedStepConfig<TState, TAppCtx, TStepIds[number], TOutputSchema>
  ): StepDefinition<TState, TAppCtx, TStepIds[number], StandardSchemaV1.InferOutput<TOutputSchema>, TId>
  step<const TId extends TStepIds[number], TRunResult>(
    id: TId,
    config: DecidedStepConfig<TState, TAppCtx, TStepIds[number], TRunResult>
  ): StepDefinition<TState, TAppCtx, TStepIds[number], Exclude<Awaited<TRunResult>, BrandedPipeDirective>, TId>
  step<const TId extends TStepIds[number]>(
    id: TId,
    config: DirectStepConfig<TState, TAppCtx, TStepIds[number]>
  ): StepDefinition<TState, TAppCtx, TStepIds[number], void, TId>

  build<
    const TProvided extends readonly StepDefinition<TState, TAppCtx, TStepIds[number], unknown, TStepIds[number]>[],
  >(
    steps: MissingSteps<TStepIds[number], TProvided[number]["id"]> extends never
      ? TProvided
      : readonly ["Missing workflow step(s):", MissingSteps<TStepIds[number], TProvided[number]["id"]>]
  ): WorkflowDefinition<TState, TAppCtx, TStepIds>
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
  spec: Pick<WorkflowSpec, "id" | "version" | "maxTransitions" | "steps" | "meta">,
  stepMap?: Readonly<Record<string, StepBaseConfig<string>>>
): WorkflowGraph {
  const steps: WorkflowGraphNode[] = spec.steps.map((id, index) => {
    const def = stepMap?.[id]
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
  if (stepMap) {
    for (const id of spec.steps) {
      const exhausted = stepMap[id]?.onExhausted
      if (exhausted && typeof exhausted === "object" && "goto" in exhausted) {
        edges.push({ from: id, to: exhausted.goto, kind: "exhausted" })
      }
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
 * Declare a pure-TS workflow spec and builder bound to `TAppCtx`.
 * Safe to share between web/API packages and workers.
 */
export function definePipeWorkflowSpec<
  TState extends Record<string, unknown>,
  const TStepIds extends readonly [string, ...string[]],
  TAppCtx = Record<string, never>,
>(options: WorkflowSpecOptions<TState, TStepIds>): WorkflowBuilder<TState, TAppCtx, TStepIds> {
  if (!options.id || !WORKFLOW_ID_RE.test(options.id)) throw defError(`Invalid workflow id "${options.id}".`)
  const version = (options.version ?? "1").trim()
  if (!version) throw defError(`Workflow "${options.id}" version must be non-empty.`)
  if (!Array.isArray(options.steps) || options.steps.length === 0) {
    throw defError(`Workflow "${options.id}" must declare at least one step.`)
  }

  const stepSet = new Set<string>()
  for (const stepId of options.steps) {
    if (!stepId || !WORKFLOW_ID_RE.test(stepId)) {
      throw defError(`Workflow "${options.id}" contains invalid step id "${stepId}".`)
    }
    if (stepSet.has(stepId)) throw defError(`Workflow "${options.id}" contains duplicate step id "${stepId}".`)
    stepSet.add(stepId)
  }

  const maxTransitions = options.maxTransitions ?? DEFAULT_MAX_TRANSITIONS
  if (!Number.isInteger(maxTransitions) || maxTransitions < 1) {
    throw defError(`Workflow "${options.id}" maxTransitions must be a positive integer.`)
  }

  const defaults: WorkflowDefaults<TStepIds[number]> = {
    maxAttempts: options.defaults?.maxAttempts ?? DEFAULT_MAX_ATTEMPTS,
    maxVisits: options.defaults?.maxVisits ?? DEFAULT_MAX_VISITS,
    onExhausted: normalizeExhaustedPolicy(options.defaults?.onExhausted) ?? "fail",
  }
  if (!Number.isInteger(defaults.maxAttempts) || defaults.maxAttempts < 1) {
    throw defError(`Workflow "${options.id}" defaults.maxAttempts must be a positive integer.`)
  }
  if (!Number.isInteger(defaults.maxVisits) || defaults.maxVisits < 1) {
    throw defError(`Workflow "${options.id}" defaults.maxVisits must be a positive integer.`)
  }
  validateExhaustedPolicy(defaults.onExhausted, stepSet, `Workflow "${options.id}" defaults`)
  validateSignalSchemas(options.signals, `Workflow "${options.id}"`)

  const steps = [...options.steps] as unknown as TStepIds
  const baseSpec: WorkflowSpec<TState, TStepIds> = {
    id: options.id,
    version,
    state: options.state,
    steps,
    maxTransitions,
    ...(options.concurrencyKey ? { concurrencyKey: options.concurrencyKey } : {}),
    ...(options.signals ? { signals: { ...options.signals } } : {}),
    defaults,
    ...(options.meta ? { meta: { ...options.meta } } : {}),
    toGraph: () => buildWorkflowGraph({ id: options.id, version, maxTransitions, steps, meta: options.meta }),
  }

  const builder = {
    ...baseSpec,
    step(id: TStepIds[number], config: Record<string, unknown>) {
      if (!stepSet.has(id)) throw defError(`Step "${id}" is not declared in workflow "${options.id}".`)
      const rawConfig = { ...config, id } as unknown as StepDefinition<
        TState,
        TAppCtx,
        TStepIds[number],
        unknown,
        typeof id
      >
      validateStepConfig(id, rawConfig)
      validateExhaustedPolicy(rawConfig.onExhausted, stepSet, `Step "${id}" in workflow "${options.id}"`)
      return {
        ...rawConfig,
        ...(rawConfig.onExhausted !== undefined
          ? { onExhausted: normalizeExhaustedPolicy(rawConfig.onExhausted) }
          : {}),
      }
    },
    build(providedSteps: readonly StepDefinition<TState, TAppCtx, TStepIds[number], unknown, TStepIds[number]>[]) {
      const provided = new Map<string, StepDefinition<TState, TAppCtx, TStepIds[number], unknown>>()
      for (const step of providedSteps) {
        if (!stepSet.has(step.id)) throw defError(`Step "${step.id}" is not declared in workflow "${options.id}".`)
        if (provided.has(step.id)) throw defError(`Duplicate step "${step.id}" in workflow "${options.id}".build().`)
        validateStepConfig(step.id, step)
        validateExhaustedPolicy(step.onExhausted, stepSet, `Step "${step.id}" in workflow "${options.id}"`)
        provided.set(step.id, {
          ...step,
          ...(step.onExhausted !== undefined ? { onExhausted: normalizeExhaustedPolicy(step.onExhausted) } : {}),
        })
      }
      const missing = steps.filter(id => !provided.has(id))
      if (missing.length > 0) {
        throw defError(`Workflow "${options.id}" is missing step(s): ${missing.join(", ")}.`)
      }
      const stepMap = Object.fromEntries(provided.entries()) as Readonly<
        Record<TStepIds[number], StepDefinition<TState, TAppCtx, TStepIds[number], unknown>>
      >
      return {
        ...baseSpec,
        stepMap,
        toGraph: () =>
          buildWorkflowGraph({ id: options.id, version, maxTransitions, steps, meta: options.meta }, stepMap),
      }
    },
  }

  return builder as unknown as WorkflowBuilder<TState, TAppCtx, TStepIds>
}

export interface InlineWorkflowOptions<
  TState extends Record<string, unknown>,
  TAppCtx,
  TSteps extends readonly [
    StepDefinition<TState, TAppCtx, string, unknown, string>,
    ...StepDefinition<TState, TAppCtx, string, unknown, string>[],
  ],
> {
  readonly id: string
  readonly version?: string
  readonly state: StandardSchemaV1<unknown, TState>
  readonly steps: TSteps
  readonly maxTransitions?: number
  readonly concurrencyKey?: (state: DeepReadonly<TState>) => string | null
  readonly signals?: SignalSchemas
  readonly defaults?: Partial<WorkflowDefaults<TSteps[number]["id"]>>
  readonly meta?: Readonly<Record<string, unknown>>
}

/** Define a complete executable workflow inline (ideal for single-file apps and scripts). */
export function defineWorkflow<
  TState extends Record<string, unknown>,
  TAppCtx = Record<string, never>,
  const TSteps extends readonly [
    StepDefinition<TState, TAppCtx, string, unknown, string>,
    ...StepDefinition<TState, TAppCtx, string, unknown, string>[],
  ] = readonly [StepDefinition<TState, TAppCtx, string, unknown, string>],
>(
  options: InlineWorkflowOptions<TState, TAppCtx, TSteps>
): WorkflowDefinition<TState, TAppCtx, readonly [TSteps[number]["id"], ...TSteps[number]["id"][]]> {
  if (!Array.isArray(options.steps) || options.steps.length === 0) {
    throw defError(`Workflow "${options.id}" must declare at least one step.`)
  }
  const stepIds = options.steps.map(s => s.id) as unknown as readonly [TSteps[number]["id"], ...TSteps[number]["id"][]]
  const builder = definePipeWorkflowSpec<TState, typeof stepIds, TAppCtx>({ ...options, steps: stepIds })
  return (
    builder.build as unknown as (
      steps: readonly StepDefinition<TState, TAppCtx, string, unknown, string>[]
    ) => WorkflowDefinition<TState, TAppCtx, typeof stepIds>
  )(options.steps)
}

/**
 * Create a project-scoped `pipes` builder pre-bound to your application context `TAppCtx`.
 * Declare once (e.g. `src/pipes.ts`) so every step file infers `ctx` automatically.
 */
export function createPipes<TAppCtx = Record<string, never>>() {
  return {
    workflow<TState extends Record<string, unknown>, const TStepIds extends readonly [string, ...string[]]>(
      options: WorkflowSpecOptions<TState, TStepIds>
    ): WorkflowBuilder<TState, TAppCtx, TStepIds> {
      return definePipeWorkflowSpec<TState, TStepIds, TAppCtx>(options)
    },
    defineStep: defineStep as unknown as BoundDefineStep<TAppCtx>,
    defineWorkflow<
      TState extends Record<string, unknown>,
      const TSteps extends readonly [
        StepDefinition<TState, TAppCtx, string, unknown, string>,
        ...StepDefinition<TState, TAppCtx, string, unknown, string>[],
      ],
    >(
      options: InlineWorkflowOptions<TState, TAppCtx, TSteps>
    ): WorkflowDefinition<TState, TAppCtx, readonly [TSteps[number]["id"], ...TSteps[number]["id"][]]> {
      return defineWorkflow<TState, TAppCtx, TSteps>(options)
    },
  }
}
