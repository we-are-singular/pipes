import type { StandardSchemaV1 } from "@standard-schema/spec"
import type { Draft, Patch as ImmerPatch } from "immer"
import type { RegisteredStepMeta, RegisteredWorkflowMeta } from "./context.js"

/** Declarative Standard Schema v1 validators for `waitFor(...)` signals, keyed by signal name. */
export type SignalSchemas = Readonly<Record<string, StandardSchemaV1>>

/** Type-only phantom key carrying a step's validated input type (`InferOutput<TInputSchema>` or `void`). */
export const PIPE_STEP_INPUT_BRAND = Symbol.for("pipes/step-input")

/** Type-only phantom key carrying a step's accepted raw input type (`InferInput<TInputSchema>` or `void`). */
export const PIPE_STEP_RAW_INPUT_BRAND = Symbol.for("pipes/step-raw-input")

/** Type-only phantom key carrying a step's validated output type (`InferOutput<TOutputSchema>` or inferred `run` return). */
export const PIPE_STEP_OUTPUT_BRAND = Symbol.for("pipes/step-output")

/** Compile-time deep readonly view of workflow state (frozen at runtime by Immer). */
export type DeepReadonly<T> = T extends (...args: unknown[]) => unknown
  ? T
  : T extends readonly (infer U)[]
    ? readonly DeepReadonly<U>[]
    : T extends object
      ? { readonly [K in keyof T]: DeepReadonly<T[K]> }
      : T

/**
 * Update workflow state via shallow partial object or Immer mutable draft recipe.
 * Draft recipes mutate in place and return `undefined` (implicit block-body void) so structural
 * state-slice steps never return a replacement root object.
 */
export type StatePatch<TState extends object = Record<string, unknown>> =
  | Partial<TState>
  | ((draft: Draft<TState>) => undefined)

/** Alias of `StatePatch` emphasizing structural state-slice draft mutators (`void`-only). */
export type SliceStatePatch<TStepState extends object = Record<string, unknown>> = StatePatch<TStepState>

/** Execution phase of one step attempt (`"run"` runs input/run/output/pipe; `"pipe"` skips `run()` on wait wakeup). */
export type StepExecutionPhase = "run" | "pipe"

/** The statuses of a run that still has work ahead of it. */
export const ACTIVE_RUN_STATUSES = ["pending", "running", "waiting", "sleeping"] as const

/** The statuses of a run that will never move again. */
export const TERMINAL_RUN_STATUSES = ["completed", "stopped", "failed", "canceled"] as const

/** Every status a run can be in. Derived from the two lists, so none is declared in only one place. */
export type RunStatus = (typeof ACTIVE_RUN_STATUSES)[number] | (typeof TERMINAL_RUN_STATUSES)[number]

/** Per-workflow overlap policy for runs sharing `(namespaceId, workflowId, externalKey)`. */
export type WorkflowOverlap = "reject" | "queue" | "allow"

export type WaitTimeoutPolicy<TStepId extends string = string> = "fail" | "retry" | { readonly goto: TStepId }

export type ExhaustedPolicy<TStepId extends string = string> =
  | "fail"
  | { readonly waitFor: string; readonly meta?: Readonly<Record<string, unknown>> }
  | { readonly goto: TStepId }

export interface StepRetryPolicy {
  /** Total attempts including the initial run (`1` disables automatic retries). */
  readonly maximumAttempts: number
  /** Initial backoff delay in milliseconds (default: `1_000`). */
  readonly initialIntervalMs?: number
  /** Exponential multiplier between retries (default: `2`). */
  readonly backoffCoefficient?: number
  /** Cap on backoff delay in milliseconds (default: `60_000`). */
  readonly maximumIntervalMs?: number
}

export interface WaitInfo {
  readonly signal: string
  readonly stepId: string
  readonly waitKey: string
  readonly meta?: Readonly<Record<string, unknown>>
  readonly requestedAt: string
  readonly expiresAt: string | null
}

export interface RunError {
  readonly code: string
  readonly message: string
  readonly stepId: string | null
  readonly retryable: boolean
}

/** Named sub-operation timing recorded during a step attempt. */
export interface StepSpan {
  readonly name: string
  readonly durationMs: number
  readonly attrs?: Readonly<Record<string, unknown>>
}

/** Framework-agnostic telemetry recorded for a single step attempt. */
export interface StepMetrics {
  readonly durationMs?: number
  /** Additive numeric counters rolled up into `RunMetrics.counters` (e.g. `inputTokens`, `rowsProcessed`). */
  readonly counters?: Readonly<Record<string, number>>
  readonly spans?: readonly StepSpan[]
  readonly meta?: Readonly<Record<string, unknown>>
}

/** Rolled-up aggregate metrics across all step attempts in a `PipeRun`. */
export interface RunMetrics {
  readonly durationMs: number
  readonly stepCount: number
  readonly counters: Readonly<Record<string, number>>
}

/** Single workflow run record returned by `PipeClient` and `GET /v1/runs/:runId`. */
export interface PipeRun<
  TState extends object = Record<string, unknown>,
  TStepId extends string = string,
  TInput = unknown,
  TOutput = unknown,
> {
  readonly id: string
  readonly workflowId: string
  readonly workflowVersion: string
  readonly externalKey: string | null
  readonly retriedFromRunId: string | null
  /** OpenWorkflow schedule ID when triggered by a cron schedule, or `null` for manual/retried runs. */
  readonly scheduleId: string | null
  /** Step boundary after which outgoing transitions halt the run with `status: "stopped"`, or `null`. */
  readonly stopAfter: TStepId | null
  readonly status: RunStatus
  readonly currentStep: TStepId | null
  readonly state: DeepReadonly<TState>
  /** Immutable workflow primer input passed at trigger/retry time, or `null`. */
  readonly input: TInput | null
  /** Final step output when the run reached `"completed"` or `"stopped"`, or `null`. */
  readonly output: TOutput | null
  readonly waiting: WaitInfo | null
  readonly error: RunError | null
  readonly metrics: RunMetrics
  readonly totalTransitions: number
  readonly stepVisits: Readonly<Record<string, number>>
  readonly transitionSeq: number
  readonly createdAt: string
  readonly startedAt: string | null
  readonly updatedAt: string
  readonly finishedAt: string | null
}

/** One durable step execution row persisted in `pipes_step_attempts`. */
export interface StepAttemptRecord<TStepId extends string = string> {
  readonly id: string
  readonly runId: string
  readonly stepId: TStepId
  readonly stepKey: string
  readonly visit: number
  readonly attempt: number
  readonly infraAttempt: number
  readonly waitEpoch: number
  readonly status: "running" | "succeeded" | "waiting" | "sleeping" | "failed" | "canceled"
  readonly directive: "next" | "done" | "goto" | "retry" | "wait" | "fail" | null
  /** Clean JSON input payload passed into this step attempt, or `null`. */
  readonly input: unknown
  /** Clean JSON output produced by `step.run()` (never raw `DurableStepOutcome`), or `null`. */
  readonly output: unknown
  readonly metrics: StepMetrics | null
  readonly errorCode: string | null
  readonly errorMessage: string | null
  readonly startedAt: string
  readonly finishedAt: string | null
}

/** One entry in the deterministic per-run step execution history ledger (`ok`-discriminated). */
export type StepHistoryEntry<TInput = unknown, TOutput = unknown> =
  | {
      readonly ok: true
      readonly status: "succeeded"
      readonly stepId: string
      readonly visit: number
      readonly attempt: number
      readonly infraAttempt: number
      readonly input: TInput
      readonly output: TOutput
      readonly error: null
      readonly metrics: StepMetrics | null
    }
  | {
      readonly ok: false
      readonly status: "failed" | "waiting" | "sleeping" | "canceled"
      readonly stepId: string
      readonly visit: number
      readonly attempt: number
      readonly infraAttempt: number
      readonly input: TInput
      readonly output: undefined
      readonly error: RunError | null
      readonly metrics: StepMetrics | null
    }

/** Structural handle accepted by `history.last(step)` and `history.all(step)` (satisfied by every `StepDefinition`). */
export interface StepRef<TId extends string = string, TInput = unknown, TOutput = unknown> {
  readonly id: TId
  readonly [PIPE_STEP_INPUT_BRAND]?: readonly [TInput]
  readonly [PIPE_STEP_OUTPUT_BRAND]?: readonly [TOutput]
}

type StepRefInput<TRef> = TRef extends { readonly [PIPE_STEP_INPUT_BRAND]?: readonly [unknown] }
  ? NonNullable<TRef[typeof PIPE_STEP_INPUT_BRAND]>[0]
  : unknown

type StepRefOutput<TRef> = TRef extends { readonly [PIPE_STEP_OUTPUT_BRAND]?: readonly [unknown] }
  ? NonNullable<TRef[typeof PIPE_STEP_OUTPUT_BRAND]>[0]
  : unknown

type HistoryEntryForRef<TRef extends StepRef> = StepHistoryEntry<StepRefInput<TRef>, StepRefOutput<TRef>>

type StepRefById<TSteps extends readonly StepRef[], TId extends string> = Extract<TSteps[number], { readonly id: TId }>

type HistoryEntryForId<TSteps extends readonly StepRef[], TId extends string> = [StepRefById<TSteps, TId>] extends [
  never,
]
  ? StepHistoryEntry
  : HistoryEntryForRef<StepRefById<TSteps, TId>>

/** Minimal 2-method read-only execution ledger exposed on `StepRunContext` and `StepPipeContext`. */
export interface StepHistory<TSteps extends readonly StepRef[] = readonly StepRef[]> {
  /** Return the latest entry for `step` (by `StepDefinition` ref or step ID string), or the latest entry in the run. */
  last<const TRef extends StepRef>(step: TRef): HistoryEntryForRef<TRef> | undefined
  last<const TId extends TSteps[number]["id"]>(step: TId): HistoryEntryForId<TSteps, TId> | undefined
  last(step?: string): StepHistoryEntry | undefined

  /** Return all chronological entries for `step` (by `StepDefinition` ref or step ID string), or all entries in the run. */
  all<const TRef extends StepRef>(step: TRef): readonly HistoryEntryForRef<TRef>[]
  all<const TId extends TSteps[number]["id"]>(step: TId): readonly HistoryEntryForId<TSteps, TId>[]
  all(step?: string): readonly StepHistoryEntry[]
}

/** Append-only path and Immer diff ledger entry persisted in `pipes_transitions`. */
export interface TransitionRecord<TStepId extends string = string> {
  readonly id: string
  readonly runId: string
  readonly seq: number
  readonly stepKey: string | null
  readonly fromStep: TStepId | null
  readonly toStep: TStepId | null
  readonly fromStatus: RunStatus | null
  readonly toStatus: RunStatus
  readonly outcome:
    | "created"
    | "next"
    | "done"
    | "stopped"
    | "goto"
    | "retry"
    | "infra_retry"
    | "wait"
    | "signal_received"
    | "wait_timeout"
    | "sleep"
    | "exhausted"
    | "fail"
    | "cancel"
  readonly visit: number
  readonly attempt: number
  readonly patches: readonly ImmerPatch[] | null
  readonly note: string | null
  readonly metrics: StepMetrics | null
  readonly createdAt: string
}

export interface WorkflowGraphNode {
  readonly id: string
  readonly index: number
  readonly label?: string
  readonly meta?: RegisteredStepMeta
  readonly maxAttempts?: number
  readonly maxVisits?: number
  readonly timeoutMs?: number
}

export interface WorkflowGraphEdge {
  readonly from: string
  readonly to: string
  readonly kind: "next" | "exhausted"
}

/** Read-only schedule metadata exposed on `WorkflowGraph` (never carries `input` or `state` payloads). */
export interface WorkflowScheduleInfo {
  readonly id: string
  readonly cron: string
  readonly timezone: string
}

export interface WorkflowGraph {
  readonly id: string
  readonly version: string
  readonly maxTransitions: number
  readonly overlap: WorkflowOverlap
  readonly steps: readonly WorkflowGraphNode[]
  readonly edges: readonly WorkflowGraphEdge[]
  readonly schedules?: readonly WorkflowScheduleInfo[]
  readonly meta?: RegisteredWorkflowMeta
}

/** JSON-serializable directive metadata stripped of symbols, functions, and schemas. */
export type ResolvedDirective<TStepId extends string = string> =
  | { readonly kind: "next"; readonly delayMs: number | null; readonly note: string | null }
  | { readonly kind: "done"; readonly note: string | null }
  | {
      readonly kind: "goto"
      readonly to: TStepId
      readonly hasInput: boolean
      readonly input?: unknown
      readonly delayMs: number | null
      readonly note: string | null
    }
  | {
      readonly kind: "retry"
      readonly hasInput: boolean
      readonly input?: unknown
      readonly delayMs: number | null
      readonly note: string | null
    }
  | {
      readonly kind: "wait"
      readonly signal: string
      readonly meta?: Readonly<Record<string, unknown>>
      readonly timeoutMs: number
      readonly onTimeout: WaitTimeoutPolicy<TStepId>
    }
  | {
      readonly kind: "fail"
      readonly code: string
      readonly message: string
      readonly note: string | null
    }

/**
 * Internal JSON-serializable outcome crossing OpenWorkflow's `step.run` memoization boundary.
 * Contains zero JS Symbols and zero functions (patches are applied and validated inside the step).
 */
export type DurableStepOutcome<TState extends object = Record<string, unknown>, TStepId extends string = string> =
  | {
      readonly kind: "directive"
      readonly phase: StepExecutionPhase
      readonly directive: ResolvedDirective<TStepId>
      readonly input?: unknown
      readonly output?: unknown
      readonly state: TState
      readonly patches: readonly ImmerPatch[]
      readonly metrics: StepMetrics | null
    }
  | {
      readonly kind: "infra_retry"
      readonly phase?: StepExecutionPhase
      readonly input?: unknown
      readonly output?: unknown
      readonly delayMs: number
      readonly error: RunError
      readonly metrics: StepMetrics | null
    }
  | {
      readonly kind: "shutdown_yield"
      readonly phase?: StepExecutionPhase
      readonly input?: unknown
      readonly metrics: StepMetrics | null
    }
  | {
      readonly kind: "aborted"
      readonly phase?: StepExecutionPhase
      readonly input?: unknown
      readonly reason: "cancel" | "lease_lost"
      readonly metrics: StepMetrics | null
    }
  | {
      readonly kind: "failed"
      readonly phase?: StepExecutionPhase
      readonly input?: unknown
      readonly output?: unknown
      readonly error: RunError
      readonly metrics: StepMetrics | null
    }
