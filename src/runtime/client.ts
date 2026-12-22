import { createHash } from "node:crypto"
import type { StandardSchemaV1 } from "@standard-schema/spec"
import type { LoggerClass } from "@we-are-singular/logger"
import { freeze } from "immer"
import { buildHttpPipeClient, type HttpPipeClientOptions } from "../client/http-client.js"
import type { RegisteredWorkflowMeta } from "../core/context.js"
import { getErrorMessage, NonRetriableError, PipeError } from "../core/errors.js"
import {
  applyStatePatch,
  assertJsonSerializable,
  assertJsonValueSerializable,
  isPlainObject,
  validateInitialState,
  validateStandardSchema,
} from "../core/state.js"
import type {
  PipeRun,
  RunStatus,
  StepAttemptRecord,
  TransitionRecord,
  WorkflowGraph,
  WorkflowOverlap,
} from "../core/types.js"
import {
  isStepReachable,
  type AnyWorkflowDefinition,
  type InferWorkflowInput as CoreInferWorkflowInput,
  type InferWorkflowOutput as CoreInferWorkflowOutput,
  type WorkflowDefinition,
  type WorkflowInputOf,
  type WorkflowInputOutputOf,
  type WorkflowScheduleEntry,
  type WorkflowStepInputOf,
  type WorkflowStepOutputOf,
} from "../core/workflow.js"
import { openControlBus } from "./control-bus.js"
import { parseDatabaseConfig, type DatabaseConfig } from "./database.js"
import type { RunInput } from "./driver/index.js"
import { assertTransitionBudget, connectionEngine, openPipeConnection, type RunEngine } from "./engine/index.js"
import { fail } from "./errors.js"
import { createPipeHooks, emitHook, runEventOf, type PipeHookRegistry, type PipeHooks } from "./hooks.js"
import { resolveLogger, type PipeLogger } from "./logger.js"
import type { Page, PageRequest } from "./pagination.js"
import {
  isRunStatus,
  isTerminalRun,
  signalAddress,
  toPipeRun,
  type ListRunsFilter,
  type PipeStore,
  type RunRecord,
  type SignalEnvelope,
  type SignalStatus,
  type WorkflowRunCounts,
} from "./store.js"

/** How long a sender keeps trying to wake a run that has not parked on the signal yet. */
export const SIGNAL_WAKE_WINDOW_MS = 200
const SIGNAL_WAKE_RETRY_MS = 20
/** Default ceiling for `waitForRun()` polling (5 minutes). */
export const DEFAULT_WAIT_RUN_TIMEOUT_MS = 300_000
const DEFAULT_WAIT_RUN_POLL_MS = 100
/**
 * Priority `available_at` timestamp (Unix epoch) assigned to cron-triggered runs so OpenWorkflow's
 * `(status = 'pending', available_at, created_at)` claim ordering puts them next in line ahead of
 * queued regular runs.
 */
const SCHEDULED_RUN_AVAILABLE_AT = new Date(0)
/** Package-internal symbol granting `PipeServer` access to schedule-attributed priority triggers. */
const TRIGGER_SCHEDULED = Symbol("pipes/trigger-scheduled")

interface InternalTriggerContext {
  readonly scheduleId: string
  readonly availableAt: Date
}

export interface ScheduledTriggerParams {
  readonly workflowId: string
  readonly entry: WorkflowScheduleEntry
  /** OpenWorkflow run ID of the hidden schedule tick, used as deterministic idempotency key. */
  readonly scheduleRunId: string
}

/** What `GET /workflows` lists about one registered workflow. Carries no step handlers. */
export interface WorkflowInfo {
  readonly id: string
  readonly version: string
  readonly overlap: WorkflowOverlap
  readonly maxTransitions: number
  readonly steps: readonly string[]
  readonly graph: WorkflowGraph
  readonly meta?: RegisteredWorkflowMeta
}

/** One workflow plus how its runs are distributed. */
export interface WorkflowDetail extends WorkflowInfo {
  readonly counts: WorkflowRunCounts
}

type IsAny<T> = 0 extends 1 & T ? true : false

type TriggerStateField<TState> =
  IsAny<TState> extends true
    ? // oxlint-disable-next-line typescript/no-explicit-any
      { readonly state?: any }
    : Record<string, never> extends TState
      ? { readonly state?: TState }
      : { readonly state: TState }

type TriggerInputField<TInput> =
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

export type TriggerOptions<
  TState = Record<string, unknown>,
  TStepId extends string = string,
  TInput = unknown,
> = TriggerStateField<TState> &
  TriggerInputField<TInput> & {
    /** Free-form business key to find the run by later. */
    readonly externalKey?: string | null
    /** Step to start at instead of the first one. */
    readonly startAt?: TStepId | null
    /** Step after which outgoing transitions (`next()` / `goto()`) halt the run with `status: "stopped"`. */
    readonly stopAfter?: TStepId | null
    /** Replaying the same key returns the original run instead of creating a second one. */
    readonly idempotencyKey?: string | null
  }

// oxlint-disable-next-line typescript/no-explicit-any
export interface TriggerResult<TRun extends PipeRun<any, any, any, any> = PipeRun> {
  readonly run: TRun
  /** False when an earlier call with the same `idempotencyKey` had already created the run. */
  readonly created: boolean
}

export interface SignalOptions<TStatePatch = Record<string, unknown>, TStepId extends string = string> {
  /** Partial state object merged in when the signal is consumed. */
  readonly patch?: TStatePatch
  /** Step to jump to when the signal is consumed instead of resuming the waiting step. */
  readonly goto?: TStepId
  readonly note?: string
  /** Sending the same key twice delivers exactly once. */
  readonly idempotencyKey?: string | null
}

export interface SignalReceipt {
  readonly id: string
  readonly runId: string
  readonly name: string
  readonly status: SignalStatus
  readonly createdAt: string
  /** True when this call woke a run that was already parked on the signal. */
  readonly delivered: boolean
  /** True when an earlier call already buffered this exact signal under the same `idempotencyKey`. */
  readonly duplicate: boolean
}

export interface RetryOptions<TStatePatch = Record<string, unknown>, TStepId extends string = string> {
  /** Step the new run starts at (default: the step the source run stopped on). */
  readonly startAt?: TStepId | null
  /** Step after which outgoing transitions halt the run (`undefined` inherits source run's `stopAfter`; `null` clears it). */
  readonly stopAfter?: TStepId | null
  /** Partial state object applied to the source run's final state before the new run starts. */
  readonly patch?: TStatePatch
  /** Optional explicit input override for the target entry step. */
  readonly input?: unknown
  readonly note?: string
}

// oxlint-disable-next-line typescript/no-explicit-any
export interface WaitForRunOptions<TRun extends PipeRun<any, any, any, any> = PipeRun> {
  /** Give up after this long (default: 5 minutes). */
  readonly timeoutMs?: number
  /** How often to re-read the run (default: 100ms). */
  readonly pollIntervalMs?: number
  /** Predicate checked after each poll; resolves once it returns `true` (default: run reaches a terminal status). */
  readonly until?: (run: TRun) => boolean
}

// oxlint-disable-next-line typescript/no-explicit-any
type IsWideWorkflows<TWorkflows extends readonly AnyWorkflowDefinition<any>[]> = [TWorkflows[number]] extends [never]
  ? true
  : string extends TWorkflows[number]["id"]
    ? true
    : false

// oxlint-disable-next-line typescript/no-explicit-any
export type WorkflowIdArg<TWorkflows extends readonly AnyWorkflowDefinition<any>[]> =
  IsWideWorkflows<TWorkflows> extends true ? string : TWorkflows[number]["id"]

// oxlint-disable-next-line typescript/no-explicit-any
type WorkflowById<TWorkflows extends readonly AnyWorkflowDefinition<any>[], TId extends string> = Extract<
  TWorkflows[number],
  { readonly id: TId }
>

type NormalizeRunPayload<T> =
  IsAny<T> extends true ? unknown : [Exclude<T, void | undefined>] extends [never] ? null : Exclude<T, void | undefined>

type ResolvedStopOutput<TWf, TDefaultOutput, TStopAfter> =
  IsAny<TStopAfter> extends true
    ? unknown
    : [TStopAfter] extends [never]
      ? TDefaultOutput
      :
          | TDefaultOutput
          | (Exclude<TStopAfter, null | undefined> extends infer TStep extends string
              ? [TStep] extends [never]
                ? never
                : WorkflowStepOutputOf<TWf, TStep>
              : never)

type RunOfSingleWorkflow<TWf, TStopAfter = undefined> =
  // oxlint-disable-next-line typescript/no-explicit-any
  TWf extends WorkflowDefinition<
    infer TStateOut,
    // oxlint-disable-next-line typescript/no-explicit-any
    any,
    infer TStepIds,
    // oxlint-disable-next-line typescript/no-explicit-any
    any,
    // oxlint-disable-next-line typescript/no-explicit-any
    any,
    // oxlint-disable-next-line typescript/no-explicit-any
    any,
    // oxlint-disable-next-line typescript/no-explicit-any
    any,
    // oxlint-disable-next-line typescript/no-explicit-any
    any,
    infer TOutput,
    // oxlint-disable-next-line typescript/no-explicit-any
    any,
    // oxlint-disable-next-line typescript/no-explicit-any
    any,
    // oxlint-disable-next-line typescript/no-explicit-any
    any
  >
    ? PipeRun<
        IsAny<TStateOut> extends true ? Record<string, unknown> : TStateOut,
        TStepIds extends readonly string[] ? TStepIds[number] : string,
        NormalizeRunPayload<WorkflowInputOutputOf<TWf>>,
        NormalizeRunPayload<ResolvedStopOutput<TWf, TOutput, TStopAfter>>
      >
    : PipeRun<Record<string, unknown>, string>

export type RunForWorkflow<
  // oxlint-disable-next-line typescript/no-explicit-any
  TWorkflows extends readonly AnyWorkflowDefinition<any>[],
  TId extends string = WorkflowIdArg<TWorkflows>,
  TStopAfter extends string | null | undefined = undefined,
> =
  IsAny<TId> extends true
    ? // oxlint-disable-next-line typescript/no-explicit-any
      PipeRun<any, any, any, any>
    : IsWideWorkflows<TWorkflows> extends true
      ? PipeRun<Record<string, unknown>, string>
      : RunOfSingleWorkflow<WorkflowById<TWorkflows, TId>, TStopAfter>

type StateInOfWorkflow<TWf> =
  // oxlint-disable-next-line typescript/no-explicit-any
  TWf extends WorkflowDefinition<any, any, any, any, infer TStateIn, any, any, any, any, any, any, any>
    ? IsAny<TStateIn> extends true
      ? Record<string, unknown>
      : TStateIn
    : Record<string, unknown>

type ResolvedStartInput<TWf, TStartAt> =
  IsAny<TStartAt> extends true
    ? unknown
    : [TStartAt] extends [never]
      ? WorkflowInputOf<TWf>
      :
          | (Exclude<TStartAt, null | undefined> extends infer TStep extends string
              ? [TStep] extends [never]
                ? never
                : WorkflowStepInputOf<TWf, TStep>
              : never)
          | (Extract<TStartAt, null | undefined> extends never ? never : WorkflowInputOf<TWf>)

type TriggerOptionsOfSingle<TWf, TStartAt> = TriggerOptions<
  StateInOfWorkflow<TWf>,
  StepIdsOfWorkflow<TWf>,
  ResolvedStartInput<TWf, TStartAt>
>

type TriggerCallOptionsOfSingle<TWf, TStartAt, TStopAfter> = TriggerStateField<StateInOfWorkflow<TWf>> &
  TriggerInputField<ResolvedStartInput<TWf, TStartAt>> & {
    /** Free-form business key to find the run by later. */
    readonly externalKey?: string | null
    /** Step to start at instead of the first one. */
    readonly startAt?: TStartAt
    /** Step after which outgoing transitions (`next()` / `goto()`) halt the run with `status: "stopped"`. */
    readonly stopAfter?: TStopAfter
    /** Replaying the same key returns the original run instead of creating a second one. */
    readonly idempotencyKey?: string | null
  }

export type TriggerStartAtArg<
  // oxlint-disable-next-line typescript/no-explicit-any
  TWorkflows extends readonly AnyWorkflowDefinition<any>[],
  TId extends string = WorkflowIdArg<TWorkflows>,
> =
  IsAny<TId> extends true
    ? string | null | undefined
    : IsWideWorkflows<TWorkflows> extends true
      ? string | null | undefined
      : StepIdsOfWorkflow<WorkflowById<TWorkflows, TId>> | null | undefined

export type TriggerOptionsFor<
  // oxlint-disable-next-line typescript/no-explicit-any
  TWorkflows extends readonly AnyWorkflowDefinition<any>[],
  TId extends string = WorkflowIdArg<TWorkflows>,
  TStartAt extends string | null | undefined = undefined,
> =
  IsAny<TId> extends true
    ? // oxlint-disable-next-line typescript/no-explicit-any
      TriggerOptions<any, string, any>
    : IsWideWorkflows<TWorkflows> extends true
      ? TriggerOptions<Record<string, unknown>, string, unknown>
      : TriggerOptionsOfSingle<WorkflowById<TWorkflows, TId>, TStartAt>

export type TriggerCallOptions<
  // oxlint-disable-next-line typescript/no-explicit-any
  TWorkflows extends readonly AnyWorkflowDefinition<any>[],
  TId extends string = WorkflowIdArg<TWorkflows>,
  TStartAt extends string | null | undefined = undefined,
  TStopAfter extends string | null | undefined = TriggerStartAtArg<TWorkflows, TId>,
> =
  IsAny<TId> extends true
    ? // oxlint-disable-next-line typescript/no-explicit-any
      TriggerOptions<any, string, any>
    : IsWideWorkflows<TWorkflows> extends true
      ? TriggerOptions<Record<string, unknown>, string, unknown>
      : TriggerCallOptionsOfSingle<WorkflowById<TWorkflows, TId>, TStartAt, TStopAfter>

type IsWorkflowTriggerOptional<TWf> =
  Record<string, never> extends StateInOfWorkflow<TWf>
    ? IsAny<WorkflowInputOf<TWf>> extends true
      ? true
      : undefined extends WorkflowInputOf<TWf>
        ? true
        : false
    : false

export type OptionalTriggerWorkflowIds<
  // oxlint-disable-next-line typescript/no-explicit-any
  TWorkflows extends readonly AnyWorkflowDefinition<any>[],
> =
  IsWideWorkflows<TWorkflows> extends true
    ? string
    : TWorkflows[number] extends infer TWf
      ? TWf extends { readonly id: infer TId extends string }
        ? IsWorkflowTriggerOptional<TWf> extends true
          ? TId
          : never
        : never
      : never

type StepIdsOfWorkflow<TWf> =
  // oxlint-disable-next-line typescript/no-explicit-any
  TWf extends WorkflowDefinition<any, any, infer TStepIds, any, any, any, any, any, any, any, any, any>
    ? IsAny<TStepIds> extends true
      ? string
      : TStepIds extends readonly string[]
        ? TStepIds[number]
        : string
    : string

type StateOutOfWorkflow<TWf> =
  // oxlint-disable-next-line typescript/no-explicit-any
  TWf extends WorkflowDefinition<infer TStateOut, any, any, any, any, any, any, any, any, any, any, any>
    ? IsAny<TStateOut> extends true
      ? Record<string, unknown>
      : TStateOut
    : Record<string, unknown>

export type ListRunsFilterFor<
  // oxlint-disable-next-line typescript/no-explicit-any
  TWorkflows extends readonly AnyWorkflowDefinition<any>[],
  TId extends WorkflowIdArg<TWorkflows> | undefined = undefined,
  TStatus extends RunStatus | undefined = RunStatus | undefined,
> =
  IsAny<TId> extends true
    ? ListRunsFilter
    : {
        readonly workflowId?: TId
        readonly status?: TStatus
        readonly step?: IsWideWorkflows<TWorkflows> extends true
          ? string
          : [TId] extends [WorkflowIdArg<TWorkflows>]
            ? TId extends string
              ? StepIdsOfWorkflow<WorkflowById<TWorkflows, TId>>
              : StepIdsOfWorkflow<TWorkflows[number]>
            : StepIdsOfWorkflow<TWorkflows[number]>
        readonly externalKey?: string
        readonly scheduleId?: string
      }

type SignalSchemaFromMap<TMap, TSignal extends string> =
  IsAny<TMap> extends true
    ? never
    : TMap extends Readonly<Record<string, StandardSchemaV1>>
      ? string extends keyof TMap
        ? never
        : TSignal extends keyof TMap
          ? TMap[TSignal] extends StandardSchemaV1
            ? StandardSchemaV1.InferInput<TMap[TSignal]>
            : never
          : never
      : never

type SignalSchemaForInWorkflow<TWf, TSignal extends string> =
  // oxlint-disable-next-line typescript/no-explicit-any
  TWf extends WorkflowDefinition<any, any, any, any, any, infer TSignals, infer TStepSignals, any, any, any, any, any>
    ? SignalSchemaFromMap<TSignals, TSignal> | SignalSchemaFromMap<TStepSignals, TSignal>
    : never

export type SignalPayloadFor<
  // oxlint-disable-next-line typescript/no-explicit-any
  TWorkflows extends readonly AnyWorkflowDefinition<any>[],
  TSignal extends string,
> =
  IsWideWorkflows<TWorkflows> extends true
    ? unknown
    : [SignalSchemaForInWorkflow<TWorkflows[number], TSignal>] extends [never]
      ? unknown
      : SignalSchemaForInWorkflow<TWorkflows[number], TSignal>

type PartialOfEach<T> = T extends object ? Partial<T> : Record<string, unknown>

// oxlint-disable-next-line typescript/no-explicit-any
export type SignalOptionsFor<TWorkflows extends readonly AnyWorkflowDefinition<any>[]> =
  IsWideWorkflows<TWorkflows> extends true
    ? SignalOptions
    : SignalOptions<PartialOfEach<StateOutOfWorkflow<TWorkflows[number]>>, StepIdsOfWorkflow<TWorkflows[number]>>

// oxlint-disable-next-line typescript/no-explicit-any
export type RetryOptionsFor<TWorkflows extends readonly AnyWorkflowDefinition<any>[]> =
  IsWideWorkflows<TWorkflows> extends true
    ? RetryOptions
    : RetryOptions<PartialOfEach<StateOutOfWorkflow<TWorkflows[number]>>, StepIdsOfWorkflow<TWorkflows[number]>>

/**
 * Unwraps a `PipeServer`, `PipeApi`, `TestPipeServer`, `PipeClient`, workflow tuple, or single
 * `WorkflowDefinition` into a `readonly AnyWorkflowDefinition[]` tuple for `PipeClient.http<TSource>()`.
 */
export type ExtractWorkflows<TSource> = TSource extends { readonly client: PipeClient<infer TWorkflows> }
  ? TWorkflows
  : TSource extends PipeClient<infer TWorkflows>
    ? TWorkflows
    : // oxlint-disable-next-line typescript/no-explicit-any
      TSource extends readonly AnyWorkflowDefinition<any>[]
      ? TSource
      : // oxlint-disable-next-line typescript/no-explicit-any
        TSource extends AnyWorkflowDefinition<any>
        ? readonly [TSource]
        : // oxlint-disable-next-line typescript/no-explicit-any
          readonly AnyWorkflowDefinition<any>[]

type StateInputFor<
  // oxlint-disable-next-line typescript/no-explicit-any
  TWorkflows extends readonly AnyWorkflowDefinition<any>[],
  TId extends string,
> =
  IsAny<TId> extends true
    ? // oxlint-disable-next-line typescript/no-explicit-any
      any
    : IsWideWorkflows<TWorkflows> extends true
      ? Record<string, unknown>
      : StateInOfWorkflow<WorkflowById<TWorkflows, TId>>

/**
 * Infers the trigger input state shape (`z.input<...>`) for workflow `TId` from any `TSource` accepted by
 * `PipeClient.http<TSource>()` (`typeof server`, `typeof api`, `TestPipeServer`, `PipeClient`, workflow tuple,
 * or single workflow).
 */
export type InferWorkflowStateInput<
  TSource,
  TId extends WorkflowIdArg<ExtractWorkflows<TSource>> = WorkflowIdArg<ExtractWorkflows<TSource>>,
> = StateInputFor<ExtractWorkflows<TSource>, TId>

/**
 * Infers the frozen `DeepReadonly` snapshot state shape (`PipeRun["state"]`) for workflow `TId` from any
 * `TSource` accepted by `PipeClient.http<TSource>()`.
 */
export type InferWorkflowState<
  TSource,
  TId extends WorkflowIdArg<ExtractWorkflows<TSource>> = WorkflowIdArg<ExtractWorkflows<TSource>>,
> = RunForWorkflow<ExtractWorkflows<TSource>, TId>["state"]

/**
 * Infers the entry step input shape (`steps[0].input`) for workflow `TId` from any `TSource` accepted by
 * `PipeClient.http<TSource>()` (`typeof server`, `typeof api`, `TestPipeServer`, `PipeClient`, workflow tuple,
 * or single workflow).
 */
export type InferWorkflowInput<
  TSource,
  TId extends WorkflowIdArg<ExtractWorkflows<TSource>> = WorkflowIdArg<ExtractWorkflows<TSource>>,
> =
  IsAny<TId> extends true
    ? unknown
    : IsWideWorkflows<ExtractWorkflows<TSource>> extends true
      ? unknown
      : CoreInferWorkflowInput<ExtractWorkflows<TSource>, TId>

/**
 * Infers the completion output shape for workflow `TId` from any `TSource` accepted by
 * `PipeClient.http<TSource>()` (`typeof server`, `typeof api`, `TestPipeServer`, `PipeClient`, workflow tuple,
 * or single workflow).
 */
export type InferWorkflowOutput<
  TSource,
  TId extends WorkflowIdArg<ExtractWorkflows<TSource>> = WorkflowIdArg<ExtractWorkflows<TSource>>,
> =
  IsAny<TId> extends true
    ? unknown
    : IsWideWorkflows<ExtractWorkflows<TSource>> extends true
      ? unknown
      : CoreInferWorkflowOutput<ExtractWorkflows<TSource>, TId>

/**
 * Infers the input payload type for signal `TSignal` from any `TSource` accepted by `PipeClient.http<TSource>()`.
 * Checks both workflow-level and step-level `signals` schemas, returning `unknown` for undeclared/ad-hoc signals.
 */
export type InferSignalPayload<TSource, TSignal extends string> = SignalPayloadFor<ExtractWorkflows<TSource>, TSignal>

/**
 * Infers the typed `SignalOptions` accepted by `client.signal(..., options)` for any `TSource` accepted by
 * `PipeClient.http<TSource>()` (`typeof server`, `typeof api`, `TestPipeServer`, `PipeClient`, workflow tuple,
 * or single workflow).
 */
export type InferSignalOptions<TSource> = SignalOptionsFor<ExtractWorkflows<TSource>>

/**
 * Infers the typed `RetryOptions` accepted by `client.retry(runId, options)` for any `TSource` accepted by
 * `PipeClient.http<TSource>()`.
 */
export type InferRetryOptions<TSource> = RetryOptionsFor<ExtractWorkflows<TSource>>

/** Type-only phantom brand preserving `TWorkflows` across `PipeClient` subtypes such as `OwnedPipeClient`. */
declare const PIPE_CLIENT_WORKFLOWS_BRAND: unique symbol

/**
 * Control plane over workflow runs. `PipeClient.http` exposes the exact same typed methods over HTTP, so
 * code written against this interface runs unchanged against a remote deployment.
 */
export interface PipeClient<
  // oxlint-disable-next-line typescript/no-explicit-any
  TWorkflows extends readonly AnyWorkflowDefinition<any>[] = readonly AnyWorkflowDefinition<any>[],
> {
  readonly [PIPE_CLIENT_WORKFLOWS_BRAND]?: TWorkflows
  listWorkflows(): Promise<readonly WorkflowInfo[]>
  /** The workflow's graph plus its run counts by status and current step. */
  getWorkflow(workflowId: WorkflowIdArg<TWorkflows>): Promise<WorkflowDetail>
  /** Run counts by status and current step. */
  getWorkflowSummary(workflowId: WorkflowIdArg<TWorkflows>): Promise<WorkflowRunCounts>
  trigger<
    TId extends WorkflowIdArg<TWorkflows>,
    const TStartAt extends TriggerStartAtArg<TWorkflows, TId> = undefined,
    const TStopAfter extends TriggerStartAtArg<TWorkflows, TId> = undefined,
  >(
    workflowId: TId,
    options: TriggerCallOptions<TWorkflows, TId, TStartAt, TStopAfter>
  ): Promise<TriggerResult<RunForWorkflow<TWorkflows, TId, TStopAfter>>>
  trigger<TId extends OptionalTriggerWorkflowIds<TWorkflows>>(
    workflowId: TId
  ): Promise<TriggerResult<RunForWorkflow<TWorkflows, TId>>>
  getRun<
    TId extends WorkflowIdArg<TWorkflows> = WorkflowIdArg<TWorkflows>,
    const TStopAfter extends TriggerStartAtArg<TWorkflows, TId> = undefined,
  >(
    runId: string
  ): Promise<RunForWorkflow<TWorkflows, TId, TStopAfter>>
  listRuns<
    TId extends WorkflowIdArg<TWorkflows> | undefined = undefined,
    TStatus extends RunStatus | undefined = undefined,
  >(
    filter?: ListRunsFilterFor<TWorkflows, TId, TStatus>,
    page?: PageRequest
  ): Promise<
    Page<
      [TId] extends [WorkflowIdArg<TWorkflows>]
        ? TId extends WorkflowIdArg<TWorkflows>
          ? RunForWorkflow<
              TWorkflows,
              TId,
              TStatus extends "stopped" ? StepIdsOfWorkflow<WorkflowById<TWorkflows, TId>> : undefined
            >
          : RunForWorkflow<
              TWorkflows,
              WorkflowIdArg<TWorkflows>,
              TStatus extends "stopped" ? StepIdsOfWorkflow<TWorkflows[number]> : undefined
            >
        : RunForWorkflow<
            TWorkflows,
            WorkflowIdArg<TWorkflows>,
            TStatus extends "stopped" ? StepIdsOfWorkflow<TWorkflows[number]> : undefined
          >
    >
  >
  listSteps(runId: string, page?: PageRequest): Promise<Page<StepAttemptRecord>>
  listHistory(runId: string, page?: PageRequest): Promise<Page<TransitionRecord>>
  signal<const TSignal extends string = string>(
    runId: string,
    name: TSignal,
    data?: SignalPayloadFor<TWorkflows, NoInfer<TSignal>>,
    options?: SignalOptionsFor<TWorkflows>
  ): Promise<SignalReceipt>
  cancel(runId: string): Promise<RunForWorkflow<TWorkflows, WorkflowIdArg<TWorkflows>>>
  retry(
    runId: string,
    options?: RetryOptionsFor<TWorkflows>
  ): Promise<RunForWorkflow<TWorkflows, WorkflowIdArg<TWorkflows>>>
  /** Resolve with the run once `options.until` returns true, or once it is `completed`, `stopped`, `failed`, or `canceled` by default. */
  waitForRun<
    TId extends WorkflowIdArg<TWorkflows> = WorkflowIdArg<TWorkflows>,
    const TStopAfter extends TriggerStartAtArg<TWorkflows, TId> = undefined,
  >(
    runId: string,
    options?: WaitForRunOptions<RunForWorkflow<TWorkflows, TId, TStopAfter>>
  ): Promise<RunForWorkflow<TWorkflows, TId, TStopAfter>>
}

export interface PipeClientDependencies<
  // oxlint-disable-next-line typescript/no-explicit-any
  TWorkflows extends readonly AnyWorkflowDefinition<any>[] = readonly AnyWorkflowDefinition<any>[],
> {
  readonly store: PipeStore
  /** Workflows this process knows about. Anything else fails with `workflow_not_found`. */
  readonly workflows: TWorkflows
  readonly engine: RunEngine
  readonly hooks?: PipeHookRegistry
  readonly logger?: LoggerClass
  readonly now?: () => string
  /**
   * Runs once a cancel is durable and before `cancel()` returns. It is how the node executing the run
   * finds out immediately instead of waiting for the fallback poll. Failures are logged, never thrown.
   */
  readonly onCanceled?: (run: RunRecord) => Promise<void>
}

type ErasedWorkflow = WorkflowDefinition<Record<string, unknown>, unknown, readonly string[], string, unknown>

/** The parts of a signal that an `idempotencyKey` stays bound to. */
type SignalContent = Pick<SignalEnvelope, "signalName" | "payload" | "patch" | "gotoStep" | "note">

function delay(ms: number): Promise<void> {
  return new Promise(resolve => setTimeout(resolve, ms))
}

function infoOf(spec: ErasedWorkflow): WorkflowInfo {
  return {
    id: spec.id,
    version: spec.version,
    overlap: spec.overlap,
    maxTransitions: spec.maxTransitions,
    steps: [...spec.steps],
    graph: spec.toGraph(),
    ...(spec.meta ? { meta: spec.meta } : {}),
  }
}

/**
 * Core state errors carry no HTTP status, core being unaware of HTTP. Give them the `400` an API answers
 * them with, so an in-process client and a remote one report the same failure the same way.
 */
async function validated<T>(validate: () => Promise<T>): Promise<T> {
  try {
    return await validate()
  } catch (error) {
    if (!(error instanceof PipeError) || error.status !== undefined) throw error
    throw new PipeError(error.message, {
      code: error.code,
      status: 400,
      ...(error.details === undefined ? {} : { details: error.details }),
      cause: error,
    })
  }
}

/**
 * Deterministic key-sorted JSON serialization so object key order (including PostgreSQL `jsonb`
 * key reordering) never triggers false `idempotency_conflict` errors.
 */
function canonicalJson(value: unknown): string {
  if (value === undefined) return "null"
  if (value === null || typeof value !== "object") return JSON.stringify(value)
  if (Array.isArray(value)) {
    return `[${value.map(item => (item === undefined ? "null" : canonicalJson(item))).join(",")}]`
  }
  const entries = Object.entries(value as Record<string, unknown>)
    .filter(([, entryValue]) => entryValue !== undefined)
    .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
  return `{${entries.map(([key, entryValue]) => `${JSON.stringify(key)}:${canonicalJson(entryValue)}`).join(",")}}`
}

/** Fixed-width SHA-256 fingerprint of the parts of a `trigger()` call bound to its `idempotencyKey`. */
function triggerFingerprint(payload: {
  readonly state: Record<string, unknown>
  readonly input: unknown
  readonly inputProvided: boolean
  readonly startAt: string
  readonly stopAfter?: string
  readonly externalKey: string | null
}): string {
  return createHash("sha256").update(canonicalJson(payload)).digest("hex")
}

/** Validate an optional non-empty string key (`idempotencyKey` / `externalKey`), returning `null` when omitted or `null`. */
function normalizeOptionalKey(value: unknown, field: "idempotencyKey" | "externalKey"): string | null {
  if (value === undefined || value === null) return null
  if (typeof value !== "string" || value.length === 0) {
    throw fail("invalid_request", `"${field}" must be a non-empty string.`, 400, { field })
  }
  return value
}

/** Evaluate a workflow's declarative `key({ input, state })` function and validate its return value. */
function evaluateWorkflowKey(spec: ErasedWorkflow, input: unknown, state: Record<string, unknown>): string | null {
  let rawKey: unknown
  try {
    const frozenInput = input === undefined ? undefined : freeze(structuredClone(input), true)
    const frozenState = freeze(structuredClone(state), true)
    rawKey = spec.key!({ input: frozenInput, state: frozenState })
  } catch (error) {
    if (error instanceof PipeError) {
      if (error.status !== undefined) throw error
      throw new PipeError(error.message, {
        code: error.code,
        status: 400,
        ...(error.details === undefined ? {} : { details: error.details }),
        cause: error,
      })
    }
    throw new PipeError(`Workflow "${spec.id}" key() threw an error: ${getErrorMessage(error)}`, {
      code: "invalid_request",
      status: 400,
      details: { workflowId: spec.id },
      cause: error,
    })
  }
  if (rawKey === null) return null
  if (typeof rawKey !== "string" || rawKey.length === 0) {
    throw fail("invalid_request", `Workflow "${spec.id}" key() must return a non-empty string or null.`, 400, {
      workflowId: spec.id,
    })
  }
  return rawKey
}

/** Map a workflow's `overlap` policy and resolved `externalKey` onto store uniqueness and entity lock keys. */
function deriveOverlapKeys(
  overlap: WorkflowOverlap,
  externalKey: string | null
): { readonly uniqueKey: string | null; readonly entityKey: string | null } {
  switch (overlap) {
    case "reject":
      return { uniqueKey: externalKey, entityKey: null }
    case "queue":
      return { uniqueKey: null, entityKey: externalKey }
    case "allow":
      return { uniqueKey: null, entityKey: null }
  }
}

/** Validate and normalize a step's incoming primer input eagerly (`400 step_input_missing` / `step_input_invalid`). */
async function validateStepInput(
  step: { readonly id: string; readonly input?: StandardSchemaV1 },
  rawInput: unknown
): Promise<unknown> {
  if (rawInput !== undefined) {
    assertJsonValueSerializable(rawInput, "$.input", "step_input_invalid")
  }
  let resolved: unknown
  if (step.input) {
    const validatedInput = await validateStandardSchema(step.input, rawInput, (msg, issues) =>
      rawInput === undefined
        ? new NonRetriableError(`Step "${step.id}" requires input: ${msg}`, {
            code: "step_input_missing",
            details: issues,
          })
        : new NonRetriableError(`Step "${step.id}" input validation failed: ${msg}`, {
            code: "step_input_invalid",
            details: issues,
          })
    )
    resolved =
      validatedInput !== undefined
        ? assertJsonValueSerializable(validatedInput, "$.input", "step_input_invalid")
        : undefined
  } else if (rawInput !== undefined) {
    throw fail("step_input_invalid", `Step "${step.id}" does not accept input.`, 400)
  } else {
    resolved = undefined
  }
  return resolved === undefined ? undefined : JSON.parse(JSON.stringify(resolved))
}

/**
 * Resolve an already-validated step input read back from storage (`pipes_runs.input` or a finalized
 * `pipes_step_attempts.input`) without re-running `step.input` on non-null values.
 *
 * Non-null values pass through directly so non-idempotent same-shape transforms
 * (e.g. `z.number().transform(n => n * 100)`) are never applied twice. Because SQL stores both
 * `undefined` and explicit `null` as `NULL`, `null` only disambiguates `void`, `.nullable()`,
 * `.optional()`, and schemas that transformed a raw input into `null`.
 */
async function resolveValidatedStoredInput(
  step: { readonly id: string; readonly input?: StandardSchemaV1 },
  storedInput: unknown
): Promise<unknown> {
  if (!step.input || storedInput === undefined) return undefined
  if (storedInput !== null) {
    const normalized = assertJsonValueSerializable(storedInput, "$.input", "step_input_invalid")
    return JSON.parse(JSON.stringify(normalized))
  }
  const nullCheck = await step.input["~standard"].validate(null)
  if (!nullCheck.issues) return null
  const undefCheck = await step.input["~standard"].validate(undefined)
  if (!undefCheck.issues) return undefined
  // Transforming schema whose validated output was `null` (e.g. `z.string().transform(() => null)`).
  return null
}

/**
 * Resolve an unvalidated stored input (`last.found && !last.validated`) by validating it once.
 *
 * Covers attempts that failed input validation (`step_input_invalid` / `step_input_missing`) as well
 * as mid-workflow attempts interrupted before finalization (`outcome === null`).
 */
async function resolveUnvalidatedStoredInput(
  step: { readonly id: string; readonly input?: StandardSchemaV1 },
  storedInput: unknown,
  sourceInputErrorCode: "step_input_missing" | "step_input_invalid" | null
): Promise<unknown> {
  if (!step.input) return undefined
  if (storedInput === null) {
    if (sourceInputErrorCode === "step_input_missing") {
      return validateStepInput(step, undefined)
    }
    if (sourceInputErrorCode === "step_input_invalid") {
      return validateStepInput(step, null)
    }
    // Interrupted mid-workflow row where SQL `NULL` could represent either `null` or `undefined`.
    const nullCheck = await step.input["~standard"].validate(null)
    if (!nullCheck.issues) return validateStepInput(step, null)
    return validateStepInput(step, undefined)
  }
  return validateStepInput(step, storedInput)
}

/** Two signals under one idempotency key count as the same delivery only when every part matches. */
function sameSignalContent(a: SignalContent, b: SignalContent): boolean {
  return (
    a.signalName === b.signalName &&
    a.gotoStep === b.gotoStep &&
    a.note === b.note &&
    canonicalJson(a.payload) === canonicalJson(b.payload) &&
    canonicalJson(a.patch) === canonicalJson(b.patch)
  )
}

function resolveStartStep(spec: ErasedWorkflow, startAt: string | null | undefined): string {
  if (startAt === undefined || startAt === null) {
    const first = spec.steps[0]
    if (first === undefined) throw fail("invalid_config", `Workflow "${spec.id}" declares no steps.`, 500)
    return first
  }
  if (typeof startAt !== "string" || !spec.steps.includes(startAt)) {
    throw fail("invalid_request", `Unknown startAt step ${JSON.stringify(startAt)} for workflow "${spec.id}".`, 400, {
      workflowId: spec.id,
      startAt,
    })
  }
  return startAt
}

function resolveStopAfter(
  spec: ErasedWorkflow,
  startStep: string,
  stopAfter: string | null | undefined
): string | null {
  if (stopAfter === undefined || stopAfter === null) return null
  if (typeof stopAfter !== "string" || !spec.steps.includes(stopAfter)) {
    throw fail(
      "invalid_request",
      `Unknown stopAfter step ${JSON.stringify(stopAfter)} for workflow "${spec.id}".`,
      400,
      {
        workflowId: spec.id,
        stopAfter,
      }
    )
  }
  if (!isStepReachable(spec, startStep, stopAfter)) {
    throw fail(
      "invalid_request",
      `stopAfter step ${JSON.stringify(stopAfter)} is not reachable from startAt step ${JSON.stringify(startStep)} in workflow "${spec.id}" along static workflow edges (next / onExhausted.goto).`,
      400,
      {
        workflowId: spec.id,
        startAt: startStep,
        stopAfter,
      }
    )
  }
  return stopAfter
}

class RunService implements PipeClient {
  readonly #store: PipeStore
  readonly #engine: RunEngine
  readonly #hooks: PipeHookRegistry
  readonly #logger: LoggerClass
  readonly #now: () => string
  readonly #onCanceled: ((run: RunRecord) => Promise<void>) | undefined
  readonly #specs: ReadonlyMap<string, ErasedWorkflow>

  // oxlint-disable-next-line typescript/no-explicit-any
  constructor(deps: PipeClientDependencies<readonly AnyWorkflowDefinition<any>[]>) {
    this.#store = deps.store
    this.#engine = deps.engine
    this.#hooks = deps.hooks ?? createPipeHooks()
    this.#logger = deps.logger ?? resolveLogger({ level: "silent" })
    this.#now = deps.now ?? (() => new Date().toISOString())
    this.#onCanceled = deps.onCanceled
    this.#specs = new Map(deps.workflows.map(spec => [spec.id, spec as ErasedWorkflow]))
  }

  #warn(message: string, error: unknown, runId: string): void {
    this.#logger.warn(message, { runId, error: getErrorMessage(error) })
  }

  #spec(workflowId: string): ErasedWorkflow {
    const spec = this.#specs.get(workflowId)
    if (!spec) throw fail("workflow_not_found", `Workflow "${workflowId}" is not registered.`, 404, { workflowId })
    return spec
  }

  async #run(runId: string): Promise<RunRecord> {
    const record = await this.#store.getRun(runId)
    if (!record) throw fail("run_not_found", `Run "${runId}" was not found.`, 404, { runId })
    return record
  }

  async listWorkflows(): Promise<readonly WorkflowInfo[]> {
    return [...this.#specs.values()].map(infoOf)
  }

  async getWorkflowSummary(workflowId: string): Promise<WorkflowRunCounts> {
    // Only the lookup, to refuse a workflow this client does not know before anything is counted.
    this.#spec(workflowId)
    return this.#store.countRuns(workflowId)
  }

  async getWorkflow(workflowId: string): Promise<WorkflowDetail> {
    const spec = this.#spec(workflowId)
    return { ...infoOf(spec), counts: await this.#store.countRuns(spec.id) }
  }

  /** Verify an existing run under `idempotencyKey` matches the incoming trigger request, or fail with 409. */
  #assertTriggerIdempotency(
    existing: RunRecord,
    workflowId: string,
    idempotencyKey: string,
    expectedHash: string
  ): void {
    if (existing.idempotencyHash !== null && existing.idempotencyHash !== expectedHash) {
      throw fail(
        "idempotency_conflict",
        `Trigger idempotency key ${JSON.stringify(idempotencyKey)} was already used with different parameters.`,
        409,
        { workflowId, idempotencyKey }
      )
    }
  }

  async trigger(workflowId: string, options: TriggerOptions = {}): Promise<TriggerResult> {
    return this.#trigger(workflowId, options)
  }

  /** Internal server-only entrypoint for OpenWorkflow schedule closures. */
  [TRIGGER_SCHEDULED](params: ScheduledTriggerParams): Promise<TriggerResult> {
    const { workflowId, entry, scheduleRunId } = params
    const options: TriggerOptions = {
      ...(entry.state !== undefined ? { state: entry.state } : {}),
      ...(entry.input !== undefined ? { input: entry.input } : {}),
      ...(entry.externalKey !== null ? { externalKey: entry.externalKey } : {}),
      idempotencyKey: `schedule:${scheduleRunId}`,
    }
    return this.#trigger(workflowId, options, {
      scheduleId: entry.id,
      availableAt: SCHEDULED_RUN_AVAILABLE_AT,
    })
  }

  async #trigger(
    workflowId: string,
    options: TriggerOptions = {},
    internal?: InternalTriggerContext
  ): Promise<TriggerResult> {
    const spec = this.#spec(workflowId)
    const { state, input: rawInput, startAt = null, stopAfter = null } = options
    if (state !== undefined && !isPlainObject(state)) {
      throw fail("invalid_request", '"state" must be a JSON object.', 400, { field: "state" })
    }
    const idempotencyKey = normalizeOptionalKey(options.idempotencyKey, "idempotencyKey")
    const startStep = resolveStartStep(spec, startAt)
    const stopStep = resolveStopAfter(spec, startStep, stopAfter)
    const entryStep = spec.stepMap[startStep]
    if (!entryStep) {
      throw fail(
        "invalid_request",
        `Unknown startAt step ${JSON.stringify(startStep)} for workflow "${spec.id}".`,
        400,
        {
          workflowId: spec.id,
          startAt: startStep,
        }
      )
    }
    const initialState = await validated(() => validateInitialState(spec.state, state === undefined ? {} : state))
    const inputProvided = Object.hasOwn(options, "input") && options.input !== undefined
    const normalizedInput = await validated(() => validateStepInput(entryStep, rawInput))
    // The engine persists and replays this input as JSON, so it is built as JSON from the start.
    const normalizedState = JSON.parse(JSON.stringify(initialState)) as Record<string, unknown>

    const firstStepId = spec.steps[0]!
    const firstStep = spec.stepMap[firstStepId]
    const isEntryStart = startStep === firstStepId
    const hasEntryInputSchema = Boolean(firstStep?.input)

    let externalKey: string | null
    if (spec.key && (isEntryStart || !hasEntryInputSchema)) {
      if (options.externalKey !== undefined && options.externalKey !== null) {
        throw fail(
          "invalid_request",
          `Workflow "${spec.id}" derives externalKey via key(); omit externalKey on trigger()`,
          400,
          { workflowId: spec.id, field: "externalKey" }
        )
      }
      externalKey = evaluateWorkflowKey(spec, isEntryStart ? normalizedInput : undefined, normalizedState)
    } else {
      externalKey = normalizeOptionalKey(options.externalKey, "externalKey")
    }
    const { uniqueKey, entityKey } = deriveOverlapKeys(spec.overlap, externalKey)

    // Internal `schedule:<owRunId>` keys are unique per tick UUID, so skip payload fingerprinting so
    // crash-recovery replays with time- or UUID-based state defaults/keys always return the existing run.
    const idempotencyHash =
      idempotencyKey !== null && internal === undefined
        ? triggerFingerprint({
            state: normalizedState,
            input: normalizedInput,
            inputProvided,
            startAt: startStep,
            // Omit when null so pre-existing v5 idempotency hashes stay identical for unbounded runs.
            ...(stopStep !== null ? { stopAfter: stopStep } : {}),
            externalKey,
          })
        : null

    if (idempotencyKey !== null) {
      const existing = await this.#store.getRunByIdempotencyKey(spec.id, idempotencyKey)
      if (existing) {
        if (idempotencyHash !== null) {
          this.#assertTriggerIdempotency(existing, spec.id, idempotencyKey, idempotencyHash)
        }
        return { run: toPipeRun(existing), created: false }
      }
    }

    const scheduleId = internal?.scheduleId ?? null
    const runInput: RunInput = {
      workflowId: spec.id,
      workflowVersion: spec.version,
      externalKey,
      retriedFromRunId: null,
      scheduleId,
      state: normalizedState,
      ...(normalizedInput !== undefined ? { input: normalizedInput } : {}),
      inputValidated: true,
      startAt: startStep,
      stopAfter: stopStep,
    }
    return this.#insertRun({
      spec,
      input: runInput,
      externalKey,
      uniqueKey,
      retriedFromRunId: null,
      scheduleId,
      stopAfter: stopStep,
      entityKey,
      idempotencyKey,
      idempotencyHash,
      startStep,
      note: null,
      availableAt: internal?.availableAt ?? null,
    })
  }

  /**
   * Create the engine run and its projection, in that order, because the engine assigns the run id.
   * A worker that claims the run before the projection exists hands it straight back, so nothing ever
   * executes a run that `pipes_runs` cannot see.
   */
  async #insertRun(params: {
    readonly spec: ErasedWorkflow
    readonly input: RunInput
    readonly externalKey: string | null
    readonly uniqueKey: string | null
    readonly retriedFromRunId: string | null
    readonly scheduleId: string | null
    readonly stopAfter: string | null
    readonly entityKey: string | null
    readonly idempotencyKey: string | null
    readonly idempotencyHash: string | null
    readonly startStep: string
    readonly note: string | null
    readonly availableAt?: Date | null
  }): Promise<TriggerResult> {
    const {
      spec,
      input,
      externalKey,
      uniqueKey,
      retriedFromRunId,
      scheduleId,
      stopAfter,
      entityKey,
      idempotencyKey,
      idempotencyHash,
      startStep,
      note,
      availableAt = null,
    } = params
    const engineRun = await this.#engine.createRun({
      workflowId: spec.id,
      version: spec.version,
      input,
      availableAt,
    })
    const discard = (): Promise<void> =>
      // Never leave an engine run that no projection will ever describe. A crash right here is still
      // cleaned up later: workers cancel engine runs that never receive a projection.
      this.#engine
        .cancelRun(engineRun.id)
        .catch(error => this.#warn("Discarding engine run failed", error, engineRun.id))
    let record: RunRecord
    try {
      record = await this.#store.createRun(
        {
          runId: engineRun.id,
          workflowId: spec.id,
          workflowVersion: spec.version,
          externalKey,
          uniqueKey,
          retriedFromRunId,
          scheduleId,
          stopAfter,
          entityKey,
          idempotencyKey,
          idempotencyHash,
          startStep,
          state: input.state,
          ...(input.input !== undefined ? { input: input.input } : {}),
        },
        { createdAt: this.#now(), note }
      )
    } catch (error) {
      await discard()
      throw error
    }
    // Lost a race with a concurrent call using the same idempotency key: that call's run is the real one.
    const created = record.id === engineRun.id
    if (!created) {
      await discard()
      if (idempotencyKey !== null && idempotencyHash !== null) {
        this.#assertTriggerIdempotency(record, spec.id, idempotencyKey, idempotencyHash)
      }
    }
    return { run: toPipeRun(record), created }
  }

  async getRun(runId: string): Promise<PipeRun> {
    return toPipeRun(await this.#run(runId))
  }

  async listRuns(filter: ListRunsFilter = {}, page: PageRequest = {}): Promise<Page<PipeRun>> {
    if (filter.status !== undefined && !isRunStatus(filter.status)) {
      throw fail("invalid_request", `Unknown run status ${JSON.stringify(filter.status)}.`, 400, {
        status: filter.status,
      })
    }
    return this.#store.listRuns(filter, page)
  }

  async listSteps(runId: string, page: PageRequest = {}): Promise<Page<StepAttemptRecord>> {
    await this.#run(runId)
    return this.#store.listSteps(runId, page)
  }

  async listHistory(runId: string, page: PageRequest = {}): Promise<Page<TransitionRecord>> {
    await this.#run(runId)
    return this.#store.listHistory(runId, page)
  }

  #receipt(envelope: SignalEnvelope, status: SignalStatus, delivered: boolean, duplicate: boolean): SignalReceipt {
    return {
      id: envelope.id,
      runId: envelope.runId,
      name: envelope.signalName,
      status,
      createdAt: envelope.createdAt,
      delivered,
      duplicate,
    }
  }

  /** Answer a repeated `idempotencyKey` with the original outcome; the same key must always mean the same signal. */
  #replayed(
    envelope: SignalEnvelope,
    content: SignalContent,
    request: { readonly runId: string; readonly signal: string; readonly idempotencyKey: string | null }
  ): SignalReceipt {
    // Reusing a key for different content is a client bug, not a replay.
    if (!sameSignalContent(content, envelope)) {
      throw fail(
        "idempotency_conflict",
        `Signal idempotency key ${JSON.stringify(request.idempotencyKey)} was already used with different content.`,
        409,
        request
      )
    }
    return this.#receipt(envelope, envelope.status, envelope.status === "delivered", true)
  }

  async signal(runId: string, name: string, data?: unknown, options: SignalOptions = {}): Promise<SignalReceipt> {
    if (typeof name !== "string" || name.trim() === "") {
      throw fail("invalid_request", "Signal name must be a non-empty string.", 400, { runId })
    }
    const { patch = null, goto = null, note = null } = options
    const idempotencyKey = normalizeOptionalKey(options.idempotencyKey, "idempotencyKey")
    if (patch !== null && !isPlainObject(patch)) {
      throw fail("invalid_request", "Signal patch must be a plain object.", 400, { runId, signal: name })
    }
    try {
      assertJsonSerializable({ data, patch })
    } catch (error) {
      throw fail("signal_invalid", `Signal "${name}" payload must be JSON: ${getErrorMessage(error)}`, 400, {
        runId,
        signal: name,
      })
    }
    const content: SignalContent = { signalName: name, payload: data ?? null, patch, gotoStep: goto, note }
    const request = { runId, signal: name, idempotencyKey }

    // A repeated key is answered with the original outcome before anything else is checked, so a sender
    // retrying after a timeout is never told that a delivered signal was rejected.
    if (idempotencyKey !== null) {
      const existing = await this.#store.findSignal(runId, name, idempotencyKey)
      if (existing) return this.#replayed(existing, content, request)
    }

    const record = await this.#run(runId)
    if (isTerminalRun(record.status)) {
      throw fail(
        "run_finished",
        `Run "${runId}" already finished with status "${record.status}" and cannot receive signals.`,
        410,
        { runId, status: record.status }
      )
    }
    const spec = this.#specs.get(record.workflowId)
    if (goto !== null && (typeof goto !== "string" || (spec !== undefined && !spec.steps.includes(goto)))) {
      throw fail("invalid_request", `Signal "goto" must name a step of workflow "${record.workflowId}".`, 400, {
        runId,
        signal: name,
        goto,
      })
    }

    const queued = await this.#store.enqueueSignal(
      {
        runId,
        signalName: name,
        payload: content.payload,
        patch,
        gotoStep: goto,
        note,
        idempotencyKey,
        expiresAt: null,
      },
      this.#now()
    )
    // A concurrent send with the same key got there first.
    if (queued.duplicate) return this.#replayed(queued.signal, content, request)
    const envelope = queued.signal

    // The engine drops a signal that no run is parked on, so keep knocking briefly: the run is usually
    // between its buffer poll and its park. Whatever is left stays buffered for the worker or the sweeper.
    const deadline = Date.now() + SIGNAL_WAKE_WINDOW_MS
    for (;;) {
      const receivers = await this.#engine.sendSignal({
        signal: signalAddress(runId, name),
        data: envelope,
        idempotencyKey: envelope.id,
      })
      if (receivers.includes(runId)) {
        // The engine handed the signal to the run's parked wait. Refresh the run if it parked during
        // the wake window, and always mark the buffered row delivered so an immediate idempotent replay
        // reports `delivered: true`.
        let waitKey = record.waiting?.signal === name ? record.waiting.waitKey : null
        if (waitKey === null) {
          const fresh = await this.#store.getRun(runId).catch(() => null)
          if (fresh?.waiting?.signal === name) waitKey = fresh.waiting.waitKey
        }
        await this.#store.markSignalDelivered(envelope.id, waitKey, this.#now())
        return this.#receipt(envelope, "delivered", true, false)
      }
      if (Date.now() >= deadline) break
      await delay(SIGNAL_WAKE_RETRY_MS)
    }
    return this.#receipt(envelope, envelope.status, false, false)
  }

  async cancel(runId: string): Promise<PipeRun> {
    const before = await this.#store.getRun(runId)
    if (!before) throw fail("run_not_found", `Run "${runId}" was not found.`, 404, { runId })
    const record = await this.#store.cancelRun(runId, this.#now())
    // Everything below is best-effort: the cancel is durable already, and the store refuses later
    // writes from any execution it interrupts. An idempotent repeat reports nothing new.
    if (before.status !== "canceled") {
      try {
        await this.#onCanceled?.(record)
      } catch (error) {
        this.#warn("Cancel notification failed", error, runId)
      }
      await emitHook(this.#hooks, this.#logger, "workflow:cancel", runEventOf(record))
    }
    await this.#engine.cancelRun(runId).catch(error => this.#warn("Engine cancel failed", error, runId))
    return toPipeRun(record)
  }

  async retry(runId: string, options: RetryOptions = {}): Promise<PipeRun> {
    const source = await this.#run(runId)
    if (source.status !== "failed" && source.status !== "canceled") {
      throw fail(
        "run_not_retryable",
        `Run "${runId}" cannot be retried with status "${source.status}". Only failed or canceled runs can be retried.`,
        409,
        {
          runId,
          status: source.status,
        }
      )
    }
    const spec = this.#spec(source.workflowId)
    const startStep = resolveStartStep(spec, options.startAt === undefined ? source.currentStep : options.startAt)
    // Tri-state: undefined inherits persisted source.stopAfter, null clears it, and a step ID overrides it.
    const stopStep = resolveStopAfter(
      spec,
      startStep,
      options.stopAfter === undefined ? source.stopAfter : options.stopAfter
    )
    const targetStep = spec.stepMap[startStep]
    if (!targetStep) {
      throw fail(
        "invalid_request",
        `Unknown startAt step ${JSON.stringify(startStep)} for workflow "${spec.id}".`,
        400,
        {
          workflowId: spec.id,
          startAt: startStep,
        }
      )
    }
    if (options.patch !== undefined && !isPlainObject(options.patch) && typeof options.patch !== "function") {
      throw fail("invalid_request", '"patch" must be a JSON object.', 400, { field: "patch" })
    }
    // The state the source run stopped on, optionally corrected, is the new run's initial state. Both
    // are handed on as JSON: the store copies them and the engine serializes them.
    const initialState =
      options.patch !== undefined
        ? (
            await validated(() =>
              applyStatePatch({ currentState: source.state, patch: options.patch, schema: spec.state })
            )
          ).state
        : source.state
    let normalizedInput: unknown
    if (Object.hasOwn(options, "input")) {
      normalizedInput = await validated(() => validateStepInput(targetStep, options.input))
    } else {
      const last = await this.#store.getLastStepInput(source.id, startStep)
      const sourceInputErrorCode =
        source.error?.stepId === startStep &&
        (source.error.code === "step_input_missing" || source.error.code === "step_input_invalid")
          ? source.error.code
          : null
      if (last.found && last.validated) {
        normalizedInput = await validated(() => resolveValidatedStoredInput(targetStep, last.input))
      } else if (source.transitionSeq === 0 && source.currentStep === startStep) {
        // Pending-canceled (or canceled on entry before any transition): `source.input` was already validated at trigger/retry time.
        normalizedInput = await validated(() => resolveValidatedStoredInput(targetStep, source.input))
      } else if (last.found) {
        normalizedInput = await validated(() =>
          resolveUnvalidatedStoredInput(targetStep, last.input, sourceInputErrorCode)
        )
      } else {
        normalizedInput = await validated(() => validateStepInput(targetStep, undefined))
      }
    }
    const firstStepId = spec.steps[0]!
    const firstStep = spec.stepMap[firstStepId]
    let externalKey: string | null
    if (!spec.key) {
      externalKey = source.externalKey
    } else if (startStep === firstStepId) {
      externalKey = evaluateWorkflowKey(spec, normalizedInput, initialState)
    } else if (!firstStep?.input) {
      externalKey = evaluateWorkflowKey(spec, undefined, initialState)
    } else {
      // Mid-workflow retry on a workflow whose entry step declares an input schema: look up the recorded entry
      // step input so `spec.key` always receives `steps[0].input`, falling back to `source.externalKey`.
      const entry = await this.#store.getLastStepInput(source.id, firstStepId)
      if (entry.found && entry.validated) {
        const entryInput = await validated(() => resolveValidatedStoredInput(firstStep, entry.input))
        externalKey = evaluateWorkflowKey(spec, entryInput, initialState)
      } else if (source.transitionSeq === 0 && source.currentStep === firstStepId) {
        const entryInput = await validated(() => resolveValidatedStoredInput(firstStep, source.input))
        externalKey = evaluateWorkflowKey(spec, entryInput, initialState)
      } else {
        externalKey = source.externalKey
      }
    }
    const { uniqueKey, entityKey } = deriveOverlapKeys(spec.overlap, externalKey)
    const note = options.note ?? `Retry of run "${runId}".`
    const { run } = await this.#insertRun({
      spec,
      input: {
        workflowId: spec.id,
        workflowVersion: spec.version,
        externalKey,
        retriedFromRunId: source.id,
        scheduleId: null,
        state: initialState,
        ...(normalizedInput !== undefined ? { input: normalizedInput } : {}),
        inputValidated: true,
        startAt: startStep,
        stopAfter: stopStep,
      },
      externalKey,
      uniqueKey,
      retriedFromRunId: source.id,
      scheduleId: null,
      stopAfter: stopStep,
      entityKey,
      idempotencyKey: null,
      idempotencyHash: null,
      startStep,
      note,
    })
    return run
  }

  async waitForRun(runId: string, options: WaitForRunOptions = {}): Promise<PipeRun> {
    return pollUntilFinished(() => this.getRun(runId), options)
  }
}

/** Build the canonical `run_wait_timeout` error shared by in-process and remote clients. */
export function runWaitTimeoutError(
  runId: string,
  timeoutMs: number,
  status: string | null,
  options: {
    readonly cause?: unknown
    readonly currentStep?: string | null
    readonly hasCustomCondition?: boolean
  } = {}
): PipeError {
  const { cause, currentStep, hasCustomCondition = false } = options
  const action = hasCustomCondition ? "satisfy the condition" : "finish"
  const context =
    status === null
      ? ""
      : currentStep === undefined
        ? ` (status "${status}")`
        : ` (status "${status}", step "${String(currentStep)}")`
  return new PipeError(`Run "${runId}" did not ${action} within ${timeoutMs}ms${context}.`, {
    code: "run_wait_timeout",
    ...(cause === undefined ? {} : { cause }),
    details: { runId, timeoutMs, status, ...(currentStep === undefined ? {} : { currentStep }) },
  })
}

/**
 * Re-read a run until `options.until` returns true (or, by default, the run has reached a terminal status:
 * `completed`, `stopped`, `failed`, or `canceled`), giving up once `timeoutMs` has passed. Always performs at least
 * one read (even when `timeoutMs <= 0`) and hands `read` the remaining wait budget in milliseconds so
 * remote transports can cap each request to the deadline.
 */
// oxlint-disable-next-line typescript/no-explicit-any
export async function pollUntilFinished<TRun extends PipeRun<any, any, any, any> = PipeRun>(
  read: (remainingMs: number) => Promise<TRun>,
  options: WaitForRunOptions<TRun>
): Promise<TRun> {
  const timeoutMs = options.timeoutMs ?? DEFAULT_WAIT_RUN_TIMEOUT_MS
  const pollIntervalMs = options.pollIntervalMs ?? DEFAULT_WAIT_RUN_POLL_MS
  const hasCustomCondition = options.until !== undefined
  const done = options.until ?? ((run: TRun) => isTerminalRun(run.status))
  const deadline = Date.now() + timeoutMs
  for (;;) {
    const remainingBeforeRead = Math.max(0, deadline - Date.now())
    const run = await read(remainingBeforeRead)
    if (done(run)) return run
    const remaining = deadline - Date.now()
    if (remaining <= 0) {
      throw runWaitTimeoutError(run.id, timeoutMs, run.status, {
        currentStep: run.currentStep,
        hasCustomCondition,
      })
    }
    await delay(Math.min(pollIntervalMs, remaining))
  }
}

/** Reject duplicate workflow IDs and transition budgets the engine cannot record. */
// oxlint-disable-next-line typescript/no-explicit-any
export function assertWorkflowSet(workflows: readonly AnyWorkflowDefinition<any>[]): void {
  const ids = new Set<string>()
  for (const workflow of workflows) {
    if (ids.has(workflow.id)) {
      throw fail("invalid_config", `Workflow "${workflow.id}" is registered more than once.`, undefined, {
        workflowId: workflow.id,
      })
    }
    ids.add(workflow.id)
    assertTransitionBudget(workflow)
  }
}

/** Validate every declared schedule's `state` and `input` against workflow schemas before `PipeServer` boots. */
// oxlint-disable-next-line typescript/no-explicit-any
export async function validateWorkflowSchedules(workflows: readonly AnyWorkflowDefinition<any>[]): Promise<void> {
  for (const workflow of workflows) {
    const entryStep = workflow.stepMap[workflow.steps[0]!]
    for (const entry of workflow.schedules) {
      try {
        await validated(() => validateInitialState(workflow.state, entry.state === undefined ? {} : entry.state))
        if (entryStep) {
          await validated(() => validateStepInput(entryStep, entry.input))
        }
      } catch (error) {
        const message = getErrorMessage(error)
        throw new PipeError(
          `Workflow "${workflow.id}" schedule "${entry.id}" has invalid initial state or input: ${message}`,
          {
            code: "definition_error",
            details: { workflowId: workflow.id, scheduleId: entry.id },
            cause: error,
          }
        )
      }
    }
  }
}

/** Package-internal helper invoked by `PipeServer`'s hidden schedule dispatcher. */
export function triggerScheduledRun(
  // oxlint-disable-next-line typescript/no-explicit-any
  client: PipeClient<any>,
  params: ScheduledTriggerParams
): Promise<TriggerResult> {
  const service = client as unknown as RunService
  return service[TRIGGER_SCHEDULED](params)
}

/**
 * Build a `PipeClient` on top of a store and an engine. `PipeServer` shares its own connection this way;
 * a stateless `PipeApi` process builds one over a connection it opens itself.
 */
// oxlint-disable-next-line typescript/no-explicit-any
export function createPipeClient<const TWorkflows extends readonly AnyWorkflowDefinition<any>[]>(
  deps: PipeClientDependencies<TWorkflows>
): PipeClient<TWorkflows> {
  assertWorkflowSet(deps.workflows)
  return new RunService(deps) as unknown as PipeClient<TWorkflows>
}

export interface PipeClientOptions<
  // oxlint-disable-next-line typescript/no-explicit-any
  TWorkflows extends readonly AnyWorkflowDefinition<any>[] = readonly AnyWorkflowDefinition<any>[],
> {
  /** Definitions of the workflows this client may trigger, signal, and retry. */
  readonly workflows: TWorkflows
  readonly database?: DatabaseConfig
  readonly logger?: PipeLogger
  readonly hooks?: Partial<PipeHooks>
}

/** A `PipeClient` that opened its own database connection, and therefore has to close it. */
export interface OwnedPipeClient<
  // oxlint-disable-next-line typescript/no-explicit-any
  TWorkflows extends readonly AnyWorkflowDefinition<any>[] = readonly AnyWorkflowDefinition<any>[],
> extends PipeClient<TWorkflows> {
  /** Verify the database answers, rejecting when it cannot be reached. */
  ping(): Promise<void>
  close(): Promise<void>
}

// oxlint-disable-next-line typescript/no-explicit-any
async function openDirectPipeClient<const TWorkflows extends readonly AnyWorkflowDefinition<any>[]>(
  options: PipeClientOptions<TWorkflows>
): Promise<OwnedPipeClient<TWorkflows>> {
  assertWorkflowSet(options.workflows)
  const logger = resolveLogger(options.logger)
  const connection = await openPipeConnection(parseDatabaseConfig(options.database), {
    logger,
  })
  // A cancel written here has to reach whichever node is executing the run, and at once. It goes out on
  // the control bus the way a server's own cancels do. This process executes nothing, so it only
  // publishes: a missed message is still caught by every node's fallback poll.
  const bus = openControlBus(connection, {
    onDisconnect: () => logger.warn("Control bus disconnected; cancels reach workers by polling until it returns"),
    onHandlerError: error => logger.warn("Control bus handler failed", { error: getErrorMessage(error) }),
  })
  const client = createPipeClient({
    store: connection.store,
    workflows: options.workflows,
    engine: connectionEngine(connection),
    hooks: createPipeHooks(options.hooks),
    logger,
    onCanceled: record => bus.publish({ type: "cancel", runId: record.id }),
  })
  return Object.assign(client, {
    ping: () => connection.store.ping(),
    close: async () => {
      await bus.close().catch(error => logger.warn("Control bus close failed", { error: getErrorMessage(error) }))
      await connection.close()
    },
  })
}

/**
 * Factory namespace merged with the `PipeClient<TWorkflows>` interface:
 * - `PipeClient.open({ workflows, database })`: direct database control client without starting a worker.
 * - `PipeClient.http<TSource>({ baseUrl, token })`: remote HTTP control client with zero runtime engine state.
 */
export const PipeClient: {
  // oxlint-disable-next-line typescript/no-explicit-any
  open<const TWorkflows extends readonly AnyWorkflowDefinition<any>[]>(
    options: PipeClientOptions<TWorkflows>
  ): Promise<OwnedPipeClient<TWorkflows>>
  // oxlint-disable-next-line typescript/no-explicit-any
  http<TSource = readonly AnyWorkflowDefinition<any>[]>(
    options: HttpPipeClientOptions
  ): PipeClient<ExtractWorkflows<TSource>>
} = {
  open: openDirectPipeClient,
  http: buildHttpPipeClient,
}
