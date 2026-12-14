import { createHash } from "node:crypto"
import type { StandardSchemaV1 } from "@standard-schema/spec"
import type { LoggerClass } from "@we-are-singular/logger"
import { buildHttpPipeClient, type HttpPipeClientOptions } from "../client/http-client.js"
import { getErrorMessage, PipeError } from "../core/errors.js"
import { applyStatePatch, assertJsonSerializable, isPlainObject, validateInitialState } from "../core/state.js"
import type { PipeRun, RunStatus, StepAttemptRecord, TransitionRecord, WorkflowGraph } from "../core/types.js"
import type { AnyWorkflowDefinition, WorkflowDefinition } from "../core/workflow.js"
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

/** What `GET /workflows` lists about one registered workflow. Carries no step handlers. */
export interface WorkflowInfo {
  readonly id: string
  readonly version: string
  readonly maxTransitions: number
  readonly steps: readonly string[]
  readonly graph: WorkflowGraph
  readonly meta?: Readonly<Record<string, unknown>>
}

/** One workflow plus how its runs are distributed. */
export interface WorkflowDetail extends WorkflowInfo {
  readonly counts: WorkflowRunCounts
}

export interface TriggerOptions<TState = Record<string, unknown>, TStepId extends string = string> {
  /** Initial state, validated against the workflow's state schema. */
  readonly state: TState
  /** Free-form business key to find the run by later. */
  readonly externalKey?: string | null
  /** Step to start at instead of the first one. */
  readonly startAt?: TStepId | null
  /** Replaying the same key returns the original run instead of creating a second one. */
  readonly idempotencyKey?: string | null
}

// oxlint-disable-next-line typescript/no-explicit-any
export interface TriggerResult<TRun extends PipeRun<any, any> = PipeRun> {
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
  /** Partial state object applied to the source run's final state before the new run starts. */
  readonly patch?: TStatePatch
  readonly note?: string
}

// oxlint-disable-next-line typescript/no-explicit-any
export interface WaitForRunOptions<TRun extends PipeRun<any, any> = PipeRun> {
  /** Give up after this long (default: 5 minutes). */
  readonly timeoutMs?: number
  /** How often to re-read the run (default: 100ms). */
  readonly pollIntervalMs?: number
  /** Predicate checked after each poll; resolves once it returns `true` (default: run reaches a terminal status). */
  readonly until?: (run: TRun) => boolean
}

type IsAny<T> = 0 extends 1 & T ? true : false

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

type RunOfSingleWorkflow<TWf> =
  // oxlint-disable-next-line typescript/no-explicit-any
  TWf extends WorkflowDefinition<infer TStateOut, any, infer TStepIds, any, any, any, any>
    ? IsAny<TStateOut> extends true
      ? PipeRun<Record<string, unknown>, string>
      : PipeRun<TStateOut, TStepIds extends readonly string[] ? TStepIds[number] : string>
    : PipeRun<Record<string, unknown>, string>

export type RunForWorkflow<
  // oxlint-disable-next-line typescript/no-explicit-any
  TWorkflows extends readonly AnyWorkflowDefinition<any>[],
  TId extends string = WorkflowIdArg<TWorkflows>,
> =
  IsAny<TId> extends true
    ? // oxlint-disable-next-line typescript/no-explicit-any
      PipeRun<any, any>
    : IsWideWorkflows<TWorkflows> extends true
      ? PipeRun<Record<string, unknown>, string>
      : RunOfSingleWorkflow<WorkflowById<TWorkflows, TId>>

type TriggerOptionsOfSingle<TWf> =
  // oxlint-disable-next-line typescript/no-explicit-any
  TWf extends WorkflowDefinition<any, any, infer TStepIds, any, infer TStateIn, any, any>
    ? TriggerOptions<
        IsAny<TStateIn> extends true ? Record<string, unknown> : TStateIn,
        TStepIds extends readonly string[] ? TStepIds[number] : string
      >
    : TriggerOptions<Record<string, unknown>, string>

export type TriggerOptionsFor<
  // oxlint-disable-next-line typescript/no-explicit-any
  TWorkflows extends readonly AnyWorkflowDefinition<any>[],
  TId extends string = WorkflowIdArg<TWorkflows>,
> =
  IsAny<TId> extends true
    ? // oxlint-disable-next-line typescript/no-explicit-any
      TriggerOptions<any, string>
    : IsWideWorkflows<TWorkflows> extends true
      ? TriggerOptions<Record<string, unknown>, string>
      : TriggerOptionsOfSingle<WorkflowById<TWorkflows, TId>>

type StepIdsOfWorkflow<TWf> =
  // oxlint-disable-next-line typescript/no-explicit-any
  TWf extends WorkflowDefinition<any, any, infer TStepIds, any, any, any, any>
    ? IsAny<TStepIds> extends true
      ? string
      : TStepIds extends readonly string[]
        ? TStepIds[number]
        : string
    : string

type StateOutOfWorkflow<TWf> =
  // oxlint-disable-next-line typescript/no-explicit-any
  TWf extends WorkflowDefinition<infer TStateOut, any, any, any, any, any, any>
    ? IsAny<TStateOut> extends true
      ? Record<string, unknown>
      : TStateOut
    : Record<string, unknown>

export type ListRunsFilterFor<
  // oxlint-disable-next-line typescript/no-explicit-any
  TWorkflows extends readonly AnyWorkflowDefinition<any>[],
  TId extends WorkflowIdArg<TWorkflows> | undefined = undefined,
> =
  IsAny<TId> extends true
    ? ListRunsFilter
    : {
        readonly workflowId?: TId
        readonly status?: RunStatus
        readonly step?: IsWideWorkflows<TWorkflows> extends true
          ? string
          : [TId] extends [WorkflowIdArg<TWorkflows>]
            ? TId extends string
              ? StepIdsOfWorkflow<WorkflowById<TWorkflows, TId>>
              : StepIdsOfWorkflow<TWorkflows[number]>
            : StepIdsOfWorkflow<TWorkflows[number]>
        readonly externalKey?: string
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
  TWf extends WorkflowDefinition<any, any, any, any, any, infer TSignals, infer TStepSignals>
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

/**
 * Infers the trigger input state shape (`z.input<...>`) for workflow `TId` from any `TSource` accepted by
 * `PipeClient.http<TSource>()` (`typeof server`, `typeof api`, `TestPipeServer`, `PipeClient`, workflow tuple,
 * or single workflow).
 */
export type InferWorkflowStateInput<
  TSource,
  TId extends WorkflowIdArg<ExtractWorkflows<TSource>> = WorkflowIdArg<ExtractWorkflows<TSource>>,
> = TriggerOptionsFor<ExtractWorkflows<TSource>, TId>["state"]

/**
 * Infers the frozen `DeepReadonly` snapshot state shape (`PipeRun["state"]`) for workflow `TId` from any
 * `TSource` accepted by `PipeClient.http<TSource>()`.
 */
export type InferWorkflowState<
  TSource,
  TId extends WorkflowIdArg<ExtractWorkflows<TSource>> = WorkflowIdArg<ExtractWorkflows<TSource>>,
> = RunForWorkflow<ExtractWorkflows<TSource>, TId>["state"]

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
  trigger<TId extends WorkflowIdArg<TWorkflows>>(
    workflowId: TId,
    options: TriggerOptionsFor<TWorkflows, TId>
  ): Promise<TriggerResult<RunForWorkflow<TWorkflows, TId>>>
  getRun<TId extends WorkflowIdArg<TWorkflows> = WorkflowIdArg<TWorkflows>>(
    runId: string
  ): Promise<RunForWorkflow<TWorkflows, TId>>
  listRuns<TId extends WorkflowIdArg<TWorkflows> | undefined = undefined>(
    filter?: ListRunsFilterFor<TWorkflows, TId>,
    page?: PageRequest
  ): Promise<
    Page<
      [TId] extends [WorkflowIdArg<TWorkflows>]
        ? TId extends WorkflowIdArg<TWorkflows>
          ? RunForWorkflow<TWorkflows, TId>
          : RunForWorkflow<TWorkflows, WorkflowIdArg<TWorkflows>>
        : RunForWorkflow<TWorkflows, WorkflowIdArg<TWorkflows>>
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
  /** Resolve with the run once `options.until` returns true, or once it is `completed`, `failed`, or `canceled` by default. */
  waitForRun<TId extends WorkflowIdArg<TWorkflows> = WorkflowIdArg<TWorkflows>>(
    runId: string,
    options?: WaitForRunOptions<RunForWorkflow<TWorkflows, TId>>
  ): Promise<RunForWorkflow<TWorkflows, TId>>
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

// oxlint-disable-next-line typescript/no-explicit-any
type ErasedWorkflow = WorkflowDefinition<Record<string, unknown>, any, readonly string[], string, any, any>

/** The parts of a signal that an `idempotencyKey` stays bound to. */
type SignalContent = Pick<SignalEnvelope, "signalName" | "payload" | "patch" | "gotoStep" | "note">

function delay(ms: number): Promise<void> {
  return new Promise(resolve => setTimeout(resolve, ms))
}

function infoOf(spec: ErasedWorkflow): WorkflowInfo {
  return {
    id: spec.id,
    version: spec.version,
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
function triggerFingerprint(input: {
  readonly state: Record<string, unknown>
  readonly startAt: string
  readonly externalKey: string | null
}): string {
  return createHash("sha256").update(canonicalJson(input)).digest("hex")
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

  async trigger(workflowId: string, options: TriggerOptions): Promise<TriggerResult> {
    const spec = this.#spec(workflowId)
    const { state, externalKey = null, startAt = null, idempotencyKey = null } = options
    const startStep = resolveStartStep(spec, startAt)
    const initialState = await validated(() => validateInitialState(spec.state, state))
    // The engine persists and replays this input as JSON, so it is built as JSON from the start.
    const normalizedState = JSON.parse(JSON.stringify(initialState)) as Record<string, unknown>
    const idempotencyHash =
      idempotencyKey !== null ? triggerFingerprint({ state: normalizedState, startAt: startStep, externalKey }) : null

    if (idempotencyKey !== null) {
      const existing = await this.#store.getRunByIdempotencyKey(spec.id, idempotencyKey)
      if (existing) {
        this.#assertTriggerIdempotency(existing, spec.id, idempotencyKey, idempotencyHash!)
        return { run: toPipeRun(existing), created: false }
      }
    }

    const entityKey = spec.concurrencyKey ? (spec.concurrencyKey(initialState) ?? null) : null
    const input: RunInput = {
      workflowId: spec.id,
      workflowVersion: spec.version,
      externalKey,
      retriedFromRunId: null,
      state: normalizedState,
      startAt: startStep,
    }
    return this.#insertRun({
      spec,
      input,
      externalKey,
      retriedFromRunId: null,
      entityKey,
      idempotencyKey,
      idempotencyHash,
      startStep,
      note: null,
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
    readonly retriedFromRunId: string | null
    readonly entityKey: string | null
    readonly idempotencyKey: string | null
    readonly idempotencyHash: string | null
    readonly startStep: string
    readonly note: string | null
  }): Promise<TriggerResult> {
    const { spec, input, externalKey, retriedFromRunId, entityKey, idempotencyKey, idempotencyHash, startStep, note } =
      params
    const engineRun = await this.#engine.createRun({ workflowId: spec.id, version: spec.version, input })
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
          retriedFromRunId,
          entityKey,
          idempotencyKey,
          idempotencyHash,
          startStep,
          state: input.state,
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
    const { patch = null, goto = null, note = null, idempotencyKey = null } = options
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
    if (!isTerminalRun(source.status) || source.status === "completed") {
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
    // The state the source run stopped on, optionally corrected, is the new run's initial state. Both
    // are handed on as JSON: the store copies them and the engine serializes them.
    const initialState = options.patch
      ? (
          await validated(() =>
            applyStatePatch({ currentState: source.state, patch: options.patch, schema: spec.state })
          )
        ).state
      : source.state
    const entityKey = spec.concurrencyKey ? (spec.concurrencyKey(initialState) ?? null) : null
    const note = options.note ?? `Retry of run "${runId}".`
    const { run } = await this.#insertRun({
      spec,
      input: {
        workflowId: spec.id,
        workflowVersion: spec.version,
        externalKey: source.externalKey,
        retriedFromRunId: source.id,
        state: initialState,
        startAt: startStep,
      },
      externalKey: source.externalKey,
      retriedFromRunId: source.id,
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
 * `completed`, `failed`, or `canceled`), giving up once `timeoutMs` has passed. Always performs at least
 * one read (even when `timeoutMs <= 0`) and hands `read` the remaining wait budget in milliseconds so
 * remote transports can cap each request to the deadline.
 */
// oxlint-disable-next-line typescript/no-explicit-any
export async function pollUntilFinished<TRun extends PipeRun<any, any> = PipeRun>(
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
  readonly uniqueExternalKey?: boolean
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
    uniqueExternalKey: options.uniqueExternalKey ?? false,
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
