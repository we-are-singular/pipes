import type { LoggerClass } from "@we-are-singular/logger"
import type { Workflow as EngineWorkflow } from "openworkflow"
import { PipeError, getErrorMessage } from "../../core/errors.js"
import { reduceStepOutcome, type ReducerResult, type WorkflowMachineState } from "../../core/reducer.js"
import { isPlainObject } from "../../core/state.js"
import type { DurableStepOutcome, RunStatus } from "../../core/types.js"
import type { WorkflowDefinition } from "../../core/workflow.js"
import type { AbortRegistry } from "../abort-registry.js"
import { SINGLE_ATTEMPT_POLICY } from "../engine/budget.js"
import { emitHook, type PipeHookRegistry, type RunEvent, type StepEvent } from "../hooks.js"
import {
  hasRunOutput,
  isTerminalRun,
  type CommitResult,
  type PipeStore,
  type RunProjection,
  type StepFinalize,
} from "../store.js"
import type { ContextLifecycle } from "./context-lifecycle.js"

/** JSON input OpenWorkflow persists with the run and hands back on every replay. */
export interface RunInput {
  readonly workflowId: string
  readonly workflowVersion: string
  readonly externalKey: string | null
  readonly retriedFromRunId: string | null
  /** OpenWorkflow schedule ID when triggered by a cron schedule, or `null`/omitted for manual runs. */
  readonly scheduleId?: string | null
  /** Validated initial state. */
  readonly state: Record<string, unknown>
  /** Optional validated primer input passed at trigger/retry time. */
  readonly input?: unknown
  /** True when `input` was already validated against the entry step's schema (avoids double-transforming). */
  readonly inputValidated?: boolean
  /** Step to start at, or `null` for the first step. */
  readonly startAt: string | null
  /** Step boundary after which outgoing transitions halt the run with `status: "stopped"`, or `null`/omitted. */
  readonly stopAfter?: string | null
}

/** Summary the workflow function returns to OpenWorkflow once the pipes run has halted. */
export interface RunResult {
  readonly status: RunStatus
  readonly transitionSeq: number
}

export interface RunDriverDependencies {
  readonly store: PipeStore
  readonly hooks: PipeHookRegistry
  readonly logger: LoggerClass
  readonly aborts: AbortRegistry
  readonly ctx?: ContextLifecycle
  readonly stepTimeoutMs: number
  /** True once `stop()` began draining: steps yield instead of starting new work. */
  readonly isShuttingDown: () => boolean
  /** Called exactly once when this node is done executing the run, whether it returned or threw. */
  readonly onExecutionEnded?: (runId: string) => void
}

export type AnyWorkflow = WorkflowDefinition<Record<string, unknown>, unknown, readonly string[]>
export type Machine = WorkflowMachineState<Record<string, unknown>, string>
export type Reduced = ReducerResult<Record<string, unknown>, string>

// OpenWorkflow keeps the step API and the workflow-function parameters out of its public types, so
// they are derived from the `Workflow` it does export instead of being reached for through internals.
export type RunParams = Parameters<EngineWorkflow<RunInput, RunResult, RunInput>["fn"]>[0]
export type StepApi = RunParams["step"]

/** The run no longer accepts writes from this node (canceled, finished, or raced ahead). */
export const ABANDONED: DurableStepOutcome = { kind: "aborted", reason: "cancel", metrics: null }

/** OpenWorkflow's `step.sleep` takes a duration string; a bare number is milliseconds. */
export const milliseconds = (value: number): `${number}` => `${value}`

/** Bounded retry budget for idempotent, fenced store writes (`beginStep`, `commitTransition`, `parkStep`). */
const STORE_RETRY_ATTEMPTS = 3
const STORE_RETRY_BASE_MS = 25
/** PostgreSQL SQLSTATE class prefixes for deterministic errors that retrying can never fix. */
const NON_TRANSIENT_SQLSTATE_PREFIXES = ["22", "23", "42"] as const

function sleepMs(ms: number): Promise<void> {
  return new Promise(resolve => setTimeout(resolve, ms))
}

function isTransientStoreError(error: unknown): boolean {
  if (error instanceof PipeError) return false
  if (error instanceof TypeError || error instanceof RangeError || error instanceof SyntaxError) return false
  if (!(error instanceof Error)) return false
  const code = (error as { readonly code?: unknown }).code
  if (typeof code === "string" && NON_TRANSIENT_SQLSTATE_PREFIXES.some(prefix => code.startsWith(prefix))) {
    return false
  }
  return true
}

export function isRunInput(value: unknown): value is RunInput {
  return (
    isPlainObject(value) &&
    typeof value.workflowId === "string" &&
    typeof value.workflowVersion === "string" &&
    isPlainObject(value.state) &&
    (value.startAt === null || typeof value.startAt === "string") &&
    (value.stopAfter === undefined || value.stopAfter === null || typeof value.stopAfter === "string")
  )
}

export function projectionOf(machine: Machine): RunProjection {
  return {
    status: machine.status,
    currentStep: machine.currentStep,
    state: machine.state,
    waiting: machine.waiting,
    error: machine.error,
    metrics: machine.metrics,
    totalTransitions: machine.totalTransitions,
    stepVisits: machine.stepVisits,
  }
}

export function runEventOfMachine(runId: string, run: RunInput, current: Machine): RunEvent {
  return {
    runId,
    workflowId: run.workflowId,
    externalKey: run.externalKey,
    retriedFromRunId: run.retriedFromRunId,
    scheduleId: run.scheduleId ?? null,
    stopAfter: current.stopAfter,
    ...projectionOf(current),
    input: run.input === undefined ? null : run.input,
    output: hasRunOutput(current.status) ? (current.finalOutput === undefined ? null : current.finalOutput) : null,
    transitionSeq: current.transitionSeq,
  }
}

export function stepEventOf(runId: string, run: RunInput, stepKey: string, current: Machine): StepEvent {
  return {
    runId,
    workflowId: run.workflowId,
    externalKey: run.externalKey,
    stepId: current.currentStep!,
    stepKey,
    visit: current.visit,
    attempt: current.attempt,
    infraAttempt: current.infraAttempt,
  }
}

/**
 * Retry an idempotent, fenced store write across short transient database blips. Only invoked inside
 * `step.run` callbacks so jitter never runs in the replay body.
 */
export async function retryStoreOp<T>(
  logger: LoggerClass,
  runId: string,
  operation: string,
  action: () => Promise<T>
): Promise<T> {
  for (let attempt = 1; ; attempt += 1) {
    try {
      return await action()
    } catch (error) {
      if (attempt >= STORE_RETRY_ATTEMPTS || !isTransientStoreError(error)) throw error
      const delayMs = Math.round(STORE_RETRY_BASE_MS * 2 ** (attempt - 1) * (1 + Math.random()))
      logger.warn("Transient store error; retrying", {
        runId,
        operation,
        attempt,
        maxAttempts: STORE_RETRY_ATTEMPTS,
        delayMs,
        error: getErrorMessage(error),
      })
      await sleepMs(delayMs)
    }
  }
}

/**
 * Run `body` under a unique engine step name. The first pass executes it, reduces the result, and
 * lets `commit` persist it. Every later replay only receives the memoized event and reduces it again,
 * so user code, hooks, and writes never repeat. `commit` returns the result to continue from, which
 * lets it abandon the run when the store fences this node out.
 */
export async function durable<T>(
  step: StepApi,
  name: string,
  body: () => Promise<T>,
  reduce: (event: T) => Reduced,
  commit: (event: T, reduced: Reduced) => Promise<Reduced>
): Promise<Reduced> {
  let committed: Reduced | undefined
  const event = await step.run({ name, retryPolicy: SINGLE_ATTEMPT_POLICY }, async () => {
    const produced = await body()
    committed = await commit(produced, reduce(produced))
    return produced
  })
  return committed ?? reduce(event)
}

/**
 * Fire observable hooks after the matching transition has committed (`"applied"`). Never called on
 * `"rejected"` commits so canceled or fenced executions do not emit events that never took effect.
 */
export async function fireHooks(
  deps: Pick<RunDriverDependencies, "hooks" | "logger">,
  runId: string,
  run: RunInput,
  reduced: Reduced,
  attempt?: { readonly event: StepEvent; readonly outcome: DurableStepOutcome }
): Promise<void> {
  const { transition, machine: next } = reduced
  if (transition) {
    await emitHook(deps.hooks, deps.logger, "step:transition", {
      ...transition,
      runId,
      workflowId: run.workflowId,
      externalKey: run.externalKey,
    })
  }
  if (attempt) {
    const { event, outcome } = attempt
    if (outcome.kind === "directive") {
      if (next.status === "waiting" && next.waiting) {
        await emitHook(deps.hooks, deps.logger, "wait:parked", {
          runId,
          workflowId: run.workflowId,
          externalKey: run.externalKey,
          waiting: next.waiting,
        })
      }
      await emitHook(deps.hooks, deps.logger, "step:after", { ...event, outcome })
    } else if (outcome.kind === "infra_retry" || outcome.kind === "failed") {
      await emitHook(deps.hooks, deps.logger, "step:error", { ...event, error: outcome.error })
    }
  } else if (next.status === "waiting" && next.waiting) {
    await emitHook(deps.hooks, deps.logger, "wait:parked", {
      runId,
      workflowId: run.workflowId,
      externalKey: run.externalKey,
      waiting: next.waiting,
    })
  }
  if (next.status === "completed") {
    await emitHook(deps.hooks, deps.logger, "workflow:complete", runEventOfMachine(runId, run, next))
  } else if (next.status === "stopped") {
    await emitHook(deps.hooks, deps.logger, "workflow:stop", runEventOfMachine(runId, run, next))
  } else if (next.status === "failed") {
    await emitHook(deps.hooks, deps.logger, "workflow:fail", runEventOfMachine(runId, run, next))
  }
}

export async function commitTransition(
  workflow: AnyWorkflow,
  deps: Pick<RunDriverDependencies, "store" | "logger">,
  runId: string,
  reduced: Reduced,
  from: Machine,
  at: string,
  finalize?: StepFinalize
): Promise<{ readonly reduced: Reduced; readonly status: CommitResult }> {
  const { transition, machine: next } = reduced
  if (!transition) return { reduced, status: "duplicate" }
  const status = await retryStoreOp(deps.logger, runId, "commitTransition", () =>
    deps.store.commitTransition({
      runId,
      seq: transition.seq,
      transition,
      run: projectionOf(next),
      ...(hasRunOutput(next.status) ? { finalOutput: next.finalOutput === undefined ? null : next.finalOutput } : {}),
      updatedAt: at,
      finishedAt: isTerminalRun(next.status) ? at : null,
      ...(finalize ? { finalize } : {}),
    })
  )
  // The run is gone, terminal, or a newer transition already won: stop working on it.
  return {
    reduced: status === "rejected" ? reduceStepOutcome(workflow, from, ABANDONED, at) : reduced,
    status,
  }
}
