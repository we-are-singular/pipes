import { freeze, type Patch as ImmerPatch } from "immer"
import { DEFAULT_WAIT_TIMEOUT_MS, MAX_WAIT_TIMEOUT_MS } from "./directives.js"
import { getErrorMessage, PipeError } from "./errors.js"
import { assertJsonSerializable } from "./state.js"
import { DEFAULT_STEP_RETRY_POLICY, type StepBaseConfig } from "./step.js"
import type {
  DeepReadonly,
  DurableStepOutcome,
  RunError,
  RunMetrics,
  RunStatus,
  StepExecutionPhase,
  StepHistory,
  StepHistoryEntry,
  StepMetrics,
  StepRef,
  StepRetryPolicy,
  TransitionRecord,
  WaitInfo,
  WaitTimeoutPolicy,
} from "./types.js"
import type { WorkflowDefinition } from "./workflow.js"

/** Structural workflow shape needed by the pure reducer (independent of `TAppCtx` and step `TOutput`). */
type ReducibleWorkflow<TState extends object, TStepIds extends readonly string[]> = Pick<
  WorkflowDefinition<TState, unknown, TStepIds>,
  "id" | "steps" | "maxTransitions" | "defaults"
> & {
  readonly stepMap: Readonly<Record<TStepIds[number], StepBaseConfig<TStepIds[number]> & { readonly pipe?: unknown }>>
}

/** Reason a workflow parked on `step.sleep`. */
export type SleepReason = "next" | "goto" | "retry" | "infra_retry" | "shutdown"

/** Pure deterministic workflow machine snapshot reconstructed strictly from memoized replay outcomes. */
export interface WorkflowMachineState<
  TState extends object = Record<string, unknown>,
  TStepId extends string = string,
> {
  readonly status: RunStatus
  readonly currentStep: TStepId | null
  /** Optional step boundary after which outgoing transitions (`next()` / `goto()`) halt the run with `status: "stopped"`. */
  readonly stopAfter: TStepId | null
  readonly state: DeepReadonly<TState>
  /** Active step input payload passed into the current step (seeded from `run.input`). */
  readonly activeInput: unknown
  /** True when `activeInput` was already validated/transformed by the target step's `input` schema. */
  readonly activeInputValidated: boolean
  /** Validated `run()` output preserved across `waitFor()` suspend/resume (including chained waits). */
  readonly parkedOutput: unknown
  /** Execution phase for the next step execution (`"pipe"` skips `run()` on `waitFor` wakeup). */
  readonly resumePhase: StepExecutionPhase
  /** Chronological step execution history reconstructed deterministically from replay outcomes. */
  readonly history: readonly StepHistoryEntry[]
  /** Final workflow output captured on completion (last-step `next()` or `done()`), else `null`. */
  readonly finalOutput: unknown
  /** True only when the last step returned `next(..., { delayMs > 0 })` and awaits completion after sleep. */
  readonly pendingCompletion: boolean
  readonly visit: number
  readonly attempt: number
  readonly infraAttempt: number
  readonly waitEpoch: number
  readonly execEpoch: number
  readonly totalTransitions: number
  readonly transitionSeq: number
  readonly stepVisits: Readonly<Record<string, number>>
  readonly signalData: unknown
  readonly signalName: string | null
  readonly timedOutSignal: string | null
  readonly waiting: WaitInfo | null
  readonly waitTimeoutPolicy: WaitTimeoutPolicy<TStepId> | null
  readonly error: RunError | null
  readonly metrics: RunMetrics
}

/** Pure transition delta emitted by the reducer for persistence in `pipes_transitions`. */
export type MachineTransitionEvent<TStepId extends string = string> = Omit<TransitionRecord<TStepId>, "id" | "runId">

/** Deterministic action returned by the reducer directing the workflow driver loop. */
export type ReducerNextAction =
  | { readonly kind: "execute_step"; readonly stepKey: string }
  | { readonly kind: "wait_signal"; readonly waitKey: string; readonly signal: string; readonly timeoutMs: number }
  | {
      readonly kind: "sleep"
      readonly reason: Exclude<SleepReason, "shutdown">
      readonly sleepKey: string
      readonly durationMs: number
    }
  | { readonly kind: "yield_shutdown"; readonly sleepKey: string; readonly durationMs: number }
  | { readonly kind: "halt" }

export interface ReducerResult<TState extends object, TStepId extends string> {
  readonly machine: WorkflowMachineState<TState, TStepId>
  readonly transition: MachineTransitionEvent<TStepId> | null
  readonly action: ReducerNextAction
}

/** Create an empty rolled-up `RunMetrics` baseline. */
export function createEmptyRunMetrics(): RunMetrics {
  return { durationMs: 0, stepCount: 0, counters: {} }
}

/** Deterministically merge one step's `StepMetrics` into the run's aggregate `RunMetrics`. */
export function rollUpRunMetrics(existing: RunMetrics, stepMetrics: StepMetrics | null | undefined): RunMetrics {
  if (!stepMetrics) return existing
  const counters: Record<string, number> = { ...existing.counters }
  if (stepMetrics.counters) {
    for (const [key, value] of Object.entries(stepMetrics.counters)) {
      if (Number.isFinite(value)) counters[key] = (counters[key] ?? 0) + value
    }
  }
  return {
    durationMs: existing.durationMs + (stepMetrics.durationMs ?? 0),
    stepCount: existing.stepCount + 1,
    counters,
  }
}

/** Construct the minimal 2-method read-only `StepHistory` view over a deterministic entry list. */
export function createStepHistory<TSteps extends readonly StepRef[] = readonly StepRef[]>(
  entries: readonly StepHistoryEntry[]
): StepHistory<TSteps> {
  const snapshot = Object.freeze([...entries])

  const resolveStepId = (step: string | StepRef | undefined): string | undefined => {
    if (step === undefined) return undefined
    return typeof step === "string" ? step : step.id
  }

  const last = (step?: string | StepRef): StepHistoryEntry | undefined => {
    const id = resolveStepId(step)
    if (id === undefined) return snapshot.length > 0 ? snapshot[snapshot.length - 1] : undefined
    for (let i = snapshot.length - 1; i >= 0; i -= 1) {
      const entry = snapshot[i]!
      if (entry.stepId === id) return entry
    }
    return undefined
  }

  const all = (step?: string | StepRef): readonly StepHistoryEntry[] => {
    const id = resolveStepId(step)
    if (id === undefined) return snapshot
    return Object.freeze(snapshot.filter(entry => entry.stepId === id))
  }

  return { last, all } as StepHistory<TSteps>
}

function findLastStepInput(
  entries: readonly StepHistoryEntry[],
  stepId: string
): { readonly found: boolean; readonly input: unknown } {
  for (let i = entries.length - 1; i >= 0; i -= 1) {
    const entry = entries[i]!
    if (entry.stepId === stepId) return { found: true, input: entry.input }
  }
  return { found: false, input: undefined }
}

/** Look up the most recent recorded input for `stepId` from the deterministic history ledger. */
export function lookupLastStepInput(entries: readonly StepHistoryEntry[], stepId: string): unknown {
  return findLastStepInput(entries, stepId).input
}

/** Compute deterministic OpenWorkflow step name encoding all loop dimensions. */
export function buildStepKey(p: {
  readonly stepId: string
  readonly visit: number
  readonly attempt: number
  readonly waitEpoch: number
  readonly infraAttempt: number
  readonly execEpoch: number
}): string {
  return `step:${encodeURIComponent(p.stepId)}:v${p.visit}:a${p.attempt}:w${p.waitEpoch}:i${p.infraAttempt}:e${p.execEpoch}`
}

/**
 * `shutdown_yield` parks for this long so `Worker.stop()` can drain; the next claim resumes the step.
 * Deliberately not the shutdown backoff: it only has to outlast the drain.
 */
export const SHUTDOWN_PARK_MS = 1_000

/** Compute deterministic wait key for `step.waitForSignal` and `pipes_signal_buffer` consumption. */
export function buildWaitKey(p: {
  readonly stepId: string
  readonly visit: number
  readonly waitEpoch: number
}): string {
  return `wait:${encodeURIComponent(p.stepId)}:v${p.visit}:w${p.waitEpoch}`
}

/** Compute deterministic sleep key for delayed `next`/`goto`/`retry`, `infra_retry`, or `shutdown_yield`. */
export function buildSleepKey(p: {
  readonly reason: SleepReason
  readonly stepId: string
  readonly visit: number
  readonly attempt: number
  readonly waitEpoch?: number
  readonly infraAttempt: number
  readonly execEpoch: number
}): string {
  const waitSeg = p.waitEpoch !== undefined && p.waitEpoch > 0 ? `:w${p.waitEpoch}` : ""
  return `sleep:${p.reason}:${encodeURIComponent(p.stepId)}:v${p.visit}:a${p.attempt}${waitSeg}:i${p.infraAttempt}:e${p.execEpoch}`
}

/** Maximum finite timestamp supported by ECMAScript `Date` (`±8.64e15` ms from epoch). */
const MAX_ECMA_TIME_MS = 8.64e15

/** Compute bounded exponential backoff delay for pipes-owned infrastructure retries. */
export function computeRetryBackoffMs(policy: StepRetryPolicy | undefined, infraAttempt: number): number {
  const initial = policy?.initialIntervalMs ?? DEFAULT_STEP_RETRY_POLICY.initialIntervalMs
  const coeff = policy?.backoffCoefficient ?? DEFAULT_STEP_RETRY_POLICY.backoffCoefficient
  const max = policy?.maximumIntervalMs ?? DEFAULT_STEP_RETRY_POLICY.maximumIntervalMs
  const exponent = Number.isFinite(infraAttempt) ? Math.max(0, infraAttempt - 1) : 0
  const delay = Math.round(initial * coeff ** exponent)
  if (Number.isNaN(delay) || Number.isNaN(max)) return 0
  const clamped = Math.max(0, Math.min(max, delay))
  return Number.isFinite(clamped) ? clamped : DEFAULT_STEP_RETRY_POLICY.maximumIntervalMs
}

export interface CreateInitialMachineStateOptions<TStepId extends string = string> {
  readonly startAt?: TStepId
  readonly stopAfter?: TStepId | null
  readonly input?: unknown
  readonly inputValidated?: boolean
}

/** Build the initial machine state at run start (optionally starting at `startAt` with primer `input` and `stopAfter` boundary). */
export function createInitialMachineState<TState extends object, TStepIds extends readonly string[]>(
  workflow: ReducibleWorkflow<TState, TStepIds>,
  initialState: DeepReadonly<TState>,
  options: CreateInitialMachineStateOptions<TStepIds[number]> = {}
): WorkflowMachineState<TState, TStepIds[number]> {
  const startStep = (options.startAt ?? workflow.steps[0]) as TStepIds[number] | undefined
  if (!startStep || !workflow.steps.includes(startStep)) {
    throw new PipeError(`Invalid startAt step "${String(options.startAt)}" for workflow "${workflow.id}".`, {
      code: "definition_error",
    })
  }
  const stopAfter = options.stopAfter ?? null
  if (stopAfter !== null && !workflow.steps.includes(stopAfter)) {
    throw new PipeError(`Invalid stopAfter step "${stopAfter}" for workflow "${workflow.id}".`, {
      code: "definition_error",
    })
  }
  return {
    status: "running",
    currentStep: startStep,
    stopAfter,
    state: initialState,
    activeInput: options.input,
    activeInputValidated: options.inputValidated ?? false,
    parkedOutput: undefined,
    resumePhase: "run",
    history: Object.freeze([]),
    finalOutput: null,
    pendingCompletion: false,
    visit: 1,
    attempt: 1,
    infraAttempt: 1,
    waitEpoch: 0,
    execEpoch: 0,
    totalTransitions: 0,
    transitionSeq: 0,
    stepVisits: { [startStep]: 1 },
    signalData: undefined,
    signalName: null,
    timedOutSignal: null,
    waiting: null,
    waitTimeoutPolicy: null,
    error: null,
    metrics: createEmptyRunMetrics(),
  }
}

interface HopContext<TState extends object, TStepIds extends readonly string[]> {
  readonly workflow: ReducibleWorkflow<TState, TStepIds>
  readonly machine: WorkflowMachineState<TState, TStepIds[number]>
  readonly state: DeepReadonly<TState>
  readonly history: readonly StepHistoryEntry[]
  readonly activeInput: unknown
  readonly activeInputValidated: boolean
  readonly parkedOutput: unknown
  readonly metrics: RunMetrics
  readonly stepKey: string | null
  readonly patches: readonly ImmerPatch[] | null
  readonly stepMetrics: StepMetrics | null
  readonly timestamp: string
}

const CLEARED_EPHEMERAL = {
  signalData: undefined,
  signalName: null,
  timedOutSignal: null,
  waiting: null,
  waitTimeoutPolicy: null,
  error: null,
  pendingCompletion: false,
} as const

/** The engine step name of the step the machine is on. */
export function stepKeyOf(m: WorkflowMachineState<object, string>): string {
  return buildStepKey({
    stepId: m.currentStep!,
    visit: m.visit,
    attempt: m.attempt,
    waitEpoch: m.waitEpoch,
    infraAttempt: m.infraAttempt,
    execEpoch: m.execEpoch,
  })
}

function nextStepInOrder<TStepId extends string>(steps: readonly TStepId[], current: TStepId): TStepId | null {
  const idx = steps.indexOf(current)
  return idx >= 0 && idx < steps.length - 1 ? (steps[idx + 1] ?? null) : null
}

function appendHistory(entries: readonly StepHistoryEntry[], entry: StepHistoryEntry): readonly StepHistoryEntry[] {
  return Object.freeze([...entries, Object.freeze(entry)])
}

function emit<TState extends object, TStepId extends string>(
  prev: WorkflowMachineState<TState, TStepId>,
  patch: Partial<WorkflowMachineState<TState, TStepId>>,
  t: {
    readonly stepKey: string | null
    readonly toStep: TStepId | null
    readonly outcome: TransitionRecord["outcome"]
    readonly patches?: readonly ImmerPatch[] | null
    readonly note?: string | null
    readonly metrics?: StepMetrics | null
    readonly timestamp: string
  },
  action: ReducerNextAction
): ReducerResult<TState, TStepId> {
  const seq = prev.transitionSeq + 1
  const next: WorkflowMachineState<TState, TStepId> = { ...prev, ...patch, transitionSeq: seq }
  return {
    machine: next,
    transition: {
      seq,
      stepKey: t.stepKey,
      fromStep: prev.currentStep,
      toStep: t.toStep,
      fromStatus: prev.status,
      toStatus: next.status,
      outcome: t.outcome,
      visit: next.visit,
      attempt: next.attempt,
      patches: t.patches ?? null,
      note: t.note ?? null,
      metrics: t.metrics ?? null,
      createdAt: t.timestamp,
    },
    action,
  }
}

function completeRun<TState extends object, TStepIds extends readonly string[]>(
  c: HopContext<TState, TStepIds>,
  outcome: "next" | "done" | "stopped",
  finalOutput: unknown,
  note: string | null
): ReducerResult<TState, TStepIds[number]> {
  return emit(
    c.machine,
    {
      ...CLEARED_EPHEMERAL,
      status: outcome === "stopped" ? "stopped" : "completed",
      state: c.state,
      history: c.history,
      parkedOutput: undefined,
      resumePhase: "run",
      finalOutput,
      totalTransitions: c.machine.totalTransitions + 1,
      metrics: c.metrics,
    },
    {
      stepKey: c.stepKey,
      toStep: null,
      outcome,
      patches: c.patches,
      note,
      metrics: c.stepMetrics,
      timestamp: c.timestamp,
    },
    { kind: "halt" }
  )
}

function failRun<TState extends object, TStepIds extends readonly string[]>(
  c: HopContext<TState, TStepIds>,
  error: RunError,
  outcome: "fail" | "exhausted" | "wait_timeout",
  opts: { readonly note?: string | null; readonly incrementTransitions?: boolean } = {}
): ReducerResult<TState, TStepIds[number]> {
  return emit(
    c.machine,
    {
      ...CLEARED_EPHEMERAL,
      status: "failed",
      state: c.state,
      history: c.history,
      parkedOutput: undefined,
      resumePhase: "run",
      finalOutput: null,
      ...(opts.incrementTransitions ? { totalTransitions: c.machine.totalTransitions + 1 } : {}),
      error,
      metrics: c.metrics,
    },
    {
      stepKey: c.stepKey,
      toStep: c.machine.currentStep,
      outcome,
      patches: c.patches,
      note: opts.note ?? error.message,
      metrics: c.stepMetrics,
      timestamp: c.timestamp,
    },
    { kind: "halt" }
  )
}

function parkWaiting<TState extends object, TStepIds extends readonly string[]>(
  c: HopContext<TState, TStepIds>,
  wait: {
    readonly signal: string
    readonly stepId?: TStepIds[number]
    readonly meta?: Readonly<Record<string, unknown>>
    readonly timeoutMs: number
    readonly onTimeout: WaitTimeoutPolicy<TStepIds[number]>
    readonly outcome: "wait" | "exhausted"
    readonly note: string
    readonly activeInputValidated: boolean
  }
): ReducerResult<TState, TStepIds[number]> {
  const currentStep = c.machine.currentStep!
  const attributedStep = wait.stepId ?? currentStep
  if (!Number.isFinite(wait.timeoutMs) || wait.timeoutMs <= 0 || wait.timeoutMs > MAX_WAIT_TIMEOUT_MS) {
    return failRun(
      { ...c, state: c.machine.state, patches: null },
      {
        code: "invalid_directive",
        message: `waitFor timeoutMs must be a positive finite number <= ${MAX_WAIT_TIMEOUT_MS}, received ${String(wait.timeoutMs)}`,
        stepId: attributedStep,
        retryable: false,
      },
      "fail"
    )
  }
  let normalizedMeta: Readonly<Record<string, unknown>> | undefined
  if (wait.meta !== undefined) {
    try {
      normalizedMeta = assertJsonSerializable(wait.meta as Record<string, unknown>, "$.waiting.meta")
    } catch (error) {
      return failRun(
        { ...c, state: c.machine.state, patches: null },
        {
          code: error instanceof PipeError ? error.code : "state_not_serializable",
          message: getErrorMessage(error),
          stepId: attributedStep,
          retryable: false,
        },
        "fail"
      )
    }
  }
  const nextWaitEpoch = c.machine.waitEpoch + 1
  const waitKey = buildWaitKey({ stepId: currentStep, visit: c.machine.visit, waitEpoch: nextWaitEpoch })
  const expiresMs = Date.parse(c.timestamp) + wait.timeoutMs
  const expiresAt =
    Number.isFinite(expiresMs) && Math.abs(expiresMs) <= MAX_ECMA_TIME_MS ? new Date(expiresMs).toISOString() : null
  const waiting: WaitInfo = {
    signal: wait.signal,
    stepId: attributedStep,
    waitKey,
    ...(normalizedMeta !== undefined ? { meta: normalizedMeta } : {}),
    requestedAt: c.timestamp,
    expiresAt,
  }
  const sourceStep = c.workflow.stepMap[currentStep]
  // Only resume into `pipe` if the parked step defines `pipe()`; `run`-only steps hitting `maxVisits`
  // with `onExhausted: { waitFor }` resume cleanly into `run` when signaled without `{ goto }`.
  const resumePhase: StepExecutionPhase = typeof sourceStep?.pipe === "function" ? "pipe" : "run"
  return emit(
    c.machine,
    {
      ...CLEARED_EPHEMERAL,
      status: "waiting",
      state: c.state,
      activeInput: c.activeInput,
      activeInputValidated: wait.activeInputValidated,
      parkedOutput: c.parkedOutput,
      resumePhase,
      history: c.history,
      waitEpoch: nextWaitEpoch,
      waiting,
      waitTimeoutPolicy: wait.onTimeout,
      metrics: c.metrics,
    },
    {
      stepKey: c.stepKey,
      toStep: currentStep,
      outcome: wait.outcome,
      patches: c.patches,
      note: wait.note,
      metrics: c.stepMetrics,
      timestamp: c.timestamp,
    },
    { kind: "wait_signal", waitKey, signal: wait.signal, timeoutMs: wait.timeoutMs }
  )
}

/** Fail the run if one more transition would take it past the workflow's `maxTransitions`. */
function transitionLimitExceeded<TState extends object, TStepIds extends readonly string[]>(
  c: HopContext<TState, TStepIds>
): ReducerResult<TState, TStepIds[number]> | null {
  if (c.machine.totalTransitions + 1 <= c.workflow.maxTransitions) return null
  return applyExhaustion(
    c,
    c.machine.currentStep!,
    "cycle_limit_exceeded",
    `Workflow "${c.workflow.id}" exceeded maxTransitions (${c.workflow.maxTransitions})`,
    false
  )
}

function applyExhaustion<TState extends object, TStepIds extends readonly string[]>(
  c: HopContext<TState, TStepIds>,
  ownerStepId: TStepIds[number],
  errorCode: "attempts_exhausted" | "cycle_limit_exceeded",
  reason: string,
  allowEscalation: boolean
): ReducerResult<TState, TStepIds[number]> {
  const policy = allowEscalation
    ? (c.workflow.stepMap[ownerStepId].onExhausted ?? c.workflow.defaults.onExhausted)
    : "fail"

  if (policy === "fail") {
    return failRun(c, { code: errorCode, message: reason, stepId: ownerStepId, retryable: false }, "exhausted")
  }
  if ("waitFor" in policy) {
    const signal = policy.waitFor.trim()
    let baseMeta: Record<string, unknown> | undefined
    if (policy.meta !== undefined) {
      try {
        baseMeta = assertJsonSerializable(policy.meta as Record<string, unknown>, "$.waiting.meta")
      } catch (error) {
        return failRun(
          { ...c, state: c.machine.state, patches: null },
          {
            code: error instanceof PipeError ? error.code : "state_not_serializable",
            message: getErrorMessage(error),
            stepId: ownerStepId,
            retryable: false,
          },
          "fail"
        )
      }
    }
    return parkWaiting(c, {
      signal,
      stepId: ownerStepId,
      meta: { ...baseMeta, exhausted: true, reason },
      timeoutMs: DEFAULT_WAIT_TIMEOUT_MS,
      onTimeout: "fail",
      outcome: "exhausted",
      note: reason,
      activeInputValidated: c.activeInputValidated,
    })
  }
  // Policy `{ goto }` disables re-escalation so cycles always terminate deterministically.
  const replayed = findLastStepInput(c.history, policy.goto)
  return enterStep(c, policy.goto, {
    outcome: "exhausted",
    note: reason,
    nextInput: replayed.input,
    nextInputValidated: replayed.found,
    allowEscalation: false,
  })
}

function enterStep<TState extends object, TStepIds extends readonly string[]>(
  c: HopContext<TState, TStepIds>,
  targetStep: TStepIds[number],
  opts: {
    readonly outcome: TransitionRecord["outcome"]
    readonly note: string | null
    readonly nextInput: unknown
    readonly nextInputValidated: boolean
    readonly delayMs?: number | null
    readonly sleepReason?: "next" | "goto"
    readonly signalData?: unknown
    readonly signalName?: string | null
    readonly timedOutSignal?: string | null
    readonly allowEscalation?: boolean
  }
): ReducerResult<TState, TStepIds[number]> {
  if (!Object.hasOwn(c.workflow.stepMap, targetStep)) {
    return failRun(
      { ...c, state: c.machine.state, patches: null },
      {
        code: "invalid_directive",
        message: `Target step "${targetStep}" does not exist in workflow "${c.workflow.id}"`,
        stepId: c.machine.currentStep,
        retryable: false,
      },
      "fail"
    )
  }

  const nextTotal = c.machine.totalTransitions + 1
  const prevVisits = Object.hasOwn(c.machine.stepVisits, targetStep) ? (c.machine.stepVisits[targetStep] ?? 0) : 0
  const targetVisit = prevVisits + 1
  const maxVisits = c.workflow.stepMap[targetStep].maxVisits ?? c.workflow.defaults.maxVisits

  const limit = transitionLimitExceeded(c)
  if (limit) return limit
  if (targetVisit > maxVisits) {
    return applyExhaustion(
      c,
      targetStep,
      "cycle_limit_exceeded",
      `Step "${targetStep}" exceeded maxVisits (${maxVisits})`,
      opts.allowEscalation ?? true
    )
  }

  const delayMs = opts.delayMs ?? null
  const hasDelay = delayMs !== null && delayMs > 0
  const action: ReducerNextAction = hasDelay
    ? {
        kind: "sleep",
        reason: opts.sleepReason ?? "next",
        sleepKey: buildSleepKey({
          reason: opts.sleepReason ?? "next",
          stepId: c.machine.currentStep!,
          visit: c.machine.visit,
          attempt: c.machine.attempt,
          waitEpoch: c.machine.waitEpoch,
          infraAttempt: c.machine.infraAttempt,
          execEpoch: c.machine.execEpoch,
        }),
        durationMs: delayMs,
      }
    : {
        kind: "execute_step",
        stepKey: buildStepKey({
          stepId: targetStep,
          visit: targetVisit,
          attempt: 1,
          waitEpoch: 0,
          infraAttempt: 1,
          execEpoch: 0,
        }),
      }

  const nextMachinePatch: Partial<WorkflowMachineState<TState, TStepIds[number]>> = {
    ...CLEARED_EPHEMERAL,
    status: hasDelay ? "sleeping" : "running",
    currentStep: targetStep,
    state: c.state,
    activeInput: opts.nextInput,
    activeInputValidated: opts.nextInputValidated,
    parkedOutput: undefined,
    resumePhase: "run",
    history: c.history,
    visit: targetVisit,
    attempt: 1,
    infraAttempt: 1,
    waitEpoch: 0,
    execEpoch: 0,
    totalTransitions: nextTotal,
    stepVisits: { ...c.machine.stepVisits, [targetStep]: targetVisit },
    signalData: opts.signalData,
    signalName: opts.signalName ?? null,
    timedOutSignal: opts.timedOutSignal ?? null,
    metrics: c.metrics,
  }

  return emit(
    c.machine,
    nextMachinePatch,
    {
      stepKey: c.stepKey,
      toStep: targetStep,
      outcome: opts.outcome,
      patches: c.patches,
      note: opts.note,
      metrics: c.stepMetrics,
      timestamp: c.timestamp,
    },
    action
  )
}

function resumeCurrentStep<TState extends object, TStepIds extends readonly string[]>(
  c: HopContext<TState, TStepIds>,
  opts: {
    readonly outcome: "signal_received" | "wait_timeout"
    readonly note: string
    readonly signalData?: unknown
    readonly signalName?: string | null
    readonly timedOutSignal?: string | null
  }
): ReducerResult<TState, TStepIds[number]> {
  const nextTotal = c.machine.totalTransitions + 1
  const limit = transitionLimitExceeded(c)
  if (limit) return limit
  const stepId = c.machine.currentStep!
  // `waitEpoch` was already bumped on entering `waiting`, guaranteeing a distinct replay stepKey.
  const nextKey = buildStepKey({
    stepId,
    visit: c.machine.visit,
    attempt: 1,
    waitEpoch: c.machine.waitEpoch,
    infraAttempt: 1,
    execEpoch: 0,
  })
  const sourceStep = c.workflow.stepMap[stepId]
  const resumePhase: StepExecutionPhase = typeof sourceStep?.pipe === "function" ? "pipe" : "run"
  return emit(
    c.machine,
    {
      ...CLEARED_EPHEMERAL,
      status: "running",
      state: c.state,
      // Wait wakeup re-enters `pipe` directly with preserved `activeInput` and `parkedOutput` (never re-runs `run()`),
      // or falls back to `run` if a `run`-only step parked via `onExhausted: { waitFor }`.
      activeInput: c.activeInput,
      activeInputValidated: c.machine.activeInputValidated,
      parkedOutput: c.parkedOutput,
      resumePhase,
      history: c.history,
      attempt: 1,
      infraAttempt: 1,
      execEpoch: 0,
      totalTransitions: nextTotal,
      signalData: opts.signalData,
      signalName: opts.signalName ?? null,
      timedOutSignal: opts.timedOutSignal ?? null,
    },
    {
      stepKey: c.stepKey,
      toStep: stepId,
      outcome: opts.outcome,
      patches: c.patches,
      note: opts.note,
      timestamp: c.timestamp,
    },
    { kind: "execute_step", stepKey: nextKey }
  )
}

/** Pure deterministic reducer transitioning workflow state from a committed `DurableStepOutcome`. */
export function reduceStepOutcome<TState extends object, TStepIds extends readonly string[]>(
  workflow: ReducibleWorkflow<TState, TStepIds>,
  machine: WorkflowMachineState<TState, TStepIds[number]>,
  outcome: DurableStepOutcome<TState, TStepIds[number]>,
  timestamp: string
): ReducerResult<TState, TStepIds[number]> {
  const currentStep = machine.currentStep!
  const stepKey = stepKeyOf(machine)
  const metrics = rollUpRunMetrics(machine.metrics, outcome.metrics)

  if (outcome.kind === "shutdown_yield") {
    const execEpoch = machine.execEpoch + 1
    const sleepKey = buildSleepKey({
      reason: "shutdown",
      stepId: currentStep,
      visit: machine.visit,
      attempt: machine.attempt,
      waitEpoch: machine.waitEpoch,
      infraAttempt: machine.infraAttempt,
      execEpoch,
    })
    return {
      machine: { ...machine, execEpoch, metrics },
      transition: null,
      action: { kind: "yield_shutdown", sleepKey, durationMs: SHUTDOWN_PARK_MS },
    }
  }

  if (outcome.kind === "aborted") {
    if (outcome.reason === "cancel") {
      const nextHistory = appendHistory(machine.history, {
        ok: false,
        status: "canceled",
        stepId: currentStep,
        visit: machine.visit,
        attempt: machine.attempt,
        infraAttempt: machine.infraAttempt,
        input: "input" in outcome ? outcome.input : machine.activeInput,
        output: undefined,
        error: null,
        metrics: outcome.metrics,
      })
      return {
        machine: { ...machine, status: "canceled", history: nextHistory, metrics },
        transition: null,
        action: { kind: "halt" },
      }
    }
    return {
      machine: { ...machine, metrics },
      transition: null,
      action: { kind: "halt" },
    }
  }

  if (outcome.kind === "infra_retry") {
    const infraAttempt = machine.infraAttempt + 1
    const nextHistory = appendHistory(machine.history, {
      ok: false,
      status: "failed",
      stepId: currentStep,
      visit: machine.visit,
      attempt: machine.attempt,
      infraAttempt: machine.infraAttempt,
      input: "input" in outcome ? outcome.input : machine.activeInput,
      output: undefined,
      error: outcome.error,
      metrics: outcome.metrics,
    })
    const sleepKey = buildSleepKey({
      reason: "infra_retry",
      stepId: currentStep,
      visit: machine.visit,
      attempt: machine.attempt,
      waitEpoch: machine.waitEpoch,
      infraAttempt,
      execEpoch: machine.execEpoch,
    })
    return emit(
      machine,
      { status: "sleeping", infraAttempt, history: nextHistory, error: outcome.error, metrics },
      {
        stepKey,
        toStep: currentStep,
        outcome: "infra_retry",
        note: outcome.error.message,
        metrics: outcome.metrics,
        timestamp,
      },
      { kind: "sleep", reason: "infra_retry", sleepKey, durationMs: outcome.delayMs }
    )
  }

  if (outcome.kind === "failed") {
    const nextHistory = appendHistory(machine.history, {
      ok: false,
      status: "failed",
      stepId: currentStep,
      visit: machine.visit,
      attempt: machine.attempt,
      infraAttempt: machine.infraAttempt,
      input: "input" in outcome ? outcome.input : machine.activeInput,
      output: undefined,
      error: outcome.error,
      metrics: outcome.metrics,
    })
    const baseCtx: HopContext<TState, TStepIds> = {
      workflow,
      machine,
      state: machine.state,
      history: nextHistory,
      activeInput: machine.activeInput,
      activeInputValidated: machine.activeInputValidated,
      parkedOutput: undefined,
      metrics,
      stepKey,
      patches: null,
      stepMetrics: outcome.metrics,
      timestamp,
    }
    return failRun(baseCtx, outcome.error, "fail")
  }

  // Re-freeze replayed JSON state so resumed runs enforce the same DeepReadonly contract as fresh runs.
  const frozenState = freeze(outcome.state, true) as DeepReadonly<TState>
  const { directive } = outcome
  const stepInput = "input" in outcome ? outcome.input : undefined
  const stepOutput = "output" in outcome ? outcome.output : undefined

  const makeCtx = (history: readonly StepHistoryEntry[], parkedOutput?: unknown): HopContext<TState, TStepIds> => ({
    workflow,
    machine,
    state: frozenState,
    history,
    activeInput: stepInput,
    activeInputValidated: true,
    parkedOutput,
    metrics,
    stepKey,
    patches: outcome.patches,
    stepMetrics: outcome.metrics,
    timestamp,
  })

  switch (directive.kind) {
    case "done": {
      const nextHistory = appendHistory(machine.history, {
        ok: true,
        status: "succeeded",
        stepId: currentStep,
        visit: machine.visit,
        attempt: machine.attempt,
        infraAttempt: machine.infraAttempt,
        input: stepInput,
        output: stepOutput,
        error: null,
        metrics: outcome.metrics,
      })
      const finalOutput = stepOutput === undefined ? null : stepOutput
      return completeRun(makeCtx(nextHistory), "done", finalOutput, directive.note)
    }

    case "fail": {
      const error: RunError = {
        code: directive.code,
        message: directive.message,
        stepId: currentStep,
        retryable: false,
      }
      const nextHistory = appendHistory(machine.history, {
        ok: false,
        status: "failed",
        stepId: currentStep,
        visit: machine.visit,
        attempt: machine.attempt,
        infraAttempt: machine.infraAttempt,
        input: stepInput,
        output: undefined,
        error,
        metrics: outcome.metrics,
      })
      return failRun(makeCtx(nextHistory), error, "fail", {
        note: directive.note ?? directive.message,
        incrementTransitions: true,
      })
    }

    case "next": {
      const nextHistory = appendHistory(machine.history, {
        ok: true,
        status: "succeeded",
        stepId: currentStep,
        visit: machine.visit,
        attempt: machine.attempt,
        infraAttempt: machine.infraAttempt,
        input: stepInput,
        output: stepOutput,
        error: null,
        metrics: outcome.metrics,
      })
      const c = makeCtx(nextHistory, stepOutput)
      const nextStep = nextStepInOrder(workflow.steps, currentStep)
      const delayMs = directive.delayMs
      const hasDelay = delayMs !== null && delayMs > 0
      if (nextStep) {
        if (machine.stopAfter === currentStep) {
          const finalOutput = stepOutput === undefined ? null : stepOutput
          const note = directive.note
            ? `Stopped after step "${currentStep}": ${directive.note}`
            : `Stopped after step "${currentStep}"`
          return completeRun(c, "stopped", finalOutput, note)
        }
        return enterStep(c, nextStep, {
          outcome: "next",
          note: directive.note,
          nextInput: stepOutput,
          nextInputValidated: false,
          delayMs: hasDelay ? delayMs : null,
          sleepReason: "next",
        })
      }
      const finalOutput = stepOutput === undefined ? null : stepOutput
      if (hasDelay) {
        const sleepKey = buildSleepKey({
          reason: "next",
          stepId: currentStep,
          visit: machine.visit,
          attempt: machine.attempt,
          waitEpoch: machine.waitEpoch,
          infraAttempt: machine.infraAttempt,
          execEpoch: machine.execEpoch,
        })
        return emit(
          machine,
          {
            ...CLEARED_EPHEMERAL,
            status: "sleeping",
            state: frozenState,
            history: nextHistory,
            parkedOutput: undefined,
            resumePhase: "run",
            finalOutput,
            pendingCompletion: true,
            totalTransitions: machine.totalTransitions + 1,
            metrics,
          },
          {
            stepKey,
            toStep: currentStep,
            outcome: "sleep",
            patches: outcome.patches,
            note: directive.note,
            metrics: outcome.metrics,
            timestamp,
          },
          { kind: "sleep", reason: "next", sleepKey, durationMs: delayMs }
        )
      }
      return completeRun(c, "next", finalOutput, directive.note)
    }

    case "goto": {
      if (!Object.hasOwn(workflow.stepMap, directive.to)) {
        const error: RunError = {
          code: "invalid_directive",
          message: `goto() targeted unknown step "${directive.to}"`,
          stepId: currentStep,
          retryable: false,
        }
        const nextHistory = appendHistory(machine.history, {
          ok: false,
          status: "failed",
          stepId: currentStep,
          visit: machine.visit,
          attempt: machine.attempt,
          infraAttempt: machine.infraAttempt,
          input: stepInput,
          output: undefined,
          error,
          metrics: outcome.metrics,
        })
        return failRun({ ...makeCtx(nextHistory), state: machine.state, patches: null }, error, "fail")
      }
      const nextHistory = appendHistory(machine.history, {
        ok: true,
        status: "succeeded",
        stepId: currentStep,
        visit: machine.visit,
        attempt: machine.attempt,
        infraAttempt: machine.infraAttempt,
        input: stepInput,
        output: stepOutput,
        error: null,
        metrics: outcome.metrics,
      })
      if (machine.stopAfter === currentStep) {
        const finalOutput = stepOutput === undefined ? null : stepOutput
        const note = directive.note
          ? `Stopped after step "${currentStep}" (intercepted goto "${directive.to}"): ${directive.note}`
          : `Stopped after step "${currentStep}" (intercepted goto "${directive.to}")`
        return completeRun(makeCtx(nextHistory, stepOutput), "stopped", finalOutput, note)
      }
      const replayed = directive.hasInput ? null : findLastStepInput(nextHistory, directive.to)
      const nextInput = directive.hasInput ? directive.input : replayed!.input
      const nextInputValidated = directive.hasInput ? false : replayed!.found
      const delayMs = directive.delayMs
      const hasDelay = delayMs !== null && delayMs > 0
      return enterStep(makeCtx(nextHistory, stepOutput), directive.to, {
        outcome: "goto",
        note: directive.note,
        nextInput,
        nextInputValidated,
        delayMs: hasDelay ? delayMs : null,
        sleepReason: "goto",
      })
    }

    case "retry": {
      const nextHistory = appendHistory(machine.history, {
        ok: true,
        status: "succeeded",
        stepId: currentStep,
        visit: machine.visit,
        attempt: machine.attempt,
        infraAttempt: machine.infraAttempt,
        input: stepInput,
        output: stepOutput,
        error: null,
        metrics: outcome.metrics,
      })
      const c = makeCtx(nextHistory, stepOutput)
      const maxAttempts = workflow.stepMap[currentStep].maxAttempts ?? workflow.defaults.maxAttempts
      const nextAttempt = machine.attempt + 1
      const nextTotal = machine.totalTransitions + 1
      const limit = transitionLimitExceeded(c)
      if (limit) return limit
      if (nextAttempt > maxAttempts) {
        const msg = directive.note
          ? `Step "${currentStep}" exhausted maxAttempts (${maxAttempts}): ${directive.note}`
          : `Step "${currentStep}" exhausted maxAttempts (${maxAttempts})`
        return applyExhaustion(c, currentStep, "attempts_exhausted", msg, true)
      }

      const nextInput = directive.hasInput ? directive.input : stepInput
      const nextInputValidated = !directive.hasInput
      const delayMs = directive.delayMs
      const hasDelay = delayMs !== null && delayMs > 0
      const action: ReducerNextAction = hasDelay
        ? {
            kind: "sleep",
            reason: "retry",
            sleepKey: buildSleepKey({
              reason: "retry",
              stepId: currentStep,
              visit: machine.visit,
              attempt: nextAttempt,
              waitEpoch: machine.waitEpoch,
              infraAttempt: 1,
              execEpoch: 0,
            }),
            durationMs: delayMs,
          }
        : {
            kind: "execute_step",
            stepKey: buildStepKey({
              stepId: currentStep,
              visit: machine.visit,
              attempt: nextAttempt,
              waitEpoch: machine.waitEpoch,
              infraAttempt: 1,
              execEpoch: 0,
            }),
          }
      return emit(
        machine,
        {
          ...CLEARED_EPHEMERAL,
          status: hasDelay ? "sleeping" : "running",
          state: frozenState,
          activeInput: nextInput,
          activeInputValidated: nextInputValidated,
          parkedOutput: undefined,
          resumePhase: "run",
          history: nextHistory,
          attempt: nextAttempt,
          infraAttempt: 1,
          execEpoch: 0,
          totalTransitions: nextTotal,
          metrics,
        },
        {
          stepKey,
          toStep: currentStep,
          outcome: "retry",
          patches: outcome.patches,
          note: directive.note,
          metrics: outcome.metrics,
          timestamp,
        },
        action
      )
    }

    case "wait": {
      const nextHistory = appendHistory(machine.history, {
        ok: false,
        status: "waiting",
        stepId: currentStep,
        visit: machine.visit,
        attempt: machine.attempt,
        infraAttempt: machine.infraAttempt,
        input: stepInput,
        output: undefined,
        error: null,
        metrics: outcome.metrics,
      })
      return parkWaiting(makeCtx(nextHistory, stepOutput), {
        signal: directive.signal,
        meta: directive.meta,
        timeoutMs: directive.timeoutMs,
        onTimeout: directive.onTimeout,
        outcome: "wait",
        note: directive.signal,
        activeInputValidated: true,
      })
    }
  }
}

/** Resume a parked `waiting` run after receiving a validated signal payload and optional state patch or `goto`. */
export function reduceSignalReceived<TState extends object, TStepIds extends readonly string[]>(
  workflow: ReducibleWorkflow<TState, TStepIds>,
  machine: WorkflowMachineState<TState, TStepIds[number]>,
  signal: {
    readonly name: string
    readonly data: unknown
    readonly nextState: DeepReadonly<TState>
    readonly patches: readonly ImmerPatch[] | null
    readonly goto?: TStepIds[number]
    readonly note?: string | null
  },
  timestamp: string
): ReducerResult<TState, TStepIds[number]> {
  const c: HopContext<TState, TStepIds> = {
    workflow,
    machine,
    // Re-freeze replayed signal state so resumed steps see the same DeepReadonly immutability contract.
    state: freeze(signal.nextState, true),
    history: machine.history,
    activeInput: machine.activeInput,
    activeInputValidated: machine.activeInputValidated,
    parkedOutput: machine.parkedOutput,
    metrics: machine.metrics,
    stepKey: machine.waiting?.waitKey ?? null,
    patches: signal.patches,
    stepMetrics: null,
    timestamp,
  }
  const note = signal.note ?? signal.name
  // Route every explicit `goto` (including self-`goto`) through `enterStep` so `stepVisits` and `maxVisits` apply.
  if (signal.goto !== undefined) {
    const replayed = findLastStepInput(machine.history, signal.goto)
    return enterStep(c, signal.goto, {
      outcome: "signal_received",
      note,
      nextInput: replayed.input,
      nextInputValidated: replayed.found,
      signalData: signal.data,
      signalName: signal.name,
    })
  }
  return resumeCurrentStep(c, { outcome: "signal_received", note, signalData: signal.data, signalName: signal.name })
}

/** Handle timeout of a parked `waitFor(...)` according to its configured `onTimeout` policy. */
export function reduceWaitTimeout<TState extends object, TStepIds extends readonly string[]>(
  workflow: ReducibleWorkflow<TState, TStepIds>,
  machine: WorkflowMachineState<TState, TStepIds[number]>,
  timestamp: string
): ReducerResult<TState, TStepIds[number]> {
  const stepId = machine.waiting?.stepId ?? machine.currentStep!
  const policy = machine.waitTimeoutPolicy ?? "fail"
  const waitSignal = machine.waiting?.signal ?? "unknown"
  const c: HopContext<TState, TStepIds> = {
    workflow,
    machine,
    state: machine.state,
    history: machine.history,
    activeInput: machine.activeInput,
    activeInputValidated: machine.activeInputValidated,
    parkedOutput: machine.parkedOutput,
    metrics: machine.metrics,
    stepKey: machine.waiting?.waitKey ?? null,
    patches: null,
    stepMetrics: null,
    timestamp,
  }

  if (policy === "fail") {
    return failRun(
      c,
      {
        code: "wait_timeout",
        message: `Timed out waiting for signal "${waitSignal}" at step "${stepId}"`,
        stepId,
        retryable: false,
      },
      "wait_timeout"
    )
  }
  if (policy === "retry") {
    return resumeCurrentStep(c, {
      outcome: "wait_timeout",
      note: `Retry after timeout waiting for "${waitSignal}"`,
      timedOutSignal: waitSignal,
    })
  }
  const replayed = findLastStepInput(machine.history, policy.goto)
  return enterStep(c, policy.goto, {
    outcome: "wait_timeout",
    note: `Redirected after timeout waiting for "${waitSignal}"`,
    nextInput: replayed.input,
    nextInputValidated: replayed.found,
    timedOutSignal: waitSignal,
  })
}

/** Resume execution after a delayed `next`/`goto`/`retry`, `infra_retry`, or `shutdown_yield` sleep completes. */
export function reduceSleepCompleted<TState extends object, TStepIds extends readonly string[]>(
  _workflow: ReducibleWorkflow<TState, TStepIds>,
  machine: WorkflowMachineState<TState, TStepIds[number]>,
  _reason: SleepReason,
  timestamp: string
): ReducerResult<TState, TStepIds[number]> {
  if (machine.pendingCompletion) {
    return emit(
      machine,
      {
        ...CLEARED_EPHEMERAL,
        status: "completed",
        pendingCompletion: false,
      },
      {
        stepKey: null,
        toStep: null,
        outcome: "next",
        patches: null,
        note: null,
        metrics: null,
        timestamp,
      },
      { kind: "halt" }
    )
  }
  // Delayed `next`, `goto`, `retry`, `infra_retry`, and `shutdown` resume with already-updated cursor & counters.
  const next: WorkflowMachineState<TState, TStepIds[number]> = { ...machine, status: "running" }
  return { machine: next, transition: null, action: { kind: "execute_step", stepKey: stepKeyOf(next) } }
}
