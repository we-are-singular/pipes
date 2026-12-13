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
  StepMetrics,
  StepRetryPolicy,
  TransitionRecord,
  WaitInfo,
  WaitTimeoutPolicy,
} from "./types.js"
import type { WorkflowSpec } from "./workflow.js"

/** Structural workflow shape needed by the pure reducer (independent of `TAppCtx` and step `TOutput`). */
type ReducibleWorkflow<TState extends Record<string, unknown>, TStepIds extends readonly string[]> = Pick<
  WorkflowSpec<TState, TStepIds>,
  "id" | "steps" | "maxTransitions" | "defaults"
> & {
  readonly stepMap: Readonly<Record<TStepIds[number], StepBaseConfig<TStepIds[number]>>>
}

/** Pure deterministic workflow machine snapshot reconstructed strictly from memoized replay outcomes. */
export interface WorkflowMachineState<
  TState extends Record<string, unknown> = Record<string, unknown>,
  TStepId extends string = string,
> {
  readonly status: RunStatus
  readonly currentStep: TStepId | null
  readonly state: DeepReadonly<TState>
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
  | { readonly kind: "sleep"; readonly sleepKey: string; readonly durationMs: number }
  | { readonly kind: "yield_shutdown"; readonly sleepKey: string; readonly durationMs: number }
  | { readonly kind: "halt" }

export interface ReducerResult<TState extends Record<string, unknown>, TStepId extends string> {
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

/** Compute deterministic sleep key for `sleep()`, `retry(delayMs)`, `infra_retry`, or `shutdown_yield`. */
export function buildSleepKey(p: {
  readonly reason: "sleep" | "retry" | "infra_retry" | "shutdown"
  readonly stepId: string
  readonly visit: number
  readonly attempt: number
  readonly infraAttempt: number
  readonly execEpoch: number
}): string {
  return `sleep:${p.reason}:${encodeURIComponent(p.stepId)}:v${p.visit}:a${p.attempt}:i${p.infraAttempt}:e${p.execEpoch}`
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

/** Build the initial machine state at run start (optionally starting at `startAt`). */
export function createInitialMachineState<TState extends Record<string, unknown>, TStepIds extends readonly string[]>(
  workflow: ReducibleWorkflow<TState, TStepIds>,
  initialState: DeepReadonly<TState>,
  options: { readonly startAt?: TStepIds[number] } = {}
): WorkflowMachineState<TState, TStepIds[number]> {
  const startStep = (options.startAt ?? workflow.steps[0]) as TStepIds[number] | undefined
  if (!startStep || !workflow.steps.includes(startStep)) {
    throw new PipeError(`Invalid startAt step "${String(options.startAt)}" for workflow "${workflow.id}".`, {
      code: "definition_error",
    })
  }
  return {
    status: "running",
    currentStep: startStep,
    state: initialState,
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

interface HopContext<TState extends Record<string, unknown>, TStepIds extends readonly string[]> {
  readonly workflow: ReducibleWorkflow<TState, TStepIds>
  readonly machine: WorkflowMachineState<TState, TStepIds[number]>
  readonly state: DeepReadonly<TState>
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
} as const

/** The engine step name of the step the machine is on. */
export function stepKeyOf(m: WorkflowMachineState<Record<string, unknown>, string>): string {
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

function emit<TState extends Record<string, unknown>, TStepId extends string>(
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

function completeRun<TState extends Record<string, unknown>, TStepIds extends readonly string[]>(
  c: HopContext<TState, TStepIds>,
  outcome: "next" | "done"
): ReducerResult<TState, TStepIds[number]> {
  return emit(
    c.machine,
    {
      ...CLEARED_EPHEMERAL,
      status: "completed",
      state: c.state,
      totalTransitions: c.machine.totalTransitions + 1,
      metrics: c.metrics,
    },
    { stepKey: c.stepKey, toStep: null, outcome, patches: c.patches, metrics: c.stepMetrics, timestamp: c.timestamp },
    { kind: "halt" }
  )
}

function failRun<TState extends Record<string, unknown>, TStepIds extends readonly string[]>(
  c: HopContext<TState, TStepIds>,
  error: RunError,
  outcome: "fail" | "exhausted" | "wait_timeout"
): ReducerResult<TState, TStepIds[number]> {
  return emit(
    c.machine,
    { ...CLEARED_EPHEMERAL, status: "failed", state: c.state, error, metrics: c.metrics },
    {
      stepKey: c.stepKey,
      toStep: c.machine.currentStep,
      outcome,
      patches: c.patches,
      note: error.message,
      metrics: c.stepMetrics,
      timestamp: c.timestamp,
    },
    { kind: "halt" }
  )
}

function parkWaiting<TState extends Record<string, unknown>, TStepIds extends readonly string[]>(
  c: HopContext<TState, TStepIds>,
  wait: {
    readonly signal: string
    readonly stepId?: TStepIds[number]
    readonly meta?: Readonly<Record<string, unknown>>
    readonly timeoutMs: number
    readonly onTimeout: WaitTimeoutPolicy<TStepIds[number]>
    readonly outcome: "wait" | "exhausted"
    readonly note: string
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
  return emit(
    c.machine,
    {
      ...CLEARED_EPHEMERAL,
      status: "waiting",
      state: c.state,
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
function transitionLimitExceeded<TState extends Record<string, unknown>, TStepIds extends readonly string[]>(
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

function applyExhaustion<TState extends Record<string, unknown>, TStepIds extends readonly string[]>(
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
    })
  }
  // Policy `{ goto }` disables re-escalation so cycles always terminate deterministically.
  return enterStep(c, policy.goto, { outcome: "exhausted", note: reason, allowEscalation: false })
}

function enterStep<TState extends Record<string, unknown>, TStepIds extends readonly string[]>(
  c: HopContext<TState, TStepIds>,
  targetStep: TStepIds[number],
  opts: {
    readonly outcome: TransitionRecord["outcome"]
    readonly note: string | null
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

  const nextMachinePatch: Partial<WorkflowMachineState<TState, TStepIds[number]>> = {
    ...CLEARED_EPHEMERAL,
    status: "running",
    currentStep: targetStep,
    state: c.state,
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
  const nextKey = buildStepKey({
    stepId: targetStep,
    visit: targetVisit,
    attempt: 1,
    waitEpoch: 0,
    infraAttempt: 1,
    execEpoch: 0,
  })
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
    { kind: "execute_step", stepKey: nextKey }
  )
}

function resumeCurrentStep<TState extends Record<string, unknown>, TStepIds extends readonly string[]>(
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
  return emit(
    c.machine,
    {
      ...CLEARED_EPHEMERAL,
      status: "running",
      state: c.state,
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
export function reduceStepOutcome<TState extends Record<string, unknown>, TStepIds extends readonly string[]>(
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
    return {
      machine: { ...machine, status: outcome.reason === "cancel" ? "canceled" : machine.status, metrics },
      transition: null,
      action: { kind: "halt" },
    }
  }

  if (outcome.kind === "infra_retry") {
    const infraAttempt = machine.infraAttempt + 1
    const sleepKey = buildSleepKey({
      reason: "infra_retry",
      stepId: currentStep,
      visit: machine.visit,
      attempt: machine.attempt,
      infraAttempt,
      execEpoch: machine.execEpoch,
    })
    return emit(
      machine,
      { status: "sleeping", infraAttempt, error: outcome.error, metrics },
      {
        stepKey,
        toStep: currentStep,
        outcome: "infra_retry",
        note: outcome.error.message,
        metrics: outcome.metrics,
        timestamp,
      },
      { kind: "sleep", sleepKey, durationMs: outcome.delayMs }
    )
  }

  if (outcome.kind === "failed") {
    const baseCtx: HopContext<TState, TStepIds> = {
      workflow,
      machine,
      state: machine.state,
      metrics,
      stepKey,
      patches: null,
      stepMetrics: outcome.metrics,
      timestamp,
    }
    return failRun(baseCtx, outcome.error, "fail")
  }

  const c: HopContext<TState, TStepIds> = {
    workflow,
    machine,
    // Re-freeze replayed JSON state so resumed runs enforce the same DeepReadonly contract as fresh runs.
    state: freeze(outcome.state, true) as DeepReadonly<TState>,
    metrics,
    stepKey,
    patches: outcome.patches,
    stepMetrics: outcome.metrics,
    timestamp,
  }
  const { directive } = outcome

  switch (directive.kind) {
    case "done":
      return completeRun(c, "done")

    case "next": {
      const nextStep = nextStepInOrder(workflow.steps, currentStep)
      return nextStep ? enterStep(c, nextStep, { outcome: "next", note: null }) : completeRun(c, "next")
    }

    case "goto":
      if (!Object.hasOwn(workflow.stepMap, directive.to)) {
        return failRun(
          { ...c, state: machine.state, patches: null },
          {
            code: "invalid_directive",
            message: `goto() targeted unknown step "${directive.to}"`,
            stepId: currentStep,
            retryable: false,
          },
          "fail"
        )
      }
      return enterStep(c, directive.to, { outcome: "goto", note: directive.note })

    case "retry": {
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

      const delayMs = directive.delayMs
      const hasDelay = delayMs !== null && delayMs > 0
      const action: ReducerNextAction = hasDelay
        ? {
            kind: "sleep",
            sleepKey: buildSleepKey({
              reason: "retry",
              stepId: currentStep,
              visit: machine.visit,
              attempt: nextAttempt,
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
          state: c.state,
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
          patches: c.patches,
          note: directive.note,
          metrics: c.stepMetrics,
          timestamp,
        },
        action
      )
    }

    case "wait":
      return parkWaiting(c, {
        signal: directive.signal,
        meta: directive.meta,
        timeoutMs: directive.timeoutMs,
        onTimeout: directive.onTimeout,
        outcome: "wait",
        note: directive.signal,
      })

    case "sleep": {
      const sleepKey = buildSleepKey({
        reason: "sleep",
        stepId: currentStep,
        visit: machine.visit,
        attempt: machine.attempt,
        infraAttempt: machine.infraAttempt,
        execEpoch: machine.execEpoch,
      })
      return emit(
        machine,
        { ...CLEARED_EPHEMERAL, status: "sleeping", state: c.state, metrics },
        { stepKey, toStep: currentStep, outcome: "sleep", patches: c.patches, metrics: c.stepMetrics, timestamp },
        { kind: "sleep", sleepKey, durationMs: directive.durationMs }
      )
    }
  }
}

/** Resume a parked `waiting` run after receiving a validated signal payload and optional state patch or `goto`. */
export function reduceSignalReceived<TState extends Record<string, unknown>, TStepIds extends readonly string[]>(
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
    metrics: machine.metrics,
    stepKey: machine.waiting?.waitKey ?? null,
    patches: signal.patches,
    stepMetrics: null,
    timestamp,
  }
  const note = signal.note ?? signal.name
  // Route every explicit `goto` (including self-`goto`) through `enterStep` so `stepVisits` and `maxVisits` apply.
  if (signal.goto !== undefined) {
    return enterStep(c, signal.goto, {
      outcome: "signal_received",
      note,
      signalData: signal.data,
      signalName: signal.name,
    })
  }
  return resumeCurrentStep(c, { outcome: "signal_received", note, signalData: signal.data, signalName: signal.name })
}

/** Handle timeout of a parked `waitFor(...)` according to its configured `onTimeout` policy. */
export function reduceWaitTimeout<TState extends Record<string, unknown>, TStepIds extends readonly string[]>(
  workflow: ReducibleWorkflow<TState, TStepIds>,
  machine: WorkflowMachineState<TState, TStepIds[number]>,
  timestamp: string
): ReducerResult<TState, TStepIds[number]> {
  const stepId = machine.currentStep!
  const policy = machine.waitTimeoutPolicy ?? "fail"
  const waitSignal = machine.waiting?.signal ?? "unknown"
  const c: HopContext<TState, TStepIds> = {
    workflow,
    machine,
    state: machine.state,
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
  return enterStep(c, policy.goto, {
    outcome: "wait_timeout",
    note: `Redirected after timeout waiting for "${waitSignal}"`,
    timedOutSignal: waitSignal,
  })
}

/** Resume execution after a `sleep(...)`, `retry(delayMs)`, `infra_retry`, or `shutdown_yield` sleep completes. */
export function reduceSleepCompleted<TState extends Record<string, unknown>, TStepIds extends readonly string[]>(
  workflow: ReducibleWorkflow<TState, TStepIds>,
  machine: WorkflowMachineState<TState, TStepIds[number]>,
  reason: "sleep" | "retry" | "infra_retry" | "shutdown",
  timestamp: string
): ReducerResult<TState, TStepIds[number]> {
  if (reason === "sleep") {
    const c: HopContext<TState, TStepIds> = {
      workflow,
      machine,
      state: machine.state,
      metrics: machine.metrics,
      stepKey: null,
      patches: null,
      stepMetrics: null,
      timestamp,
    }
    const nextStep = nextStepInOrder(workflow.steps, machine.currentStep!)
    return nextStep ? enterStep(c, nextStep, { outcome: "next", note: null }) : completeRun(c, "next")
  }
  // `retry`, `infra_retry`, and `shutdown` resume the same step with already-bumped counters.
  const next: WorkflowMachineState<TState, TStepIds[number]> = { ...machine, status: "running" }
  return { machine: next, transition: null, action: { kind: "execute_step", stepKey: stepKeyOf(next) } }
}
