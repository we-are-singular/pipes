import { createEmptyRunMetrics } from "../../core/reducer.js"
import type { DurableStepOutcome, PipeRun, RunError, StepAttemptRecord, TransitionRecord } from "../../core/types.js"
import { DEFAULT_NAMESPACE } from "../database.js"
import { createId } from "../id.js"
import { isAfterKeyset, isBeforeKeyset, type Page, type PageRequest } from "../pagination.js"
import {
  duplicateExternalKey,
  emptyRunCounts,
  externalKeyConflict,
  isTerminalRun,
  runFinished,
  runNotFound,
  toPipeRun,
  type CommitResult,
  type CommitTransitionParams,
  type CreateRunOptions,
  type EnqueueSignalResult,
  type EntityLockGrant,
  type LastStepInputResult,
  type ListRunsFilter,
  type NewRun,
  type NewSignal,
  type PipeStore,
  type RunProjection,
  type RunRecord,
  type SignalEnvelope,
  type SignalStatus,
  type StepFinalize,
  type StepOutcomeRecord,
  type StepStart,
  type UniqueExternalKeyMode,
  type WorkflowRunCounts,
} from "../store.js"
import {
  buildKeysetPage,
  buildSeqPage,
  resolveKeysetPageRequest,
  resolvePendingSignalWindow,
  resolveSeqPageRequest,
} from "./sql-helpers.js"

/** Public record types are readonly. The store owns mutable rows and hands out clones. */
type Mutable<T> = { -readonly [K in keyof T]: T[K] }

type StoredRun = Mutable<RunRecord>

type StoredStep = Mutable<StepAttemptRecord> & {
  outcome: DurableStepOutcome | null
  readonly createdAt: string
}

interface StoredSignal {
  readonly id: string
  readonly runId: string
  readonly signalName: string
  payload: unknown
  patch: Record<string, unknown> | null
  readonly gotoStep: string | null
  readonly note: string | null
  readonly idempotencyKey: string | null
  status: SignalStatus
  consumedBy: string | null
  readonly expiresAt: string | null
  readonly createdAt: string
  deliveredAt: string | null
}

interface StoredLock {
  readonly entityKey: string
  ownerRunId: string
  fencingToken: number
  expiresAtMs: number
}

export interface MemoryPipeStoreOptions {
  readonly namespace?: string
  readonly uniqueExternalKey?: UniqueExternalKeyMode
}

function clone<T>(value: T): T {
  return structuredClone(value)
}

function toStepAttemptRecord(step: StoredStep): StepAttemptRecord {
  const { createdAt: _createdAt, outcome: _outcome, ...record } = step
  return clone(record)
}

function compareOldestFirst(a: { readonly createdAt: string; readonly id: string }, b: typeof a): number {
  return a.createdAt.localeCompare(b.createdAt) || a.id.localeCompare(b.id)
}

function toEnvelope(signal: StoredSignal): SignalEnvelope {
  return {
    id: signal.id,
    runId: signal.runId,
    signalName: signal.signalName,
    payload: clone(signal.payload),
    patch: clone(signal.patch),
    gotoStep: signal.gotoStep,
    note: signal.note,
    status: signal.status,
    createdAt: signal.createdAt,
  }
}

/**
 * In-process companion store (single JS thread, zero I/O), paired with OpenWorkflow's
 * `BackendSqlite.connect(":memory:")` for ephemeral single-node setups and tests. Each method runs
 * synchronously to completion, which is what makes it atomic.
 */
export class MemoryPipeStore implements PipeStore {
  readonly namespace: string
  readonly #uniqueExternalKey: UniqueExternalKeyMode
  readonly #runs = new Map<string, StoredRun>()
  readonly #idempotencyKeys = new Map<string, string | null>()
  readonly #steps = new Map<string, StoredStep[]>()
  readonly #transitions = new Map<string, TransitionRecord[]>()
  readonly #signals = new Map<string, StoredSignal>()
  readonly #locks = new Map<string, StoredLock>()

  constructor(options: MemoryPipeStoreOptions = {}) {
    this.namespace = options.namespace ?? DEFAULT_NAMESPACE
    this.#uniqueExternalKey = options.uniqueExternalKey ?? false
  }

  async migrate(): Promise<void> {}

  async ping(): Promise<void> {}

  async close(): Promise<void> {}

  async createRun(run: NewRun, options: CreateRunOptions): Promise<RunRecord> {
    const existingById = this.#runs.get(run.runId)
    if (existingById) return clone(existingById)

    if (run.idempotencyKey !== null) {
      const existingByKey = this.#findByIdempotencyKey(run.workflowId, run.idempotencyKey)
      if (existingByKey) return clone(existingByKey)
    }
    if (
      this.#uniqueExternalKey === true &&
      run.externalKey !== null &&
      run.retriedFromRunId === null &&
      [...this.#runs.values()].some(
        r => r.workflowId === run.workflowId && r.externalKey === run.externalKey && r.retriedFromRunId === null
      )
    ) {
      duplicateExternalKey(run)
    }
    if (
      this.#uniqueExternalKey === "active" &&
      run.externalKey !== null &&
      [...this.#runs.values()].some(
        r => r.workflowId === run.workflowId && r.externalKey === run.externalKey && !isTerminalRun(r.status)
      )
    ) {
      externalKeyConflict(run)
    }

    const record: StoredRun = {
      id: run.runId,
      workflowId: run.workflowId,
      workflowVersion: run.workflowVersion,
      externalKey: run.externalKey,
      retriedFromRunId: run.retriedFromRunId,
      entityKey: run.entityKey,
      idempotencyHash: run.idempotencyHash ?? null,
      status: "pending",
      currentStep: run.startStep,
      state: clone(run.state),
      input: run.input === undefined ? null : clone(run.input),
      output: null,
      waiting: null,
      error: null,
      metrics: createEmptyRunMetrics(),
      totalTransitions: 0,
      stepVisits: { [run.startStep]: 1 },
      transitionSeq: 0,
      createdAt: options.createdAt,
      updatedAt: options.createdAt,
      startedAt: null,
      finishedAt: null,
    }
    this.#runs.set(run.runId, record)
    this.#idempotencyKeys.set(run.runId, run.idempotencyKey)
    this.#steps.set(run.runId, [])
    this.#transitions.set(run.runId, [
      {
        id: createId(),
        runId: run.runId,
        seq: 0,
        stepKey: null,
        fromStep: null,
        toStep: run.startStep,
        fromStatus: null,
        toStatus: "pending",
        outcome: "created",
        visit: 1,
        attempt: 1,
        patches: null,
        note: options.note,
        metrics: null,
        createdAt: options.createdAt,
      },
    ])
    return clone(record)
  }

  async getRun(runId: string): Promise<RunRecord | null> {
    const run = this.#runs.get(runId)
    return run ? clone(run) : null
  }

  async getRunByIdempotencyKey(workflowId: string, idempotencyKey: string): Promise<RunRecord | null> {
    const run = this.#findByIdempotencyKey(workflowId, idempotencyKey)
    return run ? clone(run) : null
  }

  async listRuns(filter: ListRunsFilter, params?: PageRequest): Promise<Page<PipeRun>> {
    const { cursor, limit } = resolveKeysetPageRequest(params)
    const rows = [...this.#runs.values()]
      .filter(
        r =>
          (filter.workflowId === undefined || r.workflowId === filter.workflowId) &&
          (filter.status === undefined || r.status === filter.status) &&
          (filter.step === undefined || r.currentStep === filter.step) &&
          (filter.externalKey === undefined || r.externalKey === filter.externalKey) &&
          (cursor === null || isBeforeKeyset(r, cursor))
      )
      .sort((a, b) => compareOldestFirst(b, a))
    return buildKeysetPage(
      rows,
      limit,
      row => row,
      row => toPipeRun(clone(row))
    )
  }

  async countRuns(workflowId: string): Promise<WorkflowRunCounts> {
    const status = emptyRunCounts()
    const perStep = new Map<string, number>()
    for (const run of this.#runs.values()) {
      if (run.workflowId !== workflowId) continue
      status[run.status] += 1
      if (!isTerminalRun(run.status) && run.currentStep !== null) {
        perStep.set(run.currentStep, (perStep.get(run.currentStep) ?? 0) + 1)
      }
    }
    const steps = [...perStep.entries()]
      .map(([step, count]) => ({ step, count }))
      .sort((a, b) => b.count - a.count || a.step.localeCompare(b.step))
    return { status, steps }
  }

  async beginStep(runId: string, start: StepStart): Promise<boolean> {
    const run = this.#runs.get(runId)
    if (!run || isTerminalRun(run.status) || run.transitionSeq > start.expectedSeq) return false

    const stepInput = start.input === undefined ? null : clone(start.input)
    const rows = this.#steps.get(runId)!
    const existing = rows.find(s => s.stepKey === start.stepKey)
    if (existing) {
      // Same step key executing again (the previous incarnation never finished): reset its ledger row.
      existing.visit = start.visit
      existing.attempt = start.attempt
      existing.infraAttempt = start.infraAttempt
      existing.waitEpoch = start.waitEpoch
      existing.status = "running"
      existing.directive = null
      existing.input = stepInput
      existing.output = null
      existing.outcome = null
      existing.metrics = null
      existing.errorCode = null
      existing.errorMessage = null
      existing.startedAt = start.startedAt
      existing.finishedAt = null
    } else {
      rows.push({
        id: createId(),
        runId,
        stepId: start.stepId,
        stepKey: start.stepKey,
        visit: start.visit,
        attempt: start.attempt,
        infraAttempt: start.infraAttempt,
        waitEpoch: start.waitEpoch,
        status: "running",
        directive: null,
        input: stepInput,
        output: null,
        outcome: null,
        metrics: null,
        errorCode: null,
        errorMessage: null,
        startedAt: start.startedAt,
        finishedAt: null,
        createdAt: start.startedAt,
      })
    }

    run.status = "running"
    run.currentStep = start.stepId
    run.stepVisits = clone(start.stepVisits)
    run.waiting = null
    run.startedAt ??= start.startedAt
    run.updatedAt = start.startedAt
    return true
  }

  async commitTransition(params: CommitTransitionParams): Promise<CommitResult> {
    const run = this.#runs.get(params.runId)
    if (!run || isTerminalRun(run.status) || run.transitionSeq > params.seq) return "rejected"
    if (run.transitionSeq === params.seq) return "duplicate"

    // Clone all incoming payloads before mutating state so a structuredClone failure never leaves a partial commit.
    const transition: TransitionRecord = { ...clone(params.transition), id: createId(), runId: params.runId }
    const projection: RunProjection = {
      status: params.run.status,
      currentStep: params.run.currentStep,
      state: clone(params.run.state),
      waiting: clone(params.run.waiting),
      error: clone(params.run.error),
      metrics: clone(params.run.metrics),
      totalTransitions: params.run.totalTransitions,
      stepVisits: clone(params.run.stepVisits),
    }
    const finalOutput =
      params.run.status === "completed" ? (params.finalOutput === undefined ? null : clone(params.finalOutput)) : null
    const finalize = params.finalize
      ? {
          ...params.finalize,
          ...(Object.hasOwn(params.finalize, "input")
            ? { input: params.finalize.input === undefined ? null : clone(params.finalize.input) }
            : {}),
          output: params.finalize.output === undefined ? null : clone(params.finalize.output),
          outcome: params.finalize.outcome === undefined ? null : clone(params.finalize.outcome),
          metrics: clone(params.finalize.metrics),
        }
      : undefined

    this.#transitions.get(params.runId)!.push(transition)
    this.#applyProjection(run, projection, finalOutput, params.updatedAt, params.finishedAt)
    run.transitionSeq = params.seq
    if (finalize) this.#finalizeStep(params.runId, finalize)
    if (isTerminalRun(params.run.status)) {
      this.#expireSignalsOf(params.runId, null)
      this.#releaseLock(params.runId)
    }
    return "applied"
  }

  async parkStep(runId: string, finalize: StepFinalize, expectedSeq: number): Promise<boolean> {
    const run = this.#runs.get(runId)
    if (!run || isTerminalRun(run.status) || run.transitionSeq > expectedSeq) return false
    const clonedFinalize: StepFinalize = {
      ...finalize,
      ...(Object.hasOwn(finalize, "input")
        ? { input: finalize.input === undefined ? null : clone(finalize.input) }
        : {}),
      output: finalize.output === undefined ? null : clone(finalize.output),
      outcome: finalize.outcome === undefined ? null : clone(finalize.outcome),
      metrics: clone(finalize.metrics),
    }
    this.#finalizeStep(runId, clonedFinalize)
    run.status = "sleeping"
    run.updatedAt = finalize.finishedAt
    return true
  }

  async failRun(runId: string, error: RunError, at: string): Promise<boolean> {
    const run = this.#runs.get(runId)
    if (!run || isTerminalRun(run.status)) return false
    run.status = "failed"
    run.error = clone(error)
    run.waiting = null
    run.finishedAt = at
    run.updatedAt = at
    for (const step of this.#steps.get(runId) ?? []) {
      if (step.status === "running") {
        step.status = "failed"
        step.errorCode = error.code
        step.errorMessage = error.message
        step.finishedAt = at
      }
    }
    this.#expireSignalsOf(runId, null)
    this.#releaseLock(runId)
    return true
  }

  async cancelRun(runId: string, at: string): Promise<RunRecord> {
    const run = this.#runs.get(runId)
    if (!run) runNotFound(runId)
    if (run.status === "canceled") return clone(run)
    if (isTerminalRun(run.status)) runFinished(runId, run.status)
    run.status = "canceled"
    run.waiting = null
    run.finishedAt = at
    run.updatedAt = at
    for (const step of this.#steps.get(runId) ?? []) {
      if (step.status === "running") {
        step.status = "canceled"
        step.finishedAt = at
      }
    }
    this.#expireSignalsOf(runId, null)
    this.#releaseLock(runId)
    return clone(run)
  }

  async getStepAttempt(runId: string, stepKey: string): Promise<StepAttemptRecord | null> {
    const step = (this.#steps.get(runId) ?? []).find(s => s.stepKey === stepKey)
    return step ? toStepAttemptRecord(step) : null
  }

  async getStepOutcome(runId: string, stepKey: string): Promise<StepOutcomeRecord | null> {
    const step = (this.#steps.get(runId) ?? []).find(s => s.stepKey === stepKey)
    if (!step) return null
    return { status: step.status, outcome: clone(step.outcome), finishedAt: step.finishedAt }
  }

  async getLastStepInput(runId: string, stepId: string): Promise<LastStepInputResult> {
    const latest = (this.#steps.get(runId) ?? [])
      .filter(s => s.stepId === stepId)
      .sort((a, b) => b.startedAt.localeCompare(a.startedAt) || b.id.localeCompare(a.id))[0]
    if (!latest) return { found: false, input: undefined, validated: false }
    const validated =
      latest.outcome !== null && latest.errorCode !== "step_input_invalid" && latest.errorCode !== "step_input_missing"
    return { found: true, input: clone(latest.input), validated }
  }

  async listSteps(runId: string, params?: PageRequest): Promise<Page<StepAttemptRecord>> {
    const { cursor, limit } = resolveKeysetPageRequest(params)
    const rows = (this.#steps.get(runId) ?? [])
      .filter(s => cursor === null || isAfterKeyset(s, cursor))
      .sort(compareOldestFirst)
    return buildKeysetPage(rows, limit, row => row, toStepAttemptRecord)
  }

  async listHistory(runId: string, params?: PageRequest): Promise<Page<TransitionRecord>> {
    const { after, limit } = resolveSeqPageRequest(params)
    const rows = (this.#transitions.get(runId) ?? [])
      .filter(t => after === null || t.seq > after)
      .sort((a, b) => a.seq - b.seq)
    return buildSeqPage(rows, limit, row => row.seq, clone)
  }

  async findSignal(runId: string, signalName: string, idempotencyKey: string): Promise<SignalEnvelope | null> {
    const existing = this.#findIdempotentSignal(runId, signalName, idempotencyKey)
    return existing ? toEnvelope(existing) : null
  }

  async enqueueSignal(signal: NewSignal, at: string): Promise<EnqueueSignalResult> {
    if (signal.idempotencyKey !== null) {
      const existing = this.#findIdempotentSignal(signal.runId, signal.signalName, signal.idempotencyKey)
      if (existing) return { signal: toEnvelope(existing), duplicate: true }
    }
    const stored: StoredSignal = {
      id: createId(),
      runId: signal.runId,
      signalName: signal.signalName,
      payload: clone(signal.payload),
      patch: clone(signal.patch),
      gotoStep: signal.gotoStep,
      note: signal.note,
      idempotencyKey: signal.idempotencyKey,
      status: "pending",
      consumedBy: null,
      expiresAt: signal.expiresAt,
      createdAt: at,
      deliveredAt: null,
    }
    this.#signals.set(stored.id, stored)
    return { signal: toEnvelope(stored), duplicate: false }
  }

  async consumeSignal(params: {
    readonly runId: string
    readonly signalName: string
    readonly waitKey: string
    readonly at: string
  }): Promise<SignalEnvelope | null> {
    const signals = [...this.#signals.values()]
    // A previous incarnation of this exact wait already took a signal: hand it back instead of taking another.
    const alreadyTaken = signals.find(
      s => s.runId === params.runId && s.status === "delivered" && s.consumedBy === params.waitKey
    )
    if (alreadyTaken) return toEnvelope(alreadyTaken)

    const next = signals
      .filter(
        s =>
          s.runId === params.runId &&
          s.signalName === params.signalName &&
          s.status === "pending" &&
          (s.expiresAt === null || s.expiresAt > params.at)
      )
      .sort(compareOldestFirst)[0]
    if (!next) return null
    next.status = "delivered"
    next.consumedBy = params.waitKey
    next.deliveredAt = params.at
    return toEnvelope(next)
  }

  async markSignalDelivered(signalId: string, waitKey: string | null, at: string): Promise<void> {
    const signal = this.#signals.get(signalId)
    if (!signal) return
    if (waitKey === null) {
      if (signal.status === "pending") {
        signal.status = "delivered"
        signal.deliveredAt ??= at
      }
      return
    }
    const eligible = signal.status === "pending" || (signal.status === "delivered" && signal.consumedBy === null)
    if (!eligible) return
    for (const existing of this.#signals.values()) {
      if (existing.runId === signal.runId && existing.consumedBy === waitKey) return
    }
    signal.status = "delivered"
    signal.consumedBy ??= waitKey
    signal.deliveredAt ??= at
  }

  async expireSignals(runId: string, signalName: string | null): Promise<number> {
    return this.#expireSignalsOf(runId, signalName)
  }

  async expireOverdueSignals(at: string = new Date().toISOString()): Promise<number> {
    let expired = 0
    for (const signal of this.#signals.values()) {
      if (signal.status === "pending" && signal.expiresAt !== null && signal.expiresAt <= at) {
        signal.status = "expired"
        expired += 1
      }
    }
    return expired
  }

  async listPendingSignals(params: {
    readonly limit: number
    readonly olderThan?: string
    readonly minAgeMs?: number
    readonly now?: string
  }): Promise<SignalEnvelope[]> {
    const { now, cutoff } = resolvePendingSignalWindow(params)
    return (
      [...this.#signals.values()]
        // Only a run parked on a wait can be woken by a re-delivery; anything else consumes its buffer itself.
        .filter(
          s =>
            s.status === "pending" &&
            (cutoff === undefined || s.createdAt <= cutoff) &&
            (s.expiresAt === null || s.expiresAt > now) &&
            this.#runs.get(s.runId)?.status === "waiting"
        )
        .sort(compareOldestFirst)
        .slice(0, params.limit)
        .map(toEnvelope)
    )
  }

  async acquireRunLock(params: { readonly runId: string; readonly leaseMs: number }): Promise<EntityLockGrant> {
    const run = this.#runs.get(params.runId)
    if (!run || run.entityKey === null || isTerminalRun(run.status)) return { kind: "none" }

    const now = Date.now()
    const existing = this.#locks.get(run.entityKey)
    if (!existing) {
      this.#locks.set(run.entityKey, {
        entityKey: run.entityKey,
        ownerRunId: params.runId,
        fencingToken: 1,
        expiresAtMs: now + params.leaseMs,
      })
      return { kind: "granted", fencingToken: 1 }
    }
    // Owner-reentrant: the same run re-acquires on every wake (park -> claim).
    if (existing.ownerRunId === params.runId) {
      existing.expiresAtMs = now + params.leaseMs
      return { kind: "granted", fencingToken: existing.fencingToken }
    }
    if (existing.expiresAtMs > now) return { kind: "busy" }

    // Lease expired: take over with a new fencing token so the stale owner can no longer renew or release.
    existing.ownerRunId = params.runId
    existing.fencingToken += 1
    existing.expiresAtMs = now + params.leaseMs
    return { kind: "granted", fencingToken: existing.fencingToken }
  }

  async renewRunLock(params: {
    readonly runId: string
    readonly fencingToken: number
    readonly leaseMs: number
  }): Promise<boolean> {
    const lock = this.#lockOf(params.runId)
    if (!lock || lock.fencingToken !== params.fencingToken || lock.expiresAtMs <= Date.now()) return false
    lock.expiresAtMs = Date.now() + params.leaseMs
    return true
  }

  async releaseRunLock(params: { readonly runId: string; readonly fencingToken: number }): Promise<void> {
    const lock = this.#lockOf(params.runId)
    if (lock && lock.fencingToken === params.fencingToken) this.#locks.delete(lock.entityKey)
  }

  #findByIdempotencyKey(workflowId: string, idempotencyKey: string): StoredRun | undefined {
    return [...this.#runs.values()].find(
      r => r.workflowId === workflowId && this.#idempotencyKeys.get(r.id) === idempotencyKey
    )
  }

  #findIdempotentSignal(runId: string, signalName: string, idempotencyKey: string): StoredSignal | undefined {
    return [...this.#signals.values()].find(
      s => s.runId === runId && s.signalName === signalName && s.idempotencyKey === idempotencyKey
    )
  }

  #applyProjection(
    run: StoredRun,
    projection: RunProjection,
    finalOutput: unknown,
    updatedAt: string,
    finishedAt: string | null
  ): void {
    run.status = projection.status
    run.currentStep = projection.currentStep
    run.state = projection.state
    run.output = projection.status === "completed" ? finalOutput : null
    run.waiting = projection.waiting
    run.error = projection.error
    run.metrics = projection.metrics
    run.totalTransitions = projection.totalTransitions
    run.stepVisits = projection.stepVisits
    run.updatedAt = updatedAt
    run.finishedAt = finishedAt
  }

  #finalizeStep(runId: string, finalize: StepFinalize): void {
    const step = (this.#steps.get(runId) ?? []).find(s => s.stepKey === finalize.stepKey)
    if (!step) return
    step.status = finalize.status
    step.directive = finalize.directive
    if (Object.hasOwn(finalize, "input")) {
      step.input = finalize.input === undefined ? null : finalize.input
    }
    step.output = finalize.output === undefined ? null : finalize.output
    step.outcome = finalize.outcome ?? null
    step.metrics = finalize.metrics
    step.errorCode = finalize.errorCode
    step.errorMessage = finalize.errorMessage
    step.finishedAt = finalize.finishedAt
  }

  #expireSignalsOf(runId: string, signalName: string | null): number {
    let expired = 0
    for (const signal of this.#signals.values()) {
      if (signal.runId !== runId || signal.status !== "pending") continue
      if (signalName !== null && signal.signalName !== signalName) continue
      signal.status = "expired"
      expired += 1
    }
    return expired
  }

  #lockOf(runId: string): StoredLock | undefined {
    const run = this.#runs.get(runId)
    const lock = run?.entityKey ? this.#locks.get(run.entityKey) : undefined
    return lock?.ownerRunId === runId ? lock : undefined
  }

  #releaseLock(runId: string): void {
    const lock = this.#lockOf(runId)
    if (lock) this.#locks.delete(lock.entityKey)
  }
}
