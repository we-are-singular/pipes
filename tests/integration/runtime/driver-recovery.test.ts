import { createNoopLogger } from "@we-are-singular/logger"
import type { Backend } from "openworkflow/backend"
import { describe, expect, it, vi } from "vitest"
import { z } from "zod"
import { buildStepKey } from "../../../src/core/reducer.js"
import { defineWorkflow, PipeError, type WorkflowDefinition } from "../../../src/index.js"
import { AbortRegistry } from "../../../src/runtime/abort-registry.js"
import { createRunDriver, type RunInput, type RunResult } from "../../../src/runtime/driver/index.js"
import { isGoneOrFinished } from "../../../src/runtime/engine/guard.js"
import { createPipeHooks } from "../../../src/runtime/hooks.js"
import { MemoryPipeStore } from "../../../src/runtime/stores/memory.js"
import type { CommitTransitionParams, StepStart } from "../../../src/runtime/store.js"

/**
 * A stand-in for the engine's step API that behaves where it matters for recovery:
 * - `step.run` is memoized by name and hands back the memoized JSON on replay,
 * - `step.sleep` and `step.waitForSignal` never return: they unwind the execution, as the engine parks it,
 * - a memo can be "lost" on purpose, which is exactly what a crash between a step's commit and the
 *   engine persisting its outcome leaves behind.
 */
class Parked extends Error {
  constructor(
    readonly kind: "sleep" | "wait",
    readonly name: string
  ) {
    super(`${kind}:${name}`)
  }
}

class LostMemo extends Error {
  constructor(readonly stepName: string) {
    super(`memo of ${stepName} was never persisted`)
  }
}

interface FakeEngine {
  readonly step: {
    run<T>(config: { readonly name: string }, fn: () => Promise<T>): Promise<T>
    sleep(name: string): Promise<void>
    waitForSignal(config: {
      readonly name: string
      readonly timeout: number
    }): Promise<{ readonly data: unknown } | null>
  }
  /** Whether the completion of this step is dropped, as a crash before the memo was persisted would. */
  loseNext: (name: string) => boolean
  /** Every `step.run` whose function actually ran, in order. Memoized replays are not listed. */
  readonly executions: string[]
  readonly journal: Map<string, unknown>
  parked: Parked | null
}

function createFakeEngine(): FakeEngine {
  const engine: FakeEngine = {
    loseNext: () => false,
    executions: [],
    journal: new Map(),
    parked: null,
    step: {
      async run(config, fn) {
        if (engine.journal.has(config.name)) return engine.journal.get(config.name) as never
        engine.executions.push(config.name)
        const output = await fn()
        if (engine.loseNext(config.name)) throw new LostMemo(config.name)
        // The engine hands back the persisted JSON, not the in-memory value.
        const memo = JSON.parse(JSON.stringify(output)) as unknown
        engine.journal.set(config.name, memo)
        return memo as never
      },
      async sleep(name) {
        engine.parked = new Parked("sleep", name)
        throw engine.parked
      },
      async waitForSignal(config) {
        if (engine.journal.has(config.name)) return engine.journal.get(config.name) as { data: unknown } | null
        engine.parked = new Parked("wait", config.name)
        throw engine.parked
      },
    },
  }
  return engine
}

const State = z.object({ n: z.number().int().default(0) })

type Outcome =
  | { readonly kind: "returned"; readonly result: RunResult }
  | { readonly kind: "parked"; readonly park: "sleep" | "wait" }
  | { readonly kind: "crashed" }

type RecoveryWorkflow = WorkflowDefinition<any, any, any, string, any, any, any, any, any, any, any>

/** A workflow wired to a real in-memory store and to the fake engine, with a pending run already created. */
async function createHarness(workflow: RecoveryWorkflow) {
  const store = new MemoryPipeStore({ namespace: "default" })
  await store.migrate()
  const runId = "run-recovery-1"
  const input: RunInput = {
    workflowId: workflow.id,
    workflowVersion: "1",
    externalKey: null,
    retriedFromRunId: null,
    state: { n: 0 },
    startAt: null,
  }
  await store.createRun(
    {
      runId,
      workflowId: workflow.id,
      workflowVersion: "1",
      externalKey: null,
      retriedFromRunId: null,
      entityKey: null,
      idempotencyKey: null,
      startStep: workflow.steps[0]!,
      state: { n: 0 },
    },
    { createdAt: "2026-01-01T00:00:00.000Z", note: null }
  )
  const engine = createFakeEngine()
  const hookLog: string[] = []
  const hooks = createPipeHooks({
    "step:before": event => hookLog.push(`before:${event.stepId}`),
    "step:after": event => hookLog.push(`after:${event.stepId}`),
  })
  const drive = createRunDriver(workflow, {
    store,
    hooks,
    logger: createNoopLogger(),
    aborts: new AbortRegistry(),
    stepTimeoutMs: 5_000,
    isShuttingDown: () => false,
  })
  /** One execution of the workflow function, exactly as the engine would invoke it. */
  const execute = async (): Promise<Outcome> => {
    engine.parked = null
    try {
      const result = await drive({ input, step: engine.step, version: "1", run: { id: runId } } as never)
      return { kind: "returned", result }
    } catch (error) {
      if (error instanceof Parked) return { kind: "parked", park: error.kind }
      if (error instanceof LostMemo) return { kind: "crashed" }
      throw error
    }
  }
  const outcomes = async (): Promise<string[]> => (await store.listHistory(runId)).data.map(t => t.outcome)
  const ledger = async (): Promise<(readonly [string, string])[]> =>
    (await store.listSteps(runId)).data.map(step => [step.stepId, step.status] as const)
  return { store, engine, hookLog, hooks, runId, execute, outcomes, ledger }
}

const stepKey = (stepId: string) =>
  buildStepKey({ stepId, visit: 1, attempt: 1, waitEpoch: 0, infraAttempt: 1, execEpoch: 0 })

const started = (stepId: string): StepStart => ({
  stepKey: stepKey(stepId),
  stepId,
  visit: 1,
  attempt: 1,
  infraAttempt: 1,
  waitEpoch: 0,
  expectedSeq: 0,
  stepVisits: { [stepId]: 1 },
  startedAt: "2026-01-01T00:00:00.000Z",
})

/** Lose the memo of one step's first completion, once. */
const loseOnce = (name: string): ((candidate: string) => boolean) => {
  let lost = false
  return candidate => {
    if (lost || candidate !== name) return false
    lost = true
    return true
  }
}

describe("runtime/driver recovery", () => {
  const counting = () => {
    const body: string[] = []
    const workflow = defineWorkflow({
      id: "recovery",
      state: State,
      steps: ({ step }) => [
        step("count", {
          run: () => {
            body.push("count")
            return { counted: 1 }
          },
          pipe: ({ output, next }) => next({ n: output.counted }),
        }),
        step("tail", {
          run: () => {
            body.push("tail")
            return { done: true }
          },
        }),
      ],
    })
    return { workflow, body }
  }

  it("never re-runs a step whose transition committed but whose memo was lost in a crash, adopting internal outcome while keeping StepAttemptRecord.output clean", async () => {
    const { workflow, body } = counting()
    const h = await createHarness(workflow)
    // The process dies right after the first step's commit, before the engine persisted its outcome.
    h.engine.loseNext = loseOnce(stepKey("count"))

    const first = await h.execute()
    // After the crash (before recovery), the public attempt has clean output and the internal outcome is persisted separately.
    const crashedAttempt = await h.store.getStepAttempt(h.runId, stepKey("count"))
    expect(crashedAttempt?.output).toEqual({ counted: 1 })
    expect("outcome" in crashedAttempt!).toBe(false)
    expect("kind" in (crashedAttempt!.output as Record<string, unknown>)).toBe(false)
    const savedOutcome = await h.store.getStepOutcome(h.runId, stepKey("count"))
    expect(savedOutcome?.status).toBe("succeeded")
    expect(savedOutcome?.outcome).toMatchObject({
      kind: "directive",
      directive: { kind: "next" },
      output: { counted: 1 },
    })

    const second = await h.execute()

    expect(first).toEqual({ kind: "crashed" })
    expect(second).toEqual({ kind: "returned", result: { status: "completed", transitionSeq: 2 } })
    expect(body).toEqual(["count", "tail"])
    expect(await h.store.getRun(h.runId)).toMatchObject({
      status: "completed",
      state: { n: 1 },
      output: { done: true },
      totalTransitions: 2,
    })
    expect(await h.ledger()).toEqual([
      ["count", "succeeded"],
      ["tail", "succeeded"],
    ])
    // The recovered transition was already in the ledger: it was not written a second time.
    expect(await h.outcomes()).toEqual(["created", "next", "next"])
  })

  it("re-runs a step that was interrupted before it committed anything", async () => {
    const { workflow, body } = counting()
    const h = await createHarness(workflow)
    // A previous incarnation of the step started (its ledger row is `running`) and the process died there.
    await h.store.beginStep(h.runId, started("count"))

    expect(await h.execute()).toEqual({ kind: "returned", result: { status: "completed", transitionSeq: 2 } })
    expect(body).toEqual(["count", "tail"])
    expect(await h.ledger()).toEqual([
      ["count", "succeeded"],
      ["tail", "succeeded"],
    ])
  })

  it("does not replay step hooks for an outcome it adopted from the ledger", async () => {
    const h = await createHarness(
      defineWorkflow({
        id: "recovery",
        state: State,
        steps: ({ step }) => [step("count", { pipe: ({ next }) => next() })],
      })
    )
    h.engine.loseNext = loseOnce(stepKey("count"))

    await h.execute()
    await h.execute()

    // The first pass announced the step around its commit; the recovery pass only reduced the ledger row.
    expect(h.hookLog).toEqual(["before:count", "after:count"])
  })

  it("gives up without running a step when another worker already moved the run ahead", async () => {
    const { workflow, body } = counting()
    const h = await createHarness(workflow)
    // Another worker claimed the run after this one's lease expired, and committed the first transition.
    const ahead: CommitTransitionParams = {
      runId: h.runId,
      seq: 1,
      transition: {
        seq: 1,
        stepKey: stepKey("count"),
        fromStep: "count",
        toStep: "tail",
        fromStatus: "running",
        toStatus: "running",
        outcome: "next",
        visit: 1,
        attempt: 1,
        patches: null,
        note: null,
        metrics: null,
        createdAt: "2026-01-01T00:00:01.000Z",
      },
      run: {
        status: "running",
        currentStep: "tail",
        state: { n: 0 },
        waiting: null,
        error: null,
        metrics: { durationMs: 0, stepCount: 0, counters: {} },
        totalTransitions: 1,
        stepVisits: { count: 1, tail: 1 },
      },
      updatedAt: "2026-01-01T00:00:01.000Z",
      finishedAt: null,
    }
    expect(await h.store.commitTransition(ahead)).toBe("applied")

    const stale = await h.execute()

    expect(stale).toEqual({ kind: "returned", result: { status: "canceled", transitionSeq: 0 } })
    expect(body).toEqual([])
    // The newer worker's work is untouched.
    expect(await h.store.getRun(h.runId)).toMatchObject({ status: "running", currentStep: "tail", transitionSeq: 1 })
  })

  it("abandons a run that was canceled while it was parked, without overwriting the cancel", async () => {
    const h = await createHarness(
      defineWorkflow({
        id: "recovery",
        state: State,
        steps: ({ step }) => [
          step("gate", {
            pipe: ({ waitFor, signalName, next }) => (signalName === undefined ? waitFor("go") : next({ n: 1 })),
          }),
          step("tail", { pipe: ({ next }) => next({ n: 9 }) }),
        ],
      })
    )
    expect(await h.execute()).toEqual({ kind: "parked", park: "wait" })
    // The engine woke the run with a signal, the worker died before resolving it, and the run was then canceled.
    h.engine.journal.set(h.engine.parked!.name, {
      data: {
        id: "sig-1",
        runId: h.runId,
        signalName: "go",
        payload: { ok: true },
        patch: null,
        gotoStep: null,
        note: null,
        status: "pending",
        createdAt: "2026-01-01T00:00:01.000Z",
      },
    })
    await h.store.cancelRun(h.runId, "2026-01-01T00:00:02.000Z")

    const resumed = await h.execute()

    expect(resumed).toEqual({ kind: "returned", result: { status: "canceled", transitionSeq: 1 } })
    expect(await h.store.getRun(h.runId)).toMatchObject({ status: "canceled", state: { n: 0 }, currentStep: "gate" })
    // Entering the first step is not a transition, so the run's only transitions are its wait.
    expect(await h.outcomes()).toEqual(["created", "wait"])
  })

  it("takes a buffered signal during the wait's poll, so the run never parks", async () => {
    const h = await createHarness(
      defineWorkflow({
        id: "recovery",
        state: State,
        steps: ({ step }) => [
          step("gate", {
            pipe: ({ waitFor, signalName, signalData, next }) => {
              const payload = signalData as { ok?: boolean } | null
              return signalName === undefined ? waitFor("go") : next({ n: payload?.ok ? 1 : 0 })
            },
          }),
          step("tail", { pipe: ({ next }) => next() }),
        ],
      })
    )
    // The signal was buffered before the run got anywhere near its wait.
    await h.store.enqueueSignal(
      {
        runId: h.runId,
        signalName: "go",
        payload: { ok: true },
        patch: null,
        gotoStep: null,
        note: null,
        idempotencyKey: null,
        expiresAt: null,
      },
      "2026-01-01T00:00:00.500Z"
    )

    expect(await h.execute()).toEqual({ kind: "returned", result: { status: "completed", transitionSeq: 4 } })
    expect(h.engine.parked).toBeNull()
    expect(await h.store.getRun(h.runId)).toMatchObject({ state: { n: 1 } })
    // Resuming, leaving `gate`, and finishing `tail` are the three transitions after the wait.
    expect(await h.outcomes()).toEqual(["created", "wait", "signal_received", "next", "next"])
  })

  it("preserves structured PipeError.code on pipes_runs when the driver fails with malformed input or step-level PipeError", async () => {
    const workflow: RecoveryWorkflow = defineWorkflow({
      id: "bad-input",
      state: State,
      steps: ({ step }) => [step("only", { pipe: ({ next }) => next() })],
    })
    const store = new MemoryPipeStore({ namespace: "default" })
    await store.migrate()
    const runId = "run-malformed-1"
    await store.createRun(
      {
        runId,
        workflowId: workflow.id,
        workflowVersion: "1",
        externalKey: null,
        retriedFromRunId: null,
        entityKey: null,
        idempotencyKey: null,
        startStep: "only",
        state: { n: 0 },
      },
      { createdAt: "2026-01-01T00:00:00.000Z", note: null }
    )
    const failHooks: string[] = []
    const drive = createRunDriver(workflow, {
      store,
      hooks: createPipeHooks({ "workflow:fail": event => failHooks.push(`${event.runId}:${event.error?.code}`) }),
      logger: createNoopLogger(),
      aborts: new AbortRegistry(),
      stepTimeoutMs: 5_000,
      isShuttingDown: () => false,
    })

    const engine = createFakeEngine()
    await expect(
      drive({ input: { malformed: true }, step: engine.step, version: "1", run: { id: runId } } as never)
    ).rejects.toMatchObject({ code: "invalid_run_input" })

    expect(await store.getRun(runId)).toMatchObject({
      status: "failed",
      error: { code: "invalid_run_input", stepId: null, retryable: false },
    })
    expect(failHooks).toEqual([`${runId}:invalid_run_input`])

    // Also verify a PipeError wrapped inside Error.cause (as OpenWorkflow's StepError does) preserves its code and stepId.
    const h = await createHarness(workflow)
    const wrappedStep: FakeEngine["step"] = {
      ...h.engine.step,
      async run(config, fn) {
        try {
          return await h.engine.step.run(config, fn)
        } catch (error) {
          throw new Error(error instanceof Error ? error.message : String(error), { cause: error })
        }
      },
    }
    const origCommit = h.store.commitTransition.bind(h.store)
    let commitCalls = 0
    h.store.commitTransition = async params => {
      commitCalls += 1
      if (params.seq === 1) {
        throw new PipeError("Custom structured failure", { code: "custom_driver_code" })
      }
      return origCommit(params)
    }
    const drive2 = createRunDriver(workflow, {
      store: h.store,
      hooks: h.hooks,
      logger: createNoopLogger(),
      aborts: new AbortRegistry(),
      stepTimeoutMs: 5_000,
      isShuttingDown: () => false,
    })
    const input: RunInput = {
      workflowId: workflow.id,
      workflowVersion: "1",
      externalKey: null,
      retriedFromRunId: null,
      state: { n: 0 },
      startAt: null,
    }
    await expect(drive2({ input, step: wrappedStep, version: "1", run: { id: h.runId } } as never)).rejects.toThrow(
      "Custom structured failure"
    )
    // PipeError is deterministic and must NOT be retried by transient store retry logic.
    expect(commitCalls).toBe(1)
    expect(await h.store.getRun(h.runId)).toMatchObject({
      status: "failed",
      error: {
        code: "custom_driver_code",
        message: "Custom structured failure",
        stepId: "only",
        retryable: false,
      },
    })
  })

  it("retries transient store errors on beginStep and commitTransition without failing the run", async () => {
    const { workflow, body } = counting()
    const h = await createHarness(workflow)

    const origBegin = h.store.beginStep.bind(h.store)
    let beginAttempts = 0
    h.store.beginStep = async (runId, start) => {
      beginAttempts += 1
      if (beginAttempts <= 2) {
        throw Object.assign(new Error("ECONNRESET"), { code: "ECONNRESET" })
      }
      return origBegin(runId, start)
    }

    const origCommit = h.store.commitTransition.bind(h.store)
    let commitSeq1Attempts = 0
    h.store.commitTransition = async params => {
      if (params.seq === 1) {
        commitSeq1Attempts += 1
        if (commitSeq1Attempts === 1) {
          // Simulate a blip before the write commits.
          throw Object.assign(new Error("database is locked"), { code: "SQLITE_BUSY" })
        }
        if (commitSeq1Attempts === 2) {
          // Simulate a drop right AFTER the write committed: retry 3 sees "duplicate" and continues safely.
          await origCommit(params)
          throw Object.assign(new Error("connection dropped after commit"), { code: "08006" })
        }
      }
      return origCommit(params)
    }

    const outcome = await h.execute()

    expect(outcome).toEqual({ kind: "returned", result: { status: "completed", transitionSeq: 2 } })
    expect(beginAttempts).toBe(4) // 2 failed + 1 succeeded on `count`, plus 1 on `tail`
    expect(commitSeq1Attempts).toBe(3)
    expect(body).toEqual(["count", "tail"])
    expect(await h.store.getRun(h.runId)).toMatchObject({ status: "completed", state: { n: 1 }, totalTransitions: 2 })
  })

  it("exits cleanly on lease_lost without calling parkStep or overwriting the run projection", async () => {
    const aborts = new AbortRegistry()
    const workflow: RecoveryWorkflow = defineWorkflow({
      id: "lease-lost",
      state: State,
      steps: ({ step }) => [
        step("work", {
          run: async ({ runId, signal }) => {
            aborts.abort(runId, "lease_lost")
            signal.throwIfAborted()
          },
          pipe: ({ next }) => next({ n: 99 }),
        }),
      ],
    })
    const h = await createHarness(workflow)
    const parkSpy = vi.spyOn(h.store, "parkStep")
    const drive = createRunDriver(workflow, {
      store: h.store,
      hooks: h.hooks,
      logger: createNoopLogger(),
      aborts,
      stepTimeoutMs: 5_000,
      isShuttingDown: () => false,
    })
    const input: RunInput = {
      workflowId: workflow.id,
      workflowVersion: "1",
      externalKey: null,
      retriedFromRunId: null,
      state: { n: 0 },
      startAt: null,
    }

    const result = await drive({ input, step: h.engine.step, version: "1", run: { id: h.runId } } as never)

    expect(result).toEqual({ status: "running", transitionSeq: 0 })
    expect(parkSpy).not.toHaveBeenCalled()
    expect(await h.store.getRun(h.runId)).toMatchObject({ status: "running", state: { n: 0 } })
  })

  it("retries transient store errors on getStepOutcome, consumeSignal, and markSignalDelivered", async () => {
    const h = await createHarness(
      defineWorkflow({
        id: "wait-retry",
        state: State,
        steps: ({ step }) => [
          step("gate", {
            pipe: ({ waitFor, signalName, next }) => (signalName === undefined ? waitFor("go") : next({ n: 5 })),
          }),
        ],
      })
    )
    await h.store.enqueueSignal(
      {
        runId: h.runId,
        signalName: "go",
        payload: { ok: true },
        patch: null,
        gotoStep: null,
        note: null,
        idempotencyKey: null,
        expiresAt: null,
      },
      "2026-01-01T00:00:00.500Z"
    )

    const origGetStepOutcome = h.store.getStepOutcome.bind(h.store)
    let getStepOutcomeCalls = 0
    h.store.getStepOutcome = async (runId, key) => {
      getStepOutcomeCalls += 1
      if (getStepOutcomeCalls === 1) throw Object.assign(new Error("ECONNRESET"), { code: "ECONNRESET" })
      return origGetStepOutcome(runId, key)
    }

    const origConsume = h.store.consumeSignal.bind(h.store)
    let consumeCalls = 0
    h.store.consumeSignal = async params => {
      consumeCalls += 1
      if (consumeCalls === 1) throw Object.assign(new Error("SQLITE_BUSY"), { code: "SQLITE_BUSY" })
      return origConsume(params)
    }

    const origMark = h.store.markSignalDelivered.bind(h.store)
    let markCalls = 0
    h.store.markSignalDelivered = async (id, waitKey, at) => {
      markCalls += 1
      if (markCalls === 1) throw Object.assign(new Error("08006"), { code: "08006" })
      return origMark(id, waitKey, at)
    }

    expect(await h.execute()).toEqual({ kind: "returned", result: { status: "completed", transitionSeq: 3 } })
    expect(getStepOutcomeCalls).toBeGreaterThanOrEqual(2)
    expect(consumeCalls).toBe(2)
    expect(markCalls).toBe(2)
    expect(await h.store.getRun(h.runId)).toMatchObject({ status: "completed", state: { n: 5 } })
  })

  it("registers AbortRegistry before beginStep so a cancel during beginStep stops user code from running", async () => {
    const aborts = new AbortRegistry()
    const ran: string[] = []
    const workflow: RecoveryWorkflow = defineWorkflow({
      id: "early-abort",
      state: State,
      steps: ({ step }) => [
        step("only", {
          run: () => {
            ran.push("only")
          },
          pipe: ({ next }) => next({ n: 1 }),
        }),
      ],
    })
    const h = await createHarness(workflow)
    const origBegin = h.store.beginStep.bind(h.store)
    h.store.beginStep = async (runId, start) => {
      const ok = await origBegin(runId, start)
      // A cancel arrives while beginStep is finishing: the run must already be tracked in AbortRegistry.
      expect(aborts.has(runId)).toBe(true)
      aborts.abort(runId, "cancel")
      return ok
    }
    const drive = createRunDriver(workflow, {
      store: h.store,
      hooks: h.hooks,
      logger: createNoopLogger(),
      aborts,
      stepTimeoutMs: 5_000,
      isShuttingDown: () => false,
    })
    const input: RunInput = {
      workflowId: workflow.id,
      workflowVersion: "1",
      externalKey: null,
      retriedFromRunId: null,
      state: { n: 0 },
      startAt: null,
    }

    const result = await drive({ input, step: h.engine.step, version: "1", run: { id: h.runId } } as never)

    expect(result).toEqual({ status: "canceled", transitionSeq: 0 })
    expect(ran).toEqual([])
  })

  it("distinguishes missing/terminal runs from backend query errors in isGoneOrFinished", async () => {
    const missing = { getWorkflowRun: async () => null } as unknown as Backend
    const completed = { getWorkflowRun: async () => ({ status: "completed" }) } as unknown as Backend
    const running = { getWorkflowRun: async () => ({ status: "running" }) } as unknown as Backend
    const outage = {
      getWorkflowRun: async () => {
        throw new Error("postgres connection refused")
      },
    } as unknown as Backend

    expect(await isGoneOrFinished(missing, "r1")).toBe(true)
    expect(await isGoneOrFinished(completed, "r1")).toBe(true)
    expect(await isGoneOrFinished(running, "r1")).toBe(false)
    await expect(isGoneOrFinished(outage, "r1")).rejects.toThrow("postgres connection refused")
  })
})
