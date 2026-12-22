import { describe, expect, it } from "vitest"
import { z } from "zod"
import { MAX_WAIT_TIMEOUT_MS } from "../../src/core/directives.js"
import {
  buildSleepKey,
  buildStepKey,
  buildWaitKey,
  computeRetryBackoffMs,
  createEmptyRunMetrics,
  createInitialMachineState,
  createStepHistory,
  lookupLastStepInput,
  reduceSignalReceived,
  reduceSleepCompleted,
  reduceStepOutcome,
  reduceWaitTimeout,
  rollUpRunMetrics,
} from "../../src/core/reducer.js"
import { validateInitialState } from "../../src/core/state.js"
import type { ExhaustedPolicy } from "../../src/core/types.js"
import { defineStep, defineWorkflow } from "../../src/index.js"

const State = z.object({
  id: z.string(),
  count: z.number().default(0),
})

const TS = "2026-12-12T00:00:00.000Z"

function makeWorkflow(overrides?: {
  maxTransitions?: number
  writeMaxAttempts?: number
  writeMaxVisits?: number
  onExhausted?: ExhaustedPolicy<"research" | "write" | "review">
}) {
  return defineWorkflow({
    id: "news",
    state: State,
    maxTransitions: overrides?.maxTransitions ?? 20,
    steps: ({ step }) => [
      step("research", { pipe: ({ next }) => next() }),
      step("write", {
        maxAttempts: overrides?.writeMaxAttempts ?? 2,
        maxVisits: overrides?.writeMaxVisits ?? 3,
        onExhausted: overrides?.onExhausted ?? "fail",
        pipe: ({ next }) => next(),
      }),
      step("review", { pipe: ({ next }) => next() }),
    ],
  })
}

describe("core/reducer", () => {
  it("walks linearly forwarding step outputs as next inputs, records finalOutput, and rolls up counters", async () => {
    const wf = makeWorkflow()
    const init = await validateInitialState(State, { id: "a1" })
    let machine = createInitialMachineState(wf, init, { input: { topic: "lisbon" } })
    expect(machine.activeInput).toEqual({ topic: "lisbon" })
    expect(machine.resumePhase).toBe("run")

    const r1 = reduceStepOutcome(
      wf,
      machine,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "next", delayMs: null, note: null },
        input: { topic: "lisbon" },
        output: { notes: ["fact-1"] },
        state: { id: "a1", count: 1 },
        patches: [],
        metrics: { durationMs: 100, counters: { inputTokens: 10, rows: 3 } },
      },
      TS
    )
    expect(r1.machine.currentStep).toBe("write")
    expect(r1.machine.activeInput).toEqual({ notes: ["fact-1"] })
    expect(r1.machine.stepVisits).toEqual({ research: 1, write: 1 })
    expect(r1.action.kind).toBe("execute_step")
    machine = r1.machine

    const r2 = reduceStepOutcome(
      wf,
      machine,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "next", delayMs: 0, note: "immediate zero delay" },
        input: { notes: ["fact-1"] },
        output: { draft: "body" },
        state: { id: "a1", count: 2 },
        patches: [],
        metrics: { durationMs: 250, counters: { inputTokens: 5, outputTokens: 15 } },
      },
      TS
    )
    expect(r2.machine.status).toBe("running")
    expect(r2.machine.currentStep).toBe("review")
    expect(r2.machine.activeInput).toEqual({ draft: "body" })
    expect(r2.action.kind).toBe("execute_step")
    machine = r2.machine

    const r3 = reduceStepOutcome(
      wf,
      machine,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "next", delayMs: null, note: null },
        input: { draft: "body" },
        output: { publishedUrl: "https://example.com/lisbon" },
        state: { id: "a1", count: 3 },
        patches: [],
        metrics: { durationMs: 50 },
      },
      TS
    )
    expect(r3.machine.status).toBe("completed")
    expect(r3.machine.finalOutput).toEqual({ publishedUrl: "https://example.com/lisbon" })
    expect(r3.action).toEqual({ kind: "halt" })
    expect(r3.machine.metrics).toEqual({
      durationMs: 400,
      stepCount: 3,
      counters: { inputTokens: 15, rows: 3, outputTokens: 15 },
    })
  })

  it("handles waitFor -> signal_received resuming into pipe with preserved input/output across chained waits", async () => {
    const wf = makeWorkflow()
    const init = await validateInitialState(State, { id: "a1" })
    const machine = createInitialMachineState(wf, init, { startAt: "review", input: { draftId: "d1" } })
    const firstKey = buildStepKey({
      stepId: "review",
      visit: machine.visit,
      attempt: machine.attempt,
      waitEpoch: machine.waitEpoch,
      infraAttempt: machine.infraAttempt,
      execEpoch: machine.execEpoch,
    })

    const waited1 = reduceStepOutcome(
      wf,
      machine,
      {
        kind: "directive",
        phase: "run",
        directive: {
          kind: "wait",
          signal: "editor_decision",
          meta: { question: "Approve?" },
          timeoutMs: 60_000,
          onTimeout: "fail",
        },
        input: { draftId: "d1" },
        output: { summary: "computed-once" },
        state: { id: "a1", count: 0 },
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(waited1.machine.status).toBe("waiting")
    expect(waited1.machine.waitEpoch).toBe(1)
    expect(waited1.machine.resumePhase).toBe("pipe")
    expect(waited1.machine.activeInput).toEqual({ draftId: "d1" })
    expect(waited1.machine.parkedOutput).toEqual({ summary: "computed-once" })
    expect(waited1.action.kind).toBe("wait_signal")

    const resumed1 = reduceSignalReceived(
      wf,
      waited1.machine,
      {
        name: "editor_decision",
        data: { needsLegal: true },
        nextState: waited1.machine.state,
        patches: null,
      },
      TS
    )
    expect(resumed1.machine.status).toBe("running")
    expect(resumed1.machine.resumePhase).toBe("pipe")
    expect(resumed1.machine.activeInput).toEqual({ draftId: "d1" })
    expect(resumed1.machine.parkedOutput).toEqual({ summary: "computed-once" })
    expect(resumed1.machine.signalData).toEqual({ needsLegal: true })
    expect(resumed1.machine.signalName).toBe("editor_decision")
    expect(resumed1.action.kind).toBe("execute_step")
    if (resumed1.action.kind === "execute_step") {
      expect(resumed1.action.stepKey).not.toBe(firstKey)
      expect(resumed1.action.stepKey).toContain(":w1:")
    }

    // Chained waitFor() from pipe keeps activeInput and parkedOutput intact
    const waited2 = reduceStepOutcome(
      wf,
      resumed1.machine,
      {
        kind: "directive",
        phase: "pipe",
        directive: { kind: "wait", signal: "legal_signoff", timeoutMs: 60_000, onTimeout: "fail" },
        input: { draftId: "d1" },
        output: { summary: "computed-once" },
        state: { id: "a1", count: 1 },
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(waited2.machine.waitEpoch).toBe(2)
    expect(waited2.machine.resumePhase).toBe("pipe")
    expect(waited2.machine.parkedOutput).toEqual({ summary: "computed-once" })

    const resumed2 = reduceSignalReceived(
      wf,
      waited2.machine,
      { name: "legal_signoff", data: { approved: true }, nextState: waited2.machine.state, patches: null },
      TS
    )
    expect(resumed2.machine.resumePhase).toBe("pipe")
    expect(resumed2.machine.parkedOutput).toEqual({ summary: "computed-once" })

    // Next hop clears signalData, signalName, parkedOutput and switches back to phase "run"
    const nextRes = reduceStepOutcome(
      wf,
      resumed2.machine,
      {
        kind: "directive",
        phase: "pipe",
        directive: { kind: "goto", to: "write", hasInput: true, input: { revision: 2 }, delayMs: null, note: "revise" },
        input: { draftId: "d1" },
        output: { summary: "computed-once" },
        state: { id: "a1", count: 2 },
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(nextRes.machine.resumePhase).toBe("run")
    expect(nextRes.machine.parkedOutput).toBeUndefined()
    expect(nextRes.machine.activeInput).toEqual({ revision: 2 })
    expect(nextRes.machine.signalData).toBeUndefined()
    expect(nextRes.machine.signalName).toBeNull()
  })

  it("handles unified delayMs on next (including last-step pendingCompletion), goto, and retry", async () => {
    const wf = makeWorkflow()
    const init = await validateInitialState(State, { id: "a1" })
    const mWrite = createInitialMachineState(wf, init, { startAt: "write", input: { seed: 1 } })

    // Delayed next -> parks in sleeping with target step already staged
    const delayedNext = reduceStepOutcome(
      wf,
      mWrite,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "next", delayMs: 5_000, note: "cool down" },
        input: { seed: 1 },
        output: { draft: "v1" },
        state: { id: "a1", count: 1 },
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(delayedNext.machine.status).toBe("sleeping")
    expect(delayedNext.machine.currentStep).toBe("review")
    expect(delayedNext.machine.activeInput).toEqual({ draft: "v1" })
    expect(delayedNext.action).toMatchObject({ kind: "sleep", reason: "next", durationMs: 5_000 })
    const afterNextSleep = reduceSleepCompleted(wf, delayedNext.machine, "next", TS)
    expect(afterNextSleep.machine.status).toBe("running")
    expect(afterNextSleep.machine.currentStep).toBe("review")
    expect(afterNextSleep.action.kind).toBe("execute_step")

    // Last-step next with delayMs > 0 -> pendingCompletion until sleep completes
    const lastStepDelayed = reduceStepOutcome(
      wf,
      afterNextSleep.machine,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "next", delayMs: 3_000, note: "delayed finish" },
        input: { draft: "v1" },
        output: { published: true },
        state: { id: "a1", count: 2 },
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(lastStepDelayed.machine.status).toBe("sleeping")
    expect(lastStepDelayed.machine.pendingCompletion).toBe(true)
    expect(lastStepDelayed.machine.finalOutput).toEqual({ published: true })
    expect(lastStepDelayed.action).toMatchObject({ kind: "sleep", reason: "next", durationMs: 3_000 })
    const completedAfterSleep = reduceSleepCompleted(wf, lastStepDelayed.machine, "next", TS)
    expect(completedAfterSleep.machine.status).toBe("completed")
    expect(completedAfterSleep.machine.pendingCompletion).toBe(false)
    expect(completedAfterSleep.machine.finalOutput).toEqual({ published: true })
    expect(completedAfterSleep.action).toEqual({ kind: "halt" })

    // Delayed goto -> parks in sleeping and wakes on target step with explicit input
    const delayedGoto = reduceStepOutcome(
      wf,
      mWrite,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "goto", to: "research", hasInput: true, input: { query: "q2" }, delayMs: 1_500, note: null },
        input: { seed: 1 },
        output: { partial: true },
        state: { id: "a1", count: 1 },
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(delayedGoto.machine.status).toBe("sleeping")
    expect(delayedGoto.machine.currentStep).toBe("research")
    expect(delayedGoto.machine.activeInput).toEqual({ query: "q2" })
    expect(delayedGoto.action).toMatchObject({ kind: "sleep", reason: "goto", durationMs: 1_500 })
    expect(reduceSleepCompleted(wf, delayedGoto.machine, "goto", TS).action.kind).toBe("execute_step")

    // Delayed retry -> preserves or overrides input, sets resumePhase "run"
    const delayedRetryPreserved = reduceStepOutcome(
      wf,
      mWrite,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "retry", hasInput: false, note: "cool down", delayMs: 2_000 },
        input: { seed: 1 },
        output: { attempt1: true },
        state: { id: "a1", count: 1 },
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(delayedRetryPreserved.machine.status).toBe("sleeping")
    expect(delayedRetryPreserved.machine.attempt).toBe(2)
    expect(delayedRetryPreserved.machine.resumePhase).toBe("run")
    expect(delayedRetryPreserved.machine.activeInput).toEqual({ seed: 1 })
    expect(delayedRetryPreserved.action).toMatchObject({ kind: "sleep", reason: "retry", durationMs: 2_000 })

    const retryOverride = reduceStepOutcome(
      wf,
      mWrite,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "retry", hasInput: true, input: { seed: 99 }, note: "override", delayMs: null },
        input: { seed: 1 },
        output: { attempt1: true },
        state: { id: "a1", count: 1 },
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(retryOverride.machine.status).toBe("running")
    expect(retryOverride.machine.attempt).toBe(2)
    expect(retryOverride.machine.activeInput).toEqual({ seed: 99 })
    expect(retryOverride.machine.parkedOutput).toBeUndefined()
  })

  it("handles done() setting finalOutput and fail() committing state patch, note, and failed history entry", async () => {
    const wf = makeWorkflow()
    const init = await validateInitialState(State, { id: "a1" })
    const m0 = createInitialMachineState(wf, init, { startAt: "write", input: { seed: 5 } })

    const doneRes = reduceStepOutcome(
      wf,
      m0,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "done", note: "early stop" },
        input: { seed: 5 },
        output: { finalVal: 99 },
        state: { id: "a1", count: 9 },
        patches: [{ op: "replace", path: ["count"], value: 9 }],
        metrics: null,
      },
      TS
    )
    expect(doneRes.machine.status).toBe("completed")
    expect(doneRes.machine.finalOutput).toEqual({ finalVal: 99 })
    expect(doneRes.transition?.outcome).toBe("done")
    expect(doneRes.transition?.note).toBe("early stop")

    const failRes = reduceStepOutcome(
      wf,
      m0,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "fail", code: "policy_denied", message: "Blocked", note: "guardrail" },
        input: { seed: 5 },
        output: { rawScore: 3 },
        state: { id: "a1", count: 7 },
        patches: [{ op: "replace", path: ["count"], value: 7 }],
        metrics: null,
      },
      TS
    )
    expect(failRes.machine.status).toBe("failed")
    expect(failRes.machine.state).toEqual({ id: "a1", count: 7 })
    expect(failRes.machine.finalOutput).toBeNull()
    expect(failRes.machine.totalTransitions).toBe(1)
    expect(failRes.machine.error).toEqual({
      code: "policy_denied",
      message: "Blocked",
      stepId: "write",
      retryable: false,
    })
    expect(failRes.transition).toMatchObject({
      outcome: "fail",
      note: "guardrail",
      patches: [{ op: "replace", path: ["count"], value: 7 }],
    })
    expect(failRes.action).toEqual({ kind: "halt" })
    expect(failRes.machine.history).toHaveLength(1)
    expect(failRes.machine.history[0]).toMatchObject({
      ok: false,
      status: "failed",
      stepId: "write",
      input: { seed: 5 },
      output: undefined,
      error: { code: "policy_denied", message: "Blocked" },
    })
  })

  it("maintains minimal history ledger (last/all by ref, id, or omitted) and replays last step input on bare goto()", async () => {
    const step = defineStep<z.infer<typeof State>>()
    const sResearch = step({
      id: "research",
      input: z.object({ q: z.string() }),
      output: z.object({ facts: z.number() }),
      run: ({ input }) => ({ facts: input.q.length }),
    })
    const sWrite = step({
      id: "write",
      input: z.object({ facts: z.number() }),
      output: z.object({ words: z.number() }),
      run: ({ input }) => ({ words: input.facts * 10 }),
    })
    const sReview = step({
      id: "review",
      pipe: ({ goto }) => goto("research"),
    })
    const wf = defineWorkflow({ id: "hist-wf", state: State, steps: [sResearch, sWrite, sReview] })
    const init = await validateInitialState(State, { id: "a1" })
    const m0 = createInitialMachineState(wf, init, { input: { q: "metro" } })

    const m1 = reduceStepOutcome(
      wf,
      m0,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "next", delayMs: null, note: null },
        input: { q: "metro" },
        output: { facts: 5 },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    ).machine

    const m2 = reduceStepOutcome(
      wf,
      m1,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "retry", hasInput: true, input: { facts: 8 }, delayMs: null, note: null },
        input: { facts: 5 },
        output: { words: 50 },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    ).machine

    const m3 = reduceStepOutcome(
      wf,
      m2,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "next", delayMs: null, note: null },
        input: { facts: 8 },
        output: { words: 80 },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    ).machine

    const hist = createStepHistory(m3.history)
    expect(hist.all()).toHaveLength(3)
    expect(hist.all(sWrite)).toHaveLength(2)
    expect(hist.all("write")).toHaveLength(2)
    expect(hist.last()?.stepId).toBe("write")
    const lastResearch = hist.last(sResearch)
    expect(lastResearch?.ok).toBe(true)
    if (lastResearch?.ok) {
      expect(lastResearch.input).toEqual({ q: "metro" })
      expect(lastResearch.output).toEqual({ facts: 5 })
    }
    const lastWriteById = hist.last("write")
    expect(lastWriteById?.ok).toBe(true)
    if (lastWriteById?.ok) {
      expect(lastWriteById.attempt).toBe(2)
      expect(lastWriteById.input).toEqual({ facts: 8 })
      expect(lastWriteById.output).toEqual({ words: 80 })
    }
    expect(hist.last(sReview)).toBeUndefined()
    expect(lookupLastStepInput(m3.history, "research")).toEqual({ q: "metro" })
    expect(lookupLastStepInput(m3.history, "review")).toBeUndefined()

    // Bare goto("research") replays research's last input from history
    const m4 = reduceStepOutcome(
      wf,
      m3,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "goto", to: "research", hasInput: false, delayMs: null, note: null },
        input: { words: 80 },
        output: undefined,
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    ).machine
    expect(m4.currentStep).toBe("research")
    expect(m4.activeInput).toEqual({ q: "metro" })

    // Bare goto to a step that never ran sets activeInput to undefined (triggering step_input_missing on entry)
    const mStartResearch = createInitialMachineState(wf, init, { startAt: "research", input: { q: "metro" } })
    const jumpedUnseen = reduceStepOutcome(
      wf,
      mStartResearch,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "goto", to: "write", hasInput: false, delayMs: null, note: null },
        input: { q: "metro" },
        output: { facts: 5 },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    ).machine
    expect(jumpedUnseen.currentStep).toBe("write")
    expect(jumpedUnseen.activeInput).toBeUndefined()
  })

  it("enforces maxAttempts exhaustion with waitFor escalation and guarantees termination on cycle caps", async () => {
    const wf = makeWorkflow({ writeMaxAttempts: 2, onExhausted: { waitFor: "human_help" } })
    const init = await validateInitialState(State, { id: "a1" })
    const machine = createInitialMachineState(wf, init, { startAt: "write" })

    const r1 = reduceStepOutcome(
      wf,
      machine,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "retry", hasInput: false, note: "fix intro", delayMs: null },
        state: { id: "a1", count: 1 },
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(r1.machine.attempt).toBe(2)
    expect(r1.machine.status).toBe("running")

    const r2 = reduceStepOutcome(
      wf,
      r1.machine,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "retry", hasInput: false, note: "still broken", delayMs: null },
        state: { id: "a1", count: 2 },
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(r2.machine.status).toBe("waiting")
    expect(r2.machine.waiting?.signal).toBe("human_help")
    expect(r2.action.kind).toBe("wait_signal")

    // Cycle limit hard termination even when onExhausted points back into the cycle.
    const tightWf = makeWorkflow({ maxTransitions: 1, writeMaxVisits: 1, onExhausted: { goto: "write" } })
    const mTight = createInitialMachineState(tightWf, init, { startAt: "review" })
    const cycled = reduceStepOutcome(
      tightWf,
      mTight,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "goto", to: "write", hasInput: false, delayMs: null, note: "loop" },
        state: { id: "a1", count: 0 },
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(cycled.machine.currentStep).toBe("write")
    const overCap = reduceStepOutcome(
      tightWf,
      cycled.machine,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "goto", to: "review", hasInput: false, delayMs: null, note: "loop2" },
        state: { id: "a1", count: 1 },
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(overCap.machine.status).toBe("failed")
    expect(overCap.machine.error?.code).toBe("cycle_limit_exceeded")
  })

  it("handles infra_retry, shutdown_yield, and wait timeout policies", async () => {
    const wf = makeWorkflow()
    const init = await validateInitialState(State, { id: "a1" })
    const machine = createInitialMachineState(wf, init, { startAt: "write" })

    const infraRetry = reduceStepOutcome(
      wf,
      machine,
      {
        kind: "infra_retry",
        delayMs: 1_000,
        error: { code: "uncaught_error", message: "503", stepId: "write", retryable: true },
        metrics: null,
      },
      TS
    )
    expect(infraRetry.machine.infraAttempt).toBe(2)
    expect(reduceSleepCompleted(wf, infraRetry.machine, "infra_retry", TS).action.kind).toBe("execute_step")

    const yielded = reduceStepOutcome(wf, machine, { kind: "shutdown_yield", metrics: null }, TS)
    expect(yielded.machine.execEpoch).toBe(1)
    expect(yielded.action.kind).toBe("yield_shutdown")
    const afterYield = reduceSleepCompleted(wf, yielded.machine, "shutdown", TS)
    expect(afterYield.action.kind === "execute_step" && afterYield.action.stepKey).toContain(":e1")

    const waitedGoto = reduceStepOutcome(
      wf,
      machine,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "wait", signal: "editor", timeoutMs: 5_000, onTimeout: { goto: "review" } },
        state: { id: "a1", count: 0 },
        patches: [],
        metrics: null,
      },
      TS
    )
    const timedOutGoto = reduceWaitTimeout(wf, waitedGoto.machine, TS)
    expect(timedOutGoto.machine.currentStep).toBe("review")
    expect(timedOutGoto.machine.resumePhase).toBe("run")
    expect(timedOutGoto.transition?.outcome).toBe("wait_timeout")

    const waitedFail = reduceStepOutcome(
      wf,
      machine,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "wait", signal: "editor", timeoutMs: 5_000, onTimeout: "fail" },
        state: { id: "a1", count: 0 },
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(reduceWaitTimeout(wf, waitedFail.machine, TS).machine.status).toBe("failed")
  })

  it("computes bounded retry backoff, rolls up metrics, and URL-encodes step IDs in keys", () => {
    expect(
      computeRetryBackoffMs(
        { maximumAttempts: 4, initialIntervalMs: 500, backoffCoefficient: 2, maximumIntervalMs: 1500 },
        1
      )
    ).toBe(500)
    expect(
      computeRetryBackoffMs(
        { maximumAttempts: 4, initialIntervalMs: 500, backoffCoefficient: 2, maximumIntervalMs: 1500 },
        3
      )
    ).toBe(1500)

    const empty = createEmptyRunMetrics()
    expect(rollUpRunMetrics(empty, null)).toBe(empty)
    expect(rollUpRunMetrics(empty, { durationMs: 25, counters: { pages: 2, bad: Number.NaN } })).toEqual({
      durationMs: 25,
      stepCount: 1,
      counters: { pages: 2 },
    })

    expect(buildStepKey({ stepId: "phase:1", visit: 1, attempt: 1, waitEpoch: 0, infraAttempt: 1, execEpoch: 0 })).toBe(
      "step:phase%3A1:v1:a1:w0:i1:e0"
    )
    expect(buildWaitKey({ stepId: "phase:1", visit: 2, waitEpoch: 1 })).toBe("wait:phase%3A1:v2:w1")
    expect(
      buildSleepKey({ reason: "next", stepId: "phase:1", visit: 1, attempt: 1, infraAttempt: 1, execEpoch: 0 })
    ).toBe("sleep:next:phase%3A1:v1:a1:i1:e0")
    expect(
      buildSleepKey({
        reason: "goto",
        stepId: "phase:1",
        visit: 1,
        attempt: 1,
        waitEpoch: 2,
        infraAttempt: 1,
        execEpoch: 0,
      })
    ).toBe("sleep:goto:phase%3A1:v1:a1:w2:i1:e0")

    // Defensive clamping against negative or non-finite retry policy values.
    expect(computeRetryBackoffMs({ maximumAttempts: 3, maximumIntervalMs: -100 }, 1)).toBe(0)
    expect(computeRetryBackoffMs({ maximumAttempts: 3, initialIntervalMs: -500 }, 1)).toBe(0)
    expect(
      computeRetryBackoffMs(
        { maximumAttempts: 3, initialIntervalMs: 1_000, backoffCoefficient: 10, maximumIntervalMs: 5_000 },
        10_000
      )
    ).toBe(5_000)
  })

  it("deeply freezes replayed step and signal states", async () => {
    const NestedState = z.object({
      id: z.string(),
      nested: z.object({ items: z.array(z.number()) }),
    })
    const wf = defineWorkflow({
      id: "freeze-test",
      state: NestedState,
      steps: ({ step }) => [step("a", { pipe: ({ next }) => next() }), step("b", { pipe: ({ next }) => next() })],
    })
    const init = await validateInitialState(NestedState, { id: "r1", nested: { items: [1] } })
    const m0 = createInitialMachineState(wf, init)

    // Simulate JSON-deserialized replay state (mutable plain object).
    const replayedStepState = JSON.parse('{"id":"r1","nested":{"items":[1,2]}}') as z.infer<typeof NestedState>
    const afterStep = reduceStepOutcome(
      wf,
      m0,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "wait", signal: "go", timeoutMs: 5_000, onTimeout: "fail" },
        state: replayedStepState,
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(Object.isFrozen(afterStep.machine.state)).toBe(true)
    expect(Object.isFrozen(afterStep.machine.state.nested.items)).toBe(true)
    expect(() => {
      ;(afterStep.machine.state as { id: string }).id = "mutated"
    }).toThrow(TypeError)
    expect(() => {
      ;(afterStep.machine.state.nested.items as number[]).push(3)
    }).toThrow(TypeError)

    const replayedSignalState = JSON.parse('{"id":"r1","nested":{"items":[1,2,3]}}') as z.infer<typeof NestedState>
    const afterSignal = reduceSignalReceived(
      wf,
      afterStep.machine,
      { name: "go", data: null, nextState: replayedSignalState, patches: [] },
      TS
    )
    expect(Object.isFrozen(afterSignal.machine.state)).toBe(true)
    expect(Object.isFrozen(afterSignal.machine.state.nested)).toBe(true)
    expect(() => {
      ;(afterSignal.machine.state.nested.items as number[]).push(4)
    }).toThrow(TypeError)
  })

  it("attributes maxVisits escalation policy and stepId to targetStep, not currentStep", async () => {
    const wfWait = defineWorkflow({
      id: "visits",
      state: State,
      steps: ({ step }) => [
        step("a", { onExhausted: "fail", pipe: ({ next }) => next() }),
        step("b", {
          maxVisits: 1,
          onExhausted: { waitFor: "  help  ", meta: { team: "ops" } },
          pipe: ({ next }) => next(),
        }),
      ],
    })
    const init = await validateInitialState(State, { id: "a1" })
    const m0 = createInitialMachineState(wfWait, init) // a: visit 1
    const m1 = reduceStepOutcome(
      wfWait,
      m0,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "goto", to: "b", hasInput: false, delayMs: null, note: null },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    ).machine // b: visit 1
    const m2 = reduceStepOutcome(
      wfWait,
      m1,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "goto", to: "a", hasInput: false, delayMs: null, note: null },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    ).machine // a: visit 2

    // Entering b a second time exceeds b.maxVisits (1) -> uses b's onExhausted policy and attributes stepId "b".
    const escalated = reduceStepOutcome(
      wfWait,
      m2,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "goto", to: "b", hasInput: false, delayMs: null, note: null },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(escalated.machine.status).toBe("waiting")
    expect(escalated.machine.waiting?.signal).toBe("help")
    expect(escalated.machine.waiting?.stepId).toBe("b")
    expect(escalated.machine.waiting?.meta).toMatchObject({ team: "ops", exhausted: true })

    // Timing out an exhaustion wait attributes the timeout error to the escalated step ("b").
    const timedOutEscalation = reduceWaitTimeout(wfWait, escalated.machine, TS)
    expect(timedOutEscalation.machine.status).toBe("failed")
    expect(timedOutEscalation.machine.error).toMatchObject({
      code: "wait_timeout",
      stepId: "b",
      message: 'Timed out waiting for signal "help" at step "b"',
      retryable: false,
    })

    // Conversely, if a has waitFor escalation and b has "fail", b's "fail" policy applies with stepId "b".
    const wfFail = defineWorkflow({
      id: "visits",
      state: State,
      steps: ({ step }) => [
        step("a", { onExhausted: { waitFor: "wrong_signal" }, pipe: ({ next }) => next() }),
        step("b", { maxVisits: 1, onExhausted: "fail", pipe: ({ next }) => next() }),
      ],
    })
    const f1 = reduceStepOutcome(
      wfFail,
      createInitialMachineState(wfFail, init),
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "goto", to: "b", hasInput: false, delayMs: null, note: null },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    ).machine
    const f2 = reduceStepOutcome(
      wfFail,
      f1,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "goto", to: "a", hasInput: false, delayMs: null, note: null },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    ).machine
    const failed = reduceStepOutcome(
      wfFail,
      f2,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "goto", to: "b", hasInput: false, delayMs: null, note: null },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(failed.machine.status).toBe("failed")
    expect(failed.machine.error).toMatchObject({ code: "cycle_limit_exceeded", stepId: "b", retryable: false })
  })

  it("fails cleanly on unknown target steps and enforces maxVisits for Object.prototype step names", async () => {
    const wf = makeWorkflow()
    const init = await validateInitialState(State, { id: "a1" })
    const m = createInitialMachineState(wf, init)
    const waiting = reduceStepOutcome(
      wf,
      m,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "wait", signal: "go", timeoutMs: 5_000, onTimeout: { goto: "toString" as "review" } },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    ).machine

    const badSignalGoto = reduceSignalReceived(
      wf,
      waiting,
      { name: "go", data: null, nextState: init, patches: [], goto: "toString" as "review" },
      TS
    )
    expect(badSignalGoto.machine.status).toBe("failed")
    expect(badSignalGoto.machine.error?.code).toBe("invalid_directive")

    const badTimeoutGoto = reduceWaitTimeout(wf, waiting, TS)
    expect(badTimeoutGoto.machine.status).toBe("failed")
    expect(badTimeoutGoto.machine.error?.code).toBe("invalid_directive")

    // Step IDs colliding with Object.prototype keys must still enforce maxVisits.
    const protoWf = defineWorkflow({
      id: "proto-names",
      state: State,
      steps: ({ step }) => [
        step("start", { pipe: ({ next }) => next() }),
        step("toString", { maxVisits: 1, pipe: ({ next }) => next() }),
      ],
    })
    const p0 = createInitialMachineState(protoWf, init)
    const p1 = reduceStepOutcome(
      protoWf,
      p0,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "next", delayMs: null, note: null },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    ).machine
    expect(p1.currentStep).toBe("toString")
    expect(p1.stepVisits.toString).toBe(1)

    const p2 = reduceStepOutcome(
      protoWf,
      p1,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "goto", to: "toString", hasInput: false, delayMs: null, note: "again" },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(p2.machine.status).toBe("failed")
    expect(p2.machine.error).toMatchObject({ code: "cycle_limit_exceeded", stepId: "toString" })
  })

  it("routes signal self-goto through enterStep so stepVisits and maxVisits apply", async () => {
    const wf = makeWorkflow({ writeMaxVisits: 2 })
    const init = await validateInitialState(State, { id: "a1" })
    const m0 = createInitialMachineState(wf, init, { startAt: "write" })

    const wait1 = reduceStepOutcome(
      wf,
      m0,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "wait", signal: "retry_write", timeoutMs: 5_000, onTimeout: "fail" },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    ).machine

    const reentered = reduceSignalReceived(
      wf,
      wait1,
      { name: "retry_write", data: { rev: 2 }, nextState: init, patches: [], goto: "write" },
      TS
    )
    expect(reentered.machine.status).toBe("running")
    expect(reentered.machine.currentStep).toBe("write")
    expect(reentered.machine.visit).toBe(2)
    expect(reentered.machine.stepVisits.write).toBe(2)
    expect(reentered.machine.waitEpoch).toBe(0)
    expect(reentered.machine.resumePhase).toBe("run")
    expect(reentered.machine.signalData).toEqual({ rev: 2 })

    const wait2 = reduceStepOutcome(
      wf,
      reentered.machine,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "wait", signal: "retry_write", timeoutMs: 5_000, onTimeout: "fail" },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    ).machine

    const capped = reduceSignalReceived(
      wf,
      wait2,
      { name: "retry_write", data: { rev: 3 }, nextState: init, patches: [], goto: "write" },
      TS
    )
    expect(capped.machine.status).toBe("failed")
    expect(capped.machine.error).toMatchObject({ code: "cycle_limit_exceeded", stepId: "write" })
  })

  it("rejects out-of-range wait timeoutMs and non-JSON wait/onExhausted meta cleanly", async () => {
    const wf = makeWorkflow()
    const init = await validateInitialState(State, { id: "a1" })
    const m = createInitialMachineState(wf, init)

    const badTimeout = reduceStepOutcome(
      wf,
      m,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "wait", signal: "go", timeoutMs: MAX_WAIT_TIMEOUT_MS + 1, onTimeout: "fail" },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(badTimeout.machine.status).toBe("failed")
    expect(badTimeout.machine.error?.code).toBe("invalid_directive")

    const badWaitMeta = reduceStepOutcome(
      wf,
      m,
      {
        kind: "directive",
        phase: "run",
        directive: {
          kind: "wait",
          signal: "go",
          meta: { at: new Date() },
          timeoutMs: 5_000,
          onTimeout: "fail",
        },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(badWaitMeta.machine.status).toBe("failed")
    expect(badWaitMeta.machine.error?.code).toBe("state_not_serializable")

    const badExhaustedWf = makeWorkflow({
      writeMaxAttempts: 1,
      onExhausted: { waitFor: "help", meta: { fn: () => {} } },
    })
    const badExhausted = reduceStepOutcome(
      badExhaustedWf,
      createInitialMachineState(badExhaustedWf, init, { startAt: "write" }),
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "retry", hasInput: false, note: null, delayMs: null },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(badExhausted.machine.status).toBe("failed")
    expect(badExhausted.machine.error?.code).toBe("state_not_serializable")
  })

  it("sets timedOutSignal on wait timeout retry/goto and clears it on normal hops", async () => {
    const wf = makeWorkflow()
    const init = await validateInitialState(State, { id: "a1" })
    const initial = createInitialMachineState(wf, init, { startAt: "write" })
    expect(initial.timedOutSignal).toBeNull()

    // 1) onTimeout: "retry" sets timedOutSignal, resumes into pipe, preserves parkedOutput, and clears signalName/signalData.
    const waitedRetry = reduceStepOutcome(
      wf,
      initial,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "wait", signal: "editor_decision", timeoutMs: 5_000, onTimeout: "retry" },
        output: { draft: "keep-me" },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(waitedRetry.machine.timedOutSignal).toBeNull()

    const timedOutRetry = reduceWaitTimeout(wf, waitedRetry.machine, TS)
    expect(timedOutRetry.machine.status).toBe("running")
    expect(timedOutRetry.machine.currentStep).toBe("write")
    expect(timedOutRetry.machine.resumePhase).toBe("pipe")
    expect(timedOutRetry.machine.parkedOutput).toEqual({ draft: "keep-me" })
    expect(timedOutRetry.machine.timedOutSignal).toBe("editor_decision")
    expect(timedOutRetry.machine.signalName).toBeNull()
    expect(timedOutRetry.machine.signalData).toBeUndefined()
    expect(timedOutRetry.transition?.outcome).toBe("wait_timeout")

    // Preserved across infrastructure retries and shutdown yields for the same wake.
    const infraRetried = reduceStepOutcome(
      wf,
      timedOutRetry.machine,
      {
        kind: "infra_retry",
        delayMs: 500,
        error: { code: "uncaught_error", message: "transient", stepId: "write", retryable: true },
        metrics: null,
      },
      TS
    )
    expect(infraRetried.machine.timedOutSignal).toBe("editor_decision")
    expect(reduceSleepCompleted(wf, infraRetried.machine, "infra_retry", TS).machine.timedOutSignal).toBe(
      "editor_decision"
    )

    const yielded = reduceStepOutcome(wf, timedOutRetry.machine, { kind: "shutdown_yield", metrics: null }, TS)
    expect(yielded.machine.timedOutSignal).toBe("editor_decision")
    expect(reduceSleepCompleted(wf, yielded.machine, "shutdown", TS).machine.timedOutSignal).toBe("editor_decision")

    // Cleared on normal hops: next, goto, semantic retry, delayed next, done, fail.
    const afterNext = reduceStepOutcome(
      wf,
      timedOutRetry.machine,
      {
        kind: "directive",
        phase: "pipe",
        directive: { kind: "next", delayMs: null, note: null },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(afterNext.machine.currentStep).toBe("review")
    expect(afterNext.machine.timedOutSignal).toBeNull()

    const afterGoto = reduceStepOutcome(
      wf,
      timedOutRetry.machine,
      {
        kind: "directive",
        phase: "pipe",
        directive: { kind: "goto", to: "research", hasInput: false, delayMs: null, note: null },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(afterGoto.machine.timedOutSignal).toBeNull()

    const afterSemanticRetry = reduceStepOutcome(
      wf,
      timedOutRetry.machine,
      {
        kind: "directive",
        phase: "pipe",
        directive: { kind: "retry", hasInput: false, note: null, delayMs: null },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(afterSemanticRetry.machine.timedOutSignal).toBeNull()

    const afterDelayedNext = reduceStepOutcome(
      wf,
      timedOutRetry.machine,
      {
        kind: "directive",
        phase: "pipe",
        directive: { kind: "next", delayMs: 100, note: null },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(afterDelayedNext.machine.timedOutSignal).toBeNull()

    const afterDone = reduceStepOutcome(
      wf,
      timedOutRetry.machine,
      {
        kind: "directive",
        phase: "pipe",
        directive: { kind: "done", note: null },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(afterDone.machine.timedOutSignal).toBeNull()

    // Re-waiting clears timedOutSignal, and receiving a real signal keeps timedOutSignal null.
    const reWaited = reduceStepOutcome(
      wf,
      timedOutRetry.machine,
      {
        kind: "directive",
        phase: "pipe",
        directive: { kind: "wait", signal: "editor_decision", timeoutMs: 5_000, onTimeout: "fail" },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(reWaited.machine.timedOutSignal).toBeNull()

    const signalResumed = reduceSignalReceived(
      wf,
      reWaited.machine,
      { name: "editor_decision", data: { ok: true }, nextState: init, patches: null },
      TS
    )
    expect(signalResumed.machine.signalName).toBe("editor_decision")
    expect(signalResumed.machine.timedOutSignal).toBeNull()

    const signalGoto = reduceSignalReceived(
      wf,
      reWaited.machine,
      { name: "editor_decision", data: { ok: true }, nextState: init, patches: null, goto: "review" },
      TS
    )
    expect(signalGoto.machine.signalName).toBe("editor_decision")
    expect(signalGoto.machine.timedOutSignal).toBeNull()

    // 2) onTimeout: { goto } sets timedOutSignal on target step and clears it on the next hop.
    const waitedGoto = reduceStepOutcome(
      wf,
      initial,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "wait", signal: "approval", timeoutMs: 5_000, onTimeout: { goto: "review" } },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    )
    const timedOutGoto = reduceWaitTimeout(wf, waitedGoto.machine, TS)
    expect(timedOutGoto.machine.currentStep).toBe("review")
    expect(timedOutGoto.machine.timedOutSignal).toBe("approval")
    expect(timedOutGoto.machine.signalName).toBeNull()

    const afterGotoHop = reduceStepOutcome(
      wf,
      timedOutGoto.machine,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "goto", to: "research", hasInput: false, delayMs: null, note: null },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(afterGotoHop.machine.timedOutSignal).toBeNull()

    // 3) onTimeout: "fail" clears timedOutSignal on failure.
    const waitedFail = reduceStepOutcome(
      wf,
      initial,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "wait", signal: "approval", timeoutMs: 5_000, onTimeout: "fail" },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    )
    const timedOutFail = reduceWaitTimeout(wf, waitedFail.machine, TS)
    expect(timedOutFail.machine.status).toBe("failed")
    expect(timedOutFail.machine.timedOutSignal).toBeNull()
  })

  it("sets resumePhase safely on maxVisits onExhausted.waitFor for run-only vs pipe steps", async () => {
    const wfRunOnly = defineWorkflow({
      id: "exhaust-run-only",
      state: State,
      steps: ({ step }) => [
        step("a", { run: () => ({ a: 1 }) }),
        step("b", { maxVisits: 1, onExhausted: { waitFor: "help" }, pipe: ({ goto }) => goto("a") }),
      ],
    })
    const init = await validateInitialState(State, { id: "a1" })
    const m0 = createInitialMachineState(wfRunOnly, init)
    const m1 = reduceStepOutcome(
      wfRunOnly,
      m0,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "next", delayMs: null, note: null },
        output: { a: 1 },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    ).machine
    const m2 = reduceStepOutcome(
      wfRunOnly,
      m1,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "goto", to: "a", hasInput: false, delayMs: null, note: null },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    ).machine
    // a (run-only) -> next -> b exceeds b.maxVisits(1), parks on a with resumePhase "run" and parkedOutput { a: 1 }
    const parked = reduceStepOutcome(
      wfRunOnly,
      m2,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "next", delayMs: null, note: null },
        output: { a: 2 },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    ).machine
    expect(parked.status).toBe("waiting")
    expect(parked.resumePhase).toBe("run")
    expect(parked.parkedOutput).toEqual({ a: 2 })
    const resumed = reduceSignalReceived(
      wfRunOnly,
      parked,
      { name: "help", data: null, nextState: init, patches: null },
      TS
    ).machine
    expect(resumed.resumePhase).toBe("run")
  })

  it("intercepts next() and goto() on the stopAfter step as status stopped while preserving in-step control flow and natural done()", async () => {
    const wf = makeWorkflow()
    const init = await validateInitialState(State, { id: "s1" })

    // Invalid stopAfter is rejected eagerly in createInitialMachineState.
    expect(() => createInitialMachineState(wf, init, { stopAfter: "unknown" as never })).toThrow(
      expect.objectContaining({ name: "PipeError", code: "definition_error" })
    )

    // Non-final step returning next() with delayMs is intercepted as terminal status "stopped".
    const mNext = createInitialMachineState(wf, init, { startAt: "write", stopAfter: "write" })
    expect(mNext.stopAfter).toBe("write")
    const stoppedNext = reduceStepOutcome(
      wf,
      mNext,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "next", delayMs: 5_000, note: "draft ready" },
        output: { draft: "hello" },
        state: { id: "s1", count: 2 },
        patches: [{ op: "replace", path: ["count"], value: 2 }],
        metrics: null,
      },
      TS
    )
    expect(stoppedNext.action).toEqual({ kind: "halt" })
    expect(stoppedNext.machine.status).toBe("stopped")
    expect(stoppedNext.machine.stopAfter).toBe("write")
    expect(stoppedNext.machine.finalOutput).toEqual({ draft: "hello" })
    expect(stoppedNext.machine.state).toEqual({ id: "s1", count: 2 })
    expect(stoppedNext.transition).toMatchObject({
      fromStep: "write",
      toStep: null,
      toStatus: "stopped",
      outcome: "stopped",
      note: 'Stopped after step "write": draft ready',
    })

    // Outgoing goto() (backward or self) on stopAfter is also intercepted as status "stopped".
    const mGoto = createInitialMachineState(wf, init, { startAt: "write", stopAfter: "write" })
    const stoppedGoto = reduceStepOutcome(
      wf,
      mGoto,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "goto", to: "research", hasInput: false, delayMs: 2_000, note: null },
        output: { qa: "needs_edit" },
        state: { id: "s1", count: 3 },
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(stoppedGoto.action).toEqual({ kind: "halt" })
    expect(stoppedGoto.machine.status).toBe("stopped")
    expect(stoppedGoto.machine.finalOutput).toEqual({ qa: "needs_edit" })
    expect(stoppedGoto.transition).toMatchObject({
      fromStep: "write",
      toStep: null,
      toStatus: "stopped",
      outcome: "stopped",
      note: 'Stopped after step "write" (intercepted goto "research")',
    })

    // Unknown goto target on stopAfter still fails with invalid_directive instead of silently stopping.
    const badGoto = reduceStepOutcome(
      wf,
      mGoto,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "goto", to: "missing" as never, hasInput: false, delayMs: null, note: null },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(badGoto.machine.status).toBe("failed")
    expect(badGoto.machine.error?.code).toBe("invalid_directive")

    // Explicit done() on stopAfter is a natural completion (status "completed").
    const mDone = createInitialMachineState(wf, init, { startAt: "write", stopAfter: "write" })
    const naturalDone = reduceStepOutcome(
      wf,
      mDone,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "done", note: "finished naturally" },
        output: { ok: true },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(naturalDone.machine.status).toBe("completed")
    expect(naturalDone.transition?.outcome).toBe("done")
    expect(naturalDone.transition?.note).toBe("finished naturally")

    // Final step returning next() with stopAfter === finalStep completes naturally (status "completed").
    const mFinal = createInitialMachineState(wf, init, { startAt: "review", stopAfter: "review" })
    const finalNext = reduceStepOutcome(
      wf,
      mFinal,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "next", delayMs: null, note: null },
        output: { approved: true },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(finalNext.machine.status).toBe("completed")
    expect(finalNext.transition?.outcome).toBe("next")

    // In-step retry(), waitFor(), and fail() still work normally on the stopAfter step.
    const mFlow = createInitialMachineState(wf, init, { startAt: "write", stopAfter: "write" })
    const retried = reduceStepOutcome(
      wf,
      mFlow,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "retry", hasInput: false, delayMs: null, note: "try again" },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(retried.machine.status).toBe("running")
    expect(retried.machine.attempt).toBe(2)

    const parked = reduceStepOutcome(
      wf,
      retried.machine,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "wait", signal: "review_ok", timeoutMs: 60_000, onTimeout: "fail" },
        output: { draft: "v2" },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(parked.machine.status).toBe("waiting")

    const resumed = reduceSignalReceived(
      wf,
      parked.machine,
      { name: "review_ok", data: { ok: true }, nextState: init, patches: [] },
      TS
    )
    const stoppedAfterWait = reduceStepOutcome(
      wf,
      resumed.machine,
      {
        kind: "directive",
        phase: "pipe",
        directive: { kind: "next", delayMs: null, note: null },
        output: { draft: "v2" },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(stoppedAfterWait.machine.status).toBe("stopped")
    expect(stoppedAfterWait.machine.finalOutput).toEqual({ draft: "v2" })

    const failed = reduceStepOutcome(
      wf,
      mFlow,
      {
        kind: "directive",
        phase: "run",
        directive: { kind: "fail", code: "bad_input", message: "nope", note: null },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(failed.machine.status).toBe("failed")
  })
})
