import { describe, expect, it } from "vitest"
import { z } from "zod"
import {
  buildSleepKey,
  buildStepKey,
  buildWaitKey,
  computeRetryBackoffMs,
  createEmptyRunMetrics,
  createInitialMachineState,
  reduceSignalReceived,
  reduceSleepCompleted,
  reduceStepOutcome,
  reduceWaitTimeout,
  rollUpRunMetrics,
} from "../../src/core/reducer.js"
import { validateInitialState } from "../../src/core/state.js"
import type { ExhaustedPolicy } from "../../src/core/types.js"
import { createPipes } from "../../src/index.js"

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
  const pipes = createPipes()
  const wf = pipes.workflow({
    id: "news",
    state: State,
    steps: ["research", "write", "review"] as const,
    maxTransitions: overrides?.maxTransitions ?? 20,
  })
  return wf.build([
    wf.step("research", { run: ({ next }) => next() }),
    wf.step("write", {
      maxAttempts: overrides?.writeMaxAttempts ?? 2,
      maxVisits: overrides?.writeMaxVisits ?? 3,
      onExhausted: overrides?.onExhausted ?? "fail",
      run: ({ next }) => next(),
    }),
    wf.step("review", { run: ({ next }) => next() }),
  ])
}

describe("core/reducer", () => {
  it("walks linearly to completion and rolls up generic numeric counters", async () => {
    const wf = makeWorkflow()
    const init = await validateInitialState(State, { id: "a1" })
    let machine = createInitialMachineState(wf, init)

    const r1 = reduceStepOutcome(
      wf,
      machine,
      {
        kind: "directive",
        directive: { kind: "next" },
        state: { id: "a1", count: 1 },
        patches: [],
        metrics: { durationMs: 100, counters: { inputTokens: 10, rows: 3 } },
      },
      TS
    )
    expect(r1.machine.currentStep).toBe("write")
    expect(r1.machine.stepVisits).toEqual({ research: 1, write: 1 })
    expect(r1.action.kind).toBe("execute_step")
    machine = r1.machine

    const r2 = reduceStepOutcome(
      wf,
      machine,
      {
        kind: "directive",
        directive: { kind: "next" },
        state: { id: "a1", count: 2 },
        patches: [],
        metrics: { durationMs: 250, counters: { inputTokens: 5, outputTokens: 15 } },
      },
      TS
    )
    expect(r2.machine.currentStep).toBe("review")
    machine = r2.machine

    const r3 = reduceStepOutcome(
      wf,
      machine,
      {
        kind: "directive",
        directive: { kind: "next" },
        state: { id: "a1", count: 3 },
        patches: [],
        metrics: { durationMs: 50 },
      },
      TS
    )
    expect(r3.machine.status).toBe("completed")
    expect(r3.action).toEqual({ kind: "halt" })
    expect(r3.machine.metrics).toEqual({
      durationMs: 400,
      stepCount: 3,
      counters: { inputTokens: 15, rows: 3, outputTokens: 15 },
    })
  })

  it("handles waitFor -> signal_received with distinct waitEpoch stepKey and clears signalData on next hop", async () => {
    const wf = makeWorkflow()
    const init = await validateInitialState(State, { id: "a1" })
    const machine = createInitialMachineState(wf, init, { startAt: "review" })
    const firstKey = buildStepKey({
      stepId: "review",
      visit: machine.visit,
      attempt: machine.attempt,
      waitEpoch: machine.waitEpoch,
      infraAttempt: machine.infraAttempt,
      execEpoch: machine.execEpoch,
    })

    const waited = reduceStepOutcome(
      wf,
      machine,
      {
        kind: "directive",
        directive: {
          kind: "wait",
          signal: "editor_decision",
          meta: { question: "Approve?" },
          timeoutMs: 60_000,
          onTimeout: "fail",
        },
        state: { id: "a1", count: 0 },
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(waited.machine.status).toBe("waiting")
    expect(waited.machine.waitEpoch).toBe(1)
    expect(waited.action.kind).toBe("wait_signal")

    const resumed = reduceSignalReceived(
      wf,
      waited.machine,
      {
        name: "editor_decision",
        data: { approved: true },
        nextState: waited.machine.state,
        patches: null,
      },
      TS
    )
    expect(resumed.machine.status).toBe("running")
    expect(resumed.machine.signalData).toEqual({ approved: true })
    expect(resumed.machine.signalName).toBe("editor_decision")
    expect(resumed.action.kind).toBe("execute_step")
    if (resumed.action.kind === "execute_step") {
      expect(resumed.action.stepKey).not.toBe(firstKey)
      expect(resumed.action.stepKey).toContain(":w1:")
    }

    const nextRes = reduceStepOutcome(
      wf,
      resumed.machine,
      {
        kind: "directive",
        directive: { kind: "goto", to: "write", note: "revise" },
        state: { id: "a1", count: 1 },
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(nextRes.machine.signalData).toBeUndefined()
    expect(nextRes.machine.signalName).toBeNull()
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
        directive: { kind: "retry", note: "fix intro", delayMs: null },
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
        directive: { kind: "retry", note: "still broken", delayMs: null },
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
        directive: { kind: "goto", to: "write", note: "loop" },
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
        directive: { kind: "goto", to: "review", note: "loop2" },
        state: { id: "a1", count: 1 },
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(overCap.machine.status).toBe("failed")
    expect(overCap.machine.error?.code).toBe("cycle_limit_exceeded")
  })

  it("handles sleep, delayed retry, infra_retry, done, shutdown_yield, and wait timeout policies", async () => {
    const wf = makeWorkflow()
    const init = await validateInitialState(State, { id: "a1" })
    const machine = createInitialMachineState(wf, init, { startAt: "write" })

    const doneRes = reduceStepOutcome(
      wf,
      machine,
      { kind: "directive", directive: { kind: "done" }, state: { id: "a1", count: 9 }, patches: [], metrics: null },
      TS
    )
    expect(doneRes.machine.status).toBe("completed")

    const slept = reduceStepOutcome(
      wf,
      machine,
      {
        kind: "directive",
        directive: { kind: "sleep", durationMs: 5_000 },
        state: { id: "a1", count: 1 },
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(slept.machine.status).toBe("sleeping")
    expect(slept.action.kind).toBe("sleep")
    const afterSleep = reduceSleepCompleted(wf, slept.machine, "sleep", TS)
    expect(afterSleep.machine.currentStep).toBe("review")

    const delayedRetry = reduceStepOutcome(
      wf,
      machine,
      {
        kind: "directive",
        directive: { kind: "retry", note: "cool down", delayMs: 2_000 },
        state: { id: "a1", count: 1 },
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(delayedRetry.machine.status).toBe("sleeping")
    expect(delayedRetry.action.kind).toBe("sleep")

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
        directive: { kind: "wait", signal: "editor", timeoutMs: 5_000, onTimeout: { goto: "review" } },
        state: { id: "a1", count: 0 },
        patches: [],
        metrics: null,
      },
      TS
    )
    const timedOutGoto = reduceWaitTimeout(wf, waitedGoto.machine, TS)
    expect(timedOutGoto.machine.currentStep).toBe("review")
    expect(timedOutGoto.transition?.outcome).toBe("wait_timeout")

    const waitedFail = reduceStepOutcome(
      wf,
      machine,
      {
        kind: "directive",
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
      buildSleepKey({ reason: "sleep", stepId: "phase:1", visit: 1, attempt: 1, infraAttempt: 1, execEpoch: 0 })
    ).toBe("sleep:sleep:phase%3A1:v1:a1:i1:e0")
  })
})
