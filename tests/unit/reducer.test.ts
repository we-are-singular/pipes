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
    const pipes = createPipes()
    const spec = pipes.workflow({ id: "freeze-test", state: NestedState, steps: ["a", "b"] as const })
    const wf = spec.build([
      spec.step("a", { run: ({ next }) => next() }),
      spec.step("b", { run: ({ next }) => next() }),
    ])
    const init = await validateInitialState(NestedState, { id: "r1", nested: { items: [1] } })
    const m0 = createInitialMachineState(wf, init)

    // Simulate JSON-deserialized replay state (mutable plain object).
    const replayedStepState = JSON.parse('{"id":"r1","nested":{"items":[1,2]}}') as z.infer<typeof NestedState>
    const afterStep = reduceStepOutcome(
      wf,
      m0,
      {
        kind: "directive",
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
    const pipes = createPipes()
    const spec = pipes.workflow({ id: "visits", state: State, steps: ["a", "b"] as const })
    const wfWait = spec.build([
      spec.step("a", { onExhausted: "fail", run: ({ next }) => next() }),
      spec.step("b", {
        maxVisits: 1,
        onExhausted: { waitFor: "  help  ", meta: { team: "ops" } },
        run: ({ next }) => next(),
      }),
    ])
    const init = await validateInitialState(State, { id: "a1" })
    const m0 = createInitialMachineState(wfWait, init) // a: visit 1
    const m1 = reduceStepOutcome(
      wfWait,
      m0,
      { kind: "directive", directive: { kind: "goto", to: "b", note: null }, state: init, patches: [], metrics: null },
      TS
    ).machine // b: visit 1
    const m2 = reduceStepOutcome(
      wfWait,
      m1,
      { kind: "directive", directive: { kind: "goto", to: "a", note: null }, state: init, patches: [], metrics: null },
      TS
    ).machine // a: visit 2

    // Entering b a second time exceeds b.maxVisits (1) -> uses b's onExhausted policy and attributes stepId "b".
    const escalated = reduceStepOutcome(
      wfWait,
      m2,
      { kind: "directive", directive: { kind: "goto", to: "b", note: null }, state: init, patches: [], metrics: null },
      TS
    )
    expect(escalated.machine.status).toBe("waiting")
    expect(escalated.machine.waiting?.signal).toBe("help")
    expect(escalated.machine.waiting?.stepId).toBe("b")
    expect(escalated.machine.waiting?.meta).toMatchObject({ team: "ops", exhausted: true })

    // Conversely, if a has waitFor escalation and b has "fail", b's "fail" policy applies with stepId "b".
    const wfFail = spec.build([
      spec.step("a", { onExhausted: { waitFor: "wrong_signal" }, run: ({ next }) => next() }),
      spec.step("b", { maxVisits: 1, onExhausted: "fail", run: ({ next }) => next() }),
    ])
    const f1 = reduceStepOutcome(
      wfFail,
      createInitialMachineState(wfFail, init),
      { kind: "directive", directive: { kind: "goto", to: "b", note: null }, state: init, patches: [], metrics: null },
      TS
    ).machine
    const f2 = reduceStepOutcome(
      wfFail,
      f1,
      { kind: "directive", directive: { kind: "goto", to: "a", note: null }, state: init, patches: [], metrics: null },
      TS
    ).machine
    const failed = reduceStepOutcome(
      wfFail,
      f2,
      { kind: "directive", directive: { kind: "goto", to: "b", note: null }, state: init, patches: [], metrics: null },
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
    const pipes = createPipes()
    const protoSpec = pipes.workflow({ id: "proto-names", state: State, steps: ["start", "toString"] as const })
    const protoWf = protoSpec.build([
      protoSpec.step("start", { run: ({ next }) => next() }),
      protoSpec.step("toString", { maxVisits: 1, run: ({ next }) => next() }),
    ])
    const p0 = createInitialMachineState(protoWf, init)
    const p1 = reduceStepOutcome(
      protoWf,
      p0,
      { kind: "directive", directive: { kind: "next" }, state: init, patches: [], metrics: null },
      TS
    ).machine
    expect(p1.currentStep).toBe("toString")
    expect(p1.stepVisits.toString).toBe(1)

    const p2 = reduceStepOutcome(
      protoWf,
      p1,
      {
        kind: "directive",
        directive: { kind: "goto", to: "toString", note: "again" },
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
    expect(reentered.machine.signalData).toEqual({ rev: 2 })

    const wait2 = reduceStepOutcome(
      wf,
      reentered.machine,
      {
        kind: "directive",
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
        directive: { kind: "retry", note: null, delayMs: null },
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

    // 1) onTimeout: "retry" sets timedOutSignal on same-step re-entry and clears signalName/signalData.
    const waitedRetry = reduceStepOutcome(
      wf,
      initial,
      {
        kind: "directive",
        directive: { kind: "wait", signal: "editor_decision", timeoutMs: 5_000, onTimeout: "retry" },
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

    // Cleared on normal hops: next, goto, semantic retry, wait, sleep, done.
    const afterNext = reduceStepOutcome(
      wf,
      timedOutRetry.machine,
      { kind: "directive", directive: { kind: "next" }, state: init, patches: [], metrics: null },
      TS
    )
    expect(afterNext.machine.currentStep).toBe("review")
    expect(afterNext.machine.timedOutSignal).toBeNull()

    const afterGoto = reduceStepOutcome(
      wf,
      timedOutRetry.machine,
      {
        kind: "directive",
        directive: { kind: "goto", to: "research", note: null },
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
        directive: { kind: "retry", note: null, delayMs: null },
        state: init,
        patches: [],
        metrics: null,
      },
      TS
    )
    expect(afterSemanticRetry.machine.timedOutSignal).toBeNull()

    const afterSleep = reduceStepOutcome(
      wf,
      timedOutRetry.machine,
      { kind: "directive", directive: { kind: "sleep", durationMs: 100 }, state: init, patches: [], metrics: null },
      TS
    )
    expect(afterSleep.machine.timedOutSignal).toBeNull()

    const afterDone = reduceStepOutcome(
      wf,
      timedOutRetry.machine,
      { kind: "directive", directive: { kind: "done" }, state: init, patches: [], metrics: null },
      TS
    )
    expect(afterDone.machine.timedOutSignal).toBeNull()

    // Re-waiting clears timedOutSignal, and receiving a real signal keeps timedOutSignal null.
    const reWaited = reduceStepOutcome(
      wf,
      timedOutRetry.machine,
      {
        kind: "directive",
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
        directive: { kind: "goto", to: "research", note: null },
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
})
