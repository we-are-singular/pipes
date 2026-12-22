import { createMemoryLogger, LoggerClass } from "@we-are-singular/logger"
import { describe, expect, it, vi } from "vitest"
import {
  createPipeHooks,
  emitHook,
  PIPE_HOOK_NAMES,
  runEventOf,
  type PipeHookRegistry,
} from "../../../src/runtime/hooks.js"
import { createStepLogger, flushLogger, resolveLogger, toEngineLogger } from "../../../src/runtime/logger.js"

function capturingLogger() {
  const warn = vi.fn()
  return { logger: { warn } as unknown as LoggerClass, warn }
}

describe("runtime/hooks", () => {
  it("registers typed hooks and calls them in order with the event payload", async () => {
    const hooks = createPipeHooks()
    const order: string[] = []
    hooks.hook("step:before", event => {
      order.push(`before:${event.workflowId}:${event.externalKey}:${event.stepId}`)
    })
    hooks.hook("step:after", event => {
      order.push(`after:${event.stepId}`)
    })

    await emitHook(hooks, capturingLogger().logger, "step:before", {
      runId: "run-1",
      workflowId: "wf-1",
      externalKey: "ext-1",
      stepId: "write",
      stepKey: "step:write:v1:a1:w0:i1:e0",
      visit: 1,
      attempt: 1,
      infraAttempt: 1,
    })

    expect(order).toEqual(["before:wf-1:ext-1:write"])
  })

  it("seeds handlers from a partial config and supports unregistering", async () => {
    const ready = vi.fn()
    const hooks = createPipeHooks({ "server:ready": ready })
    const remove = hooks.hook("server:stopped", ready)

    await emitHook(hooks, capturingLogger().logger, "server:ready")
    await emitHook(hooks, capturingLogger().logger, "server:stopped")
    remove()
    await emitHook(hooks, capturingLogger().logger, "server:stopped")

    expect(ready).toHaveBeenCalledTimes(2)
  })

  it("awaits async handlers serially before running the next one", async () => {
    const hooks = createPipeHooks()
    const timeline: string[] = []
    hooks.hook("workflow:start", async () => {
      timeline.push("first:start")
      await new Promise(resolve => setTimeout(resolve, 20))
      timeline.push("first:end")
    })
    hooks.hook("workflow:start", () => {
      timeline.push("second")
    })

    await emitHook(hooks, capturingLogger().logger, "workflow:start", {
      runId: "run-1",
      workflowId: "wf",
      externalKey: null,
      retriedFromRunId: null,
      scheduleId: null,
      stopAfter: null,
      status: "running",
      currentStep: "a",
      state: {},
      input: { seed: 1 },
      output: null,
      waiting: null,
      error: null,
      metrics: { durationMs: 0, stepCount: 0, counters: {} },
      totalTransitions: 0,
      stepVisits: { a: 1 },
      transitionSeq: 0,
    })

    expect(timeline).toEqual(["first:start", "first:end", "second"])
  })

  it("logs a warning when a hook throws, keeps later hooks running, and never rejects", async () => {
    const { logger, warn } = capturingLogger()
    const hooks = createPipeHooks()
    const laterHook = vi.fn()
    hooks.hook("step:error", () => {
      throw new Error("notifier is down")
    })
    hooks.hook("step:error", laterHook)
    const error = { code: "uncaught_error", message: "boom", stepId: "a", retryable: false }

    await expect(
      emitHook(hooks, logger, "step:error", {
        runId: "run-1",
        workflowId: "wf-1",
        externalKey: null,
        stepId: "a",
        stepKey: "step:a:v1:a1:w0:i1:e0",
        visit: 1,
        attempt: 1,
        infraAttempt: 1,
        error,
      })
    ).resolves.toBeUndefined()

    expect(warn).toHaveBeenCalledTimes(1)
    expect(warn).toHaveBeenCalledWith("Lifecycle hook failed", {
      hook: "step:error",
      error: "notifier is down",
    })
    expect(laterHook).toHaveBeenCalledTimes(1)
  })

  it("logs a warning when an async hook rejects", async () => {
    const { logger, warn } = capturingLogger()
    const hooks = createPipeHooks()
    hooks.hook("wait:timeout", async () => {
      throw new Error("async failure")
    })

    await emitHook(hooks, logger, "wait:timeout", {
      runId: "run-1",
      workflowId: "wf-1",
      externalKey: "ext-9",
      signal: "approval",
      stepId: "a",
    })

    expect(warn).toHaveBeenCalledWith("Lifecycle hook failed", { hook: "wait:timeout", error: "async failure" })
  })

  it("resolves without doing anything when no handler is registered", async () => {
    const hooks: PipeHookRegistry = createPipeHooks()

    const waiting = {
      signal: "approval",
      stepId: "a",
      waitKey: "wait:a:v1:w1",
      requestedAt: "2026-01-01T00:00:00.000Z",
      expiresAt: null,
    }

    await expect(
      emitHook(hooks, capturingLogger().logger, "wait:parked", {
        runId: "run-1",
        workflowId: "wf-1",
        externalKey: "ext-1",
        waiting,
      })
    ).resolves.toBeUndefined()

    const resolvedEvents: Array<{ workflowId: string; externalKey: string | null; signal: string; data: unknown }> = []
    hooks.hook("wait:resolved", event => {
      resolvedEvents.push({
        workflowId: event.workflowId,
        externalKey: event.externalKey,
        signal: event.signal,
        data: event.data,
      })
    })
    await emitHook(hooks, capturingLogger().logger, "wait:resolved", {
      runId: "run-1",
      workflowId: "wf-1",
      externalKey: "ext-1",
      signal: "approval",
      data: { ok: true },
    })
    expect(resolvedEvents).toEqual([
      { workflowId: "wf-1", externalKey: "ext-1", signal: "approval", data: { ok: true } },
    ])

    const runEvent = runEventOf({
      id: "run-42",
      workflowId: "wf-1",
      workflowVersion: "1",
      externalKey: "ext-42",
      retriedFromRunId: null,
      scheduleId: "wf-1:daily",
      stopAfter: "step-a",
      entityKey: null,
      idempotencyHash: null,
      status: "completed",
      currentStep: "finish",
      state: { done: true },
      input: { seed: 7 },
      output: { total: 49 },
      waiting: null,
      error: null,
      metrics: { durationMs: 12, stepCount: 2, counters: {} },
      totalTransitions: 2,
      stepVisits: { start: 1, finish: 1 },
      transitionSeq: 3,
      createdAt: "2026-01-01T00:00:00.000Z",
      startedAt: "2026-01-01T00:00:00.000Z",
      updatedAt: "2026-01-01T00:00:01.000Z",
      finishedAt: "2026-01-01T00:00:01.000Z",
    })
    expect(runEvent).toMatchObject({
      runId: "run-42",
      workflowId: "wf-1",
      externalKey: "ext-42",
      scheduleId: "wf-1:daily",
      stopAfter: "step-a",
      input: { seed: 7 },
      output: { total: 49 },
    })
  })

  it("exports unique PIPE_HOOK_NAMES that all register and fire cleanly on createPipeHooks", async () => {
    const hooks = createPipeHooks()
    const fired = new Set<string>()
    const rawHooks = hooks as unknown as {
      hook(name: string, fn: () => void): () => void
    }
    const rawEmit = emitHook as unknown as (
      registry: PipeHookRegistry,
      logger: LoggerClass,
      name: string
    ) => Promise<void>

    expect(PIPE_HOOK_NAMES.length).toBeGreaterThan(0)
    expect(new Set(PIPE_HOOK_NAMES).size).toBe(PIPE_HOOK_NAMES.length)
    for (const name of PIPE_HOOK_NAMES) {
      rawHooks.hook(name, () => {
        fired.add(name)
      })
      await rawEmit(hooks, capturingLogger().logger, name)
    }
    expect(fired.size).toBe(PIPE_HOOK_NAMES.length)
  })
})

describe("runtime/logger", () => {
  it("defaults to app pipes with safe error serialization and merges options over them", () => {
    const fallback = resolveLogger()
    const silent = resolveLogger({ level: "silent" })
    const verbose = resolveLogger({ errorMode: "full" })

    expect(fallback.errorMode).toBe("safe")
    expect(silent.errorMode).toBe("safe")
    expect(silent.level).toBe("silent")
    expect(verbose.errorMode).toBe("full")
  })

  it("uses a pre-built logger untouched", () => {
    const custom = new LoggerClass({ level: "warn", errorMode: "full" })

    expect(resolveLogger(custom)).toBe(custom)
  })

  it("derives an immutable step logger without leaking bindings onto the parent", () => {
    const captured = createMemoryLogger({ level: "trace", errorMode: "safe" })
    const parent = captured.logger
    const bindings = {
      workflowId: "support-triage",
      stepId: "write",
      runId: "run-1",
      externalKey: "ticket-9",
      attempt: 2,
      visit: 1,
    }

    createStepLogger(parent, bindings).info("step line")
    parent.info("parent line")

    const [childLine, parentLine] = captured.records
    expect(childLine).toMatchObject({
      module: "support-triage",
      context: "write",
      runId: "run-1",
      externalKey: "ticket-9",
      attempt: 2,
      visit: 1,
    })
    expect(parentLine).not.toHaveProperty("module")
    expect(parentLine).not.toHaveProperty("runId")
  })

  it("keeps error messages and stacks out of engine logs in safe mode", () => {
    const captured = createMemoryLogger({ level: "trace", errorMode: "safe" })

    toEngineLogger(captured.logger).error("Worker tick failed:", new Error("postgres://user:secret@db"))

    const [record] = captured.records
    expect(JSON.stringify(record)).not.toContain("secret")
    expect(record).toMatchObject({ args: [{ type: "Error" }] })
  })

  it("keeps the full error in engine logs when the user opted into full mode", () => {
    const captured = createMemoryLogger({ level: "trace", errorMode: "full" })

    toEngineLogger(captured.logger).warn("Heartbeat failed:", new Error("connection reset"))

    const [record] = captured.records
    expect(record).toMatchObject({ args: [{ type: "Error", message: "connection reset" }] })
    expect(String((record as { args: { stack?: string }[] }).args[0]?.stack)).toContain("connection reset")
  })

  it("passes non-error arguments through untouched", () => {
    const captured = createMemoryLogger({ level: "trace" })

    toEngineLogger(captured.logger).debug("claimed", 3, "run-1")

    expect(captured.records[0]).toMatchObject({ args: [3, "run-1"] })
  })

  it("flushes and surfaces a flush that never completes", async () => {
    await expect(flushLogger(resolveLogger())).resolves.toBeUndefined()

    const stuck = { flush: () => {} } as unknown as LoggerClass
    await expect(flushLogger(stuck, 20)).rejects.toThrow("did not complete within 20ms")
  })
})
