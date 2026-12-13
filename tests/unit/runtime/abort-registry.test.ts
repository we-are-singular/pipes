import { describe, expect, it } from "vitest"
import { PipeError } from "../../../src/core/errors.js"
import * as abortRegistryModule from "../../../src/runtime/abort-registry.js"
import { AbortRegistry } from "../../../src/runtime/abort-registry.js"

describe("runtime/abort-registry", () => {
  it("does not export internal abort reason helpers", () => {
    expect("abortReasonOf" in abortRegistryModule).toBe(false)
    expect("createAbortReason" in abortRegistryModule).toBe(false)
  })

  it("returns one stable signal per run and distinct signals across runs", () => {
    const registry = new AbortRegistry()

    const first = registry.register("run-1")
    const again = registry.register("run-1")
    const other = registry.register("run-2")

    expect(again).toBe(first)
    expect(other).not.toBe(first)
    expect(first.aborted).toBe(false)
    expect(registry.size).toBe(2)
    expect([...registry.activeRunIds()].sort()).toEqual(["run-1", "run-2"])
  })

  it("fires the run's AbortSignal with the typed internal reason", () => {
    const registry = new AbortRegistry()
    const signal = registry.register("run-1")
    const observed: unknown[] = []
    signal.addEventListener("abort", () => observed.push(signal.reason), { once: true })

    expect(registry.abort("run-1", "cancel")).toBe(true)

    expect(signal.aborted).toBe(true)
    expect(observed[0]).toBeInstanceOf(PipeError)
    expect(observed[0]).toMatchObject({ code: "run_aborted", details: { reason: "cancel" } })
    expect(registry.reason("run-1")).toBe("cancel")
  })

  it("exposes the reason as a PipeError on a standard AbortSignal, not a bespoke error class", () => {
    const registry = new AbortRegistry()
    const signal = registry.register("run-1")

    registry.abort("run-1", "shutdown")

    expect(signal.reason).toBeInstanceOf(PipeError)
    expect(signal.reason).toMatchObject({ code: "run_aborted", details: { reason: "shutdown" } })
    expect(String(signal.reason)).toContain("shutdown")
  })

  it("aborts a run only once and keeps the first reason", () => {
    const registry = new AbortRegistry()
    const signal = registry.register("run-1")

    expect(registry.abort("run-1", "cancel")).toBe(true)
    expect(registry.abort("run-1", "shutdown")).toBe(false)

    expect(registry.reason("run-1")).toBe("cancel")
    expect(signal.reason).toMatchObject({ code: "run_aborted", details: { reason: "cancel" } })
  })

  it("aborts every tracked run on shutdown and reports how many it aborted", () => {
    const registry = new AbortRegistry()
    const signals = ["run-1", "run-2", "run-3"].map(runId => registry.register(runId))
    registry.abort("run-3", "cancel")

    expect(registry.abortAll("shutdown")).toBe(2)

    expect(signals.map(signal => signal.aborted)).toEqual([true, true, true])
    expect(["run-1", "run-2", "run-3"].map(id => registry.reason(id))).toEqual(["shutdown", "shutdown", "cancel"])
  })

  it("forgets a released run so it can no longer be aborted", () => {
    const registry = new AbortRegistry()
    const signal = registry.register("run-1")

    registry.release("run-1")
    registry.release("never-registered")

    expect(registry.has("run-1")).toBe(false)
    expect(registry.reason("run-1")).toBeNull()
    expect(registry.abort("run-1", "cancel")).toBe(false)
    expect(registry.size).toBe(0)
    expect(signal.aborted).toBe(false)
  })
})
