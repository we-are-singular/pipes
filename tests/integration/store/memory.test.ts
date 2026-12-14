import { describe, expect, it } from "vitest"
import { MemoryPipeStore } from "../../../src/runtime/stores/memory.js"
import type { PipeStore } from "../../../src/runtime/store.js"
import { defineStoreConformanceSuite, type StoreHarness } from "./conformance.js"

let store: PipeStore | undefined

const harness: StoreHarness = {
  name: "MemoryPipeStore",
  async open(options) {
    store = new MemoryPipeStore({ namespace: `ns-${Math.random()}`, uniqueExternalKey: options?.uniqueExternalKey })
    return store
  },
  async close() {
    await store?.close()
    store = undefined
  },
}

defineStoreConformanceSuite(harness)

describe("MemoryPipeStore", () => {
  it("isolates namespaces inside one store instance", async () => {
    const shared = new MemoryPipeStore()
    const a = new MemoryPipeStore({ namespace: "tenant-a" })
    const b = new MemoryPipeStore({ namespace: "tenant-b" })
    expect(a.namespace).toBe("tenant-a")
    expect(shared.namespace).toBe("default")

    // The same run id may exist in several namespaces without colliding.
    const run = {
      runId: "run-1",
      workflowId: "wf",
      workflowVersion: "1",
      externalKey: null,
      retriedFromRunId: null,
      entityKey: null,
      idempotencyKey: null,
      startStep: "a",
      state: {},
    }
    const inA = await a.createRun(run, { createdAt: "2026-01-01T00:00:00.000Z", note: "tenant a" })
    const inB = await b.createRun(run, { createdAt: "2026-01-01T00:00:01.000Z", note: "tenant b" })

    expect(inA.createdAt).toBe("2026-01-01T00:00:00.000Z")
    expect(inB.createdAt).toBe("2026-01-01T00:00:01.000Z")
    expect(await shared.getRun("run-1")).toBeNull()
    expect((await a.listRuns({})).data).toHaveLength(1)
    await a.close()
    await b.close()
    await shared.close()
  })

  it("hands out copies, so mutating a returned record cannot corrupt stored state", async () => {
    const fresh = new MemoryPipeStore()
    const run = await fresh.createRun(
      {
        runId: "run-1",
        workflowId: "wf",
        workflowVersion: "1",
        externalKey: null,
        retriedFromRunId: null,
        entityKey: null,
        idempotencyKey: null,
        startStep: "a",
        state: { tags: ["x"] },
        input: { items: ["a"] },
      },
      { createdAt: "2026-01-01T00:00:00.000Z", note: null }
    )

    ;(run.state.tags as string[]).push("mutated")
    ;(run.input as { items: string[] }).items.push("mutated")

    const stored = await fresh.getRun("run-1")
    expect(stored?.state).toEqual({ tags: ["x"] })
    expect(stored?.input).toEqual({ items: ["a"] })
    await fresh.close()
  })

  it("closes idempotently and passes a trivial ping", async () => {
    const fresh = new MemoryPipeStore()
    await fresh.ping()
    await fresh.migrate()
    await fresh.close()
    await expect(fresh.close()).resolves.toBeUndefined()
  })

  it("leaves run projection and transition ledger untouched if finalize cloning throws during commitTransition", async () => {
    const fresh = new MemoryPipeStore()
    const createdAt = "2026-01-01T00:00:00.000Z"
    const run = await fresh.createRun(
      {
        runId: "run-atomic",
        workflowId: "wf",
        workflowVersion: "1",
        externalKey: null,
        retriedFromRunId: null,
        entityKey: null,
        idempotencyKey: null,
        startStep: "a",
        state: { count: 0 },
      },
      { createdAt, note: null }
    )
    await fresh.beginStep(run.id, {
      stepKey: "a:v1:a1:i1",
      stepId: "a",
      visit: 1,
      attempt: 1,
      infraAttempt: 1,
      waitEpoch: 0,
      expectedSeq: 0,
      stepVisits: { a: 1 },
      startedAt: createdAt,
    })

    await expect(
      fresh.commitTransition({
        runId: run.id,
        seq: 1,
        transition: {
          seq: 1,
          stepKey: "a:v1:a1:i1",
          fromStep: "a",
          toStep: "b",
          fromStatus: "running",
          toStatus: "running",
          outcome: "next",
          visit: 1,
          attempt: 1,
          patches: null,
          note: null,
          metrics: null,
          createdAt,
        },
        run: {
          status: "running",
          currentStep: "b",
          state: { count: 1 },
          waiting: null,
          error: null,
          metrics: { durationMs: 1, stepCount: 1, counters: {} },
          totalTransitions: 1,
          stepVisits: { a: 1, b: 1 },
        },
        updatedAt: createdAt,
        finishedAt: null,
        finalize: {
          stepKey: "a:v1:a1:i1",
          status: "succeeded",
          directive: "next",
          output: () => "uncloneable",
          metrics: null,
          errorCode: null,
          errorMessage: null,
          finishedAt: createdAt,
        },
      })
    ).rejects.toThrow()

    expect(await fresh.getRun(run.id)).toMatchObject({
      status: "running",
      currentStep: "a",
      state: { count: 0 },
      transitionSeq: 0,
      totalTransitions: 0,
    })
    expect((await fresh.listHistory(run.id)).data).toHaveLength(1)
    expect(await fresh.getStepAttempt(run.id, "a:v1:a1:i1")).toMatchObject({ status: "running" })
    await fresh.close()
  })
})
