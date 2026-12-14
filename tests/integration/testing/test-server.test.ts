import { describe, expect, expectTypeOf, it, vi } from "vitest"
import { z } from "zod"
import {
  defineContext,
  defineStep,
  defineWorkflow,
  NonRetriableError,
  PipeError,
  type PipeRun,
} from "../../../src/index.js"
import { createTestServer } from "../../../src/testing/index.js"
import { tempSqliteFile } from "../runtime/helpers.js"

vi.setConfig({ testTimeout: 30_000 })

const State = z.object({ decision: z.string().optional() })
type StateOut = z.infer<typeof State>

/** `gate` parks on `approval`; `finish` records what arrived. */
function buildWorkflows() {
  const gated = defineWorkflow({
    id: "gated",
    state: State,
    steps: ({ step }) => [
      step("gate", {
        pipe: ({ waitFor, signalName, signalData, next }) =>
          signalName === undefined
            ? waitFor("approval")
            : next({ decision: (signalData as { decision: string }).decision }),
      }),
      step("finish", { pipe: ({ next }) => next() }),
    ],
  })
  const single = defineWorkflow({
    id: "single",
    state: State,
    steps: ({ step }) => [step("only", { pipe: ({ next }) => next() })],
  })
  return [gated, single] as const
}

describe.concurrent("testing/createTestServer", () => {
  it("runs a workflow with strongly typed trigger/waitFor/waitForEnd helpers", async () => {
    const t = await createTestServer({ workflows: buildWorkflows() })
    try {
      const run = await t.trigger("gated", {})
      expectTypeOf(run).toEqualTypeOf<PipeRun<StateOut, "gate" | "finish", null, null>>()

      const parked = await t.waitFor<"gated">(run.id, "waiting")
      expect(parked.waiting?.signal).toBe("approval")
      expect((await t.waitFor<"gated">(run.id, candidate => candidate.waiting?.signal === "approval")).id).toBe(run.id)

      await t.signal(run.id, "approval", { decision: "approved" })

      const done = await t.waitForEnd<"gated">(run.id)
      expectTypeOf(done).toEqualTypeOf<PipeRun<StateOut, "gate" | "finish", null, null>>()
      expect(done).toMatchObject({ status: "completed", id: run.id, state: { decision: "approved" } })
      // The step that waited entered twice: once to park, once after waking into `pipe`.
      expect(t.hooksOf("step:before")).toHaveLength(3)
      expect(t.hooksOf("wait:resolved")).toHaveLength(1)
      expect(t.hooksOf("wait:timeout")).toHaveLength(0)
      expect(t.hooksOf("workflow:complete")).toHaveLength(1)
    } finally {
      await t.stop()
    }
  })

  it("supports runUntilDone, runUntilWaiting, recordedHooks, { input, state } options, and uniqueExternalKey: 'active'", async () => {
    const wf = defineWorkflow({
      id: "typed-harness",
      state: State,
      signals: { approve: z.object({ ok: z.boolean() }) },
      steps: ({ step }) => [
        step("prepare", {
          input: z.object({ code: z.string() }),
          output: z.object({ prepared: z.string() }),
          run: ({ input }) => ({ prepared: `prep:${input.code}` }),
          pipe: ({ output, waitFor, signalName, signalData, done, fail }) => {
            if (signalName === undefined) {
              return waitFor("approve", { timeoutMs: 2_000, onTimeout: "fail" })
            }
            const { ok } = signalData as { ok: boolean }
            return ok
              ? done({ decision: output.prepared })
              : fail("Rejected", { code: "rejected", patch: { decision: "no" } })
          },
        }),
      ],
    })
    const fastWf = defineWorkflow({
      id: "fast",
      state: State,
      steps: ({ step }) => [
        step("compute", {
          input: z.object({ value: z.number() }),
          output: z.object({ doubled: z.number() }),
          run: ({ input }) => ({ doubled: input.value * 2 }),
        }),
      ],
    })
    const timeoutWf = defineWorkflow({
      id: "timeout-wf",
      state: State,
      steps: ({ step }) => [
        step("park", {
          pipe: ({ waitFor }) => waitFor("never", { timeoutMs: 60, onTimeout: "fail" }),
        }),
      ],
    })
    const errorWf = defineWorkflow({
      id: "error-wf",
      state: State,
      steps: ({ step }) => [
        step("explode", {
          run: () => {
            throw new NonRetriableError("boom", { code: "boom_code" })
          },
        }),
      ],
    })

    const t = await createTestServer({
      workflows: [wf, fastWf, timeoutWf, errorWf],
      uniqueExternalKey: "active",
    })
    try {
      // `runUntilDone` triggers with typed `{ input }` (omitting defaulted `state`) and resolves with typed `output`.
      const fastDone = await t.runUntilDone("fast", { input: { value: 21 }, externalKey: "fast-1" })
      expect(fastDone).toMatchObject({
        status: "completed",
        input: { value: 21 },
        output: { doubled: 42 },
        externalKey: "fast-1",
      })

      // `runUntilWaiting` resolves once parked, and `uniqueExternalKey: "active"` blocks overlapping triggers.
      const parked = await t.runUntilWaiting("typed-harness", {
        input: { code: "A1" },
        externalKey: "key-active",
      })
      expect(parked.status).toBe("waiting")
      expect(parked.input).toEqual({ code: "A1" })

      await expect(
        t.trigger("typed-harness", { input: { code: "A2" }, externalKey: "key-active" })
      ).rejects.toMatchObject({ code: "external_key_conflict", status: 409 })

      // Resolving with ok: false triggers `fail()` and emits `step:error` with workflowId + externalKey.
      await t.signal(parked.id, "approve", { ok: false })
      const failed = await t.waitForEnd<"typed-harness">(parked.id)
      expect(failed).toMatchObject({ status: "failed", state: { decision: "no" } })

      // Once terminal, active uniqueness allows triggering the same externalKey again.
      const secondParked = await t.runUntilWaiting("typed-harness", {
        input: { code: "A3" },
        externalKey: "key-active",
      })
      await t.signal(secondParked.id, "approve", { ok: true })
      const secondDone = await t.waitForEnd<"typed-harness">(secondParked.id)
      expect(secondDone).toMatchObject({
        status: "completed",
        state: { decision: "prep:A3" },
        output: { prepared: "prep:A3" },
      })

      // Timeout and error workflows exercise `wait:timeout` and `step:error` enriched fields.
      const timedOut = await t.runUntilDone("timeout-wf", { externalKey: "to-1" })
      expect(timedOut.status).toBe("failed")
      const exploded = await t.runUntilDone("error-wf", { externalKey: "err-1" })
      expect(exploded.status).toBe("failed")

      // Verify `recordedHooks()` (both unfiltered and filtered) carries `workflowId` and `externalKey` on all enriched hooks.
      expect(t.recordedHooks().length).toBe(t.events.length)
      expect(
        t.recordedHooks("step:before").some(e => e.args[0].workflowId === "fast" && e.args[0].externalKey === "fast-1")
      ).toBe(true)
      expect(
        t.recordedHooks("step:after").some(e => e.args[0].workflowId === "fast" && e.args[0].externalKey === "fast-1")
      ).toBe(true)
      expect(
        t
          .recordedHooks("step:transition")
          .some(e => e.args[0].workflowId === "fast" && e.args[0].externalKey === "fast-1")
      ).toBe(true)
      expect(t.recordedHooks("step:error")).toEqual(
        expect.arrayContaining([
          expect.objectContaining({
            args: [expect.objectContaining({ workflowId: "error-wf", externalKey: "err-1" })],
          }),
        ])
      )
      expect(t.recordedHooks("wait:parked")).toEqual(
        expect.arrayContaining([
          expect.objectContaining({
            args: [expect.objectContaining({ workflowId: "typed-harness", externalKey: "key-active" })],
          }),
        ])
      )
      expect(t.recordedHooks("wait:resolved")).toEqual(
        expect.arrayContaining([
          expect.objectContaining({
            args: [
              expect.objectContaining({ workflowId: "typed-harness", externalKey: "key-active", signal: "approve" }),
            ],
          }),
        ])
      )
      expect(t.recordedHooks("wait:timeout")).toEqual(
        expect.arrayContaining([
          expect.objectContaining({
            args: [
              expect.objectContaining({
                workflowId: "timeout-wf",
                externalKey: "to-1",
                signal: "never",
                stepId: "park",
              }),
            ],
          }),
        ])
      )
    } finally {
      await t.stop()
    }
  })

  it("supports defineContext() in all shapes on createTestServer", async () => {
    let outerRuns = 0
    const ctx = defineContext(async () => {
      outerRuns += 1
      return ({ stepId }) => ({ prefix: `ctx:${stepId}` })
    })
    const step = defineStep<StateOut, { prefix: string }>()
    const wf = defineWorkflow({
      id: "ctx-test",
      state: State,
      steps: [
        step({
          id: "stamp",
          pipe: ({ ctx: app, done }) => done({ decision: app.prefix }),
        }),
      ],
    })

    const t = await createTestServer({ workflows: [wf], ctx })
    try {
      const r1 = await t.trigger("ctx-test", {})
      const r2 = await t.trigger("ctx-test", {})
      expect((await t.waitForEnd(r1.id)).state.decision).toBe("ctx:stamp")
      expect((await t.waitForEnd(r2.id)).state.decision).toBe("ctx:stamp")
      expect(outerRuns).toBe(1)
    } finally {
      await t.stop()
    }
  })

  it("records every hook delivery in order, with what each handler was handed", async () => {
    const t = await createTestServer({ workflows: buildWorkflows() })
    try {
      const run = await t.trigger("single", {})
      await t.waitForEnd(run.id)

      const delivered = t.events.map(event => event.hook)
      expect(delivered).toEqual([
        "server:ready",
        "workflow:start",
        "step:before",
        "step:transition",
        "step:after",
        "workflow:complete",
      ])
      // Indices are positions in that shared sequence, which is what `waitForHook({ after })` refers to.
      expect(t.events.map(event => event.index)).toEqual([0, 1, 2, 3, 4, 5])
      expect(t.hooksOf("step:before")[0]?.args[0]).toMatchObject({
        runId: run.id,
        workflowId: "single",
        externalKey: null,
        stepId: "only",
        visit: 1,
        attempt: 1,
      })
      expect(t.hooksOf("workflow:complete")[0]?.args[0]).toMatchObject({ runId: run.id, status: "completed" })
    } finally {
      await t.stop()
    }
  })

  it("waits for a hook that has not fired yet and resolves at once for one that already has", async () => {
    const t = await createTestServer({ workflows: buildWorkflows() })
    try {
      const completed = t.waitForHook("workflow:complete")
      const run = await t.trigger("single", {})
      const first = await completed
      expect(first.args[0]).toMatchObject({ runId: run.id, status: "completed" })

      // The same delivery is handed back to a later caller.
      expect(await t.waitForHook("workflow:complete")).toEqual(first)
      // `after` looks past it, so this call can only be satisfied by a second run.
      const next = t.waitForHook("workflow:complete", { after: first.index + 1 })
      const second = await t.trigger("single", {})
      expect((await next).args[0]).toMatchObject({ runId: second.id })
      expect(t.hooksOf("workflow:complete")).toHaveLength(2)
    } finally {
      await t.stop()
    }
  })

  it("fails a wait with a message that says what the run was doing", async () => {
    const t = await createTestServer({ workflows: buildWorkflows() })
    try {
      const run = await t.trigger("gated", {})
      await t.waitFor(run.id, "waiting")

      await expect(
        t.waitFor(run.id, candidate => candidate.status === "completed", { timeoutMs: 80 })
      ).rejects.toSatisfy(
        (error: unknown) =>
          error instanceof PipeError &&
          error.code === "run_wait_timeout" &&
          error.message === `Run "${run.id}" did not satisfy the condition within 80ms (status "waiting", step "gate").`
      )
      const fast = await t.trigger("single", {})
      await t.waitForEnd(fast.id)
      await expect(t.waitFor(fast.id, "waiting", { timeoutMs: 60 })).rejects.toSatisfy(
        (error: unknown) => error instanceof PipeError && error.code === "run_wait_timeout"
      )
      await expect(t.waitForHook("workflow:fail", { timeoutMs: 60 })).rejects.toThrow(
        'Hook "workflow:fail" was not delivered within 60ms.'
      )
      await expect(t.waitForEnd("00000000-0000-0000-0000-000000000000", { timeoutMs: 60 })).rejects.toMatchObject({
        code: "run_not_found",
      })
    } finally {
      await t.stop()
    }
  })

  it("rejects the waits still outstanding when the server stops", async () => {
    const t = await createTestServer({ workflows: buildWorkflows() })
    const outstanding = t.waitForHook("workflow:fail", { timeoutMs: 60_000 })
    const settled = outstanding.then(
      () => null,
      (error: unknown) => error
    )

    await t.stop()

    expect(await settled).toEqual(new Error('Test server stopped before hook "workflow:fail" was delivered.'))
  })

  it("exposes server.hooks, cancel(), and retry() on TestPipeServer", async () => {
    const t = await createTestServer({ workflows: buildWorkflows() })
    try {
      const customEvents: string[] = []
      t.hooks.hook("step:before", event => {
        customEvents.push(`${event.runId}:${event.stepId}`)
      })

      const run = await t.trigger("gated", {})
      await t.waitFor(run.id, "waiting")

      const canceled = await t.cancel(run.id)
      expect(canceled.status).toBe("canceled")
      expect((await t.waitForEnd(run.id)).status).toBe("canceled")

      const retried = await t.retry(run.id)
      expect(retried.id).not.toBe(run.id)
      expect(retried.retriedFromRunId).toBe(run.id)
      await t.waitFor(retried.id, "waiting")

      await t.signal(retried.id, "approval", { decision: "approved-on-retry" })
      const completed = await t.waitForEnd(retried.id)
      expect(completed).toMatchObject({ status: "completed", state: { decision: "approved-on-retry" } })
      expect(customEvents).toContain(`${run.id}:gate`)
      expect(customEvents).toContain(`${retried.id}:gate`)
      expect(customEvents).toContain(`${retried.id}:finish`)
    } finally {
      await t.stop()
    }
  })

  it("keeps its data across a stop and a restart when it runs on a file", async () => {
    const database = tempSqliteFile()
    let t = await createTestServer({ database, workflows: buildWorkflows() })
    let runId: string
    try {
      const run = await t.trigger("single", {})
      runId = run.id
      await t.waitForEnd(runId)
    } finally {
      await t.stop()
    }

    t = await createTestServer({ database, workflows: buildWorkflows() })
    try {
      expect(await t.client.getRun(runId)).toMatchObject({ status: "completed" })
    } finally {
      await t.stop()
    }
  })
})
