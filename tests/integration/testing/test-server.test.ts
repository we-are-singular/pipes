import { afterEach, describe, expect, it, vi } from "vitest"
import { z } from "zod"
import { createPipes, PipeError } from "../../../src/index.js"
import { createTestServer, type TestPipeServer } from "../../../src/testing/index.js"
import { tempSqliteFile } from "../runtime/helpers.js"

vi.setConfig({ testTimeout: 30_000 })

const State = z.object({ decision: z.string().optional() })

/** `gate` parks on `approval`; `finish` records what arrived. */
function buildWorkflows() {
  const pipes = createPipes()
  const gate = pipes.workflow({ id: "gated", state: State, steps: ["gate", "finish"] as const })
  const single = pipes.workflow({ id: "single", state: State, steps: ["only"] as const })
  return [
    gate.build([
      gate.step("gate", {
        run: ({ waitFor, signalName, signalData, next }) =>
          signalName === null ? waitFor("approval") : next({ decision: (signalData as { decision: string }).decision }),
      }),
      gate.step("finish", { run: ({ next }) => next() }),
    ]),
    single.build([single.step("only", { run: ({ next }) => next() })]),
  ]
}

describe("testing/createTestServer", () => {
  let test: TestPipeServer<any> | null = null

  afterEach(async () => {
    await test?.stop()
    test = null
  })

  it("runs a workflow and lets the test drive it with waits instead of hand-rolled polling", async () => {
    test = await createTestServer({ workflows: buildWorkflows() })

    const run = await test.trigger("gated", {})
    const parked = await test.waitFor(run.id, "waiting")
    expect(parked.waiting?.signal).toBe("approval")
    expect((await test.waitFor(run.id, candidate => candidate.waiting?.signal === "approval")).id).toBe(run.id)

    await test.signal(run.id, "approval", { decision: "approved" })

    const done = await test.waitForEnd(run.id)
    expect(done).toMatchObject({ status: "completed", id: run.id, state: { decision: "approved" } })
    // The step that waited ran twice: once to park, once after waking.
    expect(test.hooksOf("step:before")).toHaveLength(3)
    expect(test.hooksOf("wait:resolved")).toHaveLength(1)
    expect(test.hooksOf("wait:timeout")).toHaveLength(0)
    expect(test.hooksOf("workflow:complete")).toHaveLength(1)
  })

  it("records every hook delivery in order, with what each handler was handed", async () => {
    test = await createTestServer({ workflows: buildWorkflows() })
    const run = await test.trigger("single", {})
    await test.waitForEnd(run.id)

    const delivered = test.events.map(event => event.hook)
    expect(delivered).toEqual([
      "server:ready",
      "workflow:start",
      "step:before",
      "step:transition",
      "step:after",
      "workflow:complete",
    ])
    // Indices are positions in that shared sequence, which is what `waitForHook({ after })` refers to.
    expect(test.events.map(event => event.index)).toEqual([0, 1, 2, 3, 4, 5])
    expect(test.hooksOf("step:before")[0]?.args[0]).toMatchObject({
      runId: run.id,
      stepId: "only",
      visit: 1,
      attempt: 1,
    })
    expect(test.hooksOf("workflow:complete")[0]?.args[0]).toMatchObject({ runId: run.id, status: "completed" })
  })

  it("waits for a hook that has not fired yet and resolves at once for one that already has", async () => {
    test = await createTestServer({ workflows: buildWorkflows() })

    const completed = test.waitForHook("workflow:complete")
    const run = await test.trigger("single", {})
    const first = await completed
    expect(first.args[0]).toMatchObject({ runId: run.id, status: "completed" })

    // The same delivery is handed back to a later caller.
    expect(await test.waitForHook("workflow:complete")).toEqual(first)
    // `after` looks past it, so this call can only be satisfied by a second run.
    const next = test.waitForHook("workflow:complete", { after: first.index + 1 })
    const second = await test.trigger("single", {})
    expect((await next).args[0]).toMatchObject({ runId: second.id })
    expect(test.hooksOf("workflow:complete")).toHaveLength(2)
  })

  it("fails a wait with a message that says what the run was doing", async () => {
    test = await createTestServer({ workflows: buildWorkflows() })
    const run = await test.trigger("gated", {})
    await test.waitFor(run.id, "waiting")

    await expect(
      test.waitFor(run.id, candidate => candidate.status === "completed", { timeoutMs: 300 })
    ).rejects.toSatisfy(
      (error: unknown) =>
        error instanceof PipeError &&
        error.code === "run_wait_timeout" &&
        error.message === `Run "${run.id}" did not satisfy the condition within 300ms (status "waiting", step "gate").`
    )
    const fast = await test.trigger("single", {})
    await test.waitForEnd(fast.id)
    await expect(test.waitFor(fast.id, "waiting", { timeoutMs: 150 })).rejects.toSatisfy(
      (error: unknown) => error instanceof PipeError && error.code === "run_wait_timeout"
    )
    await expect(test.waitForHook("workflow:fail", { timeoutMs: 200 })).rejects.toThrow(
      'Hook "workflow:fail" was not delivered within 200ms.'
    )
    await expect(test.waitForEnd("00000000-0000-0000-0000-000000000000", { timeoutMs: 200 })).rejects.toMatchObject({
      code: "run_not_found",
    })
  })

  it("rejects the waits still outstanding when the server stops", async () => {
    test = await createTestServer({ workflows: buildWorkflows() })
    const outstanding = test.waitForHook("workflow:fail", { timeoutMs: 60_000 })
    const settled = outstanding.then(
      () => null,
      (error: unknown) => error
    )

    await test.stop()

    expect(await settled).toEqual(new Error('Test server stopped before hook "workflow:fail" was delivered.'))
    test = null
  })

  it("exposes server.hooks, cancel(), and retry() on TestPipeServer", async () => {
    test = await createTestServer({ workflows: buildWorkflows() })
    const customEvents: string[] = []
    test.hooks.hook("step:before", event => {
      customEvents.push(`${event.runId}:${event.stepId}`)
    })

    const run = await test.trigger("gated", {})
    await test.waitFor(run.id, "waiting")

    const canceled = await test.cancel(run.id)
    expect(canceled.status).toBe("canceled")
    expect((await test.waitForEnd(run.id)).status).toBe("canceled")

    const retried = await test.retry(run.id)
    expect(retried.id).not.toBe(run.id)
    expect(retried.retriedFromRunId).toBe(run.id)
    await test.waitFor(retried.id, "waiting")

    await test.signal(retried.id, "approval", { decision: "approved-on-retry" })
    const completed = await test.waitForEnd(retried.id)
    expect(completed).toMatchObject({ status: "completed", state: { decision: "approved-on-retry" } })
    expect(customEvents).toContain(`${run.id}:gate`)
    expect(customEvents).toContain(`${retried.id}:gate`)
    expect(customEvents).toContain(`${retried.id}:finish`)
  })

  it("keeps its data across a stop and a restart when it runs on a file", async () => {
    const database = tempSqliteFile()
    test = await createTestServer({ database, workflows: buildWorkflows() })
    const run = await test.trigger("single", {})
    await test.waitForEnd(run.id)
    await test.stop()

    test = await createTestServer({ database, workflows: buildWorkflows() })

    expect(await test.client.getRun(run.id)).toMatchObject({ status: "completed" })
  })
})
