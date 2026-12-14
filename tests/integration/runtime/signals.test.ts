import { afterEach, describe, expect, it, vi } from "vitest"
import { z } from "zod"
import { defineStep, defineWorkflow, PipeServer, type PipeClient, type PipeHooks } from "../../../src/index.js"
import { SqlitePipeStore } from "../../../src/runtime/stores/sqlite.js"
import { deferred, expectPipeError, tempSqliteFile, waitForStatus } from "./helpers.js"

vi.setConfig({ testTimeout: 30_000 })

/** The payload schema proves validation ran: `by` is filled in by the schema when the sender leaves it out. */
const Approval = z.object({
  decision: z.enum(["approve", "reject"]),
  by: z.string().default("anonymous"),
})

const ReviewState = z.object({
  n: z.number().int().default(0),
  trace: z.array(z.string()).default([]),
  decision: z.string().optional(),
})

interface ReviewOptions {
  /** How long `review` waits for `approval` before `onTimeout` applies. */
  readonly timeoutMs?: number
  readonly onTimeout?: "fail" | { readonly goto: "escalate" }
  /** `draft` does not finish until this resolves, which holds the run before its wait. */
  readonly hold?: Promise<void>
}

describe("runtime/signals", () => {
  let server: PipeServer<any, any> | null = null

  afterEach(async () => {
    await server?.stop()
    server = null
  })

  /**
   * `draft` -> `review` (waits for `approval`, then runs again carrying the payload) -> `publish`,
   * with an optional `escalate` step that a timed-out wait is redirected to.
   */
  function buildReview(options: ReviewOptions = {}) {
    const withEscalation = typeof options.onTimeout === "object"
    const step = defineStep<z.infer<typeof ReviewState>>()
    // What the waiting step saw each time it ran.
    const seen: { attempt: number; visit: number; signalName: string | null }[] = []
    const draft = step({
      id: "draft",
      run: async ({ next }) => {
        await options.hold
        return next(d => {
          d.trace.push("draft")
        })
      },
    })
    const reviewNoEscalate = step({
      id: "review",
      run: ({ waitFor, signalName, signalData, next, attempt, visit }) => {
        seen.push({ attempt, visit, signalName })
        if (signalName === null) {
          return waitFor("approval", { timeoutMs: options.timeoutMs, onTimeout: "fail" })
        }
        const approval = signalData as { decision: string; by: string }
        return next({ decision: `${approval.decision} by ${approval.by}` })
      },
    })
    const reviewEscalate = step({
      id: "review",
      run: ({ waitFor, signalName, signalData, next, attempt, visit }) => {
        seen.push({ attempt, visit, signalName })
        if (signalName === null) {
          return waitFor("approval", { timeoutMs: options.timeoutMs, onTimeout: { goto: "escalate" } })
        }
        const approval = signalData as { decision: string; by: string }
        return next({ decision: `${approval.decision} by ${approval.by}` })
      },
    })
    const publish = step({
      id: "publish",
      run: ({ next }) =>
        next(d => {
          d.trace.push("published")
        }),
    })
    const escalateSeen: { signalName: string | null; timedOutSignal: string | null }[] = []
    const escalate = step({
      id: "escalate",
      run: ({ next, signalName, timedOutSignal }) => {
        escalateSeen.push({ signalName, timedOutSignal })
        return next(d => {
          d.trace.push("escalate")
        })
      },
    })
    const workflows = [
      withEscalation
        ? defineWorkflow({
            id: "review",
            state: ReviewState,
            signals: { approval: Approval },
            steps: [draft, reviewEscalate, publish, escalate],
          })
        : defineWorkflow({
            id: "review",
            state: ReviewState,
            signals: { approval: Approval },
            steps: [draft, reviewNoEscalate, publish],
          }),
    ]
    return { workflows, seen, escalateSeen }
  }

  const untilWaiting = (client: PipeServer<any, any>["client"], runId: string) =>
    waitForStatus(client, runId, run => run.status === "waiting")

  it("parks on waitFor(), then resumes with the validated signal payload", async () => {
    const hooks: string[] = []
    const { workflows, seen } = buildReview()
    server = new PipeServer({
      logger: { level: "silent" },
      workflows,
      hooks: {
        "wait:parked": event => hooks.push(`parked:${event.waiting.signal}`),
        "wait:resolved": event => hooks.push(`resolved:${event.signal}`),
      } satisfies Partial<PipeHooks>,
    })
    await server.start()
    const { run } = await server.client.trigger("review", { state: {} })

    const parked = await untilWaiting(server.client, run.id)
    expect(parked.waiting).toMatchObject({ signal: "approval", stepId: "review" })
    expect(parked.state).toEqual({ n: 0, trace: ["draft"] })
    expect(seen).toEqual([{ attempt: 1, visit: 1, signalName: null }])

    const receipt = await server.client.signal(run.id, "approval", { decision: "approve" })

    expect(receipt).toMatchObject({
      runId: run.id,
      name: "approval",
      delivered: true,
      duplicate: false,
      status: "delivered",
    })
    const done = await server.client.waitForRun(run.id)
    // `by` came from the schema's default: the payload was validated before the step saw it.
    expect(done.state).toEqual({ n: 0, trace: ["draft", "published"], decision: "approve by anonymous" })
    // Resuming a wait re-enters the same step: same visit, a fresh attempt.
    expect(seen).toEqual([
      { attempt: 1, visit: 1, signalName: null },
      { attempt: 1, visit: 1, signalName: "approval" },
    ])
    expect(hooks).toEqual(["parked:approval", "resolved:approval"])
    expect((await server.client.listHistory(run.id)).data.map(t => [t.outcome, t.toStep])).toEqual([
      ["created", "draft"],
      ["next", "review"],
      ["wait", "review"],
      ["signal_received", "review"],
      ["next", "publish"],
      ["next", null],
    ])
    expect(
      (await server.client.listSteps(run.id)).data.map(step => [step.stepId, step.status, step.directive])
    ).toEqual([
      ["draft", "succeeded", "next"],
      ["review", "waiting", "wait"],
      ["review", "succeeded", "next"],
      ["publish", "succeeded", "next"],
    ])
  })

  it("consumes a signal sent before the run reaches its wait, without needing a wake-up", async () => {
    const hold = deferred()
    const parked: string[] = []
    const { workflows, seen } = buildReview({ hold: hold.promise })
    server = new PipeServer({
      logger: { level: "silent" },
      workflows,
      hooks: { "wait:parked": event => parked.push(event.waiting.signal) },
    })
    await server.start()
    const { run } = await server.client.trigger("review", { state: {} })
    await waitForStatus(server.client, run.id, candidate => candidate.status === "running")

    // The run is stuck on `draft`, nowhere near its wait.
    const early = await server.client.signal(run.id, "approval", { decision: "reject", by: "auditor" })
    expect(early).toMatchObject({ delivered: false, duplicate: false, status: "pending" })

    hold.resolve()
    const done = await server.client.waitForRun(run.id)

    expect(done.state).toEqual({ n: 0, trace: ["draft", "published"], decision: "reject by auditor" })
    // The wait itself still happened, as a transition and as a hook: the run entered the waiting state.
    expect(parked).toEqual(["approval"])
    expect((await server.client.listHistory(run.id)).data.map(t => t.outcome)).toEqual([
      "created",
      "next",
      "wait",
      "signal_received",
      "next",
      "next",
    ])
    expect(seen).toEqual([
      { attempt: 1, visit: 1, signalName: null },
      { attempt: 1, visit: 1, signalName: "approval" },
    ])
  })

  it("delivers a signal under an idempotency key exactly once and rejects the key with other content", async () => {
    const { workflows } = buildReview()
    server = new PipeServer({ logger: { level: "silent" }, workflows })
    await server.start()
    const { run } = await server.client.trigger("review", { state: {} })
    await untilWaiting(server.client, run.id)
    const payload = { decision: "approve" as const, by: "ceo" }

    const first = await server.client.signal(run.id, "approval", payload, { idempotencyKey: "sign-off-1" })
    const replay = await server.client.signal(run.id, "approval", payload, { idempotencyKey: "sign-off-1" })
    const conflicting = await server.client
      .signal(run.id, "approval", { decision: "reject" }, { idempotencyKey: "sign-off-1" })
      .catch((error: unknown) => error)

    expect(replay).toEqual({ ...first, duplicate: true })
    expect(first.duplicate).toBe(false)
    expectPipeError(conflicting, "idempotency_conflict", 409)
    // Replaying the same nested object with keys in a different order must not falsely conflict.
    const reorderedReplay = await server.client.signal(
      run.id,
      "approval",
      { by: "ceo", decision: "approve" },
      { idempotencyKey: "sign-off-1" }
    )
    expect(reorderedReplay).toEqual({ ...first, duplicate: true })
    // The waiting step woke once: one `wait`, one resume.
    expect((await server.client.waitForRun(run.id)).state).toEqual({
      n: 0,
      trace: ["draft", "published"],
      decision: "approve by ceo",
    })
    expect((await server.client.listHistory(run.id)).data.filter(t => t.outcome === "signal_received")).toHaveLength(1)
  })

  it("answers a repeated key with the original outcome even after the run has finished", async () => {
    const { workflows } = buildReview()
    server = new PipeServer({ logger: { level: "silent" }, workflows })
    await server.start()
    const { run } = await server.client.trigger("review", { state: {} })
    await untilWaiting(server.client, run.id)
    const payload = { decision: "approve" as const, by: "board" }
    const first = await server.client.signal(run.id, "approval", payload, { idempotencyKey: "sign-off-2" })
    await server.client.waitForRun(run.id)

    // A sender retrying after a timeout learns that its signal was delivered, not that the run is gone.
    const replay = await server.client.signal(run.id, "approval", payload, { idempotencyKey: "sign-off-2" })

    expect(replay).toMatchObject({ id: first.id, status: "delivered", delivered: true, duplicate: true })
  })

  it("applies a signal's patch and jumps to its goto step", async () => {
    const { workflows, seen } = buildReview()
    server = new PipeServer({ logger: { level: "silent" }, workflows })
    await server.start()
    const { run } = await server.client.trigger("review", { state: {} })
    await untilWaiting(server.client, run.id)

    await server.client.signal(
      run.id,
      "approval",
      { decision: "approve" },
      { patch: { n: 7 }, goto: "publish", note: "fast-tracked" }
    )

    const done = await server.client.waitForRun(run.id)
    // `review` is never re-entered; `publish` starts from the patched state.
    expect(done.state).toEqual({ n: 7, trace: ["draft", "published"] })
    expect(seen).toEqual([{ attempt: 1, visit: 1, signalName: null }])
    const history = (await server.client.listHistory(run.id)).data
    expect(history.map(t => [t.outcome, t.fromStep, t.toStep])).toEqual([
      ["created", null, "draft"],
      ["next", "draft", "review"],
      ["wait", "review", "review"],
      ["signal_received", "review", "publish"],
      ["next", "publish", null],
    ])
    expect(history[3]).toMatchObject({ note: "fast-tracked", patches: [{ op: "replace", path: ["n"], value: 7 }] })
  })

  it("fails the waiting step when no signal arrives before the timeout", async () => {
    const timedOut: string[] = []
    const { workflows } = buildReview({ timeoutMs: 300 })
    server = new PipeServer({
      logger: { level: "silent" },
      workflows,
      hooks: { "wait:timeout": event => timedOut.push(`${event.signal}@${event.stepId}`) },
    })
    await server.start()
    const { run } = await server.client.trigger("review", { state: {} })

    const failed = await server.client.waitForRun(run.id)

    expect(failed).toMatchObject({
      status: "failed",
      currentStep: "review",
      waiting: null,
      error: {
        code: "wait_timeout",
        message: 'Timed out waiting for signal "approval" at step "review"',
        stepId: "review",
        retryable: false,
      },
    })
    expect(timedOut).toEqual(["approval@review"])
    expect((await server.client.listSteps(run.id)).data.find(step => step.stepId === "review")).toMatchObject({
      status: "failed",
      directive: "wait",
      errorCode: "wait_timeout",
    })
  })

  it("follows onTimeout.goto when the wait times out", async () => {
    const { workflows, escalateSeen } = buildReview({ timeoutMs: 300, onTimeout: { goto: "escalate" } })
    server = new PipeServer({ logger: { level: "silent" }, workflows })
    await server.start()
    const { run } = await server.client.trigger("review", { state: {} })

    const done = await server.client.waitForRun(run.id)

    expect(done).toMatchObject({ status: "completed", error: null, state: { n: 0, trace: ["draft", "escalate"] } })
    expect(escalateSeen).toEqual([{ signalName: null, timedOutSignal: "approval" }])
    expect((await server.client.listHistory(run.id)).data.map(t => [t.outcome, t.toStep])).toEqual([
      ["created", "draft"],
      ["next", "review"],
      ["wait", "review"],
      ["wait_timeout", "escalate"],
      ["next", null],
    ])
  })

  it("exposes timedOutSignal on onTimeout: 'retry' re-entry and keeps it null on initial entry and signal resume", async () => {
    const seen: {
      attempt: number
      visit: number
      signalName: string | null
      timedOutSignal: string | null
    }[] = []
    const publishSeen: { signalName: string | null; timedOutSignal: string | null }[] = []

    const workflows = [
      defineWorkflow({
        id: "retry-timeout",
        state: ReviewState,
        signals: { approval: Approval },
        steps: ({ step }) => [
          step("review", {
            run: ({ waitFor, signalName, signalData, timedOutSignal, next, attempt, visit }) => {
              seen.push({ attempt, visit, signalName, timedOutSignal })
              if (signalName === null) {
                if (timedOutSignal !== null) {
                  return waitFor("approval", {
                    patch: draft => {
                      draft.trace.push(`timed_out:${timedOutSignal}`)
                    },
                    timeoutMs: 10_000,
                    onTimeout: "fail",
                  })
                }
                return waitFor("approval", { timeoutMs: 250, onTimeout: "retry" })
              }
              const approval = signalData as { decision: string; by: string }
              return next({ decision: `${approval.decision} by ${approval.by}` })
            },
          }),
          step("publish", {
            run: ({ next, signalName, timedOutSignal }) => {
              publishSeen.push({ signalName, timedOutSignal })
              return next(draft => {
                draft.trace.push("published")
              })
            },
          }),
        ],
      }),
    ]

    server = new PipeServer({ logger: { level: "silent" }, workflows })
    await server.start()
    const { run } = await server.client.trigger("retry-timeout", { state: {} })

    // Wait until the first wait times out and the step re-parks after handling `timedOutSignal`.
    const reparked = await server.client.waitForRun(run.id, {
      until: candidate =>
        candidate.status === "waiting" &&
        Array.isArray(candidate.state.trace) &&
        candidate.state.trace.includes("timed_out:approval"),
      pollIntervalMs: 25,
    })
    expect(reparked.waiting).toMatchObject({ signal: "approval", stepId: "review" })

    await server.client.signal(run.id, "approval", { decision: "approve", by: "reviewer" })
    const done = await server.client.waitForRun(run.id)

    expect(done).toMatchObject({
      status: "completed",
      error: null,
      state: { n: 0, trace: ["timed_out:approval", "published"], decision: "approve by reviewer" },
    })
    expect(seen).toEqual([
      { attempt: 1, visit: 1, signalName: null, timedOutSignal: null },
      { attempt: 1, visit: 1, signalName: null, timedOutSignal: "approval" },
      { attempt: 1, visit: 1, signalName: "approval", timedOutSignal: null },
    ])
    expect(publishSeen).toEqual([{ signalName: null, timedOutSignal: null }])
    expect((await server.client.listHistory(run.id)).data.map(t => [t.outcome, t.toStep])).toEqual([
      ["created", "review"],
      ["wait", "review"],
      ["wait_timeout", "review"],
      ["wait", "review"],
      ["signal_received", "review"],
      ["next", "publish"],
      ["next", null],
    ])
  })

  it("fails the run when a signal payload does not satisfy the wait's schema", async () => {
    const { workflows } = buildReview()
    server = new PipeServer({ logger: { level: "silent" }, workflows })
    await server.start()
    const { run } = await server.client.trigger("review", { state: {} })
    await untilWaiting(server.client, run.id)

    // Valid JSON, but not a decision the schema knows.
    await (server.client as PipeClient).signal(run.id, "approval", { decision: "maybe" })

    const failed = await server.client.waitForRun(run.id)
    expect(failed).toMatchObject({
      status: "failed",
      error: { code: "signal_validation_failed", stepId: "review", retryable: false },
    })
    expect(failed.error?.message).toContain('Signal "approval" payload failed validation')
  })

  it("resolves step-scoped signal schemas over workflow schemas and validates after a server restart", async () => {
    const database = tempSqliteFile()
    const workflows = [
      defineWorkflow({
        id: "gated",
        state: z.object({ received: z.unknown().optional() }),
        signals: { go: z.object({ s: z.string(), tag: z.string().default("wf") }) },
        steps: ({ step }) => [
          step("step_num", {
            // Step-level schema overrides the workflow-level schema for "go" on this step only.
            signals: { go: z.object({ n: z.number(), tag: z.string().default("step") }) },
            run: ({ waitFor, signalName, signalData, done }) =>
              signalName === null ? waitFor("go") : done({ received: signalData }),
          }),
          step("step_str", {
            run: ({ waitFor, signalName, signalData, done }) =>
              signalName === null ? waitFor("go") : done({ received: signalData }),
          }),
        ],
      }),
    ]

    // First server parks both runs and shuts down completely, wiping all in-process memory.
    server = new PipeServer({ database, logger: { level: "silent" }, workflows })
    await server.start()
    const numRun = await server.client.trigger("gated", { state: {}, startAt: "step_num" })
    const strRun = await server.client.trigger("gated", { state: {}, startAt: "step_str" })
    const badRun = await server.client.trigger("gated", { state: {}, startAt: "step_num" })
    await untilWaiting(server.client, numRun.run.id)
    await untilWaiting(server.client, strRun.run.id)
    await untilWaiting(server.client, badRun.run.id)
    await server.stop()

    // Fresh server instance resumes all three runs and validates deterministically from declarative schemas.
    server = new PipeServer({ database, logger: { level: "silent" }, workflows })
    await server.start()
    await (server.client as PipeClient).signal(numRun.run.id, "go", { n: 1 })
    await (server.client as PipeClient).signal(strRun.run.id, "go", { s: "one" })
    await (server.client as PipeClient).signal(badRun.run.id, "go", { s: "wrong-for-step-num" })

    expect((await server.client.waitForRun(numRun.run.id)).state.received).toEqual({ n: 1, tag: "step" })
    expect((await server.client.waitForRun(strRun.run.id)).state.received).toEqual({ s: "one", tag: "wf" })
    expect(await server.client.waitForRun(badRun.run.id)).toMatchObject({
      status: "failed",
      error: { code: "signal_validation_failed", stepId: "step_num", retryable: false },
    })
  })

  it("rejects a signal for a finished run and validates the request itself", async () => {
    const { workflows } = buildReview()
    server = new PipeServer({ logger: { level: "silent" }, workflows })
    await server.start()
    const { run } = await server.client.trigger("review", { state: {} })
    await untilWaiting(server.client, run.id)

    const rawClient = server.client as PipeClient
    const attempts = await Promise.all([
      rawClient.signal(run.id, "  ").catch((error: unknown) => error),
      rawClient.signal(run.id, "approval", { decision: "approve", at: new Date() }).catch((error: unknown) => error),
      rawClient
        .signal(run.id, "approval", { decision: "approve" }, { goto: "nonexistent" })
        .catch((error: unknown) => error),
      rawClient
        .signal(run.id, "approval", { decision: "approve" }, { patch: "nope" as never })
        .catch((error: unknown) => error),
      rawClient
        .signal(run.id, "approval", { decision: "approve" }, { patch: { created: new Date() } })
        .catch((error: unknown) => error),
    ])

    expectPipeError(attempts[0], "invalid_request", 400)
    expectPipeError(attempts[1], "signal_invalid", 400)
    expectPipeError(attempts[2], "invalid_request", 400)
    expectPipeError(attempts[3], "invalid_request", 400)
    expectPipeError(attempts[4], "signal_invalid", 400)
    // None of the rejected calls left anything behind.
    expect((await server.client.getRun(run.id)).waiting?.signal).toBe("approval")

    await server.client.signal(run.id, "approval", { decision: "approve" })
    await server.client.waitForRun(run.id)
    expectPipeError(
      await server.client.signal(run.id, "approval", { decision: "approve" }).catch((error: unknown) => error),
      "run_finished",
      410
    )
  })

  it("re-delivers a buffered signal whose wake-up was missed", async () => {
    const database = tempSqliteFile()
    const { workflows } = buildReview()
    // A worker parked on the wait and then went away, so nobody is around to be woken.
    server = new PipeServer({ database, workflows, logger: { level: "silent" } })
    await server.start()
    const { run } = await server.client.trigger("review", { state: {} })
    await untilWaiting(server.client, run.id)
    await server.stop()

    // Buffer the signal straight into the store: no sender, no wake-up attempt.
    const store = new SqlitePipeStore(database, { namespace: "default" })
    await store.migrate()
    await store.enqueueSignal(
      {
        runId: run.id,
        signalName: "approval",
        payload: { decision: "approve", by: "sweeper" },
        patch: null,
        gotoStep: null,
        note: null,
        idempotencyKey: null,
        expiresAt: null,
      },
      new Date().toISOString()
    )
    await store.close()

    // The only thing that can deliver it now is the periodic sweep for parked runs.
    server = new PipeServer({ database, workflows, logger: { level: "silent" } })
    await server.start()
    const done = await server.client.waitForRun(run.id)

    expect(done).toMatchObject({ status: "completed", state: { decision: "approve by sweeper" } })
  })

  it("expires overdue buffered signals in the maintenance sweep and never delivers them", async () => {
    const database = tempSqliteFile()
    const { workflows } = buildReview()
    server = new PipeServer({ database, workflows, logger: { level: "silent" } })
    await server.start()
    const { run } = await server.client.trigger("review", { state: {} })
    await untilWaiting(server.client, run.id)
    await server.stop()

    // Insert an already-expired signal straight into the buffer.
    const store = new SqlitePipeStore(database, { namespace: "default" })
    await store.migrate()
    await store.enqueueSignal(
      {
        runId: run.id,
        signalName: "approval",
        payload: { decision: "approve", by: "expired-sender" },
        patch: null,
        gotoStep: null,
        note: null,
        idempotencyKey: "expired-key",
        expiresAt: new Date(Date.now() - 10_000).toISOString(),
      },
      new Date(Date.now() - 20_000).toISOString()
    )
    await store.close()

    // Restart the server: its maintenance sweep (every 1s) must mark the overdue row expired without waking the run.
    server = new PipeServer({ database, workflows, logger: { level: "silent" } })
    await server.start()
    const deadline = Date.now() + 5_000
    let status: string | undefined
    while (Date.now() < deadline) {
      const check = new SqlitePipeStore(database, { namespace: "default" })
      status = (await check.findSignal(run.id, "approval", "expired-key"))?.status
      await check.close()
      if (status === "expired") break
      await new Promise(resolve => setTimeout(resolve, 100))
    }

    expect(status).toBe("expired")
    expect((await server.client.getRun(run.id)).status).toBe("waiting")
  })

  it("ignores Object.prototype keys when looking up declarative signal schemas", async () => {
    server = new PipeServer({
      logger: { level: "silent" },
      workflows: [
        defineWorkflow({
          id: "proto-safe",
          state: z.object({ received: z.unknown().optional() }),
          signals: { approval: Approval },
          steps: ({ step }) => [
            step("gate", {
              signals: { other: Approval },
              run: ({ waitFor, signalName, signalData, done }) =>
                signalName === null ? waitFor("toString") : done({ received: signalData }),
            }),
          ],
        }),
      ],
    })
    await server.start()

    const { run } = await server.client.trigger("proto-safe", { state: {} })
    await untilWaiting(server.client, run.id)
    await server.client.signal(run.id, "toString", { raw: "ok" })

    expect(await server.client.waitForRun(run.id)).toMatchObject({
      status: "completed",
      state: { received: { raw: "ok" } },
    })
  })
})
