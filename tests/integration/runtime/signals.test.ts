import { DatabaseSync } from "node:sqlite"
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest"
import { z } from "zod"
import { defineWorkflow, type PipeClient, type PipeServer } from "../../../src/index.js"
import { SqlitePipeStore } from "../../../src/runtime/stores/sqlite.js"
import { deferred, expectPipeError, startPipeServer, tempSqliteFile, waitForStatus } from "./helpers.js"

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
  readonly id?: string
  /** How long `review` waits for `approval` before `onTimeout` applies. */
  readonly timeoutMs?: number
  readonly onTimeout?: "fail" | { readonly goto: "escalate" }
  /** Optional per-externalKey hold promise resolved by the test before `draft` completes. */
  readonly holds?: Map<string, Promise<void>>
}

/**
 * `draft` -> `review` (waits for `approval`, then runs again carrying the payload) -> `publish`,
 * with an optional `escalate` step that a timed-out wait is redirected to.
 */
function buildReview(options: ReviewOptions = {}) {
  const id = options.id ?? "review"
  const withEscalation = typeof options.onTimeout === "object"
  // What the waiting step saw each time `pipe` ran, keyed by runId so workflows can share one server.
  const seenByRun = new Map<string, { attempt: number; visit: number; signalName: string | undefined }[]>()
  const recordSeen = (runId: string, entry: { attempt: number; visit: number; signalName: string | undefined }) => {
    const list = seenByRun.get(runId) ?? []
    list.push(entry)
    seenByRun.set(runId, list)
  }
  const escalateSeenByRun = new Map<string, { signalName: string | undefined; timedOutSignal: string | undefined }[]>()
  const workflow = withEscalation
    ? defineWorkflow({
        id,
        state: ReviewState,
        signals: { approval: Approval },
        steps: ({ step }) => [
          step("draft", {
            run: async ({ externalKey }) => {
              if (externalKey) await options.holds?.get(externalKey)
            },
            pipe: ({ next }) =>
              next(d => {
                d.trace.push("draft")
              }),
          }),
          step("review", {
            pipe: ({ runId, waitFor, signalName, signalData, next, attempt, visit }) => {
              recordSeen(runId, { attempt, visit, signalName })
              if (signalName === undefined) {
                return waitFor("approval", { timeoutMs: options.timeoutMs, onTimeout: { goto: "escalate" } })
              }
              return next({ decision: `${signalData.decision} by ${signalData.by}` })
            },
          }),
          step("publish", {
            pipe: ({ next }) =>
              next(d => {
                d.trace.push("published")
              }),
          }),
          step("escalate", {
            pipe: ({ runId, next, signalName, timedOutSignal }) => {
              const list = escalateSeenByRun.get(runId) ?? []
              list.push({ signalName, timedOutSignal })
              escalateSeenByRun.set(runId, list)
              return next(d => {
                d.trace.push("escalate")
              })
            },
          }),
        ],
      })
    : defineWorkflow({
        id,
        state: ReviewState,
        signals: { approval: Approval },
        steps: ({ step }) => [
          step("draft", {
            run: async ({ externalKey }) => {
              if (externalKey) await options.holds?.get(externalKey)
            },
            pipe: ({ next }) =>
              next(d => {
                d.trace.push("draft")
              }),
          }),
          step("review", {
            pipe: ({ runId, waitFor, signalName, signalData, next, attempt, visit }) => {
              recordSeen(runId, { attempt, visit, signalName })
              if (signalName === undefined) {
                return waitFor("approval", { timeoutMs: options.timeoutMs, onTimeout: "fail" })
              }
              return next({ decision: `${signalData.decision} by ${signalData.by}` })
            },
          }),
          step("publish", {
            pipe: ({ next }) =>
              next(d => {
                d.trace.push("published")
              }),
          }),
        ],
      })
  return {
    workflow,
    seenOf: (runId: string) => seenByRun.get(runId) ?? [],
    escalateSeenOf: (runId: string) => escalateSeenByRun.get(runId) ?? [],
  }
}

const untilWaiting = (client: PipeServer<any, any>["client"], runId: string) =>
  waitForStatus(client, runId, run => run.status === "waiting")

describe("runtime/signals", () => {
  describe("shared server", () => {
    let server: PipeServer<any, any>
    const holds = new Map<string, Promise<void>>()
    const baseReview = buildReview({ id: "review", holds })
    const timeoutFailReview = buildReview({ id: "review-timeout-fail", timeoutMs: 80 })
    const timeoutEscalateReview = buildReview({
      id: "review-timeout-escalate",
      timeoutMs: 80,
      onTimeout: { goto: "escalate" },
    })

    // Per-run trackers for pipe-only-resume and retry-timeout workflows.
    let pipeOnlyRunCalls = 0
    let pipeOnlyPipeCalls = 0
    const pipeOnlyObservations: {
      signalName: string | undefined
      input: { topic: string }
      output: { draftText: string }
    }[] = []

    let retryTimeoutRunCalls = 0
    const retryTimeoutSeen: {
      attempt: number
      visit: number
      signalName: string | undefined
      timedOutSignal: string | undefined
      input: { id: string }
      output: { prepared: string }
    }[] = []
    const retryTimeoutPublishSeen: { signalName: string | undefined; timedOutSignal: string | undefined }[] = []

    beforeAll(async () => {
      const pipeOnlyResumeWf = defineWorkflow({
        id: "pipe-only-resume",
        state: ReviewState,
        signals: {
          first_ok: z.object({ reviewer: z.string() }),
          second_ok: z.object({ approver: z.string() }),
        },
        steps: ({ step }) => [
          step("author", {
            input: z.object({ topic: z.string() }),
            output: z.object({ draftText: z.string() }),
            run: ({ input }) => {
              pipeOnlyRunCalls += 1
              return { draftText: `Draft about ${input.topic}` }
            },
            pipe: ({ input, output, signalName, signalData, waitFor, next }) => {
              pipeOnlyPipeCalls += 1
              pipeOnlyObservations.push({ signalName, input, output })
              if (signalName === undefined) {
                return waitFor("first_ok")
              }
              if (signalName === "first_ok") {
                const { reviewer } = signalData
                return waitFor("second_ok", {
                  patch: d => {
                    d.trace.push(`reviewed:${reviewer}`)
                  },
                })
              }
              const { approver } = signalData
              return next(d => {
                d.trace.push(`approved:${approver}`)
                d.decision = `${output.draftText} (${approver})`
              })
            },
          }),
          step("publish", {
            input: z.object({ draftText: z.string() }),
            output: z.object({ published: z.string() }),
            run: ({ input }) => ({ published: `${input.draftText} [live]` }),
          }),
        ],
      })

      const retryTimeoutWf = defineWorkflow({
        id: "retry-timeout",
        state: ReviewState,
        signals: { approval: Approval },
        steps: ({ step }) => [
          step("review", {
            input: z.object({ id: z.string() }),
            output: z.object({ prepared: z.string() }),
            run: ({ input }) => {
              retryTimeoutRunCalls += 1
              return { prepared: `item:${input.id}` }
            },
            pipe: ({ waitFor, signalName, signalData, timedOutSignal, next, attempt, visit, input, output }) => {
              retryTimeoutSeen.push({ attempt, visit, signalName, timedOutSignal, input, output })
              if (signalName === undefined) {
                if (timedOutSignal !== undefined) {
                  return waitFor("approval", {
                    patch: draft => {
                      draft.trace.push(`timed_out:${timedOutSignal}`)
                    },
                    timeoutMs: 10_000,
                    onTimeout: "fail",
                  })
                }
                return waitFor("approval", { timeoutMs: 80, onTimeout: "retry" })
              }
              return next({ decision: `${output.prepared}:${signalData.decision} by ${signalData.by}` })
            },
          }),
          step("publish", {
            pipe: ({ next, signalName, timedOutSignal }) => {
              retryTimeoutPublishSeen.push({ signalName, timedOutSignal })
              return next(draft => {
                draft.trace.push("published")
              })
            },
          }),
        ],
      })

      const protoSafeWf = defineWorkflow({
        id: "proto-safe",
        state: z.object({ received: z.unknown().optional() }),
        signals: { approval: Approval },
        steps: ({ step }) => [
          step("gate", {
            signals: { other: Approval },
            pipe: ({ waitFor, signalName, signalData, done }) =>
              signalName === undefined ? waitFor("toString") : done({ received: signalData }),
          }),
        ],
      })

      server = await startPipeServer({
        workflows: [
          baseReview.workflow,
          timeoutFailReview.workflow,
          timeoutEscalateReview.workflow,
          pipeOnlyResumeWf,
          retryTimeoutWf,
          protoSafeWf,
        ],
      })
    })

    afterAll(async () => {
      await server.stop()
    })

    const waitDone = (runId: string) => server.client.waitForRun(runId, { pollIntervalMs: 10 })

    it("parks on waitFor(), then resumes with the validated signal payload and emits enriched wait hooks", async () => {
      const parkedEvents: { workflowId: string; externalKey: string | null; signal: string }[] = []
      const resolvedEvents: { workflowId: string; externalKey: string | null; signal: string }[] = []
      const offParked = server.hooks.hook("wait:parked", event => {
        if (event.externalKey === "doc-42") {
          parkedEvents.push({
            workflowId: event.workflowId,
            externalKey: event.externalKey,
            signal: event.waiting.signal,
          })
        }
      })
      const offResolved = server.hooks.hook("wait:resolved", event => {
        if (event.externalKey === "doc-42") {
          resolvedEvents.push({
            workflowId: event.workflowId,
            externalKey: event.externalKey,
            signal: event.signal,
          })
        }
      })

      try {
        const { run } = await server.client.trigger("review", { state: {}, externalKey: "doc-42" })

        const parked = await untilWaiting(server.client, run.id)
        expect(parked.waiting).toMatchObject({ signal: "approval", stepId: "review" })
        expect(parked.state).toEqual({ n: 0, trace: ["draft"] })
        expect(baseReview.seenOf(run.id)).toEqual([{ attempt: 1, visit: 1, signalName: undefined }])

        const receipt = await server.client.signal(run.id, "approval", { decision: "approve" })

        expect(receipt).toMatchObject({
          runId: run.id,
          name: "approval",
          delivered: true,
          duplicate: false,
          status: "delivered",
        })
        const done = await waitDone(run.id)
        // `by` came from the schema's default: the payload was validated before the step saw it.
        expect(done.state).toEqual({ n: 0, trace: ["draft", "published"], decision: "approve by anonymous" })
        // Resuming a wait re-enters the same step's `pipe`: same visit, same attempt, new waitEpoch.
        expect(baseReview.seenOf(run.id)).toEqual([
          { attempt: 1, visit: 1, signalName: undefined },
          { attempt: 1, visit: 1, signalName: "approval" },
        ])
        expect(parkedEvents).toEqual([{ workflowId: "review", externalKey: "doc-42", signal: "approval" }])
        expect(resolvedEvents).toEqual([{ workflowId: "review", externalKey: "doc-42", signal: "approval" }])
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
      } finally {
        offParked()
        offResolved()
      }
    })

    it("consumes a signal sent before the run reaches its wait, without needing a wake-up", async () => {
      const hold = deferred()
      holds.set("early-signal", hold.promise)
      const parked: string[] = []
      const offParked = server.hooks.hook("wait:parked", event => {
        if (event.externalKey === "early-signal") parked.push(event.waiting.signal)
      })
      try {
        const { run } = await server.client.trigger("review", { state: {}, externalKey: "early-signal" })
        await waitForStatus(server.client, run.id, candidate => candidate.status === "running")

        // The run is stuck on `draft`, nowhere near its wait.
        const early = await server.client.signal(run.id, "approval", { decision: "reject", by: "auditor" })
        expect(early).toMatchObject({ delivered: false, duplicate: false, status: "pending" })

        hold.resolve()
        const done = await waitDone(run.id)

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
        expect(baseReview.seenOf(run.id)).toEqual([
          { attempt: 1, visit: 1, signalName: undefined },
          { attempt: 1, visit: 1, signalName: "approval" },
        ])
      } finally {
        offParked()
        holds.delete("early-signal")
      }
    })

    it("delivers a signal under an idempotency key exactly once and rejects the key with other content", async () => {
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
      expect((await waitDone(run.id)).state).toEqual({
        n: 0,
        trace: ["draft", "published"],
        decision: "approve by ceo",
      })
      expect((await server.client.listHistory(run.id)).data.filter(t => t.outcome === "signal_received")).toHaveLength(
        1
      )
    })

    it("answers a repeated key with the original outcome even after the run has finished", async () => {
      const { run } = await server.client.trigger("review", { state: {} })
      await untilWaiting(server.client, run.id)
      const payload = { decision: "approve" as const, by: "board" }
      const first = await server.client.signal(run.id, "approval", payload, { idempotencyKey: "sign-off-2" })
      await waitDone(run.id)

      // A sender retrying after a timeout learns that its signal was delivered, not that the run is gone.
      const replay = await server.client.signal(run.id, "approval", payload, { idempotencyKey: "sign-off-2" })

      expect(replay).toMatchObject({ id: first.id, status: "delivered", delivered: true, duplicate: true })
    })

    it("applies a signal's patch and jumps to its goto step", async () => {
      const { run } = await server.client.trigger("review", { state: {} })
      await untilWaiting(server.client, run.id)

      await server.client.signal(
        run.id,
        "approval",
        { decision: "approve" },
        { patch: { n: 7 }, goto: "publish", note: "fast-tracked" }
      )

      const done = await waitDone(run.id)
      // `review` is never re-entered; `publish` starts from the patched state.
      expect(done.state).toEqual({ n: 7, trace: ["draft", "published"] })
      expect(baseReview.seenOf(run.id)).toEqual([{ attempt: 1, visit: 1, signalName: undefined }])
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

    it("fails the waiting step when no signal arrives before the timeout and emits enriched wait:timeout hook", async () => {
      const timedOut: { workflowId: string; externalKey: string | null; signal: string; stepId: string }[] = []
      const offTimeout = server.hooks.hook("wait:timeout", event => {
        if (event.externalKey === "timeout-key") {
          timedOut.push({
            workflowId: event.workflowId,
            externalKey: event.externalKey,
            signal: event.signal,
            stepId: event.stepId,
          })
        }
      })
      try {
        const { run } = await server.client.trigger("review-timeout-fail", { state: {}, externalKey: "timeout-key" })

        const failed = await waitDone(run.id)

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
        expect(timedOut).toEqual([
          { workflowId: "review-timeout-fail", externalKey: "timeout-key", signal: "approval", stepId: "review" },
        ])
        expect((await server.client.listSteps(run.id)).data.find(step => step.stepId === "review")).toMatchObject({
          status: "failed",
          directive: "wait",
          errorCode: "wait_timeout",
        })
      } finally {
        offTimeout()
      }
    })

    it("follows onTimeout.goto when the wait times out", async () => {
      const { run } = await server.client.trigger("review-timeout-escalate", { state: {} })

      const done = await waitDone(run.id)

      expect(done).toMatchObject({ status: "completed", error: null, state: { n: 0, trace: ["draft", "escalate"] } })
      expect(timeoutEscalateReview.escalateSeenOf(run.id)).toEqual([
        { signalName: undefined, timedOutSignal: "approval" },
      ])
      expect((await server.client.listHistory(run.id)).data.map(t => [t.outcome, t.toStep])).toEqual([
        ["created", "draft"],
        ["next", "review"],
        ["wait", "review"],
        ["wait_timeout", "escalate"],
        ["next", null],
      ])
    })

    it("resumes waitFor() directly into pipe without re-running run(), preserving input and output across chained waits", async () => {
      const { run } = await server.client.trigger("pipe-only-resume", { input: { topic: "durability" } })
      const firstWait = await untilWaiting(server.client, run.id)
      expect(firstWait.waiting?.signal).toBe("first_ok")
      expect(pipeOnlyRunCalls).toBe(1)
      expect(pipeOnlyPipeCalls).toBe(1)

      await server.client.signal(run.id, "first_ok", { reviewer: "alice" })
      const secondWait = await waitForStatus(
        server.client,
        run.id,
        candidate => candidate.status === "waiting" && candidate.waiting?.signal === "second_ok"
      )
      expect(secondWait.state.trace).toEqual(["reviewed:alice"])
      expect(pipeOnlyRunCalls).toBe(1)
      expect(pipeOnlyPipeCalls).toBe(2)

      await server.client.signal(run.id, "second_ok", { approver: "bob" })
      const done = await waitDone(run.id)

      expect(pipeOnlyRunCalls).toBe(1)
      expect(pipeOnlyPipeCalls).toBe(3)
      expect(pipeOnlyObservations).toEqual([
        { signalName: undefined, input: { topic: "durability" }, output: { draftText: "Draft about durability" } },
        { signalName: "first_ok", input: { topic: "durability" }, output: { draftText: "Draft about durability" } },
        { signalName: "second_ok", input: { topic: "durability" }, output: { draftText: "Draft about durability" } },
      ])
      expect(done).toMatchObject({
        status: "completed",
        input: { topic: "durability" },
        output: { published: "Draft about durability [live]" },
        state: {
          n: 0,
          trace: ["reviewed:alice", "approved:bob"],
          decision: "Draft about durability (bob)",
        },
      })
    })

    it("re-enters pipe without re-running run() on onTimeout: 'retry' and preserves input, output, and timedOutSignal", async () => {
      const { run } = await server.client.trigger("retry-timeout", { state: {}, input: { id: "doc-7" } })

      // Wait until the first wait times out and the step re-parks after handling `timedOutSignal`.
      const reparked = await server.client.waitForRun(run.id, {
        until: candidate =>
          candidate.status === "waiting" &&
          Array.isArray(candidate.state.trace) &&
          candidate.state.trace.includes("timed_out:approval"),
        pollIntervalMs: 10,
      })
      expect(reparked.waiting).toMatchObject({ signal: "approval", stepId: "review" })

      await server.client.signal(run.id, "approval", { decision: "approve", by: "reviewer" })
      const done = await waitDone(run.id)

      expect(retryTimeoutRunCalls).toBe(1)
      expect(done).toMatchObject({
        status: "completed",
        error: null,
        state: { n: 0, trace: ["timed_out:approval", "published"], decision: "item:doc-7:approve by reviewer" },
      })
      expect(retryTimeoutSeen).toEqual([
        {
          attempt: 1,
          visit: 1,
          signalName: undefined,
          timedOutSignal: undefined,
          input: { id: "doc-7" },
          output: { prepared: "item:doc-7" },
        },
        {
          attempt: 1,
          visit: 1,
          signalName: undefined,
          timedOutSignal: "approval",
          input: { id: "doc-7" },
          output: { prepared: "item:doc-7" },
        },
        {
          attempt: 1,
          visit: 1,
          signalName: "approval",
          timedOutSignal: undefined,
          input: { id: "doc-7" },
          output: { prepared: "item:doc-7" },
        },
      ])
      expect(retryTimeoutPublishSeen).toEqual([{ signalName: undefined, timedOutSignal: undefined }])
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
      const { run } = await server.client.trigger("review", { state: {} })
      await untilWaiting(server.client, run.id)

      // Valid JSON, but not a decision the schema knows.
      await (server.client as PipeClient).signal(run.id, "approval", { decision: "maybe" })

      const failed = await waitDone(run.id)
      expect(failed).toMatchObject({
        status: "failed",
        error: { code: "signal_validation_failed", stepId: "review", retryable: false },
      })
      expect(failed.error?.message).toContain('Signal "approval" payload failed validation')
    })

    it("rejects a signal for a finished run and validates the request itself", async () => {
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
      await waitDone(run.id)
      expectPipeError(
        await server.client.signal(run.id, "approval", { decision: "approve" }).catch((error: unknown) => error),
        "run_finished",
        410
      )
    })

    it("ignores Object.prototype keys when looking up declarative signal schemas", async () => {
      const { run } = await server.client.trigger("proto-safe", { state: {} })
      await untilWaiting(server.client, run.id)
      await server.client.signal(run.id, "toString", { raw: "ok" })

      expect(await waitDone(run.id)).toMatchObject({
        status: "completed",
        state: { received: { raw: "ok" } },
      })
    })
  })

  describe.concurrent("restart and maintenance sweep", () => {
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
              pipe: ({ waitFor, signalName, signalData, done }) =>
                signalName === undefined ? waitFor("go") : done({ received: signalData }),
            }),
            step("step_str", {
              pipe: ({ waitFor, signalName, signalData, done }) =>
                signalName === undefined ? waitFor("go") : done({ received: signalData }),
            }),
          ],
        }),
      ]

      // First server parks both runs and shuts down completely, wiping all in-process memory.
      let active: PipeServer<any, any> | null = await startPipeServer({ database, workflows })
      let numRunId: string
      let strRunId: string
      let badRunId: string
      try {
        numRunId = (await active.client.trigger("gated", { state: {}, startAt: "step_num" })).run.id
        strRunId = (await active.client.trigger("gated", { state: {}, startAt: "step_str" })).run.id
        badRunId = (await active.client.trigger("gated", { state: {}, startAt: "step_num" })).run.id
        await untilWaiting(active.client, numRunId)
        await untilWaiting(active.client, strRunId)
        await untilWaiting(active.client, badRunId)
      } finally {
        await active.stop()
        active = null
      }

      // Fresh server instance resumes all three runs and validates deterministically from declarative schemas.
      active = await startPipeServer({ database, workflows })
      try {
        await (active.client as PipeClient).signal(numRunId, "go", { n: 1 })
        await (active.client as PipeClient).signal(strRunId, "go", { s: "one" })
        await (active.client as PipeClient).signal(badRunId, "go", { s: "wrong-for-step-num" })

        expect((await active.client.waitForRun(numRunId, { pollIntervalMs: 10 })).state.received).toEqual({
          n: 1,
          tag: "step",
        })
        expect((await active.client.waitForRun(strRunId, { pollIntervalMs: 10 })).state.received).toEqual({
          s: "one",
          tag: "wf",
        })
        expect(await active.client.waitForRun(badRunId, { pollIntervalMs: 10 })).toMatchObject({
          status: "failed",
          error: { code: "signal_validation_failed", stepId: "step_num", retryable: false },
        })
      } finally {
        await active.stop()
      }
    })

    it("re-delivers a buffered signal whose wake-up was missed", async () => {
      const database = tempSqliteFile()
      const { workflow } = buildReview()
      const workflows = [workflow]
      // A worker parked on the wait and then went away, so nobody is around to be woken.
      let active: PipeServer<any, any> = await startPipeServer({ database, workflows })
      let runId: string
      try {
        runId = (await active.client.trigger("review", { state: {} })).run.id
        await untilWaiting(active.client, runId)
      } finally {
        await active.stop()
      }

      // Buffer the signal straight into the store: no sender, no wake-up attempt.
      const store = new SqlitePipeStore(database, { namespace: "default" })
      await store.migrate()
      await store.enqueueSignal(
        {
          runId,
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
      active = await startPipeServer({ database, workflows })
      try {
        const done = await active.client.waitForRun(runId, { pollIntervalMs: 10 })
        expect(done).toMatchObject({ status: "completed", state: { decision: "approve by sweeper" } })
      } finally {
        await active.stop()
      }
    })

    it("expires overdue buffered signals in the maintenance sweep and never delivers them", async () => {
      const database = tempSqliteFile()
      const { workflow } = buildReview()
      const workflows = [workflow]
      let active: PipeServer<any, any> = await startPipeServer({ database, workflows })
      let runId: string
      try {
        runId = (await active.client.trigger("review", { state: {} })).run.id
        await untilWaiting(active.client, runId)
      } finally {
        await active.stop()
      }

      // Insert an already-expired signal straight into the buffer.
      const store = new SqlitePipeStore(database, { namespace: "default" })
      await store.migrate()
      await store.enqueueSignal(
        {
          runId,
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
      active = await startPipeServer({ database, workflows })
      try {
        const deadline = Date.now() + 5_000
        let status: string | undefined
        while (Date.now() < deadline) {
          const check = new SqlitePipeStore(database, { namespace: "default" })
          status = (await check.findSignal(runId, "approval", "expired-key"))?.status
          await check.close()
          if (status === "expired") break
          await new Promise(resolve => setTimeout(resolve, 25))
        }

        expect(status).toBe("expired")
        expect((await active.client.getRun(runId)).status).toBe("waiting")
      } finally {
        await active.stop()
      }
    })

    it("attributes onExhausted waitFor timeouts to the exhausted step and preserves the source step attempt", async () => {
      const database = tempSqliteFile()
      const exhaustedWf = defineWorkflow({
        id: "exhausted-wait-timeout",
        state: ReviewState,
        steps: ({ step }) => [
          step("a", {
            run: () => ({ fromA: true }),
            pipe: ({ next }) =>
              next(draft => {
                draft.trace.push("a")
              }),
          }),
          step("b", {
            maxVisits: 1,
            onExhausted: { waitFor: "ops_help" },
            pipe: ({ goto }) =>
              goto("a", {
                patch: draft => {
                  draft.trace.push("b")
                },
              }),
          }),
        ],
      })
      const workflows = [exhaustedWf]

      let active: PipeServer<any, any> = await startPipeServer({ database, workflows })
      let runId: string
      try {
        runId = (await active.client.trigger("exhausted-wait-timeout", { state: {} })).run.id
        const parked = await untilWaiting(active.client, runId)
        expect(parked).toMatchObject({
          status: "waiting",
          currentStep: "a",
          waiting: { signal: "ops_help", stepId: "b" },
        })
      } finally {
        await active.stop()
      }

      // Backdate OpenWorkflow's signal-wait timeout so the restarted worker resolves the wait as timed out immediately.
      const db = new DatabaseSync(database)
      try {
        const past = "2020-01-01T00:00:00.000Z"
        const waitRow = db
          .prepare(`SELECT "id", "context" FROM "step_attempts" WHERE "workflow_run_id" = ? AND "kind" = 'signal-wait'`)
          .get(runId) as { id: string; context: string }
        const ctx = JSON.parse(waitRow.context) as Record<string, unknown>
        ctx.timeoutAt = past
        db.prepare(`UPDATE "step_attempts" SET "context" = ? WHERE "id" = ?`).run(JSON.stringify(ctx), waitRow.id)
        db.prepare(`UPDATE "workflow_runs" SET "available_at" = ? WHERE "id" = ?`).run(past, runId)
      } finally {
        db.close()
      }

      const timeoutEvents: { signal: string; stepId: string }[] = []
      active = await startPipeServer({
        database,
        workflows,
        hooks: {
          "wait:timeout": event => {
            timeoutEvents.push({ signal: event.signal, stepId: event.stepId })
          },
        },
      })
      try {
        const failed = await active.client.waitForRun(runId, { pollIntervalMs: 10 })
        expect(failed).toMatchObject({
          status: "failed",
          waiting: null,
          error: {
            code: "wait_timeout",
            message: 'Timed out waiting for signal "ops_help" at step "b"',
            stepId: "b",
            retryable: false,
          },
        })
        expect(timeoutEvents).toEqual([{ signal: "ops_help", stepId: "b" }])

        // The source step's (`a` v2) already-succeeded attempt row must remain intact, not overwritten as failed/wait.
        const steps = (await active.client.listSteps(runId)).data
        expect(steps.map(s => [s.stepId, s.visit, s.status, s.directive, s.errorCode, s.output])).toEqual([
          ["a", 1, "succeeded", "next", null, { fromA: true }],
          ["b", 1, "succeeded", "goto", null, null],
          ["a", 2, "succeeded", "next", null, { fromA: true }],
        ])
      } finally {
        await active.stop()
      }
    })
  })
})
