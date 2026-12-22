import { describe, expect, it, vi } from "vitest"
import { z } from "zod"
import { defineWorkflow, PipeError } from "../../../src/index.js"
import { createTestServer } from "../../../src/testing/index.js"

vi.setConfig({ testTimeout: 30_000 })

const ArticleState = z.object({
  articleId: z.string(),
  trace: z.array(z.string()).default([]),
  qaPasses: z.boolean().default(false),
  doneNaturally: z.boolean().default(false),
  failMedia: z.boolean().default(false),
  requireApproval: z.boolean().default(false),
  retriesBeforePass: z.number().int().default(0),
})

function newsWorkflow() {
  return defineWorkflow({
    id: "news",
    state: ArticleState,
    key: ({ state }) => state.articleId,
    overlap: "reject",
    signals: {
      approve_media: z.object({ approved: z.boolean() }),
    },
    steps: ({ step }) => [
      step("research", {
        run: ({ state }) => ({ sources: [`src:${state.articleId}`] }),
        pipe: ({ state, next, done }) => {
          if (state.doneNaturally) {
            return done(draft => {
              draft.trace.push("research:done")
            })
          }
          return next(draft => {
            draft.trace.push("research")
          })
        },
      }),
      step("triage", {
        input: z.object({ sources: z.array(z.string()) }),
        run: ({ input }) => ({ angle: `angle:${input.sources.join(",")}` }),
        pipe: ({ next }) =>
          next(draft => {
            draft.trace.push("triage")
          }),
      }),
      step("write", {
        input: z.object({ angle: z.string() }),
        run: ({ input }) => ({ body: `draft:${input.angle}` }),
        pipe: ({ next }) =>
          next(draft => {
            draft.trace.push("write")
          }),
      }),
      step("qa", {
        input: z.object({ body: z.string() }),
        run: ({ input }) => ({ body: input.body, checked: true }),
        pipe: ({ state, goto, next }) => {
          if (!state.qaPasses) {
            return goto("write", {
              input: { angle: "revision" },
              patch: draft => {
                draft.trace.push("qa:loop")
              },
              note: "needs revision",
            })
          }
          return next(draft => {
            draft.trace.push("qa:pass")
          })
        },
      }),
      step("media", {
        input: z.object({ body: z.string(), checked: z.boolean() }),
        maxAttempts: 3,
        run: ({ input, attempt }) => ({ imageUrl: `img://${input.body}#${attempt}` }),
        pipe: ({ state, attempt, signalName, signalData, retry, waitFor, fail, next }) => {
          if (state.failMedia) {
            return fail("media generation rejected", {
              code: "media_failed",
              patch: draft => {
                draft.trace.push("media:fail")
              },
            })
          }
          if (signalName === undefined && attempt <= state.retriesBeforePass) {
            return retry({
              patch: draft => {
                draft.trace.push(`media:retry:${attempt}`)
              },
              note: "blurry image",
            })
          }
          if (state.requireApproval && signalName === undefined) {
            return waitFor("approve_media", {
              patch: draft => {
                draft.trace.push("media:wait")
              },
            })
          }
          if (signalName === "approve_media" && !signalData.approved) {
            return fail("media rejected by editor", { code: "media_rejected" })
          }
          return next(
            draft => {
              draft.trace.push("media:ok")
            },
            { note: "media ready" }
          )
        },
      }),
      step("publish", {
        input: z.object({ imageUrl: z.string() }),
        run: ({ input }) => ({ publishedUrl: `https://news.example/${input.imageUrl}` }),
        pipe: ({ next }) =>
          next(draft => {
            draft.trace.push("publish")
          }),
      }),
    ],
  })
}

describe("stopAfter bounded execution runtime integration", () => {
  it("runs a bounded sub-range, intercepts goto() loops, and separates workflow:stop from workflow:complete hooks", async () => {
    const test = await createTestServer({ workflows: [newsWorkflow()] })
    try {
      // 1. Bounded sub-range: research -> triage, stops before write with status "stopped" and emits workflow:stop (not workflow:complete).
      const subRange = await test.runUntilDone("news", {
        state: { articleId: "art-1" },
        startAt: "research",
        stopAfter: "triage",
      })
      expect(subRange).toMatchObject({
        status: "stopped",
        currentStep: "triage",
        stopAfter: "triage",
        state: { trace: ["research", "triage"] },
        output: { angle: "angle:src:art-1" },
      })
      expect(test.hooksOf("workflow:complete")).toHaveLength(0)
      expect(test.hooksOf("workflow:stop")).toHaveLength(1)
      expect(test.hooksOf("workflow:stop")[0]?.args[0]).toMatchObject({
        runId: subRange.id,
        status: "stopped",
        stopAfter: "triage",
        output: { angle: "angle:src:art-1" },
      })

      // 2. Intercepting goto() on stopAfter: qa normally loops backward to write, but stopAfter: "qa" halts with status "stopped".
      const qaOnly = await test.runUntilDone("news", {
        state: { articleId: "art-2", qaPasses: false },
        startAt: "qa",
        stopAfter: "qa",
        input: { body: "draft:v1" },
      })
      expect(qaOnly).toMatchObject({
        status: "stopped",
        currentStep: "qa",
        stopAfter: "qa",
        state: { trace: ["qa:loop"] },
        output: { body: "draft:v1", checked: true },
      })
      expect((await test.client.listSteps(qaOnly.id)).data.map(s => s.stepId)).toEqual(["qa"])
      const qaHistory = await test.client.listHistory(qaOnly.id)
      expect(qaHistory.data.at(-1)).toMatchObject({
        outcome: "stopped",
        fromStep: "qa",
        toStep: null,
        toStatus: "stopped",
        note: 'Stopped after step "qa" (intercepted goto "write"): needs revision',
      })
      expect(test.hooksOf("workflow:complete")).toHaveLength(0)
      expect(test.hooksOf("workflow:stop")).toHaveLength(2)

      // 3. Natural done() on the stopAfter step finishes with status "completed" and emits workflow:complete.
      const naturalDone = await test.runUntilDone("news", {
        state: { articleId: "art-3", doneNaturally: true },
        startAt: "research",
        stopAfter: "research",
      })
      expect(naturalDone).toMatchObject({
        status: "completed",
        stopAfter: "research",
        state: { trace: ["research:done"] },
      })
      expect(test.hooksOf("workflow:complete")).toHaveLength(1)
      expect(test.hooksOf("workflow:complete")[0]?.args[0]).toMatchObject({
        runId: naturalDone.id,
        status: "completed",
        stopAfter: "research",
      })

      // 4. Final step with stopAfter === finalStep calling next() completes naturally (status "completed", emits workflow:complete).
      const finalStepOnly = await test.runUntilDone("news", {
        state: { articleId: "art-4" },
        startAt: "publish",
        stopAfter: "publish",
        input: { imageUrl: "img://hero" },
      })
      expect(finalStepOnly).toMatchObject({
        status: "completed",
        stopAfter: "publish",
        state: { trace: ["publish"] },
        output: { publishedUrl: "https://news.example/img://hero" },
      })
      expect(test.hooksOf("workflow:complete")).toHaveLength(2)
      expect(test.hooksOf("workflow:stop")).toHaveLength(2)

      // Workflow summary counts "stopped" separately from "completed".
      expect((await test.client.getWorkflowSummary("news")).status).toMatchObject({
        completed: 2,
        stopped: 2,
      })
    } finally {
      await test.stop()
    }
  })

  it("preserves in-step retry(), waitFor(), fail(), and per-workflow overlap: 'reject' locking on stopAfter runs", async () => {
    const test = await createTestServer({ workflows: [newsWorkflow()] })
    try {
      // 1. In-step retry() + waitFor() both execute on the stopAfter step before next() is intercepted.
      const waiting = await test.runUntilWaiting("news", {
        state: { articleId: "art-lock", retriesBeforePass: 1, requireApproval: true },
        startAt: "media",
        stopAfter: "media",
        input: { body: "story", checked: true },
      })
      expect(waiting).toMatchObject({
        status: "waiting",
        currentStep: "media",
        stopAfter: "media",
        state: { trace: ["media:retry:1", "media:wait"] },
      })

      // 2. While the bounded stopAfter run is active, a full run for the same articleId is rejected by overlap: "reject".
      await expect(test.client.trigger("news", { state: { articleId: "art-lock" } })).rejects.toSatisfy(
        (error: unknown) => error instanceof PipeError && error.code === "external_key_conflict" && error.status === 409
      )

      // Waking the parked wait resumes media.pipe(), which returns next() -> intercepted with status "stopped".
      await test.signal(waiting.id, "approve_media", { approved: true })
      const stopped = await test.waitForEnd(waiting.id)
      expect(stopped).toMatchObject({
        status: "stopped",
        currentStep: "media",
        stopAfter: "media",
        state: { trace: ["media:retry:1", "media:wait", "media:ok"] },
        output: { imageUrl: "img://story#2" },
      })
      expect(
        (await test.client.listSteps(waiting.id)).data.map(s => [s.stepId, s.attempt, s.waitEpoch, s.directive])
      ).toEqual([
        ["media", 1, 0, "retry"],
        ["media", 2, 0, "wait"],
        ["media", 1, 1, "next"],
      ])

      // Stopped runs are final and cannot be retried.
      await expect(test.retry(stopped.id)).rejects.toSatisfy(
        (error: unknown) => error instanceof PipeError && error.code === "run_not_retryable" && error.status === 409
      )

      // 3. Once the bounded run stops, the overlap lock is released and a subsequent run for art-lock is admitted.
      const failed = await test.runUntilDone("news", {
        state: { articleId: "art-lock", failMedia: true },
        startAt: "media",
        stopAfter: "media",
        input: { body: "story", checked: true },
      })
      expect(failed).toMatchObject({
        status: "failed",
        currentStep: "media",
        stopAfter: "media",
        error: { code: "media_failed", stepId: "media" },
      })

      // 4. Retrying without stopAfter inherits "media" (status "stopped"); retrying with stopAfter: null runs publish (status "completed").
      const retriedBounded = await test.retry(failed.id, { patch: { failMedia: false } })
      const retriedBoundedDone = await test.waitForEnd(retriedBounded.id)
      expect(retriedBoundedDone).toMatchObject({
        status: "stopped",
        currentStep: "media",
        stopAfter: "media",
        state: { trace: ["media:fail", "media:ok"] },
      })

      const retriedFull = await test.retry(failed.id, { patch: { failMedia: false }, stopAfter: null })
      const retriedFullDone = await test.waitForEnd(retriedFull.id)
      expect(retriedFullDone).toMatchObject({
        status: "completed",
        currentStep: "publish",
        stopAfter: null,
        state: { trace: ["media:fail", "media:ok", "publish"] },
      })
    } finally {
      await test.stop()
    }
  })

  it("permits backward stopAfter when workflow.graph declares a reachable backward onExhausted edge", async () => {
    const loopWf = defineWorkflow({
      id: "exhausted-loop",
      state: z.object({ visited: z.array(z.string()).default([]) }),
      steps: ({ step }) => [
        step("first", {
          run: () => ({ phase: "first" }),
          pipe: ({ next }) =>
            next(draft => {
              draft.visited.push("first")
            }),
        }),
        step("second", {
          maxAttempts: 1,
          onExhausted: { goto: "first" },
          pipe: ({ retry }) => retry({ note: "escalate to first" }),
        }),
      ],
    })
    const test = await createTestServer({ workflows: [loopWf] })
    try {
      const done = await test.runUntilDone("exhausted-loop", {
        state: {},
        startAt: "second",
        stopAfter: "first",
      })
      expect(done).toMatchObject({
        status: "stopped",
        currentStep: "first",
        stopAfter: "first",
        state: { visited: ["first"] },
        output: { phase: "first" },
      })
    } finally {
      await test.stop()
    }
  })
})
