import { describe, expect, it } from "vitest"
import { z } from "zod"
import { createStepHelpers } from "../../src/core/directives.js"
import {
  PipeError,
  createPipes,
  definePipeWorkflowSpec,
  defineStep,
  defineWorkflow,
  isPipeDirective,
} from "../../src/index.js"

const NewsState = z.object({
  articleId: z.string(),
  draft: z.string().optional(),
  approved: z.boolean().default(false),
  notes: z.array(z.string()).default([]),
})

interface TestCtx {
  readonly review: (draft: string) => Promise<{ verdict: "approve" | "revise"; reason: string }>
}

describe("core/workflow & core/step", () => {
  it("supports createPipes<TAppCtx>() -> workflow.step() -> workflow.build() with full inference", () => {
    const pipes = createPipes<TestCtx>()
    const newsroom = pipes.workflow({
      id: "newsroom",
      version: "2",
      state: NewsState,
      steps: ["research", "write", "review"] as const,
      maxTransitions: 15,
    })

    const research = newsroom.step("research", {
      label: "Research",
      run: ({ next }) => next({ draft: "Initial notes" }),
    })

    const write = newsroom.step("write", {
      maxAttempts: 3,
      onExhausted: { waitFor: "editor_help" },
      run: ({ state, next }) =>
        next(draft => {
          draft.draft = `${state.draft ?? ""} — drafted`
        }),
    })

    const review = newsroom.step("review", {
      maxVisits: 4,
      onExhausted: { goto: "write" },
      run: async ({ state, ctx }) => ctx.review(state.draft ?? ""),
      decide: ({ output, next, goto }) => {
        const verdict: "approve" | "revise" = output.verdict
        if (verdict === "revise") {
          return goto("write", {
            note: output.reason,
            patch: draft => {
              draft.notes.push(output.reason)
            },
          })
        }
        return next({ approved: true })
      },
    })

    const built = newsroom.build([research, write, review])
    expect(built.id).toBe("newsroom")
    expect(built.version).toBe("2")
    expect(built.steps).toEqual(["research", "write", "review"])

    const graph = built.toGraph()
    expect(graph.steps.map(s => s.id)).toEqual(["research", "write", "review"])
    expect(graph.edges).toEqual([
      { from: "research", to: "write", kind: "next" },
      { from: "write", to: "review", kind: "next" },
      { from: "review", to: "write", kind: "exhausted" },
    ])
  })

  it("supports inline defineStep + defineWorkflow for both root and createPipes()", () => {
    const stepA = defineStep({
      id: "step-a",
      state: NewsState,
      run: ({ next }) => next({ draft: "hello" }),
    })
    const stepB = defineStep({
      id: "step-b",
      state: NewsState,
      output: z.object({ ok: z.boolean() }),
      run: () => ({ ok: true }),
      decide: ({ output, done }) => done({ approved: output.ok }),
    })

    const wf = defineWorkflow({ id: "inline-wf", state: NewsState, steps: [stepA, stepB] })
    expect(wf.steps).toEqual(["step-a", "step-b"])
    expect(wf.stepMap["step-a"]).toBeDefined()
    expect(wf.stepMap["step-b"]).toBeDefined()

    const pipes = createPipes<TestCtx>()
    const ctxStep = pipes.defineStep({
      id: "ctx-step",
      state: NewsState,
      run: async ({ state, ctx }) => ctx.review(state.draft ?? ""),
      decide: ({ output, done }) => done({ approved: output.verdict === "approve" }),
    })
    const ctxWf = pipes.defineWorkflow({ id: "ctx-wf", state: NewsState, steps: [ctxStep] })
    expect(ctxWf.steps).toEqual(["ctx-step"])
  })

  it("rejects invalid workflow and step definitions synchronously with PipeError(definition_error)", () => {
    expect(() => definePipeWorkflowSpec({ id: "bad id!", state: NewsState, steps: ["a"] as const })).toThrow(PipeError)
    expect(() => definePipeWorkflowSpec({ id: "dup", state: NewsState, steps: ["a", "a"] as const })).toThrow(PipeError)

    const spec = definePipeWorkflowSpec({ id: "ok", state: NewsState, steps: ["a", "b"] as const })
    expect(() => spec.step("a", { maxAttempts: 0, run: () => {} })).toThrow(PipeError)
    expect(() => spec.step("a", { timeoutMs: -1, run: () => {} })).toThrow(PipeError)
    expect(() => spec.step("a", { retryPolicy: { maximumAttempts: 0 }, run: () => {} })).toThrow(PipeError)
    expect(() => spec.step("a", { onExhausted: { goto: "missing" as "a" }, run: () => {} })).toThrow(PipeError)
    expect(() => spec.step("a", { onExhausted: { waitFor: "   " }, run: () => {} })).toThrow(PipeError)

    const stepA = spec.step("a", { run: () => {} })
    expect(() => (spec.build as (steps: readonly unknown[]) => unknown)([stepA])).toThrow(PipeError)
  })

  it("distinguishes branded directives from lookalike plain objects and validates helper bounds", () => {
    const helpers = createStepHelpers<z.infer<typeof NewsState>, "a" | "b">()
    expect(isPipeDirective(helpers.next())).toBe(true)
    expect(isPipeDirective(helpers.done())).toBe(true)
    expect(isPipeDirective(helpers.goto("b"))).toBe(true)
    expect(isPipeDirective(helpers.retry())).toBe(true)
    expect(isPipeDirective(helpers.waitFor("editor"))).toBe(true)
    expect(isPipeDirective(helpers.sleep(1000))).toBe(true)

    expect(() => helpers.retry({ delayMs: -1 })).toThrow(RangeError)
    expect(() => helpers.waitFor("  ")).toThrow(RangeError)
    expect(() => helpers.waitFor("editor", { timeoutMs: 0 })).toThrow(RangeError)
    expect(() => helpers.sleep(-5)).toThrow(RangeError)

    // Plain user objects with a `kind` field must never collide with directives.
    expect(isPipeDirective({ kind: "next", patch: {} })).toBe(false)
    expect(isPipeDirective(null)).toBe(false)
    expect(isPipeDirective("next")).toBe(false)
  })
})
