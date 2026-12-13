import { describe, expect, it } from "vitest"
import { z } from "zod"
import { MAX_WAIT_TIMEOUT_MS, createStepHelpers } from "../../src/core/directives.js"
import { getErrorMessage } from "../../src/core/errors.js"
import {
  NonRetriableError,
  PipeError,
  createPipes,
  definePipeWorkflowSpec,
  defineStep,
  defineWorkflow,
  isNonRetriableError,
  isPipeDirective,
} from "../../src/index.js"

const ContentState = z.object({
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
    const contentPipeline = pipes.workflow({
      id: "content-pipeline",
      version: "2",
      state: ContentState,
      steps: ["research", "write", "review"] as const,
      maxTransitions: 15,
    })

    const research = contentPipeline.step("research", {
      label: "Research",
      run: ({ next }) => next({ draft: "Initial notes" }),
    })

    const write = contentPipeline.step("write", {
      maxAttempts: 3,
      onExhausted: { waitFor: "editor_help" },
      run: ({ state, next }) =>
        next(draft => {
          draft.draft = `${state.draft ?? ""} — drafted`
        }),
    })

    const review = contentPipeline.step("review", {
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

    const built = contentPipeline.build([research, write, review])
    expect(built.id).toBe("content-pipeline")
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
      state: ContentState,
      run: ({ next }) => next({ draft: "hello" }),
    })
    const stepB = defineStep({
      id: "step-b",
      state: ContentState,
      output: z.object({ ok: z.boolean() }),
      run: () => ({ ok: true }),
      decide: ({ output, done }) => done({ approved: output.ok }),
    })

    const wf = defineWorkflow({ id: "inline-wf", state: ContentState, steps: [stepA, stepB] })
    expect(wf.steps).toEqual(["step-a", "step-b"])
    expect(wf.stepMap["step-a"]).toBeDefined()
    expect(wf.stepMap["step-b"]).toBeDefined()

    const pipes = createPipes<TestCtx>()
    const ctxStep = pipes.defineStep({
      id: "ctx-step",
      state: ContentState,
      run: async ({ state, ctx }) => ctx.review(state.draft ?? ""),
      decide: ({ output, done }) => done({ approved: output.verdict === "approve" }),
    })
    const ctxWf = pipes.defineWorkflow({ id: "ctx-wf", state: ContentState, steps: [ctxStep] })
    expect(ctxWf.steps).toEqual(["ctx-step"])
  })

  it("rejects invalid workflow and step definitions synchronously with PipeError(definition_error)", () => {
    expect(() => definePipeWorkflowSpec({ id: "bad id!", state: ContentState, steps: ["a"] as const })).toThrow(
      PipeError
    )
    expect(() => definePipeWorkflowSpec({ id: "dup", state: ContentState, steps: ["a", "a"] as const })).toThrow(
      PipeError
    )

    const spec = definePipeWorkflowSpec({ id: "ok", state: ContentState, steps: ["a", "b"] as const })
    expect(() => spec.step("a", { maxAttempts: 0, run: () => {} })).toThrow(PipeError)
    expect(() => spec.step("a", { timeoutMs: -1, run: () => {} })).toThrow(PipeError)
    expect(() => spec.step("a", { retryPolicy: { maximumAttempts: 0 }, run: () => {} })).toThrow(PipeError)
    expect(() => spec.step("a", { retryPolicy: { maximumAttempts: 2, initialIntervalMs: 0 }, run: () => {} })).toThrow(
      PipeError
    )
    expect(() =>
      spec.step("a", { retryPolicy: { maximumAttempts: 2, backoffCoefficient: -1 }, run: () => {} })
    ).toThrow(PipeError)
    expect(() =>
      spec.step("a", {
        retryPolicy: { maximumAttempts: 2, maximumIntervalMs: Number.POSITIVE_INFINITY },
        run: () => {},
      })
    ).toThrow(PipeError)
    expect(() => spec.step("a", { onExhausted: { goto: "missing" as "a" }, run: () => {} })).toThrow(PipeError)
    expect(() => spec.step("a", { onExhausted: { waitFor: "   " }, run: () => {} })).toThrow(PipeError)

    const stepA = spec.step("a", { run: () => {} })
    expect(() => (spec.build as (steps: readonly unknown[]) => unknown)([stepA])).toThrow(PipeError)
    expect(() =>
      definePipeWorkflowSpec({
        id: "bad-sig",
        state: ContentState,
        steps: ["a"] as const,
        signals: { "  ": z.string() },
      })
    ).toThrow(PipeError)
    expect(() =>
      definePipeWorkflowSpec({
        id: "padded-sig",
        state: ContentState,
        steps: ["a"] as const,
        signals: { " approval ": z.string() },
      })
    ).toThrow(PipeError)
    expect(() => spec.step("a", { signals: { "": z.string() }, run: () => {} })).toThrow(PipeError)
    expect(() => spec.step("a", { signals: { " approval": z.string() }, run: () => {} })).toThrow(PipeError)
  })

  it("trims onExhausted.waitFor signal names at workflow and step definition time", () => {
    const spec = definePipeWorkflowSpec({
      id: "trimmed-exhausted",
      state: ContentState,
      steps: ["a", "b"] as const,
      defaults: { onExhausted: { waitFor: "  default_help  " } },
    })
    expect(spec.defaults.onExhausted).toEqual({ waitFor: "default_help" })

    const stepA = spec.step("a", { onExhausted: { waitFor: " step_help " }, run: () => {} })
    const stepB = spec.step("b", { run: () => {} })
    const built = spec.build([stepA, stepB])
    expect(built.stepMap.a.onExhausted).toEqual({ waitFor: "step_help" })

    const standalone = defineStep({
      id: "standalone",
      state: ContentState,
      onExhausted: { waitFor: "\tstandalone_help\n" },
      run: () => {},
    })
    expect(standalone.onExhausted).toEqual({ waitFor: "standalone_help" })
    const inlineWf = defineWorkflow({ id: "inline-trimmed", state: ContentState, steps: [standalone] })
    expect(inlineWf.stepMap.standalone.onExhausted).toEqual({ waitFor: "standalone_help" })
  })

  it("carries declarative signal schemas on workflow specs and steps", () => {
    const Approval = z.object({ ok: z.boolean() })
    const Override = z.object({ note: z.string() })
    const spec = definePipeWorkflowSpec({
      id: "signaled",
      state: ContentState,
      steps: ["a", "b"] as const,
      signals: { approval: Approval },
    })
    const stepA = spec.step("a", { signals: { approval: Override }, run: () => {} })
    const stepB = spec.step("b", { run: () => {} })
    const built = spec.build([stepA, stepB])

    expect(spec.signals?.approval).toBe(Approval)
    expect(built.signals?.approval).toBe(Approval)
    expect(built.stepMap.a.signals?.approval).toBe(Override)
    expect(built.stepMap.b.signals).toBeUndefined()
  })

  it("distinguishes branded directives from lookalike plain objects and validates helper bounds", () => {
    const helpers = createStepHelpers<z.infer<typeof ContentState>, "a" | "b">()
    expect(isPipeDirective(helpers.next())).toBe(true)
    expect(isPipeDirective(helpers.done())).toBe(true)
    expect(isPipeDirective(helpers.goto("b"))).toBe(true)
    expect(isPipeDirective(helpers.retry())).toBe(true)
    expect(isPipeDirective(helpers.waitFor("editor"))).toBe(true)
    expect(isPipeDirective(helpers.sleep(1000))).toBe(true)

    for (const invalidCall of [
      () => helpers.retry({ delayMs: -1 }),
      () => helpers.waitFor("  "),
      () => helpers.waitFor("editor", { timeoutMs: 0 }),
      () => helpers.waitFor("editor", { timeoutMs: MAX_WAIT_TIMEOUT_MS + 1 }),
      () => helpers.sleep(-5),
    ]) {
      try {
        invalidCall()
        expect.unreachable("expected directive helper to throw NonRetriableError")
      } catch (error) {
        expect(error).toBeInstanceOf(NonRetriableError)
        expect(isNonRetriableError(error)).toBe(true)
        expect((error as NonRetriableError).code).toBe("invalid_directive")
      }
    }

    // Plain user objects with a `kind` field must never collide with directives.
    expect(isPipeDirective({ kind: "next", patch: {} })).toBe(false)
    expect(isPipeDirective(null)).toBe(false)
    expect(isPipeDirective("next")).toBe(false)
  })

  it("formats non-JSON thrown values safely in getErrorMessage", () => {
    expect(getErrorMessage(undefined)).toBe("undefined")
    expect(getErrorMessage(Symbol("boom"))).toBe("Symbol(boom)")
    expect(getErrorMessage(() => {})).toContain("=>")
    expect(getErrorMessage(42n)).toBe("42")
    expect(getErrorMessage({ status: 503 })).toBe('{"status":503}')
    expect(getErrorMessage(new Error("failed"))).toBe("failed")
    expect(getErrorMessage("raw message")).toBe("raw message")
  })

  it("requires ctx on createPipes<TAppCtx>().PipeServer while keeping it optional for context-free builders", () => {
    const plain = createPipes()
    const plainSpec = plain.workflow({ id: "plain", state: ContentState, steps: ["only"] as const })
    const plainWf = plainSpec.build([plainSpec.step("only", { run: () => {} })])
    const plainServer = new plain.PipeServer({ workflows: [plainWf] })
    expect(plainServer).toBeDefined()

    const typed = createPipes<TestCtx>()
    const typedSpec = typed.workflow({ id: "typed", state: ContentState, steps: ["only"] as const })
    const typedWf = typedSpec.build([typedSpec.step("only", { run: () => {} })])
    const typedServer = new typed.PipeServer({
      workflows: [typedWf],
      ctx: () => ({ review: async () => ({ verdict: "approve", reason: "ok" }) }),
    })
    expect(typedServer).toBeDefined()

    // Compile-time check: omitting `ctx` on a typed pipes builder must fail type-checking.
    const verifyMissingCtxIsTypeError = (): unknown =>
      // @ts-expect-error ctx is required when TAppCtx is non-empty
      new typed.PipeServer({ workflows: [typedWf] })
    expect(verifyMissingCtxIsTypeError).toBeTypeOf("function")
  })
})
