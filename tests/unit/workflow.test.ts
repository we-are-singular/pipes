import { resolve } from "node:path"
import type { StandardSchemaV1 } from "@standard-schema/spec"
import ts from "typescript"
import { describe, expect, expectTypeOf, it } from "vitest"
import { z } from "zod"
import { MAX_WAIT_TIMEOUT_MS, createStepHelpers } from "../../src/core/directives.js"
import { getErrorMessage } from "../../src/core/errors.js"
import {
  NonRetriableError,
  PipeError,
  PipeServer,
  defineContext,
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

type ContentStateOut = z.infer<typeof ContentState>

/** Plain TypeScript interface (no implicit index signature) verifying `TState extends object`. */
interface TicketInterfaceState {
  readonly ticketId: string
  readonly draft?: string
  readonly approved: boolean
}

const TicketInterfaceSchema: StandardSchemaV1<TicketInterfaceState, TicketInterfaceState> = {
  "~standard": {
    version: 1,
    vendor: "test",
    validate(value) {
      return { value: value as TicketInterfaceState }
    },
  },
}

interface TestCtx {
  readonly review: (draft: string) => Promise<{ verdict: "approve" | "revise"; reason: string }>
}

describe("core/workflow & core/step (v2)", () => {
  it("supports multi-file 0-arg defineStep<TState, TAppCtx>() + defineWorkflow({ steps: [...] }) with full inference", () => {
    const step = defineStep<ContentStateOut, TestCtx>()

    const research = step({
      id: "research",
      label: "Research",
      run: ({ stepId, next }) => {
        expectTypeOf(stepId).toEqualTypeOf<"research">()
        return next({ draft: "Initial notes" })
      },
    })

    const write = step({
      id: "write",
      maxAttempts: 3,
      onExhausted: { waitFor: "editor_help" },
      run: ({ state, next }) =>
        next(draft => {
          draft.draft = `${state.draft ?? ""} — drafted`
        }),
    })

    const review = step({
      id: "review",
      maxVisits: 4,
      onExhausted: { goto: "write" },
      run: async ({ state, ctx, goto }) => {
        if (!state.articleId) return goto("research")
        return ctx.review(state.draft ?? "")
      },
      decide: ({ output, next, goto }) => {
        // Branded directives returned from `run()` are stripped from `decide`'s `output`.
        expectTypeOf(output).toEqualTypeOf<{ verdict: "approve" | "revise"; reason: string }>()
        if (output.verdict === "revise") {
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

    const built = defineWorkflow({
      id: "content-pipeline",
      version: "2",
      state: ContentState,
      maxTransitions: 15,
      steps: [research, write, review],
    })

    expect(built.id).toBe("content-pipeline")
    expectTypeOf(built.id).toEqualTypeOf<"content-pipeline">()
    expect(built.version).toBe("2")
    expect(built.steps).toEqual(["research", "write", "review"])
    expectTypeOf(built.steps).toEqualTypeOf<readonly ["research", "write", "review"]>()

    const graph = built.toGraph()
    expect(graph.steps.map(s => s.id)).toEqual(["research", "write", "review"])
    expect(graph.edges).toEqual([
      { from: "research", to: "write", kind: "next" },
      { from: "write", to: "review", kind: "next" },
      { from: "review", to: "write", kind: "exhausted" },
    ])
  })

  it("supports plain TypeScript interface state types without index-signature errors", () => {
    const step = defineStep<TicketInterfaceState>()
    const intake = step({
      id: "intake",
      run: ({ state, next }) => next({ draft: `Help for ${state.ticketId}` }),
    })
    const finish = step({
      id: "finish",
      run: ({ done }) => done({ approved: true }),
    })

    const wf = defineWorkflow({
      id: "ticket-interface-wf",
      state: TicketInterfaceSchema,
      concurrencyKey: state => `ticket:${state.ticketId}`,
      steps: [intake, finish],
    })

    expect(wf.steps).toEqual(["intake", "finish"])
  })

  it("supports 1-arg defineStep (with state schema or stateless) and inline defineWorkflow({ steps: ({ step }) => [...] })", () => {
    const stepA = defineStep({
      id: "step-a",
      state: ContentState,
      run: ({ state, next }) => next({ draft: `hello:${state.articleId}` }),
    })
    const stepB = defineStep({
      id: "step-b",
      state: ContentState,
      output: z.object({ ok: z.boolean() }),
      run: () => ({ ok: true }),
      decide: ({ output, next }) => next({ approved: output.ok }),
    })
    const ping = defineStep({
      id: "ping",
      run: ({ done }) => done(),
    })

    const arrayWf = defineWorkflow({
      id: "array-wf",
      state: ContentState,
      steps: [stepA, stepB, ping],
    })
    expect(arrayWf.steps).toEqual(["step-a", "step-b", "ping"])
    expect(arrayWf.stepMap["step-a"]).toBeDefined()
    expect(arrayWf.stepMap["step-b"]).toBeDefined()
    expect(arrayWf.stepMap.ping).toBeDefined()

    const inlineWf = defineWorkflow({
      id: "inline-callback-wf",
      state: ContentState,
      steps: ({ step }) => [
        step("draft", {
          run: ({ state, next }) => next({ draft: `Help for ${state.articleId}` }),
        }),
        step("annotate-sync", {
          run: () => draft => {
            draft.notes.push("sync-recipe")
          },
        }),
        step("annotate-async", {
          run: async () => draft => {
            draft.notes.push("async-recipe")
          },
        }),
        step("review", {
          run: ({ state }) => ({ ok: Boolean(state.draft) }),
          decide: ({ output, next, goto }) => (output.ok ? next({ approved: true }) : goto("draft")),
        }),
      ],
    })
    expect(inlineWf.steps).toEqual(["draft", "annotate-sync", "annotate-async", "review"])
    expectTypeOf(inlineWf.steps).toEqualTypeOf<readonly ["draft", "annotate-sync", "annotate-async", "review"]>()

    // Direct steps also contextually type sync/async Immer draft recipes in 0-arg and 1-arg defineStep forms.
    const boundStep = defineStep<ContentStateOut>()
    const boundSyncDraft = boundStep({
      id: "bound-sync-draft",
      run: () => draft => {
        expectTypeOf(draft.notes).toEqualTypeOf<string[]>()
        draft.notes.push("bound-sync")
      },
    })
    const boundAsyncDraft = boundStep({
      id: "bound-async-draft",
      run: async () => draft => {
        expectTypeOf(draft.approved).toEqualTypeOf<boolean>()
        draft.approved = true
      },
    })
    const schemaDirectDraft = defineStep({
      id: "schema-direct-draft",
      state: ContentState,
      run: () => draft => {
        expectTypeOf(draft.articleId).toEqualTypeOf<string>()
        draft.draft = "from-recipe"
      },
    })
    expect([boundSyncDraft.id, boundAsyncDraft.id, schemaDirectDraft.id]).toEqual([
      "bound-sync-draft",
      "bound-async-draft",
      "schema-direct-draft",
    ])
  })

  it("enforces compile-time goto() targets across run, decide, waitFor.onTimeout, and onExhausted in both workflow forms", () => {
    const step = defineStep<ContentStateOut>()
    const okDraft = step({ id: "draft", run: ({ next }) => next() })

    // Dynamic `string` goto cannot be statically narrowed and is permitted at compile time (validated by reducer at runtime).
    const asDynamicString = (value: string): string => value
    const dynamicTarget = asDynamicString("draft")
    const dynamicStep = step({ id: "dyn", run: ({ goto }) => goto(dynamicTarget) })
    const dynamicWf = defineWorkflow({ id: "dyn-wf", state: ContentState, steps: [okDraft, dynamicStep] })
    expect(dynamicWf.steps).toEqual(["draft", "dyn"])

    const checkCompileErrors = () => {
      const badRunGoto = step({ id: "bad-run", run: ({ goto }) => goto("missing-run") })
      // @ts-expect-error unknown literal goto target in step.run()
      defineWorkflow({
        id: "err-1",
        state: ContentState,
        steps: [okDraft, badRunGoto],
      })

      const badDecideGoto = step({
        id: "bad-decide",
        run: () => ({ ok: false }),
        decide: ({ output, next, goto }) => (output.ok ? next() : goto("missing-decide")),
      })
      // @ts-expect-error unknown literal goto target in step.decide()
      defineWorkflow({
        id: "err-2",
        state: ContentState,
        steps: [okDraft, badDecideGoto],
      })

      const badWaitGoto = step({
        id: "bad-wait",
        run: ({ waitFor }) => waitFor("sig", { onTimeout: { goto: "missing-wait" } }),
      })
      // @ts-expect-error unknown literal goto target in waitFor onTimeout.goto
      defineWorkflow({
        id: "err-3",
        state: ContentState,
        steps: [okDraft, badWaitGoto],
      })

      const badExhaustedStep = step({
        id: "bad-exhausted",
        onExhausted: { goto: "missing-exhausted" },
        run: ({ next }) => next(),
      })
      // @ts-expect-error unknown literal goto target in step.onExhausted.goto
      defineWorkflow({
        id: "err-4",
        state: ContentState,
        steps: [okDraft, badExhaustedStep],
      })

      // @ts-expect-error unknown literal goto target in defaults.onExhausted.goto
      defineWorkflow({
        id: "err-5",
        state: ContentState,
        defaults: { onExhausted: { goto: "missing-default" } },
        steps: [okDraft],
      })

      // @ts-expect-error unknown literal goto target in inline callback step.run()
      defineWorkflow({
        id: "err-6",
        state: ContentState,
        steps: ({ step: s }) => [
          s("draft", { run: ({ next }) => next() }),
          s("review", { run: ({ goto }) => goto("typo-inline") }),
        ],
      })

      // @ts-expect-error unknown literal goto target in inline callback waitFor onTimeout.goto
      defineWorkflow({
        id: "err-7",
        state: ContentState,
        steps: ({ step: s }) => [
          s("draft", {
            run: ({ waitFor }) => waitFor("approval", { onTimeout: { goto: "typo-wait-inline" } }),
          }),
        ],
      })

      // @ts-expect-error unknown literal goto target in inline callback step.decide()
      defineWorkflow({
        id: "err-8",
        state: ContentState,
        steps: ({ step: s }) => [
          s("draft", { run: ({ next }) => next() }),
          s("review", {
            run: () => ({ ok: false }),
            decide: ({ output, next, goto }) => (output.ok ? next() : goto("typo-decide-inline")),
          }),
        ],
      })

      // @ts-expect-error unknown literal goto target in inline callback step.onExhausted.goto
      defineWorkflow({
        id: "err-9",
        state: ContentState,
        steps: ({ step: s }) => [
          s("draft", {
            onExhausted: { goto: "typo-exhausted-inline" },
            run: ({ next }) => next(),
          }),
        ],
      })

      // @ts-expect-error unknown literal goto target in inline callback defaults.onExhausted.goto
      defineWorkflow({
        id: "err-10",
        state: ContentState,
        defaults: { onExhausted: { goto: "typo-default-inline" } },
        steps: ({ step: s }) => [s("draft", { run: ({ next }) => next() })],
      })

      // @ts-expect-error empty steps array is rejected at compile time
      defineWorkflow({
        id: "err-empty-array",
        state: ContentState,
        steps: [],
      })

      // @ts-expect-error empty inline steps callback is rejected at compile time
      defineWorkflow({
        id: "err-empty-inline",
        state: ContentState,
        steps: () => [],
      })

      // @ts-expect-error array root state is rejected at compile time
      defineWorkflow({
        id: "err-array-state",
        state: z.array(z.string()),
        steps: ({ step: s }) => [s("only", { run: () => {} })],
      })

      // @ts-expect-error unknown property in direct step partial state patch
      step({
        id: "bad-patch",
        run: () => ({ unknownPatchField: 123 }),
      })
    }
    expect(checkCompileErrors).toBeTypeOf("function")
  })

  it("accepts separately declared step arrays and emits clean single diagnostics for invalid goto, empty steps, and array root states", () => {
    const step = defineStep<ContentStateOut>()
    const a = step({ id: "a", run: ({ next }) => next({ draft: "a" }) })
    const b = step({ id: "b", run: ({ goto, done, state }) => (state.draft ? done() : goto("a")) })
    const steps = [a, b]
    const fromArray = defineWorkflow({ id: "separate-steps", state: ContentState, steps })
    expect(fromArray.steps).toEqual(["a", "b"])
    expectTypeOf(fromArray.steps).toEqualTypeOf<readonly ("a" | "b")[]>()

    const indexPath = resolve(import.meta.dirname, "../../src/index.ts")
    const virtualTestPath = resolve(import.meta.dirname, "./__virtual_workflow_diagnostics__.ts")

    const virtualSource = `
      import { z } from "zod"
      import { defineStep, defineWorkflow } from "../../src/index.js"

      const State = z.object({ ok: z.boolean().default(false) })
      const step = defineStep<z.infer<typeof State>>()
      const validSibling = step({ id: "valid-sibling", run: ({ next }) => next({ ok: true }) })
      const brokenStep = step({ id: "broken-step", run: ({ goto }) => goto("typo") })

      export const badGoto = defineWorkflow({
        id: "bad-goto",
        state: State,
        steps: [validSibling, brokenStep],
      })

      export const emptySteps = defineWorkflow({
        id: "empty-steps",
        state: State,
        steps: [],
      })

      export const arrayState = defineWorkflow({
        id: "array-state",
        state: z.array(z.string()),
        steps: ({ step: s }) => [s("only", { run: () => {} })],
      })
    `

    const parsedConfig = ts.readConfigFile(resolve(import.meta.dirname, "../../tsconfig.json"), ts.sys.readFile)
    const compilerOptions = ts.parseJsonConfigFileContent(
      parsedConfig.config,
      ts.sys,
      resolve(import.meta.dirname, "../..")
    ).options

    const defaultHost = ts.createCompilerHost(compilerOptions)
    const customHost: ts.CompilerHost = {
      ...defaultHost,
      fileExists: fileName => (resolve(fileName) === virtualTestPath ? true : defaultHost.fileExists(fileName)),
      readFile: fileName => (resolve(fileName) === virtualTestPath ? virtualSource : defaultHost.readFile(fileName)),
      getSourceFile: (fileName, languageVersion, onError, shouldCreateNewSourceFile) => {
        if (resolve(fileName) === virtualTestPath) {
          return ts.createSourceFile(fileName, virtualSource, languageVersion)
        }
        return defaultHost.getSourceFile(fileName, languageVersion, onError, shouldCreateNewSourceFile)
      },
    }

    const program = ts.createProgram([indexPath, virtualTestPath], compilerOptions, customHost)
    const diagnostics = ts.getPreEmitDiagnostics(program, program.getSourceFile(virtualTestPath))
    const formatted = diagnostics.map(d => ts.flattenDiagnosticMessageText(d.messageText, "\n"))

    expect(formatted).toHaveLength(3)
    expect(formatted[0]).toContain("Property '\"Unknown goto() target step(s): typo\"' is missing")
    expect(formatted[0]).not.toContain("Types of property 'steps' are incompatible")
    expect(formatted[0]).not.toContain("is not assignable to type '\"Unknown goto()")
    expect(formatted[1]).toContain("Property '\"Workflow must declare at least one step\"' is missing")
    expect(formatted[2]).toContain("Property '\"Workflow state must be a plain JSON object, not an array\"' is missing")
  })

  it("rejects invalid workflow and step definitions synchronously with PipeError(definition_error)", () => {
    const okStep = defineStep({ id: "a", state: ContentState, run: () => {} })

    expect(() => defineWorkflow({ id: "bad id!", state: ContentState, steps: [okStep] })).toThrow(PipeError)
    expect(() => defineWorkflow({ id: "dup", state: ContentState, steps: [okStep, okStep] })).toThrow(PipeError)
    expect(() =>
      defineWorkflow({
        id: "empty-ver",
        version: "   ",
        state: ContentState,
        steps: [okStep],
      })
    ).toThrow(PipeError)
    expect(() =>
      defineWorkflow({
        id: "empty-steps",
        state: ContentState,
        steps: [] as unknown as [typeof okStep],
      })
    ).toThrow(PipeError)

    expect(() => defineStep({ id: "bad step!", run: () => {} })).toThrow(PipeError)
    expect(() => defineStep({ id: "a", maxAttempts: 0, run: () => {} })).toThrow(PipeError)
    expect(() => defineStep({ id: "a", maxVisits: 0, run: () => {} })).toThrow(PipeError)
    expect(() => defineStep({ id: "a", timeoutMs: -1, run: () => {} })).toThrow(PipeError)
    expect(() => defineStep({ id: "a", retryPolicy: { maximumAttempts: 0 }, run: () => {} })).toThrow(PipeError)
    expect(() =>
      defineStep({ id: "a", retryPolicy: { maximumAttempts: 2, initialIntervalMs: 0 }, run: () => {} })
    ).toThrow(PipeError)
    expect(() =>
      defineStep({ id: "a", retryPolicy: { maximumAttempts: 2, backoffCoefficient: -1 }, run: () => {} })
    ).toThrow(PipeError)
    expect(() =>
      defineStep({
        id: "a",
        retryPolicy: { maximumAttempts: 2, maximumIntervalMs: Number.POSITIVE_INFINITY },
        run: () => {},
      })
    ).toThrow(PipeError)
    expect(() => defineStep({ id: "a", onExhausted: { waitFor: "   " }, run: () => {} })).toThrow(PipeError)

    const dynamicMissing = ["miss", "ing"].join("")
    const unknownExhausted = defineStep({
      id: "a",
      state: ContentState,
      onExhausted: { goto: dynamicMissing },
      run: () => {},
    })
    expect(() => defineWorkflow({ id: "bad-exhaust", state: ContentState, steps: [unknownExhausted] })).toThrow(
      PipeError
    )
    expect(() =>
      defineWorkflow({
        id: "bad-default-exhaust",
        state: ContentState,
        defaults: { onExhausted: { goto: dynamicMissing } },
        steps: [okStep],
      })
    ).toThrow(PipeError)

    expect(() =>
      defineWorkflow({
        id: "bad-sig",
        state: ContentState,
        steps: [okStep],
        signals: { "  ": z.string() },
      })
    ).toThrow(PipeError)
    expect(() =>
      defineWorkflow({
        id: "padded-sig",
        state: ContentState,
        steps: [okStep],
        signals: { " approval ": z.string() },
      })
    ).toThrow(PipeError)
    expect(() => defineStep({ id: "a", signals: { "": z.string() }, run: () => {} })).toThrow(PipeError)
    expect(() => defineStep({ id: "a", signals: { " approval": z.string() }, run: () => {} })).toThrow(PipeError)
  })

  it("trims onExhausted.waitFor signal names at workflow and step definition time", () => {
    const wf = defineWorkflow({
      id: "trimmed-exhausted",
      state: ContentState,
      defaults: { onExhausted: { waitFor: "  default_help  " } },
      steps: ({ step }) => [
        step("a", { onExhausted: { waitFor: " step_help " }, run: () => {} }),
        step("b", { run: () => {} }),
      ],
    })
    expect(wf.defaults.onExhausted).toEqual({ waitFor: "default_help" })
    expect(wf.stepMap.a.onExhausted).toEqual({ waitFor: "step_help" })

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

  it("carries declarative signal schemas on workflows and steps", () => {
    const Approval = z.object({ ok: z.boolean() })
    const Override = z.object({ note: z.string() })
    const built = defineWorkflow({
      id: "signaled",
      state: ContentState,
      signals: { approval: Approval },
      steps: ({ step }) => [
        step("a", { signals: { approval: Override }, run: () => {} }),
        step("b", { run: () => {} }),
      ],
    })

    expect(built.signals?.approval).toBe(Approval)
    expect(built.stepMap.a.signals?.approval).toBe(Override)
    expect(built.stepMap.b.signals).toBeUndefined()
  })

  it("distinguishes branded directives from lookalike plain objects and validates helper bounds", () => {
    const helpers = createStepHelpers<ContentStateOut, "a" | "b">()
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

  it("requires matching ctx on PipeServer when workflows declare non-empty TAppCtx while keeping ctx optional for context-free workflows", () => {
    const plainWf = defineWorkflow({
      id: "plain",
      state: ContentState,
      steps: ({ step }) => [step("only", { run: () => {} })],
    })
    const plainServer = new PipeServer({ workflows: [plainWf] })
    expect(plainServer).toBeDefined()

    const typedStep = defineStep<ContentStateOut, TestCtx>()
    const typedWf = defineWorkflow({
      id: "typed",
      state: ContentState,
      steps: [
        typedStep({
          id: "only",
          run: async ({ ctx }) => {
            await ctx.review("hi")
          },
        }),
      ],
    })

    const typedServer = new PipeServer({
      workflows: [typedWf, plainWf],
      ctx: defineContext(() => ({ review: async () => ({ verdict: "approve" as const, reason: "ok" }) })),
    })
    expect(typedServer).toBeDefined()

    const verifyCtxTypeChecks = () => {
      // @ts-expect-error ctx is required when workflow demands TestCtx
      const missingCtx = new PipeServer({ workflows: [typedWf] })

      const wrongCtx = new PipeServer({
        workflows: [typedWf],
        // @ts-expect-error ctx missing required `review` method of TestCtx
        ctx: defineContext({ unrelated: true }),
      })
      return [missingCtx, wrongCtx]
    }
    expect(verifyCtxTypeChecks).toBeTypeOf("function")
  })
})
