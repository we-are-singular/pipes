import { resolve } from "node:path"
import type { StandardSchemaV1 } from "@standard-schema/spec"
import ts from "typescript"
import { describe, expect, expectTypeOf, it } from "vitest"
import { z } from "zod"
import { MAX_WAIT_TIMEOUT_MS, createStepHelpers } from "../../src/core/directives.js"
import { getErrorMessage } from "../../src/core/errors.js"
import { isStepReachable } from "../../src/core/workflow.js"
import {
  NonRetriableError,
  PipeError,
  PipeServer,
  defineContext,
  defineStep,
  defineWorkflow,
  isNonRetriableError,
  isPipeDirective,
  type DeepReadonly,
  type InferWorkflowInput,
  type InferWorkflowOutput,
  type WorkflowOverlap,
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

describe("core/workflow & core/step", () => {
  it("supports multi-file 0-arg defineStep<TState, TAppCtx>() + defineWorkflow({ steps: [...] }) with strict run + pipe", () => {
    const step = defineStep<ContentStateOut, TestCtx>()

    const research = step({
      id: "research",
      label: "Research",
      input: z.object({ topic: z.string() }),
      output: z.object({ notes: z.string() }),
      run: ({ stepId, input }) => {
        expectTypeOf(stepId).toEqualTypeOf<"research">()
        expectTypeOf(input).toEqualTypeOf<{ topic: string }>()
        return { notes: `Initial notes on ${input.topic}` }
      },
      pipe: ({ output, next }) => {
        expectTypeOf(output).toEqualTypeOf<{ notes: string }>()
        return next({ draft: output.notes })
      },
    })

    const write = step({
      id: "write",
      maxAttempts: 3,
      onExhausted: { waitFor: "editor_help" },
      input: z.object({ notes: z.string() }),
      run: ({ input, state }) => ({ draftText: `${state.draft ?? input.notes} — drafted` }),
      pipe: ({ output, next }) =>
        next(draft => {
          draft.draft = output.draftText
        }),
    })

    const review = step({
      id: "review",
      maxVisits: 4,
      onExhausted: { goto: "write" },
      run: async ({ state, ctx }) => ctx.review(state.draft ?? ""),
      pipe: ({ output, state, next, goto }) => {
        expectTypeOf(output).toEqualTypeOf<{ verdict: "approve" | "revise"; reason: string }>()
        if (!state.articleId) return goto("research")
        if (output.verdict === "revise") {
          return goto("write", {
            input: { notes: output.reason },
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
      meta: { owner: "editorial" },
      steps: [research, write, review],
    })

    expect(built.id).toBe("content-pipeline")
    expectTypeOf(built.id).toEqualTypeOf<"content-pipeline">()
    expect(built.version).toBe("2")
    expect(built.steps).toEqual(["research", "write", "review"])
    expectTypeOf(built.steps).toEqualTypeOf<readonly ["research", "write", "review"]>()
    expectTypeOf<InferWorkflowInput<typeof built>>().toEqualTypeOf<{ topic: string }>()
    expectTypeOf<InferWorkflowOutput<typeof built>>().toEqualTypeOf<{
      verdict: "approve" | "revise"
      reason: string
    }>()

    const graph = built.toGraph()
    expect(graph.meta).toEqual({ owner: "editorial" })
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
      run: ({ state }) => `Help for ${state.ticketId}`,
      pipe: ({ output, next }) => next({ draft: output }),
    })
    const finish = step({
      id: "finish",
      pipe: ({ done }) => done({ approved: true }),
    })

    const wf = defineWorkflow({
      id: "ticket-interface-wf",
      state: TicketInterfaceSchema,
      key: ({ state }) => `ticket:${state.ticketId}`,
      overlap: "queue",
      steps: [intake, finish],
    })

    expect(wf.steps).toEqual(["intake", "finish"])
    expect(wf.overlap).toBe("queue")
    expect(wf.toGraph().overlap).toBe("queue")
  })

  it("supports 1-arg defineStep (schema or stateless), pipe-only steps, structural state slices, and inline workflows", () => {
    // Structural state slices: workflow state satisfies both SliceA and SliceB
    interface DraftSlice {
      draft?: string
    }
    interface ApprovalSlice {
      approved: boolean
      notes: string[]
    }

    const draftStep = defineStep<DraftSlice>()({
      id: "draft-slice",
      run: () => ({ text: "sliced draft" }),
      pipe: ({ output, next }) =>
        next(draft => {
          draft.draft = output.text
        }),
    })

    const approvalStep = defineStep<ApprovalSlice>()({
      id: "approval-slice",
      input: z.object({ text: z.string() }),
      output: z.object({ ok: z.boolean() }),
      run: ({ input }) => ({ ok: input.text.length > 0 }),
      pipe: ({ output, next }) =>
        next(draft => {
          draft.approved = output.ok
          draft.notes.push("verified")
        }),
    })

    const ping = defineStep({
      id: "ping",
      pipe: ({ done }) => done(),
    })

    const schemaStep = defineStep({
      id: "schema-step",
      state: ContentState,
      run: ({ state }) => ({ summary: state.articleId }),
      pipe: ({ output, next }) => next({ draft: output.summary }),
    })

    const slicedWf = defineWorkflow({
      id: "sliced-wf",
      state: ContentState,
      steps: [draftStep, approvalStep, schemaStep, ping],
    })
    expect(slicedWf.steps).toEqual(["draft-slice", "approval-slice", "schema-step", "ping"])
    expectTypeOf<InferWorkflowOutput<typeof slicedWf>>().toEqualTypeOf<void>()

    const inlineWf = defineWorkflow({
      id: "inline-callback-wf",
      state: ContentState,
      steps: ({ step }) => [
        step("draft", {
          run: ({ state }) => `Help for ${state.articleId}`,
          pipe: ({ output, next }) => next({ draft: output }),
        }),
        step("annotate", {
          pipe: ({ next }) =>
            next(draft => {
              draft.notes.push("from-pipe")
            }),
        }),
        step("review", {
          run: ({ state }) => ({ ok: Boolean(state.draft) }),
          pipe: ({ output, next, goto, done }) => {
            if (!output.ok) return goto("draft")
            if (output.ok) return done({ approved: true })
            return next({ approved: true })
          },
        }),
      ],
    })
    expect(inlineWf.steps).toEqual(["draft", "annotate", "review"])
    expectTypeOf(inlineWf.steps).toEqualTypeOf<readonly ["draft", "annotate", "review"]>()
    expectTypeOf<InferWorkflowOutput<typeof inlineWf>>().toEqualTypeOf<{ ok: boolean }>()
  })

  it("types history.last(step?) and history.all(step?) with ok-discriminated narrowing", () => {
    const step = defineStep<ContentStateOut>()
    const fetchStep = step({
      id: "fetch",
      input: z.object({ url: z.string() }),
      output: z.object({ html: z.string() }),
      run: ({ input }) => ({ html: `<p>${input.url}</p>` }),
    })
    const inspectStep = step({
      id: "inspect",
      run: ({ history }) => {
        const byRef = history.last(fetchStep)
        if (byRef?.ok) {
          expectTypeOf(byRef.input).toEqualTypeOf<{ url: string }>()
          expectTypeOf(byRef.output).toEqualTypeOf<{ html: string }>()
          expectTypeOf(byRef.error).toEqualTypeOf<null>()
        } else if (byRef) {
          expectTypeOf(byRef.output).toEqualTypeOf<undefined>()
        }

        const allByRef = history.all(fetchStep)
        expectTypeOf(allByRef[0]?.input).toEqualTypeOf<{ url: string } | undefined>()

        const byId = history.last("fetch")
        expectTypeOf(byId?.stepId).toEqualTypeOf<string | undefined>()

        const latest = history.last()
        expectTypeOf(latest?.stepId).toEqualTypeOf<string | undefined>()
        return { seen: Boolean(byRef?.ok) }
      },
    })

    const wf = defineWorkflow({ id: "hist-types", state: ContentState, steps: [fetchStep, inspectStep] })
    expect(wf.steps).toEqual(["fetch", "inspect"])
  })

  it("enforces compile-time checks for run-only/pipe-only, read-only run state, slices, linear handoffs, goto targets/inputs, and empty/array guards", () => {
    const step = defineStep<ContentStateOut>()
    const okDraft = step({
      id: "draft",
      input: z.object({ topic: z.string() }),
      output: z.object({ body: z.string() }),
      run: ({ input }) => ({ body: input.topic }),
    })
    const okPublish = step({
      id: "publish",
      input: z.object({ body: z.string() }),
      run: ({ input }) => ({ len: input.body.length }),
    })

    // Dynamic `string` goto cannot be statically narrowed and is permitted at compile time (validated by reducer at runtime).
    const asDynamicString = (value: string): string => value
    const dynamicTarget = asDynamicString("draft")
    const dynamicStep = step({ id: "dyn", pipe: ({ goto }) => goto(dynamicTarget) })
    const dynamicWf = defineWorkflow({ id: "dyn-wf", state: ContentState, steps: [okDraft, okPublish, dynamicStep] })
    expect(dynamicWf.steps).toEqual(["draft", "publish", "dyn"])

    // Skipping linear handoff check when previous step cannot call next() (e.g. only goto/done)
    const noNextStep = step({
      id: "router",
      run: () => ({ wrongShape: 123 }),
      pipe: ({ done }) => done(),
    })
    const nonLinearWf = defineWorkflow({
      id: "non-linear-ok",
      state: ContentState,
      steps: [noNextStep, okPublish],
    })
    expect(nonLinearWf.steps).toEqual(["router", "publish"])

    const checkCompileErrors = () => {
      // 1. Missing both run and pipe rejected at compile time
      // @ts-expect-error step must declare at least run or pipe
      step({ id: "empty-step" })
      // @ts-expect-error 1-arg defineStep must declare at least run or pipe
      defineStep({ id: "empty-standalone", state: ContentState })

      // 2. run() has zero directives and DeepReadonly state
      step({
        id: "no-directives-in-run",
        run: ctx => {
          // @ts-expect-error next does not exist on StepRunContext
          const n = ctx.next
          // @ts-expect-error goto does not exist on StepRunContext
          const g = ctx.goto
          // @ts-expect-error state is deeply readonly in StepRunContext
          ctx.state.approved = true
          // @ts-expect-error nested array on state is readonly in StepRunContext
          ctx.state.notes.push("nope")
          return [n, g]
        },
      })

      // 3. Slice draft recipe cannot return a whole replacement state
      const sliceStep = defineStep<{ draft?: string }>()
      sliceStep({
        id: "bad-slice-return",
        pipe: ({ next }) =>
          next(
            // @ts-expect-error draft recipe must return void, not a replacement object
            () => ({ draft: "clobber" })
          ),
      })

      // 4. Incompatible state slice rejected by defineWorkflow
      const needsMissingField = defineStep<{ nonexistentRequiredField: number }>()({
        id: "bad-slice-step",
        run: ({ state }) => state.nonexistentRequiredField,
      })
      // @ts-expect-error workflow state does not satisfy needsMissingField slice
      defineWorkflow({
        id: "err-slice",
        state: ContentState,
        steps: [needsMissingField],
      })

      // 5. Linear A.output -> B.input mismatch rejected by defineWorkflow
      const producesNumber = step({ id: "num", run: () => ({ count: 1 }) })
      const expectsString = step({ id: "str", input: z.object({ label: z.string() }), run: ({ input }) => input.label })
      // @ts-expect-error incompatible linear handoff num.output -> str.input
      defineWorkflow({
        id: "err-linear",
        state: ContentState,
        steps: [producesNumber, expectsString],
      })

      // 6. Unknown goto targets across pipe, waitFor.onTimeout, and onExhausted
      const badPipeGoto = step({ id: "bad-pipe", pipe: ({ goto }) => goto("missing-pipe") })
      // @ts-expect-error unknown literal goto target in step.pipe()
      defineWorkflow({ id: "err-goto-1", state: ContentState, steps: [okDraft, badPipeGoto] })

      const badWaitGoto = step({
        id: "bad-wait",
        pipe: ({ waitFor }) => waitFor("sig", { onTimeout: { goto: "missing-wait" } }),
      })
      // @ts-expect-error unknown literal goto target in waitFor onTimeout.goto
      defineWorkflow({ id: "err-goto-2", state: ContentState, steps: [okDraft, badWaitGoto] })

      const badExhaustedStep = step({
        id: "bad-exhausted",
        onExhausted: { goto: "missing-exhausted" },
        pipe: ({ next }) => next(),
      })
      // @ts-expect-error unknown literal goto target in step.onExhausted.goto
      defineWorkflow({ id: "err-goto-3", state: ContentState, steps: [okDraft, badExhaustedStep] })

      // @ts-expect-error unknown literal goto target in defaults.onExhausted.goto
      defineWorkflow({
        id: "err-goto-4",
        state: ContentState,
        defaults: { onExhausted: { goto: "missing-default" } },
        steps: [okDraft],
      })

      // 7. Mistyped goto(target, { input }) rejected by defineWorkflow
      const badGotoInput = step({
        id: "bad-goto-input",
        pipe: ({ goto }) => goto("publish", { input: { body: 42 } }),
      })
      // @ts-expect-error goto("publish", { input }) payload does not match publish.input
      defineWorkflow({
        id: "err-goto-input",
        state: ContentState,
        steps: [okDraft, okPublish, badGotoInput],
      })

      // 8. Inline callback errors: unknown goto target, empty steps, array state, bad patch key
      // @ts-expect-error unknown literal goto target in inline step.pipe()
      defineWorkflow({
        id: "err-inline-goto",
        state: ContentState,
        steps: ({ step: s }) => [
          s("draft", { pipe: ({ next }) => next() }),
          s("review", { pipe: ({ goto }) => goto("typo-inline") }),
        ],
      })

      // @ts-expect-error empty steps array is rejected at compile time
      defineWorkflow({ id: "err-empty-array", state: ContentState, steps: [] })

      // @ts-expect-error empty inline steps callback is rejected at compile time
      defineWorkflow({ id: "err-empty-inline", state: ContentState, steps: () => [] })

      // @ts-expect-error array root state is rejected at compile time
      defineWorkflow({
        id: "err-array-state",
        state: z.array(z.string()),
        steps: ({ step: s }) => [s("only", { run: () => {} })],
      })

      step({
        id: "bad-patch",
        // @ts-expect-error unknown property in partial state patch inside pipe()
        pipe: ({ next }) => next({ unknownPatchField: 123 }),
      })
    }
    expect(checkCompileErrors).toBeTypeOf("function")
  })

  it("emits clean single diagnostics for invalid goto, goto input, linear handoff, state slice, empty steps, and array state", () => {
    const step = defineStep<ContentStateOut>()
    const a = step({ id: "a", pipe: ({ next }) => next({ draft: "a" }) })
    const b = step({ id: "b", pipe: ({ goto, done, state }) => (state.draft ? done() : goto("a")) })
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
      const validSibling = step({ id: "valid-sibling", pipe: ({ next }) => next({ ok: true }) })
      const brokenStep = step({ id: "broken-step", pipe: ({ goto }) => goto("typo") })

      export const badGoto = defineWorkflow({
        id: "bad-goto",
        state: State,
        steps: [validSibling, brokenStep],
      })

      const producer = step({ id: "producer", run: () => ({ count: 1 }) })
      const consumer = step({ id: "consumer", input: z.object({ text: z.string() }), run: ({ input }) => input.text })
      export const badLinear = defineWorkflow({
        id: "bad-linear",
        state: State,
        steps: [producer, consumer],
      })

      const targetStep = step({ id: "target", input: z.object({ id: z.string() }), run: ({ input }) => input.id })
      const badCaller = step({ id: "caller", pipe: ({ goto }) => goto("target", { input: { id: 99 } }) })
      export const badGotoInput = defineWorkflow({
        id: "bad-goto-input",
        state: State,
        steps: [badCaller, targetStep],
      })

      const foreignSlice = defineStep<{ missingField: string }>()({
        id: "foreign-slice",
        run: ({ state }) => state.missingField,
      })
      export const badSlice = defineWorkflow({
        id: "bad-slice",
        state: State,
        steps: [foreignSlice],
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

      export const badSignalAccess = defineWorkflow({
        id: "bad-signal-access",
        state: State,
        signals: {
          approval: z.object({ approved: z.boolean() }),
          cancel_note: z.object({ reason: z.string() }),
        },
        steps: ({ step: s }) => [
          s("gate", {
            pipe: ({ signalName, signalData, waitFor, done }) => {
              if (signalName === "approval") {
                const wrong = signalData.reason
                return done({ ok: Boolean(wrong) })
              }
              return waitFor("approval")
            },
          }),
        ],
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

    expect(formatted).toHaveLength(7)
    expect(formatted[0]).toContain("Property '\"Unknown goto() target step(s): typo\"' is missing")
    expect(formatted[1]).toContain(
      'Property \'"Incompatible linear handoff: step \\"producer\\" output is not assignable to step \\"consumer\\" input"\' is missing'
    )
    expect(formatted[2]).toContain(
      'Property \'"Incompatible goto(\\"target\\", { input }) payload: input is not assignable to step \\"target\\" input"\' is missing'
    )
    expect(formatted[3]).toContain(
      "Property '\"Step(s) require state incompatible with workflow state: foreign-slice\"' is missing"
    )
    expect(formatted[4]).toContain("Property '\"Workflow must declare at least one step\"' is missing")
    expect(formatted[5]).toContain("Property '\"Workflow state must be a plain JSON object, not an array\"' is missing")
    expect(formatted[6]).toContain("Property 'reason' does not exist on type '{ approved: boolean; }'")
  })

  it("rejects invalid workflow and step definitions synchronously with PipeError(definition_error)", () => {
    const okStep = defineStep({ id: "a", state: ContentState, run: () => {} })

    // Missing both run and pipe rejected at runtime with definition_error
    expect(() => defineStep({ id: "neither" } as unknown as { id: string; run: () => void })).toThrow(
      expect.objectContaining({ code: "definition_error" })
    )
    expect(() =>
      defineWorkflow({
        id: "neither-wf",
        state: ContentState,
        steps: [{ id: "neither" } as unknown as typeof okStep],
      })
    ).toThrow(expect.objectContaining({ code: "definition_error" }))

    expect(() => defineWorkflow({ id: "bad id!", state: ContentState, steps: [okStep] })).toThrow(PipeError)
    expect(() => defineWorkflow({ id: "dup", state: ContentState, steps: [okStep, okStep] })).toThrow(PipeError)
    expect(() => defineWorkflow({ id: "empty-ver", version: "   ", state: ContentState, steps: [okStep] })).toThrow(
      PipeError
    )
    expect(() =>
      defineWorkflow({ id: "empty-steps", state: ContentState, steps: [] as unknown as [typeof okStep] })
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
      defineWorkflow({ id: "bad-sig", state: ContentState, steps: [okStep], signals: { "  ": z.string() } })
    ).toThrow(PipeError)
    expect(() =>
      defineWorkflow({ id: "padded-sig", state: ContentState, steps: [okStep], signals: { " approval ": z.string() } })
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

  it("distinguishes the 6 branded directives from lookalike plain objects and validates helper bounds", () => {
    const helpers = createStepHelpers<ContentStateOut, "a" | "b">()
    expect(isPipeDirective(helpers.next())).toBe(true)
    expect(isPipeDirective(helpers.next({ approved: true }, { delayMs: 0, note: "ok" }))).toBe(true)
    expect(isPipeDirective(helpers.done())).toBe(true)
    expect(isPipeDirective(helpers.goto("b"))).toBe(true)
    expect(isPipeDirective(helpers.goto("b", { input: { k: 1 }, delayMs: 250 }))).toBe(true)
    expect(isPipeDirective(helpers.retry())).toBe(true)
    expect(isPipeDirective(helpers.waitFor("editor"))).toBe(true)
    expect(isPipeDirective(helpers.fail("blocked"))).toBe(true)
    expect(helpers.fail("blocked")).toMatchObject({ kind: "fail", code: "step_failed", message: "blocked" })
    expect(helpers.fail("blocked", { code: "policy_block", note: "nope" })).toMatchObject({
      kind: "fail",
      code: "policy_block",
      message: "blocked",
      note: "nope",
    })

    for (const invalidCall of [
      () => helpers.next(undefined, { delayMs: -1 }),
      () => helpers.next(undefined, { delayMs: Number.NaN }),
      () => helpers.goto("b", { delayMs: Number.POSITIVE_INFINITY }),
      () => helpers.retry({ delayMs: -1 }),
      () => helpers.waitFor("  "),
      () => helpers.waitFor("editor", { timeoutMs: 0 }),
      () => helpers.waitFor("editor", { timeoutMs: MAX_WAIT_TIMEOUT_MS + 1 }),
      () => helpers.fail("msg", { code: "   " }),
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
    expect(isPipeDirective({ kind: "fail", message: "x" })).toBe(false)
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

  it("narrows signalName and signalData as a discriminated union across workflow-level, step-override, standalone, and untyped steps", () => {
    const ApprovalSchema = z.object({ approved: z.boolean(), reviewer: z.string() })
    const NoteSchema = z.object({ reason: z.string(), urgent: z.boolean().default(false) })
    const EscalatedApprovalSchema = z.object({ approved: z.boolean(), level: z.number() })

    type ApprovalOut = z.infer<typeof ApprovalSchema>
    type NoteOut = z.infer<typeof NoteSchema>
    type EscalatedApprovalOut = z.infer<typeof EscalatedApprovalSchema>

    // 1. Inline workflow with multi-signal narrowing + step-level override
    const inlineSignaled = defineWorkflow({
      id: "inline-signaled",
      state: ContentState,
      signals: { approval: ApprovalSchema, cancel_note: NoteSchema },
      steps: ({ step }) => [
        step("review", {
          pipe: ({ signalName, signalData, waitFor, done, fail }) => {
            expectTypeOf(signalName).toEqualTypeOf<"approval" | "cancel_note" | undefined>()
            expectTypeOf(signalData).toEqualTypeOf<ApprovalOut | NoteOut | undefined>()

            if (signalName === undefined) {
              expectTypeOf(signalData).toEqualTypeOf<undefined>()
              return waitFor("approval")
            }
            if (signalName === "approval") {
              expectTypeOf(signalData).toEqualTypeOf<ApprovalOut>()
              // @ts-expect-error `reason` belongs to cancel_note, not approval
              expect(() => signalData.reason).toBeTypeOf("function")
              return done({ approved: signalData.approved, notes: [signalData.reviewer] })
            }
            // Exhaustive narrowing: only `cancel_note` remains
            expectTypeOf(signalName).toEqualTypeOf<"cancel_note">()
            expectTypeOf(signalData).toEqualTypeOf<NoteOut>()
            // @ts-expect-error `approved` belongs to approval, not cancel_note
            expect(() => signalData.approved).toBeTypeOf("function")
            return fail(signalData.reason)
          },
        }),
        step("escalated", {
          signals: { approval: EscalatedApprovalSchema },
          pipe: ({ signalName, signalData, waitFor, done }) => {
            if (signalName === "approval") {
              expectTypeOf(signalData).toEqualTypeOf<EscalatedApprovalOut>()
              // @ts-expect-error step-level schema overrides workflow schema (`reviewer` no longer exists)
              expect(() => signalData.reviewer).toBeTypeOf("function")
              return done({ approved: signalData.approved, notes: [`L${signalData.level}`] })
            }
            if (signalName === "cancel_note") {
              // Unoverridden workflow-level signal remains narrowed on the same step
              expectTypeOf(signalData).toEqualTypeOf<NoteOut>()
              return done({ notes: [signalData.reason] })
            }
            return waitFor("approval")
          },
        }),
      ],
    })
    expect(inlineSignaled.steps).toEqual(["review", "escalated"])

    // 2. Standalone 1-arg defineStep with signals narrows directly without defineWorkflow
    const standaloneSignaled = defineStep({
      id: "standalone-signaled",
      state: ContentState,
      signals: { approval: ApprovalSchema },
      pipe: ({ signalName, signalData, waitFor, done }) => {
        if (signalName === "approval") {
          expectTypeOf(signalData).toEqualTypeOf<ApprovalOut>()
          // @ts-expect-error invalid property on narrowed standalone step signalData
          expect(() => signalData.nonexistent).toBeTypeOf("function")
          return done({ approved: signalData.approved })
        }
        return waitFor("approval")
      },
    })

    // 3. BoundStateStep (0-arg defineStep<TState>()) with signals narrows even when pipe precedes signals
    const bound = defineStep<ContentStateOut>()
    const boundSignaled = bound({
      id: "bound-signaled",
      pipe: ({ signalName, signalData, waitFor, done }) => {
        if (signalName === "approval") {
          expectTypeOf(signalData).toEqualTypeOf<ApprovalOut>()
          return done({ approved: signalData.approved })
        }
        return waitFor("approval")
      },
      signals: { approval: ApprovalSchema },
    })

    // 4. Untyped standalone step and inline step without signals fall back to string | undefined & unknown
    const untypedStandalone = defineStep({
      id: "untyped-standalone",
      pipe: ({ signalName, signalData, waitFor, done }) => {
        expectTypeOf(signalName).toEqualTypeOf<string | undefined>()
        expectTypeOf(signalData).toEqualTypeOf<unknown>()
        if (signalName === undefined) return waitFor("anything")
        return done()
      },
    })
    const untypedInline = defineWorkflow({
      id: "untyped-inline",
      state: ContentState,
      steps: ({ step }) => [
        step("only", {
          pipe: ({ signalName, signalData, waitFor, done }) => {
            expectTypeOf(signalName).toEqualTypeOf<string | undefined>()
            expectTypeOf(signalData).toEqualTypeOf<unknown>()
            if (signalName === undefined) return waitFor("anything")
            return done()
          },
        }),
      ],
    })

    expect([standaloneSignaled.id, boundSignaled.id, untypedStandalone.id, untypedInline.id]).toEqual([
      "standalone-signaled",
      "bound-signaled",
      "untyped-standalone",
      "untyped-inline",
    ])
  })

  it("types workflow key({ input, state }) with validated output types, resolves overlap defaults, and rejects invalid key/overlap", () => {
    const EmailInput = z.object({
      email: z.string().transform(raw => raw.trim().toLowerCase()),
      attempts: z.string().transform(raw => Number.parseInt(raw, 10)),
    })
    const step = defineStep<ContentStateOut>()
    const entry = step({
      id: "intake",
      input: EmailInput,
      run: ({ input }) => ({ normalized: input.email }),
    })

    // Flat steps with key: defaults to overlap: "reject"
    const flatWithKey = defineWorkflow({
      id: "flat-with-key",
      state: ContentState,
      key: ({ input, state }) => {
        expectTypeOf(input).toEqualTypeOf<{ email: string; attempts: number }>()
        expectTypeOf(state).toEqualTypeOf<DeepReadonly<ContentStateOut>>()
        return `${state.articleId}:${input.email}:${input.attempts}`
      },
      steps: [entry],
    })
    expect(flatWithKey.overlap).toBe("reject")
    expect(flatWithKey.toGraph().overlap).toBe("reject")
    expectTypeOf(flatWithKey.overlap).toEqualTypeOf<WorkflowOverlap>()
    expectTypeOf(flatWithKey.toGraph().overlap).toEqualTypeOf<WorkflowOverlap>()
    expect(
      flatWithKey.key?.({
        input: { email: "ada@acme.io", attempts: 2 },
        state: { articleId: "art-1", approved: false, notes: [] },
      })
    ).toBe("art-1:ada@acme.io:2")

    // Inline steps with key after steps: infers validated input output & DeepReadonly state
    const inlineWithKey = defineWorkflow({
      id: "inline-with-key",
      state: ContentState,
      steps: ({ step: s }) => [
        s("intake", {
          input: EmailInput,
          run: ({ input }) => ({ normalized: input.email }),
        }),
      ],
      key: ({ input, state }) => {
        expectTypeOf(input).toEqualTypeOf<{ email: string; attempts: number }>()
        expectTypeOf(state).toEqualTypeOf<DeepReadonly<ContentStateOut>>()
        return input.email
      },
    })
    expect(inlineWithKey.overlap).toBe("reject")
    expect(inlineWithKey.toGraph().overlap).toBe("reject")

    // Without key: defaults to overlap: "allow"
    const noKeyDefault = defineWorkflow({
      id: "no-key-default",
      state: ContentState,
      steps: [entry],
    })
    expect(noKeyDefault.overlap).toBe("allow")
    expect(noKeyDefault.toGraph().overlap).toBe("allow")

    // Explicit overlap overrides defaults in both directions
    const explicitQueue = defineWorkflow({
      id: "explicit-queue",
      state: ContentState,
      key: ({ state }) => state.articleId,
      overlap: "queue",
      steps: [entry],
    })
    expect(explicitQueue.overlap).toBe("queue")
    expect(explicitQueue.toGraph().overlap).toBe("queue")

    const explicitAllow = defineWorkflow({
      id: "explicit-allow",
      state: ContentState,
      key: ({ state }) => state.articleId,
      overlap: "allow",
      steps: [entry],
    })
    expect(explicitAllow.overlap).toBe("allow")
    expect(explicitAllow.toGraph().overlap).toBe("allow")

    const explicitRejectNoKey = defineWorkflow({
      id: "explicit-reject-no-key",
      state: ContentState,
      overlap: "reject",
      steps: [entry],
    })
    expect(explicitRejectNoKey.overlap).toBe("reject")
    expect(explicitRejectNoKey.toGraph().overlap).toBe("reject")

    // Runtime definition_error on invalid overlap or non-function key
    for (const invalidOverlap of ["drop", "", null, 123, true]) {
      expect(() =>
        defineWorkflow({
          id: "bad-overlap",
          state: ContentState,
          overlap: invalidOverlap as unknown as WorkflowOverlap,
          steps: [entry],
        })
      ).toThrow(expect.objectContaining({ name: "PipeError", code: "definition_error" }))
    }
    for (const invalidKey of ["static-key", 42, {}, null]) {
      expect(() =>
        defineWorkflow({
          id: "bad-key",
          state: ContentState,
          key: invalidKey as unknown as () => string,
          steps: [entry],
        })
      ).toThrow(expect.objectContaining({ name: "PipeError", code: "definition_error" }))
    }
  })

  it("normalizes and type-checks declarative cron schedules on flat and inline workflows", () => {
    const DefaultState = z.object({ count: z.number().default(0) })
    const RequiredState = z.object({ mode: z.enum(["daily", "weekly"]) })
    const RequiredInput = z.object({ batchSize: z.number().int().positive() })
    const OptionalInput = z.object({ tag: z.string() }).optional()

    const noInputStep = defineStep({
      id: "run",
      run: () => ({ ok: true }),
    })
    const requiredInputStep = defineStep({
      id: "sync",
      input: RequiredInput,
      run: ({ input }) => ({ synced: input.batchSize }),
    })
    const optionalInputStep = defineStep({
      id: "tag",
      input: OptionalInput,
      run: ({ input }) => ({ tag: input?.tag ?? "none" }),
    })

    // Bare string compiles when state and entry input are optional
    const bare = defineWorkflow({
      id: "cleanup",
      state: DefaultState,
      steps: [noInputStep],
      schedule: "0 3 * * *",
    })
    expect(bare.schedules).toEqual([
      {
        id: "cleanup",
        cron: "0 3 * * *",
        timezone: "UTC",
        externalKey: null,
      },
    ])
    expect(bare.toGraph().schedules).toEqual([{ id: "cleanup", cron: "0 3 * * *", timezone: "UTC" }])

    // Bare string also compiles with optional input schema and array form
    const bareArray = defineWorkflow({
      id: "tagger",
      state: DefaultState,
      steps: [optionalInputStep],
      schedule: ["0 3 * * *", { id: "ny", cron: "0 9 * * 1-5", timezone: "America/New_York", input: { tag: "work" } }],
    })
    expect(bareArray.schedules).toEqual([
      { id: "tagger:0", cron: "0 3 * * *", timezone: "UTC", externalKey: null },
      {
        id: "tagger:ny",
        cron: "0 9 * * 1-5",
        timezone: "America/New_York",
        input: { tag: "work" },
        externalKey: null,
      },
    ])
    expect(bareArray.toGraph().schedules).toEqual([
      { id: "tagger:0", cron: "0 3 * * *", timezone: "UTC" },
      { id: "tagger:ny", cron: "0 9 * * 1-5", timezone: "America/New_York" },
    ])

    // Object form with required state + required input on flat steps
    const typedFlat = defineWorkflow({
      id: "digest",
      state: RequiredState,
      steps: [requiredInputStep],
      schedule: [
        { id: "daily", cron: "0 9 * * *", state: { mode: "daily" }, input: { batchSize: 10 }, externalKey: "daily" },
        {
          id: "weekly",
          cron: "0 9 * * 1",
          timezone: "UTC",
          state: { mode: "weekly" },
          input: { batchSize: 50 },
        },
      ],
    })
    expect(typedFlat.schedules).toHaveLength(2)
    expect(typedFlat.schedules[0]).toEqual({
      id: "digest:daily",
      cron: "0 9 * * *",
      timezone: "UTC",
      state: { mode: "daily" },
      input: { batchSize: 10 },
      externalKey: "daily",
    })

    // Inline steps carry raw entry input typing into schedule
    const typedInline = defineWorkflow({
      id: "inline-digest",
      state: RequiredState,
      steps: ({ step: s }) => [
        s("sync", {
          input: RequiredInput,
          run: ({ input }) => ({ synced: input.batchSize }),
        }),
      ],
      schedule: { cron: "*/5 * * * *", state: { mode: "daily" }, input: { batchSize: 25 } },
    })
    expect(typedInline.schedules[0]?.id).toBe("inline-digest")

    // Unscheduled workflow omits schedules from graph
    const unscheduled = defineWorkflow({
      id: "manual",
      state: DefaultState,
      steps: [noInputStep],
    })
    expect(unscheduled.schedules).toEqual([])
    expect(unscheduled.toGraph().schedules).toBeUndefined()

    // Compile-time checks: bare string rejected when state or input is required
    if (false as boolean) {
      defineWorkflow({
        id: "bad-bare-state",
        state: RequiredState,
        steps: [noInputStep],
        // @ts-expect-error bare string requires optional state
        schedule: "0 3 * * *",
      })
      defineWorkflow({
        id: "bad-bare-input",
        state: DefaultState,
        steps: [requiredInputStep],
        // @ts-expect-error bare string requires optional entry input
        schedule: "0 3 * * *",
      })
      defineWorkflow({
        id: "bad-inline-input",
        state: DefaultState,
        steps: ({ step: s }) => [
          s("sync", {
            input: RequiredInput,
            run: ({ input }) => ({ synced: input.batchSize }),
          }),
        ],
        // @ts-expect-error inline entry step requires input
        schedule: { cron: "0 3 * * *" },
      })
      defineWorkflow({
        id: "bad-input-type",
        state: RequiredState,
        steps: [requiredInputStep],
        // @ts-expect-error batchSize must be a number
        schedule: {
          cron: "0 3 * * *",
          state: { mode: "daily" },
          input: { batchSize: "ten" },
        },
      })
    }

    // Runtime validation errors
    const badDefinitions: Array<() => unknown> = [
      () => defineWorkflow({ id: "bad-cron-empty", state: DefaultState, steps: [noInputStep], schedule: "" }),
      () => defineWorkflow({ id: "bad-cron-fields", state: DefaultState, steps: [noInputStep], schedule: "* * *" }),
      () =>
        defineWorkflow({
          id: "bad-cron-seven",
          state: DefaultState,
          steps: [noInputStep],
          schedule: "* * * * * * *",
        }),
      () =>
        defineWorkflow({
          id: "bad-cron-hash",
          state: DefaultState,
          steps: [noInputStep],
          schedule: "H 3 * * *",
        }),
      () =>
        defineWorkflow({
          id: "bad-cron-out-of-range",
          state: DefaultState,
          steps: [noInputStep],
          schedule: "99 99 * * *",
        }),
      () =>
        defineWorkflow({
          id: "bad-cron-impossible-date",
          state: DefaultState,
          steps: [noInputStep],
          schedule: "0 0 31 2 *",
        }),
      () =>
        defineWorkflow({
          id: "bad-tz",
          state: DefaultState,
          steps: [noInputStep],
          schedule: { cron: "0 3 * * *", timezone: "Mars/Olympus" },
        }),
      () =>
        defineWorkflow({
          id: "bad-id",
          state: DefaultState,
          steps: [noInputStep],
          schedule: { id: "bad:id", cron: "0 3 * * *" },
        }),
      () =>
        defineWorkflow({
          id: "dup-id",
          state: DefaultState,
          steps: [noInputStep],
          schedule: [
            { id: "daily", cron: "0 3 * * *" },
            { id: "daily", cron: "0 4 * * *" },
          ],
        }),
      () =>
        defineWorkflow({
          id: "ext-with-key",
          state: DefaultState,
          key: () => "singleton",
          steps: [noInputStep],
          schedule: { cron: "0 3 * * *", externalKey: "conflict" },
        }),
      () =>
        defineWorkflow({
          id: "bad-state",
          state: DefaultState,
          steps: [noInputStep],
          schedule: { cron: "0 3 * * *", state: { count: Number.NaN } },
        }),
      () =>
        defineWorkflow({
          id: "bad-input-nan",
          state: DefaultState,
          steps: [requiredInputStep],
          schedule: { cron: "0 3 * * *", input: { batchSize: Number.POSITIVE_INFINITY } },
        }),
    ]
    for (const build of badDefinitions) {
      expect(build).toThrow(expect.objectContaining({ name: "PipeError", code: "definition_error" }))
    }
    // `undefined` keys in plain objects are stripped cleanly by `assertJsonValueSerializable`.
    const stripped = defineWorkflow({
      id: "stripped-undefined-input",
      state: DefaultState,
      steps: [optionalInputStep],
      schedule: { cron: "0 3 * * *", input: { tag: undefined } as unknown as { tag: string } },
    })
    expect(stripped.schedules[0]?.input).toEqual({})
  })

  it("evaluates static workflow graph reachability for stopAfter validation", () => {
    const State = z.object({ n: z.number().default(0) })
    const linear = defineWorkflow({
      id: "linear-reach",
      state: State,
      steps: ({ step }) => [
        step("a", { pipe: ({ next }) => next() }),
        step("b", { pipe: ({ next }) => next() }),
        step("c", { pipe: ({ next }) => next() }),
      ],
    })
    expect(isStepReachable(linear, "a", "a")).toBe(true)
    expect(isStepReachable(linear, "a", "c")).toBe(true)
    expect(isStepReachable(linear, "b", "c")).toBe(true)
    expect(isStepReachable(linear, "b", "a")).toBe(false)
    expect(isStepReachable(linear, "c", "a")).toBe(false)
    expect(isStepReachable(linear, "unknown", "unknown")).toBe(false)

    const withStepBackward = defineWorkflow({
      id: "step-back-reach",
      state: State,
      steps: ({ step }) => [
        step("a", { pipe: ({ next }) => next() }),
        step("b", { onExhausted: { goto: "a" }, pipe: ({ next }) => next() }),
        step("c", { pipe: ({ next }) => next() }),
      ],
    })
    expect(isStepReachable(withStepBackward, "b", "a")).toBe(true)
    expect(isStepReachable(withStepBackward, "c", "a")).toBe(false)

    const withDefaultBackward = defineWorkflow({
      id: "default-back-reach",
      state: State,
      defaults: { onExhausted: { goto: "a" } },
      steps: ({ step }) => [
        step("a", { pipe: ({ next }) => next() }),
        step("b", { onExhausted: "fail", pipe: ({ next }) => next() }),
        step("c", { pipe: ({ next }) => next() }),
      ],
    })
    expect(isStepReachable(withDefaultBackward, "b", "a")).toBe(true)
    expect(isStepReachable(withDefaultBackward, "c", "a")).toBe(true)
  })
})
