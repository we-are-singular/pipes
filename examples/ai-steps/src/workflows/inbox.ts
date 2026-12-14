import { defineWorkflow } from "@we-are-singular/pipes"
import { z } from "zod"

/** Immutable primer `input` submitted for a new bug report (`triage.input`). */
export const ReportInput = z.object({
  id: z.string(),
  text: z.string().min(1, "The report is empty."),
})

export type ReportInput = z.infer<typeof ReportInput>

/** What a model decides about a report. */
export const Triage = z.object({
  severity: z.enum(["low", "high"]),
  area: z.string(),
  needsCodeChange: z.boolean(),
})

export type Triage = z.infer<typeof Triage>

/** Output of `triage` handed linearly into `fix.input`. */
export const TriageResult = Triage.extend({
  id: z.string(),
})

export type TriageResult = z.infer<typeof TriageResult>

/** Output of `fix` handed linearly into `changelog.input`. */
export const FixResult = z.object({
  change: z.string(),
})

export type FixResult = z.infer<typeof FixResult>

/** The line a change adds to the changelog (also the final `PipeRun.output` when a fix runs). */
export const Entry = z.object({
  entry: z.string(),
})

export type Entry = z.infer<typeof Entry>

/** Durable workflow state tracking what has been decided and changed for a report. */
export const Report = z.object({
  id: z.string().default(""),
  text: z.string().default(""),
  severity: z.enum(["low", "high"]).optional(),
  area: z.string().optional(),
  change: z.string().optional(),
  status: z.enum(["received", "triaged", "fixed", "answered"]).default("received"),
})

export type Report = z.infer<typeof Report>

/**
 * Support-inbox workflow: a model triages the report, an OpenCode agent fixes code issues when needed,
 * and a model drafts the changelog entry. Both SDKs arrive via `ctx` with each step's `AbortSignal` bound.
 */
export const inboxWorkflow = defineWorkflow({
  id: "bug-report",
  state: Report,
  maxTransitions: 10,
  steps: ({ step }) => [
    step("triage", {
      // The model is called with retries turned off (`src/adapters/sdks.ts`), so a failed call is this step's
      // to retry, on the schedule kept here, with every attempt on the run's ledger.
      retryPolicy: { maximumAttempts: 3, initialIntervalMs: 200 },
      input: ReportInput,
      output: TriageResult,
      run: async ({ input, ctx, recordMetrics }) => {
        const { answer, telemetry } = await ctx.ask(Triage, `Support report:\n${input.text}`)
        recordMetrics(telemetry)
        return { id: input.id, ...answer }
      },
      pipe: ({ input, output, next, done }) =>
        output.needsCodeChange
          ? next({
              id: input.id,
              text: input.text,
              severity: output.severity,
              area: output.area,
              status: "triaged",
            })
          : // Nothing to change in the code: complete immediately with `output` persisted as `run.output`.
            done({
              id: input.id,
              text: input.text,
              severity: output.severity,
              area: output.area,
              status: "answered",
            }),
    }),

    step("fix", {
      input: TriageResult,
      output: FixResult,
      run: async ({ input, ctx, recordMetrics }) => {
        const { change, telemetry } = await ctx.fix({ title: input.id, area: input.area })
        recordMetrics(telemetry)
        return { change }
      },
      pipe: ({ output, next }) => next({ change: output.change, status: "fixed" }),
    }),

    step("changelog", {
      input: FixResult,
      output: Entry,
      // Omitting `pipe` defaults to `next()`, completing the run and persisting `Entry` on `PipeRun.output`.
      run: async ({ input, ctx, recordMetrics }) => {
        const { answer, telemetry } = await ctx.ask(Entry, `Change made:\n${input.change}`)
        recordMetrics(telemetry)
        return answer
      },
    }),
  ],
})
