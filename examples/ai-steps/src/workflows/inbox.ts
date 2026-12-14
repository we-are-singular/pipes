import { defineWorkflow } from "@we-are-singular/pipes"
import { z } from "zod"

/** What a model decides about a report. */
export const Triage = z.object({
  severity: z.enum(["low", "high"]),
  area: z.string(),
  needsCodeChange: z.boolean(),
})

export type Triage = z.infer<typeof Triage>

/** The line a change adds to the changelog. */
export const Entry = z.object({
  entry: z.string(),
})

/** One support report, from what the customer wrote to what was done about it. */
export const Report = z.object({
  id: z.string(),
  text: z.string().min(1, "The report is empty."),
  severity: z.enum(["low", "high"]).optional(),
  area: z.string().optional(),
  change: z.string().optional(),
  changelog: z.string().optional(),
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
      output: Triage,
      run: async ({ state, ctx, recordMetrics }) => {
        const { answer, telemetry } = await ctx.ask(Triage, `Support report:\n${state.text}`)
        recordMetrics(telemetry)
        return answer
      },
      decide: ({ output, next, done }) =>
        output.needsCodeChange
          ? next({ severity: output.severity, area: output.area, status: "triaged" })
          : // Nothing to change in the code: a support reply is the answer, and the run ends here.
            done({ severity: output.severity, area: output.area, status: "answered" }),
    }),

    step("fix", {
      run: async ({ state, ctx, next, recordMetrics }) => {
        const { change, telemetry } = await ctx.fix({ title: state.id, area: state.area ?? "unknown" })
        recordMetrics(telemetry)
        return next({ change, status: "fixed" })
      },
    }),

    step("changelog", {
      run: async ({ state, ctx, next, recordMetrics }) => {
        const { answer, telemetry } = await ctx.ask(Entry, `Change made:\n${state.change}`)
        recordMetrics(telemetry)
        return next({ changelog: answer.entry })
      },
    }),
  ],
})
