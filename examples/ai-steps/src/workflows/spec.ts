import { createPipes, type StepMetrics } from "@we-are-singular/pipes"
import { z } from "zod"

/** What a model decides about a report. */
export const Triage = z.object({
  severity: z.enum(["low", "high"]),
  area: z.string(),
  needsCodeChange: z.boolean(),
})

/** The line a change adds to the changelog. */
export const Entry = z.object({
  entry: z.string(),
})

/** What each step is handed as `ctx`. `src/adapters/sdks.ts` builds it from the two SDKs. */
export interface InboxContext {
  /** One structured answer from a model. Rejects as soon as `signal` aborts. */
  ask<A>(schema: z.ZodType<A>, instruction: string, signal: AbortSignal): Promise<{ answer: A; telemetry: StepMetrics }>
  /** Has the coding agent change the code for an issue, and says what it changed. */
  fix(
    issue: { readonly title: string; readonly area: string },
    signal: AbortSignal
  ): Promise<{ change: string; telemetry: StepMetrics }>
}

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

const pipes = createPipes<InboxContext>()

/** The contract, with no SDK in it: a `PipeApi` imports this to know what a report is. */
export const inbox = pipes.workflow({
  id: "bug-report",
  state: Report,
  steps: ["triage", "fix", "changelog"] as const,
  maxTransitions: 10,
})
