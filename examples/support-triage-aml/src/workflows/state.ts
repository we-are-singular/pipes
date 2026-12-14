import { z } from "zod"

/** Immutable primer `input` submitted for a new support ticket (`intake.input`). */
export const TicketInput = z.object({
  ticketId: z.string(),
  subject: z.string().min(1, "A ticket needs a subject."),
  details: z.string().default(""),
})

export type TicketInput = z.infer<typeof TicketInput>

/** What the intake triage agent hands back before a help article is drafted. */
export const TriagePlan = z.object({
  summary: z.string(),
  steps: z.array(z.string()).min(1),
})

export type TriagePlan = z.infer<typeof TriagePlan>

/** Input handed into `draft` linearly from `intake.output`, optionally enriched with specialist advice on retry. */
export const DraftInput = TriagePlan.extend({
  advice: z.string().optional(),
})

export type DraftInput = z.infer<typeof DraftInput>

/** Structured output returned by `draft.run` (satisfies `ReviewInput` linearly). */
export const DraftResult = z.object({
  draft: z.string(),
  placeholder: z.string().nullable(),
})

export type DraftResult = z.infer<typeof DraftResult>

/** Input expected by `review` (structural subset of `DraftResult`). */
export const ReviewInput = z.object({
  draft: z.string(),
})

export type ReviewInput = z.infer<typeof ReviewInput>

/** What a support specialist provides when the drafting step cannot pass the checklist. */
export const SpecialistHelp = z.object({
  advice: z.string().min(1, "Say how the draft should proceed."),
})

/** One QA reviewer's verdict on a help-article draft (and the workflow's final `PipeRun.output`). */
export const ReviewVerdict = z.object({
  approved: z.boolean(),
  feedback: z.string(),
})

export type ReviewVerdict = z.infer<typeof ReviewVerdict>

/** One support ticket's durable workflow state, from initial triage to an approved knowledge-base help article. */
export const TriageState = z.object({
  subject: z.string().default(""),
  summary: z.string().optional(),
  steps: z.array(z.string()).default([]),
  draft: z.string().optional(),
  /** Why QA review sent each earlier draft back, oldest first. */
  feedback: z.array(z.string()).default([]),
  /** Checklist failures that stopped earlier drafts before QA review. */
  problems: z.array(z.string()).default([]),
  status: z.enum(["open", "drafting", "approved"]).default("open"),
})

export type TriageState = z.infer<typeof TriageState>

/** Structural state slice owned by `intake`. */
export type IntakeSlice = Pick<TriageState, "subject" | "summary" | "steps" | "status">

/** Structural state slice owned by `draft`. */
export type DraftSlice = Pick<TriageState, "subject" | "feedback" | "problems" | "draft">

/** Structural state slice owned by `review`. */
export type ReviewSlice = Pick<TriageState, "status" | "feedback">
