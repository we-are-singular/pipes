import { z } from "zod"

/** What the intake triage agent hands back before a help article is drafted. */
export const TriagePlan = z.object({
  summary: z.string(),
  steps: z.array(z.string()).min(1),
})

/** What a support specialist provides when the drafting step cannot pass the checklist. */
export const SpecialistHelp = z.object({
  advice: z.string().min(1, "Say how the draft should proceed."),
})

/** One QA reviewer's verdict on a help-article draft. */
export const ReviewVerdict = z.object({
  approved: z.boolean(),
  feedback: z.string(),
})

/** One support ticket, from initial report to an approved knowledge-base help article. */
export const TriageState = z.object({
  ticketId: z.string(),
  subject: z.string().min(1, "A ticket needs a subject."),
  details: z.string().default(""),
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
