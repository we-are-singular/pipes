import { createPipes } from "@we-are-singular/pipes"
import { z } from "zod"
import type { Aml } from "../adapters/aml.js"

/** What each step is handed as `ctx`: one per-attempt AML session disposed when the attempt ends. */
export interface SupportTriageContext {
  readonly aml: Aml
  [Symbol.asyncDispose](): Promise<void>
}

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
export const Ticket = z.object({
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

export type Ticket = z.infer<typeof Ticket>

const pipes = createPipes<SupportTriageContext>()

/**
 * The workflow's contract and nothing that runs: its state, its stages, and what a stage can call.
 * A web app or a `PipeApi` imports this file to know what a ticket is, and loads no agent SDK doing so.
 * `src/workflows/steps.tsx` adds the stages themselves.
 */
export const supportTriage = pipes.workflow({
  id: "support-triage",
  state: Ticket,
  steps: ["intake", "draft", "review"] as const,
  maxTransitions: 12,
})
