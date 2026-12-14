import { Agent, FollowUp, System, type AmlRenderable } from "@aml-jsx/sdk"
import { ReviewVerdict, TriagePlan } from "../workflows/state.js"

const TRIAGE_PROMPT =
  "You are a support triage analyst. Identify the core troubleshooting summary and key resolution steps for a help-center article."
const AUTHOR_PROMPT =
  "You are a technical support writer. Draft a concise, accurate knowledge-base article from the triage brief."
const REVIEWER_PROMPT =
  "You are a support QA reviewer. Judge whether a help-article draft is ready to publish, and say what to fix if not."

function bulletList(items: readonly string[]): string {
  return items.map(item => `- ${item}`).join("\n")
}

export interface IntakeAgentProps {
  readonly subject: string
  readonly details: string
}

/** Classifies a support ticket into a structured troubleshooting plan. */
export function IntakeAgent({ subject, details }: IntakeAgentProps): AmlRenderable {
  return (
    <Agent name="triage" schema={TriagePlan}>
      <System>{TRIAGE_PROMPT}</System>
      {`Subject: ${subject}\nDetails: ${details}`}
    </Agent>
  )
}

export interface DraftAgentProps {
  readonly subject: string
  readonly summary: string
  readonly steps: readonly string[]
  readonly feedback: readonly string[]
  readonly problems: readonly string[]
  readonly advice: string | null
}

/** Drafts a knowledge-base article and performs a self-review follow-up turn in the same session. */
export function DraftAgent({ subject, summary, steps, feedback, problems, advice }: DraftAgentProps): AmlRenderable {
  const brief = [
    `Subject: ${subject}`,
    `Summary: ${summary}`,
    `Resolution steps:\n${bulletList(steps)}`,
    `Drafts sent back: ${feedback.length}`,
    ...(feedback.length > 0 ? [`Earlier QA feedback:\n${bulletList(feedback)}`] : []),
    ...(problems.length > 0 ? [`Problems in earlier drafts:\n${bulletList(problems)}`] : []),
    ...(advice ? [`Specialist advice: ${advice}`] : []),
  ].join("\n")

  return (
    <Agent name="author">
      <System>{AUTHOR_PROMPT}</System>
      {brief}
      {/* A second turn in the same session, with the first draft still in front of the agent. */}
      <FollowUp>Read your help article draft over once, then return it.</FollowUp>
    </Agent>
  )
}

export interface ReviewAgentProps {
  readonly summary: string
  readonly draft: string
}

/** Evaluates a drafted help article against support QA standards. */
export function ReviewAgent({ summary, draft }: ReviewAgentProps): AmlRenderable {
  return (
    <Agent name="reviewer" schema={ReviewVerdict}>
      <System>{REVIEWER_PROMPT}</System>
      {`Summary: ${summary}\nDraft:\n${draft}`}
    </Agent>
  )
}
