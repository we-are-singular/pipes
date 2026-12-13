import { NonRetriableError } from "@we-are-singular/pipes"
import { DraftAgent, IntakeAgent, ReviewAgent } from "../components/agents.js"
import { ReviewVerdict, SpecialistHelp, supportTriage, TriagePlan } from "./spec.js"

const intake = supportTriage.step("intake", {
  run: async ({ state, ctx, signal, next, recordMetrics }) => {
    const { text, telemetry } = await ctx.aml.evaluate(
      <IntakeAgent subject={state.subject} details={state.details} />,
      signal
    )
    recordMetrics(telemetry)
    // The agent answered to the schema and AML checked it. Parsing again gives it a static type.
    return next({ ...TriagePlan.parse(JSON.parse(text)), status: "drafting" })
  },
})

/** A placeholder left in a draft: something the author meant to fill in and did not. */
const PLACEHOLDER = /\[insert[^\]]*\]/i

// `maxAttempts` bounds `retry`, asking to run this step again within one visit. `maxVisits`
// bounds the other loop, QA review sending a draft back: that one is a `goto`, and a new visit.
const draft = supportTriage.step("draft", {
  maxAttempts: 2,
  // Two drafts in a row that fail the checklist escalate to a human specialist.
  onExhausted: { waitFor: "specialist_help" },
  run: async ({ state, signalName, signalData, ctx, signal, next, retry, recordMetrics }) => {
    // A run parked on `specialist_help` comes back here with the answer. Unlike a wait a step asked
    // for with `{ schema }`, one created by `onExhausted` has no schema, so it is checked here.
    const answer = SpecialistHelp.safeParse(signalData)
    if (signalName === "specialist_help" && !answer.success) {
      throw new NonRetriableError("Specialist guidance must have the shape { advice: string }.", {
        code: "invalid_specialist_help",
        cause: answer.error,
      })
    }
    const advice = answer.success ? answer.data.advice : null
    const { text, telemetry } = await ctx.aml.evaluate(
      <DraftAgent
        subject={state.subject}
        summary={state.summary ?? ""}
        steps={state.steps}
        feedback={state.feedback}
        problems={state.problems}
        advice={advice}
      />,
      signal
    )
    recordMetrics(telemetry)

    // The checklist runs before QA review and catches unfinished placeholders immediately.
    const placeholder = PLACEHOLDER.exec(text)
    if (placeholder) {
      const problem = `A placeholder was left in: ${placeholder[0]}`
      return retry({ note: problem, patch: { problems: [...state.problems, problem] } })
    }
    return next({ draft: text })
  },
})

const review = supportTriage.step("review", {
  run: async ({ state, ctx, signal, recordMetrics }) => {
    const { text, telemetry } = await ctx.aml.evaluate(
      <ReviewAgent summary={state.summary ?? ""} draft={state.draft ?? ""} />,
      signal
    )
    recordMetrics(telemetry)
    return ReviewVerdict.parse(JSON.parse(text))
  },
  decide: ({ output, done, goto }) =>
    output.approved
      ? done({ status: "approved" })
      : // Back to drafting. The note stays on the run's history; the patch updates the next brief.
        goto("draft", {
          note: output.feedback,
          patch: state => {
            state.feedback.push(output.feedback)
          },
        }),
})

/** What a worker registers. The contract in `src/workflows/spec.ts` says nothing about any of this. */
export const supportTriageWorkflow = supportTriage.build([intake, draft, review])
