import { defineStep, NonRetriableError } from "@we-are-singular/pipes"
import { DraftAgent } from "../../components/agents.js"
import { SpecialistHelp, type TriageState } from "../state.js"

const step = defineStep<TriageState>()

/** A placeholder left in a draft: something the author meant to fill in and did not. */
const PLACEHOLDER = /\[insert[^\]]*\]/i

// `maxAttempts` bounds `retry`, asking to run this step again within one visit. `maxVisits`
// bounds the other loop, QA review sending a draft back: that one is a `goto`, and a new visit.
export const draft = step({
  id: "draft",
  maxAttempts: 2,
  // Two drafts in a row that fail the checklist escalate to a human specialist.
  onExhausted: { waitFor: "specialist_help" },
  run: async ({ state, signalName, signalData, ctx, signal, next, retry, recordMetrics }) => {
    // A run parked on `specialist_help` comes back here with the answer. Unlike a wait a step asked
    // for with a signal schema, one created by `onExhausted` has no schema declared, so we check it here.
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
