import { defineStep } from "@we-are-singular/pipes"
import { DraftAgent } from "../../components/agents.js"
import { DraftInput, DraftResult, SpecialistHelp, type DraftSlice } from "../state.js"

const step = defineStep<DraftSlice>()

/** A placeholder left in a draft: something the author meant to fill in and did not. */
const PLACEHOLDER = /\[insert[^\]]*\]/i

// `maxAttempts` bounds `retry`, asking to run this step again within one visit. `maxVisits`
// bounds the other loop, QA review sending a draft back: that one is a `goto`, and a new visit.
export const draft = step({
  id: "draft",
  meta: { stage: "author" },
  input: DraftInput,
  output: DraftResult,
  maxAttempts: 2,
  // Two drafts in a row that fail the checklist escalate to a human specialist.
  onExhausted: { waitFor: "specialist_help" },
  run: async ({ input, state, ctx, signal, recordMetrics }) => {
    const { text, telemetry } = await ctx.aml.evaluate(
      <DraftAgent
        subject={state.subject}
        summary={input.summary}
        steps={input.steps}
        feedback={state.feedback}
        problems={state.problems}
        advice={input.advice ?? null}
      />,
      signal
    )
    recordMetrics(telemetry)
    const placeholder = PLACEHOLDER.exec(text)
    return { draft: text, placeholder: placeholder?.[0] ?? null }
  },
  pipe: ({ input, output, signalName, signalData, next, retry, fail }) => {
    // Waking from `onExhausted: { waitFor: "specialist_help" }` re-enters `pipe` directly, so invalid
    // specialist guidance fails atomically without invoking the drafting agent again.
    if (signalName === "specialist_help") {
      const answer = SpecialistHelp.safeParse(signalData)
      if (!answer.success) {
        return fail("Specialist guidance must have the shape { advice: string }.", {
          code: "invalid_specialist_help",
        })
      }
      return retry({
        input: { ...input, advice: answer.data.advice },
        note: "Retrying draft with specialist guidance",
      })
    }

    // The checklist runs before QA review and catches unfinished placeholders immediately.
    if (output.placeholder) {
      const problem = `A placeholder was left in: ${output.placeholder}`
      return retry({
        note: problem,
        patch: state => {
          state.problems.push(problem)
        },
      })
    }
    return next({ draft: output.draft })
  },
})
