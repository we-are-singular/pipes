import { defineStep } from "@we-are-singular/pipes"
import { ReviewAgent } from "../../components/agents.js"
import { ReviewVerdict, type TriageState } from "../state.js"

const step = defineStep<TriageState>()

/** Evaluates QA readiness of the help-article draft and loops back to `"draft"` with feedback when needed. */
export const review = step({
  id: "review",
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
