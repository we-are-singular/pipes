import { defineStep } from "@we-are-singular/pipes"
import { ReviewAgent } from "../../components/agents.js"
import { ReviewInput, ReviewVerdict, type ReviewSlice } from "../state.js"
import { intake } from "./intake.js"

const step = defineStep<ReviewSlice>()

/** Evaluates QA readiness of the help-article draft and loops back to `"draft"` with feedback when needed. */
export const review = step({
  id: "review",
  meta: { stage: "qa" },
  input: ReviewInput,
  output: ReviewVerdict,
  run: async ({ input, history, ctx, signal, recordMetrics }) => {
    // Typed multi-file history lookup using the `intake` step definition reference.
    const triaged = history.last(intake)
    const summary = triaged?.ok ? triaged.output.summary : ""
    const { text, telemetry } = await ctx.aml.evaluate(<ReviewAgent summary={summary} draft={input.draft} />, signal)
    recordMetrics(telemetry)
    return ReviewVerdict.parse(JSON.parse(text))
  },
  pipe: ({ output, done, goto }) =>
    output.approved
      ? done({ status: "approved" })
      : // Back to drafting. Bare `goto("draft")` replays `draft`'s last `DraftInput` from history automatically.
        goto("draft", {
          note: output.feedback,
          patch: state => {
            state.feedback.push(output.feedback)
          },
        }),
})
