import { defineWorkflow } from "@we-are-singular/pipes"
import { TriageState } from "./state.js"
import { draft } from "./steps/draft.js"
import { intake } from "./steps/intake.js"
import { review } from "./steps/review.js"

/**
 * Support-triage workflow assembled from multi-file `.tsx` steps.
 * `defineWorkflow` checks at compile time that `review`'s `goto("draft")` targets a step in `steps`.
 */
export const supportTriageWorkflow = defineWorkflow({
  id: "support-triage",
  state: TriageState,
  maxTransitions: 12,
  steps: [intake, draft, review],
})
