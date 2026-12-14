import { defineWorkflow } from "@we-are-singular/pipes"
import { TriageState } from "./state.js"
import { draft } from "./steps/draft.js"
import { intake } from "./steps/intake.js"
import { review } from "./steps/review.js"

/**
 * Support-triage workflow assembled from multi-file `.tsx` steps.
 * `defineWorkflow` verifies at compile time that each step's state slice is satisfied by `TriageState`,
 * linear `intake -> draft -> review` inputs/outputs line up, and `review`'s `goto("draft")` targets a real step.
 */
export const supportTriageWorkflow = defineWorkflow({
  id: "support-triage",
  meta: { team: "support-ops", domain: "knowledge-base" },
  state: TriageState,
  // Derive `externalKey` from `ticketId` and queue overlapping runs for the same ticket sequentially.
  key: ({ input }) => input.ticketId,
  overlap: "queue",
  maxTransitions: 12,
  steps: [intake, draft, review],
})
