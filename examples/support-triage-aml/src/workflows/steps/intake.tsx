import { defineStep } from "@we-are-singular/pipes"
import { IntakeAgent } from "../../components/agents.js"
import { TriagePlan, type TriageState } from "../state.js"

const step = defineStep<TriageState>()

/** Triages the incoming ticket into a troubleshooting summary and ordered resolution steps. */
export const intake = step({
  id: "intake",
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
