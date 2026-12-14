import { defineStep } from "@we-are-singular/pipes"
import { IntakeAgent } from "../../components/agents.js"
import { TicketInput, TriagePlan, type IntakeSlice } from "../state.js"

const step = defineStep<IntakeSlice>()

/** Triages the incoming ticket into a troubleshooting summary and ordered resolution steps. */
export const intake = step({
  id: "intake",
  meta: { stage: "triage" },
  input: TicketInput,
  output: TriagePlan,
  run: async ({ input, ctx, signal, recordMetrics }) => {
    const { text, telemetry } = await ctx.aml.evaluate(
      <IntakeAgent subject={input.subject} details={input.details} />,
      signal
    )
    recordMetrics(telemetry)
    // The agent answered to the schema and AML checked it. Parsing gives `run` a validated `TriagePlan`.
    return TriagePlan.parse(JSON.parse(text))
  },
  pipe: ({ input, output, next }) =>
    next({
      subject: input.subject,
      summary: output.summary,
      steps: output.steps,
      status: "drafting",
    }),
})
