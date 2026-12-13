import { Entry, inbox, Triage } from "./spec.js"

const triage = inbox.step("triage", {
  // The model is called with retries turned off (`src/adapters/sdks.ts`), so a failed call is this step's to
  // retry, on the schedule kept here, with every attempt on the run's ledger.
  retryPolicy: { maximumAttempts: 3, initialIntervalMs: 200 },
  run: async ({ state, ctx, signal, recordMetrics }) => {
    const { answer, telemetry } = await ctx.ask(Triage, `Support report:\n${state.text}`, signal)
    recordMetrics(telemetry)
    return answer
  },
  decide: ({ output, next, done }) =>
    output.needsCodeChange
      ? next({ severity: output.severity, area: output.area, status: "triaged" })
      : // Nothing to change in the code: a support reply is the answer, and the run ends here.
        done({ severity: output.severity, area: output.area, status: "answered" }),
})

const fix = inbox.step("fix", {
  run: async ({ state, ctx, signal, next, recordMetrics }) => {
    const { change, telemetry } = await ctx.fix({ title: state.id, area: state.area ?? "unknown" }, signal)
    recordMetrics(telemetry)
    return next({ change, status: "fixed" })
  },
})

const changelog = inbox.step("changelog", {
  run: async ({ state, ctx, signal, next, recordMetrics }) => {
    const { answer, telemetry } = await ctx.ask(Entry, `Change made:\n${state.change}`, signal)
    recordMetrics(telemetry)
    return next({ changelog: answer.entry })
  },
})

export const inboxWorkflow = inbox.build([triage, fix, changelog])
