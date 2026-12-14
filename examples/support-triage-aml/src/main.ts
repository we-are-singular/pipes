import { fakeSupportProvider } from "./adapters/fake-provider.js"
import { startSupportTriage } from "./server.js"
import { supportTriageWorkflow } from "./workflows/triage.js"

//   node dist/main.js "A ticket subject" "Customer details"
const [subject, details = ""] = process.argv.slice(2)
if (!subject) {
  console.error("Usage: node dist/main.js <subject> [details]")
  process.exit(2)
}

// The scripted provider needs no model. Runs live in memory, so they are gone when this exits.
const server = await startSupportTriage({ provider: fakeSupportProvider(), database: { sqlite: ":memory:" } })

const { run } = await server.client.trigger(supportTriageWorkflow.id, {
  input: { ticketId: "TKT-1", subject, details },
  externalKey: "TKT-1",
})
// Until a specialist has to answer, or the run reaches a terminal status.
const current = await server.client.waitForRun(run.id, {
  until: r => r.status === "waiting" || r.status === "completed" || r.status === "failed" || r.status === "canceled",
})

console.info(`Run ${run.id} is ${current.status}${current.currentStep ? ` on "${current.currentStep}"` : ""}.`)
if (current.state.draft) console.info(`\n${current.state.draft}`)
if (current.waiting) {
  console.info(`\nIt is waiting for "${current.waiting.signal}". A specialist answers with:`)
  console.info(`  client.signal("${run.id}", "${current.waiting.signal}", { advice: "..." })`)
}

await server.stop()
