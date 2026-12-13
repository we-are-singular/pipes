import { fakeSupportProvider } from "./adapters/fake-provider.js"
import { startSupportTriage } from "./server.js"
import { supportTriage, Ticket } from "./workflows/spec.js"

//   node dist/main.js "A ticket subject" "Customer details"
const [subject, details = ""] = process.argv.slice(2)
if (!subject) {
  console.error("Usage: node dist/main.js <subject> [details]")
  process.exit(2)
}

// The scripted provider needs no model. Runs live in memory, so they are gone when this exits.
const server = await startSupportTriage({ provider: fakeSupportProvider(), database: { sqlite: ":memory:" } })

const { run } = await server.client.trigger(supportTriage.id, { state: { ticketId: "TKT-1", subject, details } })
// Until a specialist has to answer, or the run is over.
let current = run
while (current.status !== "waiting" && !["completed", "failed", "canceled"].includes(current.status)) {
  await new Promise(resolve => setTimeout(resolve, 100))
  current = await server.client.getRun(run.id)
}

const ticket = Ticket.parse(current.state)
console.info(`Run ${run.id} is ${current.status}${current.currentStep ? ` on "${current.currentStep}"` : ""}.`)
if (ticket.draft) console.info(`\n${ticket.draft}`)
if (current.waiting) {
  console.info(`\nIt is waiting for "${current.waiting.signal}". A specialist answers with:`)
  console.info(`  client.signal("${run.id}", "${current.waiting.signal}", { advice: "..." })`)
}

await server.stop()
