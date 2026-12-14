/**
 * Support triage from ticket intake to approved help article, with nothing outside this process. `npm run smoke`.
 */
import assert from "node:assert/strict"
import { AmlAdapter } from "./adapters/aml.js"
import { fakeSupportProvider } from "./adapters/fake-provider.js"
import { startSupportTriage } from "./server.js"
import { supportTriageWorkflow } from "./workflows/triage.js"

const aml = new AmlAdapter(fakeSupportProvider())
const server = await startSupportTriage({
  aml,
  database: { sqlite: ":memory:" },
  logger: { level: "silent" },
})
const { client } = server
const submit = (ticketId: string, subject: string) =>
  client.trigger(supportTriageWorkflow.id, { input: { ticketId, subject }, externalKey: ticketId })
const waitUntilParked = (runId: string) =>
  client.waitForRun(runId, { until: run => run.status === "waiting", timeoutMs: 30_000, pollIntervalMs: 50 })
/** Every transition of a run, as `[what happened, where it went]`. */
const path = async (runId: string) =>
  (await client.listHistory(runId, { limit: 100 })).data.map(transition => [transition.outcome, transition.toStep])

try {
  // --- Workflow and step metadata registered via `PipeRegister` flow through introspection ---
  const [workflow] = await client.listWorkflows()
  assert.deepEqual(workflow?.meta, { team: "support-ops", domain: "knowledge-base" })
  assert.deepEqual(
    workflow?.graph.steps.map(step => [step.id, step.meta?.stage]),
    [
      ["intake", "triage"],
      ["draft", "author"],
      ["review", "qa"],
    ]
  )
  console.info("ok  typed workflow meta and stepMeta exposed via client.listWorkflows()")

  // --- A straightforward ticket goes straight through ----------------------------------------
  const easy = await client.waitForRun((await submit("TKT-1", "Quick guide for rotating API keys")).run.id)
  assert.equal(easy.status, "completed")
  assert.equal(easy.state.status, "approved")
  assert.deepEqual(easy.input, { ticketId: "TKT-1", subject: "Quick guide for rotating API keys", details: "" })
  assert.deepEqual(easy.output, { approved: true, feedback: "Ready to publish." })
  assert.match(easy.state.draft!, /Revision 1 of a help article on "Quick guide for rotating API keys"/)
  // One AML evaluation per stage, each put on the run's ledger by the stage that ran it.
  assert.equal(easy.metrics.counters.evaluations, 3)
  const easySteps = (await client.listSteps(easy.id, { limit: 100 })).data
  const byStep = new Map(easySteps.map(step => [step.stepId, step]))
  assert.deepEqual(byStep.get("intake")?.input, easy.input)
  assert.deepEqual(byStep.get("review")?.output, easy.output)
  assert.deepEqual(await path(easy.id), [
    ["created", "intake"],
    ["next", "draft"],
    ["next", "review"],
    ["done", null],
  ])
  console.info("ok  triaged, drafted, and reviewed: three agent sessions with typed input/output and history.last()")

  // --- A rejected draft loops back to drafting with feedback, then passes ---------------------
  const revised = await client.waitForRun((await submit("TKT-2", "SSO callback errors after cert renewal")).run.id)
  assert.equal(revised.state.status, "approved")
  assert.match(revised.state.draft!, /Revision 2/)
  assert.deepEqual(revised.state.feedback, ["Missing prerequisites: state the required admin role first."])
  assert.deepEqual(await path(revised.id), [
    ["created", "intake"],
    ["next", "draft"],
    ["next", "review"],
    ["goto", "draft"],
    ["next", "review"],
    ["done", null],
  ])
  assert.equal(revised.metrics.counters.evaluations, 5)
  console.info("ok  a rejected draft went back to drafting with feedback, and passed the second time")

  // --- Two checklist failures in a row escalate to a specialist -------------------------------
  const stuck = await submit("TKT-3", "Billing export format for EU VAT invoices")
  const parked = await waitUntilParked(stuck.run.id)
  assert.equal(parked.currentStep, "draft")
  assert.equal(parked.waiting?.signal, "specialist_help")
  assert.equal(parked.state.problems.length, 2)
  console.info("ok  after two drafts failed the checklist, the run parked and escalated for specialist help")

  // Guidance that does not fit never reaches the agent: the step refuses it and fails the run.
  const refused = await submit("TKT-4", "Billing export format for EU VAT invoices, retry")
  await waitUntilParked(refused.run.id)
  await client.signal(refused.run.id, "specialist_help", { advice: 42 })
  const refusedRun = await client.waitForRun(refused.run.id)
  assert.equal(refusedRun.status, "failed")
  assert.equal(refusedRun.error?.code, "invalid_specialist_help")
  console.info("ok  guidance that did not fit was refused by the step, and never reached the agent")

  // Valid guidance wakes the drafting step, which now includes the advice in its brief.
  await client.signal(stuck.run.id, "specialist_help", { advice: "Include the SEPA invoice reference column" })
  const rescued = await client.waitForRun(stuck.run.id)
  assert.equal(rescued.status, "completed")
  assert.match(rescued.state.draft!, /Revision 1, using specialist advice of a help article on "Billing export format/)
  assert.deepEqual(rescued.state.feedback, [])
  console.info("ok  specialist advice woke the run, and the next draft passed the checklist and QA review")

  // --- A canceled run aborts its agent instead of failing ------------------------------------
  const slow = await submit("TKT-5", "Slow workspace sync timeout")
  await client.waitForRun(slow.run.id, {
    until: run => run.status === "running",
    timeoutMs: 30_000,
    pollIntervalMs: 50,
  })
  await client.cancel(slow.run.id)
  const canceled = await client.waitForRun(slow.run.id)
  assert.equal(canceled.status, "canceled")
  assert.equal(canceled.error, null)
  assert.equal(canceled.state.draft, undefined)
  console.info("ok  a cancel reached the agent mid-evaluation and the run ended canceled, not failed")
} finally {
  await server.stop()
}

// --- Every per-step AML session was disposed by [Symbol.asyncDispose] ----------------------
// Checked after `server.stop()` so the aborted run's step has finished unwinding and disposing.
assert.equal(aml.openSessions, 0)
console.info("ok  every per-step AML session was closed via [Symbol.asyncDispose]")
