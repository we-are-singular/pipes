/**
 * The inbox from report to changelog, with nothing outside this process: a model that answers from a
 * function, and an OpenCode server with no agent behind it. The real SDKs talk to both. `npm run smoke`.
 */
import assert from "node:assert/strict"
import { createOpencodeClient } from "@opencode-ai/sdk"
import type { LanguageModel } from "ai"
import { type PipeClient, type PipeRun } from "@we-are-singular/pipes"
import { fakeModel } from "./adapters/fake-model.js"
import { fakeOpencode, type FakeOpencode } from "./adapters/fake-opencode.js"
import { startInbox } from "./server.js"
import { Report, Triage } from "./workflows/spec.js"

/** What the stand-in model makes of a prompt, going by how the steps write them. */
function say(prompt: string): Record<string, unknown> {
  if (prompt.startsWith("Support report:\n")) {
    return Triage.parse({
      severity: /data loss/i.test(prompt) ? "high" : "low",
      area: /login|password/i.test(prompt) ? "auth" : "billing",
      needsCodeChange: !/how do i/i.test(prompt),
    })
  }
  if (prompt.startsWith("Change made:\n")) return { entry: `- ${prompt.slice("Change made:\n".length)}` }
  throw new Error(`The stand-in model has no answer for a prompt starting "${prompt.slice(0, 24)}".`)
}

/** A worker whose two SDKs are the stand-ins, and a way to file reports on it. */
async function start(model: LanguageModel, opencode: FakeOpencode) {
  const server = await startInbox({
    model,
    opencode: createOpencodeClient({ baseUrl: "http://opencode.test", fetch: opencode.fetch }),
    database: { sqlite: ":memory:" },
    logger: { level: "silent" },
  })
  const report = (id: string, text: string) => server.client.trigger("bug-report", { state: { id, text } })
  return { server, report }
}

/** `[semantic attempt, infrastructure attempt, how it ended, what it recorded]` for each row of one step. */
async function attemptsOf(client: PipeClient, runId: string, stepId: string): Promise<unknown[][]> {
  const steps = (await client.listSteps(runId, { limit: 100 })).data.filter(step => step.stepId === stepId)
  return steps.map(step => [step.attempt, step.infraAttempt, step.status, step.metrics?.spans?.[0]?.name ?? null])
}

/** Re-read the run until `predicate` holds, and fail if it does not within a reasonable time. */
async function untilRun(
  client: PipeClient,
  runId: string,
  predicate: (run: PipeRun) => boolean,
  what: string
): Promise<PipeRun> {
  for (const deadline = Date.now() + 30_000; ; await new Promise(resolve => setTimeout(resolve, 20))) {
    const run = await client.getRun(runId)
    if (predicate(run)) return run
    if (Date.now() > deadline)
      throw new Error(`Gave up waiting for ${what}: the run is ${run.status} on ${run.currentStep}.`)
  }
}

// --- A report that needs a code change goes through all three steps, each recording what it used -------
{
  const opencode = fakeOpencode({ answer: () => "Pinned the auth redirect to the session cookie." })
  const { server, report } = await start(fakeModel(say), opencode)
  try {
    const { run } = await report("INC-1", "Login breaks on Safari after the password reset")
    const done = await server.client.waitForRun(run.id)

    assert.equal(done.status, "completed")
    assert.deepEqual(Report.parse(done.state), {
      id: "INC-1",
      text: "Login breaks on Safari after the password reset",
      severity: "low",
      area: "auth",
      change: "Pinned the auth redirect to the session cookie.",
      changelog: "- Pinned the auth redirect to the session cookie.",
      status: "fixed",
    })
    // Three calls in all: two to the model, one to the coding agent, their tokens counted alike.
    assert.equal(done.metrics.counters.calls, 3)
    assert.ok((done.metrics.counters.inputTokens ?? 0) > 0)
    assert.deepEqual(await attemptsOf(server.client, run.id, "triage"), [[1, 1, "succeeded", "ai.generateText"]])
    assert.deepEqual(await attemptsOf(server.client, run.id, "fix"), [[1, 1, "succeeded", "opencode.prompt"]])
    console.info("ok  a model triaged the report, a coding agent fixed it, and both reported what they used")
  } finally {
    await server.stop()
  }
}

// --- One that only needs an answer ends at the triage ----------------------------------------------
{
  const opencode = fakeOpencode({ answer: () => "never asked" })
  const { server, report } = await start(fakeModel(say), opencode)
  try {
    const { run } = await report("INC-2", "How do I export my invoices as CSV?")
    const done = await server.client.waitForRun(run.id)

    assert.equal(Report.parse(done.state).status, "answered")
    assert.equal(done.metrics.counters.calls, 1)
    console.info("ok  a question ended at the triage, with the coding agent never started")
  } finally {
    await server.stop()
  }
}

// --- A model call that fails is retried by the step, and every attempt is on the record ---------------
{
  const opencode = fakeOpencode({ answer: () => "Cached the session lookup." })
  const { server, report } = await start(fakeModel(say, { failFirstCalls: 1 }), opencode)
  try {
    const { run } = await report("INC-3", "Password reset emails arrive twice")
    const done = await server.client.waitForRun(run.id)

    assert.equal(done.status, "completed")
    // A thrown error is an infrastructure retry, so that is the counter that moves. A `retry()`
    // returned by the step would be a semantic one, and would move the other.
    assert.deepEqual(await attemptsOf(server.client, run.id, "triage"), [
      [1, 1, "failed", null],
      [1, 2, "succeeded", "ai.generateText"],
    ])
    // The failed call reported nothing, so it is not counted.
    assert.equal(done.metrics.counters.calls, 3)
    console.info("ok  a failed model call was retried by the step, and both attempts are on the record")
  } finally {
    await server.stop()
  }
}

// --- A cancel tells the coding agent to stop, and does not only stop waiting for it ------------------
{
  const opencode = fakeOpencode({ answer: () => "never reached", hangOn: /INC-4/ })
  const { server, report } = await start(fakeModel(say), opencode)
  try {
    const { run } = await report("INC-4", "Data loss when a login session expires mid-save")
    await untilRun(server.client, run.id, r => r.status === "running" && r.currentStep === "fix", "the agent to start")

    await server.client.cancel(run.id)
    const canceled = await server.client.waitForRun(run.id)

    assert.equal(canceled.status, "canceled")
    assert.equal(canceled.error, null)
    assert.equal(opencode.stopped.length, 1)
    console.info("ok  a cancel told the coding agent to stop, and the run ended canceled")
  } finally {
    await server.stop()
  }
}
