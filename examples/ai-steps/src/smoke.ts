/**
 * The inbox from report to changelog, with nothing outside this process: a model that answers from a
 * function, and an OpenCode server with no agent behind it. The real SDKs talk to both. `npm run smoke`.
 */
import assert from "node:assert/strict"
import { createOpencodeClient } from "@opencode-ai/sdk"
import type { LanguageModel } from "ai"
import { fakeModel } from "./adapters/fake-model.js"
import { fakeOpencode, type FakeOpencode } from "./adapters/fake-opencode.js"
import { startInbox, type InboxServer } from "./server.js"
import { inboxWorkflow, Triage } from "./workflows/inbox.js"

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
  let setups = 0
  const server = await startInbox({
    model,
    opencode: createOpencodeClient({ baseUrl: "http://opencode.test", fetch: opencode.fetch }),
    database: { sqlite: ":memory:" },
    logger: { level: "silent" },
    onSetup: () => {
      setups += 1
    },
  })
  const report = (id: string, text: string) =>
    server.client.trigger(inboxWorkflow.id, { input: { id, text }, externalKey: id })
  return { server, report, getSetups: () => setups }
}

/** `[semantic attempt, infrastructure attempt, how it ended, what it recorded]` for each row of one step. */
async function attemptsOf(client: InboxServer["client"], runId: string, stepId: string): Promise<unknown[][]> {
  const steps = (await client.listSteps(runId, { limit: 100 })).data.filter(step => step.stepId === stepId)
  return steps.map(step => [step.attempt, step.infraAttempt, step.status, step.metrics?.spans?.[0]?.name ?? null])
}

// --- A report that needs a code change goes through all three steps, each recording what it used -------
{
  const opencode = fakeOpencode({ answer: () => "Pinned the auth redirect to the session cookie." })
  const { server, report, getSetups } = await start(fakeModel(say), opencode)
  try {
    const { run } = await report("INC-1", "Login breaks on Safari after the password reset")
    const done = await server.client.waitForRun(run.id)

    assert.equal(done.status, "completed")
    assert.deepEqual(done.input, { id: "INC-1", text: "Login breaks on Safari after the password reset" })
    assert.deepEqual(done.output, { entry: "- Pinned the auth redirect to the session cookie." })
    assert.deepEqual(done.state, {
      id: "INC-1",
      text: "Login breaks on Safari after the password reset",
      severity: "low",
      area: "auth",
      change: "Pinned the auth redirect to the session cookie.",
      status: "fixed",
    })
    // Outer two-tier `defineContext` setup ran once across all three executed steps.
    assert.equal(getSetups(), 1)
    // Three calls in all: two to the model, one to the coding agent, their tokens counted alike.
    assert.equal(done.metrics.counters.calls, 3)
    assert.ok((done.metrics.counters.inputTokens ?? 0) > 0)
    const steps = (await server.client.listSteps(run.id, { limit: 100 })).data
    const byStep = new Map(steps.map(step => [step.stepId, step]))
    assert.deepEqual(byStep.get("triage")?.input, done.input)
    assert.deepEqual(byStep.get("triage")?.output, {
      id: "INC-1",
      severity: "low",
      area: "auth",
      needsCodeChange: true,
    })
    assert.deepEqual(byStep.get("fix")?.output, { change: "Pinned the auth redirect to the session cookie." })
    assert.deepEqual(byStep.get("changelog")?.output, done.output)
    assert.deepEqual(await attemptsOf(server.client, run.id, "triage"), [[1, 1, "succeeded", "ai.generateText"]])
    assert.deepEqual(await attemptsOf(server.client, run.id, "fix"), [[1, 1, "succeeded", "opencode.prompt"]])
    console.info("ok  a model triaged the report, a coding agent fixed it, and both reported clean I/O and metrics")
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

    assert.equal(done.state.status, "answered")
    assert.deepEqual(done.output, {
      id: "INC-2",
      severity: "low",
      area: "billing",
      needsCodeChange: false,
    })
    assert.equal(done.metrics.counters.calls, 1)
    console.info("ok  a question ended at the triage, with the coding agent never started")
  } finally {
    await server.stop()
  }
}

// --- A model call that fails is retried by the step, and every attempt is on the record ---------------
{
  const opencode = fakeOpencode({ answer: () => "Cached the session lookup." })
  const { server, report, getSetups } = await start(fakeModel(say, { failFirstCalls: 1 }), opencode)
  try {
    const { run } = await report("INC-3", "Password reset emails arrive twice")
    const done = await server.client.waitForRun(run.id)

    assert.equal(done.status, "completed")
    assert.equal(getSetups(), 1)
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
    await server.client.waitForRun(run.id, {
      until: r => r.status === "running" && r.currentStep === "fix",
      timeoutMs: 30_000,
      pollIntervalMs: 20,
    })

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
