/**
 * An automated walk through the example, with nothing outside this process: it boots the app on a free
 * port over a throwaway database, drives it over HTTP, and checks what happened. `npm run smoke`.
 */
import assert from "node:assert/strict"
import { mkdtempSync, rmSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { createHttpPipeClient, type PipeClient, type PipeRun } from "@we-are-singular/pipes"
import { PaymentGateway } from "./adapters/gateway.js"
import { startApp } from "./server.js"
import { Claim } from "./workflows/spec.js"

const TOKEN = "smoke-token"
const directory = mkdtempSync(join(tmpdir(), "pipes-fastify-sqlite-"))
const gateway = new PaymentGateway()
const announced: string[] = []
const expense = await startApp({
  database: { sqlite: join(directory, "claims.db") },
  token: TOKEN,
  gateway,
  // Nowhere to send email from a test: keep the messages and count them at the end.
  deliver: async (email, message) => {
    announced.push(`${email}: ${message}`)
  },
  logger: { level: "silent" },
})

try {
  await expense.app.listen({ host: "127.0.0.1", port: 0 })
  const origin = expense.app.listeningOrigin
  // Any `PipeClient` would do here. The remote one shows that everything below also works from
  // another process.
  const api = createHttpPipeClient({ baseUrl: `${origin}/pipes/v1`, token: TOKEN })

  /** What `POST /claims` answers with. */
  interface Created {
    readonly id: string
    readonly runId: string
    readonly status: string
  }
  const post = async <T>(path: string, body: unknown): Promise<{ status: number; body: T }> => {
    const response = await fetch(`${origin}${path}`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    })
    return { status: response.status, body: (await response.json()) as T }
  }
  const claim = (id: string, amountCents: number, employeeId = "emp-1") => ({
    id,
    employeeId,
    employeeEmail: `${employeeId}@example.test`,
    amountCents,
    purpose: "Team lunch",
  })

  // --- The control plane is reachable only with the token, liveness excepted ------------------
  assert.equal((await fetch(`${origin}/pipes/v1/workflows`)).status, 401)
  assert.equal((await fetch(`${origin}/pipes/v1/health`)).status, 200)
  console.info("ok  the control plane wants the bearer token; /health does not")

  // --- A claim over the limit parks for a manager, and a decision wakes it --------------------
  let sent = await post<Created>("/claims", claim("claim-large", 250_00))
  assert.equal(sent.status, 201)
  const largeRun = sent.body.runId
  let run = await untilRun(api, largeRun, r => r.status === "waiting", "the claim to park for approval")
  assert.equal(run.currentStep, "approve")
  assert.equal(run.waiting?.signal, "manager_decision")
  assert.equal(Claim.parse(run.state).status, "awaiting_approval")

  // The same request again is the same claim, not a second run of it.
  sent = await post<Created>("/claims", claim("claim-large", 250_00))
  assert.equal(sent.status, 200)
  assert.equal(sent.body.runId, largeRun)

  sent = await post("/claims/claim-large/decisions", { approved: true, by: "ada", note: "Fine by me" })
  assert.equal(sent.status, 200)
  run = await api.waitForRun(largeRun)
  assert.equal(run.status, "completed")
  assert.deepEqual(Claim.parse(run.state), {
    ...claim("claim-large", 250_00),
    status: "paid",
    decisions: [{ by: "ada", approved: true, note: "Fine by me" }],
    paymentAttempts: 1,
  })
  assert.equal(run.metrics.counters.centsPaid, 250_00)
  console.info("ok  a large claim waited for a manager, then was paid")

  // --- A claim within the limit is paid without asking, and derived state cannot be spoofed ---
  sent = await post<Created>("/claims", {
    ...claim("claim-small", 45_50),
    status: "paid",
    decisions: [{ by: "attacker", approved: true }],
    paymentAttempts: 99,
  })
  assert.equal(sent.status, 201)
  assert.equal(sent.body.status, "screening")
  run = await api.waitForRun(sent.body.runId)
  assert.equal(Claim.parse(run.state).status, "paid")
  assert.deepEqual(Claim.parse(run.state).decisions, [{ by: "policy", approved: true }])
  assert.equal(Claim.parse(run.state).paymentAttempts, 1)
  const lateDecision = await post<{ error: { code: string; message: string } }>("/claims/claim-small/decisions", {
    approved: true,
    by: "ada",
  })
  assert.equal(lateDecision.status, 410)
  assert.equal(lateDecision.body.error.code, "run_finished")
  const conflictingClaim = await post<{ error: { code: string; message: string } }>(
    "/claims",
    claim("claim-small", 99_99)
  )
  assert.equal(conflictingClaim.status, 409)
  assert.equal(conflictingClaim.body.error.code, "idempotency_conflict")
  console.info("ok  a small claim skipped the approval step, ignored spoofed fields, and mapped PipeError")

  // --- A decision that arrives before the run reaches its wait is kept, not lost --------------
  sent = await post<Created>("/claims", claim("claim-early", 300_00))
  const earlyRun = sent.body.runId
  sent = await post("/claims/claim-early/decisions", { approved: true, by: "grace" })
  assert.equal(sent.status, 202)
  assert.equal(Claim.parse((await api.waitForRun(earlyRun)).state).status, "paid")
  console.info("ok  a decision sent before the run parked was delivered once it did")

  // --- A rejected claim ends without a payment -----------------------------------------------
  sent = await post<Created>("/claims", claim("claim-rejected", 800_00))
  const rejectedRun = sent.body.runId
  await untilRun(api, rejectedRun, r => r.status === "waiting", "the claim to park for approval")
  await post("/claims/claim-rejected/decisions", { approved: false, by: "ada" })
  run = await api.waitForRun(rejectedRun)
  assert.equal(run.status, "completed")
  assert.equal(Claim.parse(run.state).status, "rejected")
  console.info("ok  a rejected claim completed without paying")

  // --- A provider blip is retried, and the retries are on the record -------------------------
  gateway.flake("claim-flaky", 2)
  sent = await post<Created>("/claims", claim("claim-flaky", 60_00))
  const flakyRun = sent.body.runId
  run = await api.waitForRun(flakyRun)
  assert.equal(Claim.parse(run.state).status, "paid")
  assert.equal(Claim.parse(run.state).paymentAttempts, 3)
  const payAttempts = (await api.listSteps(flakyRun, { limit: 100 })).data.filter(step => step.stepId === "pay")
  assert.deepEqual(
    payAttempts.map(step => [step.attempt, step.directive]),
    [
      [1, "retry"],
      [2, "retry"],
      [3, "next"],
    ]
  )
  console.info("ok  two failed payments were retried, then the third went through")

  // --- A declined card is final, and retrying the run is a new run linked to the old ---------
  gateway.decline("claim-declined")
  sent = await post<Created>("/claims", claim("claim-declined", 70_00))
  const declinedRun = sent.body.runId
  run = await api.waitForRun(declinedRun)
  assert.equal(run.status, "failed")
  assert.equal(run.error?.code, "payment_declined")
  const retried = await api.retry(declinedRun)
  assert.notEqual(retried.id, declinedRun)
  assert.equal(retried.retriedFromRunId, declinedRun)
  assert.equal((await api.waitForRun(retried.id)).status, "failed")
  console.info("ok  a declined payment failed the run at once; a retry is a new, linked run")

  // --- A canceled claim can be picked back up ------------------------------------------------
  sent = await post<Created>("/claims", claim("claim-canceled", 220_00))
  const canceledRun = sent.body.runId
  await untilRun(api, canceledRun, r => r.status === "waiting", "the claim to park for approval")
  assert.equal((await api.cancel(canceledRun)).status, "canceled")
  const resumed = await api.retry(canceledRun)
  await untilRun(api, resumed.id, r => r.status === "waiting", "the retried claim to park again")
  await post("/claims/claim-canceled/decisions", { approved: true, by: "ada" })
  assert.equal(Claim.parse((await api.waitForRun(resumed.id)).state).status, "paid")
  console.info("ok  a canceled claim was retried and then paid")

  // --- Two claims from one employee take turns; the lock is per employee ---------------------
  gateway.takes(300)
  const first = (await post<Created>("/claims", claim("claim-a", 10_00, "emp-2"))).body
  const second = (await post<Created>("/claims", claim("claim-b", 10_00, "emp-2"))).body
  const other = (await post<Created>("/claims", claim("claim-c", 10_00, "emp-3"))).body
  for (const { runId } of [first, second, other]) await api.waitForRun(runId)
  gateway.takes(0)
  const started = async (runId: string) => Date.parse((await api.listSteps(runId, { limit: 100 })).data[0]!.startedAt)
  // When the last of a run's steps ended. Every attempt of a finished run has an end time.
  const ended = async (runId: string) =>
    Math.max(
      ...(await api.listSteps(runId, { limit: 100 })).data.flatMap(step =>
        step.finishedAt === null ? [] : [Date.parse(step.finishedAt)]
      )
    )
  const [aFirst, bFirst] = [await started(first.runId), await started(second.runId)]
  const [earlier, later] = aFirst < bFirst ? [first, second] : [second, first]
  assert.ok((await started(later.runId)) >= (await ended(earlier.runId)), "claims of one employee overlapped")
  // A different employee is not held up: their claim ran while the other two took turns.
  assert.ok((await ended(other.runId)) < (await ended(later.runId)))
  console.info("ok  claims of one employee took turns while another employee's went ahead")

  // --- Only the claims that were paid were announced, and every session was closed -----------
  assert.equal(announced.length, 8)
  assert.ok(announced.every(message => message.includes("is paid")))
  assert.equal(gateway.openSessions, 0)
  console.info("ok  the eight paid claims were announced; every payment session was closed")
} finally {
  await expense.close()
  rmSync(directory, { recursive: true, force: true })
}

/** Re-read the run until `predicate` holds, and fail if it does not within a reasonable time. */
async function untilRun(
  client: PipeClient,
  runId: string,
  predicate: (run: PipeRun) => boolean,
  what: string
): Promise<PipeRun> {
  for (const deadline = Date.now() + 30_000; ; await new Promise(resolve => setTimeout(resolve, 50))) {
    const run = await client.getRun(runId)
    if (predicate(run)) return run
    if (Date.now() > deadline) {
      throw new Error(`Gave up waiting for ${what}: the run is ${run.status} on ${run.currentStep}.`)
    }
  }
}
