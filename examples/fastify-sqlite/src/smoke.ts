/**
 * An automated walk through the example, with nothing outside this process: it boots the app on a free
 * port over a throwaway database, drives it over HTTP, and checks what happened. `npm run smoke`.
 */
import assert from "node:assert/strict"
import { mkdtempSync, rmSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { PipeClient } from "@we-are-singular/pipes"
import { PaymentGateway } from "./adapters/gateway.js"
import { startApp } from "./server.js"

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
  // Typed directly from `typeof expense.server`, so remote HTTP calls carry compile-time workflow and state types.
  const api = PipeClient.http<typeof expense.server>({ baseUrl: `${origin}/pipes/v1`, token: TOKEN })

  const waitUntilParked = (runId: string) =>
    api.waitForRun(runId, { until: r => r.status === "waiting", timeoutMs: 30_000, pollIntervalMs: 50 })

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
  const largeClaim = claim("claim-large", 250_00)
  let sent = await post<Created>("/claims", largeClaim)
  assert.equal(sent.status, 201)
  const largeRun = sent.body.runId
  let run = await waitUntilParked(largeRun)
  assert.equal(run.currentStep, "approve")
  assert.equal(run.waiting?.signal, "manager_decision")
  assert.equal(run.state.status, "awaiting_approval")
  assert.deepEqual(run.input, largeClaim)
  assert.equal(run.output, null)

  // The same request again is the same claim, not a second run of it.
  sent = await post<Created>("/claims", largeClaim)
  assert.equal(sent.status, 200)
  assert.equal(sent.body.runId, largeRun)

  sent = await post("/claims/claim-large/decisions", { approved: true, by: "ada", note: "Fine by me" })
  assert.equal(sent.status, 200)
  run = await api.waitForRun(largeRun)
  assert.equal(run.status, "completed")
  assert.deepEqual(run.input, largeClaim)
  assert.deepEqual(run.output, {
    claimId: "claim-large",
    recipient: "emp-1@example.test",
    receiptId: "receipt-claim-large",
    status: "paid",
  })
  assert.deepEqual(run.state, {
    employeeId: "emp-1",
    status: "paid",
    decisions: [{ by: "ada", approved: true, note: "Fine by me" }],
    paymentAttempts: 1,
    receiptId: "receipt-claim-large",
  })
  // `approve.run()` executed once; the signal resumed directly into `approve.pipe()`.
  assert.equal(run.metrics.counters.approvalRequests, 1)
  assert.equal(run.metrics.counters.centsPaid, 250_00)

  // Verify UI-ready `PipeRun` and clean `StepAttemptRecord` payloads over both `PipeClient.http` and raw `/pipes/v1`.
  const largeSteps = (await api.listSteps(largeRun, { limit: 100 })).data
  const byStep = new Map(largeSteps.map(step => [step.stepId, step]))
  assert.deepEqual(byStep.get("screen")?.input, largeClaim)
  assert.deepEqual(byStep.get("screen")?.output, { claim: largeClaim, needsManager: true, policyViolation: null })
  assert.deepEqual(byStep.get("approve")?.output, { claim: largeClaim, summary: '$250.00 for "Team lunch"' })
  assert.deepEqual(byStep.get("pay")?.output, {
    claim: largeClaim,
    receiptId: "receipt-claim-large",
    outcome: "paid",
  })
  assert.deepEqual(byStep.get("notify")?.output, run.output)
  const rawStepsRes = await fetch(`${origin}/pipes/v1/runs/${largeRun}/steps`, {
    headers: { Authorization: `Bearer ${TOKEN}` },
  })
  assert.equal(rawStepsRes.status, 200)
  const rawStepsBody = (await rawStepsRes.json()) as { data: Array<Record<string, unknown>> }
  assert.ok(rawStepsBody.data.every(row => !("outcome" in row)))
  console.info("ok  a large claim waited for a manager (`run` ran once), then was paid with clean ledger payloads")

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
  assert.equal(run.state.status, "paid")
  assert.deepEqual(run.state.decisions, [{ by: "policy", approved: true }])
  assert.equal(run.state.paymentAttempts, 1)
  assert.deepEqual(run.output, {
    claimId: "claim-small",
    recipient: "emp-1@example.test",
    receiptId: "receipt-claim-small",
    status: "paid",
  })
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

  // --- A policy violation fails via `fail()` with an atomic state patch and preserved output ---
  const payrollClaim = { ...claim("claim-payroll", 50_00), employeeEmail: "emp-1@payroll.test" }
  sent = await post<Created>("/claims", payrollClaim)
  assert.equal(sent.status, 201)
  run = await api.waitForRun(sent.body.runId)
  assert.equal(run.status, "failed")
  assert.equal(run.error?.code, "not_payable")
  assert.equal(run.state.status, "rejected")
  const [screenAttempt] = (await api.listSteps(sent.body.runId, { limit: 10 })).data
  assert.equal(screenAttempt?.directive, "fail")
  assert.deepEqual(screenAttempt?.output, {
    claim: payrollClaim,
    needsManager: false,
    policyViolation: "Employees are paid through payroll, not expenses.",
  })
  console.info("ok  a payroll policy violation committed its state patch atomically via fail()")

  // --- A decision sent immediately after creation is kept, not lost ---------------------------
  sent = await post<Created>("/claims", claim("claim-early", 300_00))
  const earlyRun = sent.body.runId
  sent = await post("/claims/claim-early/decisions", { approved: true, by: "grace" })
  // Buffers (202) if sent before the worker parks, or delivers (200) if the fast SQLite worker already parked.
  assert.ok(sent.status === 202 || sent.status === 200, `expected 202 or 200, got ${sent.status}`)
  assert.equal((await api.waitForRun(earlyRun)).state.status, "paid")
  console.info("ok  a decision sent immediately after creation was delivered without race loss")

  // --- A rejected claim ends without a payment -----------------------------------------------
  sent = await post<Created>("/claims", claim("claim-rejected", 800_00))
  const rejectedRun = sent.body.runId
  await waitUntilParked(rejectedRun)
  await post("/claims/claim-rejected/decisions", { approved: false, by: "ada" })
  run = await api.waitForRun(rejectedRun)
  assert.equal(run.status, "completed")
  assert.equal(run.state.status, "rejected")
  assert.deepEqual(run.output, {
    claim: claim("claim-rejected", 800_00),
    summary: '$800.00 for "Team lunch"',
  })
  console.info("ok  a rejected claim completed without paying")

  // --- A provider blip is retried, and the retries are on the record -------------------------
  gateway.flake("claim-flaky", 2)
  sent = await post<Created>("/claims", claim("claim-flaky", 60_00))
  const flakyRun = sent.body.runId
  run = await api.waitForRun(flakyRun)
  assert.equal(run.state.status, "paid")
  assert.equal(run.state.paymentAttempts, 3)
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

  // --- A declined card fails via `fail()` with atomic state patch; retry replays primer input -
  gateway.decline("claim-declined")
  const declinedClaim = claim("claim-declined", 70_00)
  sent = await post<Created>("/claims", declinedClaim)
  const declinedRun = sent.body.runId
  run = await api.waitForRun(declinedRun)
  assert.equal(run.status, "failed")
  assert.equal(run.error?.code, "payment_declined")
  assert.equal(run.state.status, "declined")
  assert.equal(run.state.paymentAttempts, 1)
  const declinedPay = (await api.listSteps(declinedRun, { limit: 100 })).data.find(step => step.stepId === "pay")
  assert.equal(declinedPay?.directive, "fail")
  assert.deepEqual(declinedPay?.output, {
    claim: declinedClaim,
    receiptId: null,
    outcome: "declined",
    reason: "Card declined by the issuing bank.",
  })
  const retried = await api.retry(declinedRun)
  assert.notEqual(retried.id, declinedRun)
  assert.equal(retried.retriedFromRunId, declinedRun)
  assert.equal(retried.currentStep, "pay")
  // Retrying a failed run defaults `startAt` to the failed step (`pay`) and replays its last recorded `input`.
  assert.deepEqual(retried.input, { claim: declinedClaim, summary: "Auto-approved within policy limit" })
  assert.equal((await api.waitForRun(retried.id)).status, "failed")
  console.info("ok  a declined payment failed atomically via fail(); retry replayed pay's last input")

  // --- A canceled claim can be picked back up ------------------------------------------------
  sent = await post<Created>("/claims", claim("claim-canceled", 220_00))
  const canceledRun = sent.body.runId
  await waitUntilParked(canceledRun)
  assert.equal((await api.cancel(canceledRun)).status, "canceled")
  const resumed = await api.retry(canceledRun)
  await waitUntilParked(resumed.id)
  await post("/claims/claim-canceled/decisions", { approved: true, by: "ada" })
  assert.equal((await api.waitForRun(resumed.id)).state.status, "paid")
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
