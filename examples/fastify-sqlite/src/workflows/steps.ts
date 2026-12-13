import { NonRetriableError } from "@we-are-singular/pipes"
import { PaymentDeclined } from "../adapters/gateway.js"
import { claim, Decision } from "./spec.js"

/** Claims up to this are paid without asking anyone. */
const AUTO_APPROVE_LIMIT_CENTS = 200_00

const screen = claim.step("screen", {
  run: ({ state }) => {
    if (state.employeeEmail.endsWith("@payroll.test")) {
      // Nothing about this changes with time, so there is nothing to retry: the run fails here.
      throw new NonRetriableError("Employees are paid through payroll, not expenses.", { code: "not_payable" })
    }
    return { needsManager: state.amountCents > AUTO_APPROVE_LIMIT_CENTS }
  },
  decide: ({ output, next, goto }) => {
    if (output.needsManager) return next({ status: "awaiting_approval" })
    // Small enough to pay as asked: skip `approve`, and record why on the way past.
    return goto("pay", {
      note: "Within the automatic limit",
      patch: { status: "approved", decisions: [{ by: "policy", approved: true }] },
    })
  },
})

const approve = claim.step("approve", {
  run: ({ signalName, signalData, waitFor, next, done, logger }) => {
    // A step that waits runs twice. The first time it parks; the second, it wakes with the signal.
    if (signalName !== "manager_decision") {
      return waitFor("manager_decision", { patch: { status: "awaiting_approval" } })
    }
    // The payload was checked against the schema before this run started. Parsing again only types it.
    const decision = Decision.parse(signalData)
    logger.info("Manager decided", { by: decision.by, approved: decision.approved })
    const recorded = {
      by: decision.by,
      approved: decision.approved,
      ...(decision.note ? { note: decision.note } : {}),
    }
    // A draft recipe edits state in place; Immer records exactly what changed.
    return decision.approved
      ? next(draft => {
          draft.status = "approved"
          draft.decisions.push(recorded)
        })
      : done(draft => {
          draft.status = "rejected"
          draft.decisions.push(recorded)
        })
  },
})

const pay = claim.step("pay", {
  maxAttempts: 3,
  // Three failed attempts in a row park the claim until someone looks into it and says to carry on.
  onExhausted: { waitFor: "payment_resumed" },
  run: async ({ state, ctx, attempt, signalName, signal, next, retry, recordMetrics, logger }) => {
    if (signalName === "payment_resumed") logger.info("Trying the payment again after a nudge")
    const startedAt = performance.now()
    try {
      const receipt = await ctx.payments.send(
        { reference: state.id, amountCents: state.amountCents },
        // Aborted when the run is canceled, the step times out, or the worker shuts down.
        { signal }
      )
      recordMetrics({
        counters: { centsPaid: state.amountCents, payments: 1 },
        spans: [{ name: "payments.send", durationMs: Math.round(performance.now() - startedAt) }],
        meta: { receiptId: receipt.receiptId },
      })
      return next(draft => {
        draft.status = "paid"
        draft.paymentAttempts += 1
      })
    } catch (error) {
      if (error instanceof PaymentDeclined) {
        // The provider said no. Waiting will not change the answer, so stop here.
        throw new NonRetriableError(`Payment declined: ${error.message}`, { code: "payment_declined" })
      }
      // Anything else may be a blip at the provider. Ask to run this step again in a second. `maxAttempts`
      // above bounds how many times that is allowed before `onExhausted` takes over.
      return retry({
        note: `Payment attempt ${attempt} failed: ${error instanceof Error ? error.message : String(error)}`,
        delayMs: 1_000,
        patch: draft => {
          draft.paymentAttempts += 1
        },
      })
    }
  },
})

const notify = claim.step("notify", {
  run: async ({ state, ctx, next }) => {
    const amount = (state.amountCents / 100).toFixed(2)
    await ctx.notify(state.employeeEmail, `Claim ${state.id} is ${state.status}: $${amount}.`)
    // Past the last step, `next` completes the run.
    return next()
  },
})

/** What the worker registers. */
export const claimWorkflow = claim.build([screen, approve, pay, notify])
