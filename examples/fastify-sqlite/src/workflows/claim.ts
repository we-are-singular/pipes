import { defineWorkflow, NonRetriableError } from "@we-are-singular/pipes"
import { z } from "zod"
import { PaymentDeclined } from "../adapters/gateway.js"

/** Claims up to this are paid without asking anyone. */
const AUTO_APPROVE_LIMIT_CENTS = 200_00

/** One person's answer to `waitFor("manager_decision")`. Also what the decide route accepts. */
export const Decision = z.object({
  by: z.string(),
  approved: z.boolean(),
  note: z.string().optional(),
})

export type Decision = z.infer<typeof Decision>

/** The whole run's state, which is also what the app accepts as a new claim. Pipes fills the defaults. */
export const Claim = z.object({
  id: z.string(),
  employeeId: z.string(),
  employeeEmail: z.string(),
  amountCents: z.number().int().positive(),
  purpose: z.string().min(3, "Say what the claim was for."),
  status: z.enum(["screening", "awaiting_approval", "approved", "rejected", "paid"]).default("screening"),
  decisions: z.array(Decision).default([]),
  paymentAttempts: z.number().int().nonnegative().default(0),
})

export type Claim = z.infer<typeof Claim>

/**
 * Expense-claim workflow: screens against policy, waits for a manager above the auto-approve limit,
 * pays through the per-attempt payment session on `ctx`, and notifies the employee.
 */
export const claimWorkflow = defineWorkflow({
  id: "expense-claim",
  state: Claim,
  signals: { manager_decision: Decision },
  // One claim per employee at a time. A second one waits until the first parks on its approval or ends.
  concurrencyKey: state => state.employeeId,
  maxTransitions: 20,
  steps: ({ step }) => [
    step("screen", {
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
    }),

    step("approve", {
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
    }),

    step("pay", {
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
    }),

    step("notify", {
      run: async ({ state, ctx, next }) => {
        const amount = (state.amountCents / 100).toFixed(2)
        await ctx.notify(state.employeeEmail, `Claim ${state.id} is ${state.status}: $${amount}.`)
        // Past the last step, `next` completes the run.
        return next()
      },
    }),
  ],
})
