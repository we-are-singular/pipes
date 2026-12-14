import { defineWorkflow } from "@we-are-singular/pipes"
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

/** Immutable primer `input` submitted when creating a claim (`POST /claims` -> `screen.input`). */
export const ClaimSubmission = z.object({
  id: z.string(),
  employeeId: z.string(),
  employeeEmail: z.string(),
  amountCents: z.number().int().positive(),
  purpose: z.string().min(3, "Say what the claim was for."),
})

export type ClaimSubmission = z.infer<typeof ClaimSubmission>

/** Output of `screen` handed linearly into `approve.input`. */
export const ScreeningResult = z.object({
  claim: ClaimSubmission,
  needsManager: z.boolean(),
  policyViolation: z.string().nullable(),
})

export type ScreeningResult = z.infer<typeof ScreeningResult>

/** Approved payment order handed from `approve.output` (or `screen`'s `goto`) into `pay.input`. */
export const PaymentOrder = z.object({
  claim: ClaimSubmission,
  summary: z.string(),
})

export type PaymentOrder = z.infer<typeof PaymentOrder>

/** Structured result of one payment attempt, handed linearly from `pay.output` into `notify.input`. */
export const PaymentAttempt = z.object({
  claim: ClaimSubmission,
  receiptId: z.string().nullable(),
  outcome: z.enum(["paid", "declined", "transient_error"]),
  reason: z.string().optional(),
})

export type PaymentAttempt = z.infer<typeof PaymentAttempt>

/** Final workflow output produced by `notify` and persisted on `PipeRun.output`. */
export const NotificationReceipt = z.object({
  claimId: z.string(),
  recipient: z.string(),
  receiptId: z.string().nullable(),
  status: z.string(),
})

export type NotificationReceipt = z.infer<typeof NotificationReceipt>

/** Mutable workflow state: tracks derived lifecycle fields, manager decisions, and payment attempts. */
export const Claim = z.object({
  status: z.enum(["screening", "awaiting_approval", "approved", "rejected", "declined", "paid"]).default("screening"),
  decisions: z.array(Decision).default([]),
  paymentAttempts: z.number().int().nonnegative().default(0),
  receiptId: z.string().optional(),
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
  maxTransitions: 20,
  steps: ({ step }) => [
    step("screen", {
      input: ClaimSubmission,
      output: ScreeningResult,
      run: ({ input }) => ({
        claim: input,
        needsManager: input.amountCents > AUTO_APPROVE_LIMIT_CENTS,
        policyViolation: input.employeeEmail.endsWith("@payroll.test")
          ? "Employees are paid through payroll, not expenses."
          : null,
      }),
      pipe: ({ output, next, goto, fail }) => {
        if (output.policyViolation) {
          // Commit the terminal rejection status and fail immediately; `output` stays on the attempt record.
          return fail(output.policyViolation, {
            code: "not_payable",
            patch: { status: "rejected" },
            note: "Rejected by payroll policy",
          })
        }
        if (output.needsManager) return next({ status: "awaiting_approval" })
        // Small enough to pay as asked: jump straight to `pay` with a compile-time checked `PaymentOrder`.
        return goto("pay", {
          input: { claim: output.claim, summary: "Auto-approved within policy limit" },
          note: "Within the automatic limit",
          patch: { status: "approved", decisions: [{ by: "policy", approved: true }] },
        })
      },
    }),

    step("approve", {
      input: ScreeningResult,
      output: PaymentOrder,
      run: ({ input, recordMetrics }) => {
        // Executes once before `pipe` parks on `waitFor("manager_decision")`. Waking with a signal
        // re-enters `pipe` directly with this saved `output` instead of re-running `run`.
        recordMetrics({ counters: { approvalRequests: 1 } })
        const dollars = (input.claim.amountCents / 100).toFixed(2)
        return {
          claim: input.claim,
          summary: `$${dollars} for "${input.claim.purpose}"`,
        }
      },
      pipe: ({ output, signalName, signalData, waitFor, next, done, logger }) => {
        if (signalName !== "manager_decision") {
          return waitFor("manager_decision", {
            patch: { status: "awaiting_approval" },
            meta: { summary: output.summary },
          })
        }
        // `signalData` narrows automatically to `Decision` from `signals: { manager_decision: Decision }`.
        logger.info("Manager decided", { by: signalData.by, approved: signalData.approved })
        const recorded = {
          by: signalData.by,
          approved: signalData.approved,
          ...(signalData.note ? { note: signalData.note } : {}),
        }
        // A draft recipe edits state in place; Immer records RFC-6902 patches for the transition log.
        return signalData.approved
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
      input: PaymentOrder,
      output: PaymentAttempt,
      signals: { payment_resumed: z.unknown() },
      maxAttempts: 3,
      // Three failed attempts in a row park the claim until someone looks into it and says to carry on.
      onExhausted: { waitFor: "payment_resumed" },
      run: async ({ input, ctx, signal, recordMetrics }) => {
        const startedAt = performance.now()
        try {
          const receipt = await ctx.payments.send(
            { reference: input.claim.id, amountCents: input.claim.amountCents },
            // Aborted when the run is canceled, the step times out, or the worker shuts down.
            { signal }
          )
          recordMetrics({
            counters: { centsPaid: input.claim.amountCents, payments: 1 },
            spans: [{ name: "payments.send", durationMs: Math.round(performance.now() - startedAt) }],
            meta: { receiptId: receipt.receiptId },
          })
          return { claim: input.claim, receiptId: receipt.receiptId, outcome: "paid" as const }
        } catch (error) {
          // Let cancel/shutdown/timeout aborts propagate to Pipes instead of classifying them as payment blips.
          if (signal.aborted) throw error
          if (error instanceof PaymentDeclined) {
            return {
              claim: input.claim,
              receiptId: null,
              outcome: "declined" as const,
              reason: error.message,
            }
          }
          return {
            claim: input.claim,
            receiptId: null,
            outcome: "transient_error" as const,
            reason: error instanceof Error ? error.message : String(error),
          }
        }
      },
      pipe: ({ output, attempt, signalName, next, retry, fail, logger }) => {
        if (signalName === "payment_resumed") {
          logger.info("Trying the payment again after a nudge")
          return retry({ note: "Retrying payment after manual resume" })
        }
        if (output.outcome === "declined") {
          // Commit the declined state and attempt count atomically while failing the run immediately.
          return fail(`Payment declined: ${output.reason ?? "declined"}`, {
            code: "payment_declined",
            note: output.reason,
            patch: draft => {
              draft.status = "declined"
              draft.paymentAttempts += 1
            },
          })
        }
        if (output.outcome === "transient_error") {
          // Provider blip: re-run this step after 1s (`maxAttempts` bounds retries before `onExhausted`).
          return retry({
            note: `Payment attempt ${attempt} failed: ${output.reason ?? "transient error"}`,
            delayMs: 1_000,
            patch: draft => {
              draft.paymentAttempts += 1
            },
          })
        }
        return next(draft => {
          draft.status = "paid"
          draft.paymentAttempts += 1
          draft.receiptId = output.receiptId ?? undefined
        })
      },
    }),

    step("notify", {
      input: PaymentAttempt,
      output: NotificationReceipt,
      // Omitting `pipe` defaults to `next()`, completing the run and persisting this return value as `run.output`.
      run: async ({ input, state, ctx }) => {
        const amount = (input.claim.amountCents / 100).toFixed(2)
        await ctx.notify(input.claim.employeeEmail, `Claim ${input.claim.id} is ${state.status}: $${amount}.`)
        return {
          claimId: input.claim.id,
          recipient: input.claim.employeeEmail,
          receiptId: input.receiptId,
          status: state.status,
        }
      },
    }),
  ],
  // Derive `externalKey` from the validated claim ID. Defaults to `overlap: "reject"`, so two active
  // runs for the same claim cannot run at once; once terminal, retrying or re-triggering is permitted.
  key: ({ input }) => input.id,
})
