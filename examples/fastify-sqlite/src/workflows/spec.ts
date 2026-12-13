import { createPipes } from "@we-are-singular/pipes"
import { z } from "zod"
import type { PaymentSession } from "../adapters/gateway.js"

/**
 * What each step is handed as `ctx`. The factory in `src/server.ts` builds one per step attempt, and pipes
 * disposes it when the attempt ends, however it ended.
 */
export interface ClaimContext {
  readonly payments: PaymentSession
  readonly notify: (email: string, message: string) => Promise<void>
  /** Closes the payment session. No step has to remember to call it. */
  [Symbol.asyncDispose](): Promise<void>
}

/** One person's answer to `waitFor("manager_decision")`. Also what the decide route accepts. */
export const Decision = z.object({
  by: z.string(),
  approved: z.boolean(),
  note: z.string().optional(),
})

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

const pipes = createPipes<ClaimContext>()

/**
 * The workflow's contract and nothing that runs. A route, a frontend, or a `PipeApi` imports this file to
 * know what a claim is, and loads no step code doing so. `src/workflows/steps.ts` adds the steps.
 */
export const claim = pipes.workflow({
  id: "expense-claim",
  state: Claim,
  steps: ["screen", "approve", "pay", "notify"] as const,
  signals: { manager_decision: Decision },
  // One claim per employee at a time. A second one waits until the first parks on its approval or ends.
  concurrencyKey: state => state.employeeId,
  maxTransitions: 20,
})
