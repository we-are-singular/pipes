/**
 * A stand-in for a payment provider's SDK.
 *
 * Real providers hand out a short-lived client per operation and expect it closed again. This keeps that
 * shape, so the example can show how a step's resources are released, without a real provider.
 */

/** The provider refused for a reason waiting will not change: a blocked card, a closed account. */
export class PaymentDeclined extends Error {
  override readonly name = "PaymentDeclined"
}

export interface Payment {
  readonly reference: string
  readonly amountCents: number
}

/** What a step uses to talk to the provider. One per step attempt; `close()` when the step ends. */
export interface PaymentSession {
  send(payment: Payment, options: { readonly signal: AbortSignal }): Promise<{ readonly receiptId: string }>
  close(): Promise<void>
}

export class PaymentGateway {
  readonly #outages = new Map<string, number>()
  readonly #declined = new Set<string>()
  readonly #open = new Set<PaymentSession>()
  #settleMs = 0

  /** How many sessions steps have opened and not closed. */
  get openSessions(): number {
    return this.#open.size
  }

  /** Make the next `times` attempts to pay `reference` fail with an error a retry can survive. */
  flake(reference: string, times: number): this {
    this.#outages.set(reference, times)
    return this
  }

  /** Make every attempt to pay `reference` be declined. */
  decline(reference: string): this {
    this.#declined.add(reference)
    return this
  }

  /** Make every payment take `ms` to settle, the way a real provider round trip does. */
  takes(ms: number): this {
    this.#settleMs = ms
    return this
  }

  session(): PaymentSession {
    const session: PaymentSession = {
      send: async (payment, { signal }) => {
        // A canceled run must stop spending money: the step's signal reaches the provider call.
        signal.throwIfAborted()
        if (this.#settleMs > 0) {
          await new Promise<void>((resolve, reject) => {
            const timer = setTimeout(resolve, this.#settleMs)
            signal.addEventListener(
              "abort",
              () => {
                clearTimeout(timer)
                reject(signal.reason)
              },
              { once: true }
            )
          })
        }
        const failuresLeft = this.#outages.get(payment.reference) ?? 0
        if (failuresLeft > 0) {
          if (failuresLeft === 1) this.#outages.delete(payment.reference)
          else this.#outages.set(payment.reference, failuresLeft - 1)
          throw new Error("The payment provider timed out.")
        }
        if (this.#declined.has(payment.reference)) {
          throw new PaymentDeclined("Card declined by the issuing bank.")
        }
        return { receiptId: `receipt-${payment.reference}` }
      },
      close: async () => {
        this.#open.delete(session)
      },
    }
    this.#open.add(session)
    return session
  }
}
