/** Cross-bundle brand identifying a NonRetriableError even across duplicate module instances. */
const NON_RETRIABLE_BRAND = Symbol.for("pipes/non-retriable")

/** Base error class for domain, definition, and API errors thrown by `pipes`. */
export class PipeError extends Error {
  readonly code: string
  readonly status?: number
  readonly details?: unknown

  constructor(
    message: string,
    options: {
      readonly code: string
      readonly status?: number
      readonly details?: unknown
      readonly cause?: unknown
    }
  ) {
    super(message, { cause: options.cause })
    this.name = new.target.name
    this.code = options.code
    if (options.status !== undefined) this.status = options.status
    if (options.details !== undefined) this.details = options.details
  }
}

/**
 * Thrown inside a step to abort any configured `retryPolicy` immediately.
 * Carries a global symbol brand so retry classification stays reliable across packages.
 */
export class NonRetriableError extends PipeError {
  readonly [NON_RETRIABLE_BRAND] = true

  constructor(
    message: string,
    options: {
      readonly code?: string
      readonly details?: unknown
      readonly cause?: unknown
    } = {}
  ) {
    super(message, { code: options.code ?? "non_retriable", details: options.details, cause: options.cause })
  }
}

/** Type guard recognizing any `NonRetriableError` instance via class or global brand. */
export function isNonRetriableError(error: unknown): error is NonRetriableError {
  if (error instanceof NonRetriableError) return true
  return typeof error === "object" && error !== null && Reflect.get(error, NON_RETRIABLE_BRAND) === true
}

/** Safely convert any unknown thrown value into a concise diagnostic message. */
export function getErrorMessage(error: unknown): string {
  if (error instanceof Error) return error.message || error.name
  if (typeof error === "string") return error
  try {
    const json = JSON.stringify(error)
    return json ?? String(error)
  } catch {
    return String(error)
  }
}
