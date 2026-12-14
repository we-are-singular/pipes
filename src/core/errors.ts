/** Cross-bundle brand identifying a NonRetriableError even across duplicate module instances. */
const NON_RETRIABLE_BRAND = Symbol.for("pipes/non-retriable")

/**
 * Well-known error codes emitted by `pipes` core, runtime, and HTTP layers (extensible with custom codes).
 *
 * Notable domain/API codes:
 * - `definition_error`: invalid step or workflow definition
 * - `invalid_directive`: invalid directive return value, delayMs, timeoutMs, or target step
 * - `step_input_missing`: required step input was `undefined` (HTTP `400` or terminal step failure)
 * - `step_input_invalid`: step input failed schema validation or JSON serializability (HTTP `400` or terminal step failure)
 * - `step_output_invalid`: step output failed schema validation or JSON serializability
 * - `step_failed`: default code for `fail(message)` directives
 * - `external_key_conflict`: overlapping active run with the same `externalKey` under `overlap: "reject"` (HTTP `409`)
 * - `idempotency_conflict`: reused idempotency key with a different payload (HTTP `409`)
 */
export type PipeErrorCode =
  | "definition_error"
  | "invalid_directive"
  | "state_validation_failed"
  | "state_not_serializable"
  | "step_input_missing"
  | "step_input_invalid"
  | "step_output_invalid"
  | "step_failed"
  | "step_timeout"
  | "uncaught_error"
  | "non_retriable"
  | "attempts_exhausted"
  | "cycle_limit_exceeded"
  | "wait_timeout"
  | "external_key_conflict"
  | "idempotency_conflict"
  | "invalid_run_input"
  | (string & {})

/** Base error class for domain, definition, and API errors thrown by `pipes`. */
export class PipeError extends Error {
  readonly code: string
  readonly status?: number
  readonly details?: unknown

  constructor(
    message: string,
    options: {
      readonly code: PipeErrorCode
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
      readonly code?: PipeErrorCode
      readonly status?: number
      readonly details?: unknown
      readonly cause?: unknown
    } = {}
  ) {
    super(message, {
      code: options.code ?? "non_retriable",
      status: options.status,
      details: options.details,
      cause: options.cause,
    })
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
