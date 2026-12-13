import { PipeError } from "../core/errors.js"

/**
 * Build a `PipeError` that fails identically in-process and over HTTP: `status` maps straight onto the
 * response code and `code` survives the wire so `createHttpPipeClient` can rebuild the same error.
 */
export function fail(code: string, message: string, status?: number, details?: unknown): PipeError {
  return new PipeError(message, { code, status, details })
}
