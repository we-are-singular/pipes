import type { Context } from "hono"
import { getErrorMessage } from "../core/errors.js"
import { isPlainObject } from "../core/state.js"
import { fail } from "../runtime/errors.js"
import { resolveLimit } from "../runtime/pagination.js"
import { isRunStatus, type ListRunsFilter } from "../runtime/store.js"

/** True when a request carries (or may stream) a non-empty body. */
function hasNonEmptyBody(request: Request): boolean {
  if (request.body === null) return false
  const declared = request.headers.get("content-length")
  if (declared !== null && declared.trim() === "0" && !request.headers.has("transfer-encoding")) {
    return false
  }
  return true
}

/**
 * Reject non-empty request bodies whose media type is not `application/json`. Called before body
 * buffering so invalid media types fail immediately with `415`.
 */
export function assertJsonContentType(request: Request): void {
  if (!hasNonEmptyBody(request)) return
  const type = request.headers.get("content-type")?.split(";")[0]?.trim().toLowerCase()
  if (type !== "application/json") {
    throw fail(
      "unsupported_media_type",
      `Send a JSON body with "Content-Type: application/json" (received ${type === undefined ? "no content type" : `"${type}"`}).`,
      415,
      { received: type ?? null }
    )
  }
}

/** Read a JSON object from the request, or an empty object when there is no body at all. */
export async function readJsonObject(request: Request): Promise<Record<string, unknown>> {
  if (!hasNonEmptyBody(request)) return {}
  assertJsonContentType(request)
  const text = await request.text()
  if (text.length === 0) return {}
  let parsed: unknown
  try {
    parsed = JSON.parse(text)
  } catch (error) {
    throw fail("invalid_request", `Request body is not valid JSON: ${getErrorMessage(error)}`, 400)
  }
  if (!isPlainObject(parsed)) throw fail("invalid_request", "Request body must be a JSON object.", 400)
  return parsed
}

/** Parse an optional string field, preserving `""` so callers cannot bypass validation of empty strings. */
export function optionalString(value: unknown, field: string): string | undefined {
  if (value === undefined || value === null) return undefined
  if (typeof value !== "string") throw fail("invalid_request", `"${field}" must be a string.`, 400, { field })
  return value
}

export function requiredString(value: unknown, field: string): string {
  const text = optionalString(value, field)
  if (text === undefined || text.trim() === "") {
    throw fail("invalid_request", `"${field}" is required and must be a non-empty string.`, 400, { field })
  }
  return text
}

export function optionalObject(value: unknown, field: string): Record<string, unknown> | undefined {
  if (value === undefined || value === null) return undefined
  if (!isPlainObject(value)) throw fail("invalid_request", `"${field}" must be a JSON object.`, 400, { field })
  return value
}

/** Parse an optional plain JSON object field, rejecting explicit `null` as a non-object. */
export function optionalStrictObject(value: unknown, field: string): Record<string, unknown> | undefined {
  if (value === undefined) return undefined
  if (!isPlainObject(value)) throw fail("invalid_request", `"${field}" must be a JSON object.`, 400, { field })
  return value
}

export function optionalInteger(value: string | undefined, field: string): number | undefined {
  if (value === undefined) return undefined
  if (!/^\d+$/.test(value.trim())) {
    throw fail("invalid_request", `"${field}" must be a positive integer.`, 400, { field })
  }
  // The page size has a ceiling; exceeding it is a bad request, not something to clip silently.
  return resolveLimit(Number(value))
}

export function pagination(c: Context): { limit?: number; cursor?: string } {
  return { limit: optionalInteger(c.req.query("limit"), "limit"), cursor: c.req.query("cursor") || undefined }
}

/** The `Idempotency-Key` header, with a body field of the same meaning as the fallback. */
export function idempotencyKey(c: Context, body: Record<string, unknown>): string | null {
  const header = c.req.header("Idempotency-Key")
  if (header !== undefined) return header
  const fromBody = optionalString(body.idempotencyKey, "idempotencyKey")
  return fromBody === undefined ? null : fromBody
}

function queryString(value: string | undefined): string | undefined {
  return value === undefined || value === "" ? undefined : value
}

export function runFilter(c: Context): ListRunsFilter {
  const status = queryString(c.req.query("status"))
  if (status !== undefined && !isRunStatus(status)) {
    throw fail("invalid_request", `"status" is not a run status: "${status}".`, 400, { field: "status", status })
  }
  return {
    workflowId: queryString(c.req.query("workflowId")),
    status,
    step: queryString(c.req.query("step")),
    externalKey: queryString(c.req.query("externalKey")),
    scheduleId: queryString(c.req.query("scheduleId")),
  }
}
