import type { ErrorRequestHandler, Request as ExpressRequest, RequestHandler } from "express"
import { Readable } from "node:stream"
import type { ReadableStream as WebReadableStream } from "node:stream/web"
import { getErrorMessage } from "../core/errors.js"
import { fail } from "../runtime/errors.js"
import { answerWith, hasWireBody, requestHead, type FetchHandler, type StreamingRequestInit } from "./node.js"
import { errorBody, payloadTooLarge } from "./routes.js"

export interface PipesExpressMiddlewareOptions {
  /**
   * Optional path prefix to strip when the middleware is mounted at the root (`app.use(pipesExpressMiddleware(api, { prefix: "/pipes" }))`).
   * Omit when mounting with Express's own path prefix (`app.use("/pipes", pipesExpressMiddleware(api))`),
   * because Express already strips the mount path from `req.url`.
   */
  readonly prefix?: string
}

function normalizePrefix(prefix: string | undefined): string {
  if (!prefix || prefix === "/") return ""
  const trimmed = prefix.replace(/\/+$/, "")
  return trimmed.startsWith("/") ? trimmed : `/${trimmed}`
}

function matchesPrefix(rawUrl: string, prefix: string): boolean {
  const pathname = rawUrl.split("?", 1)[0] ?? "/"
  return pathname === prefix || pathname.startsWith(`${prefix}/`)
}

/**
 * Re-serialize a body already consumed by an earlier Express parser (`express.json()`, `express.text()`,
 * `express.raw()`), or return `undefined` when the raw request stream has not been parsed yet.
 */
function serializeParsedBody(body: unknown): Buffer | undefined {
  if (body === undefined) return undefined
  if (Buffer.isBuffer(body)) return body
  if (body instanceof Uint8Array) return Buffer.from(body.buffer, body.byteOffset, body.byteLength)
  if (typeof body === "string") return Buffer.from(body, "utf8")
  return Buffer.from(JSON.stringify(body), "utf8")
}

/**
 * Rebuild a Web Standard `Request` from an Express request, supporting both unparsed streams and
 * pre-parsed `req.body` values when the host app mounts `express.json()` earlier in the chain.
 */
function toWebRequestFromExpress(request: ExpressRequest, prefix: string): Request {
  const { headers, url } = requestHead(request)
  if (prefix !== "" && (url.pathname === prefix || url.pathname.startsWith(`${prefix}/`))) {
    url.pathname = url.pathname.slice(prefix.length) || "/"
  }
  const method = request.method ?? "GET"
  if (!hasWireBody(request)) {
    return new Request(url, { method, headers })
  }
  const parsed = serializeParsedBody(request.body)
  if (parsed !== undefined) {
    // Re-serialized bytes may differ in length from the wire payload (e.g. stripped whitespace).
    headers.set("content-length", String(parsed.byteLength))
    headers.delete("transfer-encoding")
    return new Request(url, { method, headers, body: parsed })
  }
  const init: StreamingRequestInit = {
    method,
    headers,
    body: Readable.toWeb(request) as WebReadableStream<Uint8Array>,
    duplex: "half",
  }
  return new Request(url, init)
}

/**
 * Serve a `PipeApi` as Express middleware:
 *
 * ```ts
 * app.use("/pipes", pipesExpressMiddleware(api))
 * ```
 *
 * Mount this middleware **before** host body parsers such as `express.json()` whenever possible so
 * `PipeApi` enforces its own 1 MiB body limit and JSON error responses directly. When a host app mounts
 * `express.json()` globally ahead of Pipes, pair it with `pipesExpressErrorHandler` so parser errors
 * (`entity.parse.failed`, `entity.too.large`) still leave in the standard Pipes JSON error envelope.
 *
 * `express` is imported for its types only, keeping it an optional peer dependency.
 */
export function pipesExpressMiddleware(api: FetchHandler, options: PipesExpressMiddlewareOptions = {}): RequestHandler {
  const prefix = normalizePrefix(options.prefix)
  return (request, response, next) => {
    if (prefix !== "" && !matchesPrefix(request.url ?? "/", prefix)) {
      next()
      return
    }
    void answerWith(response, () => api.fetch(toWebRequestFromExpress(request, prefix)))
  }
}

/**
 * Express error-handling middleware that maps upstream `body-parser` / `express.json()` errors
 * (`entity.parse.failed` -> `400 invalid_request`, `entity.too.large` -> `413 payload_too_large`)
 * into the standard Pipes `{ error: { code, message, details? } }` JSON envelope.
 *
 * ```ts
 * app.use(express.json())
 * app.use("/pipes", pipesExpressMiddleware(api))
 * app.use("/pipes", pipesExpressErrorHandler)
 * ```
 */
export const pipesExpressErrorHandler: ErrorRequestHandler = (error, _request, response, next) => {
  const type = (error as { type?: unknown } | null)?.type
  if (type === "entity.parse.failed") {
    response
      .status(400)
      .json(errorBody(fail("invalid_request", `Request body is not valid JSON: ${getErrorMessage(error)}`, 400)))
    return
  }
  if (type === "entity.too.large") {
    const limit = (error as { limit?: unknown }).limit
    const bodyError =
      typeof limit === "number"
        ? payloadTooLarge(limit)
        : fail("payload_too_large", "Request body exceeds the configured limit.", 413)
    response.status(413).json(errorBody(bodyError))
    return
  }
  next(error)
}
