import type { FastifyPluginAsync, FastifyReply, FastifyRequest } from "fastify"
import { getErrorMessage } from "../core/errors.js"
import { fail } from "../runtime/errors.js"
import { answerWith, requestHead, type FetchHandler, type StreamingRequestInit } from "./node.js"
import { DEFAULT_MAX_BODY_BYTES, errorBody, payloadTooLarge } from "./routes.js"

export interface PipesFastifyPluginOptions {
  /**
   * Where to mount the API. It keeps its own base path underneath: `prefix: "/pipes"` serves the default
   * `/v1` routes at `/pipes/v1/...`. Without a prefix they are at `/v1/...`.
   */
  readonly prefix?: string
  /**
   * The most request body, in bytes, Fastify reads before refusing it with `413`. Keep it at or above the
   * API's own `maxBodyBytes` for the API's limit to be the one callers meet (default: `1_048_576`).
   */
  readonly bodyLimit?: number
}

/**
 * Every method the API answers, so an unknown one is still the API that says so. `HEAD` is left out:
 * Fastify already answers it for each `GET` route, and declaring it again is an error.
 */
const METHODS = ["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"] as const

function normalizePrefix(prefix: string | undefined): string {
  if (!prefix || prefix === "/") return ""
  const trimmed = prefix.replace(/\/+$/, "")
  return trimmed.startsWith("/") ? trimmed : `/${trimmed}`
}

function joinPrefixes(outer: string, inner: string): string {
  if (!outer) return inner
  if (!inner) return outer
  return `${outer}${inner}`
}

/**
 * Rebuild the request Fastify already read. Fastify has consumed the raw stream by the time a handler
 * runs, so the body is the bytes it buffered, not a second read of a stream that has ended.
 *
 * The API is handed the path as it lives under `prefix`, which Fastify leaves on the URL: the API routes
 * from its own base path and must not have to know where it was mounted.
 */
function toWebRequestFromFastify(request: FastifyRequest, prefix: string): Request {
  const { headers, url } = requestHead(request.raw)
  if (prefix !== "" && (url.pathname === prefix || url.pathname.startsWith(`${prefix}/`))) {
    url.pathname = url.pathname.slice(prefix.length) || "/"
  }
  const bytes = request.body
  const init: StreamingRequestInit = {
    method: request.raw.method ?? "GET",
    headers,
    ...(Buffer.isBuffer(bytes) && bytes.byteLength > 0 ? { body: bytes } : {}),
    duplex: "half",
  }
  return new Request(url, init)
}

/**
 * Serve a `PipeApi` from Fastify v5:
 *
 * ```ts
 * await fastify.register(pipesFastifyPlugin(api), { prefix: "/pipes" })
 * // or:
 * await fastify.register(pipesFastifyPlugin(api, { prefix: "/pipes" }))
 * ```
 *
 * Every method and path under the prefix goes to the API untouched, so routing, authentication, request
 * guards, and error envelopes behave exactly as they do with `api.listen()` or any other host.
 *
 * `fastify` is imported for its types only, which is why it can stay an optional dependency.
 */
export function pipesFastifyPlugin(
  api: FetchHandler,
  options: PipesFastifyPluginOptions = {}
): FastifyPluginAsync<PipesFastifyPluginOptions> {
  const factoryPrefix = normalizePrefix(options.prefix)
  return async (fastify, pluginOpts) => {
    const bodyLimit = pluginOpts?.bodyLimit ?? options.bodyLimit ?? DEFAULT_MAX_BODY_BYTES
    const mountedPrefix = normalizePrefix(fastify.prefix)
    const registerPrefix = normalizePrefix(pluginOpts?.prefix)
    // When callers pass `{ prefix }` to `fastify.register(plugin, { prefix })`, Fastify already applies
    // that prefix into `fastify.prefix`. Only mount routes under `factoryPrefix` when `register` did not
    // receive its own prefix.
    const routePrefix = registerPrefix === "" ? factoryPrefix : ""
    const stripPrefix = joinPrefixes(mountedPrefix, routePrefix)

    // Fastify parses JSON bodies by itself. Left in place, the handler would be handed an object instead
    // of what the client sent, so every parser is dropped in this scope and replaced with one that keeps
    // the bytes: the API stays the one that insists on JSON and reports `415` and `400` in its own shape.
    fastify.removeAllContentTypeParsers()
    fastify.addContentTypeParser("*", { parseAs: "buffer", bodyLimit }, (_request, body, done) => done(null, body))

    // Map Fastify content-type parser errors into the standard Pipes JSON error envelope.
    fastify.setErrorHandler((error, _request, reply) => {
      const code = (error as { code?: unknown }).code
      if (code === "FST_ERR_CTP_BODY_TOO_LARGE") {
        void reply.status(413).send(errorBody(payloadTooLarge(bodyLimit)))
        return
      }
      if (code === "FST_ERR_CTP_INVALID_MEDIA_TYPE") {
        void reply
          .status(415)
          .send(
            errorBody(fail("unsupported_media_type", 'Send a JSON body with "Content-Type: application/json".', 415))
          )
        return
      }
      if (
        code === "FST_ERR_CTP_INVALID_CONTENT_LENGTH" ||
        code === "FST_ERR_CTP_EMPTY_JSON_BODY" ||
        code === "FST_ERR_CTP_INVALID_JSON_BODY"
      ) {
        void reply.status(400).send(errorBody(fail("invalid_request", getErrorMessage(error), 400)))
        return
      }
      void reply.send(error)
    })

    const handle = async (request: FastifyRequest, reply: FastifyReply): Promise<void> => {
      // The API writes the response itself: Fastify must neither add to it nor end it on its own.
      reply.hijack()
      await answerWith(reply.raw, () => api.fetch(toWebRequestFromFastify(request, stripPrefix)))
    }

    const bareUrl = routePrefix || "/"
    const wildcardUrl = `${routePrefix}/*`
    for (const method of METHODS) {
      // `/*` does not match the bare prefix on its own, so both have to be declared.
      fastify.route({ method, url: bareUrl, handler: handle })
      fastify.route({ method, url: wildcardUrl, handler: handle })
    }
  }
}
