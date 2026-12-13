import { Hono, type Env, type Schema } from "hono"
import { routePath } from "hono/route"
import type { FetchHandler, StreamingRequestInit } from "./node.js"

export interface MountPipeApiOptions {
  /** Path prefix where the API is mounted inside the host Hono app (default: `"/"`). */
  readonly prefix?: string
}

function normalizeMountPrefix(prefix: string | undefined): string {
  if (!prefix || prefix === "/") return "/"
  const trimmed = prefix.replace(/\/+$/, "")
  return trimmed.startsWith("/") ? trimmed : `/${trimmed}`
}

/**
 * Resolve the concrete mounted prefix from the matched Hono route pattern, supporting both static
 * mounts (`/pipes/*`) and parameterized mounts (`/projects/:projectId/pipes/*`).
 */
function resolveConcretePrefix(pathname: string, matchedRoutePath: string): string {
  const pattern = matchedRoutePath.replace(/\/?\*$/, "")
  if (pattern === "") return ""
  if (!pattern.includes(":")) return pattern
  const patternSegments = pattern.split("/").filter(Boolean)
  const pathSegments = pathname.split("/").filter(Boolean)
  if (pathSegments.length < patternSegments.length) return ""
  for (let i = 0; i < patternSegments.length; i += 1) {
    const expected = patternSegments[i]!
    if (!expected.startsWith(":") && pathSegments[i] !== expected) return ""
  }
  return `/${pathSegments.slice(0, patternSegments.length).join("/")}`
}

/** Strip a mounted prefix from the incoming Web Standard request without buffering its body. */
function stripPrefix(request: Request, matchedRoutePath: string): Request {
  const url = new URL(request.url)
  const prefix = resolveConcretePrefix(url.pathname, matchedRoutePath)
  if (prefix === "") return request
  if (url.pathname !== prefix && !url.pathname.startsWith(`${prefix}/`)) return request
  url.pathname = url.pathname.slice(prefix.length) || "/"
  const hasBody = request.method !== "GET" && request.method !== "HEAD" && request.body !== null
  const init: StreamingRequestInit = {
    method: request.method,
    headers: request.headers,
    signal: request.signal,
    ...(hasBody ? { body: request.body } : {}),
    duplex: "half",
  }
  return new Request(url, init)
}

/**
 * Wrap a `PipeApi` as a Hono sub-app ready to compose with `app.route(...)`:
 *
 * ```ts
 * const app = new Hono()
 * app.route("/pipes", pipesHonoApp(api))
 * ```
 */
export function pipesHonoApp(api: FetchHandler): Hono {
  const sub = new Hono()
  sub.all("*", c => api.fetch(stripPrefix(c.req.raw, routePath(c))))
  return sub
}

/**
 * Mount a `PipeApi` directly onto an existing Hono app at `options.prefix` (default: `"/"`):
 *
 * ```ts
 * const app = new Hono()
 * mountPipeApi(app, api, { prefix: "/pipes" })
 * ```
 */
export function mountPipeApi<E extends Env, S extends Schema, BasePath extends string>(
  app: Hono<E, S, BasePath>,
  api: FetchHandler,
  options: MountPipeApiOptions = {}
): Hono<E, S, BasePath> {
  app.route(normalizeMountPrefix(options.prefix), pipesHonoApp(api))
  return app
}
