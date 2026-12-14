import type { LoggerClass } from "@we-are-singular/logger"
import { Hono } from "hono"
import { createServer, type Server as HttpServer } from "node:http"
import { getErrorMessage, PipeError } from "../core/errors.js"
import type { AnyWorkflowDefinition } from "../core/workflow.js"
import { PipeClient, type OwnedPipeClient } from "../runtime/client.js"
import type { DatabaseConfig } from "../runtime/database.js"
import type { PipeHooks } from "../runtime/hooks.js"
import { resolveLogger, type PipeLogger } from "../runtime/logger.js"
import type { UniqueExternalKeyMode } from "../runtime/store.js"
import { resolveAuth, type Authenticator, type PipeApiAuthOptions } from "./auth.js"
import { toNodeHandler, type FetchHandler } from "./node.js"
import {
  createPipeRouter,
  DEFAULT_BASE_PATH,
  DEFAULT_MAX_BODY_BYTES,
  errorBody,
  HEALTH_PATH,
  READY_PATH,
  type Readiness,
} from "./routes.js"

export interface PipeApiOptions extends PipeApiAuthOptions {
  /** Path prefix in front of every route (default: `/v1`). */
  readonly basePath?: string
  /** Largest request body accepted, in bytes (default: `1_048_576`). */
  readonly maxBodyBytes?: number
  readonly logger?: PipeLogger
}

/** Everything the API needs once a client already exists, as it does inside a running `PipeServer`. */
export interface PipeApiDeps<
  // oxlint-disable-next-line typescript/no-explicit-any
  TWorkflows extends readonly AnyWorkflowDefinition<any>[] = readonly AnyWorkflowDefinition<any>[],
> extends PipeApiOptions {
  readonly client: PipeClient<TWorkflows>
  /** Answers `/ready`. Defaults to reporting no worker. */
  readonly ready?: () => Promise<Readiness>
}

/** An API that opens a database connection of its own. It starts no worker. */
export interface StandalonePipeApiOptions<
  // oxlint-disable-next-line typescript/no-explicit-any
  TWorkflows extends readonly AnyWorkflowDefinition<any>[] = readonly AnyWorkflowDefinition<any>[],
> extends PipeApiOptions {
  /** Definitions of the workflows this API may trigger, signal, and retry. */
  readonly workflows: TWorkflows
  readonly database?: DatabaseConfig
  readonly uniqueExternalKey?: UniqueExternalKeyMode
  readonly hooks?: Partial<PipeHooks>
}

/** Network interface and port for `PipeApi.listen()`. */
export interface PipeApiBindOptions {
  /**
   * Interface to bind (default: `127.0.0.1`). Other machines cannot reach the API until you choose a
   * wider address, such as `0.0.0.0`.
   */
  readonly host?: string
  /** Port to bind (default: `3000`). `0` picks a free one. */
  readonly port?: number
}

export interface PipeApiListenOptions extends PipeApiOptions, PipeApiBindOptions {}

/** How the API addresses itself once it is listening. */
export interface PipeApiAddress {
  readonly host: string
  readonly port: number
  /** `http://<host>:<port><basePath>`, ready to hand to `PipeClient.http`. */
  readonly url: string
}

const DEFAULT_HTTP_HOST = "127.0.0.1"
const DEFAULT_HTTP_PORT = 3000
/** Hono needs an absolute URL to build a request from a path. */
const IN_PROCESS_ORIGIN = "http://pipes.local"

function normalizeBasePath(basePath: string | undefined): string {
  if (basePath === undefined) return DEFAULT_BASE_PATH
  const stripped = basePath.replace(/\/+$/, "")
  if (stripped === "") return "/"
  return stripped.startsWith("/") ? stripped : `/${stripped}`
}

function resolveMaxBodyBytes(value: number | undefined): number {
  const maxBodyBytes = value ?? DEFAULT_MAX_BODY_BYTES
  if (!Number.isInteger(maxBodyBytes) || maxBodyBytes <= 0) {
    throw new PipeError("maxBodyBytes must be a positive integer.", {
      code: "invalid_config",
      details: { maxBodyBytes: value },
    })
  }
  return maxBodyBytes
}

function formatUrlHost(host: string): string {
  return host.includes(":") && !host.startsWith("[") ? `[${host}]` : host
}

/**
 * The HTTP control plane: a stateless Web Standard handler over a `PipeClient`.
 *
 * It carries no worker and executes no steps, so it runs wherever a `PipeServer` does not: a web server,
 * a serverless function, a separate process scaled on its own. Every route maps onto one `PipeClient`
 * method, and every failure leaves as `{ error: { code, message, details? } }`.
 *
 * Construction is fail-closed: without `auth`, or an explicit `allowUnauthenticated: true`, it throws.
 */
export class PipeApi<
  // oxlint-disable-next-line typescript/no-explicit-any
  const TWorkflows extends readonly AnyWorkflowDefinition<any>[] = readonly AnyWorkflowDefinition<any>[],
> implements FetchHandler {
  readonly client: PipeClient<TWorkflows>
  /** Path prefix in front of every route. */
  readonly basePath: string
  readonly #app: Hono
  readonly #authenticate: Authenticator
  readonly #logger: LoggerClass
  // oxlint-disable-next-line typescript/no-explicit-any
  #owned: OwnedPipeClient<any> | null = null
  #http: HttpServer | null = null
  #address: PipeApiAddress | null = null
  #closePromise: Promise<void> | null = null

  /** Wrap a client you already hold, such as a running server's. */
  constructor(deps: PipeApiDeps<TWorkflows>) {
    // Fail-closed: this throws unless authentication is configured or explicitly waived.
    this.#authenticate = resolveAuth(deps)
    const maxBodyBytes = resolveMaxBodyBytes(deps.maxBodyBytes)
    this.client = deps.client
    this.basePath = normalizeBasePath(deps.basePath)
    this.#logger = resolveLogger(deps.logger)
    const routes = createPipeRouter({
      client: deps.client as unknown as PipeClient,
      maxBodyBytes,
      logger: this.#logger,
      ready: deps.ready ?? (async (): Promise<Readiness> => ({ worker: null })),
    })
    const prefix = this.basePath === "/" ? "" : this.basePath
    const exemptPaths = new Set([`${prefix}${HEALTH_PATH}`, `${prefix}${READY_PATH}`])
    // Outermost auth middleware runs before route matching and `notFound`, so only the exact mounted
    // GET/HEAD `/health` and `/ready` endpoints (both raw and decoded) can be reached without credentials.
    this.#app = new Hono()
      .use("*", async (c, next) => {
        const rawPath = new URL(c.req.raw.url).pathname
        const isExempt =
          (c.req.method === "GET" || c.req.method === "HEAD") && exemptPaths.has(c.req.path) && exemptPaths.has(rawPath)
        if (!isExempt) {
          await this.#authenticate(c.req.raw)
        }
        await next()
      })
      .route(this.basePath, routes)
      .onError((error, c) => this.#errorResponse(error, c.req.raw))
      .notFound(c =>
        Response.json(
          { error: { code: "not_found", message: `There is no route for ${c.req.method} ${c.req.path}.` } },
          { status: 404 }
        )
      )
  }

  /** Open a database connection and serve the API on it, without a worker. Call `close()` when done. */
  // oxlint-disable-next-line typescript/no-explicit-any
  static async open<const TWorkflows extends readonly AnyWorkflowDefinition<any>[]>(
    options: StandalonePipeApiOptions<TWorkflows>
  ): Promise<PipeApi<TWorkflows>> {
    // Refuse invalid auth or body-limit configuration before anything is opened.
    resolveAuth(options)
    resolveMaxBodyBytes(options.maxBodyBytes)
    const owned = await PipeClient.open({
      workflows: options.workflows,
      database: options.database,
      uniqueExternalKey: options.uniqueExternalKey,
      logger: options.logger,
      hooks: options.hooks,
    })
    try {
      const api = new PipeApi<TWorkflows>({
        ...options,
        client: owned,
        ready: async () => {
          await owned.ping()
          return { worker: null }
        },
      })
      api.#owned = owned
      return api
    } catch (error) {
      await owned.close()
      throw error
    }
  }

  /** Where the API is listening, or `null` before `listen()` and after `close()`. */
  get address(): PipeApiAddress | null {
    return this.#address
  }

  /** Handle a Web Standard request. Usable as a `fetch` export or behind any Web Standard server. */
  async fetch(request: Request): Promise<Response> {
    try {
      return await this.#app.fetch(request)
    } catch (error) {
      return this.#errorResponse(error, request)
    }
  }

  /** Send a request to this API in process, as a client would over the network, authentication included. */
  async request(input: string | URL | Request, init?: RequestInit): Promise<Response> {
    const request = input instanceof Request ? input : new Request(new URL(String(input), IN_PROCESS_ORIGIN), init)
    return this.fetch(request)
  }

  /** Bind a Node HTTP server for this API. Fails if the address cannot be bound; nothing is left behind. */
  async listen(options: PipeApiBindOptions = {}): Promise<this> {
    if (this.#http) throw new PipeError("This PipeApi is already listening.", { code: "invalid_config" })
    const host = options.host ?? DEFAULT_HTTP_HOST
    const port = options.port ?? DEFAULT_HTTP_PORT
    const http = createServer(toNodeHandler(this))
    await new Promise<void>((resolve, reject) => {
      const onError = (error: NodeJS.ErrnoException): void => {
        http.close()
        reject(
          new PipeError(`Failed to bind the Pipes API to ${host}:${port}.`, {
            code: "http_listen_failed",
            cause: error,
            details: { host, port, code: error.code ?? null },
          })
        )
      }
      http.once("error", onError)
      http.listen(port, host, () => {
        http.off("error", onError)
        resolve()
      })
    })
    const bound = http.address()
    const actualPort = typeof bound === "object" && bound !== null ? bound.port : port
    http.on("error", error => {
      this.#logger.error("HTTP server error while serving the Pipes API", {
        host,
        port: actualPort,
        error: getErrorMessage(error),
      })
    })
    this.#http = http
    this.#address = {
      host,
      port: actualPort,
      url: `http://${formatUrlHost(host)}:${actualPort}${this.basePath === "/" ? "" : this.basePath}`,
    }
    return this
  }

  /** Stop listening and, if the API opened its own database connection, close it. Safe to call twice. */
  async close(): Promise<void> {
    if (this.#closePromise) return this.#closePromise
    const closing = this.#close().finally(() => {
      if (this.#closePromise === closing) this.#closePromise = null
    })
    this.#closePromise = closing
    return closing
  }

  async #close(): Promise<void> {
    const http = this.#http
    this.#http = null
    this.#address = null
    try {
      if (http) {
        await new Promise<void>((resolve, reject) => {
          // Stop accepting connections, end the idle keep-alive ones, and wait for requests in flight.
          http.close(error => {
            if (error) reject(error)
            else resolve()
          })
          http.closeIdleConnections()
        })
      }
    } finally {
      const owned = this.#owned
      this.#owned = null
      await owned?.close()
    }
  }

  #errorResponse(error: unknown, request: Request): Response {
    // Every error a client throws carries its status; anything else is not the caller's doing.
    if (error instanceof PipeError) {
      const status = error.status ?? 500
      const headers = status === 401 ? { "WWW-Authenticate": 'Bearer realm="pipes"' } : undefined
      return Response.json(errorBody(error), { status, ...(headers ? { headers } : {}) })
    }
    this.#logger.error("Unhandled error while serving the Pipes API", {
      method: request.method,
      path: new URL(request.url).pathname,
      error: getErrorMessage(error),
    })
    // Nothing about an unexpected failure is the caller's business, or safe to tell them.
    return Response.json(
      { error: { code: "internal_error", message: "The request could not be handled." } },
      { status: 500 }
    )
  }
}
