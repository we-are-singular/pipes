import { PipeError } from "../core/errors.js"
import type { PipeRun, StepAttemptRecord, TransitionRecord } from "../core/types.js"
import type { AnyWorkflowDefinition } from "../core/workflow.js"
import {
  DEFAULT_WAIT_RUN_TIMEOUT_MS,
  pollUntilFinished,
  runWaitTimeoutError,
  type ExtractWorkflows,
  type PipeClient,
  type RetryOptions,
  type SignalOptions,
  type SignalReceipt,
  type TriggerOptions,
  type TriggerResult,
  type WaitForRunOptions,
  type WorkflowDetail,
  type WorkflowInfo,
} from "../runtime/client.js"
import type { Page, PageRequest } from "../runtime/pagination.js"
import type { ListRunsFilter } from "../runtime/store.js"

const DEFAULT_HTTP_TIMEOUT_MS = 30_000

export interface HttpPipeClientOptions {
  /** Where the API is served, base path included: `http://127.0.0.1:3000/v1`, or `server.address.url`. */
  readonly baseUrl: string
  /** Sent as `Authorization: Bearer <token>` on every request. */
  readonly token?: string
  /**
   * Further headers for every request: a fixed set, or a function for ones that change, such as a token
   * that expires. Computed per request and merged over `token`.
   */
  readonly headers?:
    | Readonly<Record<string, string>>
    | (() => Readonly<Record<string, string>> | Promise<Readonly<Record<string, string>>>)
  /** The `fetch` to send requests with (default: the global one). */
  readonly fetch?: typeof fetch
  /**
   * Per-request timeout in milliseconds (default: `30_000`). Set to `0` to disable request timeouts.
   */
  readonly timeoutMs?: number
}

/**
 * A successful answer: the status, and the body read as `T`. Every body is an envelope, `{ data }` for
 * one value or `Page` for a list; the status is what tells a replayed idempotency key from a creation.
 */
interface Success<T> {
  readonly status: number
  readonly body: T
}

/** Query parameters as the client methods name them; `null` and `undefined` mean "leave it out". */
type Query = Readonly<Record<string, string | number | boolean | null | undefined>>

interface RequestParams {
  readonly body?: unknown
  readonly query?: Query
  readonly idempotencyKey?: string | null
  readonly timeoutMs?: number
}

function isTimeoutError(error: unknown, signal: AbortSignal | undefined): boolean {
  if (signal?.aborted && signal.reason instanceof Error && signal.reason.name === "TimeoutError") return true
  return error instanceof Error && error.name === "TimeoutError"
}

function apiTimeoutError(base: string, timeoutMs: number, cause: unknown): PipeError {
  return new PipeError(`The Pipes API at ${base} did not respond within ${timeoutMs}ms.`, {
    code: "api_timeout",
    cause,
    details: { timeoutMs },
  })
}

/** Rebuild the error the API answered with, as the `PipeError` an in-process client would have thrown. */
async function toPipeError(
  response: Response,
  base: string,
  signal: AbortSignal | undefined,
  timeoutMs: number
): Promise<PipeError> {
  let body: unknown
  try {
    body = await response.json()
  } catch (error) {
    if (isTimeoutError(error, signal)) throw apiTimeoutError(base, timeoutMs, error)
    body = null
  }
  const error = (body as { error?: { code?: unknown; message?: unknown; details?: unknown } } | null)?.error
  if (typeof error?.code === "string" && typeof error.message === "string") {
    return new PipeError(error.message, {
      code: error.code,
      status: response.status,
      ...(error.details === undefined ? {} : { details: error.details }),
    })
  }
  // Anything that is not the API's own envelope: a proxy's error page, a gateway timeout, a wrong URL.
  return new PipeError(`The Pipes API at ${base} answered ${response.status} ${response.statusText}.`, {
    code: "api_error",
    status: response.status,
  })
}

/**
 * Build a `PipeClient` that talks to a `PipeApi` over HTTP. Exposed publicly via `PipeClient.http<TSource>(options)`.
 */
// oxlint-disable-next-line typescript/no-explicit-any
export function buildHttpPipeClient<TSource = readonly AnyWorkflowDefinition<any>[]>(
  options: HttpPipeClientOptions
): PipeClient<ExtractWorkflows<TSource>> {
  const defaultTimeoutMs = options.timeoutMs ?? DEFAULT_HTTP_TIMEOUT_MS
  if (!Number.isFinite(defaultTimeoutMs) || defaultTimeoutMs < 0) {
    throw new PipeError("timeoutMs must be a non-negative finite number.", {
      code: "invalid_config",
      details: { timeoutMs: options.timeoutMs },
    })
  }
  const base = options.baseUrl.replace(/\/+$/, "")
  const send = options.fetch ?? fetch

  async function request<T>(method: "GET" | "POST", path: string, params: RequestParams = {}): Promise<Success<T>> {
    const headers = new Headers()
    // Apply `token` first so explicit caller headers (including a rotating Authorization header) override it.
    if (options.token) headers.set("Authorization", `Bearer ${options.token}`)
    let extra: Readonly<Record<string, string>> | undefined
    try {
      extra = typeof options.headers === "function" ? await options.headers() : options.headers
    } catch (error) {
      throw new PipeError("Failed to compute request headers.", { code: "invalid_config", cause: error })
    }
    if (extra) {
      for (const [name, value] of Object.entries(extra)) {
        headers.set(name, value)
      }
    }
    if (params.body !== undefined) headers.set("Content-Type", "application/json")
    if (params.idempotencyKey !== undefined && params.idempotencyKey !== null) {
      headers.set("Idempotency-Key", params.idempotencyKey)
    }
    const query = new URLSearchParams()
    for (const [key, value] of Object.entries(params.query ?? {})) {
      if (value !== undefined && value !== null) query.set(key, String(value))
    }
    const search = query.size > 0 ? `?${query.toString()}` : ""

    const requestTimeoutMs = params.timeoutMs ?? defaultTimeoutMs
    const signal = requestTimeoutMs > 0 ? AbortSignal.timeout(requestTimeoutMs) : undefined

    let response: Response
    try {
      response = await send(
        new Request(`${base}${path}${search}`, {
          method,
          headers,
          ...(params.body === undefined ? {} : { body: JSON.stringify(params.body) }),
          ...(signal ? { signal } : {}),
        })
      )
    } catch (error) {
      if (isTimeoutError(error, signal)) throw apiTimeoutError(base, requestTimeoutMs, error)
      throw new PipeError(`Could not reach the Pipes API at ${base}.`, { code: "api_unreachable", cause: error })
    }
    if (!response.ok) throw await toPipeError(response, base, signal, requestTimeoutMs)
    try {
      return { status: response.status, body: (await response.json()) as T }
    } catch (error) {
      if (isTimeoutError(error, signal)) throw apiTimeoutError(base, requestTimeoutMs, error)
      throw new PipeError(`The Pipes API at ${base} returned an invalid response body.`, {
        code: "api_error",
        status: response.status,
        cause: error,
      })
    }
  }

  /** A success envelope of the form `{ data, pagination }`. */
  async function page<T>(path: string, query: Query): Promise<Page<T>> {
    return (await request<Page<T>>("GET", path, { query })).body
  }

  const segment = encodeURIComponent

  async function getRun(runId: string, timeoutMs?: number): Promise<PipeRun> {
    return (await request<{ data: PipeRun }>("GET", `/runs/${segment(runId)}`, { timeoutMs })).body.data
  }

  async function getWorkflow(workflowId: string): Promise<WorkflowDetail> {
    return (await request<{ data: WorkflowDetail }>("GET", `/workflows/${segment(workflowId)}`)).body.data
  }

  const untyped: PipeClient = {
    async listWorkflows() {
      return (await request<{ data: WorkflowInfo[] }>("GET", "/workflows")).body.data
    },

    getWorkflow,

    async getWorkflowSummary(workflowId) {
      return (await getWorkflow(workflowId)).counts
    },

    async trigger(workflowId: string, trigger: TriggerOptions = {}): Promise<TriggerResult> {
      const { idempotencyKey = null, ...rest } = trigger
      const hasStringKey = typeof idempotencyKey === "string"
      const body = idempotencyKey !== null && !hasStringKey ? { ...rest, idempotencyKey } : rest
      const {
        status,
        body: { data: run },
      } = await request<{ data: PipeRun }>("POST", `/workflows/${segment(workflowId)}/runs`, {
        body,
        idempotencyKey: hasStringKey ? idempotencyKey : null,
      })
      // A replayed idempotency key brings back the original run and is deliberately not a `201`.
      return { run, created: status === 201 }
    },

    getRun: runId => getRun(runId),

    async listRuns(filter: ListRunsFilter = {}, paging: PageRequest = {}) {
      return page<PipeRun>("/runs", { ...filter, ...paging })
    },

    async listSteps(runId, paging: PageRequest = {}) {
      return page<StepAttemptRecord>(`/runs/${segment(runId)}/steps`, { ...paging })
    },

    async listHistory(runId, paging: PageRequest = {}) {
      return page<TransitionRecord>(`/runs/${segment(runId)}/history`, { ...paging })
    },

    async signal(runId, name, payload, signalOptions: SignalOptions = {}) {
      const { idempotencyKey = null, patch, goto, note } = signalOptions
      const hasStringKey = typeof idempotencyKey === "string"
      const { body } = await request<{ data: SignalReceipt }>("POST", `/runs/${segment(runId)}/signal`, {
        body: {
          signal: name,
          data: payload ?? null,
          ...(patch !== undefined ? { patch } : {}),
          ...(goto !== undefined ? { goto } : {}),
          ...(note !== undefined ? { note } : {}),
          ...(idempotencyKey !== null && !hasStringKey ? { idempotencyKey } : {}),
        },
        idempotencyKey: hasStringKey ? idempotencyKey : null,
      })
      return body.data
    },

    async cancel(runId) {
      return (await request<{ data: PipeRun }>("POST", `/runs/${segment(runId)}/cancel`)).body.data
    },

    async retry(runId, retry: RetryOptions = {}) {
      return (await request<{ data: PipeRun }>("POST", `/runs/${segment(runId)}/retry`, { body: retry })).body.data
    },

    async waitForRun(runId, wait: WaitForRunOptions = {}) {
      const timeoutMs = wait.timeoutMs ?? DEFAULT_WAIT_RUN_TIMEOUT_MS
      const hasCustomCondition = wait.until !== undefined
      let lastStatus: string | null = null
      let lastStep: string | null | undefined = undefined
      return pollUntilFinished(async remainingMs => {
        if (remainingMs <= 0 && lastStatus !== null) {
          throw runWaitTimeoutError(runId, timeoutMs, lastStatus, {
            currentStep: lastStep,
            hasCustomCondition,
          })
        }
        // Bound each poll request by the remaining wait budget when `remainingMs > 0`; on an initial
        // poll with `timeoutMs <= 0`, allow one bounded read so already-finished runs still resolve.
        const cappedByWait = remainingMs > 0 && (defaultTimeoutMs === 0 || remainingMs <= defaultTimeoutMs)
        const pollTimeoutMs = cappedByWait ? remainingMs : defaultTimeoutMs
        try {
          const run = await getRun(runId, pollTimeoutMs)
          lastStatus = run.status
          lastStep = run.currentStep
          return run
        } catch (error) {
          if (cappedByWait && error instanceof PipeError && error.code === "api_timeout") {
            throw runWaitTimeoutError(runId, timeoutMs, lastStatus, {
              cause: error,
              currentStep: lastStep,
              hasCustomCondition,
            })
          }
          throw error
        }
      }, wait)
    },
  }

  return untyped as unknown as PipeClient<ExtractWorkflows<TSource>>
}
