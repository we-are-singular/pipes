import type { LoggerClass } from "@we-are-singular/logger"
import { Hono } from "hono"
import { bodyLimit } from "hono/body-limit"
import { getErrorMessage, type PipeError } from "../core/errors.js"
import type { PipeClient } from "../runtime/client.js"
import { fail } from "../runtime/errors.js"
import {
  assertJsonContentType,
  idempotencyKey,
  optionalObject,
  optionalStrictObject,
  optionalString,
  pagination,
  readJsonObject,
  requiredString,
  runFilter,
} from "./request.js"

/** Where the API lives under whatever host serves it. */
export const DEFAULT_BASE_PATH = "/v1"
/** Largest request body accepted: one mebibyte, enough for any state or signal payload. */
export const DEFAULT_MAX_BODY_BYTES = 1_048_576

export const HEALTH_PATH = "/health"
export const READY_PATH = "/ready"

/** What `/ready` reports about the process serving the API. */
export interface Readiness {
  readonly worker: { readonly running: boolean; readonly activeRuns: number } | null
}

export interface PipeRouterDependencies {
  readonly client: PipeClient
  readonly maxBodyBytes: number
  readonly logger: LoggerClass
  readonly ready: () => Promise<Readiness>
}

/** The one shape every failure leaves in: `{ error: { code, message, details? } }`. */
export function errorBody(error: PipeError): { error: { code: string; message: string; details?: unknown } } {
  const { code, message, details } = error
  return { error: details === undefined ? { code, message } : { code, message, details } }
}

/** The refusal for a body past `maxBytes`. */
export function payloadTooLarge(maxBytes: number): PipeError {
  return fail("payload_too_large", `Request body exceeds the limit of ${maxBytes} bytes.`, 413, {
    maxBodyBytes: maxBytes,
  })
}

const ok = (data: unknown, status = 200): Response => Response.json({ data }, { status })
const page = (result: { readonly data: readonly unknown[]; readonly pagination: { readonly next: string | null } }) =>
  Response.json(result)

/**
 * Every route of the control plane. Each delegates to `PipeClient` and lets errors escape to the host router.
 */
export function createPipeRouter({ client, logger, maxBodyBytes, ready }: PipeRouterDependencies): Hono {
  const app = new Hono()

  // Reject unsupported media types before `bodyLimit` buffers streamed payloads.
  app.use("*", async (c, next) => {
    assertJsonContentType(c.req.raw)
    await next()
  })
  app.use(
    "*",
    bodyLimit({ maxSize: maxBodyBytes, onError: c => c.json(errorBody(payloadTooLarge(maxBodyBytes)), 413) })
  )

  app.get(HEALTH_PATH, c => c.json({ status: "ok" }))
  app.get(READY_PATH, async c => {
    try {
      return c.json({ status: "ready", ...(await ready()) })
    } catch (error) {
      logger.warn("Readiness probe failed", { error: getErrorMessage(error) })
      return c.json({ status: "unavailable" }, 503)
    }
  })

  app.get("/workflows", async () => ok(await client.listWorkflows()))
  app.get("/workflows/:workflowId", async c => ok(await client.getWorkflow(c.req.param("workflowId"))))
  app.post("/workflows/:workflowId/runs", async c => {
    const body = await readJsonObject(c.req.raw)
    const state = optionalStrictObject(body.state, "state")
    const { run, created } = await client.trigger(c.req.param("workflowId"), {
      ...(state !== undefined ? { state } : {}),
      ...(Object.hasOwn(body, "input") ? { input: body.input } : {}),
      externalKey: optionalString(body.externalKey, "externalKey") ?? null,
      startAt: optionalString(body.startAt, "startAt") ?? null,
      stopAfter: optionalString(body.stopAfter, "stopAfter") ?? null,
      idempotencyKey: idempotencyKey(c, body),
    })
    return ok(run, created ? 201 : 200)
  })

  app.get("/runs", async c => page(await client.listRuns(runFilter(c), pagination(c))))
  app.get("/runs/:runId", async c => ok(await client.getRun(c.req.param("runId"))))
  app.get("/runs/:runId/steps", async c => page(await client.listSteps(c.req.param("runId"), pagination(c))))
  app.get("/runs/:runId/history", async c => page(await client.listHistory(c.req.param("runId"), pagination(c))))
  app.post("/runs/:runId/signal", async c => {
    const body = await readJsonObject(c.req.raw)
    const receipt = await client.signal(c.req.param("runId"), requiredString(body.signal, "signal"), body.data, {
      patch: optionalObject(body.patch, "patch"),
      goto: optionalString(body.goto, "goto"),
      note: optionalString(body.note, "note"),
      idempotencyKey: idempotencyKey(c, body),
    })
    return ok(receipt)
  })
  app.post("/runs/:runId/cancel", async c => ok(await client.cancel(c.req.param("runId"))))
  app.post("/runs/:runId/retry", async c => {
    const body = await readJsonObject(c.req.raw)
    // Preserve `undefined` (resume `source.currentStep`) vs `null` (restart at `steps[0]`).
    const startAt = body.startAt === null ? null : optionalString(body.startAt, "startAt")
    // Preserve `undefined` (inherit `source.stopAfter`) vs `null` (clear stop boundary).
    const stopAfter = body.stopAfter === null ? null : optionalString(body.stopAfter, "stopAfter")
    const run = await client.retry(c.req.param("runId"), {
      startAt,
      stopAfter,
      patch: optionalStrictObject(body.patch, "patch"),
      ...(Object.hasOwn(body, "input") ? { input: body.input } : {}),
      note: optionalString(body.note, "note"),
    })
    return ok(run, 201)
  })

  return app
}
