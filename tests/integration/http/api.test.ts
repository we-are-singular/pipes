import { createLogger } from "@we-are-singular/logger"
import { createServer as createNetServer } from "node:net"
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest"
import { z } from "zod"
import { defineWorkflow, NonRetriableError, PipeApi, PipeServer, type PipeClient } from "../../../src/index.js"
import { pollUntil, startPipeServer, tempSqliteFile, withPipeServer } from "../runtime/helpers.js"
import { apiSpecs, AUTH, bearer, json, post, TOKEN, typedRetryWorkflow, workerWorkflows } from "./helpers.js"

vi.setConfig({ testTimeout: 30_000 })

/** Every protected route, with the method a caller would use on it. */
const PROTECTED_ROUTES: readonly (readonly [string, string])[] = [
  ["GET", "/v1/workflows"],
  ["GET", "/v1/workflows/tally"],
  ["POST", "/v1/workflows/tally/runs"],
  ["GET", "/v1/runs"],
  ["GET", "/v1/runs/some-run"],
  ["GET", "/v1/runs/some-run/steps"],
  ["GET", "/v1/runs/some-run/history"],
  ["POST", "/v1/runs/some-run/signal"],
  ["POST", "/v1/runs/some-run/cancel"],
  ["POST", "/v1/runs/some-run/retry"],
  // A path that matches no route is still nobody's business.
  ["GET", "/v1/not-a-route"],
]

const unauthorized = { error: { code: "unauthorized", message: "This request carries no valid credentials." } }

describe("http/PipeApi", () => {
  /** The API of a running worker, which is the cheapest way to exercise the routes. */
  const apiWithBearer = (server: PipeServer<any>): PipeApi => server.api({ auth: AUTH })

  const trigger = async (
    api: PipeApi,
    workflowId: string,
    body: Record<string, unknown>,
    headers: Record<string, string> = {}
  ) => {
    const response = await api.request(`/v1/workflows/${workflowId}/runs`, post(body, { ...bearer(), ...headers }))
    return { status: response.status, body: await json(response) }
  }

  /** Re-read a run over HTTP until it satisfies the condition. */
  const waitForRun = (api: PipeApi, runId: string, condition: (run: Record<string, any>) => boolean) => {
    const read = async (): Promise<Record<string, any>> =>
      (await json(await api.request(`/v1/runs/${runId}`, { headers: bearer() }))).data
    return pollUntil(read, condition, {
      subject: `Run ${runId}`,
      describe: run => `status "${String(run.status)}"`,
    })
  }

  const terminal = (run: Record<string, any>): boolean => ["completed", "failed", "canceled"].includes(run.status)

  describe("shared worker suites", () => {
    let sharedWorker: PipeServer<any, any>

    beforeAll(async () => {
      sharedWorker = await startPipeServer({ workflows: workerWorkflows() })
    })

    afterAll(async () => {
      await sharedWorker.stop()
    })

    describe("construction", () => {
      it("refuses to build without auth or an explicit opt-out", async () => {
        const server = sharedWorker
        const { client } = server

        expect(() => new PipeApi({ client })).toThrow(expect.objectContaining({ code: "invalid_config" }))
        expect(() => server.api()).toThrow(expect.objectContaining({ code: "invalid_config" }))
        expect(() => server.api({ auth: AUTH, allowUnauthenticated: true })).toThrow(
          expect.objectContaining({ code: "invalid_config" })
        )
        expect(() => server.api({ auth: { type: "bearer", token: "" } })).toThrow(
          expect.objectContaining({ code: "invalid_config" })
        )
        for (const maxBodyBytes of [0, -1, 1.5, Number.NaN, Number.POSITIVE_INFINITY]) {
          expect(() => server.api({ allowUnauthenticated: true, maxBodyBytes }), String(maxBodyBytes)).toThrow(
            expect.objectContaining({ code: "invalid_config" })
          )
        }
        // A standalone API refuses before it opens anything.
        await expect(PipeApi.open({ workflows: apiSpecs() })).rejects.toMatchObject({ code: "invalid_config" })
        await expect(
          PipeApi.open({ workflows: apiSpecs(), auth: AUTH, maxBodyBytes: 0, database: "nonsense://db" })
        ).rejects.toMatchObject({ code: "invalid_config", details: { maxBodyBytes: 0 } })
      })

      it("has no API to hand out before the server runs", async () => {
        const idle = new PipeServer<any>({ workflows: workerWorkflows() })

        expect(() => idle.api({ allowUnauthenticated: true })).toThrow(
          expect.objectContaining({ code: "server_not_started" })
        )
        expect(idle.address).toBeNull()
      })
    })

    describe("authentication", () => {
      it("lets /health and /ready through without credentials, and nothing else", async () => {
        const api = apiWithBearer(sharedWorker)

        expect(await json(await api.request("/v1/health"))).toEqual({ status: "ok" })
        const ready = await api.request("/v1/ready")
        expect(ready.status).toBe(200)
        expect(await json(ready)).toEqual({ status: "ready", worker: { running: true, activeRuns: 0 } })

        for (const [method, path] of PROTECTED_ROUTES) {
          const response = await api.request(path, { method, ...(method === "POST" ? post({}) : {}) })
          expect(response.status, `${method} ${path}`).toBe(401)
          expect(response.headers.get("www-authenticate"), `${method} ${path}`).toBe('Bearer realm="pipes"')
          expect(await json(response), `${method} ${path}`).toEqual(unauthorized)
        }

        // Out-of-basePath, wrong-method, and percent-encoded variants of /health and /ready require auth.
        for (const [method, path] of [
          ["GET", "/health"],
          ["GET", "/ready"],
          ["GET", "/v1/%68ealth"],
          ["GET", "/v1/health/"],
          ["POST", "/v1/health"],
        ] as const) {
          const response = await api.request(path, { method })
          expect(response.status, `${method} ${path}`).toBe(401)
          expect(response.headers.get("www-authenticate"), `${method} ${path}`).toBe('Bearer realm="pipes"')
        }
      })

      it("exempts /health and /ready when mounted at root basePath '/'", async () => {
        const api = sharedWorker.api({ auth: AUTH, basePath: "/" })

        expect(api.basePath).toBe("/")
        expect((await api.request("/health")).status).toBe(200)
        expect((await api.request("/ready")).status).toBe(200)
        const unauth = await api.request("/workflows")
        expect(unauth.status).toBe(401)
        expect(unauth.headers.get("www-authenticate")).toBe('Bearer realm="pipes"')
        expect((await api.request("/workflows", { headers: bearer() })).status).toBe(200)
      })

      it("accepts the bearer token and rejects everything else", async () => {
        const api = apiWithBearer(sharedWorker)

        expect((await api.request("/v1/workflows", { headers: bearer() })).status).toBe(200)
        // The scheme is not case-sensitive, and surrounding whitespace is not part of the token.
        expect((await api.request("/v1/workflows", { headers: { Authorization: `bearer ${TOKEN}` } })).status).toBe(200)
        expect((await api.request("/v1/workflows", { headers: { Authorization: `Bearer   ${TOKEN}  ` } })).status).toBe(
          200
        )

        const rejected: Record<string, string>[] = [
          {},
          { Authorization: "" },
          bearer("wrong-token"),
          bearer(`${TOKEN}extra`),
          bearer(TOKEN.slice(1)),
          bearer(TOKEN.toUpperCase()),
          { Authorization: `Basic ${TOKEN}` },
          { Authorization: "Bearer" },
          { Authorization: `Bearer ${TOKEN} extra` },
          { Authorization: TOKEN },
        ]
        for (const headers of rejected) {
          const response = await api.request("/v1/workflows", { headers })
          expect(response.status, JSON.stringify(headers)).toBe(401)
          expect(await json(response), JSON.stringify(headers)).toEqual(unauthorized)
        }
      })

      it("delegates to verify(request), and denies the request when it says no or fails", async () => {
        const server = sharedWorker
        const seen: string[] = []
        const verified = server.api({
          auth: {
            verify: async request => {
              seen.push(request.method)
              return request.headers.get("x-actor") !== null
            },
          },
        })

        const allowed = await verified.request("/v1/workflows", { headers: { "x-actor": "operator-7" } })
        expect(allowed.status).toBe(200)
        expect(seen).toEqual(["GET"])
        expect((await verified.request("/v1/workflows")).status).toBe(401)
        // Liveness and readiness stay open, whatever the verifier would say.
        expect((await verified.request("/v1/health")).status).toBe(200)

        const failing = server.api({
          auth: {
            verify: () => {
              throw new Error("identity provider is down")
            },
          },
        })
        const response = await failing.request("/v1/workflows")
        expect(response.status).toBe(401)
        expect(await json(response)).toEqual(unauthorized)
      })

      it("serves without authentication only when explicitly told to", async () => {
        const api = sharedWorker.api({ allowUnauthenticated: true })

        expect((await api.request("/v1/workflows")).status).toBe(200)
      })
    })

    describe("routes", () => {
      it("lists workflows, and one workflow with its run counts", async () => {
        const api = apiWithBearer(sharedWorker)

        const listed = await json(await api.request("/v1/workflows", { headers: bearer() }))
        expect(listed.data.map((workflow: { id: string; steps: string[] }) => [workflow.id, workflow.steps])).toEqual([
          ["tally", ["count", "record"]],
          ["gated", ["gate"]],
          ["failing", ["boom"]],
          ["holder", ["hold"]],
        ])
        expect(listed.data[0].graph.edges).toEqual([{ from: "count", to: "record", kind: "next" }])
        expect(listed.data[0].meta).toEqual({ category: "math", owner: "billing" })
        expect(listed.data[0].graph.steps.map((s: { id: string; meta?: unknown }) => [s.id, s.meta])).toEqual([
          ["count", { kind: "compute" }],
          ["record", { kind: "sink" }],
        ])

        const detail = await api.request("/v1/workflows/tally", { headers: bearer() })
        expect(detail.status).toBe(200)
        expect(await json(detail)).toEqual({
          data: {
            ...listed.data[0],
            counts: {
              status: { pending: 0, running: 0, waiting: 0, sleeping: 0, completed: 0, failed: 0, canceled: 0 },
              steps: [],
            },
          },
        })

        const missing = await api.request("/v1/workflows/unknown", { headers: bearer() })
        expect(missing.status).toBe(404)
        expect(await json(missing)).toMatchObject({ error: { code: "workflow_not_found" } })
      })

      it("lists runs with filters and cursor pagination, and refuses what it cannot parse", async () => {
        const api = apiWithBearer(sharedWorker)
        const ids: string[] = []
        for (const [workflowId, externalKey] of [
          ["tally", "a"],
          ["gated", "b"],
          ["tally", "c"],
        ] as const) {
          ids.push((await trigger(api, workflowId, { state: {}, externalKey })).body.data.id)
          await new Promise(resolve => setTimeout(resolve, 2))
        }
        await waitForRun(api, ids[0]!, terminal)
        await waitForRun(api, ids[2]!, terminal)

        const list = async (query: string): Promise<{ status: number; body: any }> => {
          const response = await api.request(`/v1/runs${query}`, { headers: bearer() })
          return { status: response.status, body: await json(response) }
        }

        // Newest first, two at a time, following the cursor to the end without repeats.
        const first = await list("?limit=2")
        expect(first.body.data.map((run: { id: string }) => run.id)).toEqual([ids[2], ids[1]])
        expect(first.body.pagination.next).toEqual(expect.any(String))
        const second = await list(`?limit=2&cursor=${encodeURIComponent(first.body.pagination.next)}`)
        expect(second.body.data.map((run: { id: string }) => run.id)).toEqual([ids[0]])
        expect(second.body.pagination).toEqual({ next: null })

        expect((await list("?workflowId=tally")).body.data.map((run: { id: string }) => run.id)).toEqual([
          ids[2],
          ids[0],
        ])
        expect((await list("?externalKey=b")).body.data.map((run: { id: string }) => run.id)).toEqual([ids[1]])
        expect((await list("?status=completed")).body.data.map((run: { id: string }) => run.id)).toEqual([
          ids[2],
          ids[0],
        ])
        expect((await list("?step=count&status=pending")).body.data).toEqual([])
        expect((await list("?workflowId=tally&externalKey=b")).body.data).toEqual([])

        for (const [query, message] of [
          ["?status=finished", '"status" is not a run status: "finished".'],
          ["?limit=abc", '"limit" must be a positive integer.'],
          ["?limit=201", "limit must be an integer between 1 and 200."],
          ["?cursor=%3Fnot-a-cursor", expect.any(String)],
        ] as const) {
          const refused = await list(query)
          expect(refused.status, query).toBe(400)
          expect(refused.body.error.code, query).toBe(
            query.startsWith("?cursor") ? "invalid_cursor" : "invalid_request"
          )
          if (typeof message === "string") expect(refused.body.error.message, query).toBe(message)
        }

        await api.request(`/v1/runs/${ids[1]}/cancel`, { method: "POST", headers: bearer() })
      })

      it("triggers runs, replays an idempotency key, and reports what it refuses", async () => {
        const api = apiWithBearer(sharedWorker)
        const beforeCount = (await json(await api.request("/v1/runs", { headers: bearer() }))).data.length

        const created = await trigger(
          api,
          "tally",
          { state: { n: 21 }, externalKey: "order-1" },
          { "Idempotency-Key": "once" }
        )
        expect(created.status).toBe(201)
        expect(created.body.data).toMatchObject({
          workflowId: "tally",
          status: "pending",
          externalKey: "order-1",
          state: { n: 21 },
        })

        // The same key answers with the run it created, as an explicit replay rather than a new one.
        const replayed = await trigger(
          api,
          "tally",
          { state: { n: 21 }, externalKey: "order-1" },
          { "Idempotency-Key": "once" }
        )
        expect(replayed.status).toBe(200)
        expect(replayed.body.data.id).toBe(created.body.data.id)
        // The key also travels in the body, and changing parameters under the same key conflicts with 409.
        expect(
          (await trigger(api, "tally", { state: { n: 21 }, externalKey: "order-1", idempotencyKey: "once" })).body.data
            .id
        ).toBe(created.body.data.id)
        const conflicting = await trigger(api, "tally", { state: { n: 21 }, idempotencyKey: "once" })
        expect(conflicting.status).toBe(409)
        expect(conflicting.body.error).toMatchObject({ code: "idempotency_conflict" })
        expect((await json(await api.request("/v1/runs", { headers: bearer() }))).data).toHaveLength(beforeCount + 1)

        expect((await trigger(api, "nope", { state: {} })).status).toBe(404)
        const invalid = await trigger(api, "tally", { state: { n: "many" } })
        expect(invalid.status).toBe(400)
        expect(invalid.body.error).toMatchObject({ code: "state_validation_failed" })
        expect(Array.isArray(invalid.body.error.details)).toBe(true)

        // Omitting `state` succeeds when `{}` satisfies the workflow state schema.
        const noState = await trigger(api, "tally", {})
        expect(noState.status).toBe(201)
        expect(noState.body.data).toMatchObject({ state: { n: 0 }, input: null, output: null })

        // Explicit `null` or non-object `state` is rejected with 400.
        for (const badState of [null, "not-an-object", [], 42]) {
          const rejected = await trigger(api, "tally", { state: badState })
          expect(rejected.status, JSON.stringify(badState)).toBe(400)
          expect(rejected.body.error, JSON.stringify(badState)).toMatchObject({
            code: "invalid_request",
            message: '"state" must be a JSON object.',
          })
        }

        expect((await trigger(api, "tally", { state: {}, startAt: 7 })).status).toBe(400)
        expect((await trigger(api, "tally", { state: {}, startAt: "" })).status).toBe(400)

        // The worker sharing this server's connection picked the run up and finished it.
        const finished = await waitForRun(api, created.body.data.id, terminal)
        expect(finished).toMatchObject({ status: "completed", state: { n: 42 }, input: null, output: { recorded: 42 } })
      })

      it("returns a run, its steps, and its history, or 404 when it does not exist", async () => {
        const api = apiWithBearer(sharedWorker)
        const { body } = await trigger(api, "tally", { state: { n: 3 } })
        await waitForRun(api, body.data.id, terminal)
        const get = async (path: string) => {
          const response = await api.request(path, { headers: bearer() })
          return { status: response.status, body: await json(response) }
        }

        const run = await get(`/v1/runs/${body.data.id}`)
        expect(run.status).toBe(200)
        expect(run.body.data).toMatchObject({
          id: body.data.id,
          status: "completed",
          state: { n: 6 },
          input: null,
          output: { recorded: 6 },
          metrics: { stepCount: 2 },
        })

        const steps = await get(`/v1/runs/${body.data.id}/steps?limit=1`)
        expect(steps.status).toBe(200)
        expect(
          steps.body.data.map((step: { stepId: string; directive: string; input: unknown; output: unknown }) => [
            step.stepId,
            step.directive,
            step.input,
            step.output,
          ])
        ).toEqual([["count", "next", null, { doubled: 6 }]])
        expect("outcome" in steps.body.data[0]).toBe(false)
        expect(steps.body.data[0].output).not.toHaveProperty("kind")
        expect(steps.body.data[0].output).not.toHaveProperty("patches")
        expect(steps.body.pagination.next).toBeTypeOf("string")

        const history = await get(`/v1/runs/${body.data.id}/history`)
        expect(history.body.data.map((transition: { outcome: string }) => transition.outcome)).toEqual([
          "created",
          "next",
          "next",
        ])
        expect(history.body.pagination).toEqual({ next: null })

        for (const path of [
          `/v1/runs/${"0".repeat(8)}-0000-4000-8000-000000000000`,
          `/v1/runs/missing/steps`,
          "/v1/runs/missing/history",
        ]) {
          const missing = await get(path)
          expect(missing.status, path).toBe(404)
          expect(missing.body.error.code, path).toBe("run_not_found")
        }
      })

      it("signals, cancels, and retries, with every documented status code", async () => {
        const api = apiWithBearer(sharedWorker)
        const call = async (path: string, body?: unknown, headers: Record<string, string> = {}) => {
          const response = await api.request(path, post(body, { ...bearer(), ...headers }))
          return { status: response.status, body: await json(response) }
        }

        // Signal: 200 when it wakes the run, 409 for a key reused with other content, 410 once the run is done.
        const gated = (await trigger(api, "gated", { state: {} })).body.data.id
        await waitForRun(api, gated, run => run.status === "waiting")
        const signalled = await call(
          `/v1/runs/${gated}/signal`,
          { signal: "approval", data: { decision: "yes" } },
          { "Idempotency-Key": "sign-off" }
        )
        expect(signalled.status).toBe(200)
        expect(signalled.body.data).toMatchObject({ runId: gated, name: "approval", delivered: true, duplicate: false })
        const conflicting = await call(
          `/v1/runs/${gated}/signal`,
          { signal: "approval", data: { decision: "no" } },
          { "Idempotency-Key": "sign-off" }
        )
        expect(conflicting.status).toBe(409)
        expect(conflicting.body.error.code).toBe("idempotency_conflict")
        expect((await call(`/v1/runs/${gated}/signal`, {})).status).toBe(400)
        expect((await call(`/v1/runs/${gated}/signal`, { signal: "go", goto: "nowhere" })).status).toBe(400)
        expect((await call(`/v1/runs/${gated}/signal`, { signal: "go", goto: "" })).status).toBe(400)
        expect(
          (await call(`/v1/runs/${"0".repeat(8)}-0000-4000-8000-000000000000/signal`, { signal: "go" })).status
        ).toBe(404)
        expect(await waitForRun(api, gated, terminal)).toMatchObject({
          status: "completed",
          state: { decision: "yes" },
        })
        const gone = await call(`/v1/runs/${gated}/signal`, { signal: "approval" })
        expect(gone.status).toBe(410)
        expect(gone.body.error.code).toBe("run_finished")
        // The same key still answers with the delivery it made.
        expect(
          (
            await call(
              `/v1/runs/${gated}/signal`,
              { signal: "approval", data: { decision: "yes" } },
              { "Idempotency-Key": "sign-off" }
            )
          ).body.data
        ).toMatchObject({
          delivered: true,
          duplicate: true,
        })

        // Cancel: 200, idempotent on a canceled run, 409 on a finished one.
        const held = (await trigger(api, "holder", { state: {} })).body.data.id
        await waitForRun(api, held, run => run.status === "running")
        const canceled = await call(`/v1/runs/${held}/cancel`)
        expect(canceled.status).toBe(200)
        expect(canceled.body.data).toMatchObject({ id: held, status: "canceled" })
        expect((await call(`/v1/runs/${held}/cancel`)).body.data.status).toBe("canceled")
        const finished = await call(`/v1/runs/${gated}/cancel`)
        expect(finished.status).toBe(409)
        expect(finished.body.error.code).toBe("run_finished")
        expect((await call(`/v1/runs/missing/cancel`)).status).toBe(404)

        // Retry: 201 for the new linked run, 409 for a run that has not failed or been canceled.
        const retried = await call(`/v1/runs/${held}/retry`, { patch: { n: 4 }, note: "after fixing the queue" })
        expect(retried.status).toBe(201)
        expect(retried.body.data).toMatchObject({
          status: "pending",
          retriedFromRunId: held,
          currentStep: "hold",
          state: { n: 4 },
        })
        await waitForRun(api, retried.body.data.id, run => run.status === "running")
        const notRetryable = await call(`/v1/runs/${retried.body.data.id}/retry`)
        expect(notRetryable.status).toBe(409)
        expect(notRetryable.body.error.code).toBe("run_not_retryable")
        const badRetry = await call(`/v1/runs/${held}/retry`, { patch: { n: "many" } })
        expect(badRetry.status).toBe(400)
        expect(badRetry.body.error.code).toBe("state_validation_failed")
        expect((await call(`/v1/runs/missing/retry`)).status).toBe(404)
        await call(`/v1/runs/${retried.body.data.id}/cancel`)
      })

      it("answers an unknown route with 404 and an unexpected failure with an opaque 500", async () => {
        const api = apiWithBearer(sharedWorker)

        const unknown = await api.request("/v1/runs/x/finish", { headers: bearer() })
        expect(unknown.status).toBe(404)
        expect(await json(unknown)).toEqual({
          error: { code: "not_found", message: "There is no route for GET /v1/runs/x/finish." },
        })
        expect((await api.request("/health", { headers: bearer() })).status).toBe(404)

        const secret = "db password hunter2"
        const broken = new PipeApi({
          client: {
            listWorkflows: async () => {
              throw new Error(secret)
            },
          } as unknown as PipeClient,
          allowUnauthenticated: true,
          logger: { level: "silent" },
        })
        const failed = await broken.request("/v1/workflows")

        expect(failed.status).toBe(500)
        const text = await failed.text()
        expect(text).not.toContain("hunter2")
        expect(JSON.parse(text)).toEqual({
          error: { code: "internal_error", message: "The request could not be handled." },
        })
      })

      it("answers /ready with 503 and logs a warning while the database cannot be reached", async () => {
        const { client } = sharedWorker
        const logger = createLogger({ app: "pipes", level: "silent" })
        const warnSpy = vi.spyOn(logger, "warn")
        const api = new PipeApi({
          client,
          allowUnauthenticated: true,
          logger,
          ready: async () => {
            throw new Error("connection refused")
          },
        })

        const ready = await api.request("/v1/ready")

        expect(ready.status).toBe(503)
        expect(await json(ready)).toEqual({ status: "unavailable" })
        expect(warnSpy).toHaveBeenCalledWith("Readiness probe failed", { error: "connection refused" })
        // Liveness does not depend on the database.
        expect((await api.request("/v1/health")).status).toBe(200)
      })

      it("serves under a custom base path", async () => {
        const api = sharedWorker.api({ auth: AUTH, basePath: "control///" })

        expect(api.basePath).toBe("/control")
        expect((await api.request("/control/health")).status).toBe(200)
        expect((await api.request("/control/workflows", { headers: bearer() })).status).toBe(200)
        expect((await api.request("/control/workflows")).status).toBe(401)
        // Only the mounted readiness is open. Anywhere else a request without credentials is refused before
        // routing, so the API never reveals which paths exist.
        expect((await api.request("/v1/ready")).status).toBe(401)
        expect((await api.request("/v1/ready", { headers: bearer() })).status).toBe(404)
      })
    })

    describe("request guards", () => {
      it("requires JSON for a body, and rejects one that is not valid", async () => {
        const api = apiWithBearer(sharedWorker)
        const path = "/v1/workflows/tally/runs"

        const asText = await api.request(path, {
          method: "POST",
          headers: { ...bearer(), "Content-Type": "text/plain" },
          body: "{}",
        })
        expect(asText.status).toBe(415)
        expect(await json(asText)).toEqual({
          error: {
            code: "unsupported_media_type",
            message: 'Send a JSON body with "Content-Type: application/json" (received "text/plain").',
            details: { received: "text/plain" },
          },
        })

        // A string body makes the request `text/plain` unless the header is removed, which is what a
        // client that sends no content type at all looks like.
        const bare = new Request("http://pipes.local/v1/workflows/tally/runs", {
          method: "POST",
          headers: bearer(),
          body: "{}",
        })
        bare.headers.delete("content-type")
        const untyped = await api.fetch(bare)
        expect(untyped.status).toBe(415)
        expect((await json(untyped)).error.details).toEqual({ received: null })

        const malformed = await api.request(path, {
          method: "POST",
          headers: { ...bearer(), "Content-Type": "application/json" },
          body: "{not json",
        })
        expect(malformed.status).toBe(400)
        expect(await json(malformed)).toMatchObject({ error: { code: "invalid_request" } })

        const array = await api.request(path, post([{ state: {} }], bearer()))
        expect(array.status).toBe(400)
        expect((await json(array)).error.message).toBe("Request body must be a JSON object.")

        // Unsupported media types fail before reading any chunk from a streamed body.
        let chunksRead = 0
        const unbuffered = new Request("http://pipes.local/v1/workflows/tally/runs", {
          method: "POST",
          headers: { ...bearer(), "Content-Type": "text/plain" },
          body: new ReadableStream(
            {
              pull(controller) {
                chunksRead += 1
                controller.enqueue(new TextEncoder().encode("{}"))
                controller.close()
              },
            },
            { highWaterMark: 0 }
          ),
          duplex: "half",
        })
        const rejectedEarly = await api.fetch(unbuffered)
        expect(rejectedEarly.status).toBe(415)
        expect(chunksRead).toBe(0)
      })

      it("caps the body size, whether it is declared up front or discovered while reading", async () => {
        const api = sharedWorker.api({ auth: AUTH, maxBodyBytes: 1_024 })
        const path = "/v1/workflows/tally/runs"
        const tooLarge = {
          error: {
            code: "payload_too_large",
            message: "Request body exceeds the limit of 1024 bytes.",
            details: { maxBodyBytes: 1_024 },
          },
        }

        // Declared by the client before anything is read.
        const declared = await api.request(path, post({ state: { n: 1 } }, { ...bearer(), "Content-Length": "4096" }))
        expect(declared.status).toBe(413)
        expect(await json(declared)).toEqual(tooLarge)

        // Only discoverable by reading: a 4 KiB body sent with no content-length.
        const streamed = await api.request(path, {
          method: "POST",
          headers: { ...bearer(), "Content-Type": "application/json" },
          body: JSON.stringify({ state: { n: 1 }, padding: "x".repeat(4_096) }),
        })
        expect(streamed.status).toBe(413)
        expect(await json(streamed)).toEqual(tooLarge)

        // A body that fits is served.
        expect((await trigger(api, "tally", { state: { n: 1 } })).status).toBe(201)
      })

      it("accepts a POST with no body at all", async () => {
        const api = apiWithBearer(sharedWorker)
        const { body } = await trigger(api, "tally", { state: { n: 1 } })
        await waitForRun(api, body.data.id, terminal)

        const canceled = await api.request(`/v1/runs/${body.data.id}/cancel`, { method: "POST", headers: bearer() })

        expect(canceled.status).toBe(409)
        expect(await json(canceled)).toMatchObject({ error: { code: "run_finished" } })
      })
    })

    describe("listening", () => {
      it("serves over TCP, streaming request bodies, and stops on close()", async () => {
        const api = apiWithBearer(sharedWorker)
        await api.listen({ port: 0 })
        const { url, host, port } = api.address!

        expect(api.address).toEqual({ host: "127.0.0.1", port, url: `http://127.0.0.1:${port}/v1` })
        // Other machines cannot reach it: the default host is the loopback interface.
        expect(host).toBe("127.0.0.1")

        const health = await fetch(`${url}/health`)
        expect(health.status).toBe(200)
        expect(await health.json()).toEqual({ status: "ok" })
        expect((await fetch(`${url}/runs`)).status).toBe(401)

        // A request body streamed over the socket, rather than handed over in process.
        const created = await fetch(`${url}/workflows/tally/runs`, {
          method: "POST",
          headers: { ...bearer(), "Content-Type": "application/json" },
          body: JSON.stringify({ state: { n: 2 } }),
        })
        expect(created.status).toBe(201)
        const { data } = (await created.json()) as { data: { id: string } }
        const read = async (): Promise<Record<string, any>> =>
          (await json(await fetch(`${url}/runs/${data.id}`, { headers: bearer() }))).data
        const run = await pollUntil(read, candidate => candidate.status === "completed", {
          subject: `Run ${data.id}`,
          describe: candidate => `status "${String(candidate.status)}"`,
        })

        expect(run.state).toEqual({ n: 4 })

        await api.close()
        await expect(fetch(`${url}/health`)).rejects.toThrow()
        expect(api.address).toBeNull()
      })

      it("fails to listen on a port that is taken, without losing the chance to listen elsewhere", async () => {
        const api = apiWithBearer(sharedWorker)
        const blocker = createNetServer()
        await new Promise<void>(resolve => blocker.listen(0, "127.0.0.1", resolve))
        const { port } = blocker.address() as { port: number }

        const failure = await api.listen({ port }).catch((error: unknown) => error)

        expect(failure).toMatchObject({
          code: "http_listen_failed",
          details: { host: "127.0.0.1", port, code: "EADDRINUSE" },
        })
        expect(api.address).toBeNull()
        await new Promise<void>(resolve => blocker.close(() => resolve()))

        await api.listen({ port: 0 })
        expect((await fetch(`${api.address!.url}/health`)).status).toBe(200)
        await Promise.all([api.close(), api.close()])
      })

      it("brackets IPv6 bind hosts in PipeApiAddress.url", async () => {
        const api = apiWithBearer(sharedWorker)
        try {
          await api.listen({ host: "::1", port: 0 })
        } catch {
          // Skip only if the test host has IPv6 loopback disabled.
          return
        }
        try {
          const { host, port, url } = api.address!
          expect(host).toBe("::1")
          expect(url).toBe(`http://[::1]:${port}/v1`)
          expect((await fetch(`${url}/health`)).status).toBe(200)
        } finally {
          await api.close()
        }
      })
    })
  })

  describe("extended workflow routes", () => {
    let extendedWorker: PipeServer<any, any>

    beforeAll(async () => {
      const stagedWorkflow = defineWorkflow({
        id: "staged",
        state: z.object({ prepared: z.number().int().default(0) }),
        steps: ({ step }) => [
          step("prepare", {
            pipe: ({ next }) =>
              next(draft => {
                draft.prepared += 1
              }),
          }),
          step("charge", {
            run: () => {
              throw new NonRetriableError("Charge failed.", { code: "charge_failed" })
            },
          }),
        ],
      })
      const strictStateWorkflow = defineWorkflow({
        id: "strict-state",
        state: z.object({ tenantId: z.string().min(1) }),
        steps: ({ step }) => [step("only", { run: () => ({ ok: true }) })],
      })
      const nullableInputWorkflow = defineWorkflow({
        id: "nullable-input",
        state: z.object({ ok: z.boolean().default(true) }),
        steps: ({ step }) => [
          step("echo", {
            input: z.string().nullable().optional(),
            run: ({ input }) => ({ received: input === undefined ? "omitted" : input }),
          }),
        ],
      })
      extendedWorker = await startPipeServer({
        workflows: [
          ...workerWorkflows(),
          stagedWorkflow,
          typedRetryWorkflow(),
          strictStateWorkflow,
          nullableInputWorkflow,
        ],
      })
    })

    afterAll(async () => {
      await extendedWorker.stop()
    })

    it("preserves three-way startAt semantics on POST /v1/runs/:runId/retry", async () => {
      const api = apiWithBearer(extendedWorker)
      const call = async (path: string, body?: unknown) => {
        const response = await api.request(path, post(body, bearer()))
        return { status: response.status, body: await json(response) }
      }

      const failedId = (await trigger(api, "staged", { state: {} })).body.data.id
      expect(await waitForRun(api, failedId, terminal)).toMatchObject({
        status: "failed",
        currentStep: "charge",
        state: { prepared: 1 },
      })

      // Empty `{}` body omits `startAt` and resumes at `source.currentStep` ("charge").
      const resumed = await call(`/v1/runs/${failedId}/retry`, {})
      expect(resumed.status).toBe(201)
      expect(resumed.body.data).toMatchObject({
        status: "pending",
        retriedFromRunId: failedId,
        currentStep: "charge",
        state: { prepared: 1 },
      })
      expect(await waitForRun(api, resumed.body.data.id, terminal)).toMatchObject({
        status: "failed",
        currentStep: "charge",
        state: { prepared: 1 },
      })

      // Omitted body behaves identically to `{}` and resumes at `source.currentStep`.
      const resumedNoBody = await call(`/v1/runs/${failedId}/retry`)
      expect(resumedNoBody.status).toBe(201)
      expect(resumedNoBody.body.data).toMatchObject({
        status: "pending",
        retriedFromRunId: failedId,
        currentStep: "charge",
        state: { prepared: 1 },
      })
      expect(await waitForRun(api, resumedNoBody.body.data.id, terminal)).toMatchObject({
        status: "failed",
        currentStep: "charge",
        state: { prepared: 1 },
      })

      // Explicit `startAt: null` restarts at `steps[0]` ("prepare").
      const restarted = await call(`/v1/runs/${failedId}/retry`, { startAt: null })
      expect(restarted.status).toBe(201)
      expect(restarted.body.data).toMatchObject({
        status: "pending",
        retriedFromRunId: failedId,
        currentStep: "prepare",
        state: { prepared: 1 },
      })
      expect(await waitForRun(api, restarted.body.data.id, terminal)).toMatchObject({
        status: "failed",
        currentStep: "charge",
        state: { prepared: 2 },
      })

      // Explicit `startAt: "prepare"` starts at that step.
      const explicit = await call(`/v1/runs/${failedId}/retry`, { startAt: "prepare" })
      expect(explicit.status).toBe(201)
      expect(explicit.body.data).toMatchObject({
        status: "pending",
        retriedFromRunId: failedId,
        currentStep: "prepare",
        state: { prepared: 1 },
      })
      expect(await waitForRun(api, explicit.body.data.id, terminal)).toMatchObject({
        status: "failed",
        currentStep: "charge",
        state: { prepared: 2 },
      })

      // Invalid `startAt` values return 400 `invalid_request`.
      const nonString = await call(`/v1/runs/${failedId}/retry`, { startAt: 123 })
      expect(nonString.status).toBe(400)
      expect(nonString.body.error).toMatchObject({
        code: "invalid_request",
        message: '"startAt" must be a string.',
      })
      const emptyString = await call(`/v1/runs/${failedId}/retry`, { startAt: "" })
      expect(emptyString.status).toBe(400)
      expect(emptyString.body.error.code).toBe("invalid_request")
      const unknownStep = await call(`/v1/runs/${failedId}/retry`, { startAt: "nowhere" })
      expect(unknownStep.status).toBe(400)
      expect(unknownStep.body.error.code).toBe("invalid_request")
    })

    it("validates trigger input/state eagerly and rejects differing input under the same Idempotency-Key", async () => {
      const api = apiWithBearer(extendedWorker)

      // Omitting `state` fails with 400 state_validation_failed when the state schema requires fields.
      const missingState = await trigger(api, "strict-state", {})
      expect(missingState.status).toBe(400)
      expect(missingState.body.error.code).toBe("state_validation_failed")

      // Eager input validation before run creation.
      const missingInput = await trigger(api, "typed-retry", {})
      expect(missingInput.status).toBe(400)
      expect(missingInput.body.error.code).toBe("step_input_missing")

      const invalidInput = await trigger(api, "typed-retry", { input: { orderId: "", amount: 0 } })
      expect(invalidInput.status).toBe(400)
      expect(invalidInput.body.error.code).toBe("step_input_invalid")

      // Typed input forwarding + idempotency key replay & conflict when `input` differs.
      const created = await trigger(
        api,
        "typed-retry",
        { input: { orderId: "http-idem", amount: 3 } },
        { "Idempotency-Key": "order-idem-1" }
      )
      expect(created.status).toBe(201)
      expect(created.body.data).toMatchObject({
        workflowId: "typed-retry",
        input: { orderId: "http-idem", amount: 3 },
        output: null,
        state: { seen: [], shouldFailCharge: true },
      })

      const replayed = await trigger(
        api,
        "typed-retry",
        { input: { orderId: "http-idem", amount: 3 } },
        { "Idempotency-Key": "order-idem-1" }
      )
      expect(replayed.status).toBe(200)
      expect(replayed.body.data.id).toBe(created.body.data.id)

      const diffInput = await trigger(
        api,
        "typed-retry",
        { input: { orderId: "http-idem", amount: 4 } },
        { "Idempotency-Key": "order-idem-1" }
      )
      expect(diffInput.status).toBe(409)
      expect(diffInput.body.error.code).toBe("idempotency_conflict")

      // Empty Idempotency-Key header or body string is rejected with 400 invalid_request (never coerced to null).
      const emptyHeaderKey = await trigger(api, "tally", {}, { "Idempotency-Key": "" })
      expect(emptyHeaderKey.status).toBe(400)
      expect(emptyHeaderKey.body.error.code).toBe("invalid_request")
      const emptyBodyKey = await trigger(api, "tally", { idempotencyKey: "" })
      expect(emptyBodyKey.status).toBe(400)
      expect(emptyBodyKey.body.error.code).toBe("invalid_request")

      // Explicit `input: null` on a schema-less entry step is rejected with 400 step_input_invalid.
      const nullOnSchemaLess = await trigger(api, "tally", { input: null })
      expect(nullOnSchemaLess.status).toBe(400)
      expect(nullOnSchemaLess.body.error.code).toBe("step_input_invalid")

      // Omitted `input` vs explicit `input: null` under the same Idempotency-Key conflicts with 409.
      const omitted = await trigger(api, "nullable-input", {}, { "Idempotency-Key": "null-vs-omitted" })
      expect(omitted.status).toBe(201)
      const explicitNull = await trigger(
        api,
        "nullable-input",
        { input: null },
        { "Idempotency-Key": "null-vs-omitted" }
      )
      expect(explicitNull.status).toBe(409)
      expect(explicitNull.body.error.code).toBe("idempotency_conflict")

      // Malformed retry patch (`[]`, `null`) returns 400 invalid_request.
      const failedRun = await trigger(api, "failing", {})
      await waitForRun(api, failedRun.body.data.id, terminal)
      for (const badPatch of [[], null]) {
        const res = await api.request(`/v1/runs/${failedRun.body.data.id}/retry`, post({ patch: badPatch }, bearer()))
        expect(res.status, JSON.stringify(badPatch)).toBe(400)
        expect((await json(res)).error.code, JSON.stringify(badPatch)).toBe("invalid_request")
      }
    })

    it("exposes fail() atomic patch, clean attempt outputs, and retry input replay/override over HTTP", async () => {
      const api = apiWithBearer(extendedWorker)
      const get = async (path: string) => {
        const response = await api.request(path, { headers: bearer() })
        return { status: response.status, body: await json(response) }
      }
      const call = async (path: string, body?: unknown) => {
        const response = await api.request(path, post(body, bearer()))
        return { status: response.status, body: await json(response) }
      }

      // Workflow listing & detail expose workflow meta and graph.steps[].meta.
      const wfDetail = await get("/v1/workflows/typed-retry")
      expect(wfDetail.status).toBe(200)
      expect(wfDetail.body.data.meta).toEqual({ domain: "orders", tier: "critical" })
      expect(wfDetail.body.data.graph.steps.map((s: { id: string; meta?: unknown }) => [s.id, s.meta])).toEqual([
        ["prepare", { stage: "prepare" }],
        ["charge", { stage: "charge" }],
        ["ship", { stage: "ship" }],
      ])

      const triggered = await trigger(api, "typed-retry", { input: { orderId: "http-1", amount: 7 } })
      expect(triggered.status).toBe(201)
      const failedRun = await waitForRun(api, triggered.body.data.id, terminal)
      expect(failedRun).toMatchObject({
        status: "failed",
        currentStep: "charge",
        input: { orderId: "http-1", amount: 7 },
        output: null,
        state: {
          seen: ["prepare:inv-http-1:700", "failed:tx-inv-http-1"],
          shouldFailCharge: true,
        },
        error: {
          code: "card_declined",
          message: "Card declined.",
          stepId: "charge",
          retryable: false,
        },
      })

      // GET /v1/runs includes UI-ready input & output.
      const listedRuns = await get("/v1/runs?workflowId=typed-retry")
      expect(listedRuns.status).toBe(200)
      expect(listedRuns.body.data[0]).toMatchObject({
        id: triggered.body.data.id,
        input: { orderId: "http-1", amount: 7 },
        output: null,
      })

      // GET /v1/runs/:runId/steps preserves clean user output even on fail() with zero internal outcome leak.
      const steps = await get(`/v1/runs/${triggered.body.data.id}/steps`)
      expect(steps.status).toBe(200)
      expect(
        steps.body.data.map(
          (step: {
            stepId: string
            status: string
            directive: string
            input: unknown
            output: unknown
            errorCode: string | null
          }) => [step.stepId, step.status, step.directive, step.input, step.output, step.errorCode]
        )
      ).toEqual([
        [
          "prepare",
          "succeeded",
          "next",
          { orderId: "http-1", amount: 7 },
          { invoiceId: "inv-http-1", cents: 700 },
          null,
        ],
        [
          "charge",
          "failed",
          "fail",
          { invoiceId: "inv-http-1", cents: 700 },
          { txId: "tx-inv-http-1", cents: 700 },
          "card_declined",
        ],
      ])
      for (const step of steps.body.data as Record<string, unknown>[]) {
        expect("outcome" in step).toBe(false)
        expect(step.output).not.toHaveProperty("kind")
        expect(step.output).not.toHaveProperty("phase")
        expect(step.output).not.toHaveProperty("patches")
        expect(step.output).not.toHaveProperty("directive")
      }

      // Retry replaying target step's last input.
      const replayed = await call(`/v1/runs/${triggered.body.data.id}/retry`, { patch: { shouldFailCharge: false } })
      expect(replayed.status).toBe(201)
      expect(replayed.body.data).toMatchObject({
        currentStep: "charge",
        input: { invoiceId: "inv-http-1", cents: 700 },
      })
      const replayedDone = await waitForRun(api, replayed.body.data.id, terminal)
      expect(replayedDone).toMatchObject({
        status: "completed",
        input: { invoiceId: "inv-http-1", cents: 700 },
        output: { tracking: "trk-tx-inv-http-1" },
      })

      // Retry with explicit input override.
      const overridden = await call(`/v1/runs/${triggered.body.data.id}/retry`, {
        startAt: "charge",
        input: { invoiceId: "inv-http-override", cents: 1200 },
        patch: { shouldFailCharge: false },
      })
      expect(overridden.status).toBe(201)
      expect(overridden.body.data).toMatchObject({
        currentStep: "charge",
        input: { invoiceId: "inv-http-override", cents: 1200 },
      })
      const overriddenDone = await waitForRun(api, overridden.body.data.id, terminal)
      expect(overriddenDone).toMatchObject({
        status: "completed",
        output: { tracking: "trk-tx-inv-http-override" },
      })

      // Retry targeting a step that never ran and requires input -> 400 step_input_missing.
      const missingStepInput = await call(`/v1/runs/${triggered.body.data.id}/retry`, { startAt: "ship" })
      expect(missingStepInput.status).toBe(400)
      expect(missingStepInput.body.error.code).toBe("step_input_missing")

      // Retry with invalid explicit input -> 400 step_input_invalid.
      const invalidStepInput = await call(`/v1/runs/${triggered.body.data.id}/retry`, {
        startAt: "charge",
        input: { invoiceId: "", cents: -10 },
      })
      expect(invalidStepInput.status).toBe(400)
      expect(invalidStepInput.body.error.code).toBe("step_input_invalid")
    })
  })

  describe.concurrent("isolated server lifecycles", () => {
    it("enforces workflow overlap: 'reject' with 409 external_key_conflict and allows re-trigger after terminal status", async () => {
      const State = z.object({ n: z.number().int().default(0), decision: z.string().optional() })
      const workflows = [
        defineWorkflow({
          id: "tally",
          state: State,
          overlap: "reject",
          steps: ({ step }) => [step("count", { pipe: ({ next }) => next() })],
        }),
        defineWorkflow({
          id: "gated",
          state: State,
          overlap: "reject",
          steps: ({ step }) => [
            step("gate", {
              pipe: ({ waitFor, signalName, signalData, done }) =>
                signalName === undefined
                  ? waitFor("approval")
                  : done({ decision: (signalData as { decision: string }).decision }),
            }),
          ],
        }),
        defineWorkflow({
          id: "holder",
          state: State,
          overlap: "reject",
          steps: ({ step }) => [
            step("hold", {
              run: async ({ signal }) => {
                await new Promise<never>((_, reject) => {
                  signal.addEventListener("abort", () => reject(signal.reason), { once: true })
                })
              },
            }),
          ],
        }),
        defineWorkflow({
          id: "failing",
          state: State,
          overlap: "reject",
          steps: ({ step }) => [
            step("boom", {
              run: () => {
                throw new NonRetriableError("Payment declined.", { code: "payment_declined" })
              },
            }),
          ],
        }),
      ]
      await withPipeServer({ workflows }, async server => {
        const api = apiWithBearer(server)
        const call = async (path: string, body?: unknown) => {
          const response = await api.request(path, post(body, bearer()))
          return { status: response.status, body: await json(response) }
        }

        // 1) Active waiting run rejects overlapping trigger with 409 external_key_conflict, then succeeds after completion.
        const firstGated = await trigger(api, "gated", { externalKey: "ext-complete" })
        expect(firstGated.status).toBe(201)
        await waitForRun(api, firstGated.body.data.id, run => run.status === "waiting")

        const overlappingWaiting = await trigger(api, "gated", { externalKey: "ext-complete" })
        expect(overlappingWaiting.status).toBe(409)
        expect(overlappingWaiting.body.error.code).toBe("external_key_conflict")

        // Another workflow with the same externalKey does not conflict.
        const otherWorkflow = await trigger(api, "tally", { externalKey: "ext-complete" })
        expect(otherWorkflow.status).toBe(201)
        await waitForRun(api, otherWorkflow.body.data.id, terminal)

        // Complete the waiting run -> re-triggering with the same externalKey succeeds.
        await call(`/v1/runs/${firstGated.body.data.id}/signal`, { signal: "approval", data: { decision: "ok" } })
        expect(await waitForRun(api, firstGated.body.data.id, terminal)).toMatchObject({ status: "completed" })

        const afterComplete = await trigger(api, "gated", { externalKey: "ext-complete" })
        expect(afterComplete.status).toBe(201)
        expect(afterComplete.body.data.id).not.toBe(firstGated.body.data.id)
        await call(`/v1/runs/${afterComplete.body.data.id}/cancel`)
        await waitForRun(api, afterComplete.body.data.id, terminal)

        // 2) Active running run conflicts, then succeeds after cancellation.
        const held = await trigger(api, "holder", { externalKey: "ext-cancel" })
        expect(held.status).toBe(201)
        await waitForRun(api, held.body.data.id, run => run.status === "running")

        const overlappingRunning = await trigger(api, "holder", { externalKey: "ext-cancel" })
        expect(overlappingRunning.status).toBe(409)
        expect(overlappingRunning.body.error.code).toBe("external_key_conflict")

        await call(`/v1/runs/${held.body.data.id}/cancel`)
        expect(await waitForRun(api, held.body.data.id, terminal)).toMatchObject({ status: "canceled" })

        const afterCancel = await trigger(api, "holder", { externalKey: "ext-cancel" })
        expect(afterCancel.status).toBe(201)
        await call(`/v1/runs/${afterCancel.body.data.id}/cancel`)
        await waitForRun(api, afterCancel.body.data.id, terminal)

        // 3) Failed terminal run allows re-triggering with the same externalKey.
        const firstFailed = await trigger(api, "failing", { externalKey: "ext-fail" })
        expect(firstFailed.status).toBe(201)
        expect(await waitForRun(api, firstFailed.body.data.id, terminal)).toMatchObject({ status: "failed" })

        const afterFail = await trigger(api, "failing", { externalKey: "ext-fail" })
        expect(afterFail.status).toBe(201)
        await waitForRun(api, afterFail.body.data.id, terminal)
      })
    })

    it("exposes WorkflowInfo.overlap and coexists reject, queue, allow, externalKey guard, empty key, and retry re-evaluation over HTTP", async () => {
      const dbPath = tempSqliteFile()
      let queueInFlight = 0
      let queuePeak = 0
      let allowInFlight = 0
      let allowPeak = 0
      let resolveBothAllow!: () => void
      const bothAllowEntered = new Promise<void>(resolve => {
        resolveBothAllow = resolve
      })
      let releaseAllow!: () => void
      const allowGate = new Promise<void>(resolve => {
        releaseAllow = resolve
      })

      const workflows = [
        defineWorkflow({
          id: "wf-reject",
          state: z.object({ fail: z.boolean().default(false) }),
          steps: ({ step }) => [
            step("gate", {
              input: z.object({ email: z.string().transform(raw => raw.trim().toLowerCase()) }),
              run: ({ state }) => {
                if (state.fail) throw new NonRetriableError("Forced failure.", { code: "forced_fail" })
              },
              pipe: ({ waitFor, signalName, done }) => (signalName === undefined ? waitFor("go") : done()),
            }),
          ],
          key: ({ input }) => input.email,
        }),
        defineWorkflow({
          id: "wf-queue",
          state: z.object({ entity: z.string() }),
          key: ({ state }) => state.entity,
          overlap: "queue",
          steps: ({ step }) => [
            step("work", {
              run: async () => {
                queueInFlight += 1
                queuePeak = Math.max(queuePeak, queueInFlight)
                await new Promise(resolve => setTimeout(resolve, 45))
                queueInFlight -= 1
              },
            }),
          ],
        }),
        defineWorkflow({
          id: "wf-allow",
          state: z.object({ entity: z.string() }),
          key: ({ state }) => state.entity,
          overlap: "allow",
          steps: ({ step }) => [
            step("parallel", {
              run: async () => {
                allowInFlight += 1
                allowPeak = Math.max(allowPeak, allowInFlight)
                if (allowInFlight === 2) resolveBothAllow()
                await allowGate
                allowInFlight -= 1
              },
            }),
          ],
        }),
      ]

      await withPipeServer({ database: { sqlite: dbPath }, workflows, worker: { concurrency: 6 } }, async server => {
        const api = apiWithBearer(server)
        const call = async (path: string, body?: unknown) => {
          const response = await api.request(path, post(body, bearer()))
          return { status: response.status, body: await json(response) }
        }

        // GET /v1/workflows and GET /v1/workflows/:id serialize overlap on both WorkflowInfo and graph.
        const listed = await json(await api.request("/v1/workflows", { headers: bearer() }))
        expect(listed.data.map((w: Record<string, any>) => [w.id, w.overlap, w.graph.overlap])).toEqual([
          ["wf-reject", "reject", "reject"],
          ["wf-queue", "queue", "queue"],
          ["wf-allow", "allow", "allow"],
        ])
        const detail = await json(await api.request("/v1/workflows/wf-reject", { headers: bearer() }))
        expect(detail.data.overlap).toBe("reject")
        expect(detail.data.graph.overlap).toBe("reject")

        // Explicit externalKey and empty derived key both return 400 invalid_request.
        const explicitErr = await trigger(api, "wf-reject", {
          input: { email: "ada@acme.io" },
          externalKey: "manual",
        })
        expect(explicitErr.status).toBe(400)
        expect(explicitErr.body.error.code).toBe("invalid_request")

        const emptyErr = await trigger(api, "wf-reject", { input: { email: "   " } })
        expect(emptyErr.status).toBe(400)
        expect(emptyErr.body.error.code).toBe("invalid_request")

        // Zod-normalized email collision returns 409 external_key_conflict.
        const first = await trigger(api, "wf-reject", { input: { email: "ada@acme.io" } })
        expect(first.status).toBe(201)
        expect(first.body.data.externalKey).toBe("ada@acme.io")
        await waitForRun(api, first.body.data.id, run => run.status === "waiting")

        const dup = await trigger(api, "wf-reject", { input: { email: "ADA@ACME.IO" } })
        expect(dup.status).toBe(409)
        expect(dup.body.error.code).toBe("external_key_conflict")

        // retry() re-evaluates key() over HTTP and rejects with 409 external_key_conflict if active.
        const failed = await trigger(api, "wf-reject", { input: { email: "fail@acme.io" }, state: { fail: true } })
        expect(failed.status).toBe(201)
        expect(await waitForRun(api, failed.body.data.id, terminal)).toMatchObject({ status: "failed" })

        const retryConflict = await call(`/v1/runs/${failed.body.data.id}/retry`, {
          input: { email: "ADA@ACME.IO" },
          patch: { fail: false },
        })
        expect(retryConflict.status).toBe(409)
        expect(retryConflict.body.error.code).toBe("external_key_conflict")

        const retryFree = await call(`/v1/runs/${failed.body.data.id}/retry`, {
          input: { email: "FREE@ACME.IO" },
          patch: { fail: false },
        })
        expect(retryFree.status).toBe(201)
        expect(retryFree.body.data.externalKey).toBe("free@acme.io")

        await call(`/v1/runs/${first.body.data.id}/signal`, { signal: "go", data: {} })
        await waitForRun(api, first.body.data.id, terminal)
        await waitForRun(api, retryFree.body.data.id, run => run.status === "waiting")
        await call(`/v1/runs/${retryFree.body.data.id}/signal`, { signal: "go", data: {} })
        await waitForRun(api, retryFree.body.data.id, terminal)

        // Queue workflow serializes overlapping runs without 409.
        const qRuns = await Promise.all([
          trigger(api, "wf-queue", { state: { entity: "e-1" } }),
          trigger(api, "wf-queue", { state: { entity: "e-1" } }),
          trigger(api, "wf-queue", { state: { entity: "e-1" } }),
        ])
        expect(qRuns.map(r => r.status)).toEqual([201, 201, 201])
        await Promise.all(qRuns.map(r => waitForRun(api, r.body.data.id, terminal)))
        expect(queuePeak).toBe(1)

        // Allow workflow runs overlapping triggers in parallel without 409 or locks.
        const [a1, a2] = await Promise.all([
          trigger(api, "wf-allow", { state: { entity: "e-1" } }),
          trigger(api, "wf-allow", { state: { entity: "e-1" } }),
        ])
        expect([a1.status, a2.status]).toEqual([201, 201])
        await bothAllowEntered
        expect(allowPeak).toBe(2)
        releaseAllow()
        await Promise.all([waitForRun(api, a1.body.data.id, terminal), waitForRun(api, a2.body.data.id, terminal)])
      })
    })

    it("beside a separate worker: triggers, queries, signals, cancels, and retries runs that another process executes", async () => {
      const database = tempSqliteFile()
      await withPipeServer({ workflows: workerWorkflows(), database: { sqlite: database } }, async () => {
        // The API holds only the pure specs: no step code, and no worker of its own.
        const api = await PipeApi.open({ workflows: apiSpecs(), database: { sqlite: database }, auth: AUTH })
        try {
          const call = async (path: string, body?: unknown) => {
            const response = await api.request(path, post(body, bearer()))
            return { status: response.status, body: await json(response) }
          }

          const ready = await api.request("/v1/ready")
          expect(await json(ready)).toEqual({ status: "ready", worker: null })

          const tally = (await trigger(api, "tally", { state: { n: 21 } })).body.data.id
          expect(await waitForRun(api, tally, terminal)).toMatchObject({ status: "completed", state: { n: 42 } })

          const gated = (await trigger(api, "gated", { state: {} })).body.data.id
          await waitForRun(api, gated, run => run.status === "waiting")
          expect(
            (await call(`/v1/runs/${gated}/signal`, { signal: "approval", data: { decision: "deferred" } })).status
          ).toBe(200)
          expect(await waitForRun(api, gated, terminal)).toMatchObject({
            status: "completed",
            state: { decision: "deferred" },
          })

          const held = (await trigger(api, "holder", { state: {} })).body.data.id
          await waitForRun(api, held, run => run.status === "running")
          expect((await call(`/v1/runs/${held}/cancel`)).body.data.status).toBe("canceled")
          await waitForRun(api, held, terminal)

          const failed = (await trigger(api, "failing", { state: {} })).body.data.id
          expect(await waitForRun(api, failed, terminal)).toMatchObject({
            status: "failed",
            error: { code: "payment_declined" },
          })
          const retried = await call(`/v1/runs/${failed}/retry`)
          expect(retried.status).toBe(201)
          await waitForRun(api, retried.body.data.id, terminal)
        } finally {
          // Concurrent close() calls share one shutdown promise and clean up the owned DB client.
          await Promise.all([api.close(), api.close()])
        }
      })
    })

    it("PipeServer http option: binds the API while starting and closes it on stop()", async () => {
      const order: string[] = []
      const server = new PipeServer<any>({
        workflows: workerWorkflows(),
        logger: { level: "silent" },
        http: { port: 0, auth: AUTH },
        hooks: {
          "server:stopping": async () => {
            // By the time the server announces its shutdown, it has already stopped taking requests.
            order.push(
              await fetch(`${url}/health`).then(
                () => "serving",
                () => "closed"
              )
            )
          },
        },
      })
      await server.start()
      const { url } = server.address!
      try {
        expect(await (await fetch(`${url}/ready`)).json()).toMatchObject({
          status: "ready",
          worker: { running: true, activeRuns: 0 },
        })
        const created = await fetch(`${url}/workflows/tally/runs`, {
          method: "POST",
          headers: { ...bearer(), "Content-Type": "application/json" },
          body: JSON.stringify({ state: { n: 3 } }),
        })
        expect(created.status).toBe(201)
      } finally {
        await server.stop()
      }

      expect(order).toEqual(["closed"])
      expect(server.address).toBeNull()
      await expect(fetch(`${url}/health`)).rejects.toThrow()
    })

    it("PipeServer http option: rolls the whole start back when the API cannot be served", async () => {
      const blocker = createNetServer()
      await new Promise<void>(resolve => blocker.listen(0, "127.0.0.1", resolve))
      const { port } = blocker.address() as { port: number }
      const server = new PipeServer<any>({
        workflows: workerWorkflows(),
        logger: { level: "silent" },
        http: { port, auth: AUTH },
      })

      const taken = await server.start().catch((error: unknown) => error)

      expect(taken).toMatchObject({ code: "http_listen_failed", details: { code: "EADDRINUSE" } })
      expect(server.isRunning).toBe(false)
      await new Promise<void>(resolve => blocker.close(() => resolve()))

      // Everything the failed start opened was closed again, so a corrected start works.
      const unauthenticated = new PipeServer<any>({
        workflows: workerWorkflows(),
        logger: { level: "silent" },
        http: { port: 0 },
      })
      expect(await unauthenticated.start().catch((error: unknown) => error)).toMatchObject({ code: "invalid_config" })
      expect(unauthenticated.isRunning).toBe(false)

      await withPipeServer({ workflows: workerWorkflows(), http: { port: 0, auth: AUTH } }, async active => {
        expect((await fetch(`${active.address!.url}/health`)).status).toBe(200)
      })
    })
  })
})
