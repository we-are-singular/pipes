import { createServer, type Server } from "node:http"
import type { AddressInfo } from "node:net"
import { afterEach, describe, expect, it } from "vitest"
import { createHttpPipeClient } from "../../../src/index.js"

const servers: Server[] = []

afterEach(async () => {
  await Promise.all(
    servers.splice(0).map(
      http =>
        new Promise<void>(resolve => {
          http.close(() => resolve())
          http.closeAllConnections()
        })
    )
  )
})

async function startStubServer(
  handler: (req: import("node:http").IncomingMessage, res: import("node:http").ServerResponse) => void
): Promise<string> {
  const http = createServer(handler)
  await new Promise<void>((resolve, reject) => {
    http.once("error", reject)
    http.listen(0, "127.0.0.1", () => {
      http.off("error", reject)
      resolve()
    })
  })
  servers.push(http)
  const { port } = http.address() as AddressInfo
  return `http://127.0.0.1:${port}/v1`
}

describe("createHttpPipeClient hardening", () => {
  it("lets options.headers override options.token (static, async, and case-insensitive)", async () => {
    const seen: (string | null)[] = []
    const captureFetch: typeof fetch = async (input, init) => {
      const request = input instanceof Request ? input : new Request(input, init)
      seen.push(request.headers.get("authorization"))
      return Response.json({ data: [] })
    }

    const staticOverride = createHttpPipeClient({
      baseUrl: "http://pipes.local/v1",
      token: "fallback-token",
      headers: { Authorization: "Bearer static-override" },
      fetch: captureFetch,
    })
    await staticOverride.listWorkflows()

    const lowercaseOverride = createHttpPipeClient({
      baseUrl: "http://pipes.local/v1",
      token: "fallback-token",
      headers: { authorization: "Custom lowercase-override" },
      fetch: captureFetch,
    })
    await lowercaseOverride.listWorkflows()

    let counter = 0
    const dynamicOverride = createHttpPipeClient({
      baseUrl: "http://pipes.local/v1",
      token: "fallback-token",
      headers: async () => {
        counter += 1
        return { Authorization: `Bearer rotated-${counter}` }
      },
      fetch: captureFetch,
    })
    await dynamicOverride.listWorkflows()
    await dynamicOverride.listWorkflows()

    const extraWithoutAuth = createHttpPipeClient({
      baseUrl: "http://pipes.local/v1",
      token: "kept-token",
      headers: () => ({ "X-Trace-Id": "trace-1" }),
      fetch: captureFetch,
    })
    await extraWithoutAuth.listWorkflows()

    expect(seen).toEqual([
      "Bearer static-override",
      "Custom lowercase-override",
      "Bearer rotated-1",
      "Bearer rotated-2",
      "Bearer kept-token",
    ])
  })

  it("aborts hung requests with api_timeout and supports disabling with timeoutMs: 0", async () => {
    expect(() => createHttpPipeClient({ baseUrl: "http://pipes.local/v1", timeoutMs: -1 })).toThrow(
      expect.objectContaining({ name: "PipeError", code: "invalid_config" })
    )
    expect(() => createHttpPipeClient({ baseUrl: "http://pipes.local/v1", timeoutMs: Number.NaN })).toThrow(
      expect.objectContaining({ name: "PipeError", code: "invalid_config" })
    )

    const hangingUrl = await startStubServer(() => {
      // Intentionally leave the connection open without responding.
    })
    const timedOut = createHttpPipeClient({ baseUrl: hangingUrl, timeoutMs: 80 })
    const started = Date.now()
    const error = await timedOut.listWorkflows().catch((cause: unknown) => cause)
    const elapsed = Date.now() - started

    expect(error).toMatchObject({
      name: "PipeError",
      code: "api_timeout",
      details: { timeoutMs: 80 },
    })
    expect(elapsed).toBeLessThan(1_000)

    // Response body stalling after headers also trips api_timeout.
    const stallingBodyUrl = await startStubServer((_req, res) => {
      res.writeHead(200, { "Content-Type": "application/json" })
      res.write('{"data":')
      // Intentionally never call res.end().
    })
    const bodyTimedOut = createHttpPipeClient({ baseUrl: stallingBodyUrl, timeoutMs: 80 })
    const bodyError = await bodyTimedOut.listWorkflows().catch((cause: unknown) => cause)
    expect(bodyError).toMatchObject({
      name: "PipeError",
      code: "api_timeout",
      details: { timeoutMs: 80 },
    })

    // timeoutMs: 0 disables per-request timeouts.
    const slowUrl = await startStubServer((_req, res) => {
      setTimeout(() => {
        res.writeHead(200, { "Content-Type": "application/json" })
        res.end(JSON.stringify({ data: [] }))
      }, 120)
    })
    const disabledTimeout = createHttpPipeClient({ baseUrl: slowUrl, timeoutMs: 0 })
    expect(await disabledTimeout.listWorkflows()).toEqual([])
  })

  it("bounds waitForRun poll requests by the remaining timeout budget", async () => {
    // 1) Hung first poll on a client with a long (30s) or disabled (0) per-request timeout.
    const hangingUrl = await startStubServer(() => {
      // Never respond.
    })

    for (const clientTimeoutMs of [30_000, 0]) {
      const client = createHttpPipeClient({ baseUrl: hangingUrl, timeoutMs: clientTimeoutMs })
      const started = Date.now()
      const error = await client.waitForRun("run-hung", { timeoutMs: 120, pollIntervalMs: 20 }).catch(e => e)
      const elapsed = Date.now() - started

      expect(error, `client timeoutMs=${clientTimeoutMs}`).toMatchObject({
        name: "PipeError",
        code: "run_wait_timeout",
        details: { runId: "run-hung", timeoutMs: 120, status: null },
      })
      expect(elapsed, `client timeoutMs=${clientTimeoutMs}`).toBeLessThan(1_000)
    }

    // 2) First poll returns "running", second poll hangs -> aborts within remaining budget and preserves last status.
    let polls = 0
    const hangOnSecondUrl = await startStubServer((_req, res) => {
      polls += 1
      if (polls === 1) {
        res.writeHead(200, { "Content-Type": "application/json" })
        res.end(JSON.stringify({ data: { id: "run-2", status: "running" } }))
      }
      // Second poll hangs indefinitely.
    })
    const client = createHttpPipeClient({ baseUrl: hangOnSecondUrl, timeoutMs: 30_000 })
    const started = Date.now()
    const error = await client.waitForRun("run-2", { timeoutMs: 150, pollIntervalMs: 20 }).catch(e => e)
    const elapsed = Date.now() - started

    expect(error).toMatchObject({
      name: "PipeError",
      code: "run_wait_timeout",
      details: { runId: "run-2", timeoutMs: 150, status: "running" },
    })
    expect(elapsed).toBeLessThan(1_000)

    // 3) When client timeoutMs is shorter than waitForRun timeoutMs, a hung poll surfaces api_timeout.
    const shortClient = createHttpPipeClient({ baseUrl: hangingUrl, timeoutMs: 60 })
    const shortError = await shortClient.waitForRun("run-3", { timeoutMs: 5_000 }).catch(e => e)
    expect(shortError).toMatchObject({
      name: "PipeError",
      code: "api_timeout",
      details: { timeoutMs: 60 },
    })
  })

  it("wraps throwing header providers as invalid_config and maps error-body timeouts to api_timeout", async () => {
    const failingHeaders = createHttpPipeClient({
      baseUrl: "http://pipes.local/v1",
      headers: async () => {
        throw new Error("token cache unavailable")
      },
      fetch: async () => Response.json({ data: [] }),
    })
    const headerError = await failingHeaders.listWorkflows().catch((cause: unknown) => cause)
    expect(headerError).toMatchObject({
      name: "PipeError",
      code: "invalid_config",
      message: "Failed to compute request headers.",
    })

    // A non-2xx response whose body stalls must time out as `api_timeout`, not `api_error`.
    const stallingErrorUrl = await startStubServer((_req, res) => {
      res.writeHead(500, { "Content-Type": "application/json" })
      res.write('{"error":')
    })
    const client = createHttpPipeClient({ baseUrl: stallingErrorUrl, timeoutMs: 80 })
    const errorBodyTimeout = await client.listWorkflows().catch((cause: unknown) => cause)
    expect(errorBodyTimeout).toMatchObject({
      name: "PipeError",
      code: "api_timeout",
      details: { timeoutMs: 80 },
    })
  })

  it("allows one poll on waitForRun({ timeoutMs: 0 }) so already-finished runs resolve", async () => {
    const statusUrl = await startStubServer((req, res) => {
      const status = req.url?.includes("done-run") ? "completed" : "running"
      res.writeHead(200, { "Content-Type": "application/json" })
      res.end(JSON.stringify({ data: { id: status === "completed" ? "done-run" : "busy-run", status } }))
    })
    const client = createHttpPipeClient({ baseUrl: statusUrl })

    expect(await client.waitForRun("done-run", { timeoutMs: 0 })).toMatchObject({
      id: "done-run",
      status: "completed",
    })
    const busyTimeout = await client.waitForRun("busy-run", { timeoutMs: 0 }).catch((cause: unknown) => cause)
    expect(busyTimeout).toMatchObject({
      name: "PipeError",
      code: "run_wait_timeout",
      details: { runId: "busy-run", timeoutMs: 0, status: "running" },
    })

    // Custom `until` predicate works identically on timeoutMs: 0 for both matching and non-matching runs.
    expect(await client.waitForRun("busy-run", { until: run => run.status === "running", timeoutMs: 0 })).toMatchObject(
      {
        id: "busy-run",
        status: "running",
      }
    )
    const unmatched = await client
      .waitForRun("done-run", { until: run => run.status === "waiting", timeoutMs: 0 })
      .catch((cause: unknown) => cause)
    expect(unmatched).toMatchObject({
      name: "PipeError",
      code: "run_wait_timeout",
      message: 'Run "done-run" did not satisfy the condition within 0ms (status "completed").',
      details: { runId: "done-run", timeoutMs: 0, status: "completed" },
    })
  })
})
