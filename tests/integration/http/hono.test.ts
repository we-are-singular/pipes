import { Hono } from "hono"
import { createServer, type Server } from "node:http"
import type { AddressInfo } from "node:net"
import { afterEach, describe, expect, it } from "vitest"
import { mountPipeApi, pipesHonoApp } from "../../../src/http/hono.js"
import { toNodeHandler } from "../../../src/http/node.js"
import { createHttpPipeClient, PipeServer } from "../../../src/index.js"
import { defineClientParitySuite, type ClientHarness } from "../client/parity.js"
import { AUTH, bearer, TOKEN, workerWorkflows } from "./helpers.js"

const running: { readonly stop: () => Promise<unknown> }[] = []
const servers: Server[] = []

async function closeAll(): Promise<void> {
  await Promise.all(
    servers.splice(0).map(
      http =>
        new Promise<void>((resolve, reject) => {
          http.close(error => (error ? reject(error) : resolve()))
          http.closeIdleConnections()
        })
    )
  )
  await Promise.all(running.splice(0).map(resource => resource.stop()))
}

afterEach(closeAll)

async function startHono(
  options: {
    workflows?: ReturnType<typeof workerWorkflows>
    prefix?: string
    useRouteHelper?: boolean
    maxBodyBytes?: number
    ownRoute?: boolean
  } = {}
) {
  const {
    workflows = workerWorkflows(),
    prefix = "/pipes",
    useRouteHelper = false,
    maxBodyBytes,
    ownRoute = false,
  } = options

  const pipeServer = new PipeServer<any>({ workflows, logger: { level: "silent" } })
  await pipeServer.start()
  running.push(pipeServer)

  const api = pipeServer.api({ auth: AUTH, ...(maxBodyBytes === undefined ? {} : { maxBodyBytes }) })
  const app = new Hono()
  if (ownRoute) {
    app.post("/own", async c => c.json({ echoed: await c.req.json() }))
  }
  if (useRouteHelper) {
    app.route(prefix || "/", pipesHonoApp(api))
  } else {
    mountPipeApi(app, api, prefix ? { prefix } : {})
  }

  const http = createServer(toNodeHandler(app))
  await new Promise<void>((resolve, reject) => {
    http.once("error", reject)
    http.listen(0, "127.0.0.1", () => {
      http.off("error", reject)
      resolve()
    })
  })
  servers.push(http)
  const { port } = http.address() as AddressInfo
  return { server: pipeServer, app, http, port, url: `http://127.0.0.1:${port}${prefix}/v1` }
}

const harness: ClientHarness = {
  name: "over mounted Hono",
  async open(workflows) {
    const { url } = await startHono({ workflows, prefix: "/pipes" })
    return createHttpPipeClient({ baseUrl: url, token: TOKEN })
  },
  close: closeAll,
}

defineClientParitySuite(harness)

describe("http/hono: pipesHonoApp and mountPipeApi", () => {
  it("composes via app.route() and keeps API request guards intact", async () => {
    const { url } = await startHono({ useRouteHelper: true, maxBodyBytes: 512 })

    const asText = await fetch(`${url}/workflows/tally/runs`, {
      method: "POST",
      headers: { ...bearer(), "Content-Type": "text/plain" },
      body: "{}",
    })
    expect(asText.status).toBe(415)
    expect(await asText.json()).toMatchObject({ error: { code: "unsupported_media_type" } })

    const tooLarge = await fetch(`${url}/workflows/tally/runs`, {
      method: "POST",
      headers: { ...bearer(), "Content-Type": "application/json" },
      body: JSON.stringify({ state: { n: 1 }, padding: "x".repeat(2_048) }),
    })
    expect(tooLarge.status).toBe(413)
    expect(await tooLarge.json()).toEqual({
      error: {
        code: "payload_too_large",
        message: "Request body exceeds the limit of 512 bytes.",
        details: { maxBodyBytes: 512 },
      },
    })

    const head = await fetch(`${url}/health`, { method: "HEAD" })
    expect(head.status).toBe(200)
    expect(head.headers.get("content-type")).toBe("application/json")
    expect(await head.text()).toBe("")
  })

  it("leaves host Hono routes untouched and works at root or under a nested basePath", async () => {
    const { port, url } = await startHono({ prefix: "/pipes", ownRoute: true })

    const echoed = await fetch(`http://127.0.0.1:${port}/own`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ hello: "hono" }),
    })
    expect(await echoed.json()).toEqual({ echoed: { hello: "hono" } })
    expect(await (await fetch(`${url}/health`)).json()).toEqual({ status: "ok" })

    const root = await startHono({ prefix: "", ownRoute: true })
    expect(
      await (
        await fetch(`http://127.0.0.1:${root.port}/own`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ root: true }),
        })
      ).json()
    ).toEqual({ echoed: { root: true } })
    const client = createHttpPipeClient({ baseUrl: root.url, token: TOKEN })
    const { run } = await client.trigger("tally", { state: { n: 4 } })
    expect((await client.waitForRun(run.id)).state).toEqual({ n: 8 })

    // Nested basePath inside an existing Hono app strips the full mounted prefix automatically.
    const nested = new Hono()
    nested.basePath("/api").route("/pipes", pipesHonoApp(root.server.api({ auth: AUTH })))
    const health = await nested.request("/api/pipes/v1/health")
    expect(health.status).toBe(200)
    expect(await health.json()).toEqual({ status: "ok" })
    expect((await nested.request("/api/pipes/v1/workflows")).status).toBe(401)
    expect((await nested.request("/api/pipes/v1/workflows", { headers: bearer() })).status).toBe(200)

    // Parameterized mount prefixes strip concrete matched segments (including percent-encoded values).
    const parameterized = new Hono()
    parameterized.route("/projects/:projectId/pipes", pipesHonoApp(root.server.api({ auth: AUTH })))
    expect((await parameterized.request("/projects/proj-42/pipes/v1/health")).status).toBe(200)
    expect((await parameterized.request("/projects/team%20alpha/pipes/v1/workflows")).status).toBe(401)
    const triggered = await parameterized.request("/projects/team%20alpha/pipes/v1/workflows/tally/runs", {
      method: "POST",
      headers: { ...bearer(), "Content-Type": "application/json" },
      body: JSON.stringify({ state: { n: 7 } }),
    })
    expect(triggered.status).toBe(201)
  })
})
