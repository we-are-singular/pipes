import Fastify, { type FastifyInstance } from "fastify"
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest"
import { pipesFastifyPlugin } from "../../../src/http/fastify.js"
import { PipeClient, type PipeServer } from "../../../src/index.js"
import { AUTH, bearer, sendRaw, TOKEN, workerWorkflows } from "../http/helpers.js"
import { startPipeServer } from "../runtime/helpers.js"
import { defineClientParitySuite, type ClientHarness } from "./parity.js"

/**
 * Mount the Pipes API on a fresh Fastify instance backed by an already-running `PipeServer`.
 * With `ownRoute`, the app also gets a route of its own outside the plugin's scope.
 */
async function mountFastify(
  server: PipeServer<any, any>,
  plugin: { prefix?: string; bodyLimit?: number } = { prefix: "/pipes" },
  ownRoute = false
) {
  const app: FastifyInstance = Fastify()
  if (ownRoute) app.post("/own", request => ({ echoed: request.body }))
  await app.register(pipesFastifyPlugin(server.api({ auth: AUTH }), plugin))
  await app.listen({ port: 0, host: "127.0.0.1" })
  const { port } = app.server.address() as { port: number }
  return { app, port, url: `http://127.0.0.1:${port}${plugin.prefix ?? ""}/v1` }
}

let parityServer: PipeServer<any, any> | null = null
let parityApp: FastifyInstance | null = null

const harness: ClientHarness = {
  name: "over Fastify v5",
  async open(workflows) {
    parityServer = await startPipeServer({ workflows })
    const mounted = await mountFastify(parityServer)
    parityApp = mounted.app
    return PipeClient.http({ baseUrl: mounted.url, token: TOKEN })
  },
  async close() {
    await parityApp?.close()
    parityApp = null
    await parityServer?.stop()
    parityServer = null
  },
}

defineClientParitySuite(harness)

describe("pipesFastifyPlugin", () => {
  let sharedServer: PipeServer<any, any>
  const apps: FastifyInstance[] = []

  beforeAll(async () => {
    sharedServer = await startPipeServer({ workflows: workerWorkflows() })
  })

  afterEach(async () => {
    await Promise.all(apps.splice(0).map(app => app.close()))
  })

  afterAll(async () => {
    await sharedServer.stop()
  })

  async function start(plugin: { prefix?: string; bodyLimit?: number } = { prefix: "/pipes" }, ownRoute = false) {
    const mounted = await mountFastify(sharedServer, plugin, ownRoute)
    apps.push(mounted.app)
    return mounted
  }

  it("keeps the API's own request guards, in the API's own error shape", async () => {
    const { url } = await start()

    const asText = await fetch(`${url}/workflows/tally/runs`, {
      method: "POST",
      headers: { ...bearer(), "Content-Type": "text/plain" },
      body: "{}",
    })
    expect(asText.status).toBe(415)
    expect(await asText.json()).toMatchObject({ error: { code: "unsupported_media_type" } })

    const malformed = await fetch(`${url}/workflows/tally/runs`, {
      method: "POST",
      headers: { ...bearer(), "Content-Type": "application/json" },
      body: "{not json",
    })
    expect(malformed.status).toBe(400)
    expect(await malformed.json()).toMatchObject({ error: { code: "invalid_request" } })
  })

  it("answers a body past Fastify's limit with the API's 413", async () => {
    const { url } = await start({ prefix: "/pipes", bodyLimit: 512 })

    const response = await fetch(`${url}/workflows/tally/runs`, {
      method: "POST",
      headers: { ...bearer(), "Content-Type": "application/json" },
      body: JSON.stringify({ state: { n: 1 }, padding: "x".repeat(2_048) }),
    })

    expect(response.status).toBe(413)
    expect(await response.json()).toEqual({
      error: {
        code: "payload_too_large",
        message: "Request body exceeds the limit of 512 bytes.",
        details: { maxBodyBytes: 512 },
      },
    })
  })

  it("leaves the rest of the Fastify app alone", async () => {
    const { port, url } = await start({ prefix: "/pipes" }, true)

    // The app's own route still gets Fastify's JSON parsing: the plugin dropped it only inside its scope.
    const echoed = await fetch(`http://127.0.0.1:${port}/own`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ hello: "world" }),
    })
    expect(await echoed.json()).toEqual({ echoed: { hello: "world" } })

    // Liveness is reachable through the prefix, and an unknown path gets the API's own envelope.
    expect(await (await fetch(`${url}/health`)).json()).toEqual({ status: "ok" })
    const unknown = await fetch(`http://127.0.0.1:${port}/pipes/not-a-route`, { headers: bearer() })
    expect(unknown.status).toBe(404)
    expect(await unknown.json()).toMatchObject({ error: { code: "not_found" } })
  })

  it("serves the API at the root of the app when no prefix is given", async () => {
    const { url } = await start({})

    expect(url).toMatch(/^http:\/\/127\.0\.0\.1:\d+\/v1$/)
    const client = PipeClient.http({ baseUrl: url, token: TOKEN })
    const { run } = await client.trigger("tally", { state: { n: 2 } })
    expect((await client.waitForRun(run.id, { pollIntervalMs: 10 })).state).toEqual({ n: 4 })
  })

  it("answers HEAD requests with the headers and no body", async () => {
    const { url } = await start()

    const head = await fetch(`${url}/health`, { method: "HEAD" })

    expect(head.status).toBe(200)
    expect(head.headers.get("content-type")).toBe("application/json")
    expect(await head.text()).toBe("")
  })

  it("answers a request it cannot rebuild with an empty 500, instead of leaving it hanging", async () => {
    const { port } = await start()

    // No URL can be built from that host, and so no Web Standard request reaches the API.
    const status = await sendRaw(port, "GET /pipes/v1/health HTTP/1.1\r\nHost: %zz\r\nConnection: close\r\n\r\n")

    expect(status).toBe(500)
  })

  it("supports idiomatic app.register(plugin, { prefix }), nested parent prefixes, and malformed Content-Type errors", async () => {
    const api = sharedServer.api({ auth: AUTH })

    const app = Fastify()
    apps.push(app)
    await app.register(pipesFastifyPlugin(api), { prefix: "/pipes" })
    await app.register(
      async parent => {
        await parent.register(pipesFastifyPlugin(api), { prefix: "/pipes" })
      },
      { prefix: "/api" }
    )
    await app.listen({ port: 0, host: "127.0.0.1" })
    const { port } = app.server.address() as { port: number }

    const directClient = PipeClient.http({ baseUrl: `http://127.0.0.1:${port}/pipes/v1`, token: TOKEN })
    const directRun = await directClient.trigger("tally", { state: { n: 3 } })
    expect((await directClient.waitForRun(directRun.run.id, { pollIntervalMs: 10 })).state).toEqual({ n: 6 })

    const nestedClient = PipeClient.http({ baseUrl: `http://127.0.0.1:${port}/api/pipes/v1`, token: TOKEN })
    const nestedRun = await nestedClient.trigger("tally", { state: { n: 4 } })
    expect((await nestedClient.waitForRun(nestedRun.run.id, { pollIntervalMs: 10 })).state).toEqual({ n: 8 })

    // Malformed Content-Type rejected by Fastify's content-type parser is mapped to the Pipes envelope.
    const malformedHeader = await fetch(`http://127.0.0.1:${port}/pipes/v1/workflows/tally/runs`, {
      method: "POST",
      headers: { ...bearer(), "Content-Type": ";;;" },
      body: "{}",
    })
    expect(malformedHeader.status).toBe(415)
    expect(await malformedHeader.json()).toMatchObject({ error: { code: "unsupported_media_type" } })
  })
})
