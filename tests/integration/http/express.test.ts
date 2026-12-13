import express from "express"
import type { Server } from "node:http"
import type { AddressInfo } from "node:net"
import { afterEach, describe, expect, it } from "vitest"
import { pipesExpressErrorHandler, pipesExpressMiddleware } from "../../../src/http/express.js"
import { createHttpPipeClient, PipeServer } from "../../../src/index.js"
import { defineClientParitySuite, type ClientHarness } from "../client/parity.js"
import { AUTH, bearer, sendRaw, TOKEN, workerWorkflows } from "./helpers.js"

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

async function startExpress(
  options: {
    workflows?: ReturnType<typeof workerWorkflows>
    prefix?: string
    useExpressJson?: boolean
    mountWithOptionPrefix?: boolean
    maxBodyBytes?: number
    ownRoute?: boolean
  } = {}
) {
  const {
    workflows = workerWorkflows(),
    prefix = "/pipes",
    useExpressJson = false,
    mountWithOptionPrefix = false,
    maxBodyBytes,
    ownRoute = false,
  } = options

  const pipeServer = new PipeServer<any>({ workflows, logger: { level: "silent" } })
  await pipeServer.start()
  running.push(pipeServer)

  const api = pipeServer.api({ auth: AUTH, ...(maxBodyBytes === undefined ? {} : { maxBodyBytes }) })
  const app = express()
  if (useExpressJson) app.use(express.json())
  if (mountWithOptionPrefix) {
    app.use(pipesExpressMiddleware(api, { prefix }))
  } else if (prefix) {
    app.use(prefix, pipesExpressMiddleware(api))
  } else {
    app.use(pipesExpressMiddleware(api))
  }
  if (ownRoute) {
    app.post("/own", express.json(), (req, res) => {
      res.json({ echoed: req.body })
    })
  }

  const http = await new Promise<Server>((resolve, reject) => {
    const listener = app.listen(0, "127.0.0.1", () => resolve(listener))
    listener.once("error", reject)
  })
  servers.push(http)
  const { port } = http.address() as AddressInfo
  return { server: pipeServer, http, port, url: `http://127.0.0.1:${port}${prefix}/v1` }
}

const rawHarness: ClientHarness = {
  name: "over Express (raw stream)",
  async open(workflows) {
    const { url } = await startExpress({ workflows, useExpressJson: false })
    return createHttpPipeClient({ baseUrl: url, token: TOKEN })
  },
  close: closeAll,
}

const jsonHarness: ClientHarness = {
  name: "over Express (behind express.json())",
  async open(workflows) {
    const { url } = await startExpress({ workflows, useExpressJson: true })
    return createHttpPipeClient({ baseUrl: url, token: TOKEN })
  },
  close: closeAll,
}

defineClientParitySuite(rawHarness)
defineClientParitySuite(jsonHarness)

describe("pipesExpressMiddleware", () => {
  it("keeps the API's request guards for raw streams in the Pipes error envelope", async () => {
    const { url } = await startExpress({ maxBodyBytes: 512 })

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
  })

  it("enforces body limits, media types, and object validation behind express.json()", async () => {
    const { url } = await startExpress({ useExpressJson: true, maxBodyBytes: 512 })

    const asText = await fetch(`${url}/workflows/tally/runs`, {
      method: "POST",
      headers: { ...bearer(), "Content-Type": "text/plain" },
      body: "{}",
    })
    expect(asText.status).toBe(415)
    expect(await asText.json()).toMatchObject({ error: { code: "unsupported_media_type" } })

    const arrayBody = await fetch(`${url}/workflows/tally/runs`, {
      method: "POST",
      headers: { ...bearer(), "Content-Type": "application/json" },
      body: JSON.stringify([{ state: { n: 1 } }]),
    })
    expect(arrayBody.status).toBe(400)
    expect(await arrayBody.json()).toMatchObject({
      error: { code: "invalid_request", message: "Request body must be a JSON object." },
    })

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
  })

  it("handles pre-parsed Buffer and string bodies from express.raw() and express.text()", async () => {
    const pipeServer = new PipeServer<any>({ workflows: workerWorkflows(), logger: { level: "silent" } })
    await pipeServer.start()
    running.push(pipeServer)
    const api = pipeServer.api({ auth: AUTH })

    const app = express()
    app.use("/raw", express.raw({ type: "*/*" }), pipesExpressMiddleware(api))
    app.use("/text", express.text({ type: "*/*" }), pipesExpressMiddleware(api))

    const http = await new Promise<Server>((resolve, reject) => {
      const listener = app.listen(0, "127.0.0.1", () => resolve(listener))
      listener.once("error", reject)
    })
    servers.push(http)
    const { port } = http.address() as AddressInfo

    const fromRaw = await fetch(`http://127.0.0.1:${port}/raw/v1/workflows/tally/runs`, {
      method: "POST",
      headers: { ...bearer(), "Content-Type": "application/json" },
      body: JSON.stringify({ state: { n: 5 } }),
    })
    expect(fromRaw.status).toBe(201)

    const fromText = await fetch(`http://127.0.0.1:${port}/text/v1/workflows/tally/runs`, {
      method: "POST",
      headers: { ...bearer(), "Content-Type": "text/plain" },
      body: JSON.stringify({ state: { n: 5 } }),
    })
    expect(fromText.status).toBe(415)
  })

  it("leaves host Express routes untouched and supports root mounting and option prefix", async () => {
    const { port, url } = await startExpress({ prefix: "/pipes", mountWithOptionPrefix: true, ownRoute: true })

    const echoed = await fetch(`http://127.0.0.1:${port}/own`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ hello: "express" }),
    })
    expect(await echoed.json()).toEqual({ echoed: { hello: "express" } })
    expect(await (await fetch(`${url}/health`)).json()).toEqual({ status: "ok" })

    const root = await startExpress({ prefix: "" })
    const client = createHttpPipeClient({ baseUrl: root.url, token: TOKEN })
    const { run } = await client.trigger("tally", { state: { n: 3 } })
    expect((await client.waitForRun(run.id)).state).toEqual({ n: 6 })
  })

  it("answers HEAD requests cleanly and returns 500 for unparseable Host headers", async () => {
    const { port, url } = await startExpress()

    const head = await fetch(`${url}/health`, { method: "HEAD" })
    expect(head.status).toBe(200)
    expect(head.headers.get("content-type")).toBe("application/json")
    expect(await head.text()).toBe("")

    const status = await sendRaw(port, "GET /pipes/v1/health HTTP/1.1\r\nHost: %zz\r\nConnection: close\r\n\r\n")
    expect(status).toBe(500)
  })

  it("maps upstream express.json() parse and size errors into the Pipes envelope via pipesExpressErrorHandler", async () => {
    const pipeServer = new PipeServer<any>({ workflows: workerWorkflows(), logger: { level: "silent" } })
    await pipeServer.start()
    running.push(pipeServer)
    const api = pipeServer.api({ auth: AUTH })

    const app = express()
    app.use(express.json({ limit: "512b" }))
    app.use("/pipes", pipesExpressMiddleware(api))
    app.get("/boom", () => {
      throw new Error("host boom")
    })
    app.use("/pipes", pipesExpressErrorHandler)
    app.use((error: Error, _req: express.Request, res: express.Response, _next: express.NextFunction) => {
      res.status(500).json({ hostError: error.message })
    })

    const http = await new Promise<Server>((resolve, reject) => {
      const listener = app.listen(0, "127.0.0.1", () => resolve(listener))
      listener.once("error", reject)
    })
    servers.push(http)
    const { port } = http.address() as AddressInfo

    const malformed = await fetch(`http://127.0.0.1:${port}/pipes/v1/workflows/tally/runs`, {
      method: "POST",
      headers: { ...bearer(), "Content-Type": "application/json" },
      body: "{not json",
    })
    expect(malformed.status).toBe(400)
    expect(await malformed.json()).toMatchObject({ error: { code: "invalid_request" } })

    const tooLarge = await fetch(`http://127.0.0.1:${port}/pipes/v1/workflows/tally/runs`, {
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

    // Host errors outside body-parser continue to the host Express error handler.
    const hostBoom = await fetch(`http://127.0.0.1:${port}/boom`)
    expect(hostBoom.status).toBe(500)
    expect(await hostBoom.json()).toEqual({ hostError: "host boom" })
  })
})
