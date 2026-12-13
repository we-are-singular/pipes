import { afterEach, describe, expect, it, vi } from "vitest"
import { createHttpPipeClient, type PipeApi, PipeServer } from "../../../src/index.js"
import { AUTH, TOKEN, workerWorkflows } from "../http/helpers.js"
import { defineClientParitySuite, type ClientHarness } from "./parity.js"

vi.setConfig({ testTimeout: 60_000 })

const running: { readonly stop: () => Promise<unknown> }[] = []
const apis: PipeApi[] = []

afterEach(async () => {
  await Promise.all(apis.splice(0).map(api => api.close()))
  await Promise.all(running.splice(0).map(resource => resource.stop()))
})

/** A worker with its API listening on a free port: the Node adapter, end to end over TCP. */
async function start(workflows = workerWorkflows()): Promise<PipeApi> {
  const server = new PipeServer<any>({ workflows, logger: { level: "silent" } })
  await server.start()
  running.push(server)
  const api = await server.api({ auth: AUTH }).listen({ port: 0 })
  apis.push(api)
  return api
}

const harness: ClientHarness = {
  name: "over the Node adapter",
  async open(workflows) {
    const api = await start(workflows)
    return createHttpPipeClient({ baseUrl: api.address!.url, token: TOKEN })
  },
  async close() {
    await Promise.all(apis.splice(0).map(api => api.close()))
    await Promise.all(running.splice(0).map(resource => resource.stop()))
  },
}

defineClientParitySuite(harness)

describe("createHttpPipeClient", () => {
  it("reports an API it cannot reach, and a response that is not the API's", async () => {
    const unreachable = createHttpPipeClient({ baseUrl: "http://127.0.0.1:1/v1", token: TOKEN, fetch })
    const failure = await unreachable.listWorkflows().catch((error: unknown) => error)

    expect(failure).toMatchObject({ name: "PipeError", code: "api_unreachable" })

    // Something answers on that address, but with a page of its own rather than the API's envelope.
    const other = createHttpPipeClient({
      baseUrl: "http://127.0.0.1:1/v1",
      fetch: async () => new Response("<html>Bad Gateway</html>", { status: 502, statusText: "Bad Gateway" }),
    })
    expect(await other.listWorkflows().catch((error: unknown) => error)).toMatchObject({
      name: "PipeError",
      code: "api_error",
      status: 502,
      message: "The Pipes API at http://127.0.0.1:1/v1 answered 502 Bad Gateway.",
    })
  })

  it("sends the bearer token, extra headers, and the idempotency key where the API expects them", async () => {
    const api = await start()
    const calls: { url: string; method: string; headers: Headers; body: string }[] = []
    const client = createHttpPipeClient({
      baseUrl: `${api.address!.url}/`,
      token: TOKEN,
      headers: () => ({ "x-request-id": "req-1" }),
      fetch: async (input, init) => {
        const request = input instanceof Request ? input : new Request(input, init)
        // Read the body off a copy: the request itself still has to be sent.
        calls.push({
          url: request.url,
          method: request.method,
          headers: request.headers,
          body: await request.clone().text(),
        })
        return fetch(request)
      },
    })

    await client.trigger("tally", { state: { n: 1 }, idempotencyKey: "once" })

    const [call] = calls
    expect(call?.url).toBe(`${api.address!.url}/workflows/tally/runs`)
    expect(call?.method).toBe("POST")
    expect(call?.headers.get("authorization")).toBe(`Bearer ${TOKEN}`)
    expect(call?.headers.get("idempotency-key")).toBe("once")
    expect(call?.headers.get("content-type")).toBe("application/json")
    expect(call?.headers.get("x-request-id")).toBe("req-1")
    // Only what the caller set is sent; the key travelled in the header, not the body.
    expect(JSON.parse(call!.body)).toEqual({ state: { n: 1 } })
  })

  it("encodes identifiers and query values instead of trusting them", async () => {
    const api = await start()
    const urls: string[] = []
    const client = createHttpPipeClient({
      baseUrl: api.address!.url,
      token: TOKEN,
      fetch: async (input, init) => {
        urls.push(new Request(input, init).url)
        // Enough of an API to answer the reads this test makes.
        return Response.json({ data: [], pagination: { next: null } })
      },
    })

    await client.getRun("a/b ?c")
    await client.listRuns({ externalKey: "kebab & co", status: "running" }, { limit: 5, cursor: "a+b/c==" })

    expect(urls[0]).toMatch(/\/runs\/a%2Fb%20%3Fc$/)
    const query = new URL(urls[1]!).searchParams
    expect(query.get("externalKey")).toBe("kebab & co")
    expect(query.get("status")).toBe("running")
    expect(query.get("limit")).toBe("5")
    expect(query.get("cursor")).toBe("a+b/c==")
    expect([...query.keys()]).toEqual(["externalKey", "status", "limit", "cursor"])
  })

  it("talks to an API mounted under a custom base path", async () => {
    const server = new PipeServer<any>({ workflows: workerWorkflows(), logger: { level: "silent" } })
    await server.start()
    running.push(server)
    const api = await server.api({ auth: AUTH, basePath: "control" }).listen({ port: 0 })
    apis.push(api)
    const client = createHttpPipeClient({ baseUrl: api.address!.url, token: TOKEN })

    const { run } = await client.trigger("tally", { state: { n: 2 } })

    expect((await client.waitForRun(run.id)).state).toEqual({ n: 4 })
  })
})
