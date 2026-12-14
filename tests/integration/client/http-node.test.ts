import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest"
import { z } from "zod"
import { defineWorkflow, PipeClient, PipeServer, type PipeApi } from "../../../src/index.js"
import { AUTH, TOKEN } from "../http/helpers.js"
import { startPipeServer } from "../runtime/helpers.js"
import { defineClientParitySuite, type ClientHarness } from "./parity.js"

vi.setConfig({ testTimeout: 60_000 })

let parityServer: PipeServer<any, any> | null = null
let parityApi: PipeApi | null = null

const harness: ClientHarness = {
  name: "over the Node adapter",
  async open(workflows) {
    parityServer = await startPipeServer({ workflows })
    parityApi = await parityServer.api({ auth: AUTH }).listen({ port: 0 })
    return PipeClient.http({ baseUrl: parityApi.address!.url, token: TOKEN })
  },
  async close() {
    await parityApi?.close()
    parityApi = null
    await parityServer?.stop()
    parityServer = null
  },
}

defineClientParitySuite(harness)

describe("PipeClient.http", () => {
  const tallyWorkflow = defineWorkflow({
    id: "tally",
    state: z.object({ n: z.number().int().default(0) }),
    steps: ({ step }) => [
      step("count", {
        output: z.object({ doubled: z.number().int() }),
        run: ({ state }) => ({ doubled: state.n * 2 }),
        pipe: ({ output, next }) =>
          next(draft => {
            draft.n = output.doubled
          }),
      }),
    ],
  })
  const pingWorkflow = defineWorkflow({
    id: "ping",
    meta: { kind: "health" },
    state: z.object({ ok: z.boolean().default(true) }),
    steps: ({ step }) => [
      step("pong", {
        meta: { fast: true },
        output: z.object({ pong: z.boolean() }),
        run: () => ({ pong: true }),
      }),
    ],
  })
  const orderWorkflow = defineWorkflow({
    id: "order",
    meta: { domain: "commerce" },
    state: z.object({ failCharge: z.boolean().default(true), audited: z.boolean().default(false) }),
    steps: ({ step }) => [
      step("price", {
        meta: { stage: "pricing" },
        input: z.object({ sku: z.string(), qty: z.number().int().positive() }),
        output: z.object({ sku: z.string(), total: z.number().int() }),
        run: ({ input }) => ({ sku: input.sku, total: input.qty * 15 }),
      }),
      step("charge", {
        meta: { stage: "billing" },
        input: z.object({ sku: z.string(), total: z.number().int() }),
        output: z.object({ receipt: z.string() }),
        run: ({ input }) => ({ receipt: `${input.sku}:${input.total}` }),
        pipe: ({ state, fail, done }) =>
          state.failCharge
            ? fail("Declined.", { code: "declined", patch: { audited: true }, note: "card declined" })
            : done({ audited: true }),
      }),
    ],
  })

  const sharedServer = new PipeServer({
    workflows: [tallyWorkflow, pingWorkflow, orderWorkflow],
    logger: { level: "silent" },
  })
  type WorkerServer = typeof sharedServer
  type WorkerApi = ReturnType<WorkerServer["api"]>
  let sharedApi: WorkerApi
  const extraApis: WorkerApi[] = []

  beforeAll(async () => {
    await sharedServer.start()
    sharedApi = await sharedServer.api({ auth: AUTH }).listen({ port: 0 })
  })

  afterEach(async () => {
    await Promise.all(extraApis.splice(0).map(api => api.close()))
  })

  afterAll(async () => {
    await sharedApi.close()
    await sharedServer.stop()
  })

  it("reports an API it cannot reach, and a response that is not the API's", async () => {
    const unreachable = PipeClient.http({ baseUrl: "http://127.0.0.1:1/v1", token: TOKEN, fetch })
    const failure = await unreachable.listWorkflows().catch((error: unknown) => error)

    expect(failure).toMatchObject({ name: "PipeError", code: "api_unreachable" })

    // Something answers on that address, but with a page of its own rather than the API's envelope.
    const other = PipeClient.http({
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
    const api = sharedApi
    const calls: { url: string; method: string; headers: Headers; body: string }[] = []
    const client = PipeClient.http({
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
    const urls: string[] = []
    const client = PipeClient.http({
      baseUrl: sharedApi.address!.url,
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
    const api = await sharedServer.api({ auth: AUTH, basePath: "control" }).listen({ port: 0 })
    extraApis.push(api)
    const client = PipeClient.http({ baseUrl: api.address!.url, token: TOKEN })

    const { run } = await client.trigger("tally", { state: { n: 2 } })

    expect((await client.waitForRun(run.id, { pollIntervalMs: 10 })).state).toEqual({ n: 4 })
  })

  it("preserves full typed PipeClient.http<WorkerServer> parity across trigger, retry, and read methods", async () => {
    const client = PipeClient.http<WorkerServer>({ baseUrl: sharedApi.address!.url, token: TOKEN })

    // listWorkflows & getWorkflow carry workflow meta and step meta.
    const workflows = await client.listWorkflows()
    expect(workflows.filter(w => w.id === "ping" || w.id === "order").map(w => [w.id, w.meta])).toEqual([
      ["ping", { kind: "health" }],
      ["order", { domain: "commerce" }],
    ])
    const orderDetail = await client.getWorkflow("order")
    expect(orderDetail.meta).toEqual({ domain: "commerce" })
    expect(orderDetail.graph.steps.map(s => [s.id, s.meta])).toEqual([
      ["price", { stage: "pricing" }],
      ["charge", { stage: "billing" }],
    ])

    // 1-arg trigger when both state and input are optional.
    const pinged = await client.trigger("ping")
    const pingDone = await client.waitForRun<"ping">(pinged.run.id, { pollIntervalMs: 10 })
    expect(pingDone).toMatchObject({ status: "completed", input: null, output: { pong: true }, state: { ok: true } })

    // Typed trigger with required `input` and omitted optional `state`.
    const ordered = await client.trigger("order", { input: { sku: "widget", qty: 3 } })
    const failed = await client.waitForRun<"order">(ordered.run.id, { pollIntervalMs: 10 })
    expect(failed).toMatchObject({
      status: "failed",
      input: { sku: "widget", qty: 3 },
      output: null,
      state: { failCharge: true, audited: true },
      error: { code: "declined", stepId: "charge" },
    })

    // getRun, listRuns, and listSteps return clean UI-ready input/output without internal outcome fields.
    const fetched = await client.getRun<"order">(failed.id)
    expect(fetched.input).toEqual({ sku: "widget", qty: 3 })
    expect(fetched.output).toBeNull()

    const runsPage = await client.listRuns({ workflowId: "order" })
    expect(runsPage.data[0]?.input).toEqual({ sku: "widget", qty: 3 })

    const stepsPage = await client.listSteps(failed.id)
    expect(stepsPage.data.map(s => [s.stepId, s.input, s.output])).toEqual([
      ["price", { sku: "widget", qty: 3 }, { sku: "widget", total: 45 }],
      ["charge", { sku: "widget", total: 45 }, { receipt: "widget:45" }],
    ])
    for (const s of stepsPage.data) {
      expect("outcome" in s).toBe(false)
    }

    // Typed retry with startAt, explicit input override, patch, and note.
    const retried = await client.retry(failed.id, {
      startAt: "charge",
      input: { sku: "widget", total: 99 },
      patch: { failCharge: false },
      note: "manual override",
    })
    const completed = await client.waitForRun<"order">(retried.id, { pollIntervalMs: 10 })
    expect(completed).toMatchObject({
      status: "completed",
      input: { sku: "widget", total: 99 },
      output: { receipt: "widget:99" },
      state: { failCharge: false, audited: true },
    })
  })
})
