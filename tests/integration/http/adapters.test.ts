import { createServer, type IncomingMessage, type RequestListener, type Server } from "node:http"
import type { AddressInfo } from "node:net"
import { afterEach, describe, expect, it } from "vitest"
import { toNodeHandler, toWebRequest } from "../../../src/http/node.js"
import { sendRaw } from "./helpers.js"

let server: Server | null = null

afterEach(async () => {
  const running = server
  server = null
  if (running) {
    await new Promise<void>((resolve, reject) => running.close(error => (error ? reject(error) : resolve())))
  }
})

/** Serve one handler on a port of its own and say where. */
async function listen(listener: RequestListener): Promise<string> {
  server = createServer(listener)
  await new Promise<void>((resolve, reject) => {
    server!.once("error", reject)
    server!.listen(0, "127.0.0.1", () => {
      server!.off("error", reject)
      resolve()
    })
  })
  const { port } = server.address() as AddressInfo
  return `http://127.0.0.1:${port}`
}

describe("http/node: toNodeHandler", () => {
  it("hands the handler a Web Standard request with the method, the path, the headers, and the body", async () => {
    const seen: Request[] = []
    // Large enough that it cannot have been buffered whole before the handler starts reading it.
    const body = "x".repeat(300_000)
    const url = await listen(
      toNodeHandler({
        async fetch(request) {
          seen.push(request)
          return Response.json({ length: (await request.text()).length })
        },
      })
    )

    const response = await fetch(`${url}/v1/runs?limit=5`, {
      method: "POST",
      headers: { "Content-Type": "text/plain", "X-Tag": "a", "Idempotency-Key": "key-1" },
      body,
    })

    expect(await response.json()).toEqual({ length: body.length })
    expect(seen).toHaveLength(1)
    const [request] = seen
    expect(request!.method).toBe("POST")
    expect(new URL(request!.url).pathname).toBe("/v1/runs")
    expect(new URL(request!.url).search).toBe("?limit=5")
    expect(request!.headers.get("content-type")).toBe("text/plain")
    expect(request!.headers.get("idempotency-key")).toBe("key-1")
  })

  it("passes a header the client sent more than once as Node joined it", async () => {
    const url = await listen(toNodeHandler({ fetch: request => Response.json({ tag: request.headers.get("x-tag") }) }))

    const response = await fetch(url, {
      headers: [
        ["X-Tag", "a"],
        ["X-Tag", "b"],
      ],
    })

    expect(await response.json()).toEqual({ tag: "a, b" })
  })

  it("writes a handler's response through, several Set-Cookie headers included", async () => {
    const url = await listen(
      toNodeHandler({
        fetch: () =>
          new Response("created", {
            status: 201,
            headers: [
              ["Content-Type", "text/plain"],
              ["Set-Cookie", "a=1"],
              ["Set-Cookie", "b=2"],
            ],
          }),
      })
    )

    const response = await fetch(url, { method: "POST", body: "{}" })

    expect(response.status).toBe(201)
    expect(response.headers.getSetCookie()).toEqual(["a=1", "b=2"])
    expect(await response.text()).toBe("created")
  })

  it("answers a handler that throws with an empty 500, and keeps serving", async () => {
    let calls = 0
    const url = await listen(
      toNodeHandler({
        fetch: () => {
          calls += 1
          if (calls === 1) throw new Error("the handler fell over")
          return Response.json({ ok: true })
        },
      })
    )

    const failed = await fetch(url)

    expect(failed.status).toBe(500)
    expect(await failed.text()).toBe("")
    expect(await (await fetch(url)).json()).toEqual({ ok: true })
  })

  it("answers a handler that rejects the same way as one that throws", async () => {
    const url = await listen(
      toNodeHandler({
        fetch: async () => {
          throw new Error("rejected later")
        },
      })
    )

    const response = await fetch(url)

    expect(response.status).toBe(500)
    expect(await response.text()).toBe("")
  })

  it("answers a request it cannot rebuild with an empty 500", async () => {
    const url = await listen(toNodeHandler({ fetch: () => Response.json({ ok: true }) }))
    const port = Number(new URL(url).port)

    // No URL can be built from that host, and `fetch` itself will not send one like it.
    expect(await sendRaw(port, "GET / HTTP/1.1\r\nHost: %zz\r\nConnection: close\r\n\r\n")).toBe(500)
  })

  it("ends the answer at once when the handler's response has no body", async () => {
    const url = await listen(toNodeHandler({ fetch: () => new Response(null, { status: 204 }) }))

    const response = await fetch(url)

    expect(response.status).toBe(204)
    expect(await response.text()).toBe("")
  })

  it("sends the status and headers of a HEAD answer, with no body", async () => {
    const url = await listen(toNodeHandler({ fetch: () => Response.json({ ok: true }) }))

    const head = await fetch(url, { method: "HEAD" })

    expect(head.status).toBe(200)
    expect(head.headers.get("content-type")).toBe("application/json")
    expect(await head.text()).toBe("")
  })
})

describe("http/node: toWebRequest", () => {
  /** What `toWebRequest` makes of a request Node already parsed. */
  function requestFor(init: {
    method?: string
    url?: string
    headers?: Record<string, string>
    encrypted?: boolean
  }): Request {
    const incoming = {
      method: init.method ?? "GET",
      url: init.url ?? "/",
      headers: init.headers ?? {},
      socket: { encrypted: init.encrypted ?? false },
    } as unknown as IncomingMessage
    return toWebRequest(incoming)
  }

  it("takes the host from the request, and the protocol from whether the socket is encrypted", () => {
    expect(requestFor({ url: "/a", headers: { host: "example.test" } }).url).toBe("http://example.test/a")
    expect(requestFor({ encrypted: true }).url).toBe("https://localhost/")
  })

  it("gives GET and HEAD no body at all", () => {
    expect(requestFor({ method: "GET" }).body).toBeNull()
    expect(requestFor({ method: "HEAD" }).body).toBeNull()
  })
})
