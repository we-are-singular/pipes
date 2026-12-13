import type { IncomingMessage, RequestListener, ServerResponse } from "node:http"
import { Readable } from "node:stream"
import { pipeline } from "node:stream/promises"
import type { ReadableStream as WebReadableStream } from "node:stream/web"

/** Anything with a Web Standard `fetch`, such as `PipeApi`. */
export interface FetchHandler {
  fetch(request: Request): Response | Promise<Response>
}

/** The one extra option a Web Standard `Request` needs to accept a body it has not finished reading. */
export interface StreamingRequestInit extends RequestInit {
  readonly duplex: "half"
}

/** Where a Node request was sent and with which headers: what a Web Standard `Request` is built from. */
export function requestHead(incoming: IncomingMessage): { readonly headers: Headers; readonly url: URL } {
  const headers = new Headers()
  for (const [name, value] of Object.entries(incoming.headers)) {
    if (value === undefined) continue
    if (Array.isArray(value)) {
      for (const item of value) headers.append(name, item)
    } else {
      headers.set(name, value)
    }
  }
  // `encrypted` only exists on a TLS socket, and the plain `http` module types this as a TCP one.
  const encrypted = (incoming.socket as { encrypted?: boolean }).encrypted === true
  const url = new URL(incoming.url ?? "/", `${encrypted ? "https" : "http"}://${incoming.headers.host ?? "localhost"}`)
  return { headers, url }
}

/** True when an incoming Node HTTP request can carry a message body per RFC 9112. */
export function hasWireBody(incoming: IncomingMessage): boolean {
  const method = incoming.method ?? "GET"
  if (method === "GET" || method === "HEAD") return false
  if (incoming.headers["transfer-encoding"] !== undefined) return true
  const length = incoming.headers["content-length"]
  return length !== undefined && length.trim() !== "0"
}

/** Rebuild, as a Web Standard request, what a Node server just received. */
export function toWebRequest(incoming: IncomingMessage): Request {
  const { headers, url } = requestHead(incoming)
  const method = incoming.method ?? "GET"
  // Empty requests and GET/HEAD carry no body; everything else is streamed straight through.
  const init: StreamingRequestInit = {
    method,
    headers,
    ...(hasWireBody(incoming) ? { body: Readable.toWeb(incoming) as WebReadableStream<Uint8Array> } : {}),
    duplex: "half",
  }
  return new Request(url, init)
}

/**
 * Answer a Node response with what `respond` returns, and with an empty `500` when that fails: by then
 * the response is not trusted to describe the problem.
 */
export async function answerWith(outgoing: ServerResponse, respond: () => Response | Promise<Response>): Promise<void> {
  try {
    const response = await respond()
    outgoing.statusCode = response.status
    response.headers.forEach((value, name) => outgoing.setHeader(name, value))
    const cookies = response.headers.getSetCookie()
    if (cookies.length > 0) outgoing.setHeader("set-cookie", cookies)
    if (response.body === null) {
      outgoing.end()
      return
    }
    await pipeline(Readable.fromWeb(response.body as WebReadableStream<Uint8Array>), outgoing)
  } catch {
    // Once bytes have been sent the status line is gone; all that is left is to drop the connection.
    if (outgoing.headersSent) outgoing.destroy()
    else outgoing.writeHead(500).end()
  }
}

/**
 * Adapt a Web Standard handler for `node:http`:
 *
 * ```ts
 * createServer(toNodeHandler(api)).listen(3000)
 * ```
 *
 * A handler that throws gets an empty `500`: by then the response is not trusted to describe the problem.
 */
export function toNodeHandler(fetcher: FetchHandler): RequestListener {
  // Node wants its listener back right away, so the answer is sent without being awaited here.
  return (incoming, outgoing) => {
    void answerWith(outgoing, () => fetcher.fetch(toWebRequest(incoming)))
  }
}
