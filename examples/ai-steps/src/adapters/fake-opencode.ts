import type { AssistantMessage, Session, TextPart } from "@opencode-ai/sdk"

export interface FakeOpencode {
  /** Hand this to `createOpencodeClient` as its `fetch`. */
  readonly fetch: (request: Request) => Promise<Response>
  /** Ids of the sessions the agent was told to stop working on. */
  readonly stopped: readonly string[]
}

export interface FakeOpencodeOptions {
  /** What the agent says it changed, for the prompt it was given. */
  readonly answer: (prompt: string) => string
  /** Answer this many prompts with a server error before answering any. */
  readonly failFirstPrompts?: number
  /** Prompts matching this are never answered. Only an abort ends the wait. */
  readonly hangOn?: RegExp
}

/**
 * An OpenCode server with no agent behind it: as much of its HTTP API as the calls in `src/adapters/sdks.ts`
 * need, answered from a function. The SDK cannot tell it from the real one.
 */
export function fakeOpencode(options: FakeOpencodeOptions): FakeOpencode {
  const stopped: string[] = []
  let failuresLeft = options.failFirstPrompts ?? 0

  const fetch = async (request: Request): Promise<Response> => {
    const url = new URL(request.url)
    const prompt = url.pathname.match(/^\/session\/([^/]+)\/message$/)
    const abort = url.pathname.match(/^\/session\/([^/]+)\/abort$/)

    if (request.method === "POST" && url.pathname === "/session") {
      const now = Date.now()
      const session: Session = {
        id: `ses_${now}`,
        projectID: "example",
        directory: "/",
        title: "A fix",
        version: "1.0.0",
        time: { created: now, updated: now },
      }
      return Response.json(session)
    }
    if (request.method === "POST" && prompt) {
      if (failuresLeft > 0) {
        failuresLeft -= 1
        return Response.json({ name: "InternalServerError", data: { message: "The agent crashed." } }, { status: 500 })
      }
      const { parts } = (await request.json()) as { parts: [{ type: string; text: string }] }
      const text = parts.map(part => part.text).join("\n")
      if (options.hangOn?.test(text)) return untilAborted(request)
      const now = Date.now()
      const sessionID = prompt[1]!
      const id = `msg_${now}`
      const info: AssistantMessage = {
        id,
        sessionID,
        role: "assistant",
        time: { created: now, completed: now + 1 },
        parentID: "build",
        modelID: "a-model",
        providerID: "a-provider",
        mode: "build",
        path: { cwd: "/", root: "/" },
        cost: 0.0123,
        tokens: { input: 811, output: 97, reasoning: 0, cache: { read: 0, write: 0 } },
      }
      const answer: TextPart[] = [
        { id: `part_${now}`, sessionID, messageID: id, type: "text", text: options.answer(text) },
      ]
      return Response.json({ info, parts: answer })
    }
    if (request.method === "POST" && abort) {
      stopped.push(abort[1]!)
      return Response.json(true)
    }
    return Response.json(
      { name: "NotFoundError", data: { message: `No route ${request.method} ${url.pathname}.` } },
      { status: 404 }
    )
  }

  return { fetch, stopped }
}

/** A response that only arrives if the caller gives up first. */
function untilAborted(request: Request): Promise<Response> {
  return new Promise((_resolve, reject) => {
    request.signal.addEventListener("abort", () => reject(request.signal.reason), { once: true })
  })
}
