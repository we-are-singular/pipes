import { connect } from "node:net"
import { z } from "zod"
import {
  createPipes,
  definePipeWorkflowSpec,
  NonRetriableError,
  type AnyWorkflowSpec,
  type WorkflowDefinition,
} from "../../../src/index.js"

export const ApiState = z.object({
  n: z.number().int().default(0),
  decision: z.string().optional(),
})

export const TOKEN = "a-token-only-the-caller-knows"

export const AUTH = { type: "bearer", token: TOKEN } as const

export const bearer = (token: string = TOKEN): Record<string, string> => ({ Authorization: `Bearer ${token}` })

/** The step ids and state schema, with none of the step code: all an API process needs. */
export function apiSpecs(): readonly AnyWorkflowSpec[] {
  return [
    definePipeWorkflowSpec({ id: "tally", state: ApiState, steps: ["count", "record"] }),
    definePipeWorkflowSpec({ id: "gated", state: ApiState, steps: ["gate"] }),
    definePipeWorkflowSpec({ id: "failing", state: ApiState, steps: ["boom"] }),
    definePipeWorkflowSpec({ id: "holder", state: ApiState, steps: ["hold"] }),
  ]
}

/**
 * The executable counterparts of `apiSpecs`, for a worker process:
 * - `tally` doubles `n` and finishes,
 * - `gated` parks on `approval` and finishes with the decision it is given,
 * - `failing` always fails,
 * - `holder` runs until its run is canceled.
 */
export function workerWorkflows(): readonly WorkflowDefinition<any, any, any>[] {
  const pipes = createPipes()
  const tally = pipes.workflow({ id: "tally", state: ApiState, steps: ["count", "record"] as const })
  const gated = pipes.workflow({ id: "gated", state: ApiState, steps: ["gate"] as const })
  const failing = pipes.workflow({ id: "failing", state: ApiState, steps: ["boom"] as const })
  const holder = pipes.workflow({ id: "holder", state: ApiState, steps: ["hold"] as const })
  return [
    tally.build([
      tally.step("count", {
        run: ({ next }) =>
          next(draft => {
            draft.n *= 2
          }),
      }),
      tally.step("record", { run: ({ next }) => next() }),
    ]),
    gated.build([
      gated.step("gate", {
        run: ({ waitFor, signalName, signalData, done }) =>
          signalName === null ? waitFor("approval") : done({ decision: (signalData as { decision: string }).decision }),
      }),
    ]),
    failing.build([
      failing.step("boom", {
        run: () => {
          throw new NonRetriableError("Payment declined.", { code: "payment_declined" })
        },
      }),
    ]),
    holder.build([
      holder.step("hold", {
        // Ends only when the run is canceled, the way a cancellable unit of work does.
        run: async ({ signal, next }) => {
          await new Promise<never>((_, reject) => {
            signal.addEventListener("abort", () => reject(signal.reason), { once: true })
          })
          return next()
        },
      }),
    ]),
  ]
}

export async function json(response: Response): Promise<any> {
  return response.json()
}

/**
 * Send a request as raw bytes, for what `fetch` will not send, and resolve with the status it was
 * answered with. A request left hanging is rejected once `timeoutMs` has passed.
 */
export function sendRaw(port: number, request: string, timeoutMs = 5_000): Promise<number> {
  return new Promise((resolve, reject) => {
    const socket = connect(port, "127.0.0.1")
    let text = ""
    const timer = setTimeout(() => {
      socket.destroy()
      reject(new Error(`No answer to the raw request within ${timeoutMs}ms.`))
    }, timeoutMs)
    socket.on("connect", () => socket.write(request))
    socket.on("data", chunk => {
      text += chunk
    })
    socket.on("error", error => {
      clearTimeout(timer)
      reject(error)
    })
    socket.on("end", () => {
      clearTimeout(timer)
      resolve(Number(/^HTTP\/1\.1 (\d+)/.exec(text)?.[1]))
    })
  })
}

/** Send JSON the way a client would, with the content type every POST body must carry. */
export function post(body?: unknown, headers: Record<string, string> = {}): RequestInit {
  return {
    method: "POST",
    headers: { "Content-Type": "application/json", ...headers },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  }
}
