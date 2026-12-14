import type { Server } from "node:http"
import { connect, type AddressInfo } from "node:net"
import { z } from "zod"
import { defineWorkflow, NonRetriableError, type AnyWorkflowDefinition } from "../../../src/index.js"

export const ApiState = z.object({
  n: z.number().int().default(0),
  decision: z.string().optional(),
})

export const TOKEN = "a-token-only-the-caller-knows"

export const AUTH = { type: "bearer", token: TOKEN } as const

export const bearer = (token: string = TOKEN): Record<string, string> => ({ Authorization: `Bearer ${token}` })

/** Workflow definitions with no-op steps for standalone API/client processes that never execute steps. */
export function apiSpecs(): readonly AnyWorkflowDefinition[] {
  return [
    defineWorkflow({
      id: "tally",
      meta: { category: "math", owner: "billing" },
      state: ApiState,
      steps: ({ step }) => [
        step("count", { meta: { kind: "compute" }, run: () => {} }),
        step("record", { meta: { kind: "sink" }, run: () => {} }),
      ],
    }),
    defineWorkflow({
      id: "gated",
      state: ApiState,
      steps: ({ step }) => [step("gate", { run: () => {} })],
    }),
    defineWorkflow({
      id: "failing",
      state: ApiState,
      steps: ({ step }) => [step("boom", { run: () => {} })],
    }),
    defineWorkflow({
      id: "holder",
      state: ApiState,
      steps: ({ step }) => [step("hold", { run: () => {} })],
    }),
  ]
}

/**
 * The executable counterparts of `apiSpecs`, for a worker process:
 * - `tally` doubles `n` and finishes with `{ recorded: n }`,
 * - `gated` parks on `approval` and finishes with the decision it is given,
 * - `failing` always fails,
 * - `holder` runs until its run is canceled.
 */
export function workerWorkflows(): readonly AnyWorkflowDefinition[] {
  return [
    defineWorkflow({
      id: "tally",
      meta: { category: "math", owner: "billing" },
      state: ApiState,
      steps: ({ step }) => [
        step("count", {
          meta: { kind: "compute" },
          output: z.object({ doubled: z.number().int() }),
          run: ({ state }) => ({ doubled: state.n * 2 }),
          pipe: ({ output, next }) =>
            next(draft => {
              draft.n = output.doubled
            }),
        }),
        step("record", {
          meta: { kind: "sink" },
          output: z.object({ recorded: z.number().int() }),
          run: ({ state }) => ({ recorded: state.n }),
        }),
      ],
    }),
    defineWorkflow({
      id: "gated",
      state: ApiState,
      signals: { approval: z.object({ decision: z.string() }) },
      steps: ({ step }) => [
        step("gate", {
          output: z.object({ gateOpened: z.boolean() }),
          run: () => ({ gateOpened: true }),
          pipe: ({ waitFor, signalName, signalData, done }) =>
            signalName === undefined ? waitFor("approval") : done({ decision: signalData.decision }),
        }),
      ],
    }),
    defineWorkflow({
      id: "failing",
      state: ApiState,
      steps: ({ step }) => [
        step("boom", {
          run: () => {
            throw new NonRetriableError("Payment declined.", { code: "payment_declined" })
          },
        }),
      ],
    }),
    defineWorkflow({
      id: "holder",
      state: ApiState,
      steps: ({ step }) => [
        step("hold", {
          // Ends only when the run is canceled, the way a cancellable unit of work does.
          run: async ({ signal }) => {
            await new Promise<never>((_, reject) => {
              signal.addEventListener("abort", () => reject(signal.reason), { once: true })
            })
          },
        }),
      ],
    }),
  ]
}

export async function json(response: Response): Promise<any> {
  return response.json()
}

/** Bind a Node `http.Server` to an ephemeral loopback port and resolve with that port. */
export async function listenHttpServer(http: Server): Promise<number> {
  await new Promise<void>((resolve, reject) => {
    http.once("error", reject)
    http.listen(0, "127.0.0.1", () => {
      http.off("error", reject)
      resolve()
    })
  })
  return (http.address() as AddressInfo).port
}

/** Close a Node `http.Server` promptly, terminating idle keep-alive sockets so teardown never stalls. */
export function closeHttpServer(http: Server): Promise<void> {
  return new Promise<void>((resolve, reject) => {
    http.close(error => (error ? reject(error) : resolve()))
    http.closeIdleConnections()
  })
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

/**
 * Multi-step typed workflow used to verify `input`/`output`, `fail()` atomic state patches
 * with preserved attempt `output`, and `retry({ startAt, input })` semantics.
 */
export function typedRetryWorkflow(): AnyWorkflowDefinition<any> {
  return defineWorkflow({
    id: "typed-retry",
    meta: { domain: "orders", tier: "critical" },
    state: z.object({
      seen: z.array(z.string()).default([]),
      shouldFailCharge: z.boolean().default(true),
    }),
    steps: ({ step }) => [
      step("prepare", {
        meta: { stage: "prepare" },
        input: z.object({ orderId: z.string().min(1), amount: z.number().int().positive() }),
        output: z.object({ invoiceId: z.string(), cents: z.number().int() }),
        run: ({ input }) => ({ invoiceId: `inv-${input.orderId}`, cents: input.amount * 100 }),
        pipe: ({ output, next }) =>
          next(draft => {
            draft.seen.push(`prepare:${output.invoiceId}:${output.cents}`)
          }),
      }),
      step("charge", {
        meta: { stage: "charge" },
        input: z.object({ invoiceId: z.string().min(1), cents: z.number().int().positive() }),
        output: z.object({ txId: z.string(), cents: z.number().int() }),
        run: ({ input }) => ({ txId: `tx-${input.invoiceId}`, cents: input.cents }),
        pipe: ({ state, output, next, fail }) =>
          state.shouldFailCharge
            ? fail("Card declined.", {
                code: "card_declined",
                patch: draft => {
                  draft.seen.push(`failed:${output.txId}`)
                },
                note: "declined by issuer",
              })
            : next(draft => {
                draft.seen.push(`charged:${output.txId}`)
              }),
      }),
      step("ship", {
        meta: { stage: "ship" },
        input: z.object({ txId: z.string().min(1), cents: z.number().int().positive() }),
        output: z.object({ tracking: z.string() }),
        run: ({ input }) => ({ tracking: `trk-${input.txId}` }),
      }),
    ],
  })
}

/**
 * Workflow instrumented with per-run `run` and `pipe` invocation counters to verify that
 * `waitFor()` -> signal wakes directly into `pipe()` without re-executing `run()`.
 */
export function createWaitResumeWorkflow(): {
  readonly workflow: AnyWorkflowDefinition<any>
  readonly counts: (runId: string) => { readonly run: number; readonly pipe: number }
} {
  const runCounts = new Map<string, number>()
  const pipeCounts = new Map<string, number>()
  const workflow = defineWorkflow({
    id: "wait-resume",
    meta: { domain: "approvals" },
    state: z.object({
      note: z.string().default(""),
      resolvedBy: z.string().optional(),
    }),
    signals: { approve: z.object({ by: z.string() }) },
    steps: ({ step }) => [
      step("review", {
        meta: { stage: "review" },
        input: z.object({ item: z.string().min(1) }),
        output: z.object({ computed: z.string() }),
        run: ({ runId, input }) => {
          runCounts.set(runId, (runCounts.get(runId) ?? 0) + 1)
          return { computed: `checked:${input.item}` }
        },
        pipe: ({ runId, output, signalName, signalData, waitFor, done }) => {
          pipeCounts.set(runId, (pipeCounts.get(runId) ?? 0) + 1)
          if (signalName === undefined) {
            return waitFor("approve", { patch: { note: `waiting:${output.computed}` } })
          }
          return done({ resolvedBy: signalData.by, note: `done:${output.computed}` })
        },
      }),
    ],
  })
  return {
    workflow,
    counts: runId => ({ run: runCounts.get(runId) ?? 0, pipe: pipeCounts.get(runId) ?? 0 }),
  }
}

/**
 * Workflow exercising delayed `retry({ delayMs })`, `next({ delayMs })`, and `goto({ delayMs })`
 * with `delayMs > 0` in one run.
 */
export function delayedDirectivesWorkflow(): AnyWorkflowDefinition<any> {
  return defineWorkflow({
    id: "delayed-flow",
    state: z.object({ trace: z.array(z.string()).default([]) }),
    steps: ({ step }) => [
      step("retryStep", {
        input: z.object({ tag: z.string().min(1) }),
        output: z.object({ tag: z.string(), attempt: z.number().int() }),
        run: ({ input, attempt }) => ({ tag: input.tag, attempt }),
        pipe: ({ output, attempt, retry, next }) =>
          attempt === 1
            ? retry({
                input: { tag: `${output.tag}-r2` },
                patch: draft => {
                  draft.trace.push("retry:1")
                },
                delayMs: 30,
                note: "backoff-retry",
              })
            : next(
                draft => {
                  draft.trace.push(`next:${output.tag}`)
                },
                { delayMs: 30, note: "delayed-next" }
              ),
      }),
      step("hopStep", {
        input: z.object({ tag: z.string(), attempt: z.number().int() }),
        output: z.object({ jumpedFrom: z.string() }),
        run: ({ input }) => ({ jumpedFrom: `${input.tag}#${input.attempt}` }),
        pipe: ({ output, goto }) =>
          goto("finishStep", {
            input: { summary: output.jumpedFrom },
            patch: draft => {
              draft.trace.push(`goto:${output.jumpedFrom}`)
            },
            delayMs: 30,
            note: "delayed-goto",
          }),
      }),
      step("skippedStep", {
        pipe: ({ fail }) => fail("skippedStep should never run"),
      }),
      step("finishStep", {
        input: z.object({ summary: z.string() }),
        output: z.object({ final: z.string() }),
        run: ({ input }) => ({ final: `ok:${input.summary}` }),
        pipe: ({ output, done }) =>
          done(draft => {
            draft.trace.push(`done:${output.final}`)
          }),
      }),
    ],
  })
}
