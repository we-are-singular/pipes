import { defineContext, PipeServer, type DatabaseConfig, type InferContext } from "@we-are-singular/pipes"
import { publishWorkflow } from "./workflows/publish.js"

// One worker is one process. Start as many as the queue needs; they share nothing but the database.
//   PIPE_NODE=a DATABASE_URL=... node dist/worker.js
//   PIPE_NODE=b DATABASE_URL=... node dist/worker.js

export interface BuildInput {
  readonly site: string
  readonly commit: string
  readonly durationMs: number
}

/**
 * Built once per step attempt. This is where a node's own resources belong: its name, a client for a
 * service only it can reach, or a connection a step has to close again.
 */
function createWorkerContext(node: string, emit: (event: string, fields: object) => void) {
  return defineContext(() => ({
    node,
    build: ({ site, durationMs }: BuildInput, signal: AbortSignal) =>
      new Promise<void>((resolve, reject) => {
        if (signal.aborted) {
          emit("build aborted", { site })
          reject(signal.reason)
          return
        }
        const onAbort = (): void => {
          clearTimeout(timer)
          emit("build aborted", { site })
          reject(signal.reason)
        }
        const timer = setTimeout(() => {
          signal.removeEventListener("abort", onAbort)
          if (signal.aborted) {
            emit("build aborted", { site })
            reject(signal.reason)
            return
          }
          resolve()
        }, durationMs)
        signal.addEventListener("abort", onAbort, { once: true })
      }),
  }))
}

declare module "@we-are-singular/pipes" {
  interface PipeRegister {
    ctx: InferContext<ReturnType<typeof createWorkerContext>>
  }
}

const url = process.env.DATABASE_URL
if (!url) {
  console.error("Set DATABASE_URL to a PostgreSQL connection string.")
  process.exit(2)
}

const node = process.env.PIPE_NODE ?? `node-${process.pid}`
const quiet = process.env.PIPE_QUIET === "1"
const database: DatabaseConfig = {
  postgresUrl: url,
  schema: process.env.PIPES_SCHEMA,
  namespace: process.env.PIPES_NAMESPACE,
}

/** One line per event on stdout, so another process can follow this one along. */
function emit(event: string, fields: object): void {
  if (quiet) console.log(JSON.stringify({ event, node, ...fields }))
}

const server = new PipeServer({
  workflows: [publishWorkflow],
  database,
  // Reject overlapping active publishes for the same `(workflowId, externalKey)` with `409 external_key_conflict`,
  // while permitting a fresh run for the same key once the prior run finishes.
  uniqueExternalKey: "active",
  ctx: createWorkerContext(node, emit),
  worker: {
    concurrency: Number(process.env.PIPE_CONCURRENCY ?? 2),
    leaseDurationMs: Number(process.env.PIPE_LEASE_MS ?? 60_000),
  },
  ...(quiet ? { logger: { level: "silent" as const } } : {}),
  hooks: {
    "step:before": event =>
      emit("step:before", {
        runId: event.runId,
        workflowId: event.workflowId,
        externalKey: event.externalKey,
        stepId: event.stepId,
      }),
    "step:transition": event =>
      emit("step:transition", {
        runId: event.runId,
        workflowId: event.workflowId,
        externalKey: event.externalKey,
        outcome: event.outcome,
        toStep: event.toStep,
      }),
    "wait:parked": event =>
      emit("wait:parked", {
        runId: event.runId,
        workflowId: event.workflowId,
        externalKey: event.externalKey,
        signal: event.waiting.signal,
      }),
    "workflow:complete": event =>
      emit("workflow:complete", {
        runId: event.runId,
        workflowId: event.workflowId,
        externalKey: event.externalKey,
      }),
  },
  // SIGINT or SIGTERM stops the worker cleanly: running steps finish or park, then the process exits.
  handleSignals: true,
})

/** Exported type for remote callers (`PipeClient.http<WorkerServer>(...)`); erased at runtime. */
export type WorkerServer = typeof server

await server.start()
emit("ready", {})
