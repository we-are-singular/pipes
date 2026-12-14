import { mkdtempSync, rmSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { afterAll, expect } from "vitest"
import { z } from "zod"
import { PipeError, PipeServer, type PipeRun, type PipeServerOptions } from "../../../src/index.js"

/** Workflow state used by most runtime tests: a counter plus a trace of every step execution. */
export const CounterState = z.object({
  n: z.number().int().default(0),
  trace: z.array(z.string()).default([]),
})

/** Directories made by `tempSqliteFile`, for the file that called it to clean up. */
const runtimeDirectories: string[] = []

/**
 * A fresh SQLite file in its own directory, so a server can be stopped and restarted on the same data.
 * The directory is removed once the test file that asked for it has finished.
 */
export function tempSqliteFile(): string {
  const directory = mkdtempSync(join(tmpdir(), "pipes-runtime-"))
  runtimeDirectories.push(directory)
  return join(directory, "state.db")
}

afterAll(() => {
  // Best effort: a database a server still has open cannot go yet, and that must not fail the file.
  for (const directory of runtimeDirectories.splice(0)) {
    try {
      rmSync(directory, { recursive: true, force: true })
    } catch {
      // Left behind for the operating system to clear with the rest of the temporary directory.
    }
  }
})

/**
 * Ask `read` every `intervalMs` until its answer satisfies `condition`, then resolve with that answer.
 * A condition that never holds fails the test once `timeoutMs` has passed, quoting how `describe` saw
 * the last answer.
 */
export async function pollUntil<T>(
  read: () => Promise<T>,
  condition: (value: T) => boolean,
  waiting: {
    /** What is being waited for, for the failure message. */
    readonly subject: string
    readonly describe: (value: T) => string
    readonly timeoutMs?: number
    readonly intervalMs?: number
  }
): Promise<T> {
  const timeoutMs = waiting.timeoutMs ?? 10_000
  const deadline = Date.now() + timeoutMs
  for (;;) {
    const value = await read()
    if (condition(value)) return value
    if (Date.now() >= deadline) {
      throw new Error(
        `${waiting.subject} never satisfied the condition within ${timeoutMs}ms (${waiting.describe(value)}).`
      )
    }
    await new Promise(resolve => setTimeout(resolve, waiting.intervalMs ?? 10))
  }
}

/** Poll until the run satisfies `predicate`, failing the test if it never does. */
export function waitForStatus<TRun extends PipeRun<any, any, any, any> = PipeRun>(
  client: { getRun(runId: string): Promise<TRun> },
  runId: string,
  predicate: (run: TRun) => boolean,
  timeoutMs = 10_000
): Promise<TRun> {
  return pollUntil(() => client.getRun(runId), predicate, {
    subject: `Run ${runId}`,
    describe: run => `status "${run.status}", step "${String(run.currentStep)}"`,
    timeoutMs,
    intervalMs: 10,
  })
}

/** Start a silent `PipeServer` (defaulting to in-memory SQLite) and resolve once it is running. */
export async function startPipeServer(options: PipeServerOptions<any, any>): Promise<PipeServer<any, any>> {
  const server = new PipeServer<any, any>({
    logger: { level: "silent" },
    ...options,
  })
  await server.start()
  return server
}

/** Start a silent `PipeServer`, run `fn`, and guarantee `server.stop()` in `finally`. */
export async function withPipeServer<T>(
  options: PipeServerOptions<any, any>,
  fn: (server: PipeServer<any, any>) => Promise<T>
): Promise<T> {
  const server = await startPipeServer(options)
  try {
    return await fn(server)
  } finally {
    await server.stop()
  }
}

/** Resolve a promise the test can settle by hand. */
export function deferred<T = void>(): {
  readonly promise: Promise<T>
  readonly resolve: (value: T) => void
  readonly reject: (error: unknown) => void
} {
  let resolve!: (value: T) => void
  let reject!: (error: unknown) => void
  const promise = new Promise<T>((res, rej) => {
    resolve = res
    reject = rej
  })
  return { promise, resolve, reject }
}

/** Rejects as soon as `signal` aborts (or immediately if already aborted), as a well-behaved step should. */
export function rejectOnAbort(signal: AbortSignal): Promise<never> {
  if (signal.aborted) return Promise.reject(signal.reason)
  return new Promise<never>((_, reject) => {
    signal.addEventListener("abort", () => reject(signal.reason), { once: true })
  })
}

export function expectPipeError(error: unknown, code: string, status?: number): void {
  expect(error).toBeInstanceOf(PipeError)
  expect(error).toMatchObject({ code, ...(status === undefined ? {} : { status }) })
}
