import type { JsonValue } from "openworkflow/backend"
import type { RunInput } from "../driver/index.js"
import type { SignalEnvelope } from "../store.js"
import type { PipeConnection } from "./connect.js"
import { isGoneOrFinished } from "./guard.js"

/** Engine-side operations on workflow runs. Satisfied by the backend of any `PipeConnection`. */
export interface RunEngine {
  /** Create the engine run behind a pipes run. The engine assigns the run id. */
  createRun(params: {
    readonly workflowId: string
    readonly version: string
    readonly input: RunInput
    /** Optional earliest claim timestamp; `new Date(0)` prioritizes scheduled runs ahead of queued work. */
    readonly availableAt?: Date | null
  }): Promise<{ readonly id: string }>
  /** Cancel the engine run so no worker claims it. Resolves when it is already gone or finished. */
  cancelRun(runId: string): Promise<void>
  /** Deliver a signal to every run parked on `signal`. Returns the ids of the runs that received it. */
  sendSignal(params: {
    readonly signal: string
    readonly data: SignalEnvelope
    readonly idempotencyKey: string
  }): Promise<readonly string[]>
}

/** Back a `RunEngine` with a connection's OpenWorkflow backend. Needs no worker, so stateless API processes can use it too. */
export function connectionEngine(connection: Pick<PipeConnection, "backend">): RunEngine {
  const backend = connection.backend
  return {
    async createRun({ workflowId, version, input, availableAt = null }) {
      const run = await backend.createWorkflowRun({
        workflowName: workflowId,
        version,
        // Idempotency is owned by `pipes_runs.idempotency_key`, which outlives the engine's 24-hour window.
        idempotencyKey: null,
        config: {},
        context: null,
        input: input as unknown as JsonValue,
        parentStepAttemptNamespaceId: null,
        parentStepAttemptId: null,
        availableAt,
        deadlineAt: null,
      })
      return { id: run.id }
    },
    async cancelRun(runId) {
      try {
        await backend.cancelWorkflowRun({ workflowRunId: runId })
      } catch (error) {
        if (await isGoneOrFinished(backend, runId)) return
        throw error
      }
    },
    async sendSignal({ signal, data, idempotencyKey }) {
      const result = await backend.sendSignal({ signal, data: data as unknown as JsonValue, idempotencyKey })
      return result.workflowRunIds
    },
  }
}
