import {
  AmlRuntime,
  createTraceSummaryCollector,
  type AgentProvider,
  type AmlRenderable,
  type TraceSummary,
} from "@aml-jsx/sdk"
import type { StepMetrics } from "@we-are-singular/pipes"

/** One AML evaluation, as a workflow step gets it back. */
export interface AmlResult {
  /** The tree's final text: an agent's answer, or JSON for one that answered to a schema. */
  readonly text: string
  /** What the evaluation used, in the shape pipes records. */
  readonly telemetry: StepMetrics
}

/** What a step uses to evaluate AML trees during a single attempt. */
export interface Aml {
  /** Evaluates one tree. Rejects as soon as `signal` aborts. */
  evaluate(tree: AmlRenderable, signal: AbortSignal): Promise<AmlResult>
}

/** A per-attempt AML session disposed automatically by `PipeServer` when the attempt ends. */
export interface AmlSession extends Aml {
  [Symbol.asyncDispose](): Promise<void>
}

/** AML's own measurements, counted the way this app wants them on a run. */
function telemetryOf(summary: TraceSummary): StepMetrics {
  return {
    counters: {
      evaluations: 1,
      agentTurns: summary.agents.turns.count,
      agentSessions: summary.agents.sessions.count,
      toolCalls: summary.acpToolCalls.count,
    },
    spans: [{ name: "aml.evaluate", durationMs: Math.round(summary.durationMs) }],
  }
}

/**
 * The whole of the glue between AML and pipes. As far as pipes is concerned a step is a function that
 * uses `ctx`; it never learns that an agent framework ran.
 *
 * The provider decides whether a real agent is used: `claudeAgent()` and the other factories the SDK
 * ships drop in here, and nothing in `src/workflows/` or `src/components/` changes.
 */
export class AmlAdapter {
  readonly #provider: AgentProvider
  readonly #open = new Set<AmlSession>()

  constructor(provider: AgentProvider) {
    this.#provider = provider
  }

  /** How many per-step sessions have been opened and not yet disposed. */
  get openSessions(): number {
    return this.#open.size
  }

  /** Opens one isolated AML session for a single step attempt. */
  session(): AmlSession {
    const collector = createTraceSummaryCollector()
    const runIds = new Set<string>()
    const provider = this.#provider

    const session: AmlSession = {
      async evaluate(tree, signal) {
        const runtime = new AmlRuntime({ agentProvider: provider, trace: collector.trace })
        let runId: string | undefined
        runtime.on("start", event => {
          runId = event.runId
          runIds.add(event.runId)
        })

        const text = await runtime.evaluate(tree, { signal })

        const summary = runId ? collector.forRun(runId) : undefined
        if (runId) {
          collector.deleteRun(runId)
          runIds.delete(runId)
        }
        return { text, telemetry: summary ? telemetryOf(summary) : {} }
      },
      [Symbol.asyncDispose]: async () => {
        // Clean up any trace state left behind if an evaluation threw or was aborted mid-flight.
        for (const id of runIds) collector.deleteRun(id)
        runIds.clear()
        this.#open.delete(session)
      },
    }

    this.#open.add(session)
    return session
  }
}
