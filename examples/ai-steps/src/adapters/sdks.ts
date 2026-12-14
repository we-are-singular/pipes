import type { OpencodeClient } from "@opencode-ai/sdk"
import { generateText, Output, type LanguageModel } from "ai"
import type { PipeCtxInfo, StepMetrics } from "@we-are-singular/pipes"
import type { z } from "zod"

export interface AssistantOptions {
  /** Any AI SDK model: the one your provider package exports. */
  readonly model: LanguageModel
  /** A client for a running OpenCode server, created with the checkout as its `directory`. */
  readonly opencode: OpencodeClient
}

export type StepScope = Pick<PipeCtxInfo, "signal" | "logger">

export interface Assistants {
  /** One structured answer from a model. Rejects as soon as `scope.signal` aborts. */
  ask<A>(schema: z.ZodType<A>, instruction: string, scope: StepScope): Promise<{ answer: A; telemetry: StepMetrics }>
  /** Has the coding agent change the code for an issue, and says what it changed. */
  fix(
    issue: { readonly title: string; readonly area: string },
    scope: StepScope
  ): Promise<{ change: string; telemetry: StepMetrics }>
}

/** Tokens and time under names both SDKs share, so a run's totals add up across its steps. */
function spent(
  call: string,
  startedAt: number,
  tokens: { readonly input: number; readonly output: number },
  more: Readonly<Record<string, number>> = {}
): StepMetrics {
  return {
    counters: { calls: 1, inputTokens: tokens.input, outputTokens: tokens.output, ...more },
    spans: [{ name: call, durationMs: Math.round(performance.now() - startedAt) }],
  }
}

/** The two SDKs, behind the two things a step can ask of them. Neither is imported in workflow code. */
export function createAssistants(options: AssistantOptions): Assistants {
  return {
    async ask(schema, instruction, { signal, logger }) {
      const startedAt = performance.now()
      logger.debug("Calling AI SDK generateText")
      // Retries are off: a failed call is the step's to retry, on the schedule the step declares.
      const { output, usage } = await generateText({
        model: options.model,
        prompt: instruction,
        output: Output.object({ schema }),
        abortSignal: signal,
        maxRetries: 0,
      })
      return {
        answer: schema.parse(output),
        telemetry: spent("ai.generateText", startedAt, {
          input: usage.inputTokens ?? 0,
          output: usage.outputTokens ?? 0,
        }),
      }
    },

    async fix(issue, { signal, logger }) {
      const startedAt = performance.now()
      logger.debug("Opening OpenCode session", { title: issue.title, area: issue.area })
      const { data: session } = await options.opencode.session.create({
        body: { title: issue.title },
        signal,
        throwOnError: true,
      })
      // A canceled run has to stop the agent, not only stop waiting for it.
      const stop = (): void => {
        void options.opencode.session.abort({ path: { id: session.id } }).catch(() => {})
      }
      // If the signal aborted while `session.create()` was in flight, abort the new session immediately.
      if (signal.aborted) {
        stop()
        signal.throwIfAborted()
      }
      signal.addEventListener("abort", stop, { once: true })
      try {
        const { data: answer } = await options.opencode.session.prompt({
          path: { id: session.id },
          body: {
            parts: [{ type: "text", text: `Fix "${issue.title}" in the ${issue.area} area. Say what you changed.` }],
          },
          signal,
          throwOnError: true,
        })
        return {
          change: answer.parts.flatMap(part => (part.type === "text" ? [part.text] : [])).join("\n"),
          // OpenCode reports what its session used, and what it cost, on the message.
          telemetry: spent("opencode.prompt", startedAt, answer.info.tokens, { costUsd: answer.info.cost }),
        }
      } finally {
        signal.removeEventListener("abort", stop)
      }
    },
  }
}
