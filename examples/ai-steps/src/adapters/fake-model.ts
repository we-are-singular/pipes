import { MockLanguageModelV4 } from "ai/test"

/** What the model answers to a prompt, as the object a structured call is waiting for. */
export type Say = (prompt: string) => Record<string, unknown>

export interface FakeModelOptions {
  /** Fail this many calls with a server error before answering any. */
  readonly failFirstCalls?: number
}

/** A model with no provider behind it: it answers each prompt from a function, as JSON. */
export function fakeModel(say: Say, options: FakeModelOptions = {}): MockLanguageModelV4 {
  let failuresLeft = options.failFirstCalls ?? 0
  return new MockLanguageModelV4({
    provider: "fake",
    modelId: "fake-model",
    doGenerate: async call => {
      if (failuresLeft > 0) {
        failuresLeft -= 1
        throw new Error("The model endpoint answered 503.")
      }
      const prompt = call.prompt
        .map(message =>
          typeof message.content === "string"
            ? message.content
            : message.content.flatMap(part => (part.type === "text" ? [part.text] : []))
        )
        .join("\n")
      return {
        content: [{ type: "text", text: JSON.stringify(say(prompt)) }],
        finishReason: { unified: "stop", raw: undefined },
        usage: {
          inputTokens: { total: prompt.split(/\s+/).length, noCache: 0, cacheRead: 0, cacheWrite: 0 },
          outputTokens: { total: 30, text: 30, reasoning: 0 },
        },
        warnings: [],
      }
    },
  })
}
