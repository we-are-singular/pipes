import type { AgentExecutionContext, AgentProvider, AgentRequest, AgentResponse } from "@aml-jsx/sdk"
import { DeterministicAgentProvider } from "@aml-jsx/sdk/testing"

type Answer = (request: AgentRequest, context: AgentExecutionContext) => AgentResponse | Promise<AgentResponse>

/** The value after `label:` on its own line, or an empty string when there is no such line. */
function line(prompt: string, label: string): string {
  return new RegExp(`^${label}: (.*)$`, "m").exec(prompt)?.[1] ?? ""
}

/** An answer for an agent that asked for JSON. */
function structured(value: Record<string, unknown>): AgentResponse {
  return { text: JSON.stringify(value), structured: value }
}

/** An answer that never comes. Only an abort ends it, the way a canceled agent session ends. */
function neverAnswers(context: AgentExecutionContext): Promise<AgentResponse> {
  return new Promise((_resolve, reject) => {
    context.signal.addEventListener("abort", () => reject(context.signal.reason), { once: true })
  })
}

const answers: Readonly<Record<string, Answer>> = {
  triage: async (request, context) => {
    const subject = line(request.prompt, "Subject")
    // Lets a run be canceled while an agent is still working on it.
    if (/^slow/i.test(subject)) return neverAnswers(context)
    // Lets queued runs for the same ticket exercise real wall-clock serialization.
    if (/^queued/i.test(subject)) {
      await new Promise<void>((resolve, reject) => {
        const timer = setTimeout(resolve, 60)
        context.signal.addEventListener(
          "abort",
          () => {
            clearTimeout(timer)
            reject(context.signal.reason)
          },
          { once: true }
        )
      })
    }
    return structured({
      summary: `Troubleshooting guide for "${subject}"`,
      steps: ["Verify account permissions", "Apply the configuration change", "Confirm the fix"],
    })
  },
  author: request => {
    const subject = line(request.prompt, "Subject")
    const revision = Number(line(request.prompt, "Drafts sent back")) + 1
    const advice = line(request.prompt, "Specialist advice")
    // Leaves a placeholder on EU VAT export tickets until a support specialist provides guidance.
    const stuck = /eu vat/i.test(subject) && advice === ""
    const opener = advice ? `Revision ${revision}, using specialist advice` : `Revision ${revision}`
    const body = stuck
      ? "Map billing columns using [insert EU VAT column reference] before exporting."
      : "Follow the verified steps in workspace settings."
    return { text: `${opener} of a help article on "${subject}". ${body}` }
  },
  reviewer: request => {
    const draft = request.prompt.slice(request.prompt.indexOf("Draft:\n") + "Draft:\n".length)
    // A straightforward guide passes at once; anything else needs a second draft or specialist advice.
    const approved = /quick guide/i.test(draft) || /revision 2/i.test(draft) || /using specialist advice/i.test(draft)
    return structured({
      approved,
      feedback: approved ? "Ready to publish." : "Missing prerequisites: state the required admin role first.",
    })
  },
}

/**
 * A scripted AML provider with no model behind it, so the example runs anywhere: a triage analyst,
 * a help-article author, and a QA reviewer. A real deployment passes another `AgentProvider` to
 * `startSupportTriage`, and nothing else changes.
 */
export function fakeSupportProvider(): AgentProvider {
  return new DeterministicAgentProvider({
    name: "fake-support-provider",
    respond: (request, context) => {
      const answer = answers[request.name ?? ""]
      if (!answer) throw new Error(`The fake support provider has no answer for an agent named "${request.name}".`)
      return answer(request, context)
    },
  })
}
