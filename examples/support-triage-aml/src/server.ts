import type { AgentProvider } from "@aml-jsx/sdk"
import { PipeServer, type DatabaseConfig, type PipeLogger } from "@we-are-singular/pipes"
import { AmlAdapter } from "./adapters/aml.js"
import type { SupportTriageContext } from "./workflows/spec.js"
import { supportTriageWorkflow } from "./workflows/steps.js"

export type SupportTriageOptions = {
  readonly database: DatabaseConfig
  readonly logger?: PipeLogger
} & (
  | {
      /** Who triages, drafts, and reviews. A real one is `claudeAgent()` or another of the SDK's. */
      readonly provider: AgentProvider
      readonly aml?: never
    }
  | {
      /** Pre-built AML adapter, useful when inspecting open session cleanup in tests. */
      readonly aml: AmlAdapter
      readonly provider?: never
    }
)

/** A worker for support triage, started and ready to take tickets. */
export async function startSupportTriage(options: SupportTriageOptions): Promise<PipeServer<SupportTriageContext>> {
  const adapter = options.aml ?? new AmlAdapter(options.provider)
  const server = new PipeServer<SupportTriageContext>({
    workflows: [supportTriageWorkflow],
    database: options.database,
    logger: options.logger,
    // Called once per step attempt, retries included. Everything a stage needs from outside arrives
    // this way, and `[Symbol.asyncDispose]` cleans up the session when the attempt ends.
    ctx: () => {
      const aml = adapter.session()
      return {
        aml,
        [Symbol.asyncDispose]: () => aml[Symbol.asyncDispose](),
      }
    },
  })
  await server.start()
  return server
}
