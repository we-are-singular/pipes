import type { AgentProvider } from "@aml-jsx/sdk"
import {
  defineContext,
  PipeServer,
  type DatabaseConfig,
  type InferContext,
  type PipeLogger,
  type RegisteredAppCtx,
} from "@we-are-singular/pipes"
import { AmlAdapter } from "./adapters/aml.js"
import { supportTriageWorkflow } from "./workflows/triage.js"

/**
 * Called once per step attempt, retries included. Opens an isolated AML session per attempt and disposes
 * its trace collector state via `[Symbol.asyncDispose]` when the attempt finishes or aborts.
 */
function createTriageContext(adapter: AmlAdapter) {
  return defineContext(() => {
    const aml = adapter.session()
    return {
      aml,
      [Symbol.asyncDispose]: () => aml[Symbol.asyncDispose](),
    }
  })
}

declare module "@we-are-singular/pipes" {
  interface PipeRegister {
    ctx: InferContext<ReturnType<typeof createTriageContext>>
    meta: { readonly team: string; readonly domain: string }
    stepMeta: { readonly stage: "triage" | "author" | "qa" }
  }
}

export type SupportTriageServer = PipeServer<RegisteredAppCtx, readonly [typeof supportTriageWorkflow]>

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
export async function startSupportTriage(options: SupportTriageOptions): Promise<SupportTriageServer> {
  const adapter = options.aml ?? new AmlAdapter(options.provider)
  const server = new PipeServer({
    workflows: [supportTriageWorkflow],
    database: options.database,
    logger: options.logger,
    ctx: createTriageContext(adapter),
  })
  await server.start()
  return server
}
