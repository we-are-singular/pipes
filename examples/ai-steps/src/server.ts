import type { OpencodeClient } from "@opencode-ai/sdk"
import type { LanguageModel } from "ai"
import { PipeServer, type DatabaseConfig, type PipeLogger } from "@we-are-singular/pipes"
import { createAssistants } from "./adapters/sdks.js"
import type { InboxContext } from "./workflows/spec.js"
import { inboxWorkflow } from "./workflows/steps.js"

export interface InboxOptions {
  readonly model: LanguageModel
  readonly opencode: OpencodeClient
  readonly database: DatabaseConfig
  readonly logger?: PipeLogger
}

/** A worker for the inbox, started and ready to take reports. */
export async function startInbox(options: InboxOptions): Promise<PipeServer<InboxContext>> {
  const server = new PipeServer<InboxContext>({
    workflows: [inboxWorkflow],
    database: options.database,
    logger: options.logger,
    // Once per step attempt. Both SDKs are handed in, so a step never constructs a client or picks a model.
    ctx: () => createAssistants({ model: options.model, opencode: options.opencode }),
  })
  await server.start()
  return server
}
