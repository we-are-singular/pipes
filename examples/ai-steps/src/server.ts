import type { OpencodeClient } from "@opencode-ai/sdk"
import type { LanguageModel } from "ai"
import {
  defineContext,
  PipeServer,
  type DatabaseConfig,
  type InferContext,
  type PipeLogger,
  type RegisteredAppCtx,
} from "@we-are-singular/pipes"
import type { z } from "zod"
import { createAssistants, type AssistantOptions } from "./adapters/sdks.js"
import { inboxWorkflow } from "./workflows/inbox.js"

/**
 * Two-tier memoized context:
 * - Outer `async () => { ... }` runs once per `PipeServer` start/stop cycle under a singleflight lock,
 *   initializing the shared AI SDK and OpenCode wrappers once instead of on every step attempt.
 * - Inner `({ signal, logger }) => ({ ... })` runs per step attempt, binding that attempt's `AbortSignal`
 *   and step-scoped `logger` into `ask` and `fix`.
 */
function createInboxContext(options: AssistantOptions & { readonly onSetup?: () => Promise<void> | void }) {
  return defineContext(async () => {
    await options.onSetup?.()
    const assistants = createAssistants(options)
    return ({ signal, logger }) => ({
      ask: <A>(schema: z.ZodType<A>, instruction: string) => assistants.ask(schema, instruction, { signal, logger }),
      fix: (issue: { readonly title: string; readonly area: string }) => assistants.fix(issue, { signal, logger }),
    })
  })
}

declare module "@we-are-singular/pipes" {
  interface PipeRegister {
    ctx: InferContext<ReturnType<typeof createInboxContext>>
  }
}

export type InboxServer = PipeServer<RegisteredAppCtx, readonly [typeof inboxWorkflow]>

export interface InboxOptions {
  readonly model: LanguageModel
  readonly opencode: OpencodeClient
  readonly database: DatabaseConfig
  readonly logger?: PipeLogger
  /** Optional hook invoked when the two-tier `defineContext` outer setup runs. */
  readonly onSetup?: () => Promise<void> | void
}

/** A worker for the inbox, started and ready to take reports. */
export async function startInbox(options: InboxOptions): Promise<InboxServer> {
  const server = new PipeServer({
    workflows: [inboxWorkflow],
    database: options.database,
    logger: options.logger,
    ctx: createInboxContext(options),
  })
  await server.start()
  return server
}
