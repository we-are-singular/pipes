import { createPipes as createCorePipes } from "../core/workflow.js"
import type { PipeCtxFactory } from "./driver/index.js"
import { PipeServer, type PipeServerOptions } from "./server.js"

/**
 * Constructor options for a `pipes.PipeServer`: requires `ctx` whenever the builder declares a
 * non-empty `TAppCtx`, and leaves it optional for context-free `createPipes()` builders.
 */
export type BoundPipeServerOptions<TAppCtx> = [Record<string, never>] extends [TAppCtx]
  ? PipeServerOptions<TAppCtx>
  : Omit<PipeServerOptions<TAppCtx>, "ctx"> & { readonly ctx: PipeCtxFactory<TAppCtx> }

/**
 * `createPipes` with a `PipeServer` constructor bound to the builder's `TAppCtx`, so workflows, steps,
 * the server, and `ctx()` all agree on one application context type.
 *
 * It lives in the runtime rather than in `core/` on purpose: core stays free of engine imports, and an
 * application that only declares workflow specs can keep using the lighter `definePipeWorkflowSpec`.
 *
 * @example
 * ```ts
 * const pipes = createPipes<{ db: Database }>()
 * const server = new pipes.PipeServer({ workflows: [orderFlow], ctx: async () => ({ db }) })
 * ```
 */
export const createPipes = <TAppCtx = Record<string, never>>() => ({
  ...createCorePipes<TAppCtx>(),
  /** `PipeServer` constructor typed for workflows and `ctx()` built with these pipes. */
  PipeServer: PipeServer as new (options: BoundPipeServerOptions<TAppCtx>) => PipeServer<TAppCtx>,
})
