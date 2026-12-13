import { createPipes } from "@we-are-singular/pipes"
import { z } from "zod"

/**
 * What each step is handed as `ctx`. A worker builds it (see `src/worker.ts`), which is where the node's
 * own name and its build command come from.
 */
export interface PublishContext {
  /** Which node is running the step. */
  readonly node: string
  /** Build one commit of one site. Resolves when the build is done; rejects as soon as `signal` aborts. */
  readonly build: (
    input: { readonly site: string; readonly commit: string; readonly durationMs: number },
    signal: AbortSignal
  ) => Promise<void>
}

/** What a person sends to release a site held for review. */
export const Release = z.object({ by: z.string() })

const Publish = z.object({
  site: z.string(),
  commit: z.string(),
  /** How long a build of this site takes. */
  buildMs: z.number().int().nonnegative().default(500),
  /** Hold the release this long after the build, so a bad one can still be canceled. */
  holdMs: z.number().int().nonnegative().default(0),
  /** Wait for a person to release the site instead of publishing as soon as it builds. */
  needsReview: z.boolean().default(false),
  status: z.enum(["queued", "built", "awaiting_review", "released", "published"]).default("queued"),
  /** The node whose build this run kept, and the node that published it. Often the same one. */
  builtBy: z.string().optional(),
  publishedBy: z.string().optional(),
  builds: z.number().int().nonnegative().default(0),
})

export type Publish = z.infer<typeof Publish>

const pipes = createPipes<PublishContext>()

/**
 * The contract of the workflow: its id, its state, its steps. It carries no step code, so the API
 * process imports this file and nothing else: it can validate a trigger without knowing how to build.
 *
 * `concurrencyKey` takes a lock per site that lives in the database, so it holds across nodes: two
 * runs for one site take turns wherever each of them happens to execute.
 */
export const publish = pipes.workflow({
  id: "site-publish",
  state: Publish,
  steps: ["build", "check", "release"] as const,
  signals: { released: Release },
  concurrencyKey: state => state.site,
  maxTransitions: 12,
})
