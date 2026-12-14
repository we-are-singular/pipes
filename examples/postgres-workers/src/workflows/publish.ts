import { defineWorkflow } from "@we-are-singular/pipes"
import { z } from "zod"

/** What a person sends to release a site held for review. */
export const Release = z.object({ by: z.string() })

export type Release = z.infer<typeof Release>

/** Durable state for a site deployment across worker nodes. */
export const Publish = z.object({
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

/**
 * Site-publishing workflow shared by `PipeApi.open(...)` and `PipeServer` workers.
 *
 * `concurrencyKey` acquires a per-site database lock so two runs for the same site serialize across nodes,
 * while step execution delegates build I/O to `ctx` so the standalone API process carries zero build runtime.
 */
export const publishWorkflow = defineWorkflow({
  id: "site-publish",
  state: Publish,
  signals: { released: Release },
  concurrencyKey: state => state.site,
  maxTransitions: 12,
  steps: ({ step }) => [
    step("build", {
      run: async ({ state, ctx, signal, next, recordMetrics }) => {
        const startedAt = performance.now()
        // If the run is canceled, or the node is told to stop, `signal` aborts and this rejects. The
        // rejection is left alone on purpose: it is how pipes is told the step stopped, not a failed build.
        await ctx.build({ site: state.site, commit: state.commit, durationMs: state.buildMs }, signal)
        recordMetrics({
          counters: { builds: 1 },
          spans: [{ name: "build", durationMs: Math.round(performance.now() - startedAt) }],
        })
        return next(draft => {
          draft.status = "built"
          // Remembered in the run's state, so anyone can later see which node built this site.
          draft.builtBy = ctx.node
          draft.builds += 1
        })
      },
    }),

    step("check", {
      run: ({ state, signalName, waitFor, next, sleep }) => {
        if (state.needsReview && signalName !== "released") {
          // The run parks here, on no node at all, until the API delivers `released`. The signal schema
          // declared on the workflow checks who released it before the run wakes.
          return waitFor("released", { patch: { status: "awaiting_review" } })
        }
        // Released (or never held): wait a while longer before publishing, so it can still be canceled.
        // A sleeping run takes no worker either: this slot goes to another run meanwhile.
        return state.holdMs > 0 ? sleep(state.holdMs, { patch: { status: "released" } }) : next({ status: "released" })
      },
    }),

    step("release", {
      run: ({ ctx, next }) =>
        // Shipping is whatever the host does: purge a CDN, push a branch, call a deploy hook.
        next({ status: "published", publishedBy: ctx.node }),
    }),
  ],
})
