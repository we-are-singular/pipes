import { defineWorkflow } from "@we-are-singular/pipes"
import { z } from "zod"

/** What a person sends to release a site held for review. */
export const Release = z.object({ by: z.string() })

export type Release = z.infer<typeof Release>

/** Immutable primer `input` passed when triggering a site publish (`build.input`). */
export const PublishRequest = z.object({
  site: z.string(),
  commit: z.string(),
  /** How long a build of this site takes. */
  buildMs: z.number().int().nonnegative().default(500),
  /** Hold the release this long after the build (`delayMs`), so a bad one can still be canceled. */
  holdMs: z.number().int().nonnegative().default(0),
  /** Wait for a person to release the site instead of publishing as soon as it builds. */
  needsReview: z.boolean().default(false),
})

export type PublishRequest = z.infer<typeof PublishRequest>

/** Output produced by `build` and handed linearly into `check.input`. */
export const BuildArtifact = z.object({
  site: z.string(),
  commit: z.string(),
  artifactId: z.string(),
  builtBy: z.string(),
  holdMs: z.number().int().nonnegative(),
  needsReview: z.boolean(),
})

export type BuildArtifact = z.infer<typeof BuildArtifact>

/** Final workflow output produced by `release` and persisted on `PipeRun.output`. */
export const PublishReceipt = z.object({
  site: z.string(),
  artifactId: z.string(),
  publishedBy: z.string(),
  releasedBy: z.string().nullable(),
})

export type PublishReceipt = z.infer<typeof PublishReceipt>

/** Durable state for a site deployment across worker nodes. */
export const Publish = z.object({
  site: z.string(),
  status: z.enum(["queued", "built", "awaiting_review", "released", "published"]).default("queued"),
  artifactId: z.string().optional(),
  /** The node whose build this run kept, and the node that published it. Often the same one. */
  builtBy: z.string().optional(),
  releasedBy: z.string().optional(),
  publishedBy: z.string().optional(),
  builds: z.number().int().nonnegative().default(0),
})

export type Publish = z.infer<typeof Publish>

/**
 * Site-publishing workflow shared by `PipeApi.open(...)` and `PipeServer` workers.
 *
 * `key` derives `externalKey` from the validated `site` and defaults to `overlap: "reject"`, so at most
 * one active publish runs per site across the cluster while step execution delegates build I/O to `ctx`
 * (keeping the standalone API process free of any build runtime).
 */
export const publishWorkflow = defineWorkflow({
  id: "site-publish",
  state: Publish,
  signals: { released: Release },
  maxTransitions: 12,
  steps: ({ step }) => [
    step("build", {
      input: PublishRequest,
      output: BuildArtifact,
      run: async ({ input, ctx, signal, recordMetrics }) => {
        const startedAt = performance.now()
        // If the run is canceled, or the node is told to stop, `signal` aborts and this rejects. The
        // rejection is left alone on purpose: it is how pipes is told the step stopped, not a failed build.
        await ctx.build({ site: input.site, commit: input.commit, durationMs: input.buildMs }, signal)
        recordMetrics({
          counters: { builds: 1 },
          spans: [{ name: "build", durationMs: Math.round(performance.now() - startedAt) }],
        })
        return {
          site: input.site,
          commit: input.commit,
          artifactId: `${input.site}@${input.commit}`,
          builtBy: ctx.node,
          holdMs: input.holdMs,
          needsReview: input.needsReview,
        }
      },
      pipe: ({ output, next }) =>
        next(draft => {
          draft.status = "built"
          draft.artifactId = output.artifactId
          // Remembered in the run's state, so anyone can later see which node built this site.
          draft.builtBy = output.builtBy
          draft.builds += 1
        }),
    }),

    step("check", {
      input: BuildArtifact,
      // Pure wait + delay gate with no side effects, so `run` is omitted and `pipe` owns everything.
      pipe: ({ input, signalName, signalData, waitFor, next }) => {
        if (input.needsReview && signalName !== "released") {
          // The run parks here, on no node at all, until the API delivers `released`. The signal schema
          // declared on the workflow validates who released it before `pipe` resumes.
          return waitFor("released", { patch: { status: "awaiting_review" } })
        }
        // `signalData` narrows automatically to `Release` from `signals: { released: Release }`.
        const releasedBy = signalName === "released" ? signalData.by : undefined
        // Released (or never held): optionally hold with `delayMs` at zero worker slots before `release`.
        return next(
          { status: "released", ...(releasedBy ? { releasedBy } : {}) },
          input.holdMs > 0 ? { delayMs: input.holdMs, note: `Holding release for ${input.holdMs}ms` } : undefined
        )
      },
    }),

    step("release", {
      output: PublishReceipt,
      run: ({ state, ctx }) => ({
        // Shipping is whatever the host does: purge a CDN, push a branch, call a deploy hook.
        site: state.site,
        artifactId: state.artifactId ?? state.site,
        publishedBy: ctx.node,
        releasedBy: state.releasedBy ?? null,
      }),
      pipe: ({ output, next }) => next({ status: "published", publishedBy: output.publishedBy }),
    }),
  ],
  // One active deployment per site across the cluster (`overlap` defaults to `"reject"` when `key` is set).
  key: ({ input }) => `deploy:${input.site}`,
})
