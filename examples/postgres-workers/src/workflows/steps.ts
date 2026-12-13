import { publish } from "./spec.js"

const build = publish.step("build", {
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
})

const check = publish.step("check", {
  run: ({ state, signalName, waitFor, next, sleep }) => {
    if (state.needsReview && signalName !== "released") {
      // The run parks here, on no node at all, until the API delivers `released`. The signal schema
      // declared on the workflow spec checks who released it before the run wakes.
      return waitFor("released", { patch: { status: "awaiting_review" } })
    }
    // Released (or never held): wait a while longer before publishing, so it can still be canceled.
    // A sleeping run takes no worker either: this slot goes to another run meanwhile.
    return state.holdMs > 0 ? sleep(state.holdMs, { patch: { status: "released" } }) : next({ status: "released" })
  },
})

const release = publish.step("release", {
  run: ({ ctx, next }) =>
    // Shipping is whatever the host does: purge a CDN, push a branch, call a deploy hook.
    next({ status: "published", publishedBy: ctx.node }),
})

/** What the workers register. The API never imports this file. */
export const publishWorkflow = publish.build([build, check, release])
