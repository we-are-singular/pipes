export type DirectiveTone = "blue" | "crimson" | "gold" | "emerald"

export interface DirectiveSample {
  readonly id: string
  readonly label: string
  readonly actionTag: string
  readonly tone: DirectiveTone
  readonly fileName: string
  readonly statusLabel: string
  readonly transitionFlow: string
  readonly workerSlots: number
  readonly guarantee: string
  readonly code: string
  readonly snapshotJson: string
}

/**
 * Six canonical Pipes control-flow directives verified against `src/core/directives.ts`
 * and `src/core/reducer.ts`, sharing one three-step workflow: `["draft", "review", "publish"]`.
 */
export const directiveSamples: readonly DirectiveSample[] = [
  {
    id: "next",
    label: "next()",
    actionTag: "Advance",
    tone: "blue",
    fileName: "steps/draft.ts",
    statusLabel: "running",
    transitionFlow: "draft → review",
    workerSlots: 1,
    guarantee: "Freezes Immer state, validates schema, and appends RFC-6902 patches before review.",
    code: `const step = defineStep<TicketState>()

export const draft = step({
  id: "draft",
  run: async ({ state, ctx, next }) => {
    const body = await ctx.renderDraft(state.ticketId)

    return next(d => {
      d.draft = body
      d.notes.push("v1 draft")
    })
  },
})`,
    snapshotJson: `{
  "run": {
    "status": "running",
    "currentStep": "review",
    "state": {
      "ticketId": "t-402",
      "draft": "Refund FAQ",
      "notes": ["v1 draft"]
    },
    "stepVisits": { "draft": 1, "review": 1 },
    "waiting": null
  },
  "transition": {
    "outcome": "next",
    "patches": [
      { "op": "add", "path": ["draft"], "value": "Refund FAQ" },
      { "op": "add", "path": ["notes", 0], "value": "v1 draft" }
    ]
  }
}`,
  },
  {
    id: "goto",
    label: "goto()",
    actionTag: "Branch",
    tone: "crimson",
    fileName: "steps/review.ts",
    statusLabel: "running",
    transitionFlow: "review → draft (visit 2)",
    workerSlots: 1,
    guarantee: "Jumps to any workflow step ID (checked at compile time) within maxVisits (5) and maxTransitions (25).",
    code: `const step = defineStep<TicketState>()

export const review = step({
  id: "review",
  run: ({ state, ctx }) => ctx.checkPolicy(state.draft),
  decide: ({ output, next, goto }) => {
    if (output.ok) return next({ approved: true })

    return goto("draft", {
      note: output.reason,
      patch: d => {
        d.notes.push(output.reason)
      },
    })
  },
})`,
    snapshotJson: `{
  "run": {
    "status": "running",
    "currentStep": "draft",
    "state": {
      "ticketId": "t-402",
      "draft": "Refund FAQ",
      "notes": ["v1 draft", "Cite SLA"]
    },
    "stepVisits": { "draft": 2, "review": 1 },
    "waiting": null
  },
  "transition": {
    "outcome": "goto",
    "note": "Cite SLA",
    "patches": [
      { "op": "add", "path": ["notes", 1], "value": "Cite SLA" }
    ]
  }
}`,
  },
  {
    id: "retry",
    label: "retry()",
    actionTag: "Re-run",
    tone: "crimson",
    fileName: "steps/review.ts",
    statusLabel: "sleeping",
    transitionFlow: "review (attempt 2 / 3)",
    workerSlots: 0,
    guarantee: "Sleeps delayMs before attempt 2; escalates via onExhausted after maxAttempts (3).",
    code: `const step = defineStep<TicketState>()

export const review = step({
  id: "review",
  maxAttempts: 3,
  onExhausted: { waitFor: "human_review" },
  run: ({ state, ctx }) => ctx.scoreDraft(state.draft),
  decide: ({ output, next, retry }) =>
    output.confidence >= 0.85
      ? next({ score: output.confidence })
      : retry({
          delayMs: 2_000,
          note: "Low confidence",
        }),
})`,
    snapshotJson: `{
  "run": {
    "status": "sleeping",
    "currentStep": "review",
    "state": {
      "ticketId": "t-402",
      "draft": "Refund FAQ",
      "notes": ["v1 draft"]
    },
    "stepVisits": { "draft": 1, "review": 1 },
    "waiting": null
  },
  "transition": {
    "outcome": "retry",
    "attempt": 2,
    "note": "Low confidence"
  }
}`,
  },
  {
    id: "wait",
    label: "waitFor()",
    actionTag: "Park · 0 slots",
    tone: "gold",
    fileName: "steps/review.ts",
    statusLabel: "waiting",
    transitionFlow: "review · awaiting approval",
    workerSlots: 0,
    guarantee: "Releases worker slot and concurrencyKey lock while parked; wakes on client.signal().",
    code: `const step = defineStep<TicketState>()

export const review = step({
  id: "review",
  signals: { approval: z.object({ ok: z.boolean() }) },
  run: ({ signalName, signalData, next, waitFor }) => {
    if (signalName === "approval") {
      const { ok } = signalData as { ok: boolean }
      return next({ approved: ok })
    }
    return waitFor("approval", {
      timeoutMs: 86_400_000,
      onTimeout: { goto: "draft" },
      meta: { assignee: "ops-oncall" },
    })
  },
})`,
    snapshotJson: `{
  "run": {
    "status": "waiting",
    "currentStep": "review",
    "state": {
      "ticketId": "t-402",
      "draft": "Refund FAQ",
      "approved": false
    },
    "stepVisits": { "draft": 1, "review": 1 },
    "waiting": {
      "signal": "approval",
      "stepId": "review",
      "waitKey": "wait:review:v1:w1",
      "meta": { "assignee": "ops-oncall" }
    }
  },
  "transition": {
    "outcome": "wait"
  }
}`,
  },
  {
    id: "sleep",
    label: "sleep()",
    actionTag: "Delay · 0 slots",
    tone: "gold",
    fileName: "steps/review.ts",
    statusLabel: "sleeping",
    transitionFlow: "review · 15m timer → publish",
    workerSlots: 0,
    guarantee: "Schedules a durable timer at 0 worker slots, then advances to publish.",
    code: `const step = defineStep<TicketState>()

export const review = step({
  id: "review",
  run: ({ sleep }) => {
    const cooldownMs = 15 * 60 * 1_000

    return sleep(cooldownMs, {
      patch: { cooledDown: true },
    })
  },
})`,
    snapshotJson: `{
  "run": {
    "status": "sleeping",
    "currentStep": "review",
    "state": {
      "ticketId": "t-402",
      "draft": "Refund FAQ",
      "cooledDown": true
    },
    "stepVisits": { "draft": 1, "review": 1 },
    "waiting": null
  },
  "transition": {
    "outcome": "sleep",
    "patches": [
      { "op": "add", "path": ["cooledDown"], "value": true }
    ]
  }
}`,
  },
  {
    id: "done",
    label: "done()",
    actionTag: "Complete",
    tone: "emerald",
    fileName: "steps/draft.ts",
    statusLabel: "completed",
    transitionFlow: "draft → completed",
    workerSlots: 0,
    guarantee: "Commits the final patch and completes the run immediately from any step.",
    code: `const step = defineStep<TicketState>()

export const draft = step({
  id: "draft",
  run: async ({ state, ctx, done, next }) => {
    const cached = await ctx.findPublished(state.ticketId)
    if (cached) {
      return done({
        url: cached.url,
        skippedReview: true,
      })
    }
    const body = await ctx.renderDraft(state.ticketId)
    return next({ draft: body })
  },
})`,
    snapshotJson: `{
  "run": {
    "status": "completed",
    "currentStep": "draft",
    "state": {
      "ticketId": "t-402",
      "url": "/help/t-402",
      "skippedReview": true
    },
    "stepVisits": { "draft": 1 },
    "waiting": null
  },
  "transition": {
    "outcome": "done",
    "patches": [
      { "op": "add", "path": ["url"], "value": "/help/t-402" },
      { "op": "add", "path": ["skippedReview"], "value": true }
    ]
  }
}`,
  },
] as const
