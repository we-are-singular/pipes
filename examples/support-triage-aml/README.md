# Support Triage on AML

A help-desk and knowledge-base drafting pipeline whose three stages are each an [AML](https://www.npmjs.com/package/@aml-jsx/sdk) evaluation: `intake` triages the ticket, `draft` writes a help article, and `review` checks QA readiness. The agents plug in through `ctx`, so Pipes runs the pipeline without knowing an agent framework exists.

```text
  intake ──▶ draft ──▶ review ──▶ done
               ▲   │       │
               │   │       └─ not approved: back to draft with QA feedback (bounded by maxVisits)
               │   └─ a draft that fails the checklist retries (bounded by maxAttempts);
               │      twice, and the run escalates and waits for a specialist's answer
               └─ each stage evaluates one AML component through ctx, and records what it used
```

## What it shows

| File                                            | Knows about | Shows                                                                                                                                                                                                                                                               |
| ----------------------------------------------- | ----------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `src/workflows/state.ts`                        | zod         | `TriageState`, structural state slices (`IntakeSlice`, `DraftSlice`, `ReviewSlice`), and step `input`/`output` schemas (`TicketInput`, `TriagePlan`, `DraftInput`, `DraftResult`, `ReviewVerdict`)                                                                  |
| `src/workflows/steps/{intake,draft,review}.tsx` | pipes, JSX  | Multi-file `.tsx` steps bound via `defineStep<Slice>()`, strict `run` + `pipe`, step-scoped `signals: { specialist_help: SpecialistHelp }` with automatic `signalData` narrowing, typed `history.last(intake)` lookup, checklist retries, and `goto("draft")` loops |
| `src/workflows/triage.ts`                       | pipes       | `defineWorkflow({ id: "support-triage", meta, state: TriageState, key: ({ input }) => input.ticketId, overlap: "queue", steps: [intake, draft, review] })` with compile-time slice, linear handoff, and `goto` validation                                           |
| `src/components/agents.tsx`                     | AML         | Reusable AML JSX components (`IntakeAgent`, `DraftAgent`, `ReviewAgent`) kept separate from step logic                                                                                                                                                              |
| `src/adapters/aml.ts`                           | AML, pipes  | Glue opening one disposable AML session per step attempt and recording its trace as `StepMetrics`                                                                                                                                                                   |
| `src/adapters/fake-provider.ts`                 | AML         | A scripted provider that answers without a model                                                                                                                                                                                                                    |
| `src/server.ts`                                 | pipes       | `defineContext` + `PipeRegister` (`ctx`, `meta`, `stepMeta`) opening an AML session per attempt and disposing it via `[Symbol.asyncDispose]`                                                                                                                        |
| `src/main.ts`                                   | pipes       | Runs one support ticket from the command line                                                                                                                                                                                                                       |
| `src/smoke.ts`                                  | pipes       | Automated walk-through across all five paths, metadata introspection, `PipeRun.input`/`output`, clean `StepAttemptRecord.input`/`output`, and session disposal checks                                                                                               |

Each `.tsx` step binds only the state slice it needs via `defineStep<Slice>()`, produces structured output in `run`, and owns state updates and routing in `pipe`:

```tsx
const step = defineStep<ReviewSlice>()

export const review = step({
  id: "review",
  meta: { stage: "qa" },
  input: ReviewInput,
  output: ReviewVerdict,
  run: async ({ input, history, ctx, signal, recordMetrics }) => {
    const triaged = history.last(intake)
    const summary = triaged?.ok ? triaged.output.summary : ""
    const { text, telemetry } = await ctx.aml.evaluate(<ReviewAgent summary={summary} draft={input.draft} />, signal)
    recordMetrics(telemetry)
    return ReviewVerdict.parse(JSON.parse(text))
  },
  pipe: ({ output, done, goto }) =>
    output.approved
      ? done({ status: "approved" })
      : goto("draft", {
          note: output.feedback,
          patch: state => {
            state.feedback.push(output.feedback)
          },
        }),
})
```

`signal` is the step's own `AbortSignal`. A canceled run aborts the evaluation and ends `canceled`, and `PipeServer` awaits `[Symbol.asyncDispose]()` on `ctx` to release the session's trace collector state.

## The two loops

- **The author's checklist retries.** A draft with an unfinished placeholder never reaches QA review: the step returns `retry`, recording the problem for the next attempt. `maxAttempts: 2` bounds that loop. Past it, `onExhausted: { waitFor: "specialist_help" }` parks the run until a person answers: `client.signal(runId, "specialist_help", { advice: "Include the SEPA invoice reference column" })`.
- **QA review send-backs.** A rejected draft returns `goto("draft")`, which starts a new visit to the drafting step so `maxVisits` bounds it. If QA never approves, the run fails instead of looping forever.

`draft.tsx` declares `signals: { specialist_help: SpecialistHelp }` directly on the step, so Pipes validates incoming specialist payloads before `draft.pipe` resumes (failing with `signal_validation_failed` when malformed) and narrows `signalData` automatically inside `if (signalName === "specialist_help")` with zero casts. `triage.ts` sets `key: ({ input }) => input.ticketId` and `overlap: "queue"`, so overlapping runs for the same ticket serialize automatically.

## Run it

```sh
npm install
npm run build
node dist/main.js "Quick guide for rotating API keys"         # triaged, drafted, reviewed, approved
node dist/main.js "Billing export format for EU VAT invoices" # parks: needs specialist help
```

Runs live in memory, so they are gone when the process exits.

## Check it

`npm run smoke` walks six support-ticket scenarios through the pipeline and checks every outcome: a straight-through guide, a draft sent back by QA, a ticket escalated to a specialist, malformed specialist guidance rejected by step-scoped `signals` validation before reaching an agent, a cancel that aborts an agent mid-evaluation, two concurrent runs for the same ticket queuing via `overlap: "queue"`, and zero leaked AML sessions. It needs nothing but Node. `npm run check` only type-checks.

## With a real agent

The workflow and components do not change. Pass another provider where `src/main.ts` calls `fakeSupportProvider()`: the SDK ships `claudeAgent()`, `codexAgent()`, and others. `src/adapters/aml.ts` reports what the SDK measured (turns, sessions, tool calls); tokens and cost belong to the provider and can be added there.
