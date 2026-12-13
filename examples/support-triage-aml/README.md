# Support Triage on AML

A help-desk and knowledge-base drafting pipeline whose three stages are each an [AML](https://www.npmjs.com/package/@aml-jsx/sdk) evaluation: intake triages the ticket, draft writes a help article, and review checks QA readiness. The agents are plugged in through the step's `ctx`, so pipes runs the pipeline without knowing an agent framework exists.

```text
  intake ──▶ draft ──▶ review ──▶ done
               ▲   │       │
               │   │       └─ not approved: back to draft with QA feedback (bounded by maxVisits)
               │   └─ a draft that fails the checklist retries (bounded by maxAttempts);
               │      twice, and the run escalates and waits for a specialist's answer
               └─ each stage evaluates one AML component through ctx, and records what it used
```

## What it shows

| File                            | Knows about | Shows                                                                                                      |
| ------------------------------- | ----------- | ---------------------------------------------------------------------------------------------------------- |
| `src/workflows/spec.ts`         | pipes, zod  | The ticket state, the three stages, the escalation signal shape, and what `ctx` is. No AML imports.        |
| `src/workflows/steps.tsx`       | pipes, JSX  | The stages: evaluates the AML components, runs checklist retries, and routes QA send-backs.                |
| `src/components/agents.tsx`     | AML         | Reusable AML JSX components (`IntakeAgent`, `DraftAgent`, `ReviewAgent`) kept separate from step logic     |
| `src/adapters/aml.ts`           | AML, pipes  | All the glue: one disposable AML session per step attempt, its trace recorded as `StepMetrics`.            |
| `src/adapters/fake-provider.ts` | AML         | A scripted provider that answers without a model.                                                          |
| `src/server.ts`                 | pipes       | A `PipeServer` whose `ctx()` opens an AML session per attempt and disposes it via `[Symbol.asyncDispose]`. |
| `src/main.ts`                   | pipes       | Runs one support ticket from the command line.                                                             |
| `src/smoke.ts`                  | pipes       | The automated walk-through across all five paths plus session disposal checks.                             |

A stage renders an AML component and passes it to `ctx.aml.evaluate`:

```tsx
const { text, telemetry } = await ctx.aml.evaluate(
  <ReviewAgent summary={state.summary ?? ""} draft={state.draft ?? ""} />,
  signal
)
recordMetrics(telemetry)
return ReviewVerdict.parse(JSON.parse(text))
```

`signal` is the step's own `AbortSignal`. A canceled run aborts the evaluation and ends `canceled`, and `PipeServer` awaits `[Symbol.asyncDispose]()` on `ctx` to release the session's trace collector state.

## The two loops

- **The author's checklist retries.** A draft with an unfinished placeholder never reaches QA review: the step returns `retry`, recording the problem for the next attempt. `maxAttempts: 2` bounds that loop. Past it, `onExhausted: { waitFor: "specialist_help" }` parks the run until a person answers: `client.signal(runId, "specialist_help", { advice: "Include the SEPA invoice reference column" })`.
- **QA review send-backs.** A rejected draft returns `goto("draft")`, which starts a new visit to the drafting step so `maxVisits` bounds it. If QA never approves, the run fails instead of looping forever.

This workflow does not declare a `signals` schema for `specialist_help` on the workflow spec or step, so the `draft` step validates the specialist's answer itself and fails the run with `invalid_specialist_help` when it does not fit.

## Run it

```sh
npm install
npm run build
node dist/main.js "Quick guide for rotating API keys"       # triaged, drafted, reviewed, approved
node dist/main.js "Billing export format for EU VAT invoices" # parks: needs specialist help
```

Runs live in memory, so they are gone when the process exits.

## Check it

`npm run smoke` walks five support tickets through the pipeline and checks every outcome: a straight-through guide, a draft sent back by QA, a ticket escalated to a specialist, invalid specialist guidance refused before reaching an agent, a cancel that aborts an agent mid-evaluation, and zero leaked AML sessions. It needs nothing but Node. `npm run check` only type-checks.

## With a real agent

The workflow and components do not change. Pass another provider where `src/main.ts` calls `fakeSupportProvider()`: the SDK ships `claudeAgent()`, `codexAgent()`, and others. `src/adapters/aml.ts` reports what the SDK measured (turns, sessions, tool calls); tokens and cost belong to the provider and can be added there.
