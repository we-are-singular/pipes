# Steps on the Vercel AI SDK and the OpenCode SDK

A support inbox. A model reads each report and says how severe it is and where it belongs; if the code
has to change, a coding agent changes it; a model writes the changelog line. Each SDK is called from a
step's `ctx`, and pipes records what they used without knowing either of them.

```text
  triage ──▶ fix ──▶ changelog            triage      ctx.ask(...)     Vercel AI SDK, `generateText`
    │                                          fix    ctx.fix(...)     OpenCode SDK, a session and a prompt
    └─ needs no code change: done             changelog ctx.ask(...)    Vercel AI SDK again
```

## What it shows

| File                            | Knows about          | Shows                                                             |
| ------------------------------- | -------------------- | ----------------------------------------------------------------- |
| `src/workflows/spec.ts`         | pipes, zod           | The state, the steps, and the two things a step can ask of `ctx`. |
| `src/workflows/steps.ts`        | pipes                | What to do with each answer.                                      |
| `src/adapters/sdks.ts`          | both SDKs, pipes     | All the glue, behind `ctx.ask` and `ctx.fix`.                     |
| `src/adapters/fake-model.ts`    | the AI SDK           | A model that answers from a function.                             |
| `src/adapters/fake-opencode.ts` | the OpenCode SDK     | An OpenCode server with nothing behind it.                        |
| `src/server.ts`                 | pipes                | A `PipeServer` whose `ctx()` hands each step the two SDKs.        |
| `src/smoke.ts`                  | pipes, the stand-ins | The automated walk-through.                                       |

A step records what a call used, as counters and a span, under names both SDKs share:

```ts
const { answer, telemetry } = await ctx.ask(Triage, `Support report:\n${state.text}`, signal)
recordMetrics(telemetry) // counters: { calls, inputTokens, outputTokens }, one span
```

Counters add up across a run, so `run.metrics.counters.inputTokens` is what the whole run used.

## Three things to notice

- **Retries belong to the step.** The model is called with `maxRetries: 0`, so the AI SDK does not
  retry on its own. A failed call fails the step, and the step's `retryPolicy` decides what happens
  next, with every attempt on the run's ledger.
- **A cancel reaches the agent.** `ctx.fix` passes the step's `signal` to the OpenCode SDK and tells
  its session to abort when the signal fires. The run ends `canceled`, not `failed`.
- **Two kinds of retry, two counters.** A step that throws is an infrastructure retry: `infraAttempt`
  moves and `attempt` does not. A step that returns `retry()` is a semantic one, and moves `attempt`.

## Run it

Both SDKs talk to real clients here: the model is a `MockLanguageModelV4`, and OpenCode is an in-process
server handed to `createOpencodeClient` as its `fetch`.

```sh
npm install
npm run build
```

## Check it

`npm run smoke` runs four reports through the inbox: one that needs a code change, one that only needs
an answer, one whose first model call fails, and one canceled while the coding agent is working. It
needs nothing but Node. `npm run check` only type-checks.

## With the real ones

Nothing in the steps or the workflow changes. Pass `startInbox` a model from your AI SDK provider
package and `createOpencodeClient({ baseUrl, directory: checkout })` for a running OpenCode server.

OpenCode reports tokens and cost on each assistant message, so `ctx.fix` records `costUsd`. The AI
SDK's usage has no cost in it; add yours in `src/adapters/sdks.ts` if you want it.
