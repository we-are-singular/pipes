# Steps on the Vercel AI SDK and the OpenCode SDK

A support inbox. A model reads each report and decides its severity and area; if code has to change, an OpenCode agent edits it; a model writes the changelog line. Both SDKs plug in through a two-tier memoized `defineContext(...)`, and Pipes records what they used without coupling to either SDK.

```text
  triage ──▶ fix ──▶ changelog            triage    ctx.ask(...)    Vercel AI SDK, `generateText`
    │                                     fix       ctx.fix(...)    OpenCode SDK, a session and a prompt
    └─ needs no code change: done         changelog ctx.ask(...)    Vercel AI SDK again
```

## What it shows

| File                            | Knows about          | Shows                                                                                                                                                                                                                 |
| ------------------------------- | -------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `src/workflows/inbox.ts`        | pipes, zod           | Declarative `defineWorkflow({ id: "bug-report", ... })` calling `ctx.ask` and `ctx.fix` and recording unified token/cost `StepMetrics`                                                                                |
| `src/adapters/sdks.ts`          | both SDKs, pipes     | Glue wrapping the Vercel AI SDK and OpenCode SDK behind `ask` and `fix`                                                                                                                                               |
| `src/adapters/fake-model.ts`    | the AI SDK           | A `MockLanguageModelV4` that answers from a function                                                                                                                                                                  |
| `src/adapters/fake-opencode.ts` | the OpenCode SDK     | An in-process OpenCode server with nothing behind it                                                                                                                                                                  |
| `src/server.ts`                 | pipes                | Two-tier `defineContext(async () => { ... return ({ signal, logger }) => ... })` + `PipeRegister`, initializing shared SDK wrappers once per `PipeServer` lifecycle and binding `{ signal, logger }` per step attempt |
| `src/smoke.ts`                  | pipes, the stand-ins | Automated walk-through verifying two-tier memoization, telemetry counters, step retries, and cancellation propagation                                                                                                 |

Because the inner closure of `defineContext` binds each step attempt's `AbortSignal` and scoped `logger`, steps call `ctx.ask` and `ctx.fix` directly and record what each call spent:

```ts
const { answer, telemetry } = await ctx.ask(Triage, `Support report:\n${state.text}`)
recordMetrics(telemetry) // counters: { calls, inputTokens, outputTokens }, one span
```

Counters add up across a run, so `run.metrics.counters.inputTokens` is what the whole run used.

## Three things to notice

- **Two-tier context memoization.** `defineContext(async () => { ... return ({ signal, logger }) => ... })` runs outer initialization once per `PipeServer` start/stop cycle under a singleflight lock, while the returned closure runs per step attempt so each attempt gets its own `AbortSignal` and step-bound `logger`.
- **Retries belong to the step.** The model is called with `maxRetries: 0`, so the AI SDK does not retry on its own. A failed call fails the step, and the step's `retryPolicy` decides what happens next, with every attempt on the run's ledger.
- **A cancel reaches the agent.** `ctx.fix` forwards the step's bound `signal` to the OpenCode SDK and aborts the OpenCode session when the signal fires. The run ends `canceled`, not `failed`.

## Run it

Both SDKs talk to real clients here: the model is a `MockLanguageModelV4`, and OpenCode is an in-process server handed to `createOpencodeClient` as its `fetch`.

```sh
npm install
npm run build
```

## Check it

`npm run smoke` runs four reports through the inbox: one that needs a code change, one that only needs an answer, one whose first model call fails and retries, and one canceled while the coding agent is working. It needs nothing but Node. `npm run check` only type-checks.

## With the real ones

Nothing in the steps or the workflow changes. Pass `startInbox` a model from your AI SDK provider package and `createOpencodeClient({ baseUrl, directory: checkout })` for a running OpenCode server.

OpenCode reports tokens and cost on each assistant message, so `ctx.fix` records `costUsd`. The AI SDK's usage has no cost in it; add yours in `src/adapters/sdks.ts` if you want it.
