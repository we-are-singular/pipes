# Examples

Each folder is its own package with its own dependencies, and each uses the library from this repository. They are not published with it.

| Example                                    | Needs      | Shows                                                                                                                                                                                                                                                                                                            |
| ------------------------------------------ | ---------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [`fastify-sqlite`](fastify-sqlite)         | Nothing    | One process: Fastify domain routes + control plane, SQLite, declarative `key` + default `overlap: "reject"`, separated primer `input` vs `state`, `A.output -> B.input` handoffs, `waitFor` waking directly into `pipe` with narrowed `signalData`, atomic `fail()`, and `PipeClient.http<typeof server>`        |
| [`postgres-workers`](postgres-workers)     | PostgreSQL | Separate worker and standalone `PipeApi` processes, declarative `key` + default `overlap: "reject"` per site, `pipe`-only wait + `delayMs` gate with narrowed `signalData`, enriched `workflowId`/`externalKey` hooks, and worker crash recovery                                                                 |
| [`support-triage-aml`](support-triage-aml) | Nothing    | Multi-file `.tsx` steps with structural state slices (`defineStep<Slice>()`), declarative `key` + `overlap: "queue"`, step-scoped `signals` with automatic `signalData` narrowing, `PipeRegister` `ctx`/`meta`/`stepMeta`, `history.last()`, AML agents plugged in via `ctx`, retries, and specialist escalation |
| [`ai-steps`](ai-steps)                     | Nothing    | Two-tier memoized `defineContext`, typed `input -> output` steps with `run` + optional `pipe`, Vercel AI SDK and OpenCode SDK adapters, and unified usage telemetry                                                                                                                                              |

Start with whichever deployment is nearest to yours:

- Everything in one process: `fastify-sqlite`.
- More than one process: `postgres-workers`.
- An agent framework in the steps: `support-triage-aml`, then `ai-steps`.

## Recommended Project Layout

Every example separates process wiring, declarative workflows, and external SDK adapters:

```text
src/
├── main.ts | api.ts | worker.ts   # Process entrypoints and smoke.ts
├── server.ts                      # defineContext(...), PipeRegister augmentation, and PipeServer wiring
├── workflows/
│   ├── <workflow>.ts              # Declarative defineWorkflow({ id, state, steps })
│   └── steps/*.tsx                # Multi-file slice steps via defineStep<Slice>() (e.g. support-triage-aml)
├── components/                    # JSX agent components (where applicable, e.g. support-triage-aml)
└── adapters/                      # SDK wrappers, gateways, and test stand-ins (where applicable)
```

Augment `PipeRegister` once with `InferContext<...>` (plus optional `meta` and `stepMeta`) in your server/worker setup so `defineStep`, `defineWorkflow`, and `new PipeServer({ workflows, ctx })` infer your application types project-wide without explicit generics. Pass `typeof server` to `PipeClient.http<typeof server>({ baseUrl, token })` for end-to-end typed HTTP control-plane calls, including UI-ready `PipeRun.input`/`output` and clean `StepAttemptRecord.input`/`output`.

From the repository root, run `npm install && npm run build` once before running any example. Then, in any example directory:

```sh
npm install && npm run build
npm run smoke      # drives the example end to end and checks what happened
npm run check      # type-checks only
```

Three run on nothing but Node. `postgres-workers` needs `DATABASE_URL` (or `TEST_DATABASE_URL`), and skips cleanly when neither is set.

The examples that call a model or an agent run without external credentials: a scripted provider, a mock model, or an in-process server stands in through the same SDK a real deployment uses. Each README notes where to plug in a live provider.
