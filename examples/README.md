# Examples

Each folder is its own package with its own dependencies, and each uses the library from this
repository. They are not published with it.

| Example                                    | Needs      | Shows                                                                      |
| ------------------------------------------ | ---------- | -------------------------------------------------------------------------- |
| [`fastify-sqlite`](fastify-sqlite)         | Nothing    | One process: your routes, the control plane on Fastify, a worker, SQLite   |
| [`postgres-workers`](postgres-workers)     | PostgreSQL | Workers and an API as separate processes, locks across nodes, a node dying |
| [`support-triage-aml`](support-triage-aml) | Nothing    | An agent framework plugged in through `ctx`, retries, a human unblocking   |
| [`ai-steps`](ai-steps)                     | Nothing    | The Vercel AI SDK and the OpenCode SDK in steps, each reporting its usage  |

Start with whichever deployment is nearest to yours:

- Everything in one process: `fastify-sqlite`.
- More than one process: `postgres-workers`.
- An agent framework in the steps: `support-triage-aml`, then `ai-steps`.

## Recommended Project Layout

Every example follows the same `src/` structure so APIs stay decoupled from worker dependencies:

```text
src/
├── main.ts | api.ts | worker.ts   # Process entrypoints and smoke.ts
├── server.ts                      # PipeServer wiring and per-step ctx() factory
├── workflows/
│   ├── spec.ts                    # Pure TS contract: state schema, TAppCtx, createPipes<TAppCtx>().workflow()
│   └── steps.ts                   # Worker step handlers and workflow.build([...]) (or steps.tsx for AML)
├── components/                    # JSX agent components (where applicable, e.g. support-triage-aml)
└── adapters/                      # SDK wrappers, gateways, and test stand-ins (where applicable)
```

Use `createPipes<TAppCtx>().workflow()` in `src/workflows/spec.ts` for full TypeScript inference of `state`, `ctx`, and step transitions while keeping `spec.ts` safe to import from API and UI processes.

In any of them:

```sh
npm install && npm run build
npm run smoke      # drives the example end to end and checks what happened
npm run check      # type-checks only
```

Three run on nothing but Node. `postgres-workers` needs `DATABASE_URL`, and says so and exits when it
is not set.

The examples that call a model or an agent run without one: a scripted provider, a mock model, or an
in-process server stands in, through the same SDK a real deployment uses. Each README says where to
put the real one.
