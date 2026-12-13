# `@we-are-singular/pipes`

<img src="assets/logo.jpg" alt="Pipes logo" width="760" />

Embeddable TypeScript durable workflow orchestrator with immutable Immer state, Standard Schema validation, bounded stage transitions, OpenWorkflow execution, and framework-agnostic HTTP control APIs. The core is 100% agent-framework-agnostic: plug in AML, Vercel AI SDK, OpenCode SDK, Playwright, or plain services through dynamic per-step `ctx()` factories.

**Documentation:** [pipes.we-are-singular.com](https://pipes.we-are-singular.com) · **Changelog:** [Release notes](https://pipes.we-are-singular.com/docs/changelog/) · **License:** MIT ([LICENSE](LICENSE)) · **Contributor guide:** [AGENTS.md](AGENTS.md)

## Key decisions

- **Pure Functional Core (`src/core/`):** Workflow authoring, Immer + Standard Schema state transitions, directive branding, step execution, and deterministic loop reduction have zero database, HTTP, or AI SDK dependencies.
- **Immutable JSON state:** Every step reads `DeepReadonly<TState>` (deeply frozen by Immer) and updates state through partial objects or Immer draft recipes, verified for JSON/JSONB serializability and validated against any Standard Schema v1 library (Zod, Valibot, ArkType).
- **Explicit control flow:** Steps return branded control directives (`next`, `done`, `goto`, `retry`, `waitFor`, `sleep`) or throw ordinary errors (`NonRetriableError` skips retries immediately).
- **Generic telemetry:** `StepMetrics` records duration, additive numeric `counters`, `spans`, and `meta`; `RunMetrics` rolls up `durationMs`, `stepCount`, and `counters` without hardcoding AI fields.
- **Durable execution (`src/runtime/`):** `PipeServer` runs workflows on OpenWorkflow over PostgreSQL or SQLite. Several servers can share one database, each run is handed to exactly one of them, and a cancel reaches the node executing it over `LISTEN`/`NOTIFY`. A per-step `ctx()` factory is where a step gets its clients, connections, and agent SDKs.
- **A control plane apart (`src/http/`, `src/client/`):** `PipeApi` is a stateless Web Standard handler with fail-closed auth. Serve it from a `PipeServer`, from `node:http`, or from Fastify, and reach it with `createHttpPipeClient`, which has the same methods and errors as the in-process `PipeClient`.

## Prerequisites

- **Node.js 26** (see [.nvmrc](.nvmrc))
- **npm** (bundled with Node 26)
- **Git**

## Author a workflow

```ts
import { NonRetriableError, createPipes } from "@we-are-singular/pipes"
import { z } from "zod"

const TicketState = z.object({
  id: z.string(),
  draft: z.string().optional(),
  notes: z.array(z.string()).default([]),
  approved: z.boolean().default(false),
})

interface AppCtx {
  readonly review: (draft: string) => Promise<{ ok: boolean; reason: string }>
}

const pipes = createPipes<AppCtx>()

// The workflow's contract: safe to share between web/API and workers
export const supportTriage = pipes.workflow({
  id: "support-triage",
  state: TicketState,
  steps: ["draft", "review"] as const,
  maxTransitions: 20,
})

const draft = supportTriage.step("draft", {
  maxAttempts: 3,
  onExhausted: { waitFor: "specialist_help" },
  run: ({ state, next, recordMetrics }) => {
    if (!state.id) throw new NonRetriableError("Missing ticket id", { code: "invalid_input" })
    recordMetrics({ counters: { draftsGenerated: 1 } })
    return next({ draft: `Help article for ${state.id}` })
  },
})

const review = supportTriage.step("review", {
  run: ({ state, ctx }) => ctx.review(state.draft ?? ""),
  decide: ({ output, next, goto }) => {
    if (!output.ok) {
      return goto("draft", {
        note: output.reason,
        patch: state => {
          state.notes.push(output.reason)
        },
      })
    }
    return next({ approved: true })
  },
})

export const supportTriageWorkflow = supportTriage.build([draft, review])
```

## Run it

```ts
import { PipeServer } from "@we-are-singular/pipes"

const server = new PipeServer<AppCtx>({
  workflows: [supportTriageWorkflow],
  database: { sqlite: ":memory:" }, // or a file path, or { postgresUrl }
  // Called once per step attempt. What it returns is disposed when the attempt ends,
  // if it has a [Symbol.asyncDispose].
  ctx: () => ({ review: async draft => ({ ok: draft.length > 10, reason: "Too short" }) }),
})
await server.start()

const { run } = await server.client.trigger("support-triage", { state: { id: "t-1" } })
await server.client.waitForRun(run.id)

await server.stop()
```

`server.client` can also list runs and their history, deliver signals, cancel, and retry. A run parked on `specialist_help` is woken with `server.client.signal(run.id, "specialist_help", { advice })`.

## Serve it

```ts
// In the server's options: `http: { port: 3000, auth }`. Or, on a running server:
const api = server.api({ auth: { type: "bearer", token: process.env.PIPES_TOKEN } })
await api.listen({ port: 3000 })

// From anywhere: the same client, over HTTP.
const client = createHttpPipeClient({ baseUrl: "http://127.0.0.1:3000/v1", token: process.env.PIPES_TOKEN })
```

Without `auth`, or an explicit `allowUnauthenticated: true`, building an API throws. `GET /health` and `GET /ready` are the only routes that answer without credentials.

## Recommended Project Layout

Keep entrypoints at the root of `src/` and separate the pure-TypeScript workflow contract from worker step implementations and external SDK adapters:

```text
src/
├── main.ts                 # Or api.ts / worker.ts entrypoints
├── server.ts               # PipeServer wiring and per-step ctx() factory
├── workflows/
│   ├── spec.ts             # Pure TS: Zod/Standard Schema state, TAppCtx interface, createPipes<TAppCtx>().workflow()
│   └── steps.ts            # Worker-only: step handlers and workflow.build([...]) (or steps.tsx for AML JSX)
├── components/             # Optional: JSX agent components (for example, AML)
└── adapters/               # External SDK wrappers, API gateways, and test fakes injected through ctx()
```

Prefer `createPipes<TAppCtx>().workflow()` in `src/workflows/spec.ts` so `state`, `ctx`, and step names stay fully inferred across every `.step()` call without repeating type parameters. Web apps and standalone `PipeApi` processes import only `src/workflows/spec.ts` and never pull in worker SDKs.

## Examples

Each is its own package under [`examples/`](examples/README.md), and each has an automated `npm run smoke`:

| Example                                             | Shows                                                                  |
| --------------------------------------------------- | ---------------------------------------------------------------------- |
| [`fastify-sqlite`](examples/fastify-sqlite)         | Your routes, the control plane on Fastify, and a worker in one process |
| [`postgres-workers`](examples/postgres-workers)     | Workers and an API as separate processes over PostgreSQL               |
| [`support-triage-aml`](examples/support-triage-aml) | An agent framework (AML) plugged in through `ctx()`                    |
| [`ai-steps`](examples/ai-steps)                     | The Vercel AI SDK and the OpenCode SDK in steps, reporting usage       |

## Commands

| Command                 | What it does                                                                    |
| ----------------------- | ------------------------------------------------------------------------------- |
| `npm run format`        | Format repository files with `oxfmt`                                            |
| `npm run format:check`  | Verify formatting without modifying files                                       |
| `npm run check`         | Run TypeScript type checking (`tsc --noEmit`)                                   |
| `npm run check:unused`  | Detect unused files, exports, types, and dependency drift (`knip`)              |
| `npm run lint`          | Run `oxfmt --check`, `tsc --noEmit`, type-aware `oxlint`, and `knip`            |
| `npm run lint:fix`      | Apply safe `oxlint` autofixes                                                   |
| `npm test`              | Run Vitest unit and integration suites once                                     |
| `npm run test:watch`    | Run Vitest in interactive watch mode                                            |
| `npm run test:coverage` | Run Vitest with V8 coverage (`text`, `json-summary`, and `lcov` in `coverage/`) |
| `npm run build`         | Emit ESM JavaScript and `.d.ts` declarations to `dist/`                         |
| `npm run changelog`     | Prepend a release section to the docs changelog (`<version> [--dry-run]`)       |
| `npm run release:check` | Run lint, tests, build, `publint --strict`, and docs type-check                 |
| `npm run release:dry`   | Preview a local `release-it` run without committing, tagging, or publishing     |
| `npm run release`       | Bump version, update changelog, tag, push, and publish to npm via `release-it`  |

The PostgreSQL suites run when `TEST_DATABASE_URL` is set, and are skipped otherwise. `docker compose -f ops/docker-compose.yml up -d --wait` starts one.

## Repository layout

```text
.
├── src/
│   ├── index.ts                 # Public package entrypoint
│   ├── core/                    # Pure Functional Core
│   │   ├── directives.ts        # Branded control directives & StepHelpers
│   │   ├── errors.ts            # PipeError & branded NonRetriableError
│   │   ├── reducer.ts           # Deterministic state-machine reducer & key builders
│   │   ├── state.ts             # Immer patch engine, JSON guard & Standard Schema validation
│   │   ├── step.ts              # Step contracts & standalone defineStep()
│   │   ├── step-runner.ts       # Single-attempt execution, metrics aggregation & abort classification
│   │   ├── types.ts             # Core run, step, transition, graph & telemetry types
│   │   └── workflow.ts          # createPipes(), workflow builder & defineWorkflow()
│   ├── runtime/                 # PipeServer, driver, stores, control bus, hooks, PipeClient
│   ├── http/                    # PipeApi, auth, routes, Node & Fastify adapters
│   ├── client/                  # createHttpPipeClient
│   └── testing/                 # createTestServer and friends (@we-are-singular/pipes/testing)
├── tests/
│   ├── unit/                    # Pure unit tests mirroring src/
│   └── integration/             # Runtime, store, HTTP, client & PostgreSQL suites
├── examples/                    # Runnable examples, each its own package
├── ops/docker-compose.yml       # PostgreSQL for the integration suites
├── assets/
│   └── logo.jpg                 # Project logo & social preview image (1024x512, 2:1)
├── .github/
│   ├── workflows/ci.yml         # Lint, type-check, V8 coverage & build CI
│   └── instructions/            # Commit conventions
├── AGENTS.md                    # Agent boundaries, invariants & verification commands
└── LICENSE                      # MIT License
```

## Conventions

- **Commits:** Enforced by `commitlint` + Husky `commit-msg` (`type(scope): subject`, lowercase imperative subject). Allowed scopes: `core`, `runtime`, `http`, `client`, `testing`, `docs`, `examples`, `deps`, `root` (`build`, `ci`, `docs`, `tools`, `style`, `revert`, and `release` may omit scope). See [.github/instructions/git-conventions.instructions.md](.github/instructions/git-conventions.instructions.md).
- **Hooks:** `pre-commit` runs `lint-staged` (`oxlint --fix` + `oxfmt`); `commit-msg` runs `commitlint`; `pre-push` runs `format:check`, `lint`, `test`, and `build`.
- **Releases:** Managed locally with `release-it` (`.release-it.json`). Run `npm run release:dry` to preview and `npm run release` from a clean `main` branch to publish. See the [changelog](https://pipes.we-are-singular.com/docs/changelog/).
- **License:** MIT ([LICENSE](LICENSE)).
