# `@we-are-singular/pipes`

<img src="assets/logo.jpg" alt="Pipes logo" width="760" />

Embeddable TypeScript durable workflow orchestrator built on top of [OpenWorkflow](https://github.com/openworkflowdev/openworkflow), adding immutable Immer state, Standard Schema validation, bounded step transitions, race-free signals, overlap policies, and framework-agnostic HTTP control APIs. The core is 100% agent-framework-agnostic: plug in AML, Vercel AI SDK, OpenCode SDK, Playwright, or plain services through `defineContext()`.

**Documentation:** [pipes.wearesingular.com](https://pipes.wearesingular.com) · **Changelog:** [Release notes](https://pipes.wearesingular.com/docs/changelog/) · **License:** MIT ([LICENSE](LICENSE)) · **Contributor guide:** [AGENTS.md](AGENTS.md)

## Key decisions

- **Pure Functional Core (`src/core/`):** Workflow authoring, strict `run` + optional `pipe` execution, typed `input`/`output` pipelines, Immer + Standard Schema state transitions, 6 branded directives, `history.last`/`all`, and deterministic loop reduction have zero database, HTTP, or AI SDK dependencies.
- **Immutable JSON state & typed step I/O:** Every step reads frozen `DeepReadonly<TState>` and validated `input` in `run`, returning validated `output`. Optional `pipe` (defaulting to `next()`) owns all state mutations via partial objects or void-only Immer draft recipes and all routing, verified for JSON/JSONB serializability and validated against any Standard Schema v1 library (Zod, Valibot, ArkType).
- **Explicit control flow:** `pipe` returns six branded control directives grouped into Move (`next`, `goto`, `retry` — all supporting durable `delayMs`), Pause (`waitFor`, resuming directly into `pipe` without re-running `run`), and Terminate (`done`, `fail`). Ordinary thrown errors follow `step.retryPolicy`, while `NonRetriableError` skips retries immediately.
- **Generic telemetry & UI-ready ledgers:** `StepMetrics` records duration, additive numeric `counters`, `spans`, and `meta`; `RunMetrics` rolls up `durationMs`, `stepCount`, and `counters` without hardcoding AI fields. Runs and step attempts persist clean `input`, `output`, `state`, and RFC-6902 patch ledgers ready for admin UIs.
- **Durable execution (`src/runtime/`):** `PipeServer` runs workflows on [OpenWorkflow](https://github.com/openworkflowdev/openworkflow) over PostgreSQL or SQLite with declarative per-workflow `key` and `overlap` (`"reject"` | `"queue"` | `"allow"`) control. Several servers can share one database, each run is handed to exactly one of them, and a cancel reaches the node executing it over `LISTEN`/`NOTIFY`. `defineContext()` wires static dependencies, per-step factories, or two-tier memoized server/step closures with `[Symbol.asyncDispose]` cleanup.
- **A control plane apart (`src/http/`, `src/client/`):** `PipeApi` is a stateless Web Standard handler with fail-closed auth exposing complete `input`, `output`, `state`, `metrics`, and typed workflow/step `meta`. Serve it from a `PipeServer`, from `node:http`, Fastify, Express, or Hono, and reach it from any server-side caller with `PipeClient.http<WorkerServer>()`, which shares the exact interface and error model of `server.client` and `PipeClient.open()`.

## Built on OpenWorkflow

Pipes is built on top of [OpenWorkflow](https://github.com/openworkflowdev/openworkflow) for durable execution, worker polling, lease heartbeats, timer wakeups, and crash recovery over SQLite and PostgreSQL. Running durable workers reliably is hard to get right, and OpenWorkflow solves those core execution problems cleanly. Instead of reinventing the wheel, Pipes extends OpenWorkflow with a higher-level workflow model and operational control plane—full credit to the [OpenWorkflow](https://github.com/openworkflowdev/openworkflow) team for an awesome foundation.

### What Pipes adds on top of OpenWorkflow

- **Declarative `run` + `pipe` state machine:** Separates side-effecting work (`run`) from state updates and routing (`pipe`), with compile-time checking of linear `A.output -> B.input` pipelines, structural state slices, and `goto()` targets and inputs.
- **Immutable validated state & audit diffs:** Deep-freezes JSON state with Immer and validates every transition against any Standard Schema v1 library (Zod, Valibot, ArkType), recording RFC-6902 state patches for debugging and admin UIs.
- **Explicit directives & bounded loops:** Six branded directives (`next`, `goto`, `retry`, `waitFor`, `done`, `fail`) with durable `delayMs`, hard ceilings (`maxAttempts`, `maxVisits`, `maxTransitions`), and `onExhausted` escalation so misbehaving steps or LLM loops cannot run forever.
- **Race-free buffered signals:** Signals arriving before a workflow parks are buffered FIFO with idempotency, optional state patches, and step overrides, waking directly into `pipe()` without re-running `run()`.
- **Per-workflow `key` and `overlap` policies:** Declarative `"reject"`, `"queue"`, and `"allow"` policies prevent duplicate active runs or serialize work per entity without holding worker slots while parked.
- **Active cross-node cancellation & safe retry defaults:** Propagates `AbortSignal` into running steps across worker nodes, defaults uncaught step retries to `maximumAttempts: 1` (preventing accidental double-billing on paid APIs or LLMs), and adds `NonRetriableError` alongside semantic `retry()` loops.
- **Typed dependency injection with cleanup:** `defineContext()` wires static, per-step, or two-tier memoized dependencies with automatic `[Symbol.asyncDispose]` cleanup.
- **Stateless HTTP control plane & typed remote client:** Queryable runs, clean step inputs/outputs, transition history, fail-closed `/v1` HTTP adapters (Node, Fastify, Express, Hono), and zero-runtime-import `PipeClient.http<WorkerServer>()`.

## Prerequisites

- **Node.js 26** (see [.nvmrc](.nvmrc))
- **npm** (bundled with Node 26)
- **Git**

## Author a workflow

```ts
import { type InferContext, defineContext, defineWorkflow } from "@we-are-singular/pipes"
import { z } from "zod"

export const ctx = defineContext(({ signal }) => ({
  review: async (draft: string) => {
    signal.throwIfAborted()
    return { ok: draft.length > 10, reason: "Too short" }
  },
}))

declare module "@we-are-singular/pipes" {
  interface PipeRegister {
    ctx: InferContext<typeof ctx>
  }
}

const TicketInput = z.object({
  id: z.string().min(1),
  subject: z.string().min(1),
})

const TicketState = z.object({
  notes: z.array(z.string()).default([]),
  approved: z.boolean().default(false),
})

export const supportTriage = defineWorkflow({
  id: "support-triage",
  state: TicketState,
  maxTransitions: 20,
  steps: ({ step }) => [
    step("draft", {
      input: TicketInput,
      output: z.object({ draft: z.string() }),
      maxAttempts: 3,
      onExhausted: { waitFor: "specialist_help" },
      run: ({ input, recordMetrics }) => {
        recordMetrics({ counters: { draftsGenerated: 1 } })
        return { draft: `Help article for ${input.id}: ${input.subject}` }
      },
      // Optional `pipe` defaults to `next()`, forwarding `output` to `review.input`.
    }),
    step("review", {
      input: z.object({ draft: z.string() }),
      output: z.object({ ok: z.boolean(), reason: z.string() }),
      run: ({ input, ctx }) => ctx.review(input.draft),
      pipe: ({ output, history, next, goto, fail }) => {
        if (!output.ok) {
          const prior = history.last("draft")
          if (!prior?.ok) return fail("Missing draft output", { code: "missing_draft" })
          return goto("draft", {
            note: output.reason,
            patch: state => {
              state.notes.push(output.reason)
            },
          })
        }
        return next({ approved: true })
      },
    }),
  ],
})
```

## Run it

```ts
import { PipeServer } from "@we-are-singular/pipes"
import { ctx, supportTriage } from "./workflow.ts"

const server = new PipeServer({
  workflows: [supportTriage],
  database: { sqlite: ":memory:" }, // or a file path, or { postgresUrl }
  ctx,
})
export type WorkerServer = typeof server

await server.start()

const { run } = await server.client.trigger("support-triage", {
  input: { id: "t-1", subject: "Resetting MFA" },
})
const finished = await server.client.waitForRun(run.id)
// `finished.input`, `finished.output`, and `finished.state` are persisted and UI-ready.

await server.stop()
```

`server.client` lists runs, step attempts (with clean `input` and `output`), and transitions, delivers signals, cancels, and retries with full workflow ID, input, output, and state inference. A run parked on `specialist_help` wakes directly into `pipe` (without re-running `run`) when you call `server.client.signal(run.id, "specialist_help", { advice })`.

## Serve it

```ts
import { PipeClient } from "@we-are-singular/pipes"
import type { WorkerServer } from "./server.ts"

// In the server's options: `http: { port: 3000, auth }`. Or, on a running server:
const api = server.api({ auth: { type: "bearer", token: process.env.PIPES_TOKEN } })
await api.listen({ port: 3000 })

// From any server-side service or BFF: typed remote client with zero worker runtime imports.
const client = PipeClient.http<WorkerServer>({
  baseUrl: "http://127.0.0.1:3000/v1",
  token: process.env.PIPES_TOKEN,
})
```

Without `auth`, or an explicit `allowUnauthenticated: true`, building an API throws. `GET /health` and `GET /ready` are the only routes that answer without credentials.

## Recommended Project Layout

Register your shared context once in `src/ctx.ts` (or `src/server.ts`), keep compact workflows in a single file, and split larger multi-step or JSX agent workflows into per-step modules:

```text
src/
├── main.ts                      # Or api.ts / worker.ts entrypoints
├── ctx.ts                       # defineContext(...) + declare module "@we-are-singular/pipes" { PipeRegister }
├── server.ts                    # PipeServer wiring + `export type WorkerServer = typeof server`
├── workflows/
│   ├── onboarding.ts            # Single-file workflow: defineWorkflow({ id, state, steps: ({ step }) => [...] })
│   └── support-triage/          # Multi-file workflow:
│       ├── state.ts             # Zod / Standard Schema state + exported TicketState type
│       ├── steps/
│       │   ├── draft.ts         # const step = defineStep<TicketState>(); export const draft = step({ ... })
│       │   └── review.tsx       # JSX / AML or SDK step module
│       └── workflow.ts          # defineWorkflow({ id, state, steps: [draft, review] })
└── adapters/                    # External SDK wrappers, API gateways, and test fakes wired in ctx.ts
```

Server-side BFFs and API gateways use `import type { WorkerServer } from "./server.ts"` with `PipeClient.http<WorkerServer>({ baseUrl, token })` so TypeScript erased `import type` preserves full end-to-end type safety without bundling worker dependencies (see [Remote client & parity](https://pipes.wearesingular.com/docs/remote-client/)).

## Examples

Each is its own package under [`examples/`](examples/README.md), and each has an automated `npm run smoke`:

| Example                                             | Shows                                                                  |
| --------------------------------------------------- | ---------------------------------------------------------------------- |
| [`fastify-sqlite`](examples/fastify-sqlite)         | Your routes, the control plane on Fastify, and a worker in one process |
| [`postgres-workers`](examples/postgres-workers)     | Workers and an API as separate processes over PostgreSQL               |
| [`support-triage-aml`](examples/support-triage-aml) | An agent framework (AML) plugged in through `defineContext()`          |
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
│   │   ├── context.ts           # defineContext(), PipeRegister (ctx/meta/stepMeta) & InferContext<T>
│   │   ├── directives.ts        # 6 branded control directives (next/goto/retry/waitFor/done/fail) & StepHelpers
│   │   ├── errors.ts            # PipeError & branded NonRetriableError
│   │   ├── reducer.ts           # Deterministic state-machine reducer, history reconstruction & key builders
│   │   ├── state.ts             # Immer patch engine, JSON guard & Standard Schema validation
│   │   ├── step.ts              # Strict run + optional pipe contracts & defineStep()
│   │   ├── step-runner.ts       # Single-attempt execution, metrics aggregation & abort classification
│   │   ├── types.ts             # Core run, step, history, transition, graph & telemetry types
│   │   └── workflow.ts          # defineWorkflow() with slice, linear I/O & goto() target/input checks
│   ├── runtime/                 # PipeServer, driver, stores, control bus, hooks, PipeClient.open
│   ├── http/                    # PipeApi, auth, routes, Node, Fastify, Express & Hono adapters
│   ├── client/                  # Remote HTTP transport backing PipeClient.http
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
- **Releases:** Managed locally with `release-it` (`.release-it.json`). Run `npm run release:dry` to preview and `npm run release` from a clean `main` branch to publish. See the [changelog](https://pipes.wearesingular.com/docs/changelog/).
- **License:** MIT ([LICENSE](LICENSE)).
