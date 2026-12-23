# `@we-are-singular/pipes`

<img src="assets/logo.jpg" alt="Pipes logo" width="760" />

Durable multi-step workflows in plain TypeScript for Node.js 26+. Write background jobs that survive crashes, pause for webhooks or human approvals, and resume where they left off. Built on [OpenWorkflow](https://github.com/openworkflowdev/openworkflow), Pipes runs inside your app over SQLite or PostgreSQL with validated state, loop limits, and a built-in HTTP API.

Pipes is framework-agnostic: pass your own AI SDKs (Vercel AI SDK, OpenCode SDK, AML), browsers, or internal services into steps via `defineContext()`.

**Documentation:** [pipes.wearesingular.com](https://pipes.wearesingular.com) · **Changelog:** [Release notes](https://pipes.wearesingular.com/docs/changelog/) · **License:** MIT ([LICENSE](LICENSE)) · **Contributor guide:** [AGENTS.md](AGENTS.md)

## Why Pipes

Pipes builds on [OpenWorkflow](https://github.com/openworkflowdev/openworkflow) for durable execution, worker polling, lease heartbeats, timer wakeups, and crash recovery. On top of that engine, Pipes adds:

- **Two-part steps (`run` + `pipe`):** `run()` performs side-effecting work with validated input and read-only state. Optional `pipe()` updates state and returns a directive (`next`, `goto`, `retry`, `waitFor`, `done`, or `fail`). TypeScript checks step handoffs, state slices, and `goto()` targets at compile time.
- **Validated immutable state & audit diffs:** State is validated with any Standard Schema v1 library (Zod, Valibot, or ArkType), deeply frozen inside steps, and saved with an Immer state diff on every transition.
- **Bounded loops & durable delays:** `maxAttempts`, `maxVisits`, `maxTransitions`, and `onExhausted` keep retries and agent loops from running forever. `delayMs` sleeps durably without holding a worker slot.
- **Race-free pauses & signals:** `waitFor()` pauses runs for hours or days at zero worker slots. Early signals buffer in the database, and wakeups re-enter `pipe()` directly without re-running `run()`.
- **Overlap & cron control:** Declare per-workflow `key` + `overlap` (`"reject"`, `"queue"`, or `"allow"`) to block or serialize duplicate runs, and `schedule` for recurring cron jobs.
- **Safe retries & cross-node cancellation:** Steps default to `maximumAttempts: 1` (preventing accidental double-billing on paid APIs), propagate `AbortSignal` across workers via PostgreSQL `LISTEN`/`NOTIFY`, and support `NonRetriableError`.
- **Typed dependency injection:** `defineContext()` wires static, per-step, or pooled services with automatic `[Symbol.asyncDispose]()` cleanup.
- **Built-in HTTP API & remote client:** Mount auth-protected `/v1` routes on Node, Fastify v5, Express, or Hono, and call them from any backend with typed `PipeClient.http<WorkerServer>()` (zero worker code bundled).

## Prerequisites

- **Node.js 26** (see [.nvmrc](.nvmrc))
- **ESM project** (`"type": "module"`)
- A Standard Schema v1 library (`zod`, `valibot`, or `arktype`)

## Quick example

### 1. Define context and a workflow

```ts
import { type InferContext, defineContext, defineWorkflow } from "@we-are-singular/pipes"
import { z } from "zod"

// Register shared services once so every step gets typed `ctx`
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
      // Omitting `pipe` defaults to `next()`, forwarding `output` to `review.input`.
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

### 2. Run it

```ts
import { PipeServer } from "@we-are-singular/pipes"
import { ctx, supportTriage } from "./workflow.ts"

export const server = new PipeServer({
  workflows: [supportTriage],
  // SQLite object, bare file path (`"./pipes.db"`), bare URL (`"postgres://..."`), or `{ postgresUrl }`
  database: { sqlite: ":memory:" },
  ctx,
})
export type WorkerServer = typeof server

await server.start()

const { run } = await server.client.trigger("support-triage", {
  input: { id: "t-1", subject: "Resetting MFA" },
})
const finished = await server.client.waitForRun(run.id)
// `finished.input`, `finished.output`, and `finished.state` are saved and ready for UIs.
```

### 3. Serve over HTTP and call remotely

Keep `server` running from step 2, then mount `PipeApi` and call it over HTTP:

```ts
import { PipeClient } from "@we-are-singular/pipes"
import { server, type WorkerServer } from "./server.ts"

const token = process.env.PIPES_TOKEN ?? "dev-secret"

// Expose auth-protected `/v1` routes (or pass `http: { port, auth }` to PipeServer)
const api = server.api({ auth: { type: "bearer", token } })
await api.listen({ port: 3000 })

// Call from any backend or BFF with full TypeScript types and zero worker imports
const client = PipeClient.http<WorkerServer>({
  baseUrl: "http://127.0.0.1:3000/v1",
  token,
})

const { run } = await client.trigger("support-triage", {
  input: { id: "t-2", subject: "Updating billing email" },
})
await client.waitForRun(run.id)

await api.close()
await server.stop()
```

`PipeApi` requires `auth` (or an explicit `allowUnauthenticated: true` for local dev). Only `GET` and `HEAD` requests to `/v1/health` and `/v1/ready` answer without credentials.

## Recommended project layout

```text
src/
├── main.ts                  # Or split into api.ts / worker.ts / web.ts
├── ctx.ts                   # defineContext(...) + PipeRegister type augmentation
├── server.ts                # PipeServer wiring + `export type WorkerServer = typeof server`
├── workflows/
│   ├── onboarding.ts        # Single-file workflow (1–4 steps)
│   └── support-triage/      # Multi-file workflow:
│       ├── state.ts         # State & signal schemas
│       ├── steps/
│       │   ├── draft.ts     # const step = defineStep<Slice>(); export const draft = step(...)
│       │   └── review.tsx   # Optional JSX / agent step module
│       └── workflow.ts      # defineWorkflow({ id, state, steps: [draft, review] })
└── adapters/                # Thin wrappers around external SDKs and test fakes
```

See [Recommended project layout](https://pipes.wearesingular.com/docs/project-layout/) and [Remote client & parity](https://pipes.wearesingular.com/docs/remote-client/).

## Examples

Each example is a runnable package under [`examples/`](examples/README.md) with an automated `npm run smoke`:

| Example                                             | Shows                                                                      |
| --------------------------------------------------- | -------------------------------------------------------------------------- |
| [`fastify-sqlite`](examples/fastify-sqlite)         | Custom routes, `/v1` API on Fastify, and an embedded worker in one process |
| [`postgres-workers`](examples/postgres-workers)     | Separate stateless API and worker processes over PostgreSQL                |
| [`support-triage-aml`](examples/support-triage-aml) | Agent workflow (AML) injected through `defineContext()`                    |
| [`ai-steps`](examples/ai-steps)                     | Vercel AI SDK and OpenCode SDK steps recording usage metrics               |

## Commands

| Command                 | What it does                                                              |
| ----------------------- | ------------------------------------------------------------------------- |
| `npm run format`        | Format repository files with `oxfmt`                                      |
| `npm run format:check`  | Check formatting without modifying files                                  |
| `npm run check`         | Run TypeScript type checking (`tsc --noEmit`)                             |
| `npm run check:unused`  | Check for unused files, exports, and dependencies (`knip`)                |
| `npm run lint`          | Run `oxfmt --check`, `tsc --noEmit`, type-aware `oxlint`, and `knip`      |
| `npm run lint:fix`      | Apply safe `oxlint` autofixes                                             |
| `npm test`              | Run Vitest unit and integration suites                                    |
| `npm run test:watch`    | Run Vitest in watch mode                                                  |
| `npm run test:coverage` | Run Vitest with V8 coverage (`coverage/`)                                 |
| `npm run build`         | Compile ESM JavaScript and `.d.ts` files into `dist/`                     |
| `npm run changelog`     | Prepend a release section to the docs changelog (`<version> [--dry-run]`) |
| `npm run release:check` | Run lint, tests, build, `publint --strict`, and docs type-check           |
| `npm run release:dry`   | Preview a `release-it` run without committing, tagging, or publishing     |
| `npm run release`       | Bump version, update changelog, tag, push, and publish to npm             |

PostgreSQL suites run when `TEST_DATABASE_URL` is set (`docker compose -f ops/docker-compose.yml up -d --wait`).

## Repository layout

```text
.
├── src/
│   ├── index.ts                 # Public package entrypoint
│   ├── core/                    # Pure functional core (zero DB, HTTP, or AI imports)
│   ├── runtime/                 # PipeServer, driver, stores, control bus, hooks, PipeClient.open
│   ├── http/                    # PipeApi, auth, routes, Node, Fastify, Express & Hono adapters
│   ├── client/                  # Remote HTTP transport backing PipeClient.http
│   └── testing/                 # createTestServer (@we-are-singular/pipes/testing)
├── tests/
│   ├── unit/                    # Pure unit tests mirroring src/
│   └── integration/             # Runtime, store, HTTP, client & PostgreSQL suites
├── docs/                        # Astro + Starlight website and documentation
├── examples/                    # Runnable example packages
├── ops/docker-compose.yml       # Local PostgreSQL for integration tests
├── AGENTS.md                    # Contributor invariants & verification commands
└── LICENSE                      # MIT License
```

## Conventions

- **Commits:** Conventional Commits enforced by `commitlint` + Husky ([git-conventions.instructions.md](.github/instructions/git-conventions.instructions.md)).
- **Hooks:** `pre-commit` runs `lint-staged`; `commit-msg` runs `commitlint`; `pre-push` runs `format:check`, `lint`, `test`, and `build`.
- **Releases:** Managed locally with `release-it` (`.release-it.json`).
- **License:** MIT ([LICENSE](LICENSE)).
