# `@we-are-singular/pipes`

<img src="assets/logo.jpg" alt="Pipes logo" width="760" />

Embeddable TypeScript durable workflow orchestrator with immutable Immer state, Standard Schema validation, bounded stage transitions, OpenWorkflow execution, and framework-agnostic HTTP control APIs. The core is 100% agent-framework-agnostic: plug in AML, Vercel AI SDK, OpenCode SDK, Playwright, or plain services through dynamic per-step `ctx()` factories.

> **Status:** Closed-source internal library until npm publish (`"private": true` in `package.json`), MIT licensed ([LICENSE](LICENSE)). See [AGENTS.md](AGENTS.md) for architecture invariants and module boundaries.

## Key decisions

- **Pure Functional Core (`src/core/`):** Workflow authoring, Immer + Standard Schema state transitions, directive branding, step execution, and deterministic loop reduction have zero database, HTTP, or AI SDK dependencies.
- **Immutable JSON state:** Every step reads `DeepReadonly<TState>` (deeply frozen by Immer) and updates state through partial objects or Immer draft recipes, verified for JSON/JSONB serializability and validated against any Standard Schema v1 library (Zod, Valibot, ArkType).
- **Explicit control flow:** Steps return branded control directives (`next`, `done`, `goto`, `retry`, `waitFor`, `sleep`) or throw ordinary errors (`NonRetriableError` skips retries immediately).
- **Generic telemetry:** `StepMetrics` records duration, additive numeric `counters`, `spans`, and `meta`; `RunMetrics` rolls up `durationMs`, `stepCount`, and `counters` without hardcoding AI fields.
- **Durable execution (Slices 2–3):** OpenWorkflow handles durable replay and worker claiming over PostgreSQL (multi-node `SKIP LOCKED` + `LISTEN/NOTIFY` cancel bus) or SQLite (`:memory:` / file), paired with a stateless fail-closed `PipeApi`.

## Prerequisites

- **Node.js 26** (see [.nvmrc](.nvmrc))
- **npm** (bundled with Node 26)
- **Git**

## Quick start

```sh
nvm use
npm install
npm run lint
npm test
npm run build
```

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

## Authoring preview (Slice 1 Core)

```ts
import { NonRetriableError, createPipes } from "@we-are-singular/pipes"
import { z } from "zod"

const ArticleState = z.object({
  id: z.string(),
  draft: z.string().optional(),
  notes: z.array(z.string()).default([]),
  approved: z.boolean().default(false),
})

interface AppCtx {
  readonly review: (draft: string) => Promise<{ ok: boolean; reason: string }>
}

const pipes = createPipes<AppCtx>()

// Pure-TS workflow spec safe to share between web/API and workers
export const newsroom = pipes.workflow({
  id: "newsroom",
  state: ArticleState,
  steps: ["write", "review"] as const,
  maxTransitions: 20,
})

const write = newsroom.step("write", {
  maxAttempts: 3,
  onExhausted: { waitFor: "editor_help" },
  run: ({ state, next, recordMetrics }) => {
    if (!state.id) throw new NonRetriableError("Missing article id", { code: "invalid_input" })
    recordMetrics({ counters: { draftsGenerated: 1 } })
    return next({ draft: `Draft for ${state.id}` })
  },
})

const review = newsroom.step("review", {
  run: ({ state, ctx }) => ctx.review(state.draft ?? ""),
  decide: ({ output, next, goto }) => {
    if (!output.ok) {
      return goto("write", {
        note: output.reason,
        patch: draft => {
          draft.notes.push(output.reason)
        },
      })
    }
    return next({ approved: true })
  },
})

export const newsroomWorkflow = newsroom.build([write, review])
```

## Repository layout

```text
.
├── src/
│   ├── index.ts                 # Public package entrypoint
│   └── core/                    # Pure Functional Core (Slice 1)
│       ├── directives.ts        # Branded control directives & StepHelpers
│       ├── errors.ts            # PipeError & branded NonRetriableError
│       ├── reducer.ts           # Deterministic state-machine reducer & key builders
│       ├── state.ts             # Immer patch engine, JSON guard & Standard Schema validation
│       ├── step.ts              # Step contracts & standalone defineStep()
│       ├── step-runner.ts       # Single-attempt execution, metrics aggregation & abort classification
│       ├── types.ts             # Core run, step, transition, graph & telemetry types
│       └── workflow.ts          # createPipes(), workflow builder & defineWorkflow()
├── tests/
│   └── unit/                    # Pure unit tests mirroring src/core/
├── assets/
│   └── logo.jpg                 # Project logo & social preview image (1024x512, 2:1)
├── .github/
│   ├── workflows/ci.yml         # Lint, type-check, V8 coverage & build CI
│   └── instructions/            # Commit conventions
├── AGENTS.md                    # Agent boundaries, invariants & verification commands
└── LICENSE                      # MIT License
```

Upcoming slices: `src/runtime/` and `src/testing/` (Slice 2), `src/http/` and `src/client/` (Slice 3), and `examples/` + static Astro/Starlight `docs/` site (Slice 4).

## Conventions

- **Commits:** Enforced by `commitlint` + Husky `commit-msg` (`type(scope): subject`, lowercase imperative subject). Allowed scopes: `core`, `runtime`, `http`, `client`, `testing`, `docs`, `examples`, `deps`, `root` (`build`, `ci`, `docs`, `tools`, `style`, `revert`, and `release` may omit scope). See [.github/instructions/git-conventions.instructions.md](.github/instructions/git-conventions.instructions.md).
- **Hooks:** `pre-commit` runs `lint-staged` (`oxlint --fix` + `oxfmt`); `commit-msg` runs `commitlint`; `pre-push` runs `format:check`, `lint`, `test`, and `build`.
- **License:** MIT ([LICENSE](LICENSE)). Package stays `"private": true` until ready for npm publication.
