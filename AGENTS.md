# Working in this repository

`@we-are-singular/pipes` is an embeddable, pure TypeScript durable workflow orchestrator built as a single ESM library (Node 26+, MIT licensed, published publicly on npm).

Read the matching document before making architectural or contract changes:

- **Commands & onboarding:** [README.md](README.md)
- **Commit policy:** [.github/instructions/git-conventions.instructions.md](.github/instructions/git-conventions.instructions.md)
- **Local working docs (optional, `.gitignored`):** `SPEC.md`, `CONTEXT.md`, and `TODO.md` when present in a developer checkout.

## Local workflow

- Use Node 26 (`.nvmrc`) and npm. `npm install` installs dependencies and configures Husky Git hooks.
- Run `npm run format`, `npm run lint`, `npm test`, `npm run test:coverage`, and `npm run build` before finishing changes.
- `SPEC.md`, `CONTEXT.md`, `TODO.md`, `.local/`, `.scratch/`, `.temp/`, `.tmp/`, `.cache/`, `coverage/`, and `dist/` are `.gitignored`. Never commit untracked scratch notes.

## Module boundaries

- `src/core/`: Pure Functional Core (`defineContext`, `PipeRegister` with `ctx`/`meta`/`stepMeta`, `defineStep` with strict `run` + optional `pipe` and automatic `signalName`/`signalData` narrowing, `defineWorkflow` with structural state-slice, linear `A.output -> B.input`, `goto()` target/input checks, `key` + `overlap`, and declarative `schedule` validated via `cron-parser`, 6 branded directives (`next`, `goto`, `retry`, `waitFor`, `done`, `fail`) with unified `delayMs`, minimal 2-method `history`, Immer + Standard Schema state validation, pure deterministic reducer, step runner, errors). Zero database, HTTP, OpenWorkflow, or AI SDK imports belong here.
- `src/runtime/`: OpenWorkflow execution bridge, `PipeServer` (including isolated `<namespace>:__schedules` cron dispatcher), `PipeClient` (`PipeClient.open` + `PipeClient.http`), `pipes_*` stores (SQLite and PostgreSQL, per-workflow active-key uniqueness, `schedule_id` attribution, and entity locks), `ControlBus`, `AbortRegistry`, logger, and `hookable` lifecycle hooks.
- `src/http/` and `src/client/`: Stateless Hono Web Standard `PipeApi`, fail-closed auth, Node, Fastify, Express, and Hono adapters, and remote HTTP client transport (`PipeClient.http`).
- `src/testing/`: Deterministic test helpers for consumers.
- `docs/`: Isolated static Astro + Starlight documentation site (excluded from library `tsconfig` and npm package files).

## Architecture invariants

- **Zero agent-framework coupling:** Core types, state, and telemetry (`StepMetrics`, `RunMetrics`, `StepSpan`) stay completely agnostic of AML, LLMs, or AI SDKs. Agent runtimes plug in through `defineContext()` and `PipeServer`'s `ctx` option.
- **Strict `run` + optional `pipe`:** `run` receives frozen read-only `state`, `input`, and `history`, never receives directives, and returns validated `output`. Optional `pipe` (defaulting to `next()`) owns all state mutations (via directive `patch`) and all routing; waking from `waitFor()` re-enters `pipe` directly with preserved `input` and `output` without re-running `run()`. Legacy `decide` hooks and standalone `sleep` directives are retired.
- **Deterministic replay:** Workflow driver loops never read `pipes_*` tables, `Date.now()`, or `Math.random()`. All `run`/`pipe` execution, directives, and Immer draft patches resolve inside `step.run`, returning plain JSON `DurableStepOutcome` values (stored in internal `pipes_step_attempts.outcome`, separate from clean user `pipes_step_attempts.output`).
- **OpenWorkflow boundaries:** Never wrap `step.sleep` or `step.waitForSignal` in outer `try/catch` (private unwind errors must propagate). Always pass `retryPolicy: { maximumAttempts: 1 }` to OpenWorkflow so `pipes` owns step retries and `NonRetriableError` classification.
- **Resource ownership:** Never call `.end()` on externally injected database pools. Dispose `ctx` resources via `[Symbol.asyncDispose]` when present (per-step for per-step factories and two-tier inner closures; on `PipeServer.stop()` for static context objects and two-tier cached inner functions).
- **Error model:** Use `PipeError` (with string `code`, optional HTTP `status`, and `details`) and branded `NonRetriableError`. Do not introduce one-off error subclasses unless callers need distinct runtime behavior.
- **Migration immutability:** Shipped migrations `v1`, `v2`, `v3`, `v4` (`004_workflow_unique_key`: `pipes_runs.unique_key` + `pipes_runs_unique_active_key_idx`), `v5` (`005_run_schedule_id`: `pipes_runs.schedule_id` + `pipes_runs_schedule_created_idx`), and `v6` (`006_run_stop_after`: `pipes_runs.stop_after`) in `pipesMigrations()` (`src/runtime/stores/schema.ts`) are immutable once shipped and locked by SHA-256 digests in `tests/unit/runtime/schema.test.ts`. Never edit existing migration versions; always append a new version entry.

## Testing standards

- Place pure unit tests in `tests/unit/<module>.test.ts` mirroring `src/` (no DB, network, or child processes).
- Place database, runtime, and HTTP integration suites under `tests/integration/<area>/`.
- Use explicit imports from `vitest` (`import { describe, expect, it } from "vitest"`). Do not rely on implicit test globals.
- Write behavior assertions against independently stated expected values, side effects, or error codes. Never duplicate implementation constants in expectations.

## Verification and commits

- `npm run lint` runs `oxfmt --check .`, `tsc --noEmit`, type-aware `oxlint .`, and `knip`.
- `npm test` runs Vitest deterministically; `npm run test:coverage` writes V8 reports (`text`, `json-summary`, `lcov`) to `coverage/`.
- `npm run build` compiles `src/` into `dist/` via `tsconfig.build.json`.
- Releases run locally from `main` via `npm run release` (`release-it` configured in `.release-it.json`), running `npm run release:check`, updating `docs/src/content/docs/docs/changelog.md` via `scripts/update-changelog.mjs`, bumping `package.json`/`package-lock.json`, tagging `v<version>`, and publishing publicly to npm (`npm run release:dry` previews a release without mutating git or npm).
- Follow Conventional Commits validated by `commitlint.config.js`: `type(scope): subject` using scopes `core`, `runtime`, `http`, `client`, `testing`, `docs`, `examples`, `deps`, `root` (optional for `build`, `ci`, `docs`, `tools`, `style`, `revert`, `release`).
- Never add `Co-Authored-By` or AI attribution trailers to commits.
