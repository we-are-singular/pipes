---
title: Changelog
description: Release history for @we-are-singular/pipes.
---

## v1.0.0 (2026-12-22)

First stable release of `@we-are-singular/pipes`, adding built-in recurring cron schedules and partial workflow runs with `stopAfter`.

### Features

- **Recurring cron schedules (`defineWorkflow({ schedule })`):** Attach one or more 5-field or 6-field cron expressions directly to a workflow with optional IANA timezones, typed per-schedule `state`/`input`, and `externalKey` isolation. Due ticks jump ahead of queued regular runs, collapse misfires after downtime, deduplicate atomically across multi-node PostgreSQL workers, and tag runs with `run.scheduleId` for filtering (`client.listRuns({ scheduleId })` and `GET /v1/runs?scheduleId=...`). See [Scheduling](/docs/scheduling/) and the [Scheduled workflows recipe](/docs/cookbook/scheduled-workflows/).
- **Stop runs early at a step (`stopAfter`):** Pass `stopAfter: "step_id"` to [`client.trigger()`](/docs/reference/pipe-client/) or [`client.retry()`](/docs/reference/pipe-client/) (and their HTTP endpoints) to execute only up to that step—useful for staged rollouts, manual checkpoints, and testing prefixes of a long workflow in isolation. Intercepted runs save that step's output on `run.output`, finish with `status: "stopped"`, and emit the `workflow:stop` [lifecycle hook](/docs/deploying/hooks/). Semantic `retry()` loops on the target step still run to completion before stopping. See [Stopping early with `stopAfter`](/docs/workflows/#stopping-early-with-stopafter) and [Testing workflows](/docs/cookbook/testing-workflows/).
- **Storage migrations `v5` and `v6`:** Automatically appends immutable migrations `v5` (`pipes_runs.schedule_id` + index) and `v6` (`pipes_runs.stop_after`) on startup when `runMigrations` is enabled. See [Database & migrations](/docs/deploying/database/).

### Documentation

- Added guides and cookbook recipes for cron scheduling and `stopAfter`, and highlighted [OpenWorkflow](https://github.com/openworkflowdev/openworkflow) across the site and README.

## v0.4.0 (2026-12-14)

### Breaking Changes

- **Unified workflow keys and overlap policies:** Replaced `defineWorkflow.concurrencyKey` and server/API-wide `uniqueExternalKey` (`duplicate_external_key`) with per-workflow `key?: ({ input, state }) => string | null` and `overlap?: "reject" | "queue" | "allow"` on [`defineWorkflow()`](/docs/workflows/#preventing-duplicate-or-overlapping-runs-key-and-overlap). Defaults to `"reject"` when `key` is set and `"allow"` when omitted.

### Features

- **Automatic `signalName` and `signalData` narrowing:** `pipe()` now narrows `signalName` and `signalData` as a discriminated union from declared step-level and inline workflow-level `signals` schemas, removing manual casts and redundant `Schema.parse()` calls. See [Signals & waits](/docs/signals/).
- **Per-workflow overlap isolation (migration `v4`):** Appended immutable storage migration `v4` (`pipes_runs.unique_key` + partial unique active-key index) so `"reject"`, `"queue"`, and `"allow"` workflows can coexist on the same `PipeServer` and database. Exposed `overlap` on `WorkflowGraph` and `WorkflowInfo`.
- **Examples updated:** Migrated all four example apps (`fastify-sqlite`, `postgres-workers`, `support-triage-aml`, `ai-steps`) to `key` + `overlap` and typed signal narrowing.

## v0.3.1 (2026-12-14)

### Bug Fixes

- Hardened run input typing, retry input replay, state patch guards, and `PipeClient` HTTP transport parity.

## v0.3.0 (2026-12-14)

Major authoring redesign splitting every step into `run()` (work) and `pipe()` (state updates and routing), with compile-time input/output checks across steps.

### Breaking Changes

- **Strict `run()` + optional `pipe()` steps:** Replaced `decide` hooks and directive-returning `run()` handlers with [`run()`](/docs/steps/run/) (`input -> output`, read-only `state`, optional for pure wait/routing steps) and optional [`pipe()`](/docs/steps/pipe/) (defaults to `next()`, owns all state mutations and routing). Waking from [`waitFor()`](/docs/directives/wait-for/) now re-enters `pipe()` directly with preserved `input` and `output` without re-running `run()`.
- **Unified `delayMs` and first-class `fail()`:** Removed the standalone `sleep()` directive in favor of optional `delayMs` on [`next()`](/docs/directives/next/), [`goto()`](/docs/directives/goto/), and [`retry()`](/docs/directives/retry/), and added [`fail(message, { code?, patch?, note? })`](/docs/directives/fail/) for intentional domain failures with atomic state patches.
- **Safer Immer draft patches:** Restricted `StatePatch` Immer draft callbacks to return `undefined` so state-slice steps cannot overwrite root workflow state. See [State & patches](/docs/state-and-patches/).
- **Eager primer input validation:** `trigger()` now types and validates initial `input` against `steps[0].input` (or `steps[startAt].input`) and makes `state` optional when `{}` satisfies `workflow.state`.

### Features

- **End-to-end step I/O and graph verification:** Added Standard Schema `input`/`output` validation (`step_input_missing`, `step_input_invalid`, `step_output_invalid`), structural state-slice steps, compile-time linear `steps[i].output -> steps[i + 1].input` and `goto(target, { input })` checks, and `InferWorkflowInput` / `InferWorkflowOutput`.
- **Typed `history` ledger:** Added `history.last(step?)` and `history.all(step?)` with `ok`-discriminated entries and automatic last-input replay on bare `goto(stepId)`. See [Steps overview](/docs/steps/).
- **Ambient metadata on `PipeRegister`:** Added optional `meta` and `stepMeta` types flowing through `defineWorkflow`, `defineStep`, `WorkflowInfo`, and `WorkflowGraphNode`.
- **Clean run I/O storage (migration `v3`):** Appended immutable migration `v3` (`003_inputs_outputs_and_outcome`) storing `input`/`output` on `pipes_runs` and separating user-facing `pipes_step_attempts.output` from internal replay outcomes.
- **Active external-key guard & enriched hooks:** Added active-key conflict rejection (`409 external_key_conflict`), exposed `workflowId` and `externalKey` on step/transition/wait hooks, and surfaced clean `input`/`output` across `/v1` HTTP endpoints and `PipeClient.http`.

## v0.2.0 (2026-12-14)

Replaced the initial builder API with declarative workflows, typed dependency injection, and the full runtime, HTTP control plane, and testing stack.

### Features

- **Declarative authoring API:** Replaced the builder API with [`defineContext()`](/docs/context/), [`defineStep()`](/docs/steps/), [`defineWorkflow()`](/docs/workflows/), and typed `PipeClient`.
- **Durable runtime & stores:** Built the OpenWorkflow execution bridge, SQLite and PostgreSQL stores, `PipeServer`, and `PipeClient` (with predicate `waitForRun` support and `timedOutSignal` on step context).
- **Stateless HTTP API & adapters:** Added fail-closed [`PipeApi`](/docs/http-api/) (`/v1` endpoints), remote [`PipeClient.http`](/docs/remote-client/) with transport parity, and [Node, Fastify, Express, and Hono adapters](/docs/adapters/).
- **Testing harness & examples:** Added [`createTestServer()`](/docs/testing/) for deterministic Vitest suites and four runnable example apps.

### Bug Fixes

- Hardened `defineContext()` lifecycle and `[Symbol.asyncDispose]()` cleanup, propagated step-level `signals` schemas, improved workflow type diagnostics, and preserved omitted `startAt` on the HTTP retry endpoint.

## v0.1.0

Initial release of `@we-are-singular/pipes`, an embeddable TypeScript durable workflow orchestrator for Node.js 26+ (ESM).

- **Functional Core:** Pure TypeScript workflow authoring with immutable Immer state patches validated by any Standard Schema v1 library, branded control directives with bounded loops (`maxAttempts`, `maxVisits`, `maxTransitions`), and structured `PipeError` / `NonRetriableError` classification.
- **Durable Runtime & Storage:** `PipeServer` and `PipeClient` over SQLite and PostgreSQL with concurrency locks, race-free buffered `waitFor` signals, `hookable` lifecycle hooks, and `[Symbol.asyncDispose]()` context cleanup.
- **HTTP Control Plane & Testing:** Web Standard `PipeApi` (`/v1` routes), remote HTTP client, Node/Fastify/Express/Hono adapters, and deterministic `createTestServer` harness for Vitest.
