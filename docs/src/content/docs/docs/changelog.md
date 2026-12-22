---
title: Changelog
description: Release history for @we-are-singular/pipes.
---

## v1.0.0 (2026-12-22)

### Features

- **root:** #2 add stop-after bounded execution, status stopped, and migration v6
- **root:** add declarative cron schedules, migration v5, and priority dispatch

### Documentation

- #2 document stop-after, status stopped, workflow:stop hook, and migration v6
- document declarative cron schedules, cookbook recipe, and migration v5
- credit openworkflow across readme and website

## v0.4.0 (2026-12-14)

### Breaking Changes

- **core / runtime:** replace `defineWorkflow.concurrencyKey` and server/API-wide `uniqueExternalKey` (`duplicate_external_key`) with unified per-workflow `key?: ({ input, state }) => string | null` and `overlap?: "reject" | "queue" | "allow"` on `defineWorkflow()` (defaulting to `"reject"` when `key` is set and `"allow"` when omitted).

### Features

- **core:** narrow `signalName` and `signalData` automatically as a discriminated union inside `pipe()` from declared step-level and inline workflow-level `signals` schemas, eliminating manual `as` casts and redundant `Schema.parse()` calls.
- **runtime:** append immutable storage migration `v4` (`004_workflow_unique_key`: `pipes_runs.unique_key` + `pipes_runs_unique_active_key_idx`) so `"reject"`, `"queue"`, and `"allow"` workflows coexist on one `PipeServer` and database; expose `WorkflowOverlap` on `WorkflowGraph` and `WorkflowInfo`.
- **examples:** migrate `fastify-sqlite`, `postgres-workers`, `support-triage-aml`, and `ai-steps` to `key` + `overlap` and automatic `signalData` narrowing.

### Documentation

- document automatic `signalName`/`signalData` narrowing, unified `key` + `overlap`, immutable migration `v4`, and dogfood clarity notes across guides, reference, cookbooks, and `/llms.txt`.

## v0.3.1 (2026-12-14)

### Bug Fixes

- **root:** harden run input types, retry replay, patch guards, and transport parity

### Documentation

- fix v0.3 review inaccuracies and enrich llms.txt onboarding notes

## v0.3.0 (2026-12-14)

### Breaking Changes

- **core:** replace `decide` and directive-returning `run()` handlers with strict `run` (`input -> output`, read-only `state`, optional for pure wait/routing steps) and optional `pipe` (defaults to `next()`, owns all state mutations and routing); waking from `waitFor()` resumes directly into `pipe` with preserved `input` and `output` without re-running `run()`.
- **core:** remove `sleep()` directive (`SleepDirective`), unifying durable zero-slot delays under optional `delayMs` on `next`, `goto`, and `retry`, and adding `fail(message, { code?, patch?, note? })` as a first-class directive.
- **core:** restrict `StatePatch` Immer draft recipes to return `undefined` so structural state-slice steps cannot clobber root workflow state.
- **client / http:** `trigger()` now types and eagerly validates primer `input` from `steps[0].input` (or `steps[startAt].input`) and makes `state` optional when `{}` satisfies `workflow.state`.

### Features

- **core:** add typed step `input`/`output` Standard Schema validation (`step_input_missing`, `step_input_invalid`, `step_output_invalid`), structural state-slice composition (`TStateOut extends TStepState`), compile-time linear `steps[i].output -> steps[i + 1].input` and `goto(target, { input })` verification, and `InferWorkflowInput` / `InferWorkflowOutput`.
- **core:** add minimal 2-method typed `history` ledger (`history.last(step?)` and `history.all(step?)`) with `ok`-discriminated entries and automatic `goto()` last-input replay.
- **core:** add optional `meta` and `stepMeta` ambient typing on `PipeRegister` flowing through `defineWorkflow`, `defineStep`, `WorkflowInfo`, and `WorkflowGraphNode`.
- **runtime:** append immutable storage migration `v3` (`003_inputs_outputs_and_outcome`) adding `input` and `output` on `pipes_runs` and separating clean UI-facing `pipes_step_attempts.output` from internal crash-adoption `outcome`.
- **runtime:** add `uniqueExternalKey: "active"` partial unique index rejecting overlapping active runs with `409 external_key_conflict` while permitting re-triggers after terminal states.
- **runtime:** enrich `StepEvent`, `TransitionEvent`, `WaitParkedEvent`, `WaitResolvedEvent`, and `WaitTimeoutEvent` hooks with `workflowId` and `externalKey`, and expose clean `input` and `output` across `/v1` HTTP endpoints and `PipeClient.http`.
- **examples:** migrate `fastify-sqlite`, `postgres-workers`, `support-triage-aml`, and `ai-steps` to the v0.3 `run` + `pipe` API.

### Documentation

- rewrite all guides, reference pages, cookbooks, `/v1` HTTP endpoint examples, Astro architecture diagrams, `README.md`, and `/llms.txt` for v0.3.
- redesign homepage hero spotlight (`Context · Step · Workflow · Run`) and add `1280x640` OG social preview.

## v0.2.0 (2026-12-14)

### Features

- **root:** replace builder api with declarative workflows, context, and typed client
- **client:** add predicate waits to client and testing harness
- **core:** expose timed-out signal name on step context
- **examples:** add runnable example apps and update readme
- **client:** add remote http pipe client and transport parity suite
- **http:** add stateless control plane api, auth, and framework adapters
- **testing:** add deterministic test server harness
- **runtime:** implement durable openworkflow engine, stores, server, and client
- **core:** extend directives, state validation, reducer, and step runner
- **core:** implement functional core workflow engine

### Bug Fixes

- **root:** propagate step signals, allow disposable context returns, and export option helpers
- **root:** harden context lifecycle and improve workflow type diagnostics
- **http:** preserve omitted startat on retry endpoint

### Documentation

- fix blind-evaluation doc bugs, timeout recipes, and client option examples
- address code review findings across readme, examples, and docs
- rewrite guides, reference, and readme for declarative v2 api
- update custom domain to pipes.wearesingular.com
- replace raw typescript dumps in api reference with examples
- reorganize into three areas with single-topic pages
- configure custom domain and add changelog page
- fix node 26 quick start and update wait and signal guides
- add astro starlight documentation site
- add pipes logo to readme
- add repository onboarding and agent guidelines

## v0.1.0

Initial release of `@we-are-singular/pipes`, an embeddable TypeScript durable workflow orchestrator for Node.js 26+ (ESM).

- **Functional Core (`@we-are-singular/pipes`):** Pure TypeScript workflow authoring with `createPipes`, `defineWorkflow`, `defineStep`, and `definePipeWorkflowSpec`; immutable Immer state patches validated by any Standard Schema v1 library; branded control directives (`next`, `done`, `goto`, `retry`, `waitFor`, `sleep`) with bounded loops (`maxAttempts`, `maxVisits`, `maxTransitions`); and structured `PipeError` / `NonRetriableError` classification.
- **Durable Runtime & Storage:** `PipeServer` and `PipeClient` (`openPipeClient`) over SQLite and PostgreSQL with namespace-wide `concurrencyKey` locks, race-free buffered `waitFor` signals, `hookable` lifecycle hooks, and per-step `ctx()` dependency injection with `[Symbol.asyncDispose]()` cleanup.
- **Stateless HTTP Control Plane & Adapters:** Fail-closed Web Standard `PipeApi` (`/v1` routes), remote `createHttpPipeClient` with full `PipeClient` parity, and framework adapters for Node.js HTTP (`/http/node`), Fastify v5 (`/http/fastify`), Express (`/http/express`), and Hono (`/http/hono`).
- **Testing Harness (`@we-are-singular/pipes/testing`):** Deterministic `createTestServer` helper for in-process Vitest workflow suites.
