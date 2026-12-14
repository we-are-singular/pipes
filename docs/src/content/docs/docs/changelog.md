---
title: Changelog
description: Release history for @we-are-singular/pipes.
---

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
