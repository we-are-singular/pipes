---
title: Changelog
description: Release history for @we-are-singular/pipes.
---

## v0.1.0

Initial release of `@we-are-singular/pipes`, an embeddable TypeScript durable workflow orchestrator for Node.js 26+ (ESM).

- **Functional Core (`@we-are-singular/pipes`):** Pure TypeScript workflow authoring with `createPipes`, `defineWorkflow`, `defineStep`, and `definePipeWorkflowSpec`; immutable Immer state patches validated by any Standard Schema v1 library; branded control directives (`next`, `done`, `goto`, `retry`, `waitFor`, `sleep`) with bounded loops (`maxAttempts`, `maxVisits`, `maxTransitions`); and structured `PipeError` / `NonRetriableError` classification.
- **Durable Runtime & Storage:** `PipeServer` and `PipeClient` (`openPipeClient`) over SQLite and PostgreSQL with namespace-wide `concurrencyKey` locks, race-free buffered `waitFor` signals, `hookable` lifecycle hooks, and per-step `ctx()` dependency injection with `[Symbol.asyncDispose]()` cleanup.
- **Stateless HTTP Control Plane & Adapters:** Fail-closed Web Standard `PipeApi` (`/v1` routes), remote `createHttpPipeClient` with full `PipeClient` parity, and framework adapters for Node.js HTTP (`/http/node`), Fastify v5 (`/http/fastify`), Express (`/http/express`), and Hono (`/http/hono`).
- **Testing Harness (`@we-are-singular/pipes/testing`):** Deterministic `createTestServer` helper for in-process Vitest workflow suites.
