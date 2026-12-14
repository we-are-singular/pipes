# Workers and an API as separate processes on PostgreSQL

A site-publishing pipeline deployed across separate processes: `PipeServer` workers that execute steps, a standalone `PipeApi` that only handles control-plane requests, and a shared PostgreSQL database. Scale either side independently with load.

```text
  your deploys, a cron job, a browser ──▶ PipeApi ──┐        one PostgreSQL database
                                                 │       ┌───────────────────────────┐
  `PipeClient.http<WorkerServer>` ──────────────▶│ ─────▶│  engine queue, pipes_*     │
                                                 │       │  active key guard per site │
                                     worker a ◀──┼──────▶│                           │
                                     worker b ◀──┘       └───────────────────────────┘
                                       ▲                              │
                                       └──── cancels over LISTEN/NOTIFY ┘
```

## What it shows

| File                       | Shows                                                                                                                                                                                                                                                                                                                                                                                                           |
| -------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `src/workflows/publish.ts` | Declarative `defineWorkflow({ id: "site-publish", ... })` with typed `input`/`output` handoffs, `run` + `pipe` (including a `pipe`-only `check` gate with narrowed `signalData`), declarative `key: ({ input }) => \`deploy:\${input.site}\``(default`overlap: "reject"`), `signals: { released: Release }`, `waitFor("released")`, durable `delayMs`on`next()`, and `AbortSignal`forwarding through`ctx.build` |
| `src/api.ts`               | `PipeApi.open({ workflows: [publishWorkflow], ... })`: opens its own PostgreSQL connection behind bearer auth without starting a worker                                                                                                                                                                                                                                                                         |
| `src/worker.ts`            | `defineContext` + `PipeRegister`, one `PipeServer` per worker process, enriched `workflowId`/`externalKey` hooks, and `handleSignals: true`, exporting `export type WorkerServer = typeof server`                                                                                                                                                                                                               |
| `src/smoke.ts`             | Multi-process integration harness driving the API via `PipeClient.http<WorkerServer>({ baseUrl, token })` (`import type` erased at runtime), verifying workflow `key` + default `overlap: "reject"`, `delayMs`, enriched hooks, and UI-ready run/step payloads                                                                                                                                                  |

The per-site `key` derives `externalKey` (`deploy:<site>`) from validated `input` and defaults to `overlap: "reject"`, rejecting overlapping active deploys for the same site across every worker node in the cluster with `409 external_key_conflict` while permitting a new deploy once the prior run finishes.

## Run it

```sh
docker compose -f ../../ops/docker-compose.yml up -d --wait
export DATABASE_URL=postgresql://postgres:postgres@127.0.0.1:55432/postgres
npm install && npm run build

npm run api                 # terminal 1: http://127.0.0.1:3000/v1, token "dev-token"
npm run worker              # terminal 2
PIPE_NODE=b npm run worker  # terminal 3
```

Then:

```sh
# Held for review, so the run parks instead of publishing. `externalKey` is derived as `deploy:acme.test`.
curl -s -X POST localhost:3000/v1/workflows/site-publish/runs \
  -H 'authorization: Bearer dev-token' -H 'content-type: application/json' \
  -d '{"input":{"site":"acme.test","commit":"a1b2c3","needsReview":true},"state":{"site":"acme.test"}}'

# Find its id in the runs list, release it, and watch which node publishes it.
curl -s 'localhost:3000/v1/runs?limit=1' -H 'authorization: Bearer dev-token'
curl -s -X POST localhost:3000/v1/runs/<runId>/signal \
  -H 'authorization: Bearer dev-token' -H 'content-type: application/json' \
  -d '{"signal":"released","data":{"by":"release-bot"}}'
```

| Variable                          | Default            | Description                                               |
| --------------------------------- | ------------------ | --------------------------------------------------------- |
| `DATABASE_URL`                    | required           | A PostgreSQL connection string.                           |
| `PIPE_NODE`                       | `node-<pid>`       | The node's name, recorded in run state.                   |
| `PIPES_SCHEMA`, `PIPES_NAMESPACE` | `pipes`, `default` | Where in the database runs live.                          |
| `PIPES_TOKEN`                     | `dev-token`        | Bearer token for the API.                                 |
| `PIPE_CONCURRENCY`, `PIPE_QUIET`  | `2`, off           | Runs at once per worker; `1` for one JSON line per event. |

Behind a transaction pooler there is no `LISTEN`: set `listen: false` in the database config of both processes, and cancels still arrive by polling.

## Check it

`npm run smoke` starts the deployment as child processes and verifies multi-node behavior: twelve distinct sites built once each in parallel across two nodes with clean `PipeRun.input`/`output` and `StepAttemptRecord.input`/`output`, enriched `workflowId`/`externalKey` hooks, workflow `key` + default `overlap: "reject"` blocking overlapping active deploys for the same site before permitting a fresh run once terminal, durable `delayMs` holds, a cancel from the API stopping a build on another node immediately, and a worker killed mid-build whose run the surviving worker finishes. It needs `DATABASE_URL` or `TEST_DATABASE_URL`, and skips when neither is set.
