# Fastify + SQLite in one process

An expense-claim service where the app, the worker, and the Pipes HTTP control plane run in one Fastify process and store runs in a SQLite file. It is the smallest deployment topology: one process, one file.

```text
                     ┌──────────────── one Node process ────────────────┐
 `POST /claims` ───▶ │ Fastify                                          │
                     │   ├─ /claims, /claims/:id/decisions  your routes │──┐
 `POST /pipes/v1/*` ▶│   └─ /pipes/v1/*  the Pipes control plane         │  │ `server.client`
 (bearer token)      │                    PipeServer (worker)            │◀─┘
                     └──────────────────────────┬───────────────────────┘
                                                ▼ `claims.db` (SQLite, WAL)
```

## What it shows

| File                      | Shows                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| ------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `src/workflows/claim.ts`  | A single-file `defineWorkflow({ steps: ({ step }) => [...], key: ({ input }) => input.id })` separating primer `input` (`ClaimSubmission`) from `Claim` state, with typed `A.output -> B.input` handoffs, `run` + `pipe` (`waitFor` resuming directly into `pipe` with narrowed `signalData`, `fail` with atomic state patches, bounded `retry` with `delayMs` + `onExhausted: { waitFor }`), and declarative `key` + default `overlap: "reject"` per claim |
| `src/adapters/gateway.ts` | An in-memory payment provider with the shape of a real SDK                                                                                                                                                                                                                                                                                                                                                                                                  |
| `src/server.ts`           | `defineContext` + `PipeRegister` opening a per-attempt payment session and disposing it via `[Symbol.asyncDispose]`; domain routes calling typed `server.client` in process; `pipesFastifyPlugin` serving `/pipes`                                                                                                                                                                                                                                          |
| `src/main.ts`             | Reads the environment, starts Fastify and `PipeServer`, and shuts down cleanly on `SIGINT`/`SIGTERM`                                                                                                                                                                                                                                                                                                                                                        |
| `src/smoke.ts`            | Automated end-to-end verification using `PipeClient.http<typeof expense.server>({ baseUrl, token })`                                                                                                                                                                                                                                                                                                                                                        |

The three application routes translate between the claim domain and typed `PipeClient` calls. Everything they do is also exposed on `/pipes/v1`, so a frontend, a cron job, or another service can trigger, signal, cancel, and retry claims remotely with `PipeClient.http<typeof expense.server>(...)`.

## Run it

```sh
npm install
npm run build
npm start            # http://127.0.0.1:3000, token "dev-token"
```

Then, from another terminal:

```sh
# Over the limit, so it waits for a manager.
curl -s -X POST localhost:3000/claims -H 'content-type: application/json' \
  -d '{"id":"c-1","employeeId":"e-7","employeeEmail":"e-7@example.test","amountCents":25000,"purpose":"Team lunch"}'

# Who decides is up to you: the app's route...
curl -s -X POST localhost:3000/claims/c-1/decisions -H 'content-type: application/json' \
  -d '{"approved":true,"by":"ada"}'

# ...or the control plane, from anywhere.
curl -s 'localhost:3000/pipes/v1/runs?externalKey=c-1' -H 'authorization: Bearer dev-token'
```

| Variable         | Default             | Description                                  |
| ---------------- | ------------------- | -------------------------------------------- |
| `PIPES_DATABASE` | `.pipes/claims.db`  | Any SQLite path. `":memory:"` keeps nothing. |
| `PIPES_TOKEN`    | `dev-token`         | Bearer token for `/pipes/v1`.                |
| `PORT`, `HOST`   | `3000`, `127.0.0.1` | Where Fastify listens.                       |

Stop it with Ctrl-C. Steps in flight finish first, then the database closes.

## Check it

`npm run smoke` boots the app on a free port over a throwaway database and walks nine claims through it over HTTP: approvals (verifying `approve.run()` runs once and `PipeRun.input`/`output` plus `StepAttemptRecord.input`/`output` stay clean), a payroll policy violation failing atomically via `fail()`, a decision arriving before the run has parked, retried and declined payments, a canceled claim picked back up, and declarative `key` + `overlap: "reject"` blocking overlapping active claims before allowing a fresh run once terminal. It needs nothing but Node. `npm run check` only type-checks.

## With a real provider

The steps do not change. `src/adapters/gateway.ts` is where a payment provider SDK goes: a session per step attempt, transient failures, and declines are what the steps expect of it.
