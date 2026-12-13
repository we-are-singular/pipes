# Fastify + SQLite in one process

An expense-claim service where the app, the worker, and the Pipes HTTP control plane are one Fastify
process, and runs live in a SQLite file. It is the smallest deployment there is: one process, one file.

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

| File                      | Shows                                                                                                                                                                                                                    |
| ------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `src/workflows/spec.ts`   | The claim's state, the workflow's four steps by name, the `manager_decision` signal schema, and what `ctx` is. No step code.                                                                                             |
| `src/workflows/steps.ts`  | A `decide` that picks the next step; an approval that waits for a person; a `retry` bounded by `maxAttempts`, then `onExhausted: { waitFor }`; a `NonRetriableError`; `concurrencyKey`, one claim per employee at a time |
| `src/adapters/gateway.ts` | An in-memory payment provider with the shape of a real SDK. The only stand-in here.                                                                                                                                      |
| `src/server.ts`           | A `ctx()` factory that opens a payment session per step attempt and `[Symbol.asyncDispose]`s it; your routes calling `server.client` in process; `pipesFastifyPlugin` serving the control plane at `/pipes`              |
| `src/main.ts`             | Reads the environment, starts, and stops on `SIGINT`/`SIGTERM`.                                                                                                                                                          |
| `src/smoke.ts`            | The automated walk-through.                                                                                                                                                                                              |

The three routes of the app are a thin translation between the claim's vocabulary and `PipeClient`
calls. Everything they can do is also on `/pipes/v1`, so a frontend, a cron job, or another service can
trigger, signal, cancel, and retry claims remotely with `createHttpPipeClient`.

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

| Variable         | Default             |                                              |
| ---------------- | ------------------- | -------------------------------------------- |
| `PIPES_DATABASE` | `.pipes/claims.db`  | Any SQLite path. `":memory:"` keeps nothing. |
| `PIPES_TOKEN`    | `dev-token`         | Bearer token for `/pipes/v1`.                |
| `PORT`, `HOST`   | `3000`, `127.0.0.1` | Where Fastify listens.                       |

Stop it with Ctrl-C. Steps in flight finish first, then the database closes.

## Check it

`npm run smoke` boots the app on a free port over a throwaway database and walks ten claims through
it over HTTP: approvals, a decision that arrives before the run has parked, retried and declined
payments, a canceled claim picked back up, two claims of one employee taking turns. It needs nothing but
Node. `npm run check` only type-checks.

## With a real provider

The steps do not change. `src/adapters/gateway.ts` is where a payment provider's SDK goes: a session per step
attempt, transient failures, and declines are what the steps expect of it.
