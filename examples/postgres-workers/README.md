# Workers and an API as separate processes on PostgreSQL

A site-publishing pipeline deployed the way it would be for real: workers that execute, an API that
only takes orders, and a PostgreSQL database they share. Start as many of either as the load needs.

```text
  your deploys, a cron job, a browser ──▶ PipeApi ──┐        one PostgreSQL database
                                                 │       ┌───────────────────────────┐
  `createHttpPipeClient` ───────────────────────▶│ ─────▶│  engine queue, pipes_*     │
                                                 │       │  entity locks per site    │
                                     worker a ◀──┼──────▶│                           │
                                     worker b ◀──┘       └───────────────────────────┘
                                       ▲                              │
                                       └──── cancels over LISTEN/NOTIFY ┘
```

## What it shows

| In `src/workflows/spec.ts`                                    | In `src/api.ts`                                                  |
| ------------------------------------------------------------- | ---------------------------------------------------------------- |
| The workflow's contract (state, steps, signals), no step code | `PipeApi.open(...)`: a connection of its own, no worker          |
| `concurrencyKey`: a lock per site, kept in the database       | Imports `workflows/spec.ts` only, so no build command ever loads |
|                                                               | Behind a bearer token                                            |

| In `src/worker.ts`                                       | In `src/workflows/steps.ts`                                     |
| -------------------------------------------------------- | --------------------------------------------------------------- |
| One `PipeServer` per process                             | A step that passes the step's `signal` down to the work         |
| `ctx()` built once per attempt, carrying the node's name | `waitFor("released")`: parked on no node until the API delivers |
| `handleSignals`: Ctrl-C or `SIGTERM` stops it cleanly    | `sleep`: parked for a while, holding no worker slot             |

The lock is why two runs for one site never build at the same time, whichever nodes they land on.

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
# Held for review, so the run parks instead of publishing.
curl -s -X POST localhost:3000/v1/workflows/site-publish/runs \
  -H 'authorization: Bearer dev-token' -H 'content-type: application/json' \
  -d '{"state":{"site":"acme.test","commit":"a1b2c3","needsReview":true}}'

# Find its id in the runs list, release it, and watch which node publishes it.
curl -s 'localhost:3000/v1/runs?limit=1' -H 'authorization: Bearer dev-token'
curl -s -X POST localhost:3000/v1/runs/<runId>/signal \
  -H 'authorization: Bearer dev-token' -H 'content-type: application/json' \
  -d '{"signal":"released","data":{"by":"release-bot"}}'
```

| Variable                          | Default            |                                                           |
| --------------------------------- | ------------------ | --------------------------------------------------------- |
| `DATABASE_URL`                    | required           | A PostgreSQL connection string.                           |
| `PIPE_NODE`                       | `node-<pid>`       | The node's name, kept in the state.                       |
| `PIPES_SCHEMA`, `PIPES_NAMESPACE` | `pipes`, `default` | Where in the database runs live.                          |
| `PIPES_TOKEN`                     | `dev-token`        | Bearer token for the API.                                 |
| `PIPE_CONCURRENCY`, `PIPE_QUIET`  | `2`, off           | Runs at once per worker; `1` for one JSON line per event. |

Behind a transaction pooler there is no `LISTEN`: set `listen: false` in the database config of both
processes, and cancels still arrive by polling.

## Check it

`npm run smoke` starts the whole deployment as child processes and checks what only separate processes
can show: twelve runs each built exactly once by two nodes, runs of one site taking turns across them,
a cancel from the API stopping a build on the other node at once, and a worker killed mid-build whose
run the survivor finishes. It needs `DATABASE_URL` or `TEST_DATABASE_URL`, and skips when neither is set.
