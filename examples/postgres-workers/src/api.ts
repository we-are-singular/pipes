import { PipeApi, type DatabaseConfig } from "@we-are-singular/pipes"
import { publish } from "./workflows/spec.js"

// The control plane on its own: a process that triggers, signals, cancels, and retries, and executes
// nothing. Scale it with your traffic, apart from the workers.
//   DATABASE_URL=... PIPES_TOKEN=... node dist/api.js

const url = process.env.DATABASE_URL
if (!url) {
  console.error("Set DATABASE_URL to a PostgreSQL connection string.")
  process.exit(2)
}

const LOOPBACK_HOSTS = new Set(["127.0.0.1", "localhost", "::1"])

const host = process.env.HOST ?? "127.0.0.1"
const configuredToken = process.env.PIPES_TOKEN?.trim()
if (!configuredToken && !LOOPBACK_HOSTS.has(host.toLowerCase())) {
  console.error(`Set PIPES_TOKEN before listening on non-loopback host "${host}".`)
  process.exit(2)
}
const token = configuredToken || "dev-token"
const quiet = process.env.PIPE_QUIET === "1"
const database: DatabaseConfig = {
  postgresUrl: url,
  schema: process.env.PIPES_SCHEMA,
  namespace: process.env.PIPES_NAMESPACE,
}

// `publish` is the workflow's contract and no more: this process never loads `src/workflows/steps.ts`, so no build
// command, no SDK a step needs, and no worker loop ever reach it. It opens its own connection, and
// serves every route under `/v1` behind the bearer token.
const api = await PipeApi.open({
  workflows: [publish],
  database,
  auth: { type: "bearer", token },
  ...(quiet ? { logger: { level: "silent" as const } } : {}),
})
await api.listen({ host, port: Number(process.env.PORT ?? 3000) })

const address = api.address
if (address) {
  if (quiet) console.log(JSON.stringify({ event: "listening", url: address.url }))
  else console.info(`Pipes control plane: ${address.url}  (Authorization: Bearer ${token})`)
}

for (const signal of ["SIGINT", "SIGTERM"] as const) {
  process.once(signal, () => {
    api.close().then(
      () => process.exit(0),
      error => {
        console.error(error)
        process.exit(1)
      }
    )
  })
}
