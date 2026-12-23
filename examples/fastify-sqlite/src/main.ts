import { mkdirSync } from "node:fs"
import { dirname } from "node:path"
import { PaymentGateway } from "./adapters/gateway.js"
import { startApp } from "./server.js"

const LOOPBACK_HOSTS = new Set(["127.0.0.1", "localhost", "::1"])

const host = process.env.HOST ?? "127.0.0.1"
const configuredToken = process.env.PIPES_TOKEN?.trim()
if (!configuredToken && !LOOPBACK_HOSTS.has(host.toLowerCase())) {
  console.error(`Set PIPES_TOKEN before listening on non-loopback host "${host}".`)
  process.exit(2)
}
const token = configuredToken || "dev-token"
const sqlitePath = process.env.PIPES_DATABASE ?? ".pipes/claims.db"
if (sqlitePath !== ":memory:") {
  mkdirSync(dirname(sqlitePath), { recursive: true })
}

const expense = await startApp({
  // A file, so claims survive a restart. `":memory:"` would keep them only while the process lives.
  database: { sqlite: sqlitePath },
  token,
  gateway: new PaymentGateway(),
})

await expense.app.listen({ host, port: Number(process.env.PORT ?? 3000) })

const address = expense.app.listeningOrigin
console.info(`Expense claims:       ${address}`)
console.info(`Pipes control plane:  ${address}/pipes/v1  (Authorization: Bearer ${token})`)

// Ctrl-C, or a container being stopped: stop answering, let running steps finish, close the database.
for (const signal of ["SIGINT", "SIGTERM"] as const) {
  process.once(signal, () => {
    expense.close().then(
      () => process.exit(0),
      error => {
        console.error(error)
        process.exit(1)
      }
    )
  })
}
