import { afterEach, describe, expect, it } from "vitest"
import { openPipeClient, PipeServer, type OwnedPipeClient } from "../../../src/index.js"
import { tempSqliteFile } from "../runtime/helpers.js"
import { apiSpecs, workerWorkflows } from "../http/helpers.js"
import { defineClientParitySuite, type ClientHarness } from "./parity.js"

const running: { readonly stop: () => Promise<unknown> }[] = []

afterEach(async () => {
  await Promise.all(running.splice(0).map(resource => resource.stop()))
})

const harness: ClientHarness = {
  name: "in-process",
  async open(workflows) {
    const server = new PipeServer<any>({ workflows, logger: { level: "silent" } })
    await server.start()
    running.push(server)
    return server.client
  },
  async close() {
    await Promise.all(running.splice(0).map(resource => resource.stop()))
  },
}

defineClientParitySuite(harness)

describe("in-process: openPipeClient", () => {
  let client: OwnedPipeClient | null = null

  afterEach(async () => {
    await client?.close()
    client = null
    await Promise.all(running.splice(0).map(resource => resource.stop()))
  })

  it("reaches a database on its own and lets a separate worker execute what it triggers", async () => {
    const database = tempSqliteFile()
    const worker = new PipeServer<any>({
      workflows: workerWorkflows(),
      database: { sqlite: database },
      logger: { level: "silent" },
    })
    await worker.start()
    running.push(worker)

    // Only the pure specs: this process creates and reads runs, and never executes a step.
    client = await openPipeClient({
      workflows: apiSpecs(),
      database: { sqlite: database },
      logger: { level: "silent" },
    })
    await client.ping()
    const { run } = await client.trigger("tally", { state: { n: 3 } })

    expect(run.status).toBe("pending")
    expect((await worker.client.waitForRun(run.id)).state).toEqual({ n: 6 })
    expect((await client.getRun(run.id)).status).toBe("completed")
  })

  it("refuses a database configuration it cannot use before opening anything", async () => {
    const failure = await openPipeClient({ workflows: apiSpecs(), database: "nonsense://db" }).catch(
      (error: unknown) => error
    )

    expect(failure).toMatchObject({ name: "PipeError", code: "invalid_config" })
  })
})
