import { afterEach, describe, expect, it } from "vitest"
import { PipeClient, type OwnedPipeClient, type PipeServer } from "../../../src/index.js"
import { apiSpecs, workerWorkflows } from "../http/helpers.js"
import { startPipeServer, tempSqliteFile } from "../runtime/helpers.js"
import { defineClientParitySuite, type ClientHarness } from "./parity.js"

let parityServer: PipeServer<any, any> | null = null

const harness: ClientHarness = {
  name: "in-process",
  async open(workflows) {
    parityServer = await startPipeServer({ workflows })
    return parityServer.client
  },
  async close() {
    await parityServer?.stop()
    parityServer = null
  },
}

defineClientParitySuite(harness)

describe("in-process: PipeClient.open", () => {
  let client: OwnedPipeClient | null = null
  let worker: PipeServer<any, any> | null = null

  afterEach(async () => {
    await client?.close()
    client = null
    await worker?.stop()
    worker = null
  })

  it("reaches a database on its own and lets a separate worker execute what it triggers", async () => {
    const database = tempSqliteFile()
    worker = await startPipeServer({
      workflows: workerWorkflows(),
      database: { sqlite: database },
    })

    // Only the pure specs: this process creates and reads runs, and never executes a step.
    client = await PipeClient.open({
      workflows: apiSpecs(),
      database: { sqlite: database },
      logger: { level: "silent" },
    })
    await client.ping()
    const { run } = await client.trigger("tally", { state: { n: 3 } })

    expect(run.status).toBe("pending")
    expect((await worker.client.waitForRun(run.id, { pollIntervalMs: 10 })).state).toEqual({ n: 6 })
    expect((await client.getRun(run.id)).status).toBe("completed")
  })

  it("refuses a database configuration it cannot use before opening anything", async () => {
    const failure = await PipeClient.open({ workflows: apiSpecs(), database: "nonsense://db" }).catch(
      (error: unknown) => error
    )

    expect(failure).toMatchObject({ name: "PipeError", code: "invalid_config" })
  })
})
