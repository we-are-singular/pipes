import { randomUUID } from "node:crypto"
import postgres from "postgres"
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest"
import { z } from "zod"
import {
  defineStep,
  defineWorkflow,
  PipeClient,
  PipeServer,
  type DatabaseConfig,
  type PipeServerOptions,
} from "../../../src/index.js"
import { rejectOnAbort, waitForStatus } from "../runtime/helpers.js"

const url = process.env.TEST_DATABASE_URL
if (!url && process.env.CI) {
  throw new Error("TEST_DATABASE_URL must be set in CI so PostgreSQL integration suites are never silently skipped.")
}
/** Safe inside the suite: it is skipped entirely when the variable is unset. */
const databaseUrl = () => url as string
// Skipped cleanly when unset locally; CI fails loudly above.
const describePostgres = url ? describe : describe.skip

vi.setConfig({ testTimeout: 60_000 })

/** The bound the specification sets for a cancel to reach the node executing the run. */
const CANCEL_BUDGET_MS = 1_000
/**
 * Tighter, for a cancel that travels on the control bus. Left to the engine's own cancel notice, a step
 * is stopped on the worker's next poll, which is up to a second away; only the bus meets this bound.
 */
const BUS_CANCEL_BUDGET_MS = 500

/** Resolve once `ready` holds, or when `budgetMs` runs out, whichever comes first. */
async function until(ready: () => boolean, budgetMs: number): Promise<void> {
  for (const deadline = Date.now() + budgetMs; !ready() && Date.now() < deadline;) {
    await new Promise(resolve => setTimeout(resolve, 5))
  }
}

/** Deferred promise created before triggering a run so fast worker claims never miss the resolver. */
function deferred(): { readonly promise: Promise<void>; readonly resolve: () => void } {
  let resolve!: () => void
  const promise = new Promise<void>(r => {
    resolve = r
  })
  return { promise, resolve }
}

const JobState = z.object({ i: z.number().optional() })

describePostgres("PostgreSQL multi-node", () => {
  let admin: postgres.Sql<{}>
  const schemas: string[] = []
  const servers: PipeServer<any>[] = []

  beforeAll(async () => {
    admin = postgres(databaseUrl(), { max: 1, onnotice: () => {} })
  })

  afterEach(async () => {
    await Promise.all(servers.splice(0).map(server => server.stop()))
    for (const schema of schemas.splice(0)) {
      await admin`DROP SCHEMA IF EXISTS ${admin.identifier(schema)} CASCADE`
    }
  })

  afterAll(async () => {
    await admin.end()
  })

  /** A database of its own, in a fresh schema, so tests never observe each other's tables. */
  const database = (name: string, options: { readonly listen?: boolean } = {}): DatabaseConfig => {
    const schema = `pipes_multi_${name}_${randomUUID().replaceAll("-", "").slice(0, 8)}`
    schemas.push(schema)
    return { postgresUrl: databaseUrl(), schema, listen: options.listen }
  }

  const start = async (
    config: DatabaseConfig,
    options: Omit<PipeServerOptions<any>, "database">
  ): Promise<PipeServer<any>> => {
    const server = new PipeServer<any>({ ...options, database: config, logger: { level: "silent" } })
    await server.start()
    servers.push(server)
    return server
  }

  it("boots several nodes at once on one fresh schema without migration errors", async () => {
    const workflows = [
      defineWorkflow({
        id: "boot",
        state: JobState,
        steps: ({ step }) => [step("only", { run: () => {} })],
      }),
    ]
    const shared = database("boot")

    const nodes = await Promise.all(
      Array.from({ length: 4 }, () => start(shared, { workflows, worker: { concurrency: 1 } }))
    )

    expect(nodes).toHaveLength(4)
    expect(nodes.every(node => node.isRunning)).toBe(true)
    // Every node sees the same database: a run triggered through one is readable through the others.
    const { run } = await nodes[0]!.client.trigger("boot", { state: {} })
    await nodes[0]!.client.waitForRun(run.id)
    expect(await nodes[3]!.client.getRun(run.id)).toMatchObject({ status: "completed" })
  })

  it("hands every run to exactly one node", async () => {
    const executions: string[] = []
    const step = defineStep<z.infer<typeof JobState>, { readonly node: string }>()
    const workflows = [
      defineWorkflow({
        id: "job",
        state: JobState,
        steps: [
          step({
            id: "work",
            run: async ({ ctx, externalKey }) => {
              executions.push(`${ctx.node}:${externalKey}`)
              // Long enough for both nodes to be claiming at the same time.
              await new Promise(resolve => setTimeout(resolve, 60))
            },
          }),
        ],
      }),
    ]
    const shared = database("claim")
    await start(shared, { workflows, ctx: () => ({ node: "a" }), worker: { concurrency: 3 } })
    await start(shared, { workflows, ctx: () => ({ node: "b" }), worker: { concurrency: 3 } })
    const { client } = servers[0]!

    const triggered = await Promise.all(
      Array.from({ length: 10 }, (_, i) => client.trigger("job", { state: {}, externalKey: `job-${i}` }))
    )
    await Promise.all(triggered.map(({ run }) => client.waitForRun(run.id)))

    // Ten runs, ten executions: no run was executed twice and none was skipped.
    expect(executions).toHaveLength(10)
    expect(new Set(executions.map(execution => execution.split(":")[1])).size).toBe(10)
  })

  it("stops a run executing on another node within a second of being canceled", async () => {
    const started = deferred()
    let abortedAt = 0
    const step = defineStep<z.infer<typeof JobState>, { readonly node: string }>()
    const workflows = [
      defineWorkflow({
        id: "endless",
        state: JobState,
        steps: [
          step({
            id: "work",
            run: async ({ signal }) => {
              started.resolve()
              try {
                await rejectOnAbort(signal)
              } finally {
                // The abort rejects the step, so this is the only place its moment can be recorded.
                abortedAt = Date.now()
              }
            },
          }),
        ],
      }),
    ]
    const shared = database("cancel")
    // The run has to end up on `b`: it is the only node when the run is triggered.
    const b = await start(shared, { workflows, ctx: () => ({ node: "b" }), worker: { concurrency: 1 } })
    const { run } = await b.client.trigger("endless", { state: {} })
    await started.promise
    const a = await start(shared, { workflows, ctx: () => ({ node: "a" }), worker: { concurrency: 1 } })

    const canceledAt = Date.now()
    await a.client.cancel(run.id)
    await until(() => abortedAt > 0, 5_000)

    // The cancel travelled over `LISTEN`/`NOTIFY`; the fallback poll would have taken 15 seconds.
    expect(abortedAt).toBeGreaterThan(0)
    expect(abortedAt - canceledAt).toBeLessThan(CANCEL_BUDGET_MS)
    expect((await a.client.getRun(run.id)).status).toBe("canceled")
    expect((await b.client.getRun(run.id)).status).toBe("canceled")
  })

  it("stops a run just as fast when the cancel comes from a process that has no worker", async () => {
    const started = deferred()
    let abortedAt = 0
    const step = defineStep<z.infer<typeof JobState>, { readonly node: string }>()
    const wf = defineWorkflow({
      id: "endless",
      state: JobState,
      steps: [
        step({
          id: "work",
          run: async ({ signal }) => {
            started.resolve()
            try {
              await rejectOnAbort(signal)
            } finally {
              abortedAt = Date.now()
            }
          },
        }),
      ],
    })
    const workflows = [wf]
    const shared = database("api")
    const worker = await start(shared, { workflows, ctx: () => ({ node: "worker" }), worker: { concurrency: 1 } })
    const { run } = await worker.client.trigger("endless", { state: {} })
    await started.promise
    // What a standalone `PipeApi` runs on: a client with a connection of its own and nothing executing.
    const api = await PipeClient.open({ workflows: [wf], database: shared, logger: { level: "silent" } })

    try {
      const canceledAt = Date.now()
      await api.cancel(run.id)
      await until(() => abortedAt > 0, 5_000)

      expect(abortedAt).toBeGreaterThan(0)
      expect(abortedAt - canceledAt).toBeLessThan(BUS_CANCEL_BUDGET_MS)
      expect((await worker.client.getRun(run.id)).status).toBe("canceled")
    } finally {
      await api.close()
    }
  })

  it("delivers a signal sent from one node to a run parked on another and resumes pipe-only without re-running run()", async () => {
    let runCalls = 0
    let pipeCalls = 0
    const step = defineStep<z.infer<typeof JobState>, { readonly node: string }>()
    const workflows = [
      defineWorkflow({
        id: "gated",
        state: JobState,
        steps: [
          step({
            id: "gate",
            output: z.object({ preparedBy: z.string() }),
            run: ({ ctx }) => {
              runCalls += 1
              return { preparedBy: ctx.node }
            },
            pipe: ({ waitFor, signalName, signalData, ctx, done }) => {
              pipeCalls += 1
              return signalName === undefined
                ? waitFor("go")
                : done({ i: (signalData as { i: number }).i + (ctx.node === "b" ? 100 : 0) })
            },
          }),
        ],
      }),
    ]
    const shared = database("signal")
    const b = await start(shared, { workflows, ctx: () => ({ node: "b" }), worker: { concurrency: 1 } })
    const { run } = await b.client.trigger("gated", { state: {} })
    await waitForStatus(b.client, run.id, candidate => candidate.status === "waiting")
    expect(runCalls).toBe(1)
    expect(pipeCalls).toBe(1)
    const a = await start(shared, { workflows, ctx: () => ({ node: "a" }), worker: { concurrency: 1 } })

    const receipt = await a.client.signal(run.id, "go", { i: 41 })

    expect(receipt.delivered).toBe(true)
    // The step saw the payload, whichever node picks the woken run up: a woken run goes back in the queue,
    // so it may well be `a`, the node the signal came from. Only `b` adds its mark of 100.
    // `run()` never executes a second time on wakeup, and its saved output `{ preparedBy: "b" }` is preserved.
    const finished = await a.client.waitForRun(run.id)
    expect(finished.status).toBe("completed")
    expect(finished.output).toEqual({ preparedBy: "b" })
    expect([41, 141]).toContain(finished.state.i)
    expect(runCalls).toBe(1)
    expect(pipeCalls).toBe(2)
  })

  it("never runs two steps of one entity at the same time, across nodes", async () => {
    const SiteState = z.object({ site: z.string() })
    const inFlight = new Map<string, number>()
    const executions: string[] = []
    let peak = 0
    const step = defineStep<z.infer<typeof SiteState>, { readonly node: string }>()
    const workflows = [
      defineWorkflow({
        id: "site-job",
        state: SiteState,
        concurrencyKey: state => state.site,
        steps: [
          step({
            id: "work",
            run: async ({ state, ctx }) => {
              const running = (inFlight.get(state.site) ?? 0) + 1
              inFlight.set(state.site, running)
              peak = Math.max(peak, running)
              executions.push(ctx.node)
              await new Promise(resolve => setTimeout(resolve, 120))
              inFlight.set(state.site, running - 1)
            },
          }),
        ],
      }),
    ]
    const shared = database("lock")
    await start(shared, { workflows, ctx: () => ({ node: "a" }), worker: { concurrency: 4 } })
    await start(shared, { workflows, ctx: () => ({ node: "b" }), worker: { concurrency: 4 } })
    const { client } = servers[0]!

    const triggered = await Promise.all(
      Array.from({ length: 6 }, () => client.trigger("site-job", { state: { site: "x" } }))
    )
    await Promise.all(triggered.map(({ run }) => client.waitForRun(run.id)))

    expect(executions).toHaveLength(6)
    expect(peak).toBe(1)
  })

  it("still stops a run on another node when LISTEN/NOTIFY is turned off, by polling", async () => {
    const started = deferred()
    let abortedAt = 0
    const workflows = [
      defineWorkflow({
        id: "endless",
        state: JobState,
        steps: ({ step }) => [
          step("work", {
            run: async ({ signal }) => {
              started.resolve()
              try {
                await rejectOnAbort(signal)
              } finally {
                // The abort rejects the step, so this is the only place its moment can be recorded.
                abortedAt = Date.now()
              }
            },
          }),
        ],
      }),
    ]
    // Behind a transaction pooler there is no `LISTEN`: the durable cancel and the fallback poll carry it.
    const shared = database("poll", { listen: false })
    const b = await start(shared, { workflows, worker: { concurrency: 1, cancelCheckMs: 200 } })
    const { run } = await b.client.trigger("endless", { state: {} })
    await started.promise
    const a = await start(shared, { workflows, worker: { concurrency: 1, cancelCheckMs: 200 } })

    const canceledAt = Date.now()
    await a.client.cancel(run.id)
    await until(() => abortedAt > 0, 5_000)

    expect(abortedAt).toBeGreaterThan(0)
    expect(abortedAt - canceledAt).toBeLessThan(CANCEL_BUDGET_MS)
    expect((await b.client.getRun(run.id)).status).toBe("canceled")
  })

  it("validates waitFor payloads deterministically across different worker nodes using declarative signal schemas", async () => {
    const Approval = z.object({
      decision: z.enum(["approve", "reject"]),
      by: z.string().default("anonymous"),
    })
    const ApprovalState = z.object({ summary: z.string().optional() })
    const runCounts = new Map<string, number>()
    const workflows = [
      defineWorkflow({
        id: "cross-node-schema",
        state: ApprovalState,
        signals: { approval: Approval },
        steps: ({ step }) => [
          step("gate", {
            output: z.object({ ticket: z.string() }),
            run: ({ runId }) => {
              runCounts.set(runId, (runCounts.get(runId) ?? 0) + 1)
              return { ticket: `t-${runId}` }
            },
            pipe: ({ waitFor, signalName, signalData, done }) => {
              if (signalName === undefined) return waitFor("approval")
              const approval = signalData as { decision: string; by: string }
              return done({ summary: `${approval.decision} by ${approval.by}` })
            },
          }),
        ],
      }),
    ]
    const shared = database("schema")

    // Worker 1 parks both runs and then shuts down completely so zero in-process state remains.
    const node1 = await start(shared, { workflows, worker: { concurrency: 2 } })
    const validRun = (await node1.client.trigger("cross-node-schema", { state: {} })).run
    const invalidRun = (await node1.client.trigger("cross-node-schema", { state: {} })).run
    await waitForStatus(node1.client, validRun.id, r => r.status === "waiting")
    await waitForStatus(node1.client, invalidRun.id, r => r.status === "waiting")
    await node1.stop()

    // Worker 2 starts fresh and resumes both runs: declarative schema must coerce defaults and reject invalid payloads.
    const node2 = await start(shared, { workflows, worker: { concurrency: 2 } })
    await node2.client.signal(validRun.id, "approval", { decision: "approve" })
    await node2.client.signal(invalidRun.id, "approval", { decision: "not-a-decision" })

    const completed = await node2.client.waitForRun(validRun.id)
    expect(completed).toMatchObject({
      status: "completed",
      state: { summary: "approve by anonymous" },
      output: { ticket: `t-${validRun.id}` },
    })
    expect(runCounts.get(validRun.id)).toBe(1)

    const failed = await node2.client.waitForRun(invalidRun.id)
    expect(failed).toMatchObject({
      status: "failed",
      error: { code: "signal_validation_failed", stepId: "gate", retryable: false },
    })
    expect(runCounts.get(invalidRun.id)).toBe(1)
  })

  it("emits workflow:cancel on the worker node when a remote client cancels an active run", async () => {
    const started = deferred()
    const workerCancelEvents: string[] = []
    const wf = defineWorkflow({
      id: "remote-cancel-hook",
      state: JobState,
      steps: ({ step }) => [
        step("work", {
          run: async ({ signal }) => {
            started.resolve()
            await rejectOnAbort(signal)
          },
        }),
      ],
    })
    const workflows = [wf]
    const shared = database("cancelhook")
    const worker = await start(shared, {
      workflows,
      worker: { concurrency: 1 },
      hooks: {
        "workflow:cancel": event => {
          workerCancelEvents.push(`${event.runId}:${event.status}`)
        },
      },
    })
    const { run } = await worker.client.trigger("remote-cancel-hook", { state: {} })
    await started.promise

    const api = await PipeClient.open({ workflows: [wf], database: shared, logger: { level: "silent" } })
    try {
      await api.cancel(run.id)
      await until(() => workerCancelEvents.length > 0, 5_000)

      expect(workerCancelEvents).toEqual([`${run.id}:canceled`])
    } finally {
      await api.close()
    }
  })

  it("enforces uniqueExternalKey: 'active' across nodes and allows re-trigger after terminal completion", async () => {
    const workflows = [
      defineWorkflow({
        id: "active-unique",
        state: JobState,
        steps: ({ step }) => [
          step("gate", {
            pipe: ({ waitFor, signalName, done }) => (signalName === undefined ? waitFor("release") : done({ i: 1 })),
          }),
        ],
      }),
    ]
    const shared = database("activekey")
    const a = await start(shared, { workflows, uniqueExternalKey: "active", worker: { concurrency: 1 } })
    const b = await start(shared, { workflows, uniqueExternalKey: "active", worker: { concurrency: 1 } })

    const first = await b.client.trigger("active-unique", { externalKey: "order-active-1" })
    expect(first.created).toBe(true)
    await waitForStatus(a.client, first.run.id, candidate => candidate.status === "waiting")

    const conflict = await a.client
      .trigger("active-unique", { externalKey: "order-active-1" })
      .catch((error: unknown) => error)
    expect(conflict).toMatchObject({ name: "PipeError", code: "external_key_conflict", status: 409 })

    await a.client.signal(first.run.id, "release", {})
    expect((await a.client.waitForRun(first.run.id)).status).toBe("completed")

    // After terminal completion, re-triggering with the same externalKey succeeds on either node.
    const second = await a.client.trigger("active-unique", { externalKey: "order-active-1" })
    expect(second.created).toBe(true)
    expect(second.run.id).not.toBe(first.run.id)
    await b.client.signal(second.run.id, "release", {})
    expect((await b.client.waitForRun(second.run.id)).status).toBe("completed")
  })
})
