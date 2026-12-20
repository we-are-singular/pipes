import { BackendSqlite } from "openworkflow/sqlite"
import { describe, expect, it } from "vitest"
import { z } from "zod"
import { defineStep, defineWorkflow, PipeClient, PipeServer } from "../../../src/index.js"
import { scheduleNamespace } from "../../../src/runtime/engine/index.js"
import { createTestServer } from "../../../src/testing/index.js"
import { CounterState, deferred, expectPipeError, pollUntil, tempSqliteFile, withPipeServer } from "./helpers.js"

describe("Scheduled (cron) workflows", () => {
  it("fires a scheduled workflow, sets run.scheduleId, emits hooks, and keeps the main OW namespace clean", async () => {
    const dbPath = tempSqliteFile()
    const DigestState = z.object({ mode: z.enum(["daily", "weekly"]), ran: z.boolean().default(false) })
    const DigestInput = z.object({ batchSize: z.number().int().positive() })

    const digest = defineWorkflow({
      id: "digest",
      state: DigestState,
      steps: ({ step }) => [
        step("run", {
          input: DigestInput,
          run: ({ input, state }) => ({ summary: `${state.mode}:${input.batchSize}` }),
          pipe: ({ next }) => next({ ran: true }),
        }),
      ],
      schedule: {
        id: "fast",
        cron: "* * * * * *",
        timezone: "UTC",
        state: { mode: "daily" },
        input: { batchSize: 42 },
      },
    })

    const test = await createTestServer({ database: dbPath, workflows: [digest] })
    try {
      const completedHook = await test.waitForHook("workflow:complete", { timeoutMs: 8_000 })
      const completedEvent = completedHook.args[0]
      expect(completedEvent.scheduleId).toBe("digest:fast")
      expect(completedEvent.workflowId).toBe("digest")
      expect(completedEvent.state).toEqual({ mode: "daily", ran: true })
      expect(completedEvent.output).toEqual({ summary: "daily:42" })

      const startEvent = test.hooksOf("workflow:start").find(event => event.args[0].runId === completedEvent.runId)
      expect(startEvent?.args[0].scheduleId).toBe("digest:fast")

      const run = await test.client.getRun(completedEvent.runId)
      expect(run.scheduleId).toBe("digest:fast")
      expect(run.status).toBe("completed")
      expect(run.input).toEqual({ batchSize: 42 })
      expect(run.output).toEqual({ summary: "daily:42" })

      // Manual run has scheduleId: null and is excluded by listRuns({ scheduleId }).
      const manual = await test.runUntilDone("digest", { state: { mode: "weekly" }, input: { batchSize: 7 } })
      expect(manual.scheduleId).toBeNull()

      const scheduledRuns = await test.client.listRuns({ scheduleId: "digest:fast" })
      expect(scheduledRuns.data.length).toBeGreaterThanOrEqual(1)
      expect(scheduledRuns.data.every(r => r.scheduleId === "digest:fast")).toBe(true)
      expect(scheduledRuns.data.some(r => r.id === manual.id)).toBe(false)
    } finally {
      await test.stop()
    }

    // Verify OpenWorkflow's main namespace contains ONLY real versioned Pipes runs (no hidden cron trigger runs).
    const mainBackend = BackendSqlite.connect(dbPath, { namespaceId: "default", runMigrations: false })
    const schedBackend = BackendSqlite.connect(dbPath, {
      namespaceId: scheduleNamespace("default"),
      runMigrations: false,
    })
    try {
      const mainRuns = await mainBackend.listWorkflowRuns({ limit: 100 })
      expect(mainRuns.data.length).toBeGreaterThanOrEqual(2)
      expect(mainRuns.data.every(r => r.version === "1" && r.workflowScheduleId === null)).toBe(true)

      const schedRuns = await schedBackend.listWorkflowRuns({ limit: 100 })
      expect(schedRuns.data.length).toBeGreaterThanOrEqual(1)
      expect(schedRuns.data.every(r => r.version === null && r.workflowScheduleId === "digest:fast")).toBe(true)
    } finally {
      await mainBackend.stop()
      await schedBackend.stop()
    }
  })

  it("places scheduled runs next in line ahead of a backlog of queued regular runs", async () => {
    const gate = deferred()
    const startedBlocking = deferred()
    const executionOrder: string[] = []

    const regular = defineWorkflow({
      id: "regular",
      state: z.object({ label: z.string(), hold: z.boolean().default(false) }),
      steps: ({ step }) => [
        step("work", {
          run: async ({ state }) => {
            executionOrder.push(state.label)
            if (state.hold) {
              startedBlocking.resolve()
              await gate.promise
            }
            return { label: state.label }
          },
        }),
      ],
    })

    const urgentCron = defineWorkflow({
      id: "urgent-cron",
      state: CounterState,
      steps: [
        defineStep({
          id: "tick",
          run: () => {
            executionOrder.push("cron")
            return { ok: true }
          },
        }),
      ],
      schedule: "* * * * * *",
    })

    await withPipeServer(
      {
        workflows: [regular, urgentCron],
        worker: { concurrency: 1 },
      },
      async server => {
        // Occupy the single worker slot so subsequent triggers queue up as pending.
        const blocker = await server.client.trigger("regular", { state: { label: "blocker", hold: true } })
        await startedBlocking.promise

        const backlogIds: string[] = []
        for (let i = 1; i <= 5; i += 1) {
          const { run } = await server.client.trigger("regular", { state: { label: `backlog-${i}` } })
          backlogIds.push(run.id)
        }

        // Wait until the hidden schedule dispatcher has enqueued at least one pending scheduled run while the slot is held.
        const pendingCron = await pollUntil(
          () => server.client.listRuns({ scheduleId: "urgent-cron" }),
          page => page.data.length >= 1,
          {
            subject: "Pending scheduled run",
            describe: page => `${page.data.length} runs`,
            timeoutMs: 8_000,
          }
        )
        const cronRunId = pendingCron.data[0]!.id

        // Release the single slot: the scheduled run (available_at = epoch) must run BEFORE backlog-1..5.
        gate.resolve()
        await server.client.waitForRun(blocker.run.id, { pollIntervalMs: 10 })
        await server.client.waitForRun(cronRunId, { pollIntervalMs: 10 })
        for (const id of backlogIds) {
          await server.client.waitForRun(id, { pollIntervalMs: 10 })
        }

        expect(executionOrder[0]).toBe("blocker")
        expect(executionOrder[1]).toBe("cron")
      }
    )
  })

  it("skips overlapping ticks cleanly under overlap: reject and resumes once the active run finishes", async () => {
    const parked = defineWorkflow({
      id: "singleton-cron",
      state: CounterState,
      key: () => "singleton",
      overlap: "reject",
      steps: [
        defineStep({
          id: "hold",
          run: () => ({ ok: true }),
          pipe: ({ signalName, waitFor, done }) => (signalName === "release" ? done({ n: 1 }) : waitFor("release")),
        }),
      ],
      schedule: "* * * * * *",
    })

    const test = await createTestServer({ workflows: [parked] })
    try {
      // Wait for the first scheduled tick to park on `release`.
      const waitHook = await test.waitForHook("wait:parked", { timeoutMs: 8_000 })
      const firstRunId = waitHook.args[0].runId

      // Let 2+ more 1-second cron ticks fire while the first run is still waiting.
      await new Promise(resolve => setTimeout(resolve, 2_200))

      const whileParked = await test.client.listRuns({ scheduleId: "singleton-cron" })
      expect(whileParked.data.map(r => r.id)).toEqual([firstRunId])

      // Complete the first run; the next tick should now create a second run cleanly.
      await test.signal(firstRunId, "release")
      await test.waitForEnd(firstRunId)

      const afterRelease = await pollUntil(
        () => test.client.listRuns({ scheduleId: "singleton-cron" }),
        page => page.data.length >= 2,
        {
          subject: "Second scheduled run after overlap clears",
          describe: page => `${page.data.length} runs`,
          timeoutMs: 8_000,
        }
      )
      expect(afterRelease.data.length).toBeGreaterThanOrEqual(2)
    } finally {
      await test.stop()
    }
  }, 15_000)

  it("filters scheduled runs over the HTTP API via ?scheduleId=", async () => {
    const wf = defineWorkflow({
      id: "http-cron",
      state: CounterState,
      steps: [defineStep({ id: "a", run: () => ({ ok: true }) })],
      schedule: { id: "sec", cron: "* * * * * *" },
    })

    const server = new PipeServer({
      workflows: [wf],
      logger: { level: "silent" },
      http: { port: 0, allowUnauthenticated: true },
    })
    await server.start()
    try {
      const httpClient = PipeClient.http<readonly [typeof wf]>({ baseUrl: server.address!.url })
      const manual = await httpClient.trigger("http-cron")
      await httpClient.waitForRun(manual.run.id, { pollIntervalMs: 10 })

      const page = await pollUntil(
        () => httpClient.listRuns({ scheduleId: "http-cron:sec" }),
        p => p.data.length >= 1,
        {
          subject: "HTTP scheduled runs",
          describe: p => `${p.data.length} runs`,
          timeoutMs: 8_000,
        }
      )
      expect(page.data.every(r => r.scheduleId === "http-cron:sec")).toBe(true)
      expect(page.data.some(r => r.id === manual.run.id)).toBe(false)
    } finally {
      await server.stop()
    }
  })

  it("fails fast on start() when schedule state or input violates workflow schemas", async () => {
    const badStateWorkflow = defineWorkflow({
      id: "bad-sched-state",
      state: z.object({ count: z.number().int().min(10) }),
      steps: [defineStep({ id: "a", run: () => ({ ok: true }) })],
      schedule: { cron: "0 3 * * *", state: { count: 1 } },
    })

    const badInputWorkflow = defineWorkflow({
      id: "bad-sched-input",
      state: CounterState,
      steps: [
        defineStep({
          id: "a",
          input: z.object({ email: z.string().email() }),
          run: ({ input }) => ({ email: input.email }),
        }),
      ],
      schedule: { cron: "0 3 * * *", input: { email: "not-an-email" } },
    })

    const s1 = new PipeServer({ workflows: [badStateWorkflow], logger: { level: "silent" } })
    await expect(s1.start()).rejects.toSatisfy(error => {
      expectPipeError(error, "definition_error")
      return true
    })
    expect(s1.isRunning).toBe(false)

    const s2 = new PipeServer({ workflows: [badInputWorkflow], logger: { level: "silent" } })
    await expect(s2.start()).rejects.toSatisfy(error => {
      expectPipeError(error, "definition_error")
      return true
    })
    expect(s2.isRunning).toBe(false)
  })

  it("reconciles removed schedules on restart for registered workflows", async () => {
    const dbPath = tempSqliteFile()
    const step = defineStep({ id: "a", run: () => ({ ok: true }) })

    const v1 = defineWorkflow({
      id: "reconcile-wf",
      state: CounterState,
      steps: [step],
      schedule: [
        { id: "keep", cron: "0 3 * * *" },
        { id: "drop", cron: "0 4 * * *" },
      ],
    })

    await withPipeServer({ database: { sqlite: dbPath }, workflows: [v1] }, async () => {})

    const v2 = defineWorkflow({
      id: "reconcile-wf",
      state: CounterState,
      steps: [step],
      schedule: [{ id: "keep", cron: "0 3 * * *" }],
    })

    await withPipeServer({ database: { sqlite: dbPath }, workflows: [v2] }, async () => {})

    const schedBackend = BackendSqlite.connect(dbPath, {
      namespaceId: scheduleNamespace("default"),
      runMigrations: false,
    })
    try {
      const schedules = await schedBackend.listWorkflowSchedules({ limit: 100 })
      expect(schedules.data.map(s => s.id)).toEqual(["reconcile-wf:keep"])
    } finally {
      await schedBackend.stop()
    }
  })
})
