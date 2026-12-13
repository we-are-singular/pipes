import { afterEach, describe, expect, it, vi } from "vitest"
import { z } from "zod"
import { createPipes, PipeServer } from "../../../src/index.js"
import { waitForStatus } from "./helpers.js"

vi.setConfig({ testTimeout: 30_000 })

const SiteState = z.object({ site: z.string() })

/** How long one tracked step pretends to work, long enough for other runs to be claimed meanwhile. */
const STEP_MS = 250

describe("runtime/entity locks", () => {
  let server: PipeServer<any> | null = null

  afterEach(async () => {
    await server?.stop()
    server = null
  })

  /**
   * Steps that record how many executions of each site are in flight at once, and whether two ever
   * overlapped. With `gate: true` the middle step parks on a `release` signal.
   */
  function buildSiteJob(options: { readonly gate?: boolean } = {}) {
    const pipes = createPipes()
    const wf = pipes.workflow({
      id: "site-job",
      state: SiteState,
      steps: options.gate ? ["first", "gate", "second"] : ["first", "second"],
      concurrencyKey: state => state.site,
    })
    const inFlight = new Map<string, number>()
    const sitePeak = new Map<string, number>()
    const executions: string[] = []
    let peak = 0
    const work = async (site: string, step: string) => {
      const running = (inFlight.get(site) ?? 0) + 1
      inFlight.set(site, running)
      sitePeak.set(site, Math.max(sitePeak.get(site) ?? 0, running))
      executions.push(`${site}:${step}`)
      peak = Math.max(
        peak,
        [...inFlight.values()].reduce((total, count) => total + count, 0)
      )
      await new Promise(resolve => setTimeout(resolve, STEP_MS))
      inFlight.set(site, running - 1)
    }
    const workflows = [
      wf.build([
        wf.step("first", {
          run: async ({ state, next }) => {
            await work(state.site, "first")
            return next()
          },
        }),
        ...(options.gate
          ? [
              wf.step("gate", {
                run: ({ waitFor, signalName, next }) => (signalName === null ? waitFor("release") : next()),
              }),
            ]
          : []),
        wf.step("second", {
          run: async ({ state, next }) => {
            await work(state.site, "second")
            return next()
          },
        }),
      ]),
    ]
    return {
      workflows,
      executions,
      /** Most steps running anywhere at once. */
      peak: () => peak,
      /** Most steps of each site running at once. A held lock keeps every entry at 1. */
      inFlightPeak: () => Object.fromEntries(sitePeak),
    }
  }

  it("never runs two steps of the same entity at once, while other entities proceed in parallel", async () => {
    const { workflows, peak, inFlightPeak } = buildSiteJob()
    server = new PipeServer({ logger: { level: "silent" }, workflows, worker: { concurrency: 8 } })
    await server.start()

    const triggered = []
    for (const site of ["alpha", "alpha", "beta", "alpha", "beta"]) {
      triggered.push((await server.client.trigger("site-job", { state: { site } })).run.id)
    }
    for (const runId of triggered) await server.client.waitForRun(runId)

    // Three runs of one site were serialized; the other site's runs were not blocked by them.
    expect(inFlightPeak()).toEqual({ alpha: 1, beta: 1 })
    expect(peak()).toBeGreaterThan(1)
    expect(new Set(triggered)).toHaveLength(5)
  })

  it("releases the entity while a run waits, and makes runs that resume together take turns", async () => {
    const { workflows, executions, inFlightPeak } = buildSiteJob({ gate: true })
    server = new PipeServer({ logger: { level: "silent" }, workflows, worker: { concurrency: 4 } })
    await server.start()

    const first = (await server.client.trigger("site-job", { state: { site: "alpha" } })).run.id
    await waitForStatus(server.client, first, run => run.status === "waiting")

    // The parked run no longer holds `alpha`, so the second run gets through its own first step.
    const second = (await server.client.trigger("site-job", { state: { site: "alpha" } })).run.id
    const parked = await waitForStatus(server.client, second, run => run.status === "waiting")
    expect(parked.waiting?.signal).toBe("release")
    expect(executions).toEqual(["alpha:first", "alpha:first"])

    // Both resume at once and both need the entity back: they still may not overlap.
    const { client } = server
    await Promise.all([client.signal(first, "release", { ok: true }), client.signal(second, "release", { ok: true })])
    const finished = await Promise.all([first, second].map(runId => client.waitForRun(runId)))

    expect(finished.map(run => run.status)).toEqual(["completed", "completed"])
    expect(executions).toHaveLength(4)
    expect(inFlightPeak()).toEqual({ alpha: 1 })
  })

  it("queues a run behind the one holding its entity instead of failing it", async () => {
    const { workflows, executions, inFlightPeak } = buildSiteJob({ gate: true })
    server = new PipeServer({ logger: { level: "silent" }, workflows, worker: { concurrency: 1 } })
    await server.start()

    const holder = (await server.client.trigger("site-job", { state: { site: "alpha" } })).run.id
    const queued = (await server.client.trigger("site-job", { state: { site: "alpha" } })).run.id
    await waitForStatus(server.client, holder, run => run.status === "waiting")

    // The holder parked and let go of the entity; the queued run starts and parks in turn.
    const started = await waitForStatus(server.client, queued, run => run.status === "waiting")
    expect(started.waiting?.signal).toBe("release")
    expect(executions).toEqual(["alpha:first", "alpha:first"])
    expect(inFlightPeak()).toEqual({ alpha: 1 })
  })
})
