/**
 * The whole deployment, as child processes: two workers and an API over one PostgreSQL database. It
 * needs `DATABASE_URL` (or `TEST_DATABASE_URL`) and nothing else. `npm run smoke`.
 */
import assert from "node:assert/strict"
import { spawn, type ChildProcess } from "node:child_process"
import { randomUUID } from "node:crypto"
import { fileURLToPath } from "node:url"
import { PipeClient, PipeError } from "@we-are-singular/pipes"
import postgres from "postgres"
import type { WorkerServer } from "./worker.js"

const databaseUrl = process.env.DATABASE_URL ?? process.env.TEST_DATABASE_URL
if (!databaseUrl) {
  if (process.env.CI) {
    console.error("DATABASE_URL or TEST_DATABASE_URL must be set in CI to run the postgres-workers smoke test.")
    process.exit(1)
  }
  console.info("skipped: set DATABASE_URL to a PostgreSQL connection string to run this one.")
  process.exit(0)
}

interface Exited {
  readonly code: number | null
  readonly signal: NodeJS.Signals | null
}

/** One JSON line a child printed. Workers and the API print one per event. */
interface Line {
  readonly event: string
  readonly [field: string]: unknown
}

interface Started {
  readonly child: ChildProcess
  readonly lines: Line[]
  readonly exited: Promise<Exited>
}

/** Run one of this example's programs and keep what it prints. */
function start(script: string, env: Record<string, string>): Started {
  const child = spawn(process.execPath, [fileURLToPath(new URL(script, import.meta.url))], {
    env: { ...process.env, ...env },
    stdio: ["ignore", "pipe", "inherit"],
  })
  const lines: Line[] = []
  let buffer = ""
  child.stdout!.setEncoding("utf8")
  child.stdout!.on("data", (chunk: string) => {
    buffer += chunk
    for (let end = buffer.indexOf("\n"); end !== -1; end = buffer.indexOf("\n")) {
      const line = buffer.slice(0, end)
      buffer = buffer.slice(end + 1)
      try {
        lines.push(JSON.parse(line) as Line)
      } catch {
        // Not one of ours.
      }
    }
  })
  const exited = new Promise<Exited>(resolve => child.once("exit", (code, signal) => resolve({ code, signal })))
  return { child, lines, exited }
}

/** The first line that `is` accepts, from whichever of `sources` printed it. */
async function line(
  sources: readonly Started[],
  is: (line: Line) => boolean,
  what: string
): Promise<{ line: Line; from: Started }> {
  for (const deadline = Date.now() + 30_000; ; await new Promise(resolve => setTimeout(resolve, 25))) {
    for (const from of sources) {
      const found = from.lines.find(is)
      if (found) return { line: found, from }
    }
    const gone = sources.find(from => from.child.exitCode !== null || from.child.signalCode !== null)
    if (gone) throw new Error(`${what}: a process exited first (${gone.child.exitCode ?? gone.child.signalCode}).`)
    if (Date.now() > deadline) throw new Error(`Gave up waiting for ${what}.`)
  }
}

const TOKEN = "smoke-token"
// A dedicated throwaway schema (dropped in `finally`) so repeated smoke runs never accumulate rows forever.
// Leases are short to make a killed node's work come free quickly; the default is a minute.
const schema = `pipes_smoke_${randomUUID().replaceAll("-", "").slice(0, 8)}`
const shared = {
  DATABASE_URL: databaseUrl,
  PIPES_SCHEMA: schema,
  PIPES_NAMESPACE: `smoke-${randomUUID().slice(0, 8)}`,
  PIPES_TOKEN: TOKEN,
  PIPE_QUIET: "1",
  PIPE_LEASE_MS: "2000",
}
const workers: Record<"a" | "b", Started> = {
  a: start("worker.js", { ...shared, PIPE_NODE: "a" }),
  b: start("worker.js", { ...shared, PIPE_NODE: "b" }),
}
const both = [workers.a, workers.b]
const apiProcess = start("api.js", { ...shared, PORT: "0" })

try {
  await Promise.all(both.map(worker => line([worker], l => l.event === "ready", "a worker to start")))
  const listening = await line([apiProcess], l => l.event === "listening", "the API to listen")
  const baseUrl = listening.line.url as string
  const api = PipeClient.http<WorkerServer>({ baseUrl, token: TOKEN })

  /** When a run's first step began and its last one ended, from the ledger anyone can read. */
  const span = async (runId: string): Promise<{ from: number; to: number }> => {
    const steps = (await api.listSteps(runId, { limit: 100 })).data
    const starts = steps.map(step => Date.parse(step.startedAt))
    const ends = steps.flatMap(step => (step.finishedAt === null ? [] : [Date.parse(step.finishedAt)]))
    return { from: Math.min(...starts), to: Math.max(...ends) }
  }

  // --- The API is a process of its own: ready, and with no worker in it -----------------------
  assert.deepEqual(await fetch(`${baseUrl}/ready`).then(response => response.json()), {
    status: "ready",
    worker: null,
  })
  console.info("ok  the API is serving on its own, with no worker behind it")

  // --- Twelve runs over three sites and two nodes ---------------------------------------------
  const sites = ["acme.test", "globex.test", "initech.test"]
  const triggered = await Promise.all(
    sites.flatMap(site =>
      [0, 1, 2, 3].map(i =>
        api.trigger("site-publish", {
          input: { site, commit: `${site}-${i}`, buildMs: 400 },
          state: { site },
          externalKey: `${site}:${i}`,
        })
      )
    )
  )
  const runs = await Promise.all(triggered.map(({ run }) => api.waitForRun(run.id, { timeoutMs: 60_000 })))
  for (const run of runs) {
    assert.equal(run.status, "completed")
    assert.equal(run.state.status, "published")
    assert.equal(run.input?.site, run.state.site)
    assert.deepEqual(run.output, {
      site: run.state.site,
      artifactId: `${run.state.site}@${run.input?.commit}`,
      publishedBy: run.state.publishedBy,
      releasedBy: null,
    })
  }

  // Exactly once each. The workers said so themselves: one `build` began per run, carrying `workflowId` + `externalKey`.
  const builds = both.flatMap(worker => worker.lines.filter(l => l.event === "step:before" && l.stepId === "build"))
  assert.equal(builds.length, 12)
  assert.equal(new Set(builds.map(l => l.runId)).size, 12)
  assert.ok(builds.every(l => l.workflowId === "site-publish" && typeof l.externalKey === "string"))
  assert.ok(runs.every(run => ["a", "b"].includes(run.state.builtBy!)))
  const sampleSteps = (await api.listSteps(runs[0]!.id, { limit: 100 })).data
  const buildStep = sampleSteps.find(step => step.stepId === "build")
  assert.equal((buildStep?.input as { site?: string } | null)?.site, runs[0]!.state.site)
  assert.equal((buildStep?.output as { artifactId?: string } | null)?.artifactId, runs[0]!.state.artifactId)
  console.info("ok  twelve runs were each built exactly once across two nodes, with enriched hooks and clean step I/O")

  // One site at a time, wherever its runs land: each of a site's runs began after the last one ended...
  const spans = new Map(await Promise.all(runs.map(async run => [run.id, await span(run.id)] as const)))
  for (const site of sites) {
    const turns = runs
      .filter(run => run.state.site === site)
      .map(run => spans.get(run.id)!)
      .sort((one, other) => one.from - other.from)
    for (let i = 1; i < turns.length; i += 1) {
      assert.ok(turns[i]!.from >= turns[i - 1]!.to, `two runs of ${site} were built at the same time`)
    }
  }
  // ...while different sites were built side by side.
  const overlapped = runs.some((one, i) =>
    runs.slice(i + 1).some(other => {
      if (one.state.site === other.state.site) return false
      const a = spans.get(one.id)!
      const b = spans.get(other.id)!
      return a.from < b.to && b.from < a.to
    })
  )
  assert.ok(overlapped, "no two runs of different sites ran at the same time")
  console.info("ok  runs of one site took turns across the nodes while other sites went ahead")

  // --- `uniqueExternalKey: "active"` blocks overlapping deploys, then allows re-triggering ----
  const gated = await api.trigger("site-publish", {
    input: { site: "gated.test", commit: "g1", needsReview: true },
    state: { site: "gated.test" },
    externalKey: "deploy:gated.test",
  })
  const parked = await api.waitForRun(gated.run.id, {
    until: run => run.status === "waiting",
    timeoutMs: 60_000,
    pollIntervalMs: 50,
  })
  assert.equal(parked.waiting?.signal, "released")
  await line(
    both,
    l => l.event === "wait:parked" && l.workflowId === "site-publish" && l.externalKey === "deploy:gated.test",
    "wait:parked hook with workflowId and externalKey"
  )
  await assert.rejects(
    () =>
      api.trigger("site-publish", {
        input: { site: "gated.test", commit: "g2", needsReview: false },
        state: { site: "gated.test" },
        externalKey: "deploy:gated.test",
      }),
    error => error instanceof PipeError && error.status === 409 && error.code === "external_key_conflict"
  )
  await api.signal(gated.run.id, "released", { by: "release-bot" })
  const released = await api.waitForRun(gated.run.id)
  assert.equal(released.state.status, "published")
  assert.equal(released.output?.releasedBy, "release-bot")

  // Once the active run is terminal, reusing the same externalKey is permitted.
  const retriggered = await api.trigger("site-publish", {
    input: { site: "gated.test", commit: "g2", buildMs: 50 },
    state: { site: "gated.test" },
    externalKey: "deploy:gated.test",
  })
  assert.equal((await api.waitForRun(retriggered.run.id)).state.status, "published")
  console.info('ok  a signal woke a parked run, and uniqueExternalKey: "active" prevented overlapping runs')

  // --- A `delayMs` hold parks the run without holding a worker ---------------------------------
  const held = await api.trigger("site-publish", {
    input: { site: "held.test", commit: "h1", holdMs: 1_500 },
    state: { site: "held.test" },
  })
  const sleeping = await api.waitForRun(held.run.id, {
    until: run => run.status === "sleeping",
    timeoutMs: 60_000,
    pollIntervalMs: 50,
  })
  assert.equal(sleeping.currentStep, "release")
  assert.equal((await api.waitForRun(held.run.id)).state.status, "published")
  console.info("ok  a run slept through its delayMs hold, then was published")

  // --- A cancel from the API stops a build on whichever node has it, at once --------------------
  const slow = await api.trigger("site-publish", {
    input: { site: "slow.test", commit: "s1", buildMs: 60_000 },
    state: { site: "slow.test" },
  })
  const began = await line(both, l => l.event === "step:before" && l.runId === slow.run.id, "the slow build to begin")
  const holder = began.from === workers.a ? "a" : "b"

  const canceledAt = Date.now()
  await api.cancel(slow.run.id)
  await line([began.from], l => l.event === "build aborted" && l.site === "slow.test", "the build to be aborted")
  const tookMs = Date.now() - canceledAt
  assert.equal((await api.getRun(slow.run.id)).status, "canceled")
  assert.ok(tookMs < 2_000, `the cancel took ${tookMs}ms to stop the build`)
  assert.equal((await api.getRun(slow.run.id)).state.builds, 0)
  console.info(`ok  a cancel from the API stopped a build on node ${holder} in ${tookMs}ms`)

  // --- A node dying mid-build: the other node picks the run up ---------------------------------
  const crash = await api.trigger("site-publish", {
    input: { site: "crash.test", commit: "c1", buildMs: 3_000 },
    state: { site: "crash.test" },
  })
  const beganToo = await line(both, l => l.event === "step:before" && l.runId === crash.run.id, "the run to begin")
  const dying = beganToo.from === workers.a ? "a" : "b"
  const survivor = dying === "a" ? "b" : "a"
  workers[dying].child.kill("SIGKILL")
  await workers[dying].exited

  const rescued = await api.waitForRun(crash.run.id, { timeoutMs: 60_000 })
  assert.equal(rescued.status, "completed")
  assert.equal(rescued.state.builtBy, survivor)
  assert.equal(rescued.state.builds, 1)
  console.info(`ok  node ${dying} was killed mid-build; node ${survivor} finished the run`)

  // --- What is left stops cleanly --------------------------------------------------------------
  apiProcess.child.kill("SIGTERM")
  workers[survivor].child.kill("SIGTERM")
  // The API closes itself and exits 0. A worker with `handleSignals` stops cleanly and then ends the
  // way any process told to stop does, with that signal: whatever supervises it sees why it stopped.
  assert.deepEqual(await apiProcess.exited, { code: 0, signal: null })
  assert.deepEqual(await workers[survivor].exited, { code: null, signal: "SIGTERM" })
  console.info("ok  the API and the surviving worker stopped cleanly on SIGTERM")
} finally {
  for (const { child } of [apiProcess, ...both]) {
    if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL")
  }
  await Promise.all([apiProcess, ...both].map(started => started.exited))
  const admin = postgres(databaseUrl, { max: 1, onnotice: () => {} })
  try {
    await admin`DROP SCHEMA IF EXISTS ${admin.identifier(schema)} CASCADE`
  } finally {
    await admin.end()
  }
}
