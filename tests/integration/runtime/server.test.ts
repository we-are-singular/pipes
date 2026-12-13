import { createServer as createNetServer } from "node:net"
import { LoggerClass } from "@we-are-singular/logger"
import { afterEach, describe, expect, it, vi } from "vitest"
import { z } from "zod"
import {
  createPipes,
  NonRetriableError,
  PipeServer,
  type PipeHooks,
  type RunEvent,
  type StepEvent,
  type TransitionEvent,
} from "../../../src/index.js"
import { CounterState, expectPipeError, rejectOnAbort, tempSqliteFile, waitForStatus } from "./helpers.js"

vi.setConfig({ testTimeout: 30_000 })

interface AppCtx {
  readonly factor: number
  readonly disposals: string[]
  readonly [Symbol.asyncDispose]?: () => Promise<void>
}

describe("runtime/PipeServer", () => {
  let server: PipeServer<any> | null = null

  afterEach(async () => {
    await server?.stop()
    server = null
  })

  it("runs a multi-step workflow from trigger to completion", async () => {
    const pipes = createPipes<{ factor: number }>()
    const wf = pipes.workflow({
      id: "linear",
      state: z.object({ value: z.number(), label: z.string().optional() }),
      steps: ["double", "label", "finish"] as const,
    })
    const calls: string[] = []
    server = new PipeServer({
      workflows: [
        wf.build([
          wf.step("double", {
            run: ({ state, ctx, recordMetrics }) => {
              calls.push("double")
              recordMetrics({ counters: { passes: 1 } })
              return { value: state.value * ctx.factor }
            },
          }),
          wf.step("label", {
            run: ({ state }) => ({ label: `v${state.value}` }),
          }),
          wf.step("finish", {
            run: ({ next, recordMetrics }) => {
              calls.push("finish")
              recordMetrics({ counters: { passes: 1 } })
              return next()
            },
          }),
        ]),
      ],
      ctx: () => ({ factor: 3 }),
    })
    await server.start()

    const { run, created } = await server.client.trigger("linear", { state: { value: 2 }, externalKey: "k-1" })
    expect(created).toBe(true)
    expect(run).toMatchObject({ status: "pending", currentStep: "double", state: { value: 2 }, externalKey: "k-1" })

    const done = await server.client.waitForRun(run.id)

    expect(done.status).toBe("completed")
    expect(done.state).toEqual({ value: 6, label: "v6" })
    expect(done.metrics.counters).toEqual({ passes: 2 })
    expect(done.metrics.stepCount).toBe(3)
    expect(calls).toEqual(["double", "finish"])
    // `next()` on the final step completes the run, so every transition here is a plain `next`.
    const history = await server.client.listHistory(run.id)
    expect(history.data.map(t => t.outcome)).toEqual(["created", "next", "next", "next"])
    expect(history.data.map(t => t.toStep)).toEqual(["double", "label", "finish", null])
    // The diff behind the first step's patch is recorded on its transition.
    expect(history.data[1]?.patches).toEqual([{ op: "replace", path: ["value"], value: 6 }])
    const steps = await server.client.listSteps(run.id)
    expect(steps.data.map(s => [s.stepId, s.status, s.directive])).toEqual([
      ["double", "succeeded", "next"],
      ["label", "succeeded", "next"],
      ["finish", "succeeded", "next"],
    ])
  })

  it("completes immediately on done() and never runs the steps after it", async () => {
    const pipes = createPipes()
    const wf = pipes.workflow({ id: "early-exit", state: CounterState, steps: ["a", "b", "c"] as const })
    const ran: string[] = []
    server = new PipeServer({
      workflows: [
        wf.build([
          wf.step("a", {
            run: ({ next }) => {
              ran.push("a")
              return next(draft => {
                draft.trace.push("a")
              })
            },
          }),
          wf.step("b", {
            run: ({ done }) => {
              ran.push("b")
              return done(draft => {
                draft.trace.push("b")
              })
            },
          }),
          wf.step("c", {
            run: ({ next }) => {
              ran.push("c")
              return next()
            },
          }),
        ]),
      ],
    })
    await server.start()

    const { run } = await server.client.trigger("early-exit", { state: {} })
    const done = await server.client.waitForRun(run.id)

    // A finished run stays pointed at the step that finished it.
    expect(done).toMatchObject({ status: "completed", currentStep: "b", state: { n: 0, trace: ["a", "b"] } })
    expect(ran).toEqual(["a", "b"])
    expect((await server.client.listHistory(run.id)).data.map(t => t.outcome)).toEqual(["created", "next", "done"])
  })

  it("loops between two steps with goto() until a condition is met, counting one visit per arrival", async () => {
    const pipes = createPipes()
    const wf = pipes.workflow({ id: "countdown", state: CounterState, steps: ["check", "bump"] as const })
    server = new PipeServer({
      workflows: [
        wf.build([
          wf.step("check", {
            run: ({ state, goto, done }) =>
              state.n < 3
                ? goto("bump")
                : done(draft => {
                    draft.trace.push("done")
                  }),
          }),
          wf.step("bump", {
            run: ({ goto }) =>
              goto("check", {
                patch: draft => {
                  draft.n += 1
                },
              }),
          }),
        ]),
      ],
    })
    await server.start()

    const { run } = await server.client.trigger("countdown", { state: { n: 0 } })
    const done = await server.client.waitForRun(run.id)

    // `check` is entered at n = 0, 1, 2, 3; `bump` runs once for each of the first three.
    expect(done).toMatchObject({
      status: "completed",
      currentStep: "check",
      state: { n: 3, trace: ["done"] },
      stepVisits: { check: 4, bump: 3 },
      totalTransitions: 7,
    })
    const hops = (await server.client.listHistory(run.id)).data.map(t => [t.fromStep, t.toStep, t.outcome])
    expect(hops).toEqual([
      [null, "check", "created"],
      ["check", "bump", "goto"],
      ["bump", "check", "goto"],
      ["check", "bump", "goto"],
      ["bump", "check", "goto"],
      ["check", "bump", "goto"],
      ["bump", "check", "goto"],
      ["check", null, "done"],
    ])
  })

  it("re-runs a step on retry() with a backoff and escalates through onExhausted", async () => {
    const pipes = createPipes()
    const wf = pipes.workflow({ id: "flaky", state: CounterState, steps: ["poll", "fallback", "finish"] as const })
    const attempts: number[] = []
    const startedAt: number[] = []
    server = new PipeServer({
      workflows: [
        wf.build([
          wf.step("poll", {
            maxAttempts: 3,
            onExhausted: { goto: "fallback" },
            run: ({ attempt, retry, recordMetrics }) => {
              attempts.push(attempt)
              startedAt.push(Date.now())
              recordMetrics({ counters: { polls: 1 } })
              return retry({ note: `not ready on attempt ${attempt}`, delayMs: 20 })
            },
          }),
          wf.step("fallback", {
            run: ({ next }) =>
              next(draft => {
                draft.trace.push("fallback")
              }),
          }),
          wf.step("finish", { run: ({ next }) => next() }),
        ]),
      ],
    })
    await server.start()

    const { run } = await server.client.trigger("flaky", { state: {} })
    const done = await server.client.waitForRun(run.id)

    expect(attempts).toEqual([1, 2, 3])
    // Each retry parked for the requested delay before the next attempt began.
    expect(startedAt[1]! - startedAt[0]!).toBeGreaterThanOrEqual(20)
    expect(startedAt[2]! - startedAt[1]!).toBeGreaterThanOrEqual(20)
    expect(done).toMatchObject({
      status: "completed",
      state: { n: 0, trace: ["fallback"] },
      error: null,
      metrics: { counters: { polls: 3 } },
    })
    const history = (await server.client.listHistory(run.id)).data
    expect(history.map(t => t.outcome)).toEqual(["created", "retry", "retry", "exhausted", "next", "next"])
    expect(history[1]?.note).toBe("not ready on attempt 1")
    expect(history[3]).toMatchObject({ fromStep: "poll", toStep: "fallback" })
  })

  it("retries an uncaught error on its retry policy and records every infrastructure attempt", async () => {
    const pipes = createPipes()
    const wf = pipes.workflow({ id: "fetch", state: CounterState, steps: ["fetch", "save"] as const })
    const seen: { infraAttempt: number; attempt: number; at: number }[] = []
    server = new PipeServer({
      workflows: [
        wf.build([
          wf.step("fetch", {
            retryPolicy: { maximumAttempts: 3, initialIntervalMs: 30, backoffCoefficient: 2, maximumIntervalMs: 1_000 },
            run: async ({ infraAttempt, attempt, next }) => {
              seen.push({ infraAttempt, attempt, at: Date.now() })
              if (infraAttempt === 1) throw new Error("ECONNRESET")
              return next(draft => {
                draft.trace.push("fetched")
              })
            },
          }),
          wf.step("save", { run: ({ next }) => next() }),
        ]),
      ],
    })
    await server.start()

    const { run } = await server.client.trigger("fetch", { state: {} })
    const done = await server.client.waitForRun(run.id)

    // An infrastructure retry is a new attempt at the same semantic try; the first delay is the policy's interval.
    expect(seen.map(s => [s.infraAttempt, s.attempt])).toEqual([
      [1, 1],
      [2, 1],
    ])
    expect(seen[1]!.at - seen[0]!.at).toBeGreaterThanOrEqual(30)
    expect(done.status).toBe("completed")
    const steps = (await server.client.listSteps(run.id)).data
    expect(steps.map(s => [s.stepId, s.infraAttempt, s.status, s.errorCode])).toEqual([
      ["fetch", 1, "failed", "uncaught_error"],
      ["fetch", 2, "succeeded", null],
      ["save", 1, "succeeded", null],
    ])
    // Infrastructure retries move nothing forward by themselves.
    expect(done.totalTransitions).toBe(2)
  })

  it("fails a run at once on NonRetriableError, whatever the retry policy allows", async () => {
    const pipes = createPipes()
    const wf = pipes.workflow({ id: "billing", state: CounterState, steps: ["bill", "collect"] as const })
    let executions = 0
    server = new PipeServer({
      workflows: [
        wf.build([
          wf.step("bill", {
            retryPolicy: { maximumAttempts: 5 },
            run: () => {
              executions += 1
              throw new NonRetriableError("Invoice is not approved.", { code: "invoice_not_approved" })
            },
          }),
          wf.step("collect", { run: ({ next }) => next() }),
        ]),
      ],
    })
    await server.start()

    const { run } = await server.client.trigger("billing", { state: {} })
    const failed = await server.client.waitForRun(run.id)

    expect(failed).toMatchObject({
      status: "failed",
      currentStep: "bill",
      error: { code: "invoice_not_approved", message: "Invoice is not approved.", stepId: "bill", retryable: false },
    })
    expect(executions).toBe(1)
    expect((await server.client.listSteps(run.id)).data.map(s => s.stepId)).toEqual(["bill"])
  })

  it("parks on sleep() in the sleeping status and then moves on, running the step only once", async () => {
    const pipes = createPipes()
    const wf = pipes.workflow({ id: "delayed", state: CounterState, steps: ["wait", "after"] as const })
    let waits = 0
    server = new PipeServer({
      workflows: [
        wf.build([
          wf.step("wait", {
            run: ({ sleep }) => {
              waits += 1
              return sleep(250)
            },
          }),
          wf.step("after", {
            run: ({ next }) =>
              next(draft => {
                draft.trace.push("after")
              }),
          }),
        ]),
      ],
    })
    await server.start()

    const { run } = await server.client.trigger("delayed", { state: {} })
    const sleeping = await waitForStatus(server.client, run.id, candidate => candidate.status === "sleeping")
    expect(sleeping.currentStep).toBe("wait")

    const done = await server.client.waitForRun(run.id)
    expect(done).toMatchObject({ status: "completed", state: { n: 0, trace: ["after"] } })
    expect(waits).toBe(1)
    const steps = (await server.client.listSteps(run.id)).data
    // The engine re-runs the whole driver when the sleep ends, but never the sleeping step itself.
    expect(steps.map(s => [s.stepId, s.status, s.directive])).toEqual([
      ["wait", "sleeping", "sleep"],
      ["after", "succeeded", "next"],
    ])
  })

  it("executes every step exactly once across the replays that follow each wake-up", async () => {
    const pipes = createPipes()
    const wf = pipes.workflow({ id: "paced", state: CounterState, steps: ["a", "pause1", "b", "pause2", "c"] as const })
    const executions: string[] = []
    server = new PipeServer({
      workflows: [
        wf.build([
          wf.step("a", {
            run: ({ next }) => {
              executions.push("a")
              return next()
            },
          }),
          wf.step("pause1", {
            run: ({ sleep }) => {
              executions.push("pause1")
              return sleep(150)
            },
          }),
          wf.step("b", {
            run: ({ next }) => {
              executions.push("b")
              return next()
            },
          }),
          wf.step("pause2", {
            run: ({ sleep }) => {
              executions.push("pause2")
              return sleep(150)
            },
          }),
          wf.step("c", {
            run: ({ next }) => {
              executions.push("c")
              return next()
            },
          }),
        ]),
      ],
    })
    await server.start()

    const { run } = await server.client.trigger("paced", { state: {} })

    expect((await server.client.waitForRun(run.id)).status).toBe("completed")
    expect(executions).toEqual(["a", "pause1", "b", "pause2", "c"])
  })

  it("disposes ctx() after every step attempt, whether the step returned or threw", async () => {
    const events: string[] = []
    const disposals: string[] = []
    const ctx = (info: { stepId: string }): AppCtx => {
      events.push(`create:${info.stepId}`)
      return {
        factor: 2,
        disposals,
        async [Symbol.asyncDispose]() {
          disposals.push(info.stepId)
          events.push(`dispose:${info.stepId}`)
        },
      }
    }
    const pipes = createPipes<AppCtx>()
    const wf = pipes.workflow({
      id: "resources",
      state: CounterState,
      steps: ["ok", "boom", "fatal", "never"] as const,
    })
    server = new PipeServer({
      workflows: [
        wf.build([
          wf.step("ok", {
            run: async ({ ctx: app, next }) => {
              await new Promise(resolve => setTimeout(resolve, 5))
              return next({ n: app.factor })
            },
          }),
          wf.step("boom", {
            // Two tries: the first throws, the second passes.
            retryPolicy: { maximumAttempts: 2, initialIntervalMs: 5 },
            run: async ({ infraAttempt, next }) => {
              if (infraAttempt === 1) throw new Error("disk hiccup")
              return next()
            },
          }),
          wf.step("fatal", {
            run: async () => {
              throw new NonRetriableError("nope", { code: "nope" })
            },
          }),
          wf.step("never", { run: ({ next }) => next() }),
        ]),
      ],
      ctx,
    })
    await server.start()

    const { run } = await server.client.trigger("resources", { state: {} })

    expect((await server.client.waitForRun(run.id)).status).toBe("failed")
    expect(events).toEqual([
      "create:ok",
      "dispose:ok",
      "create:boom",
      "dispose:boom",
      "create:boom",
      "dispose:boom",
      "create:fatal",
      "dispose:fatal",
    ])
    expect(disposals).toEqual(["ok", "boom", "boom", "fatal"])
  })

  it("stops mid-step without failing the run and finishes it after a restart", async () => {
    const database = tempSqliteFile()
    let firstIncarnation = true
    const tailSignalStates: boolean[] = []
    const pipes = createPipes()
    const wf = pipes.workflow({ id: "resumable", state: CounterState, steps: ["block", "tail"] as const })
    const workflows = [
      wf.build([
        wf.step("block", {
          // The first time this step runs, it works until the server asks it to yield.
          run: async ({ signal, next }) => {
            if (firstIncarnation) await rejectOnAbort(signal)
            return next(draft => {
              draft.trace.push("block")
            })
          },
        }),
        wf.step("tail", {
          run: ({ signal, next }) => {
            tailSignalStates.push(signal.aborted)
            return next()
          },
        }),
      ]),
    ]
    const lifecycle: string[] = []
    server = new PipeServer({
      database,
      workflows,
      hooks: {
        "server:stopping": () => lifecycle.push("stopping"),
        "server:stopped": () => lifecycle.push("stopped"),
      },
    })
    await server.start()
    const { run } = await server.client.trigger("resumable", { state: {} })
    const running = await waitForStatus(server.client, run.id, candidate => candidate.status === "running")
    expect(running.currentStep).toBe("block")

    const stoppedAt = Date.now()
    await server.stop()

    expect(Date.now() - stoppedAt).toBeLessThan(5_000)
    expect(server.isRunning).toBe(false)
    expect(lifecycle).toEqual(["stopping", "stopped"])
    firstIncarnation = false

    // The same database, a new server: the parked run is picked up and completed.
    server = new PipeServer({ database, workflows })
    await server.start()
    const done = await server.client.waitForRun(run.id)

    expect(done).toMatchObject({
      status: "completed",
      error: null,
      state: { n: 0, trace: ["block"] },
      currentStep: "tail",
    })
    // The step started over on the new server with a signal that had not been aborted.
    expect(tailSignalStates).toEqual([false])
    const steps = (await server.client.listSteps(run.id)).data
    expect(steps.map(s => [s.stepId, s.status])).toEqual([
      ["block", "sleeping"],
      ["block", "succeeded"],
      ["tail", "succeeded"],
    ])
  })

  it("fires lifecycle hooks in execution order and keeps a throwing hook from failing the run", async () => {
    const events: string[] = []
    const hooks: Partial<PipeHooks> = {
      "workflow:start": (event: RunEvent) => {
        events.push(`start:${event.workflowId}`)
      },
      "step:before": (event: StepEvent) => {
        events.push(`before:${event.stepId}`)
        throw new Error("notifier is down")
      },
      "step:after": (event: StepEvent & { readonly outcome: { readonly kind: string } }) => {
        events.push(`after:${event.stepId}:${event.outcome.kind}`)
      },
      "step:transition": (event: TransitionEvent) => {
        events.push(`transition:${event.outcome}`)
      },
      "workflow:complete": () => {
        events.push("complete")
      },
    }
    const pipes = createPipes()
    const wf = pipes.workflow({ id: "observed", state: CounterState, steps: ["only"] as const })
    server = new PipeServer({
      workflows: [wf.build([wf.step("only", { run: ({ next }) => next({ n: 1 }) })])],
      hooks,
      logger: { level: "silent" },
    })
    await server.start()

    const { run } = await server.client.trigger("observed", { state: {} })

    expect((await server.client.waitForRun(run.id)).status).toBe("completed")
    expect(events).toEqual(["start:observed", "before:only", "transition:next", "after:only:directive", "complete"])
  })

  it("treats start() and stop() as idempotent and refuses to hand out a client before it runs", async () => {
    const pipes = createPipes()
    const wf = pipes.workflow({ id: "noop", state: CounterState, steps: ["only"] as const })
    server = new PipeServer({ workflows: [wf.build([wf.step("only", { run: ({ next }) => next() })])] })

    expect(server.isRunning).toBe(false)
    expect(() => server!.client).toThrow(expect.objectContaining({ code: "server_not_started" }))
    await server.stop()

    const first = server.start()
    expect(server.start()).toBe(first)
    await first
    expect(server.isRunning).toBe(true)

    const stopping = server.stop()
    expect(server.stop()).toBe(stopping)
    await stopping
    expect(server.isRunning).toBe(false)
    await server.stop()

    // A stopped server can be started again.
    await server.start()
    expect(server.isRunning).toBe(true)
  })

  it("rolls back everything it opened when the database cannot be opened", async () => {
    const pipes = createPipes()
    const wf = pipes.workflow({ id: "noop", state: CounterState, steps: ["only"] as const })
    server = new PipeServer({
      database: { sqlite: "/nonexistent-directory/pipes/state.db" },
      workflows: [wf.build([wf.step("only", { run: ({ next }) => next() })])],
    })

    const failure = await server.start().catch((error: unknown) => error)

    expectPipeError(failure, "database_unavailable")
    expect(server.isRunning).toBe(false)
    await expect(server.stop()).resolves.toBeUndefined()
  })

  it("rolls back everything it opened when its HTTP port is taken, and hands out nothing afterwards", async () => {
    const pipes = createPipes()
    const wf = pipes.workflow({ id: "noop", state: CounterState, steps: ["only"] as const })
    const blocker = createNetServer()
    await new Promise<void>(resolve => blocker.listen(0, "127.0.0.1", resolve))
    const { port } = blocker.address() as { port: number }
    const auth = { type: "bearer", token: "secret" } as const
    server = new PipeServer({
      workflows: [wf.build([wf.step("only", { run: ({ next }) => next() })])],
      http: { port, auth },
    })

    const failure = await server.start().catch((error: unknown) => error)
    await new Promise<void>(resolve => blocker.close(() => resolve()))

    expectPipeError(failure, "http_listen_failed")
    expect(server.isRunning).toBe(false)
    expect(server.address).toBeNull()
    // Everything was closed again, so nothing may be handed out over it.
    expect(() => server!.client).toThrow(expect.objectContaining({ code: "server_not_started" }))
    expect(() => server!.api({ auth })).toThrow(expect.objectContaining({ code: "server_not_started" }))

    // The rollback leaves the server as it was, so it can still be started.
    await server.start()
    expect(server.isRunning).toBe(true)
  })

  it("refuses duplicate workflows and a transition budget the engine cannot record", () => {
    const pipes = createPipes()
    const wf = pipes.workflow({ id: "same", state: CounterState, steps: ["only"] as const })
    const built = wf.build([wf.step("only", { run: ({ next }) => next() })])
    const hungry = pipes.workflow({ id: "hungry", state: CounterState, steps: ["loop"] as const, maxTransitions: 900 })
    const unaffordable = hungry.build([hungry.step("loop", { run: ({ next }) => next() })])

    expect(() => new PipeServer({ workflows: [built, built] })).toThrow(
      expect.objectContaining({ code: "invalid_config" })
    )
    expect(() => new PipeServer({ workflows: [unaffordable] })).toThrow(
      expect.objectContaining({ code: "invalid_config", details: expect.objectContaining({ workflowId: "hungry" }) })
    )
  })

  it("binds PipeServer to the pipes builder so new pipes.PipeServer() shares one context type", async () => {
    const pipes = createPipes<AppCtx>()
    const wf = pipes.workflow({ id: "bound", state: CounterState, steps: ["double"] as const })
    const bound = new pipes.PipeServer({
      workflows: [
        wf.build([
          wf.step("double", {
            run: ({ ctx: app, next }) =>
              next(draft => {
                draft.n *= app.factor
              }),
          }),
        ]),
      ],
      ctx: () => ({ factor: 2, disposals: [] }),
    })
    expect(bound).toBeInstanceOf(PipeServer)
    await bound.start()
    server = bound

    const { run } = await bound.client.trigger("bound", { state: { n: 21 } })

    expect((await bound.client.waitForRun(run.id)).state).toEqual({ n: 42, trace: [] })
  })

  it("shares the server's resolved logger instance with server.api()", async () => {
    const pipes = createPipes()
    const wf = pipes.workflow({ id: "logged", state: CounterState, steps: ["only"] as const })
    server = new PipeServer({
      workflows: [wf.build([wf.step("only", { run: ({ next }) => next() })])],
      logger: { level: "silent" },
    })
    await server.start()
    const errorSpy = vi.spyOn(server.logger, "error")
    vi.spyOn(server.client, "listWorkflows").mockRejectedValueOnce(new Error("unexpected catalog crash"))
    const api = server.api({ allowUnauthenticated: true })

    const response = await api.request("/v1/workflows")

    expect(response.status).toBe(500)
    expect(errorSpy).toHaveBeenCalledWith(
      "Unhandled error while serving the Pipes API",
      expect.objectContaining({ error: "unexpected catalog crash" })
    )
  })

  it("serializes stop(); start() without awaiting and runs pending work on restart without yielding", async () => {
    const database = tempSqliteFile()
    const pipes = createPipes()
    const wf = pipes.workflow({ id: "restartable", state: CounterState, steps: ["only"] as const })
    const workflows = [wf.build([wf.step("only", { run: ({ next }) => next({ n: 7 }) })])]
    server = new PipeServer({ database, workflows, logger: { level: "silent" } })
    await server.start()

    // Trigger stop() and start() back-to-back without awaiting stop().
    const stopping = server.stop()
    const restarting = server.start()
    await Promise.all([stopping, restarting])

    expect(server.isRunning).toBe(true)
    const { run } = await server.client.trigger("restartable", { state: {} })
    const done = await server.client.waitForRun(run.id)
    expect(done).toMatchObject({ status: "completed", state: { n: 7 } })
    // The step executed on the first attempt without a spurious shutdown_yield sleeping row.
    expect((await server.client.listSteps(run.id)).data.map(s => s.status)).toEqual(["succeeded"])

    // Multi-step interleavings also settle in call order without orphaned resources.
    const s1 = server.stop()
    const r1 = server.start()
    const s2 = server.stop()
    await Promise.all([s1, r1, s2])
    expect(server.isRunning).toBe(false)

    const r2 = server.start()
    const s3 = server.stop()
    const r3 = server.start()
    await Promise.all([r2, s3, r3])
    expect(server.isRunning).toBe(true)
  })

  it("bounds worker drain on failed start() rollback when an in-flight step ignores abort", async () => {
    const started = Promise.withResolvers<void>()
    const hold = Promise.withResolvers<void>()
    let abortReason: unknown = null

    const pipes = createPipes()
    const wf = pipes.workflow({ id: "stubborn-rollback", state: CounterState, steps: ["hang"] as const })
    const blocker = createNetServer()
    await new Promise<void>(resolve => blocker.listen(0, "127.0.0.1", resolve))
    const { port } = blocker.address() as { port: number }
    const auth = { type: "bearer", token: "secret" } as const

    server = new PipeServer({
      workflows: [
        wf.build([
          wf.step("hang", {
            run: async ({ signal, next }) => {
              signal.addEventListener("abort", () => {
                abortReason = signal.reason
              })
              started.resolve()
              await hold.promise
              return next()
            },
          }),
        ]),
      ],
      http: { port, auth },
      worker: { shutdownMs: 120 },
      logger: { level: "silent" },
    })

    // Wrap api.listen so a step is deterministically in flight before the HTTP bind fails.
    const originalApi = server.api.bind(server)
    vi.spyOn(server, "api").mockImplementation(options => {
      const api = originalApi(options)
      const originalListen = api.listen.bind(api)
      vi.spyOn(api, "listen").mockImplementation(async listenOptions => {
        await server!.client.trigger("stubborn-rollback", { state: {} })
        await started.promise
        return originalListen(listenOptions)
      })
      return api
    })

    const beforeFail = Date.now()
    try {
      const failure = await server.start().catch((error: unknown) => error)
      const elapsedMs = Date.now() - beforeFail

      expectPipeError(failure, "http_listen_failed")
      expectPipeError(abortReason, "run_aborted")
      expect(abortReason).toMatchObject({ details: { reason: "shutdown" } })
      expect(elapsedMs).toBeLessThan(3000)
      expect(server.isRunning).toBe(false)
      expect(() => server!.client).toThrow(expect.objectContaining({ code: "server_not_started" }))
    } finally {
      hold.resolve()
      await new Promise<void>(resolve => blocker.close(() => resolve()))
    }
  })

  it("closes PipeApi listeners created via server.api() when server.stop() runs", async () => {
    const pipes = createPipes()
    const wf = pipes.workflow({ id: "api-tracked", state: CounterState, steps: ["only"] as const })
    server = new PipeServer({
      workflows: [wf.build([wf.step("only", { run: ({ next }) => next() })])],
      logger: { level: "silent" },
    })
    await server.start()

    const api = server.api({ allowUnauthenticated: true })
    await api.listen({ port: 0 })
    const url = api.address!.url
    expect((await fetch(`${url}/health`)).status).toBe(200)

    await server.stop()

    expect(api.address).toBeNull()
    await expect(fetch(`${url}/health`)).rejects.toThrow()
  })

  it("completes stop() and emits server:stopped even when logger.flush() fails", async () => {
    const pipes = createPipes()
    const wf = pipes.workflow({ id: "flush-fail", state: CounterState, steps: ["only"] as const })
    const events: string[] = []
    const logger = new LoggerClass({ level: "silent" })
    vi.spyOn(logger, "flush").mockImplementation(callback => {
      callback?.(new Error("stdout broken pipe"))
    })
    server = new PipeServer({
      workflows: [wf.build([wf.step("only", { run: ({ next }) => next() })])],
      logger,
      hooks: { "server:stopped": () => events.push("stopped") },
    })
    await server.start()

    await expect(server.stop()).resolves.toBeUndefined()
    expect(server.isRunning).toBe(false)
    expect(events).toEqual(["stopped"])
  })
})
