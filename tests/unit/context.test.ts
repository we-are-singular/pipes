import { resolve } from "node:path"
import { createNoopLogger, LoggerClass } from "@we-are-singular/logger"
import ts from "typescript"
import { describe, expect, expectTypeOf, it } from "vitest"
import { z } from "zod"
import {
  PipeClient,
  PipeError,
  PipeServer,
  defineContext,
  defineStep,
  defineWorkflow,
  type InferContext,
  type PipeContextDefinition,
  type PipeContextInput,
  type PipeCtxFactory,
  type PipeCtxInfo,
  type PipeServerCtxValue,
  type RegisteredAppCtx,
  type RegisteredStepMeta,
  type RegisteredWorkflowMeta,
} from "../../src/index.js"
import { isPipeContextDefinition } from "../../src/core/context.js"
import { ContextLifecycle } from "../../src/runtime/driver/context-lifecycle.js"
import { createTestServer, type TestPipeServer } from "../../src/testing/index.js"

interface SampleDb {
  readonly query: (sql: string) => Promise<readonly string[]>
}

function makeStepInfo(overrides: Partial<PipeCtxInfo> = {}): PipeCtxInfo {
  return {
    runId: "run-1",
    workflowId: "wf-1",
    stepId: "step-1",
    externalKey: "ext-1",
    signal: new AbortController().signal,
    logger: createNoopLogger(),
    ...overrides,
  }
}

describe("core/context & ContextLifecycle", () => {
  it("brands defineContext() across all 3 shapes and infers InferContext<T> cleanly", () => {
    const staticCtx = defineContext({ dbName: "sqlite", maxPool: 4 })
    expect(isPipeContextDefinition(staticCtx)).toBe(true)
    expectTypeOf(staticCtx).toEqualTypeOf<PipeContextDefinition<{ dbName: string; maxPool: number }>>()
    expectTypeOf<InferContext<typeof staticCtx>>().toEqualTypeOf<{ dbName: string; maxPool: number }>()

    const perStepSync = defineContext(({ runId, signal }) => ({
      runId,
      aborted: signal.aborted,
    }))
    expect(isPipeContextDefinition(perStepSync)).toBe(true)
    expectTypeOf<InferContext<typeof perStepSync>>().toEqualTypeOf<{ runId: string; aborted: boolean }>()

    const perStepAsync = defineContext(async ({ stepId, logger }) => ({
      stepId,
      hasLogger: logger instanceof LoggerClass,
    }))
    expectTypeOf<InferContext<typeof perStepAsync>>().toEqualTypeOf<{ stepId: string; hasLogger: boolean }>()

    const twoTierAsync = defineContext(async ({ logger }) => {
      logger.debug("initializing shared db")
      const db: SampleDb = { query: async () => [] }
      return ({ signal, runId }) => ({ db, signal, runId })
    })
    expectTypeOf<InferContext<typeof twoTierAsync>>().toEqualTypeOf<{
      db: SampleDb
      signal: AbortSignal
      runId: string
    }>()

    // Raw function inference on InferContext<T> without defineContext wrapper.
    const rawTwoTier = async () => async (_info: PipeCtxInfo) => ({ token: "abc" })
    expectTypeOf<InferContext<typeof rawTwoTier>>().toEqualTypeOf<{ token: string }>()

    // Two-tier defineContext returning Object.assign(innerFn, { async [Symbol.asyncDispose]() {} })
    // must keep TAppCtx unwidened (no function signature or asyncDispose leaked into TAppCtx).
    const twoTierAssigned = defineContext(async () => {
      const db: SampleDb = { query: async () => [] }
      return Object.assign((info: PipeCtxInfo) => ({ db, runId: info.runId }), {
        async [Symbol.asyncDispose]() {},
      })
    })
    expectTypeOf(twoTierAssigned).toEqualTypeOf<PipeContextDefinition<{ db: SampleDb; runId: string }>>()
    expectTypeOf<InferContext<typeof twoTierAssigned>>().toEqualTypeOf<{ db: SampleDb; runId: string }>()

    const syncTwoTierAssigned = defineContext(() => {
      const db: SampleDb = { query: async () => [] }
      return Object.assign(async (info: PipeCtxInfo) => ({ db, stepId: info.stepId }), {
        async [Symbol.asyncDispose]() {},
      })
    })
    expectTypeOf(syncTwoTierAssigned).toEqualTypeOf<PipeContextDefinition<{ db: SampleDb; stepId: string }>>()
    expectTypeOf<InferContext<typeof syncTwoTierAssigned>>().toEqualTypeOf<{ db: SampleDb; stepId: string }>()

    const rawTwoTierAssigned = async () =>
      Object.assign((info: PipeCtxInfo) => ({ runId: info.runId }), {
        async [Symbol.asyncDispose]() {},
      })
    expectTypeOf<InferContext<typeof rawTwoTierAssigned>>().toEqualTypeOf<{ runId: string }>()

    // Explicit `defineContext<DomainCtx>(...)` accepts `[Symbol.asyncDispose]()` on returned objects
    // without requiring `[Symbol.asyncDispose]` on the domain interface itself.
    interface ExplicitDomainCtx {
      readonly db: SampleDb
      readonly runId: string
    }
    const explicitStatic = defineContext<ExplicitDomainCtx>({
      db: { query: async () => [] },
      runId: "static",
      async [Symbol.asyncDispose]() {},
    })
    const explicitPerStep = defineContext<ExplicitDomainCtx>(({ runId }) => ({
      db: { query: async () => [] },
      runId,
      async [Symbol.asyncDispose]() {},
    }))
    const explicitTwoTier = defineContext<ExplicitDomainCtx>(async () => {
      const db: SampleDb = { query: async () => [] }
      return Object.assign(
        ({ runId }: PipeCtxInfo) => ({
          db,
          runId,
          async [Symbol.asyncDispose]() {},
        }),
        { async [Symbol.asyncDispose]() {} }
      )
    })
    expectTypeOf<InferContext<typeof explicitStatic>>().toEqualTypeOf<ExplicitDomainCtx>()
    expectTypeOf<InferContext<typeof explicitPerStep>>().toEqualTypeOf<ExplicitDomainCtx>()
    expectTypeOf<InferContext<typeof explicitTwoTier>>().toEqualTypeOf<ExplicitDomainCtx>()

    // Unaugmented PipeRegister defaults RegisteredAppCtx to Record<string, never>,
    // and RegisteredWorkflowMeta / RegisteredStepMeta to Readonly<Record<string, unknown>>.
    expectTypeOf<RegisteredAppCtx>().toEqualTypeOf<Record<string, never>>()
    expectTypeOf<RegisteredWorkflowMeta>().toEqualTypeOf<Readonly<Record<string, unknown>>>()
    expectTypeOf<RegisteredStepMeta>().toEqualTypeOf<Readonly<Record<string, unknown>>>()

    expect(() => defineContext(null as unknown as Record<string, unknown>)).toThrow(PipeError)
    expect(() => defineContext("invalid" as unknown as Record<string, unknown>)).toThrow(
      expect.objectContaining({ code: "definition_error" })
    )
  })

  it("handles static context objects without per-step disposal and disposes once on close()", async () => {
    let disposeCount = 0
    const shared = {
      tag: "shared",
      async [Symbol.asyncDispose]() {
        disposeCount += 1
      },
    }
    const lifecycle = new ContextLifecycle(defineContext(shared), createNoopLogger())

    const first = await lifecycle.acquire(makeStepInfo({ stepId: "a" }))
    const second = await lifecycle.acquire(makeStepInfo({ stepId: "b" }))

    expect(first).toEqual({ value: shared, disposePerStep: false })
    expect(second).toEqual({ value: shared, disposePerStep: false })
    expect(disposeCount).toBe(0)

    await lifecycle.close({ disposeStatic: false })
    expect(disposeCount).toBe(0)

    await lifecycle.close()
    expect(disposeCount).toBe(1)
  })

  it("rejects class constructors and callable factory return values at compile time", () => {
    class ServiceClass {
      readonly value = 1
    }
    abstract class AbstractService {
      abstract readonly value: number
    }

    const checkRejections = () => {
      // @ts-expect-error construct-only class constructor is not a valid static context object
      const c1 = defineContext(ServiceClass)
      // @ts-expect-error abstract class constructor is not a valid static context object
      const c2 = defineContext(AbstractService)
      // @ts-expect-error per-step factory cannot return a class constructor
      const c3 = defineContext(() => ServiceClass)
      // @ts-expect-error async per-step factory cannot return a class constructor
      const c4 = defineContext(async () => ServiceClass)
      // @ts-expect-error two-tier inner factory cannot return a class constructor
      const c5 = defineContext(async () => () => ServiceClass)
      // @ts-expect-error per-step factory cannot return a callable object whose return type is non-object
      const c6 = defineContext(() => Object.assign(() => {}, { tag: "callable" }))
      // @ts-expect-error two-tier inner factory cannot return a callable function
      const c7 = defineContext(async () => () => Object.assign(() => ({ ok: true }), { tag: "callable" }))
      // @ts-expect-error three-level nested function is not a valid context object
      const c8 = defineContext(async () => () => () => ({ ok: true }))
      return [c1, c2, c3, c4, c5, c6, c7, c8]
    }
    expect(checkRejections).toBeTypeOf("function")
  })

  it("disposes in-flight probe resources and rejects acquire() with server_stopping when close() runs mid-probe", async () => {
    // Two-tier probe interrupted by close(): inner closure is disposed and NEVER invoked.
    const twoTierGate = Promise.withResolvers<void>()
    let twoTierDisposed = 0
    let innerInvocations = 0
    const twoTierLifecycle = new ContextLifecycle(
      defineContext(async () => {
        await twoTierGate.promise
        const inner = () => {
          innerInvocations += 1
          return { ok: true }
        }
        return Object.assign(inner, {
          async [Symbol.asyncDispose]() {
            twoTierDisposed += 1
          },
        })
      }),
      createNoopLogger()
    )

    const initiator = twoTierLifecycle.acquire(makeStepInfo({ runId: "r1", stepId: "s1" }))
    const waiter = twoTierLifecycle.acquire(makeStepInfo({ runId: "r2", stepId: "s1" }))
    const closing = twoTierLifecycle.close()
    twoTierGate.resolve()

    const [initiatorOutcome, waiterOutcome] = await Promise.allSettled([initiator, waiter])
    await closing

    expect(twoTierDisposed).toBe(1)
    expect(innerInvocations).toBe(0)
    expect(initiatorOutcome.status).toBe("rejected")
    expect(initiatorOutcome.status === "rejected" && initiatorOutcome.reason).toMatchObject({
      code: "server_stopping",
    })
    expect(waiterOutcome.status).toBe("rejected")
    expect(waiterOutcome.status === "rejected" && waiterOutcome.reason).toMatchObject({
      code: "server_stopping",
    })

    // Per-step probe interrupted by close(): created resource is disposed and never handed to the step.
    const perStepGate = Promise.withResolvers<void>()
    let perStepDisposed = 0
    const perStepLifecycle = new ContextLifecycle(
      defineContext(async () => {
        await perStepGate.promise
        return {
          tag: "ephemeral",
          async [Symbol.asyncDispose]() {
            perStepDisposed += 1
          },
        }
      }),
      createNoopLogger()
    )

    const perStepAcquire = perStepLifecycle.acquire(makeStepInfo({ runId: "r3", stepId: "s1" }))
    const perStepClose = perStepLifecycle.close()
    perStepGate.resolve()

    const perStepErr = await perStepAcquire.catch((error: unknown) => error)
    await perStepClose

    expect(perStepDisposed).toBe(1)
    expect(perStepErr).toBeInstanceOf(PipeError)
    expect(perStepErr).toMatchObject({ code: "server_stopping" })
  })

  it("invokes 1-level per-step factories once per step attempt even under concurrent first steps", async () => {
    const calls: string[] = []
    const factory = defineContext(async ({ runId, stepId }) => {
      calls.push(`${runId}:${stepId}`)
      await new Promise(r => setTimeout(r, 15))
      return { tag: `${runId}:${stepId}` }
    })
    const lifecycle = new ContextLifecycle(factory, createNoopLogger())

    const [a, b] = await Promise.all([
      lifecycle.acquire(makeStepInfo({ runId: "run-a", stepId: "s1" })),
      lifecycle.acquire(makeStepInfo({ runId: "run-b", stepId: "s1" })),
    ])
    const c = await lifecycle.acquire(makeStepInfo({ runId: "run-a", stepId: "s2" }))

    expect(a).toEqual({ value: { tag: "run-a:s1" }, disposePerStep: true })
    expect(b).toEqual({ value: { tag: "run-b:s1" }, disposePerStep: true })
    expect(c).toEqual({ value: { tag: "run-a:s2" }, disposePerStep: true })
    expect(calls).toEqual(["run-a:s1", "run-b:s1", "run-a:s2"])
  })

  it("runs 2-level outer setup once under singleflight, passes server.logger, and resets + disposes on close()", async () => {
    const serverLogger = new LoggerClass({ level: "silent" })
    const seenOuterLoggers: LoggerClass[] = []
    let outerRuns = 0
    let innerDisposals = 0
    const innerCalls: string[] = []

    const twoTier = defineContext(async ({ logger }) => {
      outerRuns += 1
      seenOuterLoggers.push(logger)
      const generation = outerRuns
      await new Promise(r => setTimeout(r, 25))
      const inner = ({ runId, stepId, signal }: PipeCtxInfo) => {
        innerCalls.push(`gen${generation}:${runId}:${stepId}`)
        return { generation, runId, stepId, aborted: signal.aborted }
      }
      Object.assign(inner, {
        async [Symbol.asyncDispose]() {
          innerDisposals += 1
        },
      })
      return inner
    })

    const lifecycle = new ContextLifecycle(twoTier, serverLogger)

    // Three concurrent step attempts share one outer initialization.
    const [r1, r2, r3] = await Promise.all([
      lifecycle.acquire(makeStepInfo({ runId: "r1", stepId: "a" })),
      lifecycle.acquire(makeStepInfo({ runId: "r2", stepId: "a" })),
      lifecycle.acquire(makeStepInfo({ runId: "r3", stepId: "b" })),
    ])

    expect(outerRuns).toBe(1)
    expect(seenOuterLoggers).toEqual([serverLogger])
    expect(r1).toEqual({ value: { generation: 1, runId: "r1", stepId: "a", aborted: false }, disposePerStep: true })
    expect(r2).toEqual({ value: { generation: 1, runId: "r2", stepId: "a", aborted: false }, disposePerStep: true })
    expect(r3).toEqual({ value: { generation: 1, runId: "r3", stepId: "b", aborted: false }, disposePerStep: true })
    expect(innerDisposals).toBe(0)

    // Shutdown resets cached closure and disposes the inner factory function.
    await lifecycle.close()
    expect(innerDisposals).toBe(1)

    // Next start/stop cycle re-runs outer setup cleanly.
    const restarted = await lifecycle.acquire(makeStepInfo({ runId: "r4", stepId: "a" }))
    expect(outerRuns).toBe(2)
    expect(restarted).toEqual({
      value: { generation: 2, runId: "r4", stepId: "a", aborted: false },
      disposePerStep: true,
    })
    expect(innerCalls).toHaveLength(4)

    await lifecycle.close()
    expect(innerDisposals).toBe(2)
  })

  it("disposes outer resources attached via returned Object.assign(innerFn, { [Symbol.asyncDispose] }) on close()", async () => {
    let poolDisposals = 0
    const twoTier = defineContext(async () => {
      const db: SampleDb = { query: async () => ["row-1"] }
      return Object.assign((info: PipeCtxInfo) => ({ db, runId: info.runId }), {
        async [Symbol.asyncDispose]() {
          poolDisposals += 1
        },
      })
    })

    expectTypeOf<InferContext<typeof twoTier>>().toEqualTypeOf<{ db: SampleDb; runId: string }>()

    const lifecycle = new ContextLifecycle(twoTier, createNoopLogger())
    const acquired = await lifecycle.acquire(makeStepInfo({ runId: "run-99" }))
    expect(acquired.disposePerStep).toBe(true)
    expect(acquired.value).toMatchObject({ runId: "run-99" })
    expect(poolDisposals).toBe(0)

    await lifecycle.close()
    expect(poolDisposals).toBe(1)
  })

  it("preserves TAppCtx and typeof server inference when passing union PipeContextDefinition | PipeContextInput", () => {
    interface ReleaseContext {
      readonly repo: string
      readonly db: SampleDb
    }

    const ReleaseState = z.object({
      tag: z.string(),
      artifacts: z.array(z.string()).default([]),
    })

    const releaseStep = defineStep<z.infer<typeof ReleaseState>, ReleaseContext>()
    const prepareStep = releaseStep({
      id: "prepare",
      run: async ({ ctx }) => ctx.db.query(ctx.repo),
      pipe: ({ output, next }) => next({ artifacts: [...output] }),
    })
    const releaseWorkflow = defineWorkflow({
      id: "release-pipeline",
      state: ReleaseState,
      steps: [prepareStep],
    })

    const defaultCtx = defineContext<ReleaseContext>({
      repo: "we-are-singular/pipes",
      db: { query: async () => ["v1.0.0"] },
    })

    // Exact wrapper factory pattern from blind-dev-2 (#22):
    const createWorker = (opts: { ctx?: PipeContextDefinition<ReleaseContext> | PipeContextInput<ReleaseContext> }) => {
      const ctx = opts.ctx ?? defaultCtx
      return new PipeServer({ workflows: [releaseWorkflow], ctx })
    }

    type ReleaseWorkerServer = ReturnType<typeof createWorker>
    expectTypeOf<ReleaseWorkerServer>().toEqualTypeOf<PipeServer<ReleaseContext, readonly [typeof releaseWorkflow]>>()

    const httpClient = PipeClient.http<ReleaseWorkerServer>({ baseUrl: "http://127.0.0.1:3000/v1" })
    expectTypeOf(httpClient).toEqualTypeOf<PipeClient<readonly [typeof releaseWorkflow]>>()

    // Also verify createTestServer, PipeContextInput, PipeCtxFactory, PipeServerCtxValue, and raw shapes.
    const createTestWorker = (opts: {
      ctx?: PipeContextDefinition<ReleaseContext> | PipeContextInput<ReleaseContext>
    }) => createTestServer({ workflows: [releaseWorkflow], ctx: opts.ctx ?? defaultCtx })
    expectTypeOf<Awaited<ReturnType<typeof createTestWorker>>>().toEqualTypeOf<
      TestPipeServer<ReleaseContext, readonly [typeof releaseWorkflow]>
    >()

    const checkAllCtxInputs = (
      rawInput: PipeContextInput<ReleaseContext>,
      factoryInput: PipeCtxFactory<ReleaseContext>,
      serverCtxValue: PipeServerCtxValue<ReleaseContext>
    ) => {
      const s1 = new PipeServer({ workflows: [releaseWorkflow], ctx: rawInput })
      const s2 = new PipeServer({ workflows: [releaseWorkflow], ctx: factoryInput })
      const s3 = new PipeServer({ workflows: [releaseWorkflow], ctx: serverCtxValue })
      const s4 = new PipeServer({
        workflows: [releaseWorkflow],
        ctx: async () =>
          Object.assign(
            (_info: PipeCtxInfo) => ({
              repo: "pipes",
              db: { query: async () => [] },
            }),
            { async [Symbol.asyncDispose]() {} }
          ),
      })
      expectTypeOf(s1).toEqualTypeOf<PipeServer<ReleaseContext, readonly [typeof releaseWorkflow]>>()
      expectTypeOf(s2).toEqualTypeOf<PipeServer<ReleaseContext, readonly [typeof releaseWorkflow]>>()
      expectTypeOf(s3).toEqualTypeOf<PipeServer<ReleaseContext, readonly [typeof releaseWorkflow]>>()
      expectTypeOf(s4).toEqualTypeOf<PipeServer<ReleaseContext, readonly [typeof releaseWorkflow]>>()

      // Functions are excluded from the static-object branch of PipeContextInput.
      const badWrongCtx = new PipeServer({
        workflows: [releaseWorkflow],
        // @ts-expect-error ctx missing required `db` property of ReleaseContext
        ctx: () => ({ repo: "pipes" }),
      })
      const badWrongUnion = new PipeServer({
        workflows: [releaseWorkflow],
        // @ts-expect-error wrong static ctx object
        ctx: { repo: "pipes" },
      })
      return [s1, s2, s3, s4, badWrongCtx, badWrongUnion]
    }

    const server = createWorker({})
    expect(server).toBeInstanceOf(PipeServer)
    expect(checkAllCtxInputs).toBeTypeOf("function")
  })

  it("clears rejected 2-level outer setup from singleflight cache so concurrent waiters and retries recover", async () => {
    let outerAttempts = 0
    const flakyTwoTier = defineContext(async () => {
      outerAttempts += 1
      const current = outerAttempts
      await new Promise(r => setTimeout(r, 20))
      if (current === 1) {
        throw new Error("transient secret-store outage")
      }
      return ({ runId, stepId }: PipeCtxInfo) => ({ attemptInitialized: current, tag: `${runId}:${stepId}` })
    })

    const lifecycle = new ContextLifecycle(flakyTwoTier, createNoopLogger())

    // Launch initiator + concurrent waiter together: initiator receives the attempt-1 rejection,
    // while the concurrent waiter observes `!settled.ok` and immediately re-probes (attempt 2) and succeeds.
    const [firstOutcome, secondOutcome] = await Promise.allSettled([
      lifecycle.acquire(makeStepInfo({ runId: "r1", stepId: "s1" })),
      lifecycle.acquire(makeStepInfo({ runId: "r2", stepId: "s1" })),
    ])

    expect(firstOutcome.status).toBe("rejected")
    expect(firstOutcome.status === "rejected" && (firstOutcome.reason as Error).message).toBe(
      "transient secret-store outage"
    )
    expect(secondOutcome).toEqual({
      status: "fulfilled",
      value: { value: { attemptInitialized: 2, tag: "r2:s1" }, disposePerStep: true },
    })

    // A subsequent retry of r1 now uses the cached attempt-2 inner closure without re-running outer setup.
    const retried = await lifecycle.acquire(makeStepInfo({ runId: "r1", stepId: "s1" }))
    expect(outerAttempts).toBe(2)
    expect(retried).toEqual({
      value: { attemptInitialized: 2, tag: "r1:s1" },
      disposePerStep: true,
    })
  })

  it("throws PipeError(definition_error) if a 2-level outer function accesses any per-step property", async () => {
    const forbiddenProps = ["signal", "runId", "stepId", "workflowId", "externalKey"] as const

    for (const prop of forbiddenProps) {
      let cleanedUpInner = false
      const broken = defineContext(info => {
        expect(info[prop]).toBeDefined()
        const inner = () => ({ ok: true })
        Object.assign(inner, {
          async [Symbol.asyncDispose]() {
            cleanedUpInner = true
          },
        })
        return inner
      })
      const lifecycle = new ContextLifecycle(broken, createNoopLogger())
      const err = await lifecycle.acquire(makeStepInfo()).catch((e: unknown) => e)
      expect(err, `prop=${prop}`).toBeInstanceOf(PipeError)
      expect(err, `prop=${prop}`).toMatchObject({ code: "definition_error" })
      expect(cleanedUpInner, `prop=${prop}`).toBe(true)
    }
  })

  it("supports ambient PipeRegister module augmentation via TypeScript declaration merging", () => {
    const indexPath = resolve(import.meta.dirname, "../../src/index.ts")
    const virtualTestPath = resolve(import.meta.dirname, "./__virtual_pipe_register_check__.ts")

    const virtualSource = `
      import { z } from "zod"
      import {
        PipeClient,
        PipeServer,
        defineContext,
        defineStep,
        defineWorkflow,
        type InferContext,
        type PipeContextDefinition,
        type PipeContextInput,
        type PipeCtxInfo,
      } from "../../src/index.js"

      export const appCtx = defineContext(async () => {
        const tenant = "acme"
        return Object.assign(
          (info: PipeCtxInfo) => ({ tenant, aborted: info.signal.aborted }),
          { async [Symbol.asyncDispose]() {} }
        )
      })

      declare module "../../src/index.js" {
        interface PipeRegister {
          ctx: InferContext<typeof appCtx>
          meta: { readonly team: string; readonly tier?: "p1" | "p2" }
          stepMeta: { readonly phase: "ingest" | "publish"; readonly owner?: string }
        }
      }

      const State = z.object({ out: z.string().optional() })
      const step = defineStep<z.infer<typeof State>>()

      const s1 = step({
        id: "s1",
        meta: { phase: "ingest", owner: "platform" },
        run: ({ ctx }) => {
          const t: string = ctx.tenant
          const a: boolean = ctx.aborted
          return \`\${t}:\${a}\`
        },
        pipe: ({ output, next }) => next({ out: output }),
      })

      export const wfA = defineWorkflow({
        id: "wf-a",
        state: State,
        meta: { team: "editorial", tier: "p1" },
        steps: [s1],
      })
      export const wfB = defineWorkflow({
        id: "wf-b",
        state: State,
        meta: { team: "growth" },
        steps: ({ step: inline }) => [
          inline("only", {
            meta: { phase: "publish" },
            run: ({ ctx }) => ctx.tenant,
            pipe: ({ output, done }) => done({ out: output }),
          }),
        ],
      })

      export const okServer = new PipeServer({ workflows: [wfA, wfB], ctx: appCtx })

      type AppCtx = InferContext<typeof appCtx>
      export function createWorker(opts: {
        ctx?: PipeContextDefinition<AppCtx> | PipeContextInput<AppCtx>
      }) {
        const ctx = opts.ctx ?? appCtx
        return new PipeServer({ workflows: [wfA, wfB], ctx })
      }
      type WorkerServer = ReturnType<typeof createWorker>
      export const remoteClient = PipeClient.http<WorkerServer>({ baseUrl: "http://127.0.0.1:3000/v1" })
      export const triggerPromise = remoteClient.trigger("wf-a")

      export async function verifyMetaFlow() {
        const list = await remoteClient.listWorkflows()
        const firstTeam: string | undefined = list[0]?.meta?.team
        const firstTier: "p1" | "p2" | undefined = list[0]?.meta?.tier
        const detail = await remoteClient.getWorkflow("wf-a")
        const detailTeam: string | undefined = detail.meta?.team
        const firstStepPhase: "ingest" | "publish" | undefined = detail.graph.steps[0]?.meta?.phase
        return [firstTeam, firstTier, detailTeam, firstStepPhase]
      }

      export const badWfMeta = defineWorkflow({
        id: "wf-bad-meta",
        state: State,
        // @ts-expect-error meta.team must be a string per augmented PipeRegister.meta
        meta: { team: 42 },
        steps: [s1],
      })

      export const badStepMeta = step({
        id: "s-bad-meta",
        // @ts-expect-error meta.phase must be "ingest" | "publish" per augmented PipeRegister.stepMeta
        meta: { phase: "invalid-phase" },
        run: () => {},
      })

      // @ts-expect-error omitting ctx when PipeRegister defines non-empty ctx must fail compile-time check
      export const badServer = new PipeServer({ workflows: [wfA] })
    `

    const parsedConfig = ts.readConfigFile(resolve(import.meta.dirname, "../../tsconfig.json"), ts.sys.readFile)
    const compilerOptions = ts.parseJsonConfigFileContent(
      parsedConfig.config,
      ts.sys,
      resolve(import.meta.dirname, "../..")
    ).options

    const defaultHost = ts.createCompilerHost(compilerOptions)
    const customHost: ts.CompilerHost = {
      ...defaultHost,
      fileExists: fileName => (resolve(fileName) === virtualTestPath ? true : defaultHost.fileExists(fileName)),
      readFile: fileName => (resolve(fileName) === virtualTestPath ? virtualSource : defaultHost.readFile(fileName)),
      getSourceFile: (fileName, languageVersion, onError, shouldCreateNewSourceFile) => {
        if (resolve(fileName) === virtualTestPath) {
          return ts.createSourceFile(fileName, virtualSource, languageVersion)
        }
        return defaultHost.getSourceFile(fileName, languageVersion, onError, shouldCreateNewSourceFile)
      },
    }

    const program = ts.createProgram([indexPath, virtualTestPath], compilerOptions, customHost)
    const diagnostics = ts.getPreEmitDiagnostics(program, program.getSourceFile(virtualTestPath))
    const formatted = diagnostics.map(d => ts.flattenDiagnosticMessageText(d.messageText, "\n"))

    expect(formatted).toEqual([])
  })
})
