import { describe, expect, expectTypeOf, it } from "vitest"
import { z } from "zod"
import {
  type PipeApi,
  PipeClient,
  PipeServer,
  defineContext,
  defineWorkflow,
  type DeepReadonly,
  type InferSignalPayload,
  type InferWorkflowState,
  type InferWorkflowStateInput,
  type OwnedPipeClient,
  type Page,
  type PipeRun,
} from "../../src/index.js"
import type { TestPipeServer } from "../../src/testing/index.js"

const OrderState = z.object({
  orderId: z.string(),
  amountCents: z.number(),
  paid: z.boolean().default(false),
  tags: z.array(z.string()).default([]),
})
type OrderIn = z.input<typeof OrderState>
type OrderOut = z.infer<typeof OrderState>

const ThreeDsSignal = z.object({
  challengeToken: z.string(),
  verified: z.boolean().default(true),
})
type ThreeDsIn = z.input<typeof ThreeDsSignal>

const TicketState = z.object({
  ticketId: z.string(),
  priority: z.enum(["low", "high"]).default("low"),
  resolved: z.boolean().default(false),
})
type TicketIn = z.input<typeof TicketState>
type TicketOut = z.infer<typeof TicketState>

const orderWorkflow = defineWorkflow({
  id: "order-flow",
  state: OrderState,
  signals: { payment_3ds: ThreeDsSignal },
  steps: ({ step }) => [
    step("charge", { run: ({ waitFor }) => waitFor("payment_3ds") }),
    step("ship", { run: ({ done }) => done({ paid: true }) }),
  ],
})

const ticketWorkflow = defineWorkflow({
  id: "support-triage",
  state: TicketState,
  steps: ({ step }) => [
    step("intake", { run: ({ next }) => next() }),
    step("draft", { run: ({ next }) => next() }),
    step("resolve", { run: ({ done }) => done({ resolved: true }) }),
  ],
})

const workflows = [orderWorkflow, ticketWorkflow] as const

const workerCtx = defineContext(() => ({ region: "eu-west-1" }))
const workerServer = new PipeServer({ workflows, ctx: workerCtx })
type WorkerServer = typeof workerServer

describe("PipeClient, PipeServer, PipeApi, and TestPipeServer strong typing", () => {
  it("types PipeClient.http<WorkerServer>() identically to server.client, PipeApi, and PipeClient.open()", () => {
    const httpFromServer = PipeClient.http<WorkerServer>({ baseUrl: "http://127.0.0.1:3000/v1" })
    const httpFromTuple = PipeClient.http<typeof workflows>({ baseUrl: "http://127.0.0.1:3000/v1" })
    const httpFromSingle = PipeClient.http<typeof orderWorkflow>({ baseUrl: "http://127.0.0.1:3000/v1" })
    const untypedHttp = PipeClient.http({ baseUrl: "http://127.0.0.1:3000/v1" })

    expectTypeOf(httpFromServer).toEqualTypeOf<PipeClient<typeof workflows>>()
    expectTypeOf(httpFromTuple).toEqualTypeOf<PipeClient<typeof workflows>>()
    expectTypeOf(httpFromSingle).toEqualTypeOf<PipeClient<readonly [typeof orderWorkflow]>>()
    expectTypeOf<WorkerServer["client"]>().toEqualTypeOf<PipeClient<typeof workflows>>()

    // PipeApi & PipeClient.open inference
    type OpenedApi = Awaited<ReturnType<typeof PipeApi.open<typeof workflows>>>
    expectTypeOf<ReturnType<typeof PipeClient.http<OpenedApi>>>().toEqualTypeOf<PipeClient<typeof workflows>>()
    type OpenedClient = Awaited<ReturnType<typeof PipeClient.open<typeof workflows>>>
    expectTypeOf<OpenedClient>().toEqualTypeOf<OwnedPipeClient<typeof workflows>>()

    // TestPipeServer inference
    type TypedTestServer = TestPipeServer<{ region: string }, typeof workflows>
    expectTypeOf<TypedTestServer["client"]>().toEqualTypeOf<PipeClient<typeof workflows>>()

    // Verify per-method return types & parameter narrowing on `httpFromServer`:
    const verifyTypedCalls = async (client: typeof httpFromServer) => {
      // 1. trigger: accepts Zod input (defaults optional!) and narrows returned run state & step union
      const orderTriggered = await client.trigger("order-flow", {
        state: { orderId: "ord_1", amountCents: 2500 },
        startAt: "charge",
      })
      expectTypeOf(orderTriggered.run).toEqualTypeOf<PipeRun<OrderOut, "charge" | "ship">>()
      expectTypeOf(orderTriggered.run.state).toEqualTypeOf<DeepReadonly<OrderOut>>()
      expectTypeOf(orderTriggered.run.currentStep).toEqualTypeOf<"charge" | "ship" | null>()

      // 2. listRuns({ workflowId }) narrows Page run type and step filter
      const orderPage = await client.listRuns({ workflowId: "order-flow", step: "ship" })
      expectTypeOf(orderPage).toEqualTypeOf<Page<PipeRun<OrderOut, "charge" | "ship">>>()

      const allPage = await client.listRuns({ status: "running" })
      expectTypeOf(allPage).toEqualTypeOf<
        Page<PipeRun<OrderOut, "charge" | "ship"> | PipeRun<TicketOut, "intake" | "draft" | "resolve">>
      >()

      // 3. getRun & waitForRun
      const narrowedOrder = await client.getRun<"order-flow">("run_1")
      expectTypeOf(narrowedOrder).toEqualTypeOf<PipeRun<OrderOut, "charge" | "ship">>()

      const waitedTicket = await client.waitForRun<"support-triage">("run_2", {
        until: run => run.currentStep === "resolve" && run.state.resolved,
      })
      expectTypeOf(waitedTicket).toEqualTypeOf<PipeRun<TicketOut, "intake" | "draft" | "resolve">>()

      // 4. getWorkflow & getWorkflowSummary
      await client.getWorkflow("order-flow")
      await client.getWorkflowSummary("support-triage")

      // 5. signal: declared signal validates payload type; ad-hoc signal allows unknown JSON payload
      await client.signal("run_1", "payment_3ds", { challengeToken: "tok_123" }, { goto: "ship" })
      await client.signal("run_2", "ad_hoc_signal", { custom: 42 })

      // Negative compile-time assertions:
      // @ts-expect-error unknown workflow id on trigger
      await client.trigger("nonexistent", { state: {} })

      // @ts-expect-error missing required state field amountCents on order-flow
      await client.trigger("order-flow", { state: { orderId: "ord_1" } })

      // @ts-expect-error invalid startAt step for order-flow
      await client.trigger("order-flow", { state: { orderId: "ord_1", amountCents: 100 }, startAt: "intake" })

      // @ts-expect-error unknown workflow id on getWorkflow
      await client.getWorkflow("nonexistent")

      // @ts-expect-error unknown workflow id on listRuns
      await client.listRuns({ workflowId: "nonexistent" })

      // @ts-expect-error step "intake" does not belong to "order-flow"
      await client.listRuns({ workflowId: "order-flow", step: "intake" })

      // @ts-expect-error invalid payload for declared signal payment_3ds
      await client.signal("run_1", "payment_3ds", { challengeToken: 12345 })

      // @ts-expect-error invalid goto step in signal options
      await client.signal("run_1", "payment_3ds", { challengeToken: "ok" }, { goto: "unknown-step" })
    }

    // Verify unparameterized fallback behavior:
    const verifyUntypedFallback = async (plain: PipeClient) => {
      const triggered = await plain.trigger("any-workflow", { state: { dynamic: true }, startAt: "any-step" })
      expectTypeOf(triggered.run).toEqualTypeOf<PipeRun<Record<string, unknown>, string>>()
      const run = await plain.getRun("run_1")
      expectTypeOf(run).toEqualTypeOf<PipeRun<Record<string, unknown>, string>>()
      const listed = await plain.listRuns({ workflowId: "any-workflow" })
      expectTypeOf(listed).toEqualTypeOf<Page<PipeRun<Record<string, unknown>, string>>>()
    }

    expect(untypedHttp).toBeDefined()
    expect(verifyTypedCalls).toBeTypeOf("function")
    expect(verifyUntypedFallback).toBeTypeOf("function")
  })

  it("exports InferWorkflowStateInput, InferWorkflowState, and InferSignalPayload across all TSource shapes", () => {
    type OpenedApi = Awaited<ReturnType<typeof PipeApi.open<typeof workflows>>>
    type OpenedClient = Awaited<ReturnType<typeof PipeClient.open<typeof workflows>>>
    type TypedTestServer = TestPipeServer<{ region: string }, typeof workflows>

    // From PipeServer (typeof workerServer)
    expectTypeOf<InferWorkflowStateInput<WorkerServer, "order-flow">>().toEqualTypeOf<OrderIn>()
    expectTypeOf<InferWorkflowStateInput<WorkerServer, "support-triage">>().toEqualTypeOf<TicketIn>()
    expectTypeOf<InferWorkflowState<WorkerServer, "order-flow">>().toEqualTypeOf<DeepReadonly<OrderOut>>()
    expectTypeOf<InferWorkflowState<WorkerServer, "support-triage">>().toEqualTypeOf<DeepReadonly<TicketOut>>()
    expectTypeOf<InferSignalPayload<WorkerServer, "payment_3ds">>().toEqualTypeOf<ThreeDsIn>()
    expectTypeOf<InferSignalPayload<WorkerServer, "ad_hoc">>().toEqualTypeOf<unknown>()

    // Default TId unions across all workflows in TSource (and resolves directly for single-workflow sources)
    expectTypeOf<InferWorkflowStateInput<WorkerServer>>().toEqualTypeOf<OrderIn | TicketIn>()
    expectTypeOf<InferWorkflowState<WorkerServer>>().toEqualTypeOf<DeepReadonly<OrderOut> | DeepReadonly<TicketOut>>()
    expectTypeOf<InferWorkflowStateInput<typeof orderWorkflow>>().toEqualTypeOf<OrderIn>()
    expectTypeOf<InferWorkflowState<typeof orderWorkflow>>().toEqualTypeOf<DeepReadonly<OrderOut>>()
    expectTypeOf<InferSignalPayload<typeof orderWorkflow, "payment_3ds">>().toEqualTypeOf<ThreeDsIn>()

    // Equivalent unwrapping across PipeApi, OwnedPipeClient, PipeClient, TestPipeServer, and workflow tuple
    expectTypeOf<InferWorkflowStateInput<OpenedApi, "order-flow">>().toEqualTypeOf<OrderIn>()
    expectTypeOf<InferWorkflowState<OpenedApi, "order-flow">>().toEqualTypeOf<DeepReadonly<OrderOut>>()
    expectTypeOf<InferSignalPayload<OpenedApi, "payment_3ds">>().toEqualTypeOf<ThreeDsIn>()

    expectTypeOf<InferWorkflowStateInput<OpenedClient, "order-flow">>().toEqualTypeOf<OrderIn>()
    expectTypeOf<InferWorkflowState<OpenedClient, "order-flow">>().toEqualTypeOf<DeepReadonly<OrderOut>>()
    expectTypeOf<InferSignalPayload<OpenedClient, "payment_3ds">>().toEqualTypeOf<ThreeDsIn>()

    expectTypeOf<InferWorkflowStateInput<PipeClient<typeof workflows>, "order-flow">>().toEqualTypeOf<OrderIn>()
    expectTypeOf<InferWorkflowState<PipeClient<typeof workflows>, "order-flow">>().toEqualTypeOf<
      DeepReadonly<OrderOut>
    >()
    expectTypeOf<InferSignalPayload<PipeClient<typeof workflows>, "payment_3ds">>().toEqualTypeOf<ThreeDsIn>()

    expectTypeOf<InferWorkflowStateInput<TypedTestServer, "order-flow">>().toEqualTypeOf<OrderIn>()
    expectTypeOf<InferWorkflowState<TypedTestServer, "order-flow">>().toEqualTypeOf<DeepReadonly<OrderOut>>()
    expectTypeOf<InferSignalPayload<TypedTestServer, "payment_3ds">>().toEqualTypeOf<ThreeDsIn>()

    expectTypeOf<InferWorkflowStateInput<typeof workflows, "order-flow">>().toEqualTypeOf<OrderIn>()
    expectTypeOf<InferWorkflowState<typeof workflows, "order-flow">>().toEqualTypeOf<DeepReadonly<OrderOut>>()
    expectTypeOf<InferSignalPayload<typeof workflows, "payment_3ds">>().toEqualTypeOf<ThreeDsIn>()

    // Untyped fallback sources
    expectTypeOf<InferWorkflowStateInput<PipeClient, "anything">>().toEqualTypeOf<Record<string, unknown>>()
    expectTypeOf<InferWorkflowState<PipeClient, "anything">>().toEqualTypeOf<DeepReadonly<Record<string, unknown>>>()
    expectTypeOf<InferSignalPayload<PipeClient, "anything">>().toEqualTypeOf<unknown>()

    // Realistic remote wrapper class using zero Parameters<...> gymnastics or runtime workflow imports
    class OrderServiceClient {
      readonly #client = PipeClient.http<WorkerServer>({ baseUrl: "http://127.0.0.1:3000/v1" })

      startOrder(state: InferWorkflowStateInput<WorkerServer, "order-flow">) {
        return this.#client.trigger("order-flow", { state })
      }

      confirm3ds(runId: string, payload: InferSignalPayload<WorkerServer, "payment_3ds">) {
        return this.#client.signal(runId, "payment_3ds", payload)
      }

      async readOrderState(runId: string): Promise<InferWorkflowState<WorkerServer, "order-flow">> {
        const run = await this.#client.getRun<"order-flow">(runId)
        return run.state
      }
    }

    const service = new OrderServiceClient()
    expect(service).toBeInstanceOf(OrderServiceClient)

    // Negative compile-time assertions for unknown workflow IDs:
    // @ts-expect-error unknown workflow id on InferWorkflowStateInput
    type BadInput = InferWorkflowStateInput<WorkerServer, "nonexistent">
    // @ts-expect-error unknown workflow id on InferWorkflowState
    type BadState = InferWorkflowState<WorkerServer, "nonexistent">
    expectTypeOf<BadInput>().toBeNever()
    expectTypeOf<BadState>().toBeNever()
  })
})
