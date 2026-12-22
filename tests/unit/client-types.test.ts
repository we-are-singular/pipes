import { describe, expect, expectTypeOf, it } from "vitest"
import { z } from "zod"
import {
  type PipeApi,
  PipeClient,
  PipeServer,
  defineContext,
  defineStep,
  defineWorkflow,
  type DeepReadonly,
  type InferRetryOptions,
  type InferSignalOptions,
  type InferSignalPayload,
  type InferWorkflowInput,
  type InferWorkflowOutput,
  type InferWorkflowState,
  type InferWorkflowStateInput,
  type OwnedPipeClient,
  type Page,
  type PipeRun,
  type RetryOptions,
  type SignalOptions,
  type WorkflowDetail,
  type WorkflowGraph,
  type WorkflowInfo,
  type WorkflowOverlap,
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

const ChargeInput = z.object({
  cardToken: z.string(),
  currency: z.string().default("EUR"),
})
type ChargeIn = z.input<typeof ChargeInput>
type ChargeOut = z.infer<typeof ChargeInput>

const ShipInput = z.object({
  trackingHint: z.string(),
})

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

const DefaultOnlyState = z.object({
  count: z.number().default(0),
})
type DefaultOnlyOut = z.infer<typeof DefaultOnlyState>

const orderWorkflow = defineWorkflow({
  id: "order-flow",
  state: OrderState,
  signals: { payment_3ds: ThreeDsSignal },
  steps: ({ step }) => [
    step("charge", {
      input: ChargeInput,
      run: ({ input }) => ({ trackingHint: `${input.currency}:${input.cardToken}` }),
      pipe: ({ signalName, waitFor, next }) => (signalName ? next() : waitFor("payment_3ds")),
    }),
    step("ship", {
      input: ShipInput,
      output: z.object({ shipped: z.boolean(), code: z.string() }),
      run: ({ input }) => ({ shipped: true, code: input.trackingHint }),
      pipe: ({ done }) => done({ paid: true }),
    }),
  ],
})

const ticketWorkflow = defineWorkflow({
  id: "support-triage",
  state: TicketState,
  steps: ({ step }) => [
    step("intake", { pipe: ({ next }) => next() }),
    step("draft", { pipe: ({ next }) => next() }),
    step("resolve", {
      run: () => ({ resolution: "fixed" as const }),
      pipe: ({ done }) => done({ resolved: true }),
    }),
  ],
})

const zeroArgWorkflow = defineWorkflow({
  id: "heartbeat",
  state: DefaultOnlyState,
  steps: ({ step }) => [
    step("ping", {
      run: () => ({ pong: true }),
      pipe: ({ next }) => next({ count: 1 }),
    }),
  ],
})

const workflows = [orderWorkflow, ticketWorkflow, zeroArgWorkflow] as const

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

    // Verify per-method return types & parameter narrowing on both `httpFromServer` and `workerServer.client`:
    const verifyTypedCalls = async (client: typeof httpFromServer, inProcess: WorkerServer["client"]) => {
      // 1. trigger: requires `input` when steps[0].input is required; accepts `state` with Zod defaults optional
      const orderTriggered = await client.trigger("order-flow", {
        state: { orderId: "ord_1", amountCents: 2500 },
        input: { cardToken: "tok_abc" },
      })
      expectTypeOf(orderTriggered.run).toEqualTypeOf<
        PipeRun<OrderOut, "charge" | "ship", ChargeOut, { shipped: boolean; code: string }>
      >()
      expectTypeOf(orderTriggered.run.state).toEqualTypeOf<DeepReadonly<OrderOut>>()
      expectTypeOf(orderTriggered.run.input).toEqualTypeOf<ChargeOut | null>()
      expectTypeOf(orderTriggered.run.output).toEqualTypeOf<{ shipped: boolean; code: string } | null>()
      expectTypeOf(orderTriggered.run.currentStep).toEqualTypeOf<"charge" | "ship" | null>()

      // startAt narrows `input` to the target step's input schema
      await inProcess.trigger("order-flow", {
        state: { orderId: "ord_2", amountCents: 500 },
        startAt: "ship",
        input: { trackingHint: "DHL-99" },
      })

      // 1-arg trigger allowed when both state ({} satisfies schema) and entry input (void) are optional
      const hb1 = await client.trigger("heartbeat")
      const hb2 = await inProcess.trigger("heartbeat", {})
      expectTypeOf(hb1.run).toEqualTypeOf<PipeRun<DefaultOnlyOut, "ping", null, { pong: boolean }>>()
      expectTypeOf(hb2.run).toEqualTypeOf<PipeRun<DefaultOnlyOut, "ping", null, { pong: boolean }>>()

      // 2. listRuns({ workflowId }) narrows Page run type and step filter
      const orderPage = await client.listRuns({ workflowId: "order-flow", step: "ship" })
      expectTypeOf(orderPage).toEqualTypeOf<
        Page<PipeRun<OrderOut, "charge" | "ship", ChargeOut, { shipped: boolean; code: string }>>
      >()

      const allPage = await client.listRuns({ status: "running" })
      expectTypeOf(allPage).toEqualTypeOf<
        Page<
          | PipeRun<OrderOut, "charge" | "ship", ChargeOut, { shipped: boolean; code: string }>
          | PipeRun<TicketOut, "intake" | "draft" | "resolve", null, { resolution: "fixed" }>
          | PipeRun<DefaultOnlyOut, "ping", null, { pong: boolean }>
        >
      >()

      // 3. getRun & waitForRun
      const narrowedOrder = await client.getRun<"order-flow">("run_1")
      expectTypeOf(narrowedOrder).toEqualTypeOf<
        PipeRun<OrderOut, "charge" | "ship", ChargeOut, { shipped: boolean; code: string }>
      >()

      const waitedTicket = await client.waitForRun<"support-triage">("run_2", {
        until: run => run.currentStep === "resolve" && run.state.resolved,
      })
      expectTypeOf(waitedTicket).toEqualTypeOf<
        PipeRun<TicketOut, "intake" | "draft" | "resolve", null, { resolution: "fixed" }>
      >()

      // 4. getWorkflow & getWorkflowSummary (including WorkflowInfo.overlap, WorkflowDetail.overlap, and WorkflowGraph.overlap)
      const orderInfo = await client.getWorkflow("order-flow")
      expectTypeOf(orderInfo).toEqualTypeOf<WorkflowDetail>()
      expectTypeOf(orderInfo.overlap).toEqualTypeOf<WorkflowOverlap>()
      expectTypeOf(orderInfo.graph).toEqualTypeOf<WorkflowGraph>()
      expectTypeOf(orderInfo.graph.overlap).toEqualTypeOf<WorkflowOverlap>()
      const allInfo = await client.listWorkflows()
      expectTypeOf(allInfo).toEqualTypeOf<readonly WorkflowInfo[]>()
      expectTypeOf(allInfo[0]?.overlap).toEqualTypeOf<WorkflowOverlap | undefined>()
      await client.getWorkflowSummary("support-triage")

      // 5. signal: declared signal validates payload type; ad-hoc signal allows unknown JSON payload
      await client.signal("run_1", "payment_3ds", { challengeToken: "tok_123" }, { goto: "ship" })
      await client.signal("run_2", "ad_hoc_signal", { custom: 42 })

      // Negative compile-time assertions (mirrored across HTTP and in-process clients):
      // @ts-expect-error unknown workflow id on trigger
      await client.trigger("nonexistent", { state: {} })

      // @ts-expect-error missing required `input` on order-flow
      await client.trigger("order-flow", { state: { orderId: "ord_1", amountCents: 2500 } })

      // @ts-expect-error missing required `input` on in-process server.client too
      await inProcess.trigger("order-flow", { state: { orderId: "ord_1", amountCents: 2500 } })

      await client.trigger("order-flow", {
        state: { orderId: "ord_1", amountCents: 2500 },
        startAt: "ship",
        // @ts-expect-error wrong `input` field for startAt: "ship"
        input: { cardToken: "wrong-schema" },
      })

      // @ts-expect-error missing required state field amountCents on order-flow
      await client.trigger("order-flow", { state: { orderId: "ord_1" }, input: { cardToken: "tok_1" } })

      // @ts-expect-error cannot omit options when workflow requires state
      await client.trigger("support-triage")

      await client.trigger("order-flow", {
        state: { orderId: "ord_1", amountCents: 100 },
        input: { cardToken: "tok_1" },
        // @ts-expect-error invalid startAt step for order-flow
        startAt: "intake",
      })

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
      const triggered = await plain.trigger("any-workflow", {
        state: { dynamic: true },
        input: { anything: 1 },
        startAt: "any-step",
      })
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

  it("exports InferWorkflowInput, InferWorkflowOutput, InferWorkflowStateInput, InferWorkflowState, and InferSignalPayload across all TSource shapes", () => {
    type OpenedApi = Awaited<ReturnType<typeof PipeApi.open<typeof workflows>>>
    type OpenedClient = Awaited<ReturnType<typeof PipeClient.open<typeof workflows>>>
    type TypedTestServer = TestPipeServer<{ region: string }, typeof workflows>

    // From PipeServer (typeof workerServer)
    expectTypeOf<InferWorkflowInput<WorkerServer, "order-flow">>().toEqualTypeOf<ChargeIn>()
    expectTypeOf<InferWorkflowInput<WorkerServer, "support-triage">>().toEqualTypeOf<void>()
    expectTypeOf<InferWorkflowOutput<WorkerServer, "order-flow">>().toEqualTypeOf<{
      shipped: boolean
      code: string
    }>()
    expectTypeOf<InferWorkflowOutput<WorkerServer, "support-triage">>().toEqualTypeOf<{ resolution: "fixed" }>()
    expectTypeOf<InferWorkflowOutput<WorkerServer, "heartbeat">>().toEqualTypeOf<{ pong: boolean }>()

    expectTypeOf<InferWorkflowStateInput<WorkerServer, "order-flow">>().toEqualTypeOf<OrderIn>()
    expectTypeOf<InferWorkflowStateInput<WorkerServer, "support-triage">>().toEqualTypeOf<TicketIn>()
    expectTypeOf<InferWorkflowState<WorkerServer, "order-flow">>().toEqualTypeOf<DeepReadonly<OrderOut>>()
    expectTypeOf<InferWorkflowState<WorkerServer, "support-triage">>().toEqualTypeOf<DeepReadonly<TicketOut>>()
    expectTypeOf<InferSignalPayload<WorkerServer, "payment_3ds">>().toEqualTypeOf<ThreeDsIn>()
    expectTypeOf<InferSignalPayload<WorkerServer, "ad_hoc">>().toEqualTypeOf<unknown>()

    // Default TId unions across all workflows in TSource (and resolves directly for single-workflow sources)
    expectTypeOf<InferWorkflowInput<WorkerServer>>().toEqualTypeOf<ChargeIn | void>()
    expectTypeOf<InferWorkflowOutput<WorkerServer>>().toEqualTypeOf<
      { shipped: boolean; code: string } | { resolution: "fixed" } | { pong: boolean }
    >()
    expectTypeOf<InferWorkflowInput<typeof orderWorkflow>>().toEqualTypeOf<ChargeIn>()
    expectTypeOf<InferWorkflowOutput<typeof orderWorkflow>>().toEqualTypeOf<{ shipped: boolean; code: string }>()
    expectTypeOf<InferWorkflowStateInput<typeof orderWorkflow>>().toEqualTypeOf<OrderIn>()
    expectTypeOf<InferWorkflowState<typeof orderWorkflow>>().toEqualTypeOf<DeepReadonly<OrderOut>>()
    expectTypeOf<InferSignalPayload<typeof orderWorkflow, "payment_3ds">>().toEqualTypeOf<ThreeDsIn>()

    // Equivalent unwrapping across PipeApi, OwnedPipeClient, PipeClient, TestPipeServer, and workflow tuple
    expectTypeOf<InferWorkflowInput<OpenedApi, "order-flow">>().toEqualTypeOf<ChargeIn>()
    expectTypeOf<InferWorkflowOutput<OpenedApi, "order-flow">>().toEqualTypeOf<{ shipped: boolean; code: string }>()
    expectTypeOf<InferWorkflowStateInput<OpenedApi, "order-flow">>().toEqualTypeOf<OrderIn>()
    expectTypeOf<InferWorkflowState<OpenedApi, "order-flow">>().toEqualTypeOf<DeepReadonly<OrderOut>>()
    expectTypeOf<InferSignalPayload<OpenedApi, "payment_3ds">>().toEqualTypeOf<ThreeDsIn>()

    expectTypeOf<InferWorkflowInput<OpenedClient, "order-flow">>().toEqualTypeOf<ChargeIn>()
    expectTypeOf<InferWorkflowOutput<OpenedClient, "order-flow">>().toEqualTypeOf<{ shipped: boolean; code: string }>()
    expectTypeOf<InferWorkflowStateInput<OpenedClient, "order-flow">>().toEqualTypeOf<OrderIn>()
    expectTypeOf<InferWorkflowState<OpenedClient, "order-flow">>().toEqualTypeOf<DeepReadonly<OrderOut>>()
    expectTypeOf<InferSignalPayload<OpenedClient, "payment_3ds">>().toEqualTypeOf<ThreeDsIn>()

    expectTypeOf<InferWorkflowInput<PipeClient<typeof workflows>, "order-flow">>().toEqualTypeOf<ChargeIn>()
    expectTypeOf<InferWorkflowOutput<PipeClient<typeof workflows>, "order-flow">>().toEqualTypeOf<{
      shipped: boolean
      code: string
    }>()
    expectTypeOf<InferWorkflowStateInput<PipeClient<typeof workflows>, "order-flow">>().toEqualTypeOf<OrderIn>()
    expectTypeOf<InferWorkflowState<PipeClient<typeof workflows>, "order-flow">>().toEqualTypeOf<
      DeepReadonly<OrderOut>
    >()
    expectTypeOf<InferSignalPayload<PipeClient<typeof workflows>, "payment_3ds">>().toEqualTypeOf<ThreeDsIn>()

    expectTypeOf<InferWorkflowInput<TypedTestServer, "order-flow">>().toEqualTypeOf<ChargeIn>()
    expectTypeOf<InferWorkflowOutput<TypedTestServer, "order-flow">>().toEqualTypeOf<{
      shipped: boolean
      code: string
    }>()
    expectTypeOf<InferWorkflowStateInput<TypedTestServer, "order-flow">>().toEqualTypeOf<OrderIn>()
    expectTypeOf<InferWorkflowState<TypedTestServer, "order-flow">>().toEqualTypeOf<DeepReadonly<OrderOut>>()
    expectTypeOf<InferSignalPayload<TypedTestServer, "payment_3ds">>().toEqualTypeOf<ThreeDsIn>()

    expectTypeOf<InferWorkflowInput<typeof workflows, "order-flow">>().toEqualTypeOf<ChargeIn>()
    expectTypeOf<InferWorkflowOutput<typeof workflows, "order-flow">>().toEqualTypeOf<{
      shipped: boolean
      code: string
    }>()
    expectTypeOf<InferWorkflowStateInput<typeof workflows, "order-flow">>().toEqualTypeOf<OrderIn>()
    expectTypeOf<InferWorkflowState<typeof workflows, "order-flow">>().toEqualTypeOf<DeepReadonly<OrderOut>>()
    expectTypeOf<InferSignalPayload<typeof workflows, "payment_3ds">>().toEqualTypeOf<ThreeDsIn>()

    // Untyped fallback sources
    expectTypeOf<InferWorkflowInput<PipeClient, "anything">>().toEqualTypeOf<unknown>()
    expectTypeOf<InferWorkflowOutput<PipeClient, "anything">>().toEqualTypeOf<unknown>()
    expectTypeOf<InferWorkflowStateInput<PipeClient, "anything">>().toEqualTypeOf<Record<string, unknown>>()
    expectTypeOf<InferWorkflowState<PipeClient, "anything">>().toEqualTypeOf<DeepReadonly<Record<string, unknown>>>()
    expectTypeOf<InferSignalPayload<PipeClient, "anything">>().toEqualTypeOf<unknown>()

    // Realistic remote wrapper class using zero Parameters<...> gymnastics or runtime workflow imports
    class OrderServiceClient {
      readonly #client = PipeClient.http<WorkerServer>({ baseUrl: "http://127.0.0.1:3000/v1" })

      startOrder(
        state: InferWorkflowStateInput<WorkerServer, "order-flow">,
        input: InferWorkflowInput<WorkerServer, "order-flow">
      ) {
        return this.#client.trigger("order-flow", { state, input })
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
    type BadStateInput = InferWorkflowStateInput<WorkerServer, "nonexistent">
    // @ts-expect-error unknown workflow id on InferWorkflowState
    type BadState = InferWorkflowState<WorkerServer, "nonexistent">
    // @ts-expect-error unknown workflow id on InferWorkflowInput
    type BadWfInput = InferWorkflowInput<WorkerServer, "nonexistent">
    // @ts-expect-error unknown workflow id on InferWorkflowOutput
    type BadWfOutput = InferWorkflowOutput<WorkerServer, "nonexistent">
    expectTypeOf<BadStateInput>().toBeNever()
    expectTypeOf<BadState>().toBeNever()
    expectTypeOf<BadWfInput>().toBeNever()
    expectTypeOf<BadWfOutput>().toBeNever()
  })

  it("propagates step-scoped signals and exports InferSignalOptions / InferRetryOptions", () => {
    const ApprovalPayload = z.object({
      approved: z.boolean(),
      approver: z.string(),
      reason: z.string().optional(),
    })
    type ApprovalInput = z.input<typeof ApprovalPayload>

    const EscalatedApprovalPayload = ApprovalPayload.extend({
      directorId: z.string(),
    })
    type EscalatedApprovalInput = z.input<typeof EscalatedApprovalPayload>

    const InvoiceState = z.object({
      invoiceId: z.string(),
      approved: z.boolean().default(false),
    })
    type InvoiceOut = z.infer<typeof InvoiceState>

    // Multi-file `defineStep<TState>()` step declaring step-scoped signals (no workflow-level signals).
    const invoiceStep = defineStep<InvoiceOut>()
    const verifyStep = invoiceStep({
      id: "verify",
      pipe: ({ next }) => next(),
    })
    const approveStep = invoiceStep({
      id: "approve",
      signals: { manager_approval: ApprovalPayload },
      pipe: ({ waitFor }) => waitFor("manager_approval"),
    })
    const payoutStep = invoiceStep({
      id: "payout",
      pipe: ({ done }) => done({ approved: true }),
    })

    const invoiceWorkflow = defineWorkflow({
      id: "invoice-payout",
      state: InvoiceState,
      steps: [verifyStep, approveStep, payoutStep],
    })

    // Inline step overriding a workflow-level signal with an extended schema.
    const overrideWorkflow = defineWorkflow({
      id: "override-flow",
      state: InvoiceState,
      signals: { manager_approval: ApprovalPayload },
      steps: ({ step }) => [
        step("review", { pipe: ({ waitFor }) => waitFor("manager_approval") }),
        step("escalate", {
          signals: {
            manager_approval: EscalatedApprovalPayload,
            director_note: z.object({ note: z.string() }),
          },
          pipe: ({ waitFor }) => waitFor("manager_approval"),
        }),
      ],
    })

    const invoiceServer = new PipeServer({ workflows: [invoiceWorkflow] })
    type InvoiceServer = typeof invoiceServer

    const overrideServer = new PipeServer({ workflows: [overrideWorkflow] })
    type OverrideServer = typeof overrideServer

    // Step-scoped signal flows directly into InferSignalPayload and PipeClient.http<InvoiceServer>().signal()
    expectTypeOf<InferSignalPayload<InvoiceServer, "manager_approval">>().toEqualTypeOf<ApprovalInput>()
    expectTypeOf<InferSignalPayload<typeof invoiceWorkflow, "manager_approval">>().toEqualTypeOf<ApprovalInput>()
    expectTypeOf<InferSignalPayload<InvoiceServer, "unregistered">>().toEqualTypeOf<unknown>()

    // Workflow + step override resolves to the union of valid schemas, and inline step-only signals propagate too
    expectTypeOf<InferSignalPayload<OverrideServer, "manager_approval">>().toEqualTypeOf<
      ApprovalInput | EscalatedApprovalInput
    >()
    expectTypeOf<InferSignalPayload<OverrideServer, "director_note">>().toEqualTypeOf<{ note: string }>()

    // InferSignalOptions & InferRetryOptions accept TSource directly (server, workflow, untyped client)
    expectTypeOf<InferSignalOptions<InvoiceServer>>().toEqualTypeOf<
      SignalOptions<Partial<InvoiceOut>, "verify" | "approve" | "payout">
    >()
    expectTypeOf<InferRetryOptions<InvoiceServer>>().toEqualTypeOf<
      RetryOptions<Partial<InvoiceOut>, "verify" | "approve" | "payout">
    >()
    expectTypeOf<InferSignalOptions<PipeClient>>().toEqualTypeOf<SignalOptions>()
    expectTypeOf<InferRetryOptions<PipeClient>>().toEqualTypeOf<RetryOptions>()

    const remote = PipeClient.http<InvoiceServer>({ baseUrl: "http://127.0.0.1:3000/v1" })
    const approveInvoice = (
      runId: string,
      decision: InferSignalPayload<InvoiceServer, "manager_approval">,
      options?: InferSignalOptions<InvoiceServer>
    ) => remote.signal(runId, "manager_approval", decision, options)

    const retryInvoice = (runId: string, options?: InferRetryOptions<InvoiceServer>) => remote.retry(runId, options)

    const verifyNegative = async () => {
      await approveInvoice("run-1", { approved: true, approver: "alice" }, { goto: "payout" })
      await retryInvoice("run-1", { startAt: "verify", patch: { approved: false }, input: { any: true } })

      // @ts-expect-error missing required `approver` on step-scoped signal manager_approval
      await remote.signal("run-1", "manager_approval", { approved: true })
      // @ts-expect-error invalid goto step in InferSignalOptions<InvoiceServer>
      await approveInvoice("run-1", { approved: true, approver: "alice" }, { goto: "unknown" })
      // @ts-expect-error invalid startAt step in InferRetryOptions<InvoiceServer>
      await retryInvoice("run-1", { startAt: "unknown" })
    }

    expect(verifyNegative).toBeTypeOf("function")
  })

  it("types TriggerOptions.input as raw schema input and PipeRun.input as transformed schema output", () => {
    const transformWf = defineWorkflow({
      id: "transform-input",
      state: DefaultOnlyState,
      steps: ({ step }) => [
        step("parse", {
          input: z.string().transform(raw => ({ raw })),
          run: ({ input }) => ({ echoed: input.raw }),
        }),
      ],
      key: ({ input, state }) => {
        expectTypeOf(input).toEqualTypeOf<{ raw: string }>()
        expectTypeOf(state).toEqualTypeOf<DeepReadonly<DefaultOnlyOut>>()
        return `raw:${input.raw}:${state.count}`
      },
    })

    expect(transformWf.overlap).toBe("reject")
    expect(transformWf.toGraph().overlap).toBe("reject")

    const transformServer = new PipeServer({ workflows: [transformWf] })
    const httpClient = PipeClient.http<typeof transformServer>({ baseUrl: "http://127.0.0.1:3000/v1" })

    const verifyTransform = async () => {
      const triggered = await httpClient.trigger("transform-input", { input: "hello" })
      expectTypeOf(triggered.run.input).toEqualTypeOf<{ raw: string } | null>()
      expectTypeOf(triggered.run).toEqualTypeOf<PipeRun<DefaultOnlyOut, "parse", { raw: string }, { echoed: string }>>()
      expectTypeOf<InferWorkflowInput<typeof transformWf>>().toEqualTypeOf<string>()

      // @ts-expect-error TriggerOptions.input expects raw string, not transformed { raw: string }
      await httpClient.trigger("transform-input", { input: { raw: "hello" } })
    }

    expect(verifyTransform).toBeTypeOf("function")
  })

  it("types stopAfter on trigger(), retry(), TestPipeServer, and narrows PipeRun.output to include the stopAfter step output", () => {
    const httpClient = PipeClient.http<WorkerServer>({ baseUrl: "http://127.0.0.1:3000/v1" })

    const verifyStopAfterTypes = async (
      client: typeof httpClient,
      inProcess: WorkerServer["client"],
      testServer: TestPipeServer<{ region: string }, typeof workflows>
    ) => {
      // Single-step bounded trigger includes "charge"'s output ({ trackingHint: string }) in run.output.
      const bounded = await client.trigger("order-flow", {
        state: { orderId: "ord_1", amountCents: 1000 },
        input: { cardToken: "tok_1" },
        startAt: "charge",
        stopAfter: "charge",
      })
      expectTypeOf(bounded.run.stopAfter).toEqualTypeOf<"charge" | "ship" | null>()
      expectTypeOf(bounded.run.output).toEqualTypeOf<
        { shipped: boolean; code: string } | { trackingHint: string } | null
      >()

      // Omitted or null stopAfter keeps default workflow output type.
      const unbounded = await inProcess.trigger("order-flow", {
        state: { orderId: "ord_2", amountCents: 1000 },
        input: { cardToken: "tok_2" },
        stopAfter: null,
      })
      expectTypeOf(unbounded.run.output).toEqualTypeOf<{ shipped: boolean; code: string } | null>()

      // TestPipeServer.runUntilDone mirrors PipeClient stopAfter output narrowing.
      const testDone = await testServer.runUntilDone("order-flow", {
        state: { orderId: "ord_3", amountCents: 1000 },
        input: { cardToken: "tok_3" },
        stopAfter: "charge",
      })
      expectTypeOf(testDone.output).toEqualTypeOf<
        { shipped: boolean; code: string } | { trackingHint: string } | null
      >()

      // getRun, waitForRun, TestPipeServer.waitForEnd, and listRuns({ status: "stopped" }) expose stopped step outputs.
      const readStopped = await client.getRun<"order-flow", "charge">("run_1")
      expectTypeOf(readStopped.output).toEqualTypeOf<
        { shipped: boolean; code: string } | { trackingHint: string } | null
      >()
      const waitedStopped = await client.waitForRun<"order-flow", "charge">("run_1")
      expectTypeOf(waitedStopped.output).toEqualTypeOf<
        { shipped: boolean; code: string } | { trackingHint: string } | null
      >()
      const testWaited = await testServer.waitForEnd<"order-flow", "charge">("run_1")
      expectTypeOf(testWaited.output).toEqualTypeOf<
        { shipped: boolean; code: string } | { trackingHint: string } | null
      >()
      const stoppedPage = await client.listRuns({ workflowId: "order-flow", status: "stopped" })
      expectTypeOf(stoppedPage.data[0]?.output).toEqualTypeOf<
        { shipped: boolean; code: string } | { trackingHint: string } | null | undefined
      >()

      // RetryOptions accepts tri-state stopAfter: step ID, null, or omitted.
      await client.retry("run_1", { stopAfter: "charge" })
      await client.retry("run_1", { stopAfter: null })
      await client.retry("run_1", {})

      // Negative compile-time assertions:
      await client.trigger("order-flow", {
        state: { orderId: "ord_1", amountCents: 100 },
        input: { cardToken: "tok_1" },
        // @ts-expect-error invalid stopAfter step for order-flow
        stopAfter: "intake",
      })
      await inProcess.trigger("order-flow", {
        state: { orderId: "ord_1", amountCents: 100 },
        input: { cardToken: "tok_1" },
        // @ts-expect-error invalid stopAfter step on in-process client
        stopAfter: "unknown",
      })
      // @ts-expect-error invalid stopAfter step on retry
      await client.retry("run_1", { stopAfter: "nonexistent" })
    }

    expect(verifyStopAfterTypes).toBeTypeOf("function")
  })
})
