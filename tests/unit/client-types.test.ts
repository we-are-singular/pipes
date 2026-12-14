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
  type InferWorkflowState,
  type InferWorkflowStateInput,
  type OwnedPipeClient,
  type Page,
  type PipeRun,
  type RetryOptions,
  type SignalOptions,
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
      run: ({ next }) => next(),
    })
    const approveStep = invoiceStep({
      id: "approve",
      signals: { manager_approval: ApprovalPayload },
      run: ({ waitFor }) => waitFor("manager_approval"),
    })
    const payoutStep = invoiceStep({
      id: "payout",
      run: ({ done }) => done({ approved: true }),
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
        step("review", { run: ({ waitFor }) => waitFor("manager_approval") }),
        step("escalate", {
          signals: {
            manager_approval: EscalatedApprovalPayload,
            director_note: z.object({ note: z.string() }),
          },
          run: ({ waitFor }) => waitFor("manager_approval"),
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
      await retryInvoice("run-1", { startAt: "verify", patch: { approved: false } })

      // @ts-expect-error missing required `approver` on step-scoped signal manager_approval
      await remote.signal("run-1", "manager_approval", { approved: true })
      // @ts-expect-error invalid goto step in InferSignalOptions<InvoiceServer>
      await approveInvoice("run-1", { approved: true, approver: "alice" }, { goto: "unknown" })
      // @ts-expect-error invalid startAt step in InferRetryOptions<InvoiceServer>
      await retryInvoice("run-1", { startAt: "unknown" })
    }

    expect(verifyNegative).toBeTypeOf("function")
  })
})
