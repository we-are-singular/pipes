import Fastify, { type FastifyInstance, type FastifyReply } from "fastify"
import {
  PipeError,
  PipeServer,
  type DatabaseConfig,
  type PipeLogger,
  type PipeRun,
  type TriggerOptions,
} from "@we-are-singular/pipes"
import { pipesFastifyPlugin } from "@we-are-singular/pipes/http/fastify"
import { PaymentGateway } from "./adapters/gateway.js"
import { Claim, claim, Decision, type ClaimContext } from "./workflows/spec.js"
import { claimWorkflow } from "./workflows/steps.js"

export interface AppOptions {
  readonly database: DatabaseConfig
  /** Bearer token the control plane under `/pipes` answers to. */
  readonly token: string
  readonly gateway: PaymentGateway
  /** Where the `notify` step delivers to. Defaults to a log line. */
  readonly deliver?: ClaimContext["notify"]
  readonly logger?: PipeLogger
}

export interface ExpenseApp {
  readonly app: FastifyInstance
  readonly server: PipeServer<ClaimContext>
  /** Stop taking requests, let running steps finish, and close the database. Safe to call twice. */
  close(): Promise<void>
}

/** `ctx.notify` when the app is given nowhere better: the message ends up in the logs. */
const deliverToLog: ClaimContext["notify"] = async (email, message) => {
  process.stdout.write(`to: ${email}\n${message}\n\n`)
}

/** Input fields a caller may submit for a new claim; derived workflow fields cannot be spoofed by clients. */
const ClaimInput = Claim.omit({ status: true, decisions: true, paymentAttempts: true })

function sendPipeError(reply: FastifyReply, error: unknown): FastifyReply {
  if (error instanceof PipeError) {
    return reply.code(error.status ?? 500).send({ error: { code: error.code, message: error.message } })
  }
  throw error
}

type IdParams = { readonly Params: { readonly id: string } }

export async function startApp(options: AppOptions): Promise<ExpenseApp> {
  const server = new PipeServer<ClaimContext>({
    workflows: [claimWorkflow],
    database: options.database,
    logger: options.logger,
    // Called once per step attempt, including retries. Whatever it returns is that attempt's `ctx`.
    // This is where a step would open a transaction or an SDK client: fresh for every attempt, so a
    // retry never reuses a connection that a previous attempt left in an unknown state.
    ctx: () => {
      const payments = options.gateway.session()
      return {
        payments,
        notify: options.deliver ?? deliverToLog,
        // Pipes awaits this when the attempt ends, whether the step returned, threw, or was aborted.
        [Symbol.asyncDispose]: async () => payments.close(),
      }
    },
  })
  await server.start()

  const app = Fastify()
  // The same client the HTTP API is built on. In process, there is no network hop.
  const client = server.client

  /** The run behind a claim. A retried claim has a newer run, which is the one that counts. */
  async function runOf(id: string): Promise<PipeRun | null> {
    const page = await client.listRuns({ workflowId: claim.id, externalKey: id })
    return page.data[0] ?? null
  }

  try {
    // The app's own routes. Each is a thin translation between the claim's vocabulary and a client call.
    app.post("/claims", async (request, reply) => {
      const parsed = ClaimInput.safeParse(request.body)
      if (!parsed.success) {
        return reply.code(400).send({ error: { code: "invalid_claim", message: parsed.error.issues[0]?.message } })
      }
      // `externalKey` is the business id, which `GET /claims/:id` looks the run up by. `idempotencyKey`
      // makes sending the same claim twice harmless: the second call answers with the first run.
      const trigger: TriggerOptions = {
        state: parsed.data,
        externalKey: parsed.data.id,
        idempotencyKey: `claim:${parsed.data.id}`,
      }
      try {
        const { run, created } = await client.trigger(claim.id, trigger)
        return reply.code(created ? 201 : 200).send({ id: parsed.data.id, runId: run.id, status: run.state.status })
      } catch (error) {
        return sendPipeError(reply, error)
      }
    })

    app.get<IdParams>("/claims/:id", async (request, reply) => {
      const run = await runOf(request.params.id)
      if (!run) {
        return reply.code(404).send({ error: { code: "claim_not_found", message: `No claim "${request.params.id}".` } })
      }
      return reply.send(Claim.parse(run.state))
    })

    app.post<IdParams>("/claims/:id/decisions", async (request, reply) => {
      const run = await runOf(request.params.id)
      const parsed = Decision.safeParse(request.body)
      if (!run) {
        return reply.code(404).send({ error: { code: "claim_not_found", message: `No claim "${request.params.id}".` } })
      }
      if (!parsed.success) {
        return reply.code(400).send({ error: { code: "invalid_decision", message: parsed.error.issues[0]?.message } })
      }
      // The same person deciding twice counts once, whichever of the two requests reaches the run first.
      try {
        const receipt = await client.signal(run.id, "manager_decision", parsed.data, {
          idempotencyKey: `${run.id}:${parsed.data.by}`,
        })
        return reply.code(receipt.delivered ? 200 : 202).send({ runId: run.id, delivered: receipt.delivered })
      } catch (error) {
        return sendPipeError(reply, error)
      }
    })

    // The control plane: every `PipeClient` method over HTTP, at `/pipes/v1/...`, behind the bearer token.
    // It is the same router `server.api()` serves anywhere else; Fastify only passes requests through.
    await app.register(
      pipesFastifyPlugin(server.api({ auth: { type: "bearer", token: options.token } }), { prefix: "/pipes" })
    )
  } catch (error) {
    await server.stop()
    throw error
  }

  return {
    app,
    server,
    async close() {
      // Requests first, then the worker: a request still being answered may be triggering a run.
      await app.close()
      await server.stop()
    },
  }
}
