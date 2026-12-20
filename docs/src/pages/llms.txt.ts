import type { APIContext } from "astro"
import { getCollection, type CollectionEntry } from "astro:content"
import { resolveSiteUrl, siteMeta, withBase } from "../config/site"
import { docsRouteFor, markdownPathForDocsRoute, sortDocEntries } from "../lib/docs-markdown"

export const prerender = true

const isDeploying = (id: string): boolean => id === "docs/deploying" || id.startsWith("docs/deploying/")
const isCookbook = (id: string): boolean => id === "docs/cookbook" || id.startsWith("docs/cookbook/")
const isAdapters = (id: string): boolean => id === "docs/adapters" || id.startsWith("docs/adapters/")
const isReference = (id: string): boolean => id === "docs/reference" || id.startsWith("docs/reference/")
const isOptional = (id: string): boolean => id === "docs/extending" || id.startsWith("docs/extending/")

const SECTIONS = [
  {
    heading: "Learn",
    match: (id: string) =>
      id === "docs" ||
      (!isDeploying(id) && !isCookbook(id) && !isAdapters(id) && !isReference(id) && !isOptional(id)),
  },
  { heading: "Deploying", match: isDeploying },
  { heading: "Cookbook", match: isCookbook },
  { heading: "Adapters", match: isAdapters },
  { heading: "Reference", match: isReference },
] as const

export async function GET({ site }: APIContext): Promise<Response> {
  const canonicalSite = resolveSiteUrl(site)
  const url = (path = ""): string => new URL(withBase(path), canonicalSite).href
  const entries = sortDocEntries((await getCollection("docs")) as CollectionEntry<"docs">[])
  const primaryEntries = entries.filter(entry => !isOptional(entry.id))
  const optionalEntries = entries.filter(entry => isOptional(entry.id))

  const formatEntry = (entry: CollectionEntry<"docs">): string => {
    const mdUrl = new URL(markdownPathForDocsRoute(docsRouteFor(entry)), canonicalSite).href
    const summary = entry.data.description ? ` — ${entry.data.description}` : ""
    return `- [${entry.data.title}](${mdUrl})${summary}`
  }

  const groupedIndex = SECTIONS.map(({ heading, match }) => {
    const sectionEntries = primaryEntries.filter(entry => match(entry.id))
    return `### ${heading}\n\n${sectionEntries.map(formatEntry).join("\n")}`
  }).join("\n\n")

  const optionalSection =
    optionalEntries.length > 0
      ? `\n\n## Optional (${optionalEntries.length} pages)\n\n${optionalEntries.map(formatEntry).join("\n")}`
      : ""

  const content = `# ${siteMeta.name}

> Embeddable TypeScript durable workflow orchestrator built on [OpenWorkflow](https://github.com/openworkflowdev/openworkflow), with immutable Immer state, Standard Schema v1 validation, bounded step transitions, race-free signals, and a fail-closed HTTP control plane over SQLite or PostgreSQL.

- Website: ${url()}
- Documentation: ${url("docs/")}
- Full corpus (${entries.length} pages): ${url("docs/llms.txt")}
- Source: ${siteMeta.repository}
- Package: \`${siteMeta.packageName}\` (Node.js 26+, ESM-only, MIT)

## Key rules

- Node.js 26+ and ESM (\`"type": "module"\`) only; bring any Standard Schema v1 library (\`zod\`, \`valibot\`, or \`arktype\`).
- Every step separates work (\`run\`) from state mutation and routing (\`pipe\`): \`run\` takes validated \`input\`, frozen read-only \`state\`, \`ctx\`, and \`history\`, never receives directives, and returns validated \`output\`. Optional \`pipe\` (defaults to \`next()\`) owns all state mutations (via directive \`patch\`) and all routing. At least one of \`run\` or \`pipe\` must be defined.
- Six branded directives returned from \`pipe\`: Move (\`next(patch?, { delayMs?, note? }?)\`, \`goto(target, { input?, patch?, delayMs?, note? }?)\`, \`retry({ input?, patch?, delayMs?, note? }?)\` — all accept durable zero-slot \`delayMs\`), Pause (\`waitFor\`), and Terminate (\`done(patch?, { note? }?)\`, \`fail(message, { code?, patch?, note? }?)\`). \`next\` and \`done\` take a **state patch** as their first argument (step/workflow output comes from \`run()\`'s return value), and \`goto\` passes target input inside \`opts\`. Never mutate \`state\` directly; pass a partial object or void-returning Immer draft recipe in \`patch\`. Any non-final terminal branch step in \`steps[]\` must return \`done()\` explicitly so implicit \`next()\` does not fall through into later steps. \`fail()\` commits \`patch\` + \`note\` atomically, preserves \`output\` on the attempt row, and marks the run \`"failed"\`.
- \`waitFor()\` parks at zero worker slots, preserves \`input\` and \`output\`, and wakes directly into \`pipe\` with \`signalName\`/\`signalData\` (or \`timedOutSignal\` on \`onTimeout: "retry"\`) without re-running \`run()\`. When \`signals\` schemas are declared on the step or enclosing inline workflow (step schemas override workflow schemas), \`signalName\` and \`signalData\` narrow automatically as a discriminated union inside \`pipe()\` (\`if (signalName === "approval") { signalData.approved }\`) with zero casts; steps with no declared \`signals\` fall back to \`unknown\`. \`pipe\` must check \`if (timedOutSignal === "...")\` before falling through to \`waitFor(...)\` so \`onTimeout: "retry"\` does not re-park indefinitely.
- Three step authoring forms: curried state-slice \`defineStep<Slice>()(config)\`, standalone/stateless \`defineStep({ id, state?, ... })\`, or inline \`defineWorkflow({ steps: ({ step }) => [...] })\`. Steps compose via structural state slices (\`TStateOut extends TStepState\`), compile-time linear \`A.output -> B.input\` checking, compile-time \`goto(target, { input })\` target and input checking, and read-only \`history.last(step?)\` / \`history.all(step?)\`.
- Declare entity keying and overlap directly on \`defineWorkflow({ key: ({ input, state }) => ..., overlap: "reject" | "queue" | "allow" })\` (in inline \`steps: ({ step }) => [...]\` workflows, place \`key\` after \`steps\` so TypeScript infers \`input\` from \`steps[0].input\`; flat \`steps: [...]\` infers \`input\` in any order). \`overlap\` defaults to \`"reject"\` when \`key\` is set (rejecting overlapping active runs with \`409 external_key_conflict\` while permitting re-triggers after terminal completion) and \`"allow"\` when \`key\` is omitted; \`"queue"\` serializes active steps via entity locks. \`client.trigger(id, { input?, state?, externalKey?, startAt?, idempotencyKey? })\` returns \`{ run, created }\` (\`TriggerResult\`), rejecting explicit \`externalKey\` with \`400 invalid_request\` when \`workflow.key\` is defined, whereas \`client.retry(runId, { startAt?, input?, patch?, note? })\` and \`client.cancel(runId)\` return \`PipeRun\`. Omitting \`state\` passes \`{}\` and throws \`400 state_validation_failed\` if \`workflow.state\` has required non-default fields.
- Declare recurring cron schedules directly on \`defineWorkflow({ schedule })\` as a bare 5-/6-field cron string (only when \`state\` and \`steps[0].input\` are optional), a typed \`WorkflowScheduleConfig\` (\`{ id?, cron, timezone?, state?, input?, externalKey? }\`), or an array of entries (in inline \`steps: ({ step }) => [...]\` workflows, place \`schedule\` after \`steps\` so TypeScript infers \`input\`). \`PipeServer\` isolates OpenWorkflow schedule metadata and trigger closures in \`<namespace>:__schedules\`, triggers normal Pipes runs at front-of-queue priority (\`available_at = epoch\`) with \`run.scheduleId\` (\`<workflowId>\`, \`<workflowId>:<index>\`, or \`<workflowId>:<id>\`), skips \`external_key_conflict\` ticks cleanly under \`overlap: "reject"\`, prunes removed schedules on startup, and supports \`client.listRuns({ scheduleId })\` / \`GET /v1/runs?scheduleId=...\`. To chain Workflow A into Workflow B, trigger Workflow B via an injected \`ctx\` helper calling \`server.client.trigger(...)\` or a \`"workflow:complete"\` hook with a deterministic \`idempotencyKey\`.
- Register shared dependencies and typed metadata once via module augmentation: \`declare module "@we-are-singular/pipes" { interface PipeRegister { ctx: InferContext<typeof ctx> } }\` (plus optional \`meta\` and \`stepMeta\`), and use \`import type { WorkerServer }\` with \`PipeClient.http<WorkerServer>()\` so remote web/API callers import zero worker runtime code.
- Minimal runtime bootstrap: \`new PipeServer({ workflows, ctx, database: { sqlite: ":memory:" } })\` (or \`database: { postgresUrl }\`), with \`PipeClient.open(...)\` and \`PipeApi.open(...)\` for API-only processes without a worker. Inject AI SDKs, DB clients, and tools via \`defineContext()\` (static object, per-step factory, or two-tier memoized closure) with automatic \`[Symbol.asyncDispose]()\` cleanup.
- Pass \`maxRetries: 0\` to nested AI SDK calls (for example Vercel AI \`generateText\`), honor \`signal\` (\`AbortSignal\`), and throw \`NonRetriableError\` for permanent helper failures or return \`fail()\` from \`pipe\` for domain failures with state patches.
- \`PipeApi\` is fail-closed and requires \`auth\` (\`bearer\` or custom \`verify\`) or an explicit \`allowUnauthenticated: true\`; call \`server.api()\` only after \`await server.start()\`. \`/v1\` responses expose UI-ready \`PipeRun.input\`/\`output\`, clean \`StepAttemptRecord.input\`/\`output\`, \`TransitionRecord.patches\`, and typed workflow/step \`meta\`.
- Append \`.md\` to any \`/docs/...\` URL to fetch raw Markdown directly.

## Subpath exports

- \`@we-are-singular/pipes\` — Core authoring (\`defineContext\`, \`defineStep\`, \`defineWorkflow\`, \`PipeError\`, \`NonRetriableError\`, \`isNonRetriableError\`, \`isPipeDirective\`), runtime & clients (\`PipeServer\`, \`PipeClient\`), and HTTP control plane (\`PipeApi\`).
- \`@we-are-singular/pipes/testing\` — Deterministic Vitest harness (\`createTestServer\`, type \`TestPipeServer\`).
- \`@we-are-singular/pipes/http/node\` — \`node:http\` adapter (\`toNodeHandler\`, \`toWebRequest\`, \`answerWith\`, \`requestHead\`, \`hasWireBody\`).
- \`@we-are-singular/pipes/http/fastify\` — Fastify v5 plugin (\`pipesFastifyPlugin\`).
- \`@we-are-singular/pipes/http/express\` — Express middleware and error handler (\`pipesExpressMiddleware\`, \`pipesExpressErrorHandler\`).
- \`@we-are-singular/pipes/http/hono\` — Hono helpers (\`pipesHonoApp\`, \`mountPipeApi\`).

## Documentation (${primaryEntries.length} pages)

${groupedIndex}${optionalSection}
`

  return new Response(content, {
    headers: {
      "Content-Type": "text/plain; charset=utf-8",
      "X-Content-Type-Options": "nosniff",
    },
  })
}
