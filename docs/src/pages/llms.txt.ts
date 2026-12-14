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

> Embeddable TypeScript durable workflow orchestrator with immutable Immer state, Standard Schema v1 validation, bounded step transitions, race-free signals, and a fail-closed HTTP control plane over SQLite or PostgreSQL.

- Website: ${url()}
- Documentation: ${url("docs/")}
- Full corpus (${entries.length} pages): ${url("docs/llms.txt")}
- Source: ${siteMeta.repository}
- Package: \`${siteMeta.packageName}\` (Node.js 26+, ESM-only, MIT)

## Key rules

- Node.js 26+ and ESM (\`"type": "module"\`) only; bring any Standard Schema v1 library (\`zod\`, \`valibot\`, or \`arktype\`).
- Never mutate \`state\` directly; return a partial patch, an Immer draft updater (\`next(d => { ... })\`), or an explicit directive (\`next\`, \`done\`, \`goto\`, \`retry\`, \`waitFor\`, \`sleep\`).
- Register shared dependencies once with \`defineContext()\` + \`PipeRegister\` ambient module augmentation, and use \`import type { WorkerServer }\` with \`PipeClient.http<WorkerServer>()\` so remote web/API callers import zero worker runtime code.
- Inject AI SDKs, DB clients, and tools via \`defineContext()\` (static object, per-step factory, or two-tier memoized closure) and \`new PipeServer({ ctx })\`, with automatic \`[Symbol.asyncDispose]()\` cleanup.
- Pass \`maxRetries: 0\` to nested AI SDK calls (for example Vercel AI \`generateText\`), honor \`signal\` (\`AbortSignal\`), and throw \`NonRetriableError\` for permanent failures.
- \`PipeApi\` is fail-closed and requires \`auth\` (\`bearer\` or custom \`verify\`) or an explicit \`allowUnauthenticated: true\`; call \`server.api()\` only after \`await server.start()\`.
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
