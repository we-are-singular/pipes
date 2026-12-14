import { createProcessor } from "@mdx-js/mdx"
import type { CollectionEntry } from "astro:content"
import { sectionOrder, withBase } from "../config/site"

interface SourceNode {
  readonly attributes?: readonly SourceAttribute[]
  readonly children?: readonly SourceNode[]
  readonly name?: string | null
  readonly position?: {
    readonly end: { readonly offset?: number }
    readonly start: { readonly offset?: number }
  }
  readonly type: string
}

interface SourceAttribute {
  readonly name?: string
  readonly type: string
  readonly value?: null | string | { readonly value?: string }
}

interface Replacement {
  readonly end: number
  readonly start: number
  readonly value: string
}

const NAMED_HTML_ENTITIES: Readonly<Record<string, string>> = {
  amp: "&",
  apos: "'",
  gt: ">",
  hellip: "…",
  larr: "←",
  lt: "<",
  mdash: "—",
  nbsp: " ",
  ndash: "–",
  quot: '"',
  rarr: "→",
}

const ENTITY_BEARING_ELEMENTS = new Set([
  "a",
  "b",
  "code",
  "em",
  "h3",
  "i",
  "kbd",
  "p",
  "small",
  "span",
  "strong",
])

/** Returns the canonical HTML route for a Starlight collection entry. */
export function docsRouteFor(entry: CollectionEntry<"docs">): string {
  return withBase(entry.id === "docs" ? "docs/" : `${entry.id}/`)
}

/** Maps a documentation HTML path to its adjacent static Markdown alternate. */
export function markdownPathForDocsRoute(pathname: string): string {
  const route = pathname.replace(/\/+$/, "")
  return `${route}.md`
}

function sectionRank(id: string): number {
  const exact = sectionOrder.indexOf(id as (typeof sectionOrder)[number])
  if (exact !== -1) return exact * 100

  // Match the deepest known parent so any future nested pages group under their section.
  for (let index = sectionOrder.length - 1; index >= 0; index -= 1) {
    if (id.startsWith(`${sectionOrder[index]}/`)) return index * 100 + 1
  }

  return Number.MAX_SAFE_INTEGER
}

/** Sorts documentation collection entries deterministically by `sectionOrder`. */
export function sortDocEntries(entries: readonly CollectionEntry<"docs">[]): CollectionEntry<"docs">[] {
  return [...entries].sort((left, right) => {
    const rank = sectionRank(left.id) - sectionRank(right.id)
    return rank || left.id.localeCompare(right.id)
  })
}

/** Converts documentation source and MDX presentation components into portable Markdown. */
export function normalizeMdxForMarkdown(source: string, format: "md" | "mdx" = "mdx"): string {
  const tree = createProcessor({ format }).parse(source) as SourceNode
  const replacements = collectTransforms(tree, source).sort((left, right) => right.start - left.start)

  return replacements
    .reduce(
      (markdown, replacement) =>
        markdown.slice(0, replacement.start) + replacement.value + markdown.slice(replacement.end),
      source
    )
    .replace(/^[\t ]+$/gm, "")
    .replace(/^[\t ]+(?=\[[^\n]+\]\([^\n]+\)[\t ]*$)/gm, "")
    .replace(/\n{3,}/g, "\n\n")
    .trim()
}

/** Rewrites root-relative and page-relative Markdown links/images to absolute canonical URLs. */
function absoluteMarkdownLinks(markdown: string, documentUrl: URL, site: URL): string {
  return markdown.replace(/(!?\[[^\n]*?\]\()(<)?([^\s)>]+)(>?)(?=[\s)])/g, (match, prefix, opening, href, closing) => {
    if (/^(?:[a-z][a-z\d+.-]*:|\/\/)/i.test(href)) return match

    const absoluteUrl = href.startsWith("/") ? new URL(withBase(href), site) : new URL(href, documentUrl)

    return `${prefix}${opening ?? ""}${absoluteUrl.href}${closing ?? ""}`
  })
}

/** Finds top-level MDX nodes inside Markdown so nested replacements stay isolated. */
function collectTransforms(node: SourceNode, source: string): Replacement[] {
  const replacements: Replacement[] = []

  for (const child of node.children ?? []) {
    const range = sourceRange(child)
    if (!range) continue

    if (child.type === "mdxjsEsm") {
      replacements.push({ ...range, value: "" })
      continue
    }

    if (isMdxElement(child)) {
      replacements.push({ ...range, value: renderMdxElement(child, source) })
      continue
    }

    replacements.push(...collectTransforms(child, source))
  }

  return replacements
}

function renderMdxElement(node: SourceNode, source: string): string {
  const name = node.name ?? ""
  const className = attribute(node, "class")

  if (name === "div" && className?.includes("api-reference-card")) {
    return apiReferenceCardMarkdown(node, source)
  }

  const body = renderMdxBody(node, source, ENTITY_BEARING_ELEMENTS.has(name))
  const title = attribute(node, "title")
  const description = attribute(node, "description")
  const href = attribute(node, "href")

  switch (name) {
    case "Aside": {
      const type = sentenceCase(attribute(node, "type") ?? "note")
      return `\n**${title ? `${type} — ${title}` : type}**\n\n${body}\n`
    }
    case "Badge":
      return `**${attribute(node, "text") ?? ""}**`
    case "Card":
      return `\n**${title ?? "Guide"}**\n\n${body}\n`
    case "div":
      return className?.includes("api-reference-grid")
        ? `\n${body.replace(/\n[\t \n]+(?=- )/g, "\n")}\n`
        : `\n${body}\n`
    case "CardGrid":
    case "Steps":
    case "Tabs":
    case "section":
    case "figure":
      return `\n${body}\n`
    case "TabItem":
      return `\n**${attribute(node, "label") ?? "Option"}**\n\n${body}\n`
    case "LinkCard":
      return `\n- [${title ?? href ?? "Reference"}](${href ?? "#"})${description ? ` — ${description}` : ""}\n`
    case "ArchitectureMap":
      return architectureMapMarkdown
    case "StepLifecycleFlow":
      return stepLifecycleFlowMarkdown
    case "SignalProtocolDiagram":
      return signalProtocolDiagramMarkdown
    case "TopologyDiagram":
      return topologyDiagramMarkdown
    case "RetryEscalationDiagram":
      return retryEscalationDiagramMarkdown
    case "RequestGuardFlow":
      return requestGuardFlowMarkdown
    case "IllustrationFigure":
      return illustrationFigureMarkdown(node)
    case "img": {
      const src = attribute(node, "src")
      const alt = attribute(node, "alt") ?? ""
      return src ? `![${alt}](${src})` : ""
    }
    case "nav":
      return navigationMarkdown(node, source)
    case "a": {
      const link = `[${collapseInlineWhitespace(body)}](${href ?? "#"})`
      return node.type === "mdxJsxFlowElement" ? `\n${link}\n` : link
    }
    case "h3":
      return `\n### ${collapseInlineWhitespace(body)}\n`
    case "code": {
      const inline = formatInlineCode(body)
      return node.type === "mdxJsxFlowElement" ? `\n${inline}\n` : inline
    }
    case "kbd":
      return formatInlineCode(body)
    case "strong":
    case "b": {
      const emphasized = `**${collapseInlineWhitespace(body)}**`
      return node.type === "mdxJsxFlowElement" ? `\n${emphasized}\n` : emphasized
    }
    case "em":
    case "i": {
      const italicized = `*${collapseInlineWhitespace(body)}*`
      return node.type === "mdxJsxFlowElement" ? `\n${italicized}\n` : italicized
    }
    case "span":
    case "small": {
      const text = collapseInlineWhitespace(body)
      return node.type === "mdxJsxFlowElement" ? `\n${text}\n` : text
    }
    case "br":
      return "\n"
    case "p": {
      const paragraph = collapseInlineWhitespace(body)
      return className?.includes("eyebrow") ? `\n**${paragraph}**\n` : `\n${paragraph}\n`
    }
    default: {
      if (!body) return ""
      return node.type === "mdxJsxTextElement" ? collapseInlineWhitespace(body) : `\n${body}\n`
    }
  }
}

function renderMdxBody(node: SourceNode, source: string, decodeEntities = false): string {
  const range = sourceRange(node)
  if (!range || !node.name) return ""

  const openingEnd = findOpeningTagEnd(source, range.start, range.end)
  const closingStart = source.lastIndexOf(`</${node.name}`, range.end)
  if (openingEnd < 0 || closingStart < openingEnd) return ""

  const inner = source.slice(openingEnd + 1, closingStart)
  const replacements = collectTransforms(node, source)
    .filter(replacement => replacement.start > openingEnd && replacement.end <= closingStart)
    .sort((left, right) => left.start - right.start)

  // Decode HTML entities only on unreplaced raw text slices so already-rendered children never double-decode.
  let cursor = 0
  const parts: string[] = []
  for (const replacement of replacements) {
    const start = replacement.start - openingEnd - 1
    const end = replacement.end - openingEnd - 1
    if (start < cursor) continue
    const rawGap = inner.slice(cursor, start)
    parts.push(decodeEntities ? decodeHtmlEntities(rawGap) : rawGap)
    parts.push(replacement.value)
    cursor = end
  }
  const trailing = inner.slice(cursor)
  parts.push(decodeEntities ? decodeHtmlEntities(trailing) : trailing)

  return dedent(parts.join(""))
}

/** Flattens `.api-reference-card` HTML blocks into compact single-line Markdown list entries. */
function apiReferenceCardMarkdown(node: SourceNode, source: string): string {
  const headerDiv = findMdxDescendants(node, child => child.name === "div")[0]
  const linkNode = findMdxDescendants(node, child => child.name === "a")[0]
  const paragraphNode = findMdxDescendants(node, child => child.name === "p")[0]
  const titleNode = headerDiv
    ? findMdxDescendants(headerDiv, child => child.name === "code" || child.name === "h3" || child.name === "strong")[0]
    : findMdxDescendants(node, child => child.name === "h3" || child.name === "code")[0]
  const badgeNode = headerDiv ? findMdxDescendants(headerDiv, child => child.name === "span")[0] : undefined

  const titleText = titleNode
    ? collapseInlineWhitespace(renderMdxBody(titleNode, source, true))
    : linkNode
      ? collapseInlineWhitespace(renderMdxBody(linkNode, source, true))
      : undefined
  const href = linkNode ? attribute(linkNode, "href") : undefined

  if (!titleText || !href) {
    const fallback = renderMdxBody(node, source)
    return fallback ? `\n${fallback}\n` : ""
  }

  const badgeText = badgeNode ? collapseInlineWhitespace(renderMdxBody(badgeNode, source, true)) : ""
  const summaryText = paragraphNode ? collapseInlineWhitespace(renderMdxBody(paragraphNode, source, true)) : ""
  const badgeSuffix = badgeText ? ` (${badgeText})` : ""
  const summarySuffix = summaryText ? ` — ${summaryText}` : ""

  return `\n- **[${titleText}](${href})**${badgeSuffix}${summarySuffix}\n`
}

function illustrationFigureMarkdown(node: SourceNode): string {
  const src = attribute(node, "src")
  const alt = attribute(node, "alt") ?? "Pipes architectural illustration"
  const caption = attribute(node, "caption")
  const eyebrow = attribute(node, "eyebrow")
  const lines: string[] = []

  if (eyebrow) lines.push(`**${eyebrow}**`)
  if (src) lines.push(`![${alt}](${src})`)
  if (caption) lines.push(`*${caption}*`)

  return lines.length > 0 ? `\n${lines.join("\n\n")}\n` : ""
}

function navigationMarkdown(node: SourceNode, source: string): string {
  const links = directMdxDescendants(node)
    .filter(child => child.name === "a")
    .map(child => {
      const href = attribute(child, "href") ?? "#"
      return `- [${collapseInlineWhitespace(renderMdxBody(child, source, true))}](${href})`
    })

  return links.length > 0 ? `\n**Documentation shortcuts**\n\n${links.join("\n")}\n` : ""
}

function directMdxDescendants(node: SourceNode): SourceNode[] {
  const descendants: SourceNode[] = []

  for (const child of node.children ?? []) {
    if (isMdxElement(child)) descendants.push(child)
    else descendants.push(...directMdxDescendants(child))
  }

  return descendants
}

function findMdxDescendants(node: SourceNode, predicate: (candidate: SourceNode) => boolean): SourceNode[] {
  const matches: SourceNode[] = []

  for (const child of node.children ?? []) {
    if (isMdxElement(child) && predicate(child)) matches.push(child)
    matches.push(...findMdxDescendants(child, predicate))
  }

  return matches
}

function sourceRange(node: SourceNode): { end: number; start: number } | undefined {
  const start = node.position?.start.offset
  const end = node.position?.end.offset
  return typeof start === "number" && typeof end === "number" ? { end, start } : undefined
}

function isMdxElement(node: SourceNode): boolean {
  return node.type === "mdxJsxFlowElement" || node.type === "mdxJsxTextElement"
}

function attribute(node: SourceNode, name: string): string | undefined {
  const value = node.attributes?.find(
    candidate => candidate.type === "mdxJsxAttribute" && candidate.name === name
  )?.value
  if (typeof value === "string") return decodeHtmlEntities(value)
  if (value && typeof value === "object" && typeof value.value === "string") return decodeHtmlEntities(value.value)
  return undefined
}

function findOpeningTagEnd(source: string, start: number, end: number): number {
  let quote: '"' | "'" | undefined

  for (let index = start; index < end; index += 1) {
    const character = source[index]
    if (quote) {
      if (character === quote && source[index - 1] !== "\\") quote = undefined
      continue
    }
    if (character === '"' || character === "'") quote = character
    else if (character === ">") return index
  }

  return -1
}

function decodeHtmlEntities(value: string): string {
  return value.replace(/&(#x[0-9a-f]+|#\d+|[a-z]+);/gi, (match, token: string) => {
    if (token[0] === "#") {
      const codePoint =
        token[1]?.toLowerCase() === "x"
          ? Number.parseInt(token.slice(2), 16)
          : Number.parseInt(token.slice(1), 10)
      return Number.isFinite(codePoint) ? String.fromCodePoint(codePoint) : match
    }
    return NAMED_HTML_ENTITIES[token.toLowerCase()] ?? match
  })
}

function formatInlineCode(value: string): string {
  const text = collapseInlineWhitespace(value)
  if (!text) return ""
  const longestTicks = Math.max(0, ...(text.match(/`+/g) ?? []).map(run => run.length))
  const fence = "`".repeat(longestTicks + 1)
  const needsPadding = text.startsWith("`") || text.endsWith("`") || (text.startsWith(" ") && text.endsWith(" "))
  return needsPadding ? `${fence} ${text} ${fence}` : `${fence}${text}${fence}`
}

function collapseInlineWhitespace(value: string): string {
  return value.replace(/[ \t]*\n[ \t]*/g, " ").trim()
}

function dedent(value: string): string {
  const lines = value.replace(/^\n+|\n+$/g, "").split("\n")
  const indents = lines.filter(line => line.trim()).map(line => line.match(/^[\t ]*/)![0].length)
  const indentation = indents.length > 0 ? Math.min(...indents) : 0

  return lines
    .map(line => line.slice(Math.min(indentation, line.length)))
    .join("\n")
    .trim()
}

function sentenceCase(value: string): string {
  return value.length > 0 ? value[0]!.toUpperCase() + value.slice(1) : value
}

const architectureMapMarkdown = `
**How Pipes splits work**

- **Contract — [\`defineWorkflow\`](/docs/workflows/):** State schema, \`run\` + \`pipe\` steps, and signals.
- **API / Client — [\`PipeApi\` / \`PipeClient\`](/docs/reference/pipe-api/):** Trigger with \`input\`, signal, cancel, and read runs.
- **Worker — [\`PipeServer\`](/docs/reference/pipe-server/):** Execute steps with typed \`ctx\` dependencies.
- **Storage — [SQLite / PostgreSQL](/docs/adapters/#storage-backends):** Durable state, clean I/O, history, signals, and locks.
`

const stepLifecycleFlowMarkdown = `
**Step execution flow**

- **Run (\`step.run()\`):** Validates \`input\`, executes with frozen read-only \`state\`, resolved \`ctx\`, and \`history\`, then validates \`output\`. Skipped on \`waitFor()\` wakeup.
- **Default (omitted \`pipe\`):** Implicit \`next()\` forwards \`output\` to the next step (or completes on the final step).
- **Pipe (\`step.pipe()\`):** Owns all state patches and routing via Move (\`next\`, \`goto\`, \`retry\` — all with optional durable \`delayMs\`), Pause (\`waitFor\`), or Terminate (\`done\`, \`fail\`).
- **Wakeup (\`waitFor()\` resume):** Re-enters \`pipe()\` directly with saved \`input\`, saved \`output\`, and \`signalData\` (or \`timedOutSignal\`)—never re-running \`run()\`.
- **Validate & commit:** Applies Immer patch, validates \`workflow.state\`, persists clean \`input\`/\`output\` and frozen state.
- **On error / timeout:** \`NonRetriableError\`, \`fail()\` (commits patch & note), or schema errors fail immediately; transient errors or \`timeoutMs\` retry via \`retryPolicy\`, then fail.
- **\`finally\`:** Disposes \`ctx[Symbol.asyncDispose]()\` after every attempt.
`

const signalProtocolDiagramMarkdown = `
**Early signal vs. normal wait**

- **Early signal (arrives before \`waitFor()\`):** \`client.signal()\` buffers \`"pending"\` (deduped by key) and returns \`{ status: "pending", delivered: false }\`; when \`pipe()\` returns \`waitFor(name)\`, it consumes immediately, validates schema, and resumes \`pipe()\` with saved \`input\` and \`output\`.
- **Normal wait (step parks before signal):** \`waitFor()\` parks at 0 worker slots and releases the lock; \`client.signal()\` persists the payload, wakes the run, and returns \`{ status: "delivered", delivered: true }\`; the worker validates schema and resumes \`pipe()\` directly without re-running \`run()\` (or runs \`onTimeout\`).
`

const topologyDiagramMarkdown = `
**Deployment topologies**

- **Embedded:** App + \`PipeApi\` + \`PipeServer\` in one Node process via \`server.client\`, backed by SQLite or PostgreSQL.
- **Standalone:** \`PipeServer\` with built-in \`/v1\` HTTP (remote callers use \`PipeClient.http\`), backed by SQLite or PostgreSQL.
- **Multi-node Postgres:** Stateless \`PipeApi\` replicas + \`PipeServer\` workers sharing PostgreSQL for state, locks, and crash takeover.
`

const retryEscalationDiagramMarkdown = `
**Infrastructure retries vs. semantic loops**

- **Infrastructure (\`step.retryPolicy\` on throws / timeout in \`run()\` or \`pipe()\`):** \`NonRetriableError\`, \`fail()\` (commits patch & note), or schema errors fail immediately; transient errors or \`timeoutMs\` back off up to \`maximumAttempts\` (default \`1\`); exhaustion fails directly and never triggers \`onExhausted\`.
- **Semantic (\`retry()\` & \`goto()\` from \`pipe()\`):** \`retry({ input?, delayMs? })\` re-runs \`run\` + \`pipe\` up to \`maxAttempts\` (default \`3\`); \`goto(target, { input?, delayMs? })\` jumps up to \`maxVisits\` (default \`5\`); budget exhaustion escalates via \`onExhausted\` (\`"fail"\`, \`{ waitFor }\`, or \`{ goto }\`).
- **Global cap:** \`maxTransitions\` (default \`25\`, max \`300\`) always hard-fails without \`onExhausted\`.
`

const requestGuardFlowMarkdown = `
**HTTP request guard pipeline**

- **Order:** \`Request\` (Node, Fastify, Express, or Hono) -> \`Health probes\` (\`GET\`/\`HEAD\` \`/health\` & \`/ready\` skip auth) -> \`Auth (401)\` (Bearer token or custom \`verify()\`) -> \`Content-Type (415)\` (requires \`application/json\`) -> \`Body limit (413)\` (enforces \`maxBodyBytes\`, \`1 MiB\`) -> \`JSON & Route (400)\` (body, query params, \`Idempotency-Key\`) -> \`PipeClient\` (returns \`{ data }\` or \`{ error }\`).
- **Mount path:** \`prefix + basePath -> /pipes/v1/...\`.
`

/** Builds the standalone Markdown representation served by each `/docs/...md` route. */
export function renderDocMarkdown(entry: CollectionEntry<"docs">, site: URL): string {
  const canonicalUrl = new URL(docsRouteFor(entry), site)
  const description = entry.data.description ? `${entry.data.description}\n\n` : ""
  const format = entry.filePath?.endsWith(".md") ? "md" : "mdx"
  const source = entry.body ?? ""
  const body = absoluteMarkdownLinks(normalizeMdxForMarkdown(source, format), canonicalUrl, site)

  return [
    `# ${entry.data.title}`,
    "",
    description.trimEnd(),
    `Canonical: ${canonicalUrl.href}`,
    `Documentation index: ${new URL(withBase("docs/"), site).href}`,
    `Complete documentation: ${new URL(withBase("docs/llms.txt"), site).href}`,
    "",
    body,
  ]
    .filter((line, index, lines) => line !== "" || lines[index - 1] !== "")
    .join("\n")
    .trim()
    .concat("\n")
}
