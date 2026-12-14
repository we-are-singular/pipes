import type { APIContext } from "astro"
import { getCollection, type CollectionEntry } from "astro:content"
import { resolveSiteUrl, siteMeta, withBase } from "../../config/site"
import { renderDocMarkdown, sortDocEntries } from "../../lib/docs-markdown"

export const prerender = true

function renderEntry(entry: CollectionEntry<"docs">, site: URL): string {
  return renderDocMarkdown(entry, site).trim()
}

export async function GET({ site }: APIContext): Promise<Response> {
  const canonicalSite = resolveSiteUrl(site)
  const entries = sortDocEntries((await getCollection("docs")) as CollectionEntry<"docs">[])

  const introduction = [
    `# ${siteMeta.name} — complete documentation`,
    "",
    "This file concatenates every published Pipes documentation page for language models, coding agents, search tools, and offline reference.",
    "Core model: steps separate pure work (`run`: validated `input` + frozen `state` + `history` -> validated `output`) from state mutation and routing (optional `pipe`, defaulting to `next()`, returning one of 6 directives: `next`, `goto`, `retry` with `delayMs`, `waitFor` resuming directly into `pipe`, `done`, or `fail`).",
    `For the concise project overview, see ${new URL(withBase("llms.txt"), canonicalSite).href}.`,
    `For the navigable documentation website, see ${new URL(withBase("docs/"), canonicalSite).href}.`,
    `Package: \`${siteMeta.packageName}\` (ESM-only, Node.js 26+, MIT licensed).`,
    "",
    `Pages included: ${entries.length}`,
  ].join("\n")

  const body = [introduction, ...entries.map(entry => renderEntry(entry, canonicalSite))].join("\n\n---\n\n")

  return new Response(`${body}\n`, {
    headers: {
      "Content-Type": "text/plain; charset=utf-8",
      "X-Content-Type-Options": "nosniff",
    },
  })
}
