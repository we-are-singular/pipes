import type { APIContext, GetStaticPaths } from "astro"
import { getCollection, type CollectionEntry } from "astro:content"
import { resolveSiteUrl } from "../../config/site"
import { renderDocMarkdown } from "../../lib/docs-markdown"

interface Props {
  entry?: CollectionEntry<"docs">
}

export const prerender = true

export const getStaticPaths: GetStaticPaths = async () => {
  const entries = (await getCollection("docs")) as CollectionEntry<"docs">[]

  return entries.map(entry => ({
    params: { path: entry.id },
    props: { entry },
  }))
}

export function GET({ props, site }: APIContext<Props>): Response {
  const entry = props.entry as CollectionEntry<"docs">
  const canonicalSite = resolveSiteUrl(site)
  const markdown = renderDocMarkdown(entry, canonicalSite)

  return new Response(markdown, {
    headers: {
      "Content-Type": "text/markdown; charset=utf-8",
      "Content-Disposition": "inline",
      "X-Content-Type-Options": "nosniff",
    },
  })
}
