import { fileURLToPath, URL } from "node:url"

const MARKDOWN_ENDPOINT = fileURLToPath(new URL("./endpoint.ts", import.meta.url))

/** Adds the static `/<docs-route>.md` alternate representation for every Starlight entry. */
export function docsMarkdownPlugin() {
  return {
    name: "pipes-docs-markdown",
    hooks: {
      "config:setup"({ addIntegration }) {
        // Register after Starlight's catch-all so the `.md` route wins in both dev and
        // static builds. Extension routes omit trailing slashes in Astro 7, matching static hosts.
        addIntegration({
          name: "pipes-docs-markdown-route",
          hooks: {
            "astro:config:setup"({ injectRoute }) {
              injectRoute({ pattern: "/[...path].md", entrypoint: MARKDOWN_ENDPOINT })
            },
          },
        })
      },
    },
  }
}
