import { createHighlighter, createJavaScriptRegexEngine } from "shiki"

export type HighlightLang = "ts" | "json" | "bash"
export type HighlightTheme = "dark-plus" | "github-light"

const highlighterPromise = createHighlighter({
  themes: ["dark-plus", "github-light"],
  langs: ["ts", "json", "bash"],
  engine: createJavaScriptRegexEngine(),
})

function extractCodeInnerHtml(html: string): string {
  const start = html.indexOf("<code>")
  const end = html.lastIndexOf("</code>")
  return start === -1 || end === -1 ? "" : html.slice(start + "<code>".length, end)
}

/**
 * Highlights a source snippet at build time with Shiki and returns only the
 * inner HTML for placement inside a styled `<pre><code>` frame.
 */
export async function highlightCode(
  source: string,
  lang: HighlightLang = "ts",
  theme: HighlightTheme = "github-light"
): Promise<string> {
  const highlighter = await highlighterPromise
  const html = highlighter.codeToHtml(source.trim(), { lang, theme })
  return extractCodeInnerHtml(html)
}
