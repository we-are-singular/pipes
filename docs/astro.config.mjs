import { createRequire } from "node:module"

import { defineConfig } from "astro/config"
import { unified } from "@astrojs/markdown-remark"
import sitemap from "@astrojs/sitemap"
import starlight from "@astrojs/starlight"
import tailwindcss from "@tailwindcss/vite"
import { docsSidebar } from "./src/config/sidebar"
import { docsMarkdownPlugin } from "./src/plugins/docs-markdown/plugin.mjs"
import remarkBasePath from "./src/plugins/remark-base-path.mjs"
import { sitemapAliasPlugin } from "./src/plugins/sitemap-alias.mjs"

const base = process.env.SITE_BASE ?? "/"
const site = (process.env.SITE_URL ?? "https://we-are-singular.github.io").replace(/\/$/, "")

export default defineConfig({
  base,
  site,
  server: { port: 4321 },
  output: "static",
  trailingSlash: "always",
  markdown: {
    // Keep the unified remark pipeline so remarkBasePath rewrites root-relative links
    // cleanly for both custom domains (`/`) and GitHub Project Pages (`/pipes/`).
    processor: unified({
      remarkPlugins: [[remarkBasePath, { base }]],
    }),
  },
  vite: {
    plugins: [tailwindcss()],
    resolve: {
      alias: {
        // Ensure prerendering resolves Astro's own cookie 2 package rather than any
        // ancestor workspace dependency.
        cookie: createRequire(import.meta.resolve("astro")).resolve("cookie"),
      },
    },
  },
  integrations: [
    starlight({
      title: "Pipes Docs",
      description:
        "Learn, build, and operate embeddable durable TypeScript workflows with @we-are-singular/pipes.",
      disable404Route: true,
      favicon: "/favicon.svg",
      social: [{ icon: "github", label: "GitHub", href: "https://github.com/we-are-singular/pipes" }],
      customCss: ["./src/styles/starlight.css"],
      components: {
        Head: "./src/components/docs/DocHead.astro",
        Hero: "./src/components/docs/DocHero.astro",
        PageTitle: "./src/components/docs/DocPageTitle.astro",
        Sidebar: "./src/components/docs/DocsSidebar.astro",
        SiteTitle: "./src/components/docs/DocSiteTitle.astro",
      },
      plugins: [docsMarkdownPlugin()],
      expressiveCode: {
        styleOverrides: {
          borderColor: ["#5A6373", "#111816"],
          borderRadius: "0.65rem",
          borderWidth: "1.5px",
          codeBackground: ["#14171D", "#FFFFFF"],
          codeFontFamily: "var(--sl-font-mono)",
          codeFontSize: "0.84rem",
          codeLineHeight: "1.68",
          codePaddingBlock: "1rem",
          codePaddingInline: "1.05rem",
          frames: {
            editorActiveTabBackground: ["#1D2129", "#111816"],
            editorActiveTabBorderColor: ["#5A6373", "#111816"],
            editorActiveTabForeground: ["#F1F3F6", "#FAFBF9"],
            editorActiveTabIndicatorBottomColor: ["transparent", "transparent"],
            editorActiveTabIndicatorTopColor: ["#44B368", "#227C37"],
            editorTabBarBackground: ["#181B21", "#F1F4F2"],
            editorTabBarBorderBottomColor: ["#303642", "#111816"],
            editorTabBarBorderColor: ["#5A6373", "#111816"],
            frameBoxShadowCssValue: "var(--pipes-shadow-xs)",
            terminalBackground: ["#14171D", "#FFFFFF"],
            terminalTitlebarBackground: ["#1D2129", "#111816"],
            terminalTitlebarBorderBottomColor: ["#303642", "#111816"],
            terminalTitlebarDotsForeground: ["#868E9C", "#58D66E"],
            terminalTitlebarDotsOpacity: "0.8",
            terminalTitlebarForeground: ["#E6EAF0", "#FAFBF9"],
          },
          uiFontFamily: "var(--sl-font-mono)",
        },
      },
      editLink: {
        baseUrl: "https://github.com/we-are-singular/pipes/edit/main/docs",
      },
      lastUpdated: true,
      tableOfContents: { minHeadingLevel: 2, maxHeadingLevel: 3 },
      sidebar: docsSidebar,
    }),
    sitemap({
      filter: page => !page.endsWith(".md") && !page.endsWith(".txt"),
    }),
    sitemapAliasPlugin(),
  ],
})
