export const DEFAULT_SITE_URL = "https://pipes.we-are-singular.com"

export const siteMeta = {
  name: "Pipes — Durable TypeScript Workflows",
  shortName: "Pipes",
  docsTitle: "Pipes Docs",
  title: "Pipes — Embeddable Durable Workflows in TypeScript",
  description:
    "Embeddable TypeScript durable workflow orchestrator with immutable Immer state, Standard Schema validation, bounded stage transitions, OpenWorkflow execution, and framework-agnostic HTTP control APIs.",
  packageName: "@we-are-singular/pipes",
  locale: "en_US",
  repository: "https://github.com/we-are-singular/pipes",
  npm: "https://www.npmjs.com/package/@we-are-singular/pipes",
  organization: {
    name: "We Are Singular",
    url: "https://wearesingular.com",
  },
  image: {
    path: "og.jpg",
    type: "image/jpeg",
    width: 1024,
    height: 512,
    alt: "Pipes — glossy emerald warp-pipe with red stem beside bold PIPES lettering on warm paper.",
  },
} as const

/** Alias for callers following the sibling siteMetadata naming convention. */
export const siteMetadata = siteMeta

/**
 * Authoritative ordering of all 41 documentation slugs across the four sidebar areas
 * (Learn -> Adapters -> Cookbook -> Reference), used by `/llms.txt` and `/docs/llms.txt`.
 */
export const sectionOrder = [
  // Learn — Start here
  "docs",
  "docs/getting-started",
  "docs/project-layout",
  "docs/faq",
  "docs/changelog",
  // Learn — Core concepts
  "docs/concepts",
  "docs/workflows-and-state",
  "docs/signals",
  "docs/errors-and-retries",
  // Learn — Runtime & operations
  "docs/runtime-and-topologies",
  "docs/http-api",
  "docs/remote-client",
  "docs/testing",
  "docs/observability",
  // Learn — Extending Pipes
  "docs/extending/architecture",
  "docs/extending/contributing",
  // Adapters
  "docs/adapters",
  "docs/adapters/node",
  "docs/adapters/fastify",
  "docs/adapters/express",
  "docs/adapters/hono",
  "docs/adapters/storage",
  // Cookbook
  "docs/cookbook",
  "docs/cookbook/support-triage-aml",
  "docs/cookbook/vercel-ai-and-opencode",
  "docs/cookbook/fastify-sqlite",
  "docs/cookbook/webhooks-and-timeouts",
  "docs/cookbook/multi-node-postgres",
  "docs/cookbook/testing-workflows",
  // Reference — Index
  "docs/reference",
  // Reference — Core API
  "docs/reference/workflows-and-steps",
  "docs/reference/directives",
  "docs/reference/models",
  "docs/reference/errors",
  // Reference — Runtime & Client
  "docs/reference/pipe-server",
  "docs/reference/pipe-client",
  "docs/reference/hooks",
  // Reference — HTTP, Testing & Operations
  "docs/reference/pipe-api",
  "docs/reference/http-endpoints",
  "docs/reference/testing",
  "docs/reference/database-operations",
] as const

export type DocSlug = (typeof sectionOrder)[number]

/** Builds a root-relative URL that respects Astro's configured base path. */
export function withBase(path = ""): string {
  const base = `/${import.meta.env.BASE_URL.replace(/^\/+|\/+$/g, "")}`.replace(/^\/$/, "")
  const normalizedPath = path.replace(/^\/+/, "")
  return `${base}/${normalizedPath}`
}

/** Resolves the configured site URL with a deterministic fallback. */
export function resolveSiteUrl(site: URL | undefined): URL {
  return site ?? new URL(DEFAULT_SITE_URL)
}
