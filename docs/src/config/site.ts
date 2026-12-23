export const DEFAULT_SITE_URL = "https://pipes.wearesingular.com"

export const siteMeta = {
  name: "Pipes — Durable TypeScript Workflows",
  shortName: "Pipes",
  docsTitle: "Pipes Docs",
  title: "Pipes — Durable Workflows in TypeScript",
  description:
    "Run multi-step TypeScript jobs that survive crashes, pause for webhooks or approvals, and expose a built-in HTTP API. Built on OpenWorkflow for SQLite and PostgreSQL.",
  packageName: "@we-are-singular/pipes",
  locale: "en_US",
  repository: "https://github.com/we-are-singular/pipes",
  openworkflow: "https://github.com/openworkflowdev/openworkflow",
  npm: "https://www.npmjs.com/package/@we-are-singular/pipes",
  organization: {
    name: "We Are Singular",
    url: "https://wearesingular.com",
  },
  image: {
    path: "og.jpg",
    type: "image/jpeg",
    width: 1280,
    height: 640,
    alt: "Pipes — Durable workflows in TypeScript, with the Pipes logo, npm install @we-are-singular/pipes, and pipes.wearesingular.com.",
  },
} as const

/** Alias for callers following the sibling siteMetadata naming convention. */
export const siteMetadata = siteMeta

/**
 * Authoritative ordering of all documentation slugs across the three sidebar areas
 * (Learn -> Adapters -> Reference), used by `/llms.txt` and `/docs/llms.txt`.
 */
export const sectionOrder = [
  // Learn — Start here
  "docs",
  "docs/getting-started",
  "docs/project-layout",
  "docs/concepts",
  "docs/faq",
  "docs/changelog",
  // Learn — Building workflows
  "docs/context",
  "docs/workflows",
  "docs/state-and-patches",
  "docs/steps",
  "docs/steps/run",
  "docs/steps/pipe",
  "docs/directives",
  "docs/directives/next",
  "docs/directives/done",
  "docs/directives/goto",
  "docs/directives/retry",
  "docs/directives/wait-for",
  "docs/directives/fail",
  "docs/signals",
  "docs/scheduling",
  "docs/errors-and-retries",
  "docs/cancellation",
  // Learn — HTTP & clients
  "docs/http-api",
  "docs/remote-client",
  // Learn — Testing
  "docs/testing",
  // Learn — Deploying
  "docs/deploying",
  "docs/deploying/topologies",
  "docs/deploying/worker-lifecycle",
  "docs/deploying/database",
  "docs/deploying/telemetry",
  "docs/deploying/hooks",
  "docs/deploying/logging",
  // Learn — Cookbook
  "docs/cookbook",
  "docs/cookbook/webhooks",
  "docs/cookbook/scheduled-workflows",
  "docs/cookbook/delays-and-timeouts",
  "docs/cookbook/vercel-ai",
  "docs/cookbook/opencode",
  "docs/cookbook/support-triage-aml",
  "docs/cookbook/fastify-sqlite",
  "docs/cookbook/multi-node-postgres",
  "docs/cookbook/testing-workflows",
  // Learn — Extending Pipes
  "docs/extending/architecture",
  "docs/extending/contributing",
  // Adapters
  "docs/adapters",
  "docs/adapters/node",
  "docs/adapters/fastify",
  "docs/adapters/express",
  "docs/adapters/hono",
  "docs/adapters/sqlite",
  "docs/adapters/postgresql",
  // Reference — Index
  "docs/reference",
  // Reference — Authoring
  "docs/reference/context",
  "docs/reference/workflows",
  "docs/reference/steps",
  "docs/reference/directives",
  "docs/reference/errors",
  // Reference — Runtime
  "docs/reference/pipe-server",
  "docs/reference/pipe-client",
  "docs/reference/runs",
  "docs/reference/hooks",
  // Reference — HTTP
  "docs/reference/pipe-api",
  "docs/reference/http-endpoints",
  // Reference — Testing
  "docs/reference/testing",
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
