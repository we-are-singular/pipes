import type { StarlightUserConfig } from "@astrojs/starlight/types"

/**
 * Four top-level Starlight documentation areas rendered by DocsSidebar's area switcher:
 * Learn, Adapters, Cookbook, and Reference (41 documentation slugs).
 */
export const docsSidebar: NonNullable<StarlightUserConfig["sidebar"]> = [
  {
    label: "Learn",
    items: [
      {
        label: "Start here",
        items: [
          { label: "Overview", slug: "docs" },
          { label: "Quick Start", slug: "docs/getting-started" },
          { label: "Recommended project layout", slug: "docs/project-layout" },
          { label: "FAQ", slug: "docs/faq" },
          { label: "Changelog", slug: "docs/changelog" },
        ],
      },
      {
        label: "Core concepts",
        items: [
          { label: "Core concepts", slug: "docs/concepts" },
          { label: "Workflows, state & directives", slug: "docs/workflows-and-state" },
          { label: "Signals & human-in-the-loop", slug: "docs/signals" },
          { label: "Errors, retries & cancellation", slug: "docs/errors-and-retries" },
        ],
      },
      {
        label: "Runtime & operations",
        items: [
          { label: "Runtime & deployment topologies", slug: "docs/runtime-and-topologies" },
          { label: "HTTP control plane", slug: "docs/http-api" },
          { label: "Remote client & parity", slug: "docs/remote-client" },
          { label: "Testing workflows", slug: "docs/testing" },
          { label: "Metrics, hooks & logging", slug: "docs/observability" },
        ],
      },
      {
        label: "Extending Pipes",
        items: [
          { label: "How Pipes works internally", slug: "docs/extending/architecture" },
          { label: "Building adapters & contributing", slug: "docs/extending/contributing" },
        ],
      },
    ],
  },
  {
    label: "Adapters",
    items: [
      { label: "Adapters overview", slug: "docs/adapters" },
      {
        label: "HTTP framework adapters",
        items: [
          { label: "Node.js HTTP", slug: "docs/adapters/node" },
          { label: "Fastify v5", slug: "docs/adapters/fastify" },
          { label: "Express", slug: "docs/adapters/express" },
          { label: "Hono", slug: "docs/adapters/hono" },
        ],
      },
      {
        label: "Storage backends",
        items: [{ label: "SQLite & PostgreSQL", slug: "docs/adapters/storage" }],
      },
    ],
  },
  {
    label: "Cookbook",
    items: [
      { label: "Recipe index", slug: "docs/cookbook" },
      {
        label: "End-to-end recipes",
        items: [
          { label: "Agent workflows with AML", slug: "docs/cookbook/support-triage-aml" },
          { label: "Vercel AI & OpenCode steps", slug: "docs/cookbook/vercel-ai-and-opencode" },
          { label: "Single-process Fastify + SQLite", slug: "docs/cookbook/fastify-sqlite" },
          { label: "Webhooks, delays & SLA timeouts", slug: "docs/cookbook/webhooks-and-timeouts" },
          { label: "Multi-node PostgreSQL workers", slug: "docs/cookbook/multi-node-postgres" },
          { label: "Testing durable workflows", slug: "docs/cookbook/testing-workflows" },
        ],
      },
    ],
  },
  {
    label: "Reference",
    items: [
      { label: "Reference index", slug: "docs/reference" },
      {
        label: "Core API",
        items: [
          { label: "Workflows & steps", slug: "docs/reference/workflows-and-steps" },
          { label: "Directives & transitions", slug: "docs/reference/directives" },
          { label: "Run & telemetry models", slug: "docs/reference/models" },
          { label: "Errors & error codes", slug: "docs/reference/errors" },
        ],
      },
      {
        label: "Runtime & Client",
        items: [
          { label: "PipeServer", slug: "docs/reference/pipe-server" },
          { label: "PipeClient & HTTP client", slug: "docs/reference/pipe-client" },
          { label: "Lifecycle hooks", slug: "docs/reference/hooks" },
        ],
      },
      {
        label: "HTTP, Testing & Operations",
        items: [
          { label: "PipeApi & adapters", slug: "docs/reference/pipe-api" },
          { label: "HTTP /v1 endpoints", slug: "docs/reference/http-endpoints" },
          { label: "Testing harness", slug: "docs/reference/testing" },
          { label: "Database operations", slug: "docs/reference/database-operations" },
        ],
      },
    ],
  },
]
