import type { StarlightUserConfig } from "@astrojs/starlight/types"

/**
 * Three top-level Starlight documentation areas rendered by DocsSidebar's area switcher:
 * Learn, Adapters, and Reference.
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
          { label: "Core concepts", slug: "docs/concepts" },
          { label: "FAQ", slug: "docs/faq" },
          { label: "Changelog", slug: "docs/changelog" },
        ],
      },
      {
        label: "Building workflows",
        items: [
          { label: "Context & dependencies", slug: "docs/context" },
          { label: "Workflows", slug: "docs/workflows" },
          { label: "State & patches", slug: "docs/state-and-patches" },
          {
            label: "Steps",
            items: [
              { label: "Steps overview", slug: "docs/steps" },
              { label: "The run() handler", slug: "docs/steps/run" },
              { label: "The pipe() handler", slug: "docs/steps/pipe" },
            ],
          },
          {
            label: "Directives",
            items: [
              { label: "Overview & loop limits", slug: "docs/directives" },
              { label: "next()", slug: "docs/directives/next" },
              { label: "done()", slug: "docs/directives/done" },
              { label: "goto()", slug: "docs/directives/goto" },
              { label: "retry()", slug: "docs/directives/retry" },
              { label: "waitFor()", slug: "docs/directives/wait-for" },
              { label: "fail()", slug: "docs/directives/fail" },
            ],
          },
          { label: "Signals & waits", slug: "docs/signals" },
          { label: "Scheduling", slug: "docs/scheduling" },
          { label: "Errors & retries", slug: "docs/errors-and-retries" },
          { label: "Cancellation & recovery", slug: "docs/cancellation" },
        ],
      },
      {
        label: "HTTP & clients",
        items: [
          { label: "HTTP API", slug: "docs/http-api" },
          { label: "Remote client", slug: "docs/remote-client" },
        ],
      },
      {
        label: "Testing",
        items: [{ label: "Testing workflows", slug: "docs/testing" }],
      },
      {
        label: "Deploying",
        items: [
          { label: "Production overview", slug: "docs/deploying" },
          { label: "Topologies & scaling", slug: "docs/deploying/topologies" },
          { label: "Worker lifecycle & shutdown", slug: "docs/deploying/worker-lifecycle" },
          { label: "Database & migrations", slug: "docs/deploying/database" },
          { label: "Telemetry & metrics", slug: "docs/deploying/telemetry" },
          { label: "Lifecycle hooks", slug: "docs/deploying/hooks" },
          { label: "Logging", slug: "docs/deploying/logging" },
        ],
      },
      {
        label: "Cookbook",
        items: [
          { label: "Recipe index", slug: "docs/cookbook" },
          { label: "Webhooks", slug: "docs/cookbook/webhooks" },
          { label: "Scheduled workflows", slug: "docs/cookbook/scheduled-workflows" },
          { label: "Delays & SLA timeouts", slug: "docs/cookbook/delays-and-timeouts" },
          { label: "Vercel AI SDK", slug: "docs/cookbook/vercel-ai" },
          { label: "OpenCode SDK", slug: "docs/cookbook/opencode" },
          { label: "Agent workflows with AML", slug: "docs/cookbook/support-triage-aml" },
          { label: "Fastify + SQLite service", slug: "docs/cookbook/fastify-sqlite" },
          { label: "Multi-node PostgreSQL workers", slug: "docs/cookbook/multi-node-postgres" },
          { label: "Testing with Vitest", slug: "docs/cookbook/testing-workflows" },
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
        label: "HTTP frameworks",
        items: [
          { label: "Node.js HTTP", slug: "docs/adapters/node" },
          { label: "Fastify", slug: "docs/adapters/fastify" },
          { label: "Express", slug: "docs/adapters/express" },
          { label: "Hono", slug: "docs/adapters/hono" },
        ],
      },
      {
        label: "Storage backends",
        items: [
          { label: "SQLite", slug: "docs/adapters/sqlite" },
          { label: "PostgreSQL", slug: "docs/adapters/postgresql" },
        ],
      },
    ],
  },
  {
    label: "Reference",
    items: [
      { label: "Reference index", slug: "docs/reference" },
      {
        label: "Authoring",
        items: [
          { label: "Context", slug: "docs/reference/context" },
          { label: "Workflows", slug: "docs/reference/workflows" },
          { label: "Steps", slug: "docs/reference/steps" },
          { label: "Directives", slug: "docs/reference/directives" },
          { label: "Errors", slug: "docs/reference/errors" },
        ],
      },
      {
        label: "Runtime",
        items: [
          { label: "PipeServer", slug: "docs/reference/pipe-server" },
          { label: "PipeClient", slug: "docs/reference/pipe-client" },
          { label: "Runs & history", slug: "docs/reference/runs" },
          { label: "Lifecycle hooks", slug: "docs/reference/hooks" },
        ],
      },
      {
        label: "HTTP",
        items: [
          { label: "PipeApi", slug: "docs/reference/pipe-api" },
          { label: "HTTP /v1 endpoints", slug: "docs/reference/http-endpoints" },
        ],
      },
      {
        label: "Testing",
        items: [{ label: "Testing harness", slug: "docs/reference/testing" }],
      },
    ],
  },
]
