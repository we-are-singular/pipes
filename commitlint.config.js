/** Explicit commit scopes for `@we-are-singular/pipes`. */
export const commitScopes = ["core", "runtime", "http", "client", "testing", "docs", "examples", "deps", "root"]

/** Allowed Conventional Commit types plus team aliases (`feature`, `tools`, `design`). */
export const commitTypes = [
  "build",
  "ci",
  "tools",
  "docs",
  "feat",
  "feature",
  "fix",
  "perf",
  "refactor",
  "design",
  "style",
  "test",
  "revert",
  "release",
]

/** Cross-cutting types that may omit an explicit scope. */
export const unscopedCommitTypes = ["build", "ci", "docs", "tools", "style", "revert", "release"]

export default {
  extends: ["@commitlint/config-conventional"],
  rules: {
    "type-enum": [2, "always", commitTypes],
    "subject-case": [0],
    "pipes-scope": [2, "always"],
    "subject-after-ticket-case": [2, "always"],
  },
  plugins: [
    {
      rules: {
        "pipes-scope": (parsed, when) => {
          const isValid = parsed.scope ? commitScopes.includes(parsed.scope) : unscopedCommitTypes.includes(parsed.type)
          return [
            when === "never" ? !isValid : isValid,
            `Scope must be one of [${commitScopes.join(", ")}]; only [${unscopedCommitTypes.join(", ")}] may omit it`,
          ]
        },
        "subject-after-ticket-case": (parsed, when) => {
          if (!parsed.subject) return [false, "Subject is required"]
          const subject = String(parsed.subject).trim()
          const withoutTicket = subject.replace(/^(?:(?:ISSUE|TICKET)-\d+|#\d+)(?::)?\s+/, "")
          const isLowercase = withoutTicket.length > 0 && withoutTicket === withoutTicket.toLowerCase()
          const isValid = when === "never" ? !isLowercase : isLowercase
          return [isValid, "Subject must be lowercase after an optional ISSUE-123, TICKET-123, or #123 prefix"]
        },
      },
    },
  ],
}
