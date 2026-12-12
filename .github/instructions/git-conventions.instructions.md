---
applyTo: "**"
---

# Git Commit Conventions

## Format

```text
type(scope): subject
```

## Types

Allowed types: `build`, `ci`, `tools`, `docs`, `feat`, `feature`, `fix`, `perf`, `refactor`, `design`, `style`, `test`, `revert`, `release`.

Prefer `feat` for new features (`feature` is an accepted alias). Use `tools` or `build` instead of `chore`.

## Scopes

Allowed scopes: `core`, `runtime`, `http`, `client`, `testing`, `docs`, `examples`, `deps`, `root`.

Scope is required for code and test changes. `build`, `ci`, `docs`, `tools`, `style`, `revert`, and `release` may omit it when cross-cutting. An explicit scope must always match the allowed list.

## Subject

Use lowercase imperative mood with no trailing period. Optional ticket prefixes are allowed: `ISSUE-123`, `TICKET-123`, or `#123`.

## Examples

```text
feat(core): add deterministic workflow reducer
fix(runtime): fence stale projection updates by transition sequence
test(http): cover fail-closed bearer authentication
docs: update quick start commands
ci: upload v8 coverage report artifact
```
