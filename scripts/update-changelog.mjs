import { execFileSync } from "node:child_process"
import { existsSync, readFileSync, writeFileSync } from "node:fs"
import { dirname, resolve } from "node:path"
import { fileURLToPath } from "node:url"

const REPO_ROOT = resolve(dirname(fileURLToPath(import.meta.url)), "..")
const DEFAULT_CHANGELOG_PATH = "docs/src/content/docs/docs/changelog.md"
const SEMVER_PATTERN = /^\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?$/
const COMMIT_HEADER_PATTERN = /^([a-z]+)(?:\(([^)]+)\))?(!)?:\s+(.+)$/
const BREAKING_FOOTER_PATTERN = /^BREAKING[ -]CHANGE:\s*(.+)$/m
const FRONTMATTER_PATTERN = /^---\r?\n[\s\S]*?\r?\n---(?:\r?\n|$)/

const SECTION_ORDER = [
  { key: "breaking", heading: "Breaking Changes" },
  { key: "features", heading: "Features" },
  { key: "fixes", heading: "Bug Fixes" },
  { key: "perf", heading: "Performance" },
  { key: "docs", heading: "Documentation" },
]

const TYPE_TO_SECTION = {
  feat: "features",
  feature: "features",
  fix: "fixes",
  perf: "perf",
  docs: "docs",
}

function printUsage() {
  console.error("Usage: node scripts/update-changelog.mjs <version> [--file <path>] [--dry-run]")
}

function escapeRegExp(value) {
  return value.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")
}

function parseArgs(argv) {
  let rawVersion
  let filePath = DEFAULT_CHANGELOG_PATH
  let dryRun = false

  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i]
    if (arg === "--dry-run") {
      dryRun = true
    } else if (arg === "--file") {
      const nextArg = argv[i + 1]
      if (!nextArg || nextArg.startsWith("-")) {
        console.error("Missing path argument for --file")
        printUsage()
        process.exit(1)
      }
      filePath = nextArg
      i += 1
    } else if (arg.startsWith("-")) {
      console.error(`Unknown option: ${arg}`)
      printUsage()
      process.exit(1)
    } else if (!rawVersion) {
      rawVersion = arg
    } else {
      console.error(`Unexpected argument: ${arg}`)
      printUsage()
      process.exit(1)
    }
  }

  if (!rawVersion) {
    console.error("Missing required <version> argument")
    printUsage()
    process.exit(1)
  }

  const version = rawVersion.replace(/^v/, "")
  if (!SEMVER_PATTERN.test(version)) {
    console.error(`Invalid semver version: ${rawVersion}`)
    process.exit(1)
  }

  return { version, filePath: resolve(REPO_ROOT, filePath), dryRun }
}

function getLatestVersionTag() {
  try {
    const tag = execFileSync("git", ["describe", "--tags", "--abbrev=0", "--match", "v[0-9]*"], {
      cwd: REPO_ROOT,
      encoding: "utf8",
      stdio: ["ignore", "pipe", "ignore"],
    }).trim()
    return tag || null
  } catch {
    return null
  }
}

function collectCommitsSince(tag) {
  const args = ["log"]
  if (tag) {
    args.push(`${tag}..HEAD`)
  }
  args.push("--format=%s%x1f%b%x1e")

  const raw = execFileSync("git", args, {
    cwd: REPO_ROOT,
    encoding: "utf8",
    stdio: ["ignore", "pipe", "pipe"],
  })

  const commits = []
  for (const record of raw.split("\x1e")) {
    const trimmed = record.trim()
    if (!trimmed) continue

    const [subjectLine = "", body = ""] = trimmed.split("\x1f")
    const match = COMMIT_HEADER_PATTERN.exec(subjectLine.trim())
    if (!match) continue

    const [, type, scope, bang, description] = match
    if (type === "release") continue

    const isBreaking = Boolean(bang) || BREAKING_FOOTER_PATTERN.test(body)
    commits.push({
      type,
      scope: scope?.trim() || null,
      description: description.trim(),
      isBreaking,
    })
  }

  return commits
}

function formatBullet(commit) {
  const prefix = commit.scope ? `**${commit.scope}:** ` : ""
  return `- ${prefix}${commit.description}`
}

function buildReleaseSection(version, date, commits) {
  const groups = {
    breaking: [],
    features: [],
    fixes: [],
    perf: [],
    docs: [],
  }

  for (const commit of commits) {
    if (commit.isBreaking) {
      groups.breaking.push(formatBullet(commit))
      continue
    }

    const sectionKey = Object.hasOwn(TYPE_TO_SECTION, commit.type) ? TYPE_TO_SECTION[commit.type] : null
    if (sectionKey) {
      groups[sectionKey].push(formatBullet(commit))
    }
  }

  const lines = [`## v${version} (${date})`]
  let hasEntries = false

  for (const { key, heading } of SECTION_ORDER) {
    const entries = groups[key]
    if (entries.length === 0) continue

    hasEntries = true
    lines.push("", `### ${heading}`, "", ...entries)
  }

  if (!hasEntries) {
    lines.push("", "- Maintenance release.")
  }

  return lines.join("\n")
}

function hasVersionHeading(content, version) {
  const pattern = new RegExp(`^## v${escapeRegExp(version)}(?:\\s|$)`, "m")
  return pattern.test(content)
}

function insertReleaseSection(content, section) {
  const frontmatterMatch = FRONTMATTER_PATTERN.exec(content)
  const searchStart = frontmatterMatch ? frontmatterMatch[0].length : 0
  const body = content.slice(searchStart)
  const headingMatch = /^## /m.exec(body)

  if (headingMatch) {
    const insertIndex = searchStart + headingMatch.index
    const before = content.slice(0, insertIndex).trimEnd()
    const after = content.slice(insertIndex)
    return before ? `${before}\n\n${section}\n\n${after}` : `${section}\n\n${after}`
  }

  const before = content.trimEnd()
  return before ? `${before}\n\n${section}\n` : `${section}\n`
}

function main() {
  const { version, filePath, dryRun } = parseArgs(process.argv.slice(2))
  const fileExists = existsSync(filePath)

  if (!fileExists && !dryRun) {
    console.error(`Changelog file not found: ${filePath}`)
    process.exit(1)
  }

  const existingContent = fileExists ? readFileSync(filePath, "utf8") : ""
  if (existingContent && hasVersionHeading(existingContent, version)) {
    return
  }

  const latestTag = getLatestVersionTag()
  const commits = collectCommitsSince(latestTag)
  const today = new Date().toISOString().slice(0, 10)
  const section = buildReleaseSection(version, today, commits)

  if (dryRun) {
    process.stdout.write(`${section}\n`)
    return
  }

  const updatedContent = insertReleaseSection(existingContent, section)
  writeFileSync(filePath, updatedContent, "utf8")
}

main()
