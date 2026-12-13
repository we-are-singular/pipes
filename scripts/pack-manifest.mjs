import { existsSync, mkdirSync, readFileSync, unlinkSync, writeFileSync } from "node:fs"
import { dirname, join, resolve } from "node:path"
import { fileURLToPath } from "node:url"

const REPO_ROOT = resolve(dirname(fileURLToPath(import.meta.url)), "..")
const MANIFEST_PATH = join(REPO_ROOT, "package.json")
const BACKUP_DIR = join(REPO_ROOT, ".tmp")
const BACKUP_PATH = join(BACKUP_DIR, "pack-package.json.bak")

// Lifecycle hooks stripped from the packed tarball so consumers never trigger dev-only install scripts.
const STRIPPED_SCRIPTS = new Set(["prepare", "prepack", "postpack"])

function cleanManifest() {
  // Preserve the original raw bytes once so repeated `clean` calls never clobber the backup.
  let originalBytes
  if (existsSync(BACKUP_PATH)) {
    originalBytes = readFileSync(BACKUP_PATH)
  } else {
    originalBytes = readFileSync(MANIFEST_PATH)
    mkdirSync(BACKUP_DIR, { recursive: true })
    writeFileSync(BACKUP_PATH, originalBytes)
  }

  const manifest = JSON.parse(originalBytes.toString("utf8"))
  if (manifest.scripts && typeof manifest.scripts === "object") {
    manifest.scripts = Object.fromEntries(
      Object.entries(manifest.scripts).filter(([name]) => !STRIPPED_SCRIPTS.has(name))
    )
  }

  writeFileSync(MANIFEST_PATH, `${JSON.stringify(manifest, null, 2)}\n`, "utf8")
}

function restoreManifest() {
  if (!existsSync(BACKUP_PATH)) {
    return
  }

  const originalBytes = readFileSync(BACKUP_PATH)
  writeFileSync(MANIFEST_PATH, originalBytes)
  unlinkSync(BACKUP_PATH)
}

const command = process.argv[2]

if (command === "clean") {
  cleanManifest()
} else if (command === "restore") {
  restoreManifest()
} else {
  console.error(`Usage: node scripts/pack-manifest.mjs <clean|restore> (received: ${command ?? "none"})`)
  process.exit(1)
}
