import { isPlainObject } from "../core/state.js"
import { fail } from "./errors.js"

/** One page of an ordered list. `pagination.next` is an opaque cursor for the following page. */
export interface Page<T> {
  readonly data: readonly T[]
  readonly pagination: { readonly next: string | null }
}

export interface PageRequest {
  readonly limit?: number
  readonly cursor?: string
}

/** Keyset position over `(created_at, id)`. Unique per row, so pages stay stable while rows are inserted. */
export interface KeysetCursor {
  readonly createdAt: string
  readonly id: string
}

const DEFAULT_PAGE_SIZE = 50
const MAX_PAGE_SIZE = 200

export function resolveLimit(limit: number | undefined): number {
  if (limit === undefined) return DEFAULT_PAGE_SIZE
  if (!Number.isInteger(limit) || limit < 1 || limit > MAX_PAGE_SIZE) {
    throw fail("invalid_request", `limit must be an integer between 1 and ${MAX_PAGE_SIZE}.`, 400)
  }
  return limit
}

function invalidCursor(): never {
  throw fail("invalid_cursor", "Malformed pagination cursor.", 400)
}

function encode(value: unknown): string {
  return Buffer.from(JSON.stringify(value), "utf8").toString("base64url")
}

function decode(raw: string): Record<string, unknown> {
  let parsed: unknown
  try {
    parsed = JSON.parse(Buffer.from(raw, "base64url").toString("utf8"))
  } catch {
    invalidCursor()
  }
  if (!isPlainObject(parsed)) invalidCursor()
  return parsed
}

export function encodeKeyset(cursor: KeysetCursor): string {
  return encode(cursor)
}

export function decodeKeyset(raw: string | undefined): KeysetCursor | null {
  if (raw === undefined || raw === "") return null
  const value = decode(raw)
  // A timestamp the database cannot parse would surface as a driver error, not as a bad cursor.
  if (
    typeof value.id !== "string" ||
    typeof value.createdAt !== "string" ||
    Number.isNaN(Date.parse(value.createdAt))
  ) {
    invalidCursor()
  }
  return { createdAt: value.createdAt, id: value.id }
}

export function encodeSeq(seq: number): string {
  return encode({ seq })
}

export function decodeSeq(raw: string | undefined): number | null {
  if (raw === undefined || raw === "") return null
  const value = decode(raw)
  if (typeof value.seq !== "number" || !Number.isInteger(value.seq) || value.seq < 0) invalidCursor()
  return value.seq
}

/** Row shape needed to continue a keyset page after a given row. */
export interface KeysetRow {
  readonly createdAt: string
  readonly id: string
}

/** True when `row` sorts strictly after `cursor` in ascending `(created_at, id)` order. */
export function isAfterKeyset(row: KeysetRow, cursor: KeysetCursor): boolean {
  return row.createdAt > cursor.createdAt || (row.createdAt === cursor.createdAt && row.id > cursor.id)
}

/** True when `row` sorts strictly after `cursor` in descending `(created_at, id)` order. */
export function isBeforeKeyset(row: KeysetRow, cursor: KeysetCursor): boolean {
  return row.createdAt < cursor.createdAt || (row.createdAt === cursor.createdAt && row.id < cursor.id)
}

/**
 * Turn an over-fetched batch (`limit + 1` rows when more exist) into a page, deriving the keyset cursor
 * from the last row actually returned. `position` reads the cursor fields off the raw row.
 */
export function takeKeysetPage<T>(rows: readonly T[], limit: number, position: (row: T) => KeysetRow): Page<T> {
  const data = rows.slice(0, limit)
  const last = data[data.length - 1]
  return { data, pagination: { next: rows.length > limit && last ? encodeKeyset(position(last)) : null } }
}

/** Same as `takeKeysetPage`, for ledgers that are ordered by a dense sequence number. */
export function takeSeqPage<T>(rows: readonly T[], limit: number, seqOf: (row: T) => number): Page<T> {
  const data = rows.slice(0, limit)
  const last = data[data.length - 1]
  return { data, pagination: { next: rows.length > limit && last ? encodeSeq(seqOf(last)) : null } }
}
