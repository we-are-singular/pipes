import { describe, expect, it } from "vitest"
import { createId } from "../../../src/runtime/id.js"

const UUID_V7 = /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/

/**
 * Whether `a` sorts before `b` as text, the way a database orders an id column. Ids are strings, so this
 * is a comparison of code units rather than the numeric one the comparison matchers expect.
 */
function precedes(a: string, b: string): boolean {
  return a < b
}

/** Unix timestamp embedded in the leading 48 bits of a UUIDv7. */
function embeddedMs(id: string): number {
  return Number.parseInt(id.slice(0, 8) + id.slice(9, 13), 16)
}

describe("runtime/id", () => {
  it("generates valid UUIDv7 identifiers", () => {
    const id = createId(1_700_000_000_000)

    expect(id).toMatch(UUID_V7)
    expect(embeddedMs(id)).toBe(1_700_000_000_000)
  })

  it("sorts by creation time across milliseconds", () => {
    const earlier = createId(1_700_000_000_000)
    const later = createId(1_700_000_000_001)

    expect(precedes(earlier, later)).toBe(true)
  })

  it("stays strictly increasing for many ids inside one millisecond", () => {
    const ids = Array.from({ length: 5_000 }, () => createId(1_700_000_000_000))

    expect(new Set(ids).size).toBe(ids.length)
    for (let i = 1; i < ids.length; i += 1) {
      expect(precedes(ids[i - 1]!, ids[i]!)).toBe(true)
    }
  })

  it("never moves backwards when the wall clock does", () => {
    const first = createId(1_700_000_000_500)
    const fromRewoundClock = createId(1_700_000_000_100)

    expect(precedes(first, fromRewoundClock)).toBe(true)
    expect(embeddedMs(fromRewoundClock)).toBeGreaterThanOrEqual(1_700_000_000_500)
  })
})
