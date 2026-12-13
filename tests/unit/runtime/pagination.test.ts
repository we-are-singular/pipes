import { describe, expect, it } from "vitest"
import {
  decodeKeyset,
  decodeSeq,
  encodeKeyset,
  encodeSeq,
  isAfterKeyset,
  isBeforeKeyset,
  resolveLimit,
  takeKeysetPage,
  takeSeqPage,
} from "../../../src/runtime/pagination.js"

describe("runtime/pagination", () => {
  it("defaults to 50 and rejects limits outside 1..200", () => {
    expect(resolveLimit(undefined)).toBe(50)
    expect(resolveLimit(1)).toBe(1)
    expect(resolveLimit(200)).toBe(200)

    for (const limit of [0, 201, 1.5, Number.NaN]) {
      expect(() => resolveLimit(limit)).toThrow(expect.objectContaining({ code: "invalid_request", status: 400 }))
    }
  })

  it("round-trips keyset and sequence cursors", () => {
    const keyset = { createdAt: "2026-01-01T00:00:00.000Z", id: "run-1" }

    expect(decodeKeyset(encodeKeyset(keyset))).toEqual(keyset)
    expect(decodeSeq(encodeSeq(7))).toBe(7)
    expect(decodeKeyset(undefined)).toBeNull()
    expect(decodeKeyset("")).toBeNull()
    expect(decodeSeq(undefined)).toBeNull()
  })

  it("rejects cursors that are malformed or incomplete", () => {
    const malformed = ["not-base64!", Buffer.from("{broken").toString("base64url")]
    const wrongShape = [
      {},
      { createdAt: 5, id: "run-1" },
      { createdAt: "yesterday", id: "run-1" },
      { createdAt: "2026-01-01T00:00:00.000Z" },
      { seq: "7" },
      { seq: -1 },
      { seq: 1.5 },
    ]

    for (const cursor of malformed) {
      expect(() => decodeKeyset(cursor)).toThrow(expect.objectContaining({ code: "invalid_cursor", status: 400 }))
    }
    for (const shape of wrongShape) {
      const cursor = Buffer.from(JSON.stringify(shape), "utf8").toString("base64url")
      expect(() => decodeKeyset(cursor)).toThrow(expect.objectContaining({ code: "invalid_cursor" }))
      expect(() => decodeSeq(cursor)).toThrow(expect.objectContaining({ code: "invalid_cursor" }))
    }
  })

  it("compares rows against a keyset cursor on both directions", () => {
    const cursor = { createdAt: "2026-01-01T00:00:02.000Z", id: "b" }
    const laterTime = { createdAt: "2026-01-01T00:00:03.000Z", id: "a" }
    const sameTimeLaterId = { createdAt: cursor.createdAt, id: "c" }
    const sameTimeEarlierId = { createdAt: cursor.createdAt, id: "a" }

    for (const row of [laterTime, sameTimeLaterId]) {
      expect(isAfterKeyset(row, cursor)).toBe(true)
      expect(isBeforeKeyset(row, cursor)).toBe(false)
    }
    for (const row of [sameTimeEarlierId]) {
      expect(isAfterKeyset(row, cursor)).toBe(false)
      expect(isBeforeKeyset(row, cursor)).toBe(true)
    }
    expect(isAfterKeyset(cursor, cursor)).toBe(false)
    expect(isBeforeKeyset(cursor, cursor)).toBe(false)
  })

  it("signals a following page from the last row it returns", () => {
    const rows = ["a", "b", "c"].map(id => ({ id, createdAt: "2026-01-01T00:00:00.000Z" }))

    const full = takeKeysetPage(rows, 2, row => row)
    const last = takeKeysetPage(rows.slice(2), 2, row => row)

    expect(full.data.map(row => row.id)).toEqual(["a", "b"])
    expect(decodeKeyset(full.pagination.next ?? undefined)?.id).toBe("b")
    expect(last.data.map(row => row.id)).toEqual(["c"])
    expect(last.pagination.next).toBeNull()

    const seqs = [{ seq: 4 }, { seq: 5 }, { seq: 6 }]
    expect(decodeSeq(takeSeqPage(seqs, 2, row => row.seq).pagination.next ?? undefined)).toBe(5)
    expect(takeSeqPage(seqs, 3, row => row.seq).pagination.next).toBeNull()
  })
})
