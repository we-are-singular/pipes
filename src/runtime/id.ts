import { randomFillSync } from "node:crypto"

const scratch = new Uint8Array(8)
let lastMs = 0
let counter = 0

/**
 * Generate a UUIDv7 (RFC 9562): the leading 48 bits are the Unix millisecond, so ids sort by creation
 * order. A 12-bit counter keeps ids strictly increasing within one millisecond, which makes
 * `(created_at, id)` keyset pages follow insertion order even when rows share a timestamp.
 */
export function createId(nowMs: number = Date.now()): string {
  let ms = nowMs < lastMs ? lastMs : nowMs
  if (ms === lastMs) {
    if (counter < 0xfff) counter += 1
    else {
      ms = lastMs + 1
      counter = 0
    }
  } else counter = 0
  lastMs = ms

  randomFillSync(scratch)
  const bytes = Buffer.alloc(16)
  bytes.writeUInt16BE(Math.floor(ms / 0x1_0000_0000), 0)
  bytes.writeUInt32BE(ms >>> 0, 2)
  bytes[6] = 0x70 | (counter >>> 8)
  bytes[7] = counter & 0xff
  bytes[8] = 0x80 | (scratch[0]! & 0x3f)
  bytes.set(scratch.subarray(1), 9)

  const hex = bytes.toString("hex")
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`
}
