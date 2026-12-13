import { describe, expect, it, vi } from "vitest"
import {
  MemoryControlBus,
  controlChannel,
  decodeControlMessage,
  encodeControlMessage,
  type ControlMessage,
} from "../../../src/runtime/control-bus.js"

/** Longest channel PostgreSQL accepts before silently truncating it. */
const POSTGRES_IDENTIFIER_LIMIT = 63

describe("runtime/control-bus", () => {
  it("derives a deterministic channel that always fits PostgreSQL's 63-byte identifier limit", () => {
    const channel = controlChannel("pipes", "default")

    expect(channel).toBe(controlChannel("pipes", "default"))
    expect(channel.startsWith("pipes_ctl_")).toBe(true)
    expect(Buffer.byteLength(channel, "utf8")).toBeLessThanOrEqual(POSTGRES_IDENTIFIER_LIMIT)
    expect(channel).toMatch(/^pipes_ctl_[A-Za-z0-9_-]+$/)
  })

  it("stays within the limit and collision-free for arbitrarily long names", () => {
    const long = "s".repeat(2_000)
    const channels = [
      controlChannel(long, "default"),
      controlChannel(`${long}x`, "default"),
      controlChannel("pipes", long),
      controlChannel("pipes", `${long}y`),
      controlChannel("pipes", "other"),
      controlChannel("public", "default"),
    ]

    for (const channel of channels) {
      expect(Buffer.byteLength(channel, "utf8")).toBeLessThanOrEqual(POSTGRES_IDENTIFIER_LIMIT)
    }
    // Names differing only beyond the truncation point must still get distinct channels.
    expect(new Set(channels).size).toBe(channels.length)
  })

  it("round-trips messages and rejects malformed or unknown payloads", () => {
    const message: ControlMessage = { type: "cancel", runId: "run-1" }

    expect(decodeControlMessage(encodeControlMessage(message))).toEqual(message)
    expect(decodeControlMessage("{not json")).toBeNull()
    expect(decodeControlMessage("null")).toBeNull()
    expect(decodeControlMessage(JSON.stringify({ type: "pause", runId: "run-1" }))).toBeNull()
    expect(decodeControlMessage(JSON.stringify({ type: "cancel" }))).toBeNull()
    expect(decodeControlMessage(JSON.stringify({ type: "cancel", runId: 42 }))).toBeNull()
  })

  it("delivers a cancel to every subscriber so the node holding the run can abort it", async () => {
    const bus = new MemoryControlBus()
    const received: ControlMessage[] = []
    const other: ControlMessage[] = []
    bus.subscribe(message => received.push(message))
    const unsubscribe = bus.subscribe(message => other.push(message))
    unsubscribe()

    await bus.publish({ type: "cancel", runId: "run-1" })

    expect(received).toEqual([{ type: "cancel", runId: "run-1" }])
    expect(other).toEqual([])
    expect(bus.connected).toBe(true)
    await bus.close()
    expect(bus.connected).toBe(false)
    await expect(bus.publish({ type: "cancel", runId: "run-1" })).rejects.toThrow("closed")
  })

  it("isolates a throwing handler so the remaining subscribers still receive the message", async () => {
    const onHandlerError = vi.fn()
    const bus = new MemoryControlBus({ onHandlerError })
    const delivered: string[] = []
    bus.subscribe(() => {
      throw new Error("subscriber blew up")
    })
    bus.subscribe(message => delivered.push(message.runId))

    await bus.publish({ type: "cancel", runId: "run-1" })

    expect(delivered).toEqual(["run-1"])
    expect(onHandlerError).toHaveBeenCalledTimes(1)
    expect(onHandlerError.mock.calls[0]?.[0]).toMatchObject({ message: "subscriber blew up" })
  })

  it("lets handlers unsubscribe while a message is being delivered", async () => {
    const bus = new MemoryControlBus()
    const seen: string[] = []
    const unsubscribe = bus.subscribe(message => {
      seen.push(message.runId)
      unsubscribe()
    })

    await bus.publish({ type: "cancel", runId: "run-1" })
    await bus.publish({ type: "cancel", runId: "run-2" })

    expect(seen).toEqual(["run-1"])
  })
})
