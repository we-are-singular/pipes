import { createHash } from "node:crypto"
import type { ResolvedDatabaseConfig } from "./database.js"

/**
 * Control messages exchanged between nodes. Published only after the matching database write committed,
 * so a missed message is always recoverable from durable state (the `cancelCheckMs` fallback poll).
 */
export interface ControlMessage {
  readonly type: "cancel"
  readonly runId: string
}

export type ControlHandler = (message: ControlMessage) => void

export interface ControlBus {
  readonly channel: string
  /** True while the transport is attached. The in-memory bus is always connected. */
  readonly connected: boolean
  /** Deliver a message to every subscribed node, including this one. */
  publish(message: ControlMessage): Promise<void>
  /** Subscribe to messages. Returns a function that unsubscribes. */
  subscribe(handler: ControlHandler): () => void
  close(): Promise<void>
}

/**
 * Deterministic `LISTEN`/`NOTIFY` channel for one schema and namespace: `pipes_ctl_<hash>`.
 *
 * PostgreSQL truncates identifiers beyond 63 bytes, which would silently merge distinct channels, so the
 * hash is fixed-width: 10 bytes of prefix plus a 43-byte base64url SHA-256 is 53 bytes for any input.
 */
export function controlChannel(schema: string, namespace: string): string {
  const digest = createHash("sha256").update(`${schema}\u0000${namespace}`, "utf8").digest("base64url")
  return `pipes_ctl_${digest}`
}

export function encodeControlMessage(message: ControlMessage): string {
  return JSON.stringify(message)
}

/** Decode a wire payload, or `null` when it is malformed or of an unknown type. */
export function decodeControlMessage(payload: string): ControlMessage | null {
  try {
    const value: unknown = JSON.parse(payload)
    if (
      typeof value !== "object" ||
      value === null ||
      (value as { type?: unknown }).type !== "cancel" ||
      typeof (value as { runId?: unknown }).runId !== "string"
    ) {
      return null
    }
    return { type: "cancel", runId: (value as { runId: string }).runId }
  } catch {
    return null
  }
}

/**
 * What a bus reports back. `onDisconnect` and `onReconnect` are PostgreSQL only: the in-memory bus
 * cannot lose its transport.
 */
export interface ControlBusEvents {
  /** The `LISTEN` connection dropped. Cancels still arrive by the fallback poll until it is back. */
  readonly onDisconnect?: (error: Error) => void
  /** The `LISTEN` connection is back. */
  readonly onReconnect?: () => void
  /** A subscribed handler threw. The bus keeps delivering to the other handlers. */
  readonly onHandlerError?: (error: unknown, message: ControlMessage) => void
}

/**
 * In-process pub/sub for single-node deployments (SQLite, or Postgres with `listen: false`).
 * Delivery is synchronous and cannot be lost, so the fallback poll never has anything to recover.
 */
export class MemoryControlBus implements ControlBus {
  readonly channel = "memory"
  readonly #handlers = new Set<ControlHandler>()
  readonly #onHandlerError: ControlBusEvents["onHandlerError"]
  #closed = false

  constructor(events: ControlBusEvents = {}) {
    this.#onHandlerError = events.onHandlerError
  }

  get connected(): boolean {
    return !this.#closed
  }

  async publish(message: ControlMessage): Promise<void> {
    if (this.#closed) throw new Error("Control bus is closed")
    // Snapshot so handlers can (un)subscribe while the message is being delivered.
    for (const handler of [...this.#handlers]) {
      try {
        handler(message)
      } catch (error) {
        this.#onHandlerError?.(error, message)
      }
    }
  }

  subscribe(handler: ControlHandler): () => void {
    this.#handlers.add(handler)
    return () => {
      this.#handlers.delete(handler)
    }
  }

  async close(): Promise<void> {
    this.#closed = true
    this.#handlers.clear()
  }
}

export interface PostgresNotifyControlBusOptions {
  readonly url: string
  readonly channel: string
}

/**
 * Cross-node control bus over PostgreSQL `LISTEN`/`NOTIFY`. One dedicated connection per node listens on
 * the hashed control channel; publishers call `NOTIFY` after committing.
 *
 * postgres.js re-subscribes automatically after a connection loss and reports the outage through
 * `onDisconnect`/`onReconnect`. Messages published while disconnected are lost by design, which is why
 * cancel is always committed durably first and backed by the `cancelCheckMs` fallback poll.
 *
 * `postgres` is loaded on first use, so this module never forces the driver on SQLite deployments.
 */
export class PostgresNotifyControlBus implements ControlBus {
  readonly channel: string
  readonly #options: PostgresNotifyControlBusOptions
  readonly #events: ControlBusEvents
  readonly #handlers = new Set<ControlHandler>()
  #client: import("postgres").Sql<{}> | null = null
  #unlisten: (() => Promise<void>) | null = null
  #connected = false
  #wasDisconnected = false
  #closed = false

  constructor(options: PostgresNotifyControlBusOptions & ControlBusEvents) {
    this.channel = options.channel
    this.#options = options
    this.#events = options
  }

  get connected(): boolean {
    return this.#connected
  }

  /** Open the `LISTEN` connection. Required to receive messages; publishing works without it. */
  async start(): Promise<void> {
    if (this.#closed) throw new Error("Control bus is closed")
    const client = await this.#connect()
    const subscription = await client.listen(
      this.channel,
      payload => this.#dispatch(payload),
      () => {
        this.#connected = true
        // postgres.js calls `onlisten` again after re-subscribing; only that follow-up is a reconnect.
        if (this.#wasDisconnected) {
          this.#wasDisconnected = false
          this.#events.onReconnect?.()
        }
      },
      error => {
        this.#connected = false
        this.#wasDisconnected = true
        this.#events.onDisconnect?.(error)
      }
    )
    this.#unlisten = () => subscription.unlisten()
  }

  async publish(message: ControlMessage): Promise<void> {
    if (this.#closed) throw new Error("Control bus is closed")
    const client = await this.#connect()
    await client.notify(this.channel, encodeControlMessage(message))
  }

  subscribe(handler: ControlHandler): () => void {
    this.#handlers.add(handler)
    return () => {
      this.#handlers.delete(handler)
    }
  }

  async close(): Promise<void> {
    this.#closed = true
    this.#connected = false
    this.#handlers.clear()
    const unlisten = this.#unlisten
    this.#unlisten = null
    if (unlisten) await unlisten().catch(() => {})
    const client = this.#client
    this.#client = null
    if (client) await client.end({ timeout: 0 })
  }

  async #connect(): Promise<import("postgres").Sql<{}>> {
    if (this.#client) return this.#client
    const { default: postgres } = await import("postgres")
    // `listen` reserves its own dedicated connection; NOTIFY uses the single pooled one.
    this.#client = postgres(this.#options.url, {
      max: 1,
      idle_timeout: null,
      max_lifetime: null,
      onnotice: () => {},
      connection: { application_name: "pipes:control-bus" },
    }) as import("postgres").Sql<{}>
    return this.#client
  }

  #dispatch(payload: string): void {
    const message = decodeControlMessage(payload)
    if (!message) return
    for (const handler of [...this.#handlers]) {
      try {
        handler(message)
      } catch (error) {
        this.#events.onHandlerError?.(error, message)
      }
    }
  }
}

/**
 * The control bus for one node's connection: PostgreSQL's `LISTEN`/`NOTIFY` where the configuration
 * allows it, in memory otherwise. A bus made here receives nothing until `PostgresNotifyControlBus.start()`
 * is awaited; publishing works from the start.
 */
export function openControlBus(
  connection: { readonly config: ResolvedDatabaseConfig; readonly channel: string },
  events: ControlBusEvents
): ControlBus {
  const config = connection.config
  if (config.kind !== "postgres" || !config.listen) return new MemoryControlBus(events)
  return new PostgresNotifyControlBus({ ...events, url: config.listenUrl ?? config.url, channel: connection.channel })
}
