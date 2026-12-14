import type { LoggerClass } from "@we-are-singular/logger"
import {
  isPipeContextDefinition,
  type PipeContextDefinition,
  type PipeContextInput,
  type PipeCtxInfo,
} from "../../core/context.js"
import { PipeError, getErrorMessage } from "../../core/errors.js"

const PER_STEP_PROPS = ["signal", "runId", "stepId", "workflowId", "externalKey"] as const

export interface AcquiredStepContext {
  readonly value: unknown
  readonly disposePerStep: boolean
}

type ProbeSuccess =
  | { readonly kind: "two_tier"; readonly inner: (info: PipeCtxInfo) => unknown }
  | { readonly kind: "per_step"; readonly firstValue: unknown }

type ProbeSettlement =
  | { readonly ok: true; readonly result: ProbeSuccess }
  | { readonly ok: false; readonly error: unknown; readonly canceled?: boolean }

type ContextMode =
  | { readonly kind: "unprobed" }
  | { readonly kind: "probing"; readonly promise: Promise<ProbeSettlement> }
  | { readonly kind: "per_step" }
  | { readonly kind: "two_tier"; readonly inner: (info: PipeCtxInfo) => unknown }

/** Invoke top-level `[Symbol.asyncDispose]()` when present, logging failures rather than throwing. */
export async function disposeAsyncResource(
  target: unknown,
  logger: LoggerClass,
  message: string,
  meta?: Readonly<Record<string, unknown>>
): Promise<void> {
  if ((typeof target !== "object" && typeof target !== "function") || target === null) return
  const dispose = (target as { [Symbol.asyncDispose]?: () => Promise<void> })[Symbol.asyncDispose]
  if (typeof dispose !== "function") return
  try {
    await dispose.call(target)
  } catch (error) {
    logger.warn(message, { ...meta, error: getErrorMessage(error) })
  }
}

/**
 * Owns resolution, singleflight memoization, and disposal for `PipeServer`'s `ctx` across all three
 * `defineContext()` shapes (static object, per-step factory, and two-tier memoized closure).
 */
export class ContextLifecycle {
  readonly #source: unknown
  readonly #serverLogger: LoggerClass
  #mode: ContextMode = { kind: "unprobed" }
  #generation = 0

  constructor(input: PipeContextInput<object> | PipeContextDefinition<object> | undefined, serverLogger: LoggerClass) {
    this.#source = isPipeContextDefinition(input) ? input.resolve : input
    this.#serverLogger = serverLogger
  }

  /** Resolve application context for a single step attempt. */
  async acquire(info: PipeCtxInfo): Promise<AcquiredStepContext> {
    const source = this.#source
    if (source === undefined) {
      return { value: undefined, disposePerStep: false }
    }
    if (typeof source !== "function") {
      return { value: source, disposePerStep: false }
    }

    const fn = source as (ctxInfo: PipeCtxInfo) => unknown

    for (;;) {
      const current = this.#mode
      if (current.kind === "per_step") {
        return { value: await fn(info), disposePerStep: true }
      }
      if (current.kind === "two_tier") {
        return { value: await current.inner(info), disposePerStep: true }
      }
      if (current.kind === "probing") {
        const settled = await current.promise
        if (!settled.ok) {
          if (settled.canceled) {
            throw settled.error
          }
          // Another step's probe failed; retry fresh with our own step info.
          continue
        }
        if (settled.result.kind === "two_tier") {
          return { value: await settled.result.inner(info), disposePerStep: true }
        }
        return { value: await fn(info), disposePerStep: true }
      }

      const generation = this.#generation
      const promise = this.#runProbe(fn, info, generation)
      this.#mode = { kind: "probing", promise }
      const settled = await promise
      if (!settled.ok) {
        throw settled.error
      }
      if (settled.result.kind === "two_tier") {
        return { value: await settled.result.inner(info), disposePerStep: true }
      }
      return { value: settled.result.firstValue, disposePerStep: true }
    }
  }

  /**
   * Reset any cached two-tier closure on `PipeServer.stop()` and await server-scoped
   * `[Symbol.asyncDispose]()` on a static context object (unless `disposeStatic` is `false`)
   * or cached inner factory function.
   */
  async close(options?: { readonly disposeStatic?: boolean }): Promise<void> {
    const disposeStatic = options?.disposeStatic ?? true
    const source = this.#source
    const prev = this.#mode
    this.#generation += 1
    this.#mode = { kind: "unprobed" }

    if (source === undefined) return
    if (typeof source !== "function") {
      if (disposeStatic) {
        await disposeAsyncResource(source, this.#serverLogger, "Static ctx disposal failed")
      }
      return
    }

    if (prev.kind === "two_tier") {
      await disposeAsyncResource(prev.inner, this.#serverLogger, "Memoized ctx closure disposal failed")
      return
    }
    if (prev.kind === "probing") {
      await prev.promise
    }
  }

  async #runProbe(
    fn: (ctxInfo: PipeCtxInfo) => unknown,
    info: PipeCtxInfo,
    generation: number
  ): Promise<ProbeSettlement> {
    const accessedPerStepProps = new Set<string>()
    const probeInfo: Record<string, unknown> = { logger: this.#serverLogger }
    for (const prop of PER_STEP_PROPS) {
      Object.defineProperty(probeInfo, prop, {
        enumerable: true,
        configurable: true,
        get() {
          accessedPerStepProps.add(prop)
          return info[prop]
        },
      })
    }

    try {
      const firstResult = await fn(probeInfo as unknown as PipeCtxInfo)
      if (typeof firstResult === "function") {
        if (accessedPerStepProps.size > 0) {
          await disposeAsyncResource(firstResult, this.#serverLogger, "Invalid two-tier ctx cleanup failed")
          throw new PipeError(
            `Two-tier defineContext() outer setup accessed per-step property (${[...accessedPerStepProps].join(", ")}). Read per-step properties inside the returned (info) => ctx closure instead.`,
            { code: "definition_error" }
          )
        }
        const inner = firstResult as (ctxInfo: PipeCtxInfo) => unknown
        if (this.#generation !== generation) {
          await disposeAsyncResource(inner, this.#serverLogger, "Memoized ctx closure disposal failed")
          return {
            ok: false,
            error: new PipeError("Context initialization was canceled because the server is stopping.", {
              code: "server_stopping",
            }),
            canceled: true,
          }
        }
        this.#mode = { kind: "two_tier", inner }
        return { ok: true, result: { kind: "two_tier", inner } }
      }
      if (this.#generation !== generation) {
        await disposeAsyncResource(firstResult, this.#serverLogger, "Per-step ctx cleanup failed")
        return {
          ok: false,
          error: new PipeError("Context initialization was canceled because the server is stopping.", {
            code: "server_stopping",
          }),
          canceled: true,
        }
      }
      this.#mode = { kind: "per_step" }
      return { ok: true, result: { kind: "per_step", firstValue: firstResult } }
    } catch (error) {
      if (this.#generation === generation) {
        this.#mode = { kind: "unprobed" }
      }
      return { ok: false, error, ...(this.#generation !== generation ? { canceled: true } : {}) }
    }
  }
}
