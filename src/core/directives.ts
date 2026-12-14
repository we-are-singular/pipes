import type { StandardSchemaV1 } from "@standard-schema/spec"
import { NonRetriableError } from "./errors.js"
import type { StatePatch, WaitTimeoutPolicy } from "./types.js"

/** Authoring-only brand distinguishing returned control directives from plain state patches or outputs. */
export const PIPE_DIRECTIVE_BRAND = Symbol.for("pipes/directive")

/** Type-only phantom key carrying literal `goto` targets captured inside `step.run()` and `step.decide()`. */
export const PIPE_GOTO_BRAND = Symbol.for("pipes/directive-goto")

/** Default human/external signal wait timeout: 14 days in milliseconds. */
export const DEFAULT_WAIT_TIMEOUT_MS = 14 * 24 * 60 * 60 * 1000

/** Upper bound on `waitFor` timeouts (100 years) so `expiresAt` always fits within ECMAScript Date range. */
export const MAX_WAIT_TIMEOUT_MS = 100 * 365 * 24 * 60 * 60 * 1000

/** Branded control directive returned by `step.run()` or `step.decide()`. */
export type StepDirective<
  TState extends object = Record<string, unknown>,
  TStepId extends string = string,
  TGoto extends string = TStepId,
> =
  | {
      readonly [PIPE_DIRECTIVE_BRAND]: true
      readonly [PIPE_GOTO_BRAND]?: readonly [TGoto]
      readonly kind: "next"
      readonly patch?: StatePatch<TState>
    }
  | {
      readonly [PIPE_DIRECTIVE_BRAND]: true
      readonly [PIPE_GOTO_BRAND]?: readonly [TGoto]
      readonly kind: "done"
      readonly patch?: StatePatch<TState>
    }
  | {
      readonly [PIPE_DIRECTIVE_BRAND]: true
      readonly [PIPE_GOTO_BRAND]?: readonly [TGoto]
      readonly kind: "goto"
      readonly to: TStepId
      readonly patch?: StatePatch<TState>
      readonly note?: string
    }
  | {
      readonly [PIPE_DIRECTIVE_BRAND]: true
      readonly [PIPE_GOTO_BRAND]?: readonly [TGoto]
      readonly kind: "retry"
      readonly patch?: StatePatch<TState>
      readonly note?: string
      readonly delayMs?: number
    }
  | {
      readonly [PIPE_DIRECTIVE_BRAND]: true
      readonly [PIPE_GOTO_BRAND]?: readonly [TGoto]
      readonly kind: "wait"
      readonly signal: string
      /**
       * @deprecated Ignored at runtime. Declare signal schemas on `defineWorkflow({ signals })` or
       * `defineStep({ signals })` instead so every worker validates payloads deterministically on resume.
       */
      readonly schema?: StandardSchemaV1
      readonly patch?: StatePatch<TState>
      readonly meta?: Readonly<Record<string, unknown>>
      readonly timeoutMs: number
      readonly onTimeout: WaitTimeoutPolicy<TStepId>
    }
  | {
      readonly [PIPE_DIRECTIVE_BRAND]: true
      readonly [PIPE_GOTO_BRAND]?: readonly [TGoto]
      readonly kind: "sleep"
      readonly durationMs: number
      readonly patch?: StatePatch<TState>
    }

export type StepDirectiveKind = StepDirective["kind"]

/** Branded functional control helpers exposed on `StepRunContext` and `StepDecideContext`. */
export interface StepHelpers<TState extends object = Record<string, unknown>, TAllowedStepId extends string = string> {
  /** Merge optional patch and advance to the next step (completes run after the final step). */
  next(patch?: StatePatch<TState>): StepDirective<TState, TAllowedStepId, never>
  /** Merge optional patch and complete the workflow run immediately. */
  done(patch?: StatePatch<TState>): StepDirective<TState, TAllowedStepId, never>
  /** Jump forward or backward to a named step in this workflow. */
  goto<const TTo extends TAllowedStepId>(
    to: TTo,
    opts?: { readonly patch?: StatePatch<TState>; readonly note?: string }
  ): StepDirective<TState, TAllowedStepId, TTo>
  /** Re-run the current step (up to `maxAttempts`; escalates via `onExhausted`). */
  retry(opts?: {
    readonly patch?: StatePatch<TState>
    readonly note?: string
    readonly delayMs?: number
  }): StepDirective<TState, TAllowedStepId, never>
  /** Pause in `waiting` (0 worker slots) until `client.signal(runId, name, data)` arrives. */
  waitFor<const TTo extends TAllowedStepId = never>(
    signal: string,
    opts?: {
      /**
       * @deprecated Ignored at runtime. Declare signal schemas on `defineWorkflow({ signals })` or
       * `defineStep({ signals })` instead so every worker validates payloads deterministically on resume.
       */
      readonly schema?: StandardSchemaV1
      readonly patch?: StatePatch<TState>
      readonly meta?: Readonly<Record<string, unknown>>
      readonly timeoutMs?: number
      readonly onTimeout?: WaitTimeoutPolicy<TTo>
    }
  ): StepDirective<TState, TAllowedStepId, TTo>
  /** Park durably for `durationMs` (0 worker slots), then advance to the next step. */
  sleep(
    durationMs: number,
    opts?: { readonly patch?: StatePatch<TState> }
  ): StepDirective<TState, TAllowedStepId, never>
}

const VALID_KINDS: ReadonlySet<string> = new Set<StepDirectiveKind>(["next", "done", "goto", "retry", "wait", "sleep"])

/** Brand shape shared by all directives (used for type-level exclusion without `any`). */
export interface BrandedPipeDirective {
  readonly [PIPE_DIRECTIVE_BRAND]: true
  readonly kind: StepDirectiveKind
}

/** Extract phantom `TGoto` targets from any directive union returned by `run()` or `decide()`. */
export type ExtractDirectiveGoto<T> = T extends BrandedPipeDirective & {
  readonly [PIPE_GOTO_BRAND]?: readonly [string]
}
  ? NonNullable<T[typeof PIPE_GOTO_BRAND]>[0]
  : never

/** Type guard recognizing branded directives returned by `StepHelpers`. */
export function isPipeDirective<
  TState extends object = Record<string, unknown>,
  TStepId extends string = string,
  TGoto extends string = TStepId,
>(value: unknown): value is StepDirective<TState, TStepId, TGoto> {
  if (typeof value !== "object" || value === null || Reflect.get(value, PIPE_DIRECTIVE_BRAND) !== true) return false
  const kind = Reflect.get(value, "kind")
  return typeof kind === "string" && VALID_KINDS.has(kind)
}

/** Construct pipeline-typed transition helpers for one step execution. */
export function createStepHelpers<
  TState extends object = Record<string, unknown>,
  TAllowedStepId extends string = string,
>(): StepHelpers<TState, TAllowedStepId> {
  return {
    next: patch => ({ [PIPE_DIRECTIVE_BRAND]: true, kind: "next", ...(patch !== undefined ? { patch } : {}) }),
    done: patch => ({ [PIPE_DIRECTIVE_BRAND]: true, kind: "done", ...(patch !== undefined ? { patch } : {}) }),
    goto: (to, opts) => ({
      [PIPE_DIRECTIVE_BRAND]: true,
      kind: "goto",
      to,
      ...(opts?.patch !== undefined ? { patch: opts.patch } : {}),
      ...(opts?.note !== undefined ? { note: opts.note } : {}),
    }),
    retry: opts => {
      if (opts?.delayMs !== undefined && (!Number.isFinite(opts.delayMs) || opts.delayMs < 0)) {
        throw new NonRetriableError(
          `retry delayMs must be a non-negative finite number, received ${String(opts.delayMs)}`,
          { code: "invalid_directive" }
        )
      }
      return {
        [PIPE_DIRECTIVE_BRAND]: true,
        kind: "retry",
        ...(opts?.patch !== undefined ? { patch: opts.patch } : {}),
        ...(opts?.note !== undefined ? { note: opts.note } : {}),
        ...(opts?.delayMs !== undefined ? { delayMs: opts.delayMs } : {}),
      }
    },
    waitFor: (signal, opts) => {
      const normalized = typeof signal === "string" ? signal.trim() : ""
      if (!normalized) {
        throw new NonRetriableError("waitFor signal name must be a non-empty string", {
          code: "invalid_directive",
        })
      }
      const timeoutMs = opts?.timeoutMs ?? DEFAULT_WAIT_TIMEOUT_MS
      if (!Number.isFinite(timeoutMs) || timeoutMs <= 0 || timeoutMs > MAX_WAIT_TIMEOUT_MS) {
        throw new NonRetriableError(
          `waitFor timeoutMs must be a positive finite number <= ${MAX_WAIT_TIMEOUT_MS}, received ${String(timeoutMs)}`,
          { code: "invalid_directive" }
        )
      }
      return {
        [PIPE_DIRECTIVE_BRAND]: true,
        kind: "wait",
        signal: normalized,
        timeoutMs,
        onTimeout: opts?.onTimeout ?? "fail",
        ...(opts?.schema !== undefined ? { schema: opts.schema } : {}),
        ...(opts?.patch !== undefined ? { patch: opts.patch } : {}),
        ...(opts?.meta !== undefined ? { meta: opts.meta } : {}),
      }
    },
    sleep: (durationMs, opts) => {
      if (!Number.isFinite(durationMs) || durationMs < 0) {
        throw new NonRetriableError(
          `sleep durationMs must be a non-negative finite number, received ${String(durationMs)}`,
          { code: "invalid_directive" }
        )
      }
      return {
        [PIPE_DIRECTIVE_BRAND]: true,
        kind: "sleep",
        durationMs,
        ...(opts?.patch !== undefined ? { patch: opts.patch } : {}),
      }
    },
  }
}
