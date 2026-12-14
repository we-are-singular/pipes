import type { StandardSchemaV1 } from "@standard-schema/spec"
import { NonRetriableError } from "./errors.js"
import type { StatePatch, WaitTimeoutPolicy } from "./types.js"

/** Authoring-only brand distinguishing returned control directives from plain state patches or outputs. */
export const PIPE_DIRECTIVE_BRAND = Symbol.for("pipes/directive")

/** Type-only phantom key carrying literal `goto` targets captured inside `step.pipe()`. */
export const PIPE_GOTO_BRAND = Symbol.for("pipes/directive-goto")

/** Type-only phantom key carrying explicit `[target, input]` pairs captured on `goto(target, { input })`. */
export const PIPE_GOTO_INPUTS_BRAND = Symbol.for("pipes/directive-goto-inputs")

/** Default human/external signal wait timeout: 14 days in milliseconds. */
export const DEFAULT_WAIT_TIMEOUT_MS = 14 * 24 * 60 * 60 * 1000

/** Upper bound on `waitFor` timeouts (100 years) so `expiresAt` always fits within ECMAScript Date range. */
export const MAX_WAIT_TIMEOUT_MS = 100 * 365 * 24 * 60 * 60 * 1000

/** Advance to the next step (or complete on the last step), optionally patching state and sleeping `delayMs`. */
export interface NextDirective<TState extends object = Record<string, unknown>> {
  readonly [PIPE_DIRECTIVE_BRAND]: true
  readonly [PIPE_GOTO_BRAND]?: readonly [never]
  readonly [PIPE_GOTO_INPUTS_BRAND]?: readonly [never]
  readonly kind: "next"
  readonly patch?: StatePatch<TState>
  readonly delayMs?: number
  readonly note?: string
}

/** Complete the workflow run immediately from any step, optionally committing a final state patch. */
export interface DoneDirective<TState extends object = Record<string, unknown>> {
  readonly [PIPE_DIRECTIVE_BRAND]: true
  readonly [PIPE_GOTO_BRAND]?: readonly [never]
  readonly [PIPE_GOTO_INPUTS_BRAND]?: readonly [never]
  readonly kind: "done"
  readonly patch?: StatePatch<TState>
  readonly note?: string
}

/** Jump forward or backward to `to`, optionally providing `{ input }`, patching state, and sleeping `delayMs`. */
export interface GotoDirective<
  TState extends object = Record<string, unknown>,
  TStepId extends string = string,
  TGoto extends string = TStepId,
  TGotoInput = never,
> {
  readonly [PIPE_DIRECTIVE_BRAND]: true
  readonly [PIPE_GOTO_BRAND]?: readonly [TGoto]
  readonly [PIPE_GOTO_INPUTS_BRAND]?: readonly [TGotoInput]
  readonly kind: "goto"
  readonly to: TStepId
  readonly hasInput: boolean
  readonly input?: unknown
  readonly patch?: StatePatch<TState>
  readonly delayMs?: number
  readonly note?: string
}

/** Re-execute the current step (`run` + `pipe`) on `attempt + 1`, optionally overriding `input` or sleeping `delayMs`. */
export interface RetryDirective<TState extends object = Record<string, unknown>> {
  readonly [PIPE_DIRECTIVE_BRAND]: true
  readonly [PIPE_GOTO_BRAND]?: readonly [never]
  readonly [PIPE_GOTO_INPUTS_BRAND]?: readonly [never]
  readonly kind: "retry"
  readonly hasInput: boolean
  readonly input?: unknown
  readonly patch?: StatePatch<TState>
  readonly delayMs?: number
  readonly note?: string
}

/** Park durably in `waiting` at 0 worker slots until a matching signal arrives or `timeoutMs` elapses. */
export interface WaitDirective<
  TState extends object = Record<string, unknown>,
  TStepId extends string = string,
  TGoto extends string = never,
> {
  readonly [PIPE_DIRECTIVE_BRAND]: true
  readonly [PIPE_GOTO_BRAND]?: readonly [TGoto]
  readonly [PIPE_GOTO_INPUTS_BRAND]?: readonly [never]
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

/** Commit optional `patch` and `note` atomically and fail the workflow run immediately (non-retriable). */
export interface FailDirective<TState extends object = Record<string, unknown>> {
  readonly [PIPE_DIRECTIVE_BRAND]: true
  readonly [PIPE_GOTO_BRAND]?: readonly [never]
  readonly [PIPE_GOTO_INPUTS_BRAND]?: readonly [never]
  readonly kind: "fail"
  readonly message: string
  readonly code: string
  readonly patch?: StatePatch<TState>
  readonly note?: string
}

/** Six branded control directives returned by `step.pipe()`. */
export type StepDirective<
  TState extends object = Record<string, unknown>,
  TStepId extends string = string,
  TGoto extends string = TStepId,
  TGotoInput = unknown,
> =
  | NextDirective<TState>
  | DoneDirective<TState>
  | GotoDirective<TState, TStepId, TGoto, TGotoInput>
  | RetryDirective<TState>
  | WaitDirective<TState, TStepId, TGoto>
  | FailDirective<TState>

export type StepDirectiveKind = StepDirective["kind"]

/** Branded functional control helpers exposed on `StepPipeContext`. */
export interface StepHelpers<
  TState extends object = Record<string, unknown>,
  TAllowedStepId extends string = string,
  TRetryInput = unknown,
> {
  /** Commit optional patch, optionally sleep `delayMs`, and advance to the next step (completes run after the final step). */
  next(patch?: StatePatch<TState>, opts?: { readonly delayMs?: number; readonly note?: string }): NextDirective<TState>

  /** Commit optional patch and complete the workflow run immediately. */
  done(patch?: StatePatch<TState>, opts?: { readonly note?: string }): DoneDirective<TState>

  /** Jump forward or backward to a named step in this workflow with an explicit `input` payload. */
  goto<const TTo extends TAllowedStepId, TInput>(
    to: TTo,
    opts: {
      readonly input: TInput
      readonly patch?: StatePatch<TState>
      readonly delayMs?: number
      readonly note?: string
    }
  ): GotoDirective<TState, TAllowedStepId, TTo, readonly [TTo, TInput]>

  /** Jump forward or backward to a named step in this workflow, replaying its last recorded input from history. */
  goto<const TTo extends TAllowedStepId>(
    to: TTo,
    opts?: {
      readonly input?: never
      readonly patch?: StatePatch<TState>
      readonly delayMs?: number
      readonly note?: string
    }
  ): GotoDirective<TState, TAllowedStepId, TTo, never>

  /** Re-run the current step (`run` + `pipe`) on `attempt + 1` (up to `maxAttempts`; escalates via `onExhausted`). */
  retry(opts?: {
    readonly input?: [TRetryInput] extends [void] ? unknown : TRetryInput
    readonly patch?: StatePatch<TState>
    readonly delayMs?: number
    readonly note?: string
  }): RetryDirective<TState>

  /** Pause in `waiting` (0 worker slots) until `client.signal(runId, name, data)` arrives, resuming directly into `pipe`. */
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
  ): WaitDirective<TState, TAllowedStepId, TTo>

  /** Commit optional `patch` and `note` atomically, preserve `run()` output on the attempt, and mark the run `"failed"`. */
  fail(
    message: string,
    opts?: {
      readonly code?: string
      readonly patch?: StatePatch<TState>
      readonly note?: string
    }
  ): FailDirective<TState>
}

const VALID_KINDS: ReadonlySet<string> = new Set<StepDirectiveKind>(["next", "done", "goto", "retry", "wait", "fail"])

/** Extract phantom `TGoto` targets from any directive union returned by `pipe()`. */
export type ExtractDirectiveGoto<T> = T extends { readonly [PIPE_GOTO_BRAND]?: readonly [string] }
  ? NonNullable<T[typeof PIPE_GOTO_BRAND]>[0]
  : never

/** Extract phantom `[target, input]` pairs from explicit `goto(target, { input })` calls in `pipe()`. */
export type ExtractDirectiveGotoInputs<T> = T extends { readonly [PIPE_GOTO_INPUTS_BRAND]?: readonly [unknown] }
  ? NonNullable<T[typeof PIPE_GOTO_INPUTS_BRAND]>[0]
  : never

/** Whether a directive return type can advance linearly via `next()`. */
export type CanDirectiveNext<T> = [Extract<T, { readonly kind: "next" }>] extends [never] ? false : true

/** Whether a directive return type can terminate the workflow early via `done()`. */
export type CanDirectiveDone<T> = [Extract<T, { readonly kind: "done" }>] extends [never] ? false : true

/** Validate that an optional `delayMs` value is a finite non-negative number. */
export function assertValidDelayMs(directiveName: string, delayMs: number | undefined): void {
  if (delayMs !== undefined && (!Number.isFinite(delayMs) || delayMs < 0)) {
    throw new NonRetriableError(
      `${directiveName} delayMs must be a non-negative finite number, received ${String(delayMs)}`,
      { code: "invalid_directive" }
    )
  }
}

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
  TRetryInput = unknown,
>(): StepHelpers<TState, TAllowedStepId, TRetryInput> {
  function goto<const TTo extends TAllowedStepId, TInput>(
    to: TTo,
    opts: {
      readonly input: TInput
      readonly patch?: StatePatch<TState>
      readonly delayMs?: number
      readonly note?: string
    }
  ): GotoDirective<TState, TAllowedStepId, TTo, readonly [TTo, TInput]>
  function goto<const TTo extends TAllowedStepId>(
    to: TTo,
    opts?: {
      readonly input?: never
      readonly patch?: StatePatch<TState>
      readonly delayMs?: number
      readonly note?: string
    }
  ): GotoDirective<TState, TAllowedStepId, TTo, never>
  function goto(
    to: TAllowedStepId,
    opts?: {
      readonly input?: unknown
      readonly patch?: StatePatch<TState>
      readonly delayMs?: number
      readonly note?: string
    }
  ): GotoDirective<TState, TAllowedStepId, TAllowedStepId, unknown> {
    assertValidDelayMs("goto", opts?.delayMs)
    const hasInput = opts !== undefined && Object.hasOwn(opts, "input")
    return {
      [PIPE_DIRECTIVE_BRAND]: true,
      kind: "goto",
      to,
      hasInput,
      ...(hasInput ? { input: opts.input } : {}),
      ...(opts?.patch !== undefined ? { patch: opts.patch } : {}),
      ...(opts?.delayMs !== undefined ? { delayMs: opts.delayMs } : {}),
      ...(opts?.note !== undefined ? { note: opts.note } : {}),
    }
  }

  return {
    next: (patch, opts) => {
      assertValidDelayMs("next", opts?.delayMs)
      return {
        [PIPE_DIRECTIVE_BRAND]: true,
        kind: "next",
        ...(patch !== undefined ? { patch } : {}),
        ...(opts?.delayMs !== undefined ? { delayMs: opts.delayMs } : {}),
        ...(opts?.note !== undefined ? { note: opts.note } : {}),
      }
    },
    done: (patch, opts) => ({
      [PIPE_DIRECTIVE_BRAND]: true,
      kind: "done",
      ...(patch !== undefined ? { patch } : {}),
      ...(opts?.note !== undefined ? { note: opts.note } : {}),
    }),
    goto,
    retry: opts => {
      assertValidDelayMs("retry", opts?.delayMs)
      const hasInput = opts !== undefined && Object.hasOwn(opts, "input")
      return {
        [PIPE_DIRECTIVE_BRAND]: true,
        kind: "retry",
        hasInput,
        ...(hasInput ? { input: opts.input } : {}),
        ...(opts?.patch !== undefined ? { patch: opts.patch } : {}),
        ...(opts?.delayMs !== undefined ? { delayMs: opts.delayMs } : {}),
        ...(opts?.note !== undefined ? { note: opts.note } : {}),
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
    fail: (message, opts) => {
      const code = opts?.code !== undefined ? opts.code.trim() : "step_failed"
      if (!code) {
        throw new NonRetriableError("fail code must be a non-empty string", {
          code: "invalid_directive",
        })
      }
      return {
        [PIPE_DIRECTIVE_BRAND]: true,
        kind: "fail",
        message: typeof message === "string" ? message : String(message),
        code,
        ...(opts?.patch !== undefined ? { patch: opts.patch } : {}),
        ...(opts?.note !== undefined ? { note: opts.note } : {}),
      }
    },
  }
}
