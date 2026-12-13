import { createLogger, LoggerClass, safeError, type LoggerOptions } from "@we-are-singular/logger"

/** Accept either a pre-built logger or plain `LoggerOptions` merged over the pipes defaults. */
export type PipeLogger = LoggerClass | LoggerOptions

export interface StepLoggerBindings {
  readonly workflowId: string
  readonly stepId: string
  readonly runId: string
  readonly externalKey: string | null
  readonly attempt: number
  readonly visit: number
}

/** Logger shaped like the console, which is what OpenWorkflow's worker expects. */
export interface EngineLogger {
  debug(message: string, ...args: unknown[]): void
  info(message: string, ...args: unknown[]): void
  warn(message: string, ...args: unknown[]): void
  error(message: string, ...args: unknown[]): void
}

/**
 * Resolve the pipes logger: `@we-are-singular/logger` with `app: "pipes"` and `errorMode: "safe"`, so
 * error messages and stacks that may hold SQL, URLs, or credentials are never written by default.
 * Options are merged over those defaults; a pre-built logger is used untouched.
 */
export function resolveLogger(logger?: PipeLogger): LoggerClass {
  if (logger === undefined) return createLogger({ app: "pipes", errorMode: "safe" })
  if (logger instanceof LoggerClass) return logger
  return createLogger({ app: "pipes", errorMode: "safe", ...logger })
}

/**
 * Immutable child logger for one step attempt. Every line it writes carries `workflowId` (module),
 * `stepId` (context), and the run bindings, without ever including workflow `state`.
 */
export function createStepLogger(logger: LoggerClass, bindings: StepLoggerBindings): LoggerClass {
  return logger.withModule(bindings.workflowId).withContext(bindings.stepId).withBindings({
    runId: bindings.runId,
    externalKey: bindings.externalKey,
    attempt: bindings.attempt,
    visit: bindings.visit,
  })
}

/** Flush buffered log lines, bounded by a timeout so a stuck destination cannot hang shutdown. */
export function flushLogger(logger: LoggerClass, timeoutMs = 5_000): Promise<void> {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(
      () => reject(new Error(`Logger flush did not complete within ${String(timeoutMs)}ms`)),
      timeoutMs
    )
    logger.flush(error => {
      clearTimeout(timer)
      if (error) reject(error)
      else resolve()
    })
  })
}

/**
 * Describe an error as plain data. The logger only applies safe serialization to the conventional `err`
 * key: nested elsewhere an `Error` is either written in full (leaking its message and stack) or dropped
 * to `{}`, so errors that arrive as positional arguments must be reduced before they are logged.
 */
function describeError(logger: LoggerClass, error: Error): Record<string, unknown> {
  if (logger.errorMode === "safe") return { ...safeError(error) }
  const code = (error as { code?: unknown }).code
  return {
    type: error.name,
    ...(typeof code === "string" ? { code } : {}),
    message: error.message,
    stack: error.stack,
  }
}

/**
 * Adapt the pipes logger for OpenWorkflow's worker, which logs errors as positional arguments. In safe
 * mode only `type` and `code` are written, keeping messages and stacks out of the logs exactly like the
 * errors pipes logs itself.
 */
export function toEngineLogger(logger: LoggerClass): EngineLogger {
  const pack = (args: unknown[]): Record<string, unknown> | undefined =>
    args.length === 0 ? undefined : { args: args.map(arg => (arg instanceof Error ? describeError(logger, arg) : arg)) }
  return {
    debug: (message, ...args) => logger.debug(message, pack(args)),
    info: (message, ...args) => logger.info(message, pack(args)),
    warn: (message, ...args) => logger.warn(message, pack(args)),
    error: (message, ...args) => logger.error(message, pack(args)),
  }
}
