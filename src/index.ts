// Public Functional Core API (Slice 1)
export {
  DEFAULT_WAIT_TIMEOUT_MS,
  isPipeDirective,
  type StepDirective,
  type StepDirectiveKind,
  type StepHelpers,
} from "./core/directives.js"
export { NonRetriableError, PipeError, isNonRetriableError } from "./core/errors.js"
export {
  DEFAULT_STEP_RETRY_POLICY,
  defineStep,
  type StepDecideContext,
  type StepDefinition,
  type StepRunContext,
} from "./core/step.js"
export type {
  DeepReadonly,
  ExhaustedPolicy,
  PipeRun,
  RunError,
  RunMetrics,
  RunStatus,
  SignalSchemas,
  StatePatch,
  StepAttemptRecord,
  StepMetrics,
  StepRetryPolicy,
  StepSpan,
  TransitionRecord,
  WaitInfo,
  WaitTimeoutPolicy,
  WorkflowGraph,
  WorkflowGraphEdge,
  WorkflowGraphNode,
} from "./core/types.js"
export {
  DEFAULT_MAX_ATTEMPTS,
  DEFAULT_MAX_TRANSITIONS,
  DEFAULT_MAX_VISITS,
  definePipeWorkflowSpec,
  defineWorkflow,
  type InlineWorkflowOptions,
  type AnyWorkflowSpec,
  type WorkflowBuilder,
  type WorkflowDefaults,
  type WorkflowDefinition,
  type WorkflowSpec,
  type WorkflowSpecOptions,
} from "./core/workflow.js"

// Durable Runtime (Slice 2)
export { createPipes } from "./runtime/builder.js"
export { createHttpPipeClient, type HttpPipeClientOptions } from "./client/http-client.js"
export {
  openPipeClient,
  type OwnedPipeClient,
  type PipeClient,
  type PipeClientOptions,
  type RetryOptions,
  type SignalOptions,
  type SignalReceipt,
  type TriggerOptions,
  type TriggerResult,
  type WaitForRunOptions,
  type WorkflowDetail,
  type WorkflowInfo,
} from "./runtime/client.js"
export type { DatabaseConfig } from "./runtime/database.js"
export type { PipeCtxFactory, PipeCtxInfo } from "./runtime/driver/index.js"
export type {
  PipeHookName,
  PipeHookRegistry,
  PipeHooks,
  RunEvent,
  StepEvent,
  TransitionEvent,
} from "./runtime/hooks.js"
export type { Page, PageRequest } from "./runtime/pagination.js"
export type { PipeLogger } from "./runtime/logger.js"
export { PipeServer, type AnyWorkflowDefinition, type PipeServerOptions } from "./runtime/server.js"
export type { ListRunsFilter, WorkflowRunCounts } from "./runtime/store.js"

// HTTP Control Plane (Slice 3)
export type { BearerAuth, PipeApiAuthOptions, PipeAuth, VerifyAuth } from "./http/auth.js"
export {
  PipeApi,
  type PipeApiAddress,
  type PipeApiDeps,
  type PipeApiListenOptions,
  type PipeApiOptions,
  type StandalonePipeApiOptions,
} from "./http/api.js"
export type { Readiness } from "./http/routes.js"
