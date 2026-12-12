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
  createPipes,
  definePipeWorkflowSpec,
  defineWorkflow,
  type InlineWorkflowOptions,
  type WorkflowBuilder,
  type WorkflowDefaults,
  type WorkflowDefinition,
  type WorkflowSpec,
  type WorkflowSpecOptions,
} from "./core/workflow.js"
