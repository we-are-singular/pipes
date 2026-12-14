import type { StandardSchemaV1 } from "@standard-schema/spec"
import { enablePatches, freeze, isDraft, produceWithPatches, type Draft, type Patch as ImmerPatch } from "immer"
import { NonRetriableError } from "./errors.js"
import type { DeepReadonly, StatePatch } from "./types.js"

enablePatches()

/** Check whether a value is a plain JSON-compatible object (`{}` or `Object.create(null)`). */
export function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (typeof value !== "object" || value === null) return false
  const proto: unknown = Object.getPrototypeOf(value)
  return proto === Object.prototype || proto === null
}

function notSerializable(message: string, path: string, code = "state_not_serializable"): NonRetriableError {
  return new NonRetriableError(message, { code, details: { path } })
}

function defineOwnProperty(target: Record<string, unknown>, key: string, value: unknown): void {
  Object.defineProperty(target, key, {
    value,
    enumerable: true,
    writable: true,
    configurable: true,
  })
}

function hasOwnProtoKey(node: unknown, seen = new Set<object>()): boolean {
  if (typeof node !== "object" || node === null) return false
  if (seen.has(node)) return false
  seen.add(node)
  if (Array.isArray(node)) return node.some(item => hasOwnProtoKey(item, seen))
  if (!isPlainObject(node)) return false
  if (Object.hasOwn(node, "__proto__")) return true
  return Object.values(node).some(entry => hasOwnProtoKey(entry, seen))
}

/**
 * Recursively verify that an arbitrary JSON value (primitive, array, plain object, or top-level
 * `undefined` when permitted by void/optional schemas) survives JSON/JSONB round-trips without
 * silent coercion, returning a normalized copy stripped of `undefined` object keys.
 */
export function assertJsonValueSerializable<T>(value: T, rootPath = "$", errorCode = "state_not_serializable"): T {
  if (value === undefined) return value
  // Track only the active ancestor stack so aliased non-circular references succeed while real cycles fail.
  const ancestors = new Set<object>()

  const walk = (node: unknown, path: string, inArray: boolean): unknown => {
    if (node === null || typeof node === "string" || typeof node === "boolean") return node
    if (typeof node === "number") {
      if (!Number.isFinite(node)) {
        throw notSerializable(`Non-finite number (${String(node)}) at ${path}`, path, errorCode)
      }
      return node
    }
    if (node === undefined) {
      if (inArray) throw notSerializable(`Array element at ${path} is undefined`, path, errorCode)
      return undefined
    }
    if (typeof node !== "object") {
      throw notSerializable(`Value of type "${typeof node}" is not JSON-serializable at ${path}`, path, errorCode)
    }

    if (ancestors.has(node)) throw notSerializable(`Circular reference detected at ${path}`, path, errorCode)
    ancestors.add(node)
    try {
      if (Array.isArray(node)) {
        const out = new Array<unknown>(node.length)
        for (let i = 0; i < node.length; i += 1) {
          // Sparse array holes would silently serialize to `null`; reject them like explicit `undefined` items.
          if (!(i in node)) {
            throw notSerializable(`Array element at ${path}[${i}] is undefined`, `${path}[${i}]`, errorCode)
          }
          out[i] = walk(node[i], `${path}[${i}]`, true)
        }
        return out
      }
      if (!isPlainObject(node)) {
        const name = node.constructor?.name || "Object"
        throw notSerializable(`Instance of "${name}" at ${path} is not JSON-serializable`, path, errorCode)
      }
      if (Object.getOwnPropertySymbols(node).length > 0) {
        throw notSerializable(`Symbol keys at ${path} are not JSON-serializable`, path, errorCode)
      }

      const out: Record<string, unknown> = {}
      for (const [key, entry] of Object.entries(node)) {
        if (entry === undefined) continue
        // Use defineProperty so own `"__proto__"` keys remain data properties and never alter prototypes.
        defineOwnProperty(out, key, walk(entry, `${path}.${key}`, false))
      }
      return out
    } finally {
      ancestors.delete(node)
    }
  }

  return walk(value, rootPath, false) as T
}

/**
 * Recursively verify that a state object can survive JSON/JSONB round-trips without silent
 * coercion, and return a normalized copy stripped of `undefined` object keys.
 */
export function assertJsonSerializable<T extends object>(value: T, rootPath = "$"): T {
  if (!isPlainObject(value)) {
    throw notSerializable(`Workflow state at ${rootPath} must be a plain JSON object`, rootPath)
  }
  return assertJsonValueSerializable(value, rootPath, "state_not_serializable")
}

/** Validate a value against a Standard Schema v1 validator (supports sync and async schemas). */
export async function validateStandardSchema<TOutput>(
  schema: StandardSchemaV1<unknown, TOutput>,
  value: unknown,
  onFailure: (message: string, issues: readonly StandardSchemaV1.Issue[]) => Error
): Promise<TOutput> {
  const result = await schema["~standard"].validate(value)
  if (result.issues) {
    const summary = result.issues
      .map(issue => {
        const path = issue.path
          ?.map(seg => (typeof seg === "object" && seg !== null && "key" in seg ? String(seg.key) : String(seg)))
          .join(".")
        return path ? `${path}: ${issue.message}` : issue.message
      })
      .join("; ")
    throw onFailure(summary || "Schema validation failed", result.issues)
  }
  return result.value
}

function jsonDeepEqual(a: unknown, b: unknown): boolean {
  if (Object.is(a, b)) return true
  if (typeof a !== typeof b || a === null || b === null) return false
  if (Array.isArray(a) && Array.isArray(b)) {
    return a.length === b.length && a.every((item, i) => jsonDeepEqual(item, b[i]))
  }
  if (isPlainObject(a) && isPlainObject(b)) {
    const keysA = Object.keys(a)
    if (keysA.length !== Object.keys(b).length) return false
    return keysA.every(key => Object.hasOwn(b, key) && jsonDeepEqual(a[key], b[key]))
  }
  return false
}

/** Mutate an Immer draft in place so it matches `target` with minimal granular patches. */
function reconcileDraft(draft: Record<string, unknown>, target: Record<string, unknown>): void {
  for (const key of Object.keys(draft)) {
    if (!Object.hasOwn(target, key)) delete draft[key]
  }
  const plainTarget = !isDraft(draft)
  for (const [key, nextVal] of Object.entries(target)) {
    const hasCur = Object.hasOwn(draft, key)
    const curVal = hasCur ? draft[key] : undefined
    if (hasCur && jsonDeepEqual(curVal, nextVal)) continue
    if (isPlainObject(curVal) && isPlainObject(nextVal)) {
      reconcileDraft(curVal, nextVal)
    } else if (plainTarget) {
      defineOwnProperty(draft, key, nextVal)
    } else {
      draft[key] = nextVal
    }
  }
}

/** Validate and deeply freeze initial workflow input into canonical immutable JSON state. */
export async function validateInitialState<TState extends object>(
  schema: StandardSchemaV1<unknown, TState>,
  input: unknown
): Promise<DeepReadonly<TState>> {
  const validated = await validateStandardSchema(
    schema,
    input,
    (msg, issues) =>
      new NonRetriableError(`Initial state validation failed: ${msg}`, {
        code: "state_validation_failed",
        details: issues,
      })
  )
  return freeze(assertJsonSerializable(validated), true) as DeepReadonly<TState>
}

export interface AppliedStatePatch<TState extends object> {
  readonly state: DeepReadonly<TState>
  readonly patches: readonly ImmerPatch[]
}

/**
 * Apply a `StatePatch` via Immer, verify JSON serializability, `await` Standard Schema validation,
 * and guarantee that `applyPatches(currentState, patches)` deep-equals the returned `state` even
 * when the schema applies `.default()` or `.transform()`.
 */
export async function applyStatePatch<TState extends object>(params: {
  readonly currentState: DeepReadonly<TState>
  readonly patch: StatePatch<TState> | undefined
  readonly schema: StandardSchemaV1<unknown, TState>
}): Promise<AppliedStatePatch<TState>> {
  const { currentState, patch, schema } = params
  if (patch === undefined) return { state: currentState, patches: [] }

  let candidate: TState
  let immerPatches: ImmerPatch[]
  if (typeof patch === "function") {
    // Draft recipes must mutate in place and return undefined so structural state-slice steps never replace the root object.
    ;[candidate, immerPatches] = produceWithPatches(currentState as TState, (draft: Draft<TState>) => {
      const returned: unknown = patch(draft)
      if (returned !== undefined) {
        throw new NonRetriableError("StatePatch draft functions must mutate the draft in place and return undefined", {
          code: "state_validation_failed",
        })
      }
    })
  } else {
    if (!isPlainObject(patch)) throw notSerializable("Partial state patch must be a plain object", "$")
    if (hasOwnProtoKey(patch)) {
      // Immer blocks `defineProperty` and `__proto__` setters on drafts, and its nested patch cloner
      // uses plain assignment. Merge via `defineOwnProperty` and emit a root replacement patch instead.
      const merged: Record<string, unknown> = {}
      for (const [key, value] of Object.entries(currentState)) {
        defineOwnProperty(merged, key, value)
      }
      for (const [key, value] of Object.entries(patch)) {
        if (value === undefined) delete merged[key]
        else defineOwnProperty(merged, key, value)
      }
      ;[candidate, immerPatches] = produceWithPatches(currentState as TState, (_draft: Draft<TState>) => {
        return merged as Draft<TState>
      })
    } else {
      ;[candidate, immerPatches] = produceWithPatches(currentState as TState, (draft: Draft<TState>) => {
        const target = draft as unknown as Record<string, unknown>
        for (const [key, value] of Object.entries(patch)) {
          if (value === undefined) delete target[key]
          else target[key] = value
        }
      })
    }
  }

  assertJsonSerializable(candidate)
  const validated = await validateStandardSchema(
    schema,
    candidate,
    (msg, issues) =>
      new NonRetriableError(`State validation failed: ${msg}`, { code: "state_validation_failed", details: issues })
  )
  const normalized = assertJsonSerializable(validated)

  if (jsonDeepEqual(candidate, normalized)) {
    return { state: freeze(normalized, true) as DeepReadonly<TState>, patches: immerPatches }
  }

  // Schema applied defaults or transforms; reconcile patches so replay matches validated state identically.
  const [reconciled, reconciledPatches] = produceWithPatches(currentState as TState, (draft: Draft<TState>) => {
    // Fall back to a root replacement when `__proto__` keys are present because Immer drafts disallow them.
    if (hasOwnProtoKey(normalized) || hasOwnProtoKey(currentState)) return normalized as Draft<TState>
    reconcileDraft(draft as unknown as Record<string, unknown>, normalized as unknown as Record<string, unknown>)
  })
  return { state: freeze(reconciled, true) as DeepReadonly<TState>, patches: reconciledPatches }
}
