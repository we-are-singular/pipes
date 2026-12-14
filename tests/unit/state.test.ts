import type { StandardSchemaV1 } from "@standard-schema/spec"
import { applyPatches } from "immer"
import { describe, expect, it } from "vitest"
import { z } from "zod"
import { NonRetriableError, isNonRetriableError } from "../../src/core/errors.js"
import {
  applyStatePatch,
  assertJsonSerializable,
  assertJsonValueSerializable,
  validateInitialState,
} from "../../src/core/state.js"

const ArticleState = z.object({
  id: z.string(),
  headline: z.string().optional(),
  tags: z.array(z.string()).default([]),
  approved: z.boolean().default(false),
})

describe("core/state", () => {
  it("validates and deeply freezes initial JSON state", async () => {
    const state = await validateInitialState(ArticleState, { id: "a1", tags: ["news"], headline: undefined })
    expect(state).toEqual({ id: "a1", tags: ["news"], approved: false })
    expect(Object.hasOwn(state, "headline")).toBe(false)
    expect(Object.isFrozen(state)).toBe(true)
    expect(Object.isFrozen(state.tags)).toBe(true)
  })

  it("applies partial object patches, key deletions, and Immer draft recipes immutably", async () => {
    const initial = await validateInitialState(ArticleState, { id: "a1" })

    const unchanged = await applyStatePatch({ currentState: initial, patch: undefined, schema: ArticleState })
    expect(unchanged.state).toBe(initial)
    expect(unchanged.patches).toEqual([])

    const step1 = await applyStatePatch({
      currentState: initial,
      patch: { headline: "Breaking News" },
      schema: ArticleState,
    })
    expect(step1.state).toEqual({ id: "a1", headline: "Breaking News", tags: [], approved: false })
    expect(applyPatches(initial, step1.patches)).toEqual(step1.state)

    const step2 = await applyStatePatch({
      currentState: step1.state,
      patch: draft => {
        draft.tags.push("lisbon", "metro")
        draft.approved = true
      },
      schema: ArticleState,
    })
    expect(step2.state.tags).toEqual(["lisbon", "metro"])
    expect(step2.state.approved).toBe(true)
    expect(step1.state.tags).toEqual([])
    expect(applyPatches(step1.state, step2.patches)).toEqual(step2.state)

    const step3 = await applyStatePatch({
      currentState: step2.state,
      patch: { headline: undefined },
      schema: ArticleState,
    })
    expect(Object.hasOwn(step3.state, "headline")).toBe(false)
    expect(applyPatches(step2.state, step3.patches)).toEqual(step3.state)
  })

  it("reconciles patches when an async Standard Schema transforms or adds defaults", async () => {
    const asyncTransformSchema: StandardSchemaV1<unknown, { id: string; slug: string; meta: { count: number } }> = {
      "~standard": {
        version: 1,
        vendor: "test-async",
        async validate(value) {
          await Promise.resolve()
          const obj = value as { id?: string; slug?: string; meta?: { count?: number } }
          if (!obj || typeof obj.id !== "string") {
            return { issues: [{ message: "id required", path: ["id"] }] }
          }
          return {
            value: {
              id: obj.id,
              slug: (obj.slug ?? obj.id).trim().toLowerCase(),
              meta: { count: (obj.meta?.count ?? 0) + 1 },
            },
          }
        },
      },
    }

    const initial = await validateInitialState(asyncTransformSchema, { id: "Story-1" })
    expect(initial).toEqual({ id: "Story-1", slug: "story-1", meta: { count: 1 } })

    const updated = await applyStatePatch({
      currentState: initial,
      patch: { slug: "  LISBON-METRO  " },
      schema: asyncTransformSchema,
    })
    expect(updated.state).toEqual({ id: "Story-1", slug: "lisbon-metro", meta: { count: 2 } })
    // Critical invariant: applying emitted patches must reconstruct the exact post-transform state.
    expect(applyPatches(initial, updated.patches)).toEqual(updated.state)
  })

  it("rejects invalid state with NonRetriableError(state_validation_failed)", async () => {
    const initial = await validateInitialState(ArticleState, { id: "a1" })
    await expect(
      applyStatePatch({
        currentState: initial,
        patch: { id: 123 as unknown as string },
        schema: ArticleState,
      })
    ).rejects.toSatisfy(
      err => err instanceof NonRetriableError && err.code === "state_validation_failed" && isNonRetriableError(err)
    )
  })

  it.each([
    ["Date instance", { at: new Date() }, "$.at"],
    ["Map instance", { map: new Map() }, "$.map"],
    ["Set instance", { set: new Set() }, "$.set"],
    ["function value", { fn: () => {} }, "$.fn"],
    ["NaN", { score: Number.NaN }, "$.score"],
    ["Infinity", { score: Number.POSITIVE_INFINITY }, "$.score"],
    ["undefined array item", { items: [1, undefined, 3] }, "$.items[1]"],
    ["symbol key", { [Symbol("x")]: 1 }, "$"],
  ])("rejects non-JSON state containing %s", (_label, payload, expectedPath) => {
    try {
      assertJsonSerializable(payload as Record<string, unknown>)
      expect.unreachable("expected assertJsonSerializable to throw")
    } catch (err) {
      expect(err).toBeInstanceOf(NonRetriableError)
      expect((err as NonRetriableError).code).toBe("state_not_serializable")
      expect((err as NonRetriableError).details).toEqual({ path: expectedPath })
      expect(isNonRetriableError(err)).toBe(true)
    }
  })

  it("rejects circular references and non-object roots", () => {
    const obj: Record<string, unknown> = { id: "a1" }
    obj.self = obj
    expect(() => assertJsonSerializable(obj)).toThrow(NonRetriableError)

    const cyclicArr: unknown[] = [1]
    cyclicArr.push(cyclicArr)
    expect(() => assertJsonSerializable({ items: cyclicArr })).toThrow(NonRetriableError)

    expect(() => assertJsonSerializable(null as unknown as Record<string, unknown>)).toThrow(NonRetriableError)
  })

  it("allows aliased non-circular object and array references", async () => {
    const sharedAddress = { city: "Lisbon", zip: "1000-001" }
    const sharedTags = ["news", "metro"]
    const normalized = assertJsonSerializable({
      home: sharedAddress,
      office: sharedAddress,
      primaryTags: sharedTags,
      backupTags: sharedTags,
    })
    expect(normalized).toEqual({
      home: { city: "Lisbon", zip: "1000-001" },
      office: { city: "Lisbon", zip: "1000-001" },
      primaryTags: ["news", "metro"],
      backupTags: ["news", "metro"],
    })

    const initial = await validateInitialState(ArticleState, { id: "a1" })
    const patched = await applyStatePatch({
      currentState: initial,
      patch: { tags: sharedTags },
      schema: ArticleState,
    })
    expect(patched.state.tags).toEqual(["news", "metro"])
  })

  it("rejects sparse array holes as undefined array elements", () => {
    // oxlint-disable-next-line no-sparse-arrays
    const sparse = [1, , 3]
    try {
      assertJsonSerializable({ items: sparse })
      expect.unreachable("expected assertJsonSerializable to reject sparse array")
    } catch (err) {
      expect(err).toBeInstanceOf(NonRetriableError)
      expect((err as NonRetriableError).code).toBe("state_not_serializable")
      expect((err as NonRetriableError).details).toEqual({ path: "$.items[1]" })
    }

    const emptySlots = new Array<number>(2)
    try {
      assertJsonSerializable({ items: emptySlots })
      expect.unreachable("expected assertJsonSerializable to reject empty array slots")
    } catch (err) {
      expect(err).toBeInstanceOf(NonRetriableError)
      expect((err as NonRetriableError).code).toBe("state_not_serializable")
      expect((err as NonRetriableError).details).toEqual({ path: "$.items[0]" })
    }
  })

  it("preserves own __proto__ keys without altering object prototypes", async () => {
    const raw = JSON.parse('{"id":"a1","__proto__":{"polluted":true}}') as Record<string, unknown>
    const normalized = assertJsonSerializable(raw)

    expect(Object.getPrototypeOf(normalized)).toBe(Object.prototype)
    expect("polluted" in normalized).toBe(false)
    expect(Object.hasOwn(normalized, "__proto__")).toBe(true)
    expect(Object.getOwnPropertyDescriptor(normalized, "__proto__")?.value).toEqual({ polluted: true })

    // Verify applyStatePatch and schema-transform reconciliation keep prototypes intact too.
    const passthroughWithDefault: StandardSchemaV1<unknown, Record<string, unknown>> = {
      "~standard": {
        version: 1,
        vendor: "test-proto",
        validate(value) {
          const obj = value as Record<string, unknown>
          const out: Record<string, unknown> = {}
          for (const [k, v] of Object.entries(obj)) {
            Object.defineProperty(out, k, { value: v, enumerable: true, writable: true, configurable: true })
          }
          out.reconciled = true
          return { value: out }
        },
      },
    }

    const initial = await validateInitialState(passthroughWithDefault, { id: "a1" })
    const patch = JSON.parse('{"__proto__":{"polluted":true},"nested":{"__proto__":{"innerPolluted":true}}}') as Record<
      string,
      unknown
    >
    const applied = await applyStatePatch({
      currentState: initial,
      patch,
      schema: passthroughWithDefault,
    })

    expect(Object.getPrototypeOf(applied.state)).toBe(Object.prototype)
    expect("polluted" in applied.state).toBe(false)
    expect(Object.hasOwn(applied.state, "__proto__")).toBe(true)
    expect(Object.getOwnPropertyDescriptor(applied.state, "__proto__")?.value).toEqual({ polluted: true })

    const nested = applied.state.nested as Record<string, unknown>
    expect(Object.getPrototypeOf(nested)).toBe(Object.prototype)
    expect("innerPolluted" in nested).toBe(false)
    expect(Object.hasOwn(nested, "__proto__")).toBe(true)

    const replayed = applyPatches(initial, applied.patches)
    expect(Object.getPrototypeOf(replayed)).toBe(Object.prototype)
    expect("polluted" in replayed).toBe(false)
    expect(Object.hasOwn(replayed, "__proto__")).toBe(true)
  })

  it("validates arbitrary JSON values via assertJsonValueSerializable including top-level undefined", () => {
    expect(assertJsonValueSerializable(undefined)).toBeUndefined()
    expect(assertJsonValueSerializable(null)).toBeNull()
    expect(assertJsonValueSerializable("hello")).toBe("hello")
    expect(assertJsonValueSerializable(42)).toBe(42)
    expect(assertJsonValueSerializable(true)).toBe(true)
    expect(assertJsonValueSerializable([1, "a", null, { k: true, drop: undefined }])).toEqual([
      1,
      "a",
      null,
      { k: true },
    ])

    for (const [bad, code] of [
      [new Date(), "step_output_invalid"],
      [new Map(), "step_output_invalid"],
      [new Set(), "step_output_invalid"],
      [42n, "step_input_invalid"],
      [Number.NaN, "step_input_invalid"],
      [Number.POSITIVE_INFINITY, "step_input_invalid"],
      [[1, undefined], "step_output_invalid"],
      [() => {}, "step_output_invalid"],
    ] as const) {
      try {
        assertJsonValueSerializable(bad, "$.val", code)
        expect.unreachable("expected assertJsonValueSerializable to throw")
      } catch (err) {
        expect(err).toBeInstanceOf(NonRetriableError)
        expect((err as NonRetriableError).code).toBe(code)
      }
    }

    const cyclic: Record<string, unknown> = { a: 1 }
    cyclic.self = cyclic
    expect(() => assertJsonValueSerializable(cyclic, "$.input", "step_input_invalid")).toThrow(
      expect.objectContaining({ code: "step_input_invalid" })
    )
  })

  it("rejects draft recipes that return a value instead of mutating in place", async () => {
    const initial = await validateInitialState(ArticleState, { id: "a1", headline: "Keep me" })
    const pureReturnRecipe = (() => ({ clobber: true })) as unknown as (draft: { headline?: string }) => undefined
    const mixedRecipe = ((draft: { headline?: string }) => {
      draft.headline = "Updated"
      return { id: "clobbered", tags: [], approved: true }
    }) as unknown as (draft: { headline?: string }) => undefined

    for (const recipe of [pureReturnRecipe, mixedRecipe]) {
      await expect(
        applyStatePatch({
          currentState: initial,
          patch: recipe,
          schema: ArticleState,
        })
      ).rejects.toSatisfy(
        err => err instanceof NonRetriableError && err.code === "state_validation_failed" && isNonRetriableError(err)
      )
    }
  })
})
