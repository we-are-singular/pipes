import type { StandardSchemaV1 } from "@standard-schema/spec"
import { applyPatches } from "immer"
import { describe, expect, it } from "vitest"
import { z } from "zod"
import { NonRetriableError, isNonRetriableError } from "../../src/core/errors.js"
import { applyStatePatch, assertJsonSerializable, validateInitialState } from "../../src/core/state.js"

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
    expect(() => assertJsonSerializable(null as unknown as Record<string, unknown>)).toThrow(NonRetriableError)
  })
})
