import { describe, expect, it } from "vitest";
import * as fc from "fast-check";
import {
  canonicalizeJson,
  CanonicalJsonError,
} from "../src/index.js";

function shuffleKeysDeep(value: unknown, seed: number): unknown {
  if (Array.isArray(value)) {
    return value.map((item, idx) => shuffleKeysDeep(item, seed + idx + 1));
  }
  if (value !== null && typeof value === "object") {
    const entries = Object.entries(value);
    const rotated = entries.map((entry, idx) => ({
      entry,
      order: ((idx + 1) * (seed + 7)) % (entries.length + 1),
    }));
    rotated.sort((a, b) => b.order - a.order);
    const rebuilt: Record<string, unknown> = {};
    for (const { entry } of rotated) {
      const [key, val] = entry;
      rebuilt[key] = shuffleKeysDeep(val, seed + key.length + 1);
    }
    return rebuilt;
  }
  return value;
}

const jsonValueArb = fc.jsonValue({ maxDepth: 4 });

describe("canonicalizeJson", () => {
  it("is invariant to key ordering in nested objects", () => {
    expect(canonicalizeJson({ a: 1, b: { y: 2, x: 3 } })).toBe(
      canonicalizeJson({ b: { x: 3, y: 2 }, a: 1 }),
    );

    fc.assert(
      fc.property(
        jsonValueArb,
        fc.integer({ min: 1, max: 1000 }),
        (value, seed) => {
          const permuted = shuffleKeysDeep(value, seed);
          expect(canonicalizeJson(value)).toBe(canonicalizeJson(permuted));
        },
      ),
    );
  });

  it("preserves array element order", () => {
    fc.assert(
      fc.property(
        fc.array(fc.integer({ min: -1000, max: 1000 }), { minLength: 2, maxLength: 10 }),
        (arr) => {
          const reversed = [...arr].reverse();
          const canonicalOriginal = canonicalizeJson(arr);
          const canonicalReversed = canonicalizeJson(reversed);
          const isPalindrome = arr.every(
            (val, idx) => val === reversed[idx],
          );
          if (!isPalindrome) {
            expect(canonicalOriginal).not.toBe(canonicalReversed);
          }
          expect(JSON.parse(canonicalOriginal)).toEqual(arr);
        },
      ),
    );
  });

  it("omits object properties whose values are undefined", () => {
    expect(
      canonicalizeJson({ b: undefined, a: 1, nested: { z: undefined, k: "v" } }),
    ).toBe('{"a":1,"nested":{"k":"v"}}');
  });

  it("rejects nesting depth exceeding maxDepth", () => {
    fc.assert(
      fc.property(fc.integer({ min: 1, max: 10 }), (limit) => {
        let nested: Record<string, unknown> = { leaf: true };
        for (let i = 0; i < limit; i += 1) {
          nested = { child: nested };
        }
        // Depth of leaf is limit + 1 (> limit)
        expect(() => canonicalizeJson(nested, limit)).toThrow(
          CanonicalJsonError,
        );
      }),
    );

    // Exactly at default limit (32) should succeed, 33 should fail
    let depth32: unknown = "ok";
    for (let i = 0; i < 32; i += 1) {
      depth32 = { a: depth32 };
    }
    expect(() => canonicalizeJson(depth32)).not.toThrow();

    const depth33 = { a: depth32 };
    expect(() => canonicalizeJson(depth33)).toThrow(CanonicalJsonError);
  });

  it("rejects non-finite numbers", () => {
    fc.assert(
      fc.property(
        fc.constantFrom(Number.NaN, Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY),
        (badNum) => {
          expect(() => canonicalizeJson(badNum)).toThrow(CanonicalJsonError);
          expect(() => canonicalizeJson({ value: badNum })).toThrow(
            CanonicalJsonError,
          );
          expect(() => canonicalizeJson([badNum])).toThrow(CanonicalJsonError);
        },
      ),
    );
  });

  it("rejects non-JSON types including root undefined", () => {
    expect(() => canonicalizeJson(undefined)).toThrow(CanonicalJsonError);
    expect(() => canonicalizeJson(() => undefined)).toThrow(CanonicalJsonError);
    expect(() => canonicalizeJson(Symbol("x"))).toThrow(CanonicalJsonError);
    expect(() => canonicalizeJson(10n)).toThrow(CanonicalJsonError);
    expect(() => canonicalizeJson({ fn: () => 1 })).toThrow(CanonicalJsonError);
    expect(() => canonicalizeJson([undefined])).toThrow(CanonicalJsonError);
  });
});
