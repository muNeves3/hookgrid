import { describe, expect, it } from "vitest";
import * as fc from "fast-check";
import { computeBackoffMs } from "../src/index.js";

const validPolicyArb = fc
  .integer({ min: 1, max: 60_000 })
  .chain((baseDelayMs) =>
    fc
      .integer({ min: baseDelayMs, max: 3_600_000 })
      .map((maxDelayMs) => ({ baseDelayMs, maxDelayMs })),
  );

const randomSampleArb = fc.double({ min: 0, max: 1, noNaN: true });

describe("computeBackoffMs", () => {
  it("always returns a finite integer within [0, maxDelayMs] in full jitter mode", () => {
    fc.assert(
      fc.property(
        fc.integer({ min: 1, max: 1000 }),
        validPolicyArb,
        randomSampleArb,
        (attemptNumber, policy, randomSample) => {
          const delay = computeBackoffMs(
            attemptNumber,
            { ...policy, jitter: "full" },
            randomSample,
          );
          expect(Number.isFinite(delay)).toBe(true);
          expect(Number.isInteger(delay)).toBe(true);
          expect(delay).toBeGreaterThanOrEqual(0);
          expect(delay).toBeLessThanOrEqual(policy.maxDelayMs);

          // Default jitter is "full"
          const defaultDelay = computeBackoffMs(
            attemptNumber,
            policy,
            randomSample,
          );
          expect(defaultDelay).toBe(delay);
        },
      ),
    );
  });

  it("always returns a finite integer within [baseDelayMs, maxDelayMs] in none jitter mode", () => {
    fc.assert(
      fc.property(
        fc.integer({ min: 1, max: 1000 }),
        validPolicyArb,
        (attemptNumber, policy) => {
          const delay = computeBackoffMs(attemptNumber, {
            ...policy,
            jitter: "none",
          });
          expect(Number.isFinite(delay)).toBe(true);
          expect(Number.isInteger(delay)).toBe(true);
          expect(delay).toBeGreaterThanOrEqual(policy.baseDelayMs);
          expect(delay).toBeLessThanOrEqual(policy.maxDelayMs);
        },
      ),
    );
  });

  it("never produces NaN or Infinity even at attemptNumber = 1000", () => {
    fc.assert(
      fc.property(validPolicyArb, randomSampleArb, (policy, randomSample) => {
        const fullDelay = computeBackoffMs(1000, policy, randomSample);
        const noneDelay = computeBackoffMs(1000, { ...policy, jitter: "none" });

        expect(Number.isFinite(fullDelay)).toBe(true);
        expect(Number.isNaN(fullDelay)).toBe(false);
        expect(Number.isFinite(noneDelay)).toBe(true);
        expect(Number.isNaN(noneDelay)).toBe(false);
        expect(noneDelay).toBeLessThanOrEqual(policy.maxDelayMs);
      }),
    );
  });

  it("is monotonically non-decreasing with jitter = 'none'", () => {
    fc.assert(
      fc.property(
        fc.integer({ min: 1, max: 50 }),
        fc.integer({ min: 0, max: 50 }),
        validPolicyArb,
        (attemptA, delta, policy) => {
          const attemptB = attemptA + delta;
          const delayA = computeBackoffMs(attemptA, {
            ...policy,
            jitter: "none",
          });
          const delayB = computeBackoffMs(attemptB, {
            ...policy,
            jitter: "none",
          });
          expect(delayB).toBeGreaterThanOrEqual(delayA);
        },
      ),
    );
  });

  it("returns 0 when randomSample = 0 and cap when randomSample = 1 in full jitter mode", () => {
    fc.assert(
      fc.property(
        fc.integer({ min: 1, max: 1000 }),
        validPolicyArb,
        (attemptNumber, policy) => {
          const cap = Math.min(
            policy.maxDelayMs,
            policy.baseDelayMs * 2 ** Math.min(attemptNumber - 1, 30),
          );
          expect(
            computeBackoffMs(attemptNumber, { ...policy, jitter: "full" }, 0),
          ).toBe(0);
          expect(
            computeBackoffMs(attemptNumber, { ...policy, jitter: "full" }, 1),
          ).toBe(Math.floor(cap));
        },
      ),
    );
  });

  it("validates attemptNumber, baseDelayMs, maxDelayMs, and randomSample", () => {
    const validPolicy = { baseDelayMs: 500, maxDelayMs: 30_000 };

    expect(() => computeBackoffMs(0, validPolicy)).toThrow(RangeError);
    expect(() => computeBackoffMs(-1, validPolicy)).toThrow(RangeError);
    expect(() => computeBackoffMs(1.5, validPolicy)).toThrow(RangeError);
    expect(() => computeBackoffMs(Number.NaN, validPolicy)).toThrow(RangeError);

    expect(() =>
      computeBackoffMs(1, { baseDelayMs: 0, maxDelayMs: 1000 }),
    ).toThrow(RangeError);
    expect(() =>
      computeBackoffMs(1, { baseDelayMs: -10, maxDelayMs: 1000 }),
    ).toThrow(RangeError);
    expect(() =>
      computeBackoffMs(1, { baseDelayMs: Number.POSITIVE_INFINITY, maxDelayMs: 1000 }),
    ).toThrow(RangeError);

    expect(() =>
      computeBackoffMs(1, { baseDelayMs: 1000, maxDelayMs: 500 }),
    ).toThrow(RangeError);
    expect(() =>
      computeBackoffMs(1, { baseDelayMs: 500, maxDelayMs: Number.POSITIVE_INFINITY }),
    ).toThrow(RangeError);

    expect(() => computeBackoffMs(1, validPolicy, -0.01)).toThrow(RangeError);
    expect(() => computeBackoffMs(1, validPolicy, 1.01)).toThrow(RangeError);
    expect(() => computeBackoffMs(1, validPolicy, Number.NaN)).toThrow(
      RangeError,
    );
  });
});
