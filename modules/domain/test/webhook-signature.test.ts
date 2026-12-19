import { describe, expect, it } from "vitest";
import * as fc from "fast-check";
import {
  buildSignedPayload,
  DEFAULT_TIMESTAMP_TOLERANCE_SECONDS,
  formatSignatureHeader,
  isTimestampWithinTolerance,
  parseSignatureHeader,
  selectActiveSecrets,
  SIGNATURE_VERSION,
} from "../src/index.js";

const HEX_CHARS = [
  "0",
  "1",
  "2",
  "3",
  "4",
  "5",
  "6",
  "7",
  "8",
  "9",
  "a",
  "b",
  "c",
  "d",
  "e",
  "f",
] as const;

const sha256HexArb = fc.string({
  unit: fc.constantFrom(...HEX_CHARS),
  minLength: 64,
  maxLength: 64,
});

describe("webhook-signature domain helpers", () => {
  it("builds signed payload for non-negative integer timestamps and rejects invalid ones", () => {
    fc.assert(
      fc.property(
        fc.integer({ min: 0, max: 4_000_000_000 }),
        fc.string({ maxLength: 500 }),
        (timestampSec, rawBody) => {
          expect(buildSignedPayload(timestampSec, rawBody)).toBe(
            `${timestampSec}.${rawBody}`,
          );
        },
      ),
    );

    expect(() => buildSignedPayload(-1, "{}")).toThrow(RangeError);
    expect(() => buildSignedPayload(12.5, "{}")).toThrow(RangeError);
    expect(() => buildSignedPayload(Number.NaN, "{}")).toThrow(RangeError);
  });

  it("round-trips formatSignatureHeader and parseSignatureHeader", () => {
    fc.assert(
      fc.property(
        fc.array(sha256HexArb, { minLength: 1, maxLength: 5 }),
        (digests) => {
          const header = formatSignatureHeader(digests);
          expect(header).toBe(
            digests.map((d) => `${SIGNATURE_VERSION}=${d}`).join(","),
          );
          expect(parseSignatureHeader(header)).toEqual(digests);
        },
      ),
    );
  });

  it("ignores unknown versions and discards malformed entries in parseSignatureHeader", () => {
    const validA = "a".repeat(64);
    const validB = "0123456789abcdef".repeat(4);

    expect(
      parseSignatureHeader(
        ` v0=${"f".repeat(64)} , v1=${validA} , v1=UPPER${"A".repeat(59)}, v1=short, bogus, v2=${validB}, v1=${validB} `,
      ),
    ).toEqual([validA, validB]);
    expect(parseSignatureHeader("")).toEqual([]);
  });

  it("rejects empty digest lists or invalid hex digests in formatSignatureHeader", () => {
    expect(() => formatSignatureHeader([])).toThrow(RangeError);
    expect(() => formatSignatureHeader(["abc"])).toThrow(RangeError);
    expect(() => formatSignatureHeader(["A".repeat(64)])).toThrow(RangeError);
    expect(() => formatSignatureHeader(["g".repeat(64)])).toThrow(RangeError);
  });

  it("enforces symmetric timestamp tolerance", () => {
    fc.assert(
      fc.property(
        fc.integer({ min: 0, max: 4_000_000_000 }),
        fc.integer({ min: 0, max: 10_000 }),
        fc.integer({ min: -20_000, max: 20_000 }),
        (nowSec, toleranceSec, delta) => {
          const timestampSec = nowSec + delta;
          if (timestampSec < 0) {
            expect(
              isTimestampWithinTolerance(timestampSec, nowSec, toleranceSec),
            ).toBe(false);
            return;
          }

          const within = isTimestampWithinTolerance(
            timestampSec,
            nowSec,
            toleranceSec,
          );
          expect(within).toBe(Math.abs(delta) <= toleranceSec);
          expect(
            isTimestampWithinTolerance(nowSec - delta >= 0 ? nowSec - delta : 0, nowSec, toleranceSec),
          ).toBe(
            nowSec - delta >= 0
              ? Math.abs(delta) <= toleranceSec
              : nowSec <= toleranceSec,
          );
        },
      ),
    );

    expect(DEFAULT_TIMESTAMP_TOLERANCE_SECONDS).toBe(300);
    expect(isTimestampWithinTolerance(1000, 1300)).toBe(true);
    expect(isTimestampWithinTolerance(1000, 1301)).toBe(false);
    expect(isTimestampWithinTolerance(1600, 1300)).toBe(true);
    expect(isTimestampWithinTolerance(1601, 1300)).toBe(false);
    expect(isTimestampWithinTolerance(1000.5, 1000)).toBe(false);
    expect(isTimestampWithinTolerance(1000, 1000, -1)).toBe(false);
  });

  it("selects previous secret only when strictly unexpired and distinct from current", () => {
    fc.assert(
      fc.property(
        fc.string({ minLength: 1, maxLength: 64 }),
        fc.string({ minLength: 1, maxLength: 64 }),
        fc.integer({ min: 1_000_000_000_000, max: 2_000_000_000_000 }),
        fc.integer({ min: -1_000_000, max: 1_000_000 }),
        (current, previous, nowMs, offsetMs) => {
          const now = new Date(nowMs);
          const expiresAt = new Date(nowMs + offsetMs);
          const selected = selectActiveSecrets({
            current,
            previous,
            previousExpiresAt: expiresAt,
            now,
          });

          if (previous !== current && offsetMs > 0) {
            expect(selected).toEqual([current, previous]);
          } else {
            expect(selected).toEqual([current]);
          }
        },
      ),
    );

    // Exact boundary: expiresAt === now excludes previous
    const exactNow = new Date("2026-12-19T12:00:00.000Z");
    expect(
      selectActiveSecrets({
        current: "whsec_new",
        previous: "whsec_old",
        previousExpiresAt: new Date(exactNow.getTime()),
        now: exactNow,
      }),
    ).toEqual(["whsec_new"]);

    // Deduplication when previous === current even if unexpired
    expect(
      selectActiveSecrets({
        current: "whsec_same",
        previous: "whsec_same",
        previousExpiresAt: new Date(exactNow.getTime() + 60_000),
        now: exactNow,
      }),
    ).toEqual(["whsec_same"]);

    // Null previous or null expiry
    expect(
      selectActiveSecrets({
        current: "whsec_new",
        previous: null,
        previousExpiresAt: new Date(exactNow.getTime() + 60_000),
        now: exactNow,
      }),
    ).toEqual(["whsec_new"]);

    expect(
      selectActiveSecrets({
        current: "whsec_new",
        previous: "whsec_old",
        previousExpiresAt: null,
        now: exactNow,
      }),
    ).toEqual(["whsec_new"]);

    expect(() =>
      selectActiveSecrets({
        current: "",
        previous: null,
        previousExpiresAt: null,
        now: exactNow,
      }),
    ).toThrow(RangeError);
  });
});
