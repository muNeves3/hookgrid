import { createHmac } from "node:crypto";
import { describe, expect, it } from "vitest";
import { selectActiveSecrets } from "@hookgrid/domain";
import { signWebhookPayload, verifyWebhookSignature } from "../src/index.js";

describe("webhook HMAC signing & verification", () => {
  const rawBody = JSON.stringify({ eventId: "evt_1", data: { ok: true } });
  const nowSec = 1_750_000_000;

  it("signs and verifies payload matching independent HMAC-SHA256 calculation", () => {
    const secret = "whsec_primary_key_123";
    const signed = signWebhookPayload({
      rawBody,
      timestampSec: nowSec,
      secrets: [secret],
    });

    const expectedHex = createHmac("sha256", secret)
      .update(`${nowSec}.${rawBody}`, "utf8")
      .digest("hex");

    expect(signed.timestampHeader).toBe(String(nowSec));
    expect(signed.signatureHeader).toBe(`v1=${expectedHex}`);

    expect(
      verifyWebhookSignature({
        rawBody,
        timestampHeader: signed.timestampHeader,
        signatureHeader: signed.signatureHeader,
        secrets: [secret],
        nowSec,
      }),
    ).toBe(true);
  });

  it("supports key rotation during grace window and rejects expired previous key", () => {
    const currentSecret = "whsec_new_secret";
    const previousSecret = "whsec_old_secret";
    const now = new Date(nowSec * 1000);
    const futureExpiry = new Date((nowSec + 3600) * 1000);

    const activeDuringGrace = selectActiveSecrets({
      current: currentSecret,
      previous: previousSecret,
      previousExpiresAt: futureExpiry,
      now,
    });
    expect(activeDuringGrace).toEqual([currentSecret, previousSecret]);

    const signedDuringGrace = signWebhookPayload({
      rawBody,
      timestampSec: nowSec,
      secrets: activeDuringGrace,
    });
    expect(signedDuringGrace.signatureHeader.split(",")).toHaveLength(2);

    // Passes with only previous secret OR only new secret
    expect(
      verifyWebhookSignature({
        rawBody,
        timestampHeader: signedDuringGrace.timestampHeader,
        signatureHeader: signedDuringGrace.signatureHeader,
        secrets: [previousSecret],
        nowSec,
      }),
    ).toBe(true);

    expect(
      verifyWebhookSignature({
        rawBody,
        timestampHeader: signedDuringGrace.timestampHeader,
        signatureHeader: signedDuringGrace.signatureHeader,
        secrets: [currentSecret],
        nowSec,
      }),
    ).toBe(true);

    // After grace window expires
    const afterExpiry = new Date((nowSec + 3601) * 1000);
    const activeAfterGrace = selectActiveSecrets({
      current: currentSecret,
      previous: previousSecret,
      previousExpiresAt: futureExpiry,
      now: afterExpiry,
    });
    expect(activeAfterGrace).toEqual([currentSecret]);

    const signedAfterGrace = signWebhookPayload({
      rawBody,
      timestampSec: nowSec + 3601,
      secrets: activeAfterGrace,
    });

    expect(
      verifyWebhookSignature({
        rawBody,
        timestampHeader: signedAfterGrace.timestampHeader,
        signatureHeader: signedAfterGrace.signatureHeader,
        secrets: [currentSecret],
        nowSec: nowSec + 3601,
      }),
    ).toBe(true);

    expect(
      verifyWebhookSignature({
        rawBody,
        timestampHeader: signedAfterGrace.timestampHeader,
        signatureHeader: signedAfterGrace.signatureHeader,
        secrets: [previousSecret],
        nowSec: nowSec + 3601,
      }),
    ).toBe(false);
  });

  it("rejects tampered body, tampered or expired timestamp, and malformed signatures", () => {
    const secret = "whsec_primary_key_123";
    const signed = signWebhookPayload({
      rawBody,
      timestampSec: nowSec,
      secrets: [secret],
    });

    // Tampered body
    expect(
      verifyWebhookSignature({
        rawBody: `${rawBody} `,
        timestampHeader: signed.timestampHeader,
        signatureHeader: signed.signatureHeader,
        secrets: [secret],
        nowSec,
      }),
    ).toBe(false);

    // Tampered timestamp (within window, mismatch with signature)
    expect(
      verifyWebhookSignature({
        rawBody,
        timestampHeader: String(nowSec + 1),
        signatureHeader: signed.signatureHeader,
        secrets: [secret],
        nowSec,
      }),
    ).toBe(false);

    // Replayed timestamp outside tolerance (> 300s)
    expect(
      verifyWebhookSignature({
        rawBody,
        timestampHeader: signed.timestampHeader,
        signatureHeader: signed.signatureHeader,
        secrets: [secret],
        nowSec: nowSec + 301,
      }),
    ).toBe(false);

    // Malformed timestamp / signature headers
    expect(
      verifyWebhookSignature({
        rawBody,
        timestampHeader: "not-a-timestamp",
        signatureHeader: signed.signatureHeader,
        secrets: [secret],
        nowSec,
      }),
    ).toBe(false);

    expect(
      verifyWebhookSignature({
        rawBody,
        timestampHeader: signed.timestampHeader,
        signatureHeader: "v1=deadbeef",
        secrets: [secret],
        nowSec,
      }),
    ).toBe(false);
  });
});
