import { createHmac, timingSafeEqual } from "node:crypto";
import {
  buildSignedPayload,
  DEFAULT_TIMESTAMP_TOLERANCE_SECONDS,
  formatSignatureHeader,
  isTimestampWithinTolerance,
  parseSignatureHeader,
} from "@hookgrid/domain";

const UNSIGNED_INTEGER_REGEX = /^\d+$/;

export interface SignWebhookPayloadInput {
  rawBody: string;
  timestampSec: number;
  secrets: readonly string[];
}

export interface SignedWebhookPayload {
  timestampHeader: string;
  signatureHeader: string;
  signedPayload: string;
}

export interface VerifyWebhookSignatureInput {
  rawBody: string;
  timestampHeader: string;
  signatureHeader: string;
  secrets: readonly string[];
  nowSec: number;
  toleranceSec?: number;
}

export function signWebhookPayload(
  input: SignWebhookPayloadInput,
): SignedWebhookPayload {
  if (input.secrets.length === 0) {
    throw new RangeError("At least one signing secret is required");
  }

  const signedPayload = buildSignedPayload(input.timestampSec, input.rawBody);
  const digests: string[] = [];

  for (const secret of input.secrets) {
    if (secret.length === 0) {
      throw new RangeError("Signing secret must not be empty");
    }
    const digest = createHmac("sha256", secret)
      .update(signedPayload, "utf8")
      .digest("hex");
    digests.push(digest);
  }

  return {
    timestampHeader: String(input.timestampSec),
    signatureHeader: formatSignatureHeader(digests),
    signedPayload,
  };
}

export function verifyWebhookSignature(
  input: VerifyWebhookSignatureInput,
): boolean {
  if (!UNSIGNED_INTEGER_REGEX.test(input.timestampHeader)) {
    return false;
  }

  const timestampSec = Number(input.timestampHeader);
  if (!Number.isSafeInteger(timestampSec)) {
    return false;
  }

  const toleranceSec = input.toleranceSec ?? DEFAULT_TIMESTAMP_TOLERANCE_SECONDS;
  if (!isTimestampWithinTolerance(timestampSec, input.nowSec, toleranceSec)) {
    return false;
  }

  const candidateDigests = parseSignatureHeader(input.signatureHeader);
  if (candidateDigests.length === 0 || input.secrets.length === 0) {
    return false;
  }

  const signedPayload = buildSignedPayload(timestampSec, input.rawBody);
  const candidateBuffers = candidateDigests.map((hex) =>
    Buffer.from(hex, "hex"),
  );

  let matched = false;
  for (const secret of input.secrets) {
    if (secret.length === 0) {
      continue;
    }
    const expected = createHmac("sha256", secret)
      .update(signedPayload, "utf8")
      .digest();

    for (const candidate of candidateBuffers) {
      if (
        candidate.length === expected.length &&
        timingSafeEqual(expected, candidate)
      ) {
        matched = true;
      }
    }
  }

  return matched;
}
