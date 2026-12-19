export const SIGNATURE_VERSION = "v1" as const;

export const DEFAULT_TIMESTAMP_TOLERANCE_SECONDS = 300;

const LOWERCASE_SHA256_HEX_REGEX = /^[0-9a-f]{64}$/;

export interface ActiveSecretsInput {
  current: string;
  previous: string | null;
  previousExpiresAt: Date | null;
  now: Date;
}

export function buildSignedPayload(
  timestampSec: number,
  rawBody: string,
): string {
  if (!Number.isInteger(timestampSec) || timestampSec < 0) {
    throw new RangeError(
      "timestampSec must be a non-negative integer representing Unix seconds",
    );
  }
  return `${timestampSec}.${rawBody}`;
}

export function formatSignatureHeader(hexDigests: readonly string[]): string {
  if (hexDigests.length === 0) {
    throw new RangeError("hexDigests must contain at least one digest");
  }

  const parts: string[] = [];
  for (const digest of hexDigests) {
    if (!LOWERCASE_SHA256_HEX_REGEX.test(digest)) {
      throw new RangeError(
        "Each signature digest must be a 64-character lowercase hexadecimal string",
      );
    }
    parts.push(`${SIGNATURE_VERSION}=${digest}`);
  }

  return parts.join(",");
}

export function parseSignatureHeader(header: string): string[] {
  if (header.length === 0) {
    return [];
  }

  const expectedPrefix = `${SIGNATURE_VERSION}=`;
  const digests: string[] = [];

  for (const rawPart of header.split(",")) {
    const part = rawPart.trim();
    if (!part.startsWith(expectedPrefix)) {
      continue;
    }

    const digest = part.slice(expectedPrefix.length);
    if (LOWERCASE_SHA256_HEX_REGEX.test(digest)) {
      digests.push(digest);
    }
  }

  return digests;
}

export function isTimestampWithinTolerance(
  timestampSec: number,
  nowSec: number,
  toleranceSec = DEFAULT_TIMESTAMP_TOLERANCE_SECONDS,
): boolean {
  if (
    !Number.isInteger(timestampSec) ||
    timestampSec < 0 ||
    !Number.isInteger(nowSec) ||
    nowSec < 0 ||
    !Number.isInteger(toleranceSec) ||
    toleranceSec < 0
  ) {
    return false;
  }

  return Math.abs(nowSec - timestampSec) <= toleranceSec;
}

export function selectActiveSecrets(input: ActiveSecretsInput): string[] {
  if (input.current.length === 0) {
    throw new RangeError("current secret must not be empty");
  }

  const secrets: string[] = [input.current];

  if (
    input.previous !== null &&
    input.previous.length > 0 &&
    input.previous !== input.current &&
    input.previousExpiresAt !== null
  ) {
    const expiresMs = input.previousExpiresAt.getTime();
    const nowMs = input.now.getTime();
    if (Number.isFinite(expiresMs) && Number.isFinite(nowMs) && expiresMs > nowMs) {
      secrets.push(input.previous);
    }
  }

  return secrets;
}
