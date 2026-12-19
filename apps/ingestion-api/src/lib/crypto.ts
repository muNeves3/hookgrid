import { createHash, randomBytes, timingSafeEqual } from "node:crypto";
export { encryptSecret } from "@hookgrid/security-egress";

const ALL_ZERO_TRACE_ID = "00000000000000000000000000000000";
const ALL_ZERO_SPAN_ID = "0000000000000000";

export function generateApiKey(): string {
  return `hg_live_${randomBytes(32).toString("base64url")}`;
}

export function generateSigningSecret(): string {
  return `whsec_${randomBytes(32).toString("base64url")}`;
}

export function sha256Hex(value: string): string {
  return createHash("sha256").update(value, "utf8").digest("hex");
}

export function timingSafeEquals(a: string, b: string): boolean {
  const digestA = createHash("sha256").update(a, "utf8").digest();
  const digestB = createHash("sha256").update(b, "utf8").digest();
  return timingSafeEqual(digestA, digestB);
}

export function generateTraceIdHex(): string {
  let hex = randomBytes(16).toString("hex");
  while (hex === ALL_ZERO_TRACE_ID) {
    hex = randomBytes(16).toString("hex");
  }
  return hex;
}

export function generateSpanIdHex(): string {
  let hex = randomBytes(8).toString("hex");
  while (hex === ALL_ZERO_SPAN_ID) {
    hex = randomBytes(8).toString("hex");
  }
  return hex;
}
