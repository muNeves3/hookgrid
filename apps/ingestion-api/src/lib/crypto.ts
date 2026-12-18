import {
  createCipheriv,
  createHash,
  randomBytes,
  timingSafeEqual,
} from "node:crypto";

const AES_KEY_BYTES = 32;
const GCM_IV_BYTES = 12;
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

export function encryptSecret(plaintext: string, keyBuf: Buffer): string {
  if (keyBuf.length !== AES_KEY_BYTES) {
    throw new Error(
      `Encryption key must be exactly ${AES_KEY_BYTES} bytes, received ${keyBuf.length}`,
    );
  }

  const iv = randomBytes(GCM_IV_BYTES);
  const cipher = createCipheriv("aes-256-gcm", keyBuf, iv);
  const ciphertext = Buffer.concat([
    cipher.update(plaintext, "utf8"),
    cipher.final(),
  ]);
  const authTag = cipher.getAuthTag();

  return `v1:${iv.toString("base64")}:${authTag.toString("base64")}:${ciphertext.toString("base64")}`;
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
