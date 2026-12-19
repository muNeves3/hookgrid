import { createCipheriv, createDecipheriv, randomBytes } from "node:crypto";

const ENVELOPE_VERSION = "v1";
const AES_KEY_BYTES = 32;
const GCM_IV_BYTES = 12;
const GCM_TAG_BYTES = 16;
const BASE64_REGEX = /^[A-Za-z0-9+/]*={0,2}$/;

export class SecretDecryptionError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "SecretDecryptionError";
  }
}

function decodeStrictBase64(encoded: string): Buffer {
  if (encoded.length % 4 !== 0 || !BASE64_REGEX.test(encoded)) {
    throw new SecretDecryptionError("Invalid secret envelope encoding");
  }
  return Buffer.from(encoded, "base64");
}

export function encryptSecret(plaintext: string, key: Buffer): string {
  if (key.length !== AES_KEY_BYTES) {
    throw new RangeError(
      `Encryption key must be exactly ${AES_KEY_BYTES} bytes, received ${key.length}`,
    );
  }

  const iv = randomBytes(GCM_IV_BYTES);
  const cipher = createCipheriv("aes-256-gcm", key, iv);
  const ciphertext = Buffer.concat([
    cipher.update(plaintext, "utf8"),
    cipher.final(),
  ]);
  const authTag = cipher.getAuthTag();

  return `${ENVELOPE_VERSION}:${iv.toString("base64")}:${authTag.toString("base64")}:${ciphertext.toString("base64")}`;
}

export function decryptSecret(encrypted: string, key: Buffer): string {
  if (key.length !== AES_KEY_BYTES) {
    throw new SecretDecryptionError("Invalid decryption key length");
  }

  const parts = encrypted.split(":");
  if (parts.length !== 4) {
    throw new SecretDecryptionError("Invalid secret envelope format");
  }

  const [version, ivB64, tagB64, ctB64] = parts;
  if (
    version !== ENVELOPE_VERSION ||
    ivB64 === undefined ||
    tagB64 === undefined ||
    ctB64 === undefined
  ) {
    throw new SecretDecryptionError("Unsupported secret envelope version");
  }

  const iv = decodeStrictBase64(ivB64);
  const authTag = decodeStrictBase64(tagB64);
  const ciphertext = decodeStrictBase64(ctB64);

  if (iv.length !== GCM_IV_BYTES || authTag.length !== GCM_TAG_BYTES) {
    throw new SecretDecryptionError("Invalid secret envelope parameters");
  }

  try {
    const decipher = createDecipheriv("aes-256-gcm", key, iv, {
      authTagLength: GCM_TAG_BYTES,
    });
    decipher.setAuthTag(authTag);
    const plaintext = Buffer.concat([
      decipher.update(ciphertext),
      decipher.final(),
    ]);
    return plaintext.toString("utf8");
  } catch {
    throw new SecretDecryptionError("Secret decryption failed");
  }
}
