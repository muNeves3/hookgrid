import { randomBytes } from "node:crypto";
import { describe, expect, it } from "vitest";
import * as fc from "fast-check";
import {
  decryptSecret,
  encryptSecret,
  SecretDecryptionError,
} from "../src/index.js";

describe("secret-box (AES-256-GCM)", () => {
  const validKey = randomBytes(32);

  it("round-trips arbitrary UTF-8 secrets and uses a fresh random IV each time", () => {
    fc.assert(
      fc.property(fc.string({ maxLength: 256 }), (plaintext) => {
        const enc1 = encryptSecret(plaintext, validKey);
        const enc2 = encryptSecret(plaintext, validKey);

        expect(enc1).toMatch(/^v1:[A-Za-z0-9+/=]+:[A-Za-z0-9+/=]+:[A-Za-z0-9+/=]*$/);
        expect(enc1).not.toBe(enc2);
        expect(decryptSecret(enc1, validKey)).toBe(plaintext);
        expect(decryptSecret(enc2, validKey)).toBe(plaintext);
      }),
    );
  });

  it("rejects wrong key lengths without leaking key material", () => {
    expect(() => encryptSecret("whsec_test", Buffer.alloc(16))).toThrow(
      RangeError,
    );
    const encrypted = encryptSecret("whsec_test", validKey);
    expect(() => decryptSecret(encrypted, Buffer.alloc(16))).toThrow(
      SecretDecryptionError,
    );
  });

  it("rejects wrong key, tampered ciphertext, truncated tag, and unknown versions", () => {
    const secret = "whsec_super_secret_value_12345";
    const encrypted = encryptSecret(secret, validKey);
    const otherKey = randomBytes(32);

    // Wrong key
    expect(() => decryptSecret(encrypted, otherKey)).toThrow(
      SecretDecryptionError,
    );

    const [version, ivB64, tagB64, ctB64] = encrypted.split(":");
    expect(version).toBe("v1");

    // Tampered ciphertext
    const ctBuf = Buffer.from(ctB64 ?? "", "base64");
    ctBuf[0] = (ctBuf[0] ?? 0) ^ 0xff;
    const tampered = `${version}:${ivB64}:${tagB64}:${ctBuf.toString("base64")}`;
    try {
      decryptSecret(tampered, validKey);
      expect.unreachable("Expected SecretDecryptionError");
    } catch (err: unknown) {
      expect(err).toBeInstanceOf(SecretDecryptionError);
      expect((err as Error).message).not.toContain(secret);
      expect((err as Error).message).not.toContain(ctB64 ?? "");
    }

    // Truncated auth tag
    const shortTag = Buffer.from(tagB64 ?? "", "base64")
      .subarray(0, 8)
      .toString("base64");
    expect(() =>
      decryptSecret(`${version}:${ivB64}:${shortTag}:${ctB64}`, validKey),
    ).toThrow(SecretDecryptionError);

    // Invalid version
    expect(() =>
      decryptSecret(`v2:${ivB64}:${tagB64}:${ctB64}`, validKey),
    ).toThrow(SecretDecryptionError);

    // Malformed envelope
    expect(() => decryptSecret("not-an-envelope", validKey)).toThrow(
      SecretDecryptionError,
    );
  });
});
