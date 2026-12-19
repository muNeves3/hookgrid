import { describe, expect, it } from "vitest";
import { loadConfig } from "../src/config.js";

const VALID_HEX_KEY = "0123456789abcdef".repeat(4);

const BASE_ENV: Record<string, string> = {
  DATABASE_URL: "postgres://hookgrid:pass@localhost:5432/hookgrid",
  KAFKA_BROKERS: "localhost:9094",
  SECRET_ENCRYPTION_KEY: VALID_HEX_KEY,
};

describe("delivery-worker loadConfig", () => {
  it("loads safe defaults when optional variables are omitted", () => {
    const config = loadConfig(BASE_ENV);

    expect(config.nodeEnv).toBe("development");
    expect(config.port).toBe(3002);
    expect(config.host).toBe("0.0.0.0");
    expect(config.kafkaClientId).toBe("hookgrid-delivery-worker");
    expect(config.kafkaGroupId).toBe("hookgrid-delivery-worker");
    expect(config.kafkaFromBeginning).toBe(false);
    expect(config.workerConcurrency).toBe(3);
    expect(config.httpTimeoutMs).toBe(5_000);
    expect(config.maxResponseBytes).toBe(16_384);
    expect(config.responseExcerptBytes).toBe(1_024);
    expect(config.retryBaseMs).toBe(10_000);
    expect(config.retryMaxMs).toBe(3_600_000);
    expect(config.allowHttpDestinations).toBe(false);
    expect(config.unsafeAllowPrivateIps).toBe(false);
    expect(config.allowedPorts).toBeUndefined();
    expect(config.secretEncryptionKey).toBeInstanceOf(Buffer);
    expect(config.secretEncryptionKey.length).toBe(32);
  });

  it("parses boolean flags and ALLOWED_PORTS accurately", () => {
    const config = loadConfig({
      ...BASE_ENV,
      NODE_ENV: "development",
      ALLOW_HTTP_DESTINATIONS: "true",
      UNSAFE_ALLOW_PRIVATE_IPS: "true",
      KAFKA_FROM_BEGINNING: "false",
      ALLOWED_PORTS: "80, 443, 8080, 443",
    });

    expect(config.allowHttpDestinations).toBe(true);
    expect(config.unsafeAllowPrivateIps).toBe(true);
    expect(config.kafkaFromBeginning).toBe(false);
    expect(config.allowedPorts).toEqual([80, 443, 8080]);
  });

  it("refuses boot in production when ALLOW_HTTP_DESTINATIONS or UNSAFE_ALLOW_PRIVATE_IPS is true", () => {
    expect(() =>
      loadConfig({
        ...BASE_ENV,
        NODE_ENV: "production",
        ALLOW_HTTP_DESTINATIONS: "true",
      }),
    ).toThrow(/production/i);

    expect(() =>
      loadConfig({
        ...BASE_ENV,
        NODE_ENV: "production",
        UNSAFE_ALLOW_PRIVATE_IPS: "true",
      }),
    ).toThrow(/production/i);

    expect(() =>
      loadConfig({
        ...BASE_ENV,
        NODE_ENV: "production",
        ALLOW_HTTP_DESTINATIONS: "false",
        UNSAFE_ALLOW_PRIVATE_IPS: "false",
      }),
    ).not.toThrow();
  });

  it("rejects invalid SECRET_ENCRYPTION_KEY and does not leak it in the error message", () => {
    const badSecret = "not-a-valid-hex-secret-material";
    try {
      loadConfig({
        ...BASE_ENV,
        SECRET_ENCRYPTION_KEY: badSecret,
      });
      expect.unreachable("Expected loadConfig to throw");
    } catch (err: unknown) {
      expect(err).toBeInstanceOf(Error);
      expect((err as Error).message).not.toContain(badSecret);
    }
  });
});
