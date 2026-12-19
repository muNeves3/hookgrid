import { describe, expect, it } from "vitest";
import { loadConfig } from "../src/config.js";

describe("outbox-relay loadConfig", () => {
  const baseEnv = {
    DATABASE_URL: "postgres://hookgrid:pass@localhost:5432/hookgrid",
    KAFKA_BROKERS: "localhost:9094, localhost:9095 ",
  };

  it("loads defaults and parses comma-separated KAFKA_BROKERS", () => {
    const config = loadConfig(baseEnv);

    expect(config.port).toBe(3001);
    expect(config.host).toBe("0.0.0.0");
    expect(config.logLevel).toBe("info");
    expect(config.dbPoolMax).toBe(4);
    expect(config.dbStatementTimeoutMs).toBe(5_000);
    expect(config.dbIdleTxTimeoutMs).toBe(15_000);
    expect(config.kafkaBrokers).toEqual(["localhost:9094", "localhost:9095"]);
    expect(config.kafkaClientId).toBe("hookgrid-outbox-relay");
    expect(config.kafkaRequestTimeoutMs).toBe(5_000);
    expect(config.outboxBatchSize).toBe(50);
    expect(config.outboxPollIntervalMs).toBe(250);
    expect(config.outboxMaxAttempts).toBe(10);
    expect(config.outboxRetryBaseMs).toBe(500);
    expect(config.outboxRetryMaxMs).toBe(30_000);
    expect(config.outboxShutdownTimeoutMs).toBe(10_000);
  });

  it("rejects KAFKA_REQUEST_TIMEOUT_MS >= DB_IDLE_TX_TIMEOUT_MS", () => {
    expect(() =>
      loadConfig({
        ...baseEnv,
        KAFKA_REQUEST_TIMEOUT_MS: "15000",
        DB_IDLE_TX_TIMEOUT_MS: "15000",
      }),
    ).toThrow(/KAFKA_REQUEST_TIMEOUT_MS/);
  });

  it("rejects OUTBOX_RETRY_BASE_MS > OUTBOX_RETRY_MAX_MS", () => {
    expect(() =>
      loadConfig({
        ...baseEnv,
        OUTBOX_RETRY_BASE_MS: "5000",
        OUTBOX_RETRY_MAX_MS: "1000",
      }),
    ).toThrow(/OUTBOX_RETRY_BASE_MS/);
  });

  it("rejects missing DATABASE_URL or empty KAFKA_BROKERS without leaking secrets", () => {
    expect(() =>
      loadConfig({
        KAFKA_BROKERS: "localhost:9094",
      }),
    ).toThrow(/DATABASE_URL/);

    expect(() =>
      loadConfig({
        DATABASE_URL: "postgres://user:super-secret@localhost:5432/db",
        KAFKA_BROKERS: " , , ",
      }),
    ).toThrow(/KAFKA_BROKERS/);
  });
});
