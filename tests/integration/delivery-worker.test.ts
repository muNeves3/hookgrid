import { createHash, createHmac, randomBytes } from "node:crypto";
import { readFile } from "node:fs/promises";
import http, { type IncomingMessage, type ServerResponse } from "node:http";
import net from "node:net";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  afterAll,
  beforeAll,
  beforeEach,
  describe,
  expect,
  it,
  vi,
} from "vitest";
import {
  PostgreSqlContainer,
  type StartedPostgreSqlContainer,
} from "@testcontainers/postgresql";
import {
  GenericContainer,
  Wait,
  type StartedTestContainer,
} from "testcontainers";
import {
  parseSignatureHeader,
} from "../../modules/domain/src/index.js";
import {
  problemDetailsSchema,
  WEBHOOK_HEADERS,
  WEBHOOK_TOPICS,
} from "../../modules/contracts/src/index.js";
import {
  createEndpoint,
  createPool,
  createTenant,
  ingestEventWithOutbox,
  rotateEndpointSecret,
  updateEndpoint,
  type Pool,
} from "../../modules/persistence/src/index.js";
import {
  KafkaOutboxPublisher,
  KafkaWebhookConsumer,
  type ConsumedWebhookMessage,
} from "../../modules/messaging/src/index.js";
import {
  createSafeWebhookSender,
  encryptSecret,
  verifyWebhookSignature,
  type DnsRecord,
} from "../../modules/security-egress/src/index.js";
import {
  createOutboxRelay,
  type RelayLogger,
} from "../../apps/outbox-relay/src/relay.js";
import { buildApp as buildIngestionApp } from "../../apps/ingestion-api/src/app.js";
import { loadConfig as loadWorkerConfig } from "../../apps/delivery-worker/src/config.js";
import {
  createDeliveryProcessor,
  type DeliveryLogger,
} from "../../apps/delivery-worker/src/delivery-processor.js";
import { buildHealthServer } from "../../apps/delivery-worker/src/health-server.js";

const CURRENT_DIR = path.dirname(fileURLToPath(import.meta.url));
const MIGRATIONS_DIR = path.resolve(
  CURRENT_DIR,
  "../../modules/persistence/src/db/migrations",
);

const MIGRATION_FILES = [
  "V001__tenants_endpoints.sql",
  "V002__events_outbox.sql",
  "V003__delivery_attempts_dlq.sql",
] as const;

const VALID_TRACEPARENT =
  "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
const EXPECTED_TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736";

interface RecordedHttpRequest {
  method: string;
  url: string;
  headers: http.IncomingHttpHeaders;
  rawBody: string;
}

interface MockHttpServer {
  port: number;
  baseUrl: string;
  requests: RecordedHttpRequest[];
  setHandler(
    handler: (
      req: IncomingMessage,
      rawBody: string,
      res: ServerResponse,
    ) => void,
  ): void;
  reset(): void;
  close(): Promise<void>;
}

function getFreePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const server = net.createServer();
    server.unref();
    server.on("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const address = server.address();
      if (address === null || typeof address === "string") {
        server.close(() => reject(new Error("Failed to resolve ephemeral port")));
        return;
      }
      const { port } = address;
      server.close((closeErr) => {
        if (closeErr) {
          reject(closeErr);
        } else {
          resolve(port);
        }
      });
    });
  });
}

async function startMockHttpServer(): Promise<MockHttpServer> {
  const requests: RecordedHttpRequest[] = [];
  let customHandler: (
    req: IncomingMessage,
    rawBody: string,
    res: ServerResponse,
  ) => void = (_req, _body, res) => {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ received: true }));
  };

  const server = http.createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on("data", (chunk: Buffer) => {
      chunks.push(chunk);
    });
    req.on("end", () => {
      const rawBody = Buffer.concat(chunks).toString("utf8");
      requests.push({
        method: req.method ?? "",
        url: req.url ?? "",
        headers: req.headers,
        rawBody,
      });
      customHandler(req, rawBody, res);
    });
  });

  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => resolve());
  });

  const addr = server.address();
  if (addr === null || typeof addr === "string") {
    throw new Error("Mock server did not bind to an IPv4 port");
  }

  return {
    port: addr.port,
    baseUrl: `http://127.0.0.1:${addr.port}`,
    requests,
    setHandler(handler) {
      customHandler = handler;
    },
    reset() {
      requests.length = 0;
      customHandler = (_req, _body, res) => {
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ received: true }));
      };
    },
    async close() {
      await new Promise<void>((resolve, reject) => {
        server.close((err) => (err ? reject(err) : resolve()));
      });
    },
  };
}

function createSilentLogger(): DeliveryLogger & RelayLogger {
  return {
    info: vi.fn(),
    warn: vi.fn(),
    error: vi.fn(),
    debug: vi.fn(),
  };
}

async function waitUntil(
  condition: () => Promise<boolean>,
  timeoutMs = 15_000,
  pollIntervalMs = 25,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await condition()) {
      return;
    }
    await new Promise<void>((resolve) => {
      const timer = setTimeout(resolve, pollIntervalMs);
      timer.unref();
    });
  }
  throw new Error(`Condition not met within ${timeoutMs}ms`);
}

function singleHeaderValue(
  headers: http.IncomingHttpHeaders,
  name: string,
): string {
  const value = headers[name.toLowerCase()];
  if (typeof value === "string") {
    return value;
  }
  if (Array.isArray(value) && value[0] !== undefined) {
    return value[0];
  }
  return "";
}

describe("Delivery Worker integration (PostgreSQL + Kafka Testcontainers + HTTP mock)", () => {
  const encryptionKey = randomBytes(32);
  let pgContainer: StartedPostgreSqlContainer;
  let kafkaContainer: StartedTestContainer;
  let kafkaBroker: string;
  let pool: Pool;
  let publisher: KafkaOutboxPublisher;
  let mockA: MockHttpServer;
  let mockB: MockHttpServer;

  beforeAll(async () => {
    const kafkaExternalPort = await getFreePort();

    const [startedPg, startedKafka, startedMockA, startedMockB] =
      await Promise.all([
        new PostgreSqlContainer("postgres:16-alpine")
          .withDatabase("hookgrid_worker_test")
          .withUsername("hookgrid")
          .withPassword("hookgrid_test_pass")
          .start(),
        new GenericContainer("apache/kafka:3.9.0")
          .withExposedPorts({ container: 9094, host: kafkaExternalPort })
          .withEnvironment({
            KAFKA_NODE_ID: "1",
            KAFKA_PROCESS_ROLES: "broker,controller",
            KAFKA_LISTENERS:
              "PLAINTEXT://:9092,CONTROLLER://:9093,EXTERNAL://:9094",
            KAFKA_ADVERTISED_LISTENERS: `PLAINTEXT://localhost:9092,EXTERNAL://127.0.0.1:${kafkaExternalPort}`,
            KAFKA_LISTENER_SECURITY_PROTOCOL_MAP:
              "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,EXTERNAL:PLAINTEXT",
            KAFKA_CONTROLLER_LISTENER_NAMES: "CONTROLLER",
            KAFKA_CONTROLLER_QUORUM_VOTERS: "1@localhost:9093",
            KAFKA_INTER_BROKER_LISTENER_NAME: "PLAINTEXT",
            KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: "1",
            KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: "1",
            KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: "1",
            KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: "0",
            KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false",
          })
          .withWaitStrategy(Wait.forLogMessage(/Kafka Server started/))
          .withStartupTimeout(90_000)
          .start(),
        startMockHttpServer(),
        startMockHttpServer(),
      ]);

    pgContainer = startedPg;
    kafkaContainer = startedKafka;
    kafkaBroker = `127.0.0.1:${kafkaExternalPort}`;
    mockA = startedMockA;
    mockB = startedMockB;

    const createTopicResult = await kafkaContainer.exec([
      "/opt/kafka/bin/kafka-topics.sh",
      "--bootstrap-server",
      "localhost:9092",
      "--create",
      "--if-not-exists",
      "--topic",
      WEBHOOK_TOPICS.fresh,
      "--partitions",
      "6",
      "--replication-factor",
      "1",
    ]);
    if (createTopicResult.exitCode !== 0) {
      throw new Error(
        `Failed to create Kafka topic ${WEBHOOK_TOPICS.fresh}: ${createTopicResult.output}`,
      );
    }

    pool = createPool({
      connectionString: pgContainer.getConnectionUri(),
      maxConnections: 12,
    });

    for (const file of MIGRATION_FILES) {
      const sql = await readFile(path.join(MIGRATIONS_DIR, file), "utf8");
      await pool.query(sql);
    }

    publisher = new KafkaOutboxPublisher({
      brokers: [kafkaBroker],
      clientId: "delivery-worker-test-publisher",
      requestTimeoutMs: 5_000,
    });
    await publisher.connect();
  });

  afterAll(async () => {
    await publisher?.disconnect().catch(() => undefined);
    await pool?.end().catch(() => undefined);
    await mockA?.close().catch(() => undefined);
    await mockB?.close().catch(() => undefined);
    await kafkaContainer?.stop().catch(() => undefined);
    await pgContainer?.stop().catch(() => undefined);
  });

  beforeEach(async () => {
    mockA.reset();
    mockB.reset();
    await pool.query(
      "TRUNCATE TABLE delivery_attempts, dlq_replays, outbox, deliveries, events, endpoints, tenants RESTART IDENTITY CASCADE",
    );
  });

  async function seedDeliveryScenario(options: {
    url: string;
    signingSecret?: string;
    maxAttempts?: number;
    eventType?: string;
    payload?: Record<string, unknown>;
    traceparent?: string;
  }) {
    const signingSecret = options.signingSecret ?? "whsec_initial_secret_001";
    const eventType = options.eventType ?? "order.created";
    const apiKey = `hg_live_${randomBytes(16).toString("hex")}`;
    const apiKeyHash = createHash("sha256").update(apiKey).digest("hex");

    const tenant = await createTenant(pool, {
      name: `tenant-${randomBytes(4).toString("hex")}`,
      apiKeyHash,
    });

    const endpoint = await createEndpoint(pool, {
      tenantId: tenant.id,
      url: options.url,
      eventTypes: [eventType],
      signingSecretEncrypted: encryptSecret(signingSecret, encryptionKey),
      rateLimitRps: 10,
      rateLimitBurst: 20,
      maxConcurrency: 5,
      maxAttempts: options.maxAttempts ?? 5,
    });

    const payload = options.payload ?? { orderId: "ord_123", amount: 4200 };
    const payloadHash = createHash("sha256")
      .update(JSON.stringify(payload))
      .digest("hex");

    const ingested = await ingestEventWithOutbox(pool, {
      tenantId: tenant.id,
      eventType,
      payload,
      payloadHash,
      traceparent: options.traceparent ?? VALID_TRACEPARENT,
    });

    if (ingested.status === "conflict") {
      throw new Error("Unexpected idempotency conflict in test setup");
    }

    const deliveryRow = await pool.query<{ id: string }>(
      "SELECT id FROM deliveries WHERE event_id = $1 AND endpoint_id = $2",
      [ingested.event.id, endpoint.id],
    );
    const deliveryId = deliveryRow.rows[0]?.id;
    if (deliveryId === undefined) {
      throw new Error("Delivery row was not created");
    }

    const outboxRow = await pool.query<{
      id: string;
      payload: Record<string, unknown>;
      headers: Record<string, string>;
      traceparent: string | null;
    }>(
      "SELECT id, payload, headers, traceparent FROM outbox WHERE delivery_id = $1",
      [deliveryId],
    );
    const outbox = outboxRow.rows[0];
    if (outbox === undefined) {
      throw new Error("Outbox row was not created");
    }

    return {
      tenantId: tenant.id,
      apiKey,
      endpointId: endpoint.id,
      signingSecret,
      eventId: ingested.event.id,
      deliveryId,
      outboxId: outbox.id,
      envelope: outbox.payload,
      outboxMessage: {
        topic: WEBHOOK_TOPICS.fresh,
        partition: 0,
        offset: "0",
        key: `${tenant.id}:${endpoint.id}`,
        value: JSON.stringify(outbox.payload),
        headers: {
          delivery_id: deliveryId,
          tenant_id: tenant.id,
          event_id: ingested.event.id,
          event_type: eventType,
          outbox_id: outbox.id,
          ...(outbox.traceparent !== null
            ? { traceparent: outbox.traceparent }
            : {}),
        },
      } satisfies ConsumedWebhookMessage,
    };
  }

  async function markDeliveryEnqueued(deliveryId: string): Promise<void> {
    await pool.query(
      "UPDATE deliveries SET status = 'ENQUEUED', updated_at = now() WHERE id = $1",
      [deliveryId],
    );
  }

  it("1. delivers end-to-end (Outbox -> Relay -> Kafka -> Worker -> Mock HTTP) with valid HMAC & traceparent", async () => {
    const fixedNow = new Date("2026-12-19T12:00:00.000Z");
    const fixedNowSec = Math.floor(fixedNow.getTime() / 1000);

    const seeded = await seedDeliveryScenario({
      url: `${mockA.baseUrl}/webhooks/e2e`,
      signingSecret: "whsec_e2e_signing_secret",
      payload: { orderId: "ord_e2e_1", totalCents: 9900 },
      traceparent: VALID_TRACEPARENT,
    });

    const logger = createSilentLogger();
    const relay = createOutboxRelay({
      pool,
      publisher,
      config: {
        outboxBatchSize: 50,
        outboxPollIntervalMs: 50,
        outboxMaxAttempts: 5,
        outboxRetryBaseMs: 500,
        outboxRetryMaxMs: 5_000,
        dbStatementTimeoutMs: 5_000,
        dbIdleTxTimeoutMs: 15_000,
      },
      logger,
    });

    const sender = createSafeWebhookSender({
      policy: {
        allowHttp: true,
        unsafeAllowPrivateIps: true,
        allowedPorts: [mockA.port],
      },
    });

    const processor = createDeliveryProcessor({
      pool,
      sender,
      encryptionKey,
      config: {
        httpTimeoutMs: 5_000,
        retryBaseMs: 10_000,
        retryMaxMs: 60_000,
      },
      logger,
      clock: () => fixedNow,
    });

    const consumer = new KafkaWebhookConsumer({
      brokers: [kafkaBroker],
      clientId: "delivery-worker-e2e-client",
      groupId: `delivery-worker-e2e-${randomBytes(4).toString("hex")}`,
      topic: WEBHOOK_TOPICS.fresh,
      fromBeginning: true,
      concurrency: 2,
    });

    await consumer.connect();
    await consumer.start((msg) => processor.handleMessage(msg));

    try {
      const relaySummary = await relay.runOnce();
      expect(relaySummary.enqueued).toBe(1);

      await waitUntil(async () => {
        const res = await pool.query<{ status: string }>(
          "SELECT status FROM deliveries WHERE id = $1",
          [seeded.deliveryId],
        );
        return res.rows[0]?.status === "SUCCEEDED";
      });

      expect(mockA.requests).toHaveLength(1);
      const received = mockA.requests[0]!;
      expect(received.method).toBe("POST");
      expect(received.url).toBe("/webhooks/e2e");
      expect(JSON.parse(received.rawBody)).toEqual(seeded.envelope);

      expect(singleHeaderValue(received.headers, WEBHOOK_HEADERS.traceparent)).toBe(
        VALID_TRACEPARENT,
      );
      expect(singleHeaderValue(received.headers, WEBHOOK_HEADERS.eventId)).toBe(
        seeded.eventId,
      );
      expect(singleHeaderValue(received.headers, WEBHOOK_HEADERS.deliveryId)).toBe(
        seeded.deliveryId,
      );

      const timestampHeader = singleHeaderValue(
        received.headers,
        WEBHOOK_HEADERS.timestamp,
      );
      const signatureHeader = singleHeaderValue(
        received.headers,
        WEBHOOK_HEADERS.signature,
      );
      expect(timestampHeader).toBe(String(fixedNowSec));

      // Validate via verifyWebhookSignature
      expect(
        verifyWebhookSignature({
          rawBody: received.rawBody,
          timestampHeader,
          signatureHeader,
          secrets: [seeded.signingSecret],
          nowSec: fixedNowSec,
        }),
      ).toBe(true);

      // Independent verification via node:crypto createHmac
      const independentHex = createHmac("sha256", seeded.signingSecret)
        .update(`${timestampHeader}.${received.rawBody}`, "utf8")
        .digest("hex");
      expect(signatureHeader).toBe(`v1=${independentHex}`);

      const attemptRows = await pool.query<{
        attempt_number: number;
        response_status: number;
        outcome: string;
        trace_id: string | null;
      }>(
        `SELECT attempt_number, response_status, outcome, trace_id
         FROM delivery_attempts
         WHERE delivery_id = $1`,
        [seeded.deliveryId],
      );
      expect(attemptRows.rows).toEqual([
        {
          attempt_number: 1,
          response_status: 200,
          outcome: "SUCCEEDED",
          trace_id: EXPECTED_TRACE_ID,
        },
      ]);
    } finally {
      await consumer.disconnect();
    }
  });

  it("2. supports HMAC secret rotation end-to-end (dual signatures during grace window, single after expiry)", async () => {
    const t0 = new Date("2026-12-19T12:00:00.000Z");
    const expiresAt = new Date(t0.getTime() + 3_600_000);
    let currentClock = t0;

    const oldSecret = "whsec_old_rotation_secret";
    const newSecret = "whsec_new_rotation_secret";

    const seeded1 = await seedDeliveryScenario({
      url: `${mockA.baseUrl}/webhooks/rotation`,
      signingSecret: oldSecret,
    });

    // Also test the HTTP rotation route on ingestion-api
    const ingestionApp = buildIngestionApp({
      pool,
      config: {
        port: 0,
        host: "127.0.0.1",
        logLevel: "silent",
        databaseUrl: pgContainer.getConnectionUri(),
        adminApiKey: "admin-key-at-least-16-chars",
        secretEncryptionKey: encryptionKey,
        bodyLimitBytes: 262_144,
        dbPoolMax: 4,
      },
      logger: false,
    });

    const httpRotateRes = await ingestionApp.inject({
      method: "POST",
      url: `/endpoints/${seeded1.endpointId}/rotate-secret`,
      headers: {
        "x-api-key": seeded1.apiKey,
      },
      payload: { gracePeriodSeconds: 3600 },
    });
    expect(httpRotateRes.statusCode).toBe(200);
    const httpRotateBody = httpRotateRes.json<{
      endpointId: string;
      signingSecret: string;
      previousSecretExpiresAt: string;
      updatedAt: string;
    }>();
    expect(httpRotateBody.endpointId).toBe(seeded1.endpointId);
    expect(httpRotateBody.signingSecret.startsWith("whsec_")).toBe(true);
    await ingestionApp.close();

    // Now set deterministic old/new secrets & exact expiresAt via rotateEndpointSecret
    await pool.query(
      "UPDATE endpoints SET signing_secret_encrypted = $2, previous_secret_encrypted = NULL, previous_secret_expires_at = NULL WHERE id = $1",
      [seeded1.endpointId, encryptSecret(oldSecret, encryptionKey)],
    );
    const rotated = await rotateEndpointSecret(pool, {
      tenantId: seeded1.tenantId,
      endpointId: seeded1.endpointId,
      newSecretEncrypted: encryptSecret(newSecret, encryptionKey),
      previousSecretExpiresAt: expiresAt,
    });
    expect(rotated).not.toBeNull();

    const sender = createSafeWebhookSender({
      policy: {
        allowHttp: true,
        unsafeAllowPrivateIps: true,
        allowedPorts: [mockA.port],
      },
    });
    const processor = createDeliveryProcessor({
      pool,
      sender,
      encryptionKey,
      config: {
        httpTimeoutMs: 5_000,
        retryBaseMs: 10_000,
        retryMaxMs: 60_000,
      },
      logger: createSilentLogger(),
      clock: () => currentClock,
    });

    // Delivery #1 during grace window -> 2 v1 signatures
    await markDeliveryEnqueued(seeded1.deliveryId);
    await processor.handleMessage(seeded1.outboxMessage);

    expect(mockA.requests).toHaveLength(1);
    const reqDuringGrace = mockA.requests[0]!;
    const sigDuringGrace = singleHeaderValue(
      reqDuringGrace.headers,
      WEBHOOK_HEADERS.signature,
    );
    const tsDuringGrace = singleHeaderValue(
      reqDuringGrace.headers,
      WEBHOOK_HEADERS.timestamp,
    );
    expect(parseSignatureHeader(sigDuringGrace)).toHaveLength(2);

    const t0Sec = Math.floor(t0.getTime() / 1000);
    expect(
      verifyWebhookSignature({
        rawBody: reqDuringGrace.rawBody,
        timestampHeader: tsDuringGrace,
        signatureHeader: sigDuringGrace,
        secrets: [oldSecret],
        nowSec: t0Sec,
      }),
    ).toBe(true);
    expect(
      verifyWebhookSignature({
        rawBody: reqDuringGrace.rawBody,
        timestampHeader: tsDuringGrace,
        signatureHeader: sigDuringGrace,
        secrets: [newSecret],
        nowSec: t0Sec,
      }),
    ).toBe(true);

    // Advance clock past previous_secret_expires_at and ingest a second event on the same endpoint
    currentClock = new Date(expiresAt.getTime() + 1_000);
    const afterSec = Math.floor(currentClock.getTime() / 1000);

    const payload2 = { orderId: "ord_after_expiry" };
    const ingested2 = await ingestEventWithOutbox(pool, {
      tenantId: seeded1.tenantId,
      eventType: "order.created",
      payload: payload2,
      payloadHash: createHash("sha256")
        .update(JSON.stringify(payload2))
        .digest("hex"),
      traceparent: VALID_TRACEPARENT,
    });
    if (ingested2.status === "conflict") {
      throw new Error("Unexpected conflict");
    }

    const del2 = await pool.query<{ id: string }>(
      "SELECT id FROM deliveries WHERE event_id = $1 AND endpoint_id = $2",
      [ingested2.event.id, seeded1.endpointId],
    );
    const delivery2Id = del2.rows[0]!.id;
    const outbox2 = await pool.query<{ payload: Record<string, unknown> }>(
      "SELECT payload FROM outbox WHERE delivery_id = $1",
      [delivery2Id],
    );

    await markDeliveryEnqueued(delivery2Id);
    await processor.handleMessage({
      topic: WEBHOOK_TOPICS.fresh,
      partition: 0,
      offset: "1",
      key: `${seeded1.tenantId}:${seeded1.endpointId}`,
      value: JSON.stringify(outbox2.rows[0]!.payload),
      headers: {
        delivery_id: delivery2Id,
        tenant_id: seeded1.tenantId,
        event_id: ingested2.event.id,
        traceparent: VALID_TRACEPARENT,
      },
    });

    expect(mockA.requests).toHaveLength(2);
    const reqAfterExpiry = mockA.requests[1]!;
    const sigAfterExpiry = singleHeaderValue(
      reqAfterExpiry.headers,
      WEBHOOK_HEADERS.signature,
    );
    const tsAfterExpiry = singleHeaderValue(
      reqAfterExpiry.headers,
      WEBHOOK_HEADERS.timestamp,
    );
    expect(parseSignatureHeader(sigAfterExpiry)).toHaveLength(1);

    expect(
      verifyWebhookSignature({
        rawBody: reqAfterExpiry.rawBody,
        timestampHeader: tsAfterExpiry,
        signatureHeader: sigAfterExpiry,
        secrets: [newSecret],
        nowSec: afterSec,
      }),
    ).toBe(true);
    expect(
      verifyWebhookSignature({
        rawBody: reqAfterExpiry.rawBody,
        timestampHeader: tsAfterExpiry,
        signatureHeader: sigAfterExpiry,
        secrets: [oldSecret],
        nowSec: afterSec,
      }),
    ).toBe(false);
  });

  it("3. blocks SSRF destination (127.0.0.1) end-to-end when unsafeAllowPrivateIps is false", async () => {
    const seeded = await seedDeliveryScenario({
      url: `http://127.0.0.1:${mockA.port}/hook`,
    });

    const strictSender = createSafeWebhookSender({
      policy: {
        allowHttp: true,
        unsafeAllowPrivateIps: false,
        allowedPorts: [mockA.port],
      },
    });

    const processor = createDeliveryProcessor({
      pool,
      sender: strictSender,
      encryptionKey,
      config: {
        httpTimeoutMs: 5_000,
        retryBaseMs: 10_000,
        retryMaxMs: 60_000,
      },
      logger: createSilentLogger(),
    });

    await markDeliveryEnqueued(seeded.deliveryId);
    await processor.handleMessage(seeded.outboxMessage);

    expect(mockA.requests).toHaveLength(0);

    const deliveryRes = await pool.query<{
      status: string;
      last_error_code: string | null;
    }>("SELECT status, last_error_code FROM deliveries WHERE id = $1", [
      seeded.deliveryId,
    ]);
    expect(deliveryRes.rows[0]).toEqual({
      status: "DLQ",
      last_error_code: "SSRF_BLOCKED",
    });

    const attemptRes = await pool.query<{ outcome: string }>(
      "SELECT outcome FROM delivery_attempts WHERE delivery_id = $1",
      [seeded.deliveryId],
    );
    expect(attemptRes.rows).toEqual([{ outcome: "SSRF_BLOCKED" }]);
  });

  it("4. prevents DNS rebinding (TOCTOU) with single DNS resolution and blocks mixed DNS responses", async () => {
    let rebindCalls = 0;
    const rebindingDns = vi.fn(async (): Promise<DnsRecord[]> => {
      rebindCalls += 1;
      if (rebindCalls === 1) {
        return [{ address: "93.184.216.34", family: 4 }];
      }
      return [{ address: "127.0.0.1", family: 4 }];
    });

    const sender = createSafeWebhookSender({
      policy: {
        allowHttp: true,
        unsafeAllowPrivateIps: false,
        allowedPorts: [mockA.port],
      },
      dnsResolver: rebindingDns,
    });

    const result = await sender.send({
      url: `http://rebind.example.test:${mockA.port}/hook`,
      headers: { "Content-Type": "application/json" },
      rawBody: "{}",
      timeoutMs: 250,
    });

    expect(rebindingDns).toHaveBeenCalledTimes(1);
    expect(mockA.requests).toHaveLength(0);
    expect(result.kind === "timeout" || result.kind === "network_error").toBe(
      true,
    );

    const mixedDns = vi.fn(async (): Promise<DnsRecord[]> => [
      { address: "93.184.216.34", family: 4 },
      { address: "169.254.169.254", family: 4 },
    ]);

    const mixedSender = createSafeWebhookSender({
      policy: {
        allowHttp: false,
        unsafeAllowPrivateIps: false,
      },
      dnsResolver: mixedDns,
    });

    const mixedResult = await mixedSender.send({
      url: "https://mixed.example.test/hook",
      headers: { "Content-Type": "application/json" },
      rawBody: "{}",
      timeoutMs: 1_000,
    });

    expect(mixedDns).toHaveBeenCalledTimes(1);
    expect(mixedResult.kind).toBe("ssrf_blocked");
  });

  it("5. refuses to follow 302 redirects and moves delivery to DLQ with REDIRECT_NOT_FOLLOWED", async () => {
    mockA.setHandler((_req, _body, res) => {
      res.writeHead(302, {
        Location: `http://127.0.0.1:${mockB.port}/secret`,
      });
      res.end("redirecting");
    });

    const seeded = await seedDeliveryScenario({
      url: `${mockA.baseUrl}/redirect-me`,
    });

    const sender = createSafeWebhookSender({
      policy: {
        allowHttp: true,
        unsafeAllowPrivateIps: true,
        allowedPorts: [mockA.port, mockB.port],
      },
    });

    const processor = createDeliveryProcessor({
      pool,
      sender,
      encryptionKey,
      config: {
        httpTimeoutMs: 5_000,
        retryBaseMs: 10_000,
        retryMaxMs: 60_000,
      },
      logger: createSilentLogger(),
    });

    await markDeliveryEnqueued(seeded.deliveryId);
    await processor.handleMessage(seeded.outboxMessage);

    expect(mockA.requests).toHaveLength(1);
    expect(mockB.requests).toHaveLength(0);

    const deliveryRes = await pool.query<{
      status: string;
      last_http_status: number | null;
      last_error_code: string | null;
    }>(
      "SELECT status, last_http_status, last_error_code FROM deliveries WHERE id = $1",
      [seeded.deliveryId],
    );
    expect(deliveryRes.rows[0]).toEqual({
      status: "DLQ",
      last_http_status: 302,
      last_error_code: "REDIRECT_NOT_FOLLOWED",
    });

    const attemptRes = await pool.query<{ outcome: string }>(
      "SELECT outcome FROM delivery_attempts WHERE delivery_id = $1",
      [seeded.deliveryId],
    );
    expect(attemptRes.rows).toEqual([{ outcome: "PERMANENT_ERROR" }]);
  });

  it("6. consumes idempotently when the same already-SUCCEEDED delivery message is redelivered", async () => {
    const seeded = await seedDeliveryScenario({
      url: `${mockA.baseUrl}/idempotent`,
    });

    const sender = createSafeWebhookSender({
      policy: {
        allowHttp: true,
        unsafeAllowPrivateIps: true,
        allowedPorts: [mockA.port],
      },
    });
    const processor = createDeliveryProcessor({
      pool,
      sender,
      encryptionKey,
      config: {
        httpTimeoutMs: 5_000,
        retryBaseMs: 10_000,
        retryMaxMs: 60_000,
      },
      logger: createSilentLogger(),
    });

    await markDeliveryEnqueued(seeded.deliveryId);
    await processor.handleMessage(seeded.outboxMessage);
    // Redeliver identical Kafka message
    await processor.handleMessage(seeded.outboxMessage);

    expect(mockA.requests).toHaveLength(1);

    const attempts = await pool.query<{ count: string }>(
      "SELECT count(*)::text AS count FROM delivery_attempts WHERE delivery_id = $1",
      [seeded.deliveryId],
    );
    expect(attempts.rows[0]?.count).toBe("1");
  });

  it("7. schedules RETRY_SCHEDULED on transient 500 and moves to DLQ upon exhausting max_attempts", async () => {
    mockA.setHandler((_req, _body, res) => {
      res.writeHead(500, { "Content-Type": "text/plain" });
      res.end("upstream error");
    });

    const fixedNow = new Date("2026-12-19T13:00:00.000Z");
    const seeded = await seedDeliveryScenario({
      url: `${mockA.baseUrl}/always-500`,
      maxAttempts: 2,
    });

    const sender = createSafeWebhookSender({
      policy: {
        allowHttp: true,
        unsafeAllowPrivateIps: true,
        allowedPorts: [mockA.port],
      },
    });
    const processor = createDeliveryProcessor({
      pool,
      sender,
      encryptionKey,
      config: {
        httpTimeoutMs: 5_000,
        retryBaseMs: 10_000,
        retryMaxMs: 60_000,
      },
      logger: createSilentLogger(),
      clock: () => fixedNow,
      random: () => 0.5,
    });

    // Attempt 1 of 2 -> RETRY_SCHEDULED
    await markDeliveryEnqueued(seeded.deliveryId);
    await processor.handleMessage(seeded.outboxMessage);

    const afterAttempt1 = await pool.query<{
      status: string;
      attempt_count: number;
      next_attempt_at: Date | null;
      last_http_status: number | null;
      last_error_code: string | null;
    }>(
      "SELECT status, attempt_count, next_attempt_at, last_http_status, last_error_code FROM deliveries WHERE id = $1",
      [seeded.deliveryId],
    );
    expect(afterAttempt1.rows[0]?.status).toBe("RETRY_SCHEDULED");
    expect(afterAttempt1.rows[0]?.attempt_count).toBe(1);
    expect(afterAttempt1.rows[0]?.last_http_status).toBe(500);
    expect(afterAttempt1.rows[0]?.last_error_code).toBe("HTTP_500");
    expect(afterAttempt1.rows[0]?.next_attempt_at).not.toBeNull();
    expect(afterAttempt1.rows[0]!.next_attempt_at!.getTime()).toBeGreaterThan(
      fixedNow.getTime(),
    );

    // Simulate retry scheduler re-enqueueing -> Attempt 2 of 2 -> DLQ
    await markDeliveryEnqueued(seeded.deliveryId);
    await processor.handleMessage(seeded.outboxMessage);

    const afterAttempt2 = await pool.query<{
      status: string;
      attempt_count: number;
      next_attempt_at: Date | null;
    }>(
      "SELECT status, attempt_count, next_attempt_at FROM deliveries WHERE id = $1",
      [seeded.deliveryId],
    );
    expect(afterAttempt2.rows[0]).toEqual({
      status: "DLQ",
      attempt_count: 2,
      next_attempt_at: null,
    });

    const attempts = await pool.query<{
      attempt_number: number;
      outcome: string;
      response_status: number;
    }>(
      "SELECT attempt_number, outcome, response_status FROM delivery_attempts WHERE delivery_id = $1 ORDER BY attempt_number ASC",
      [seeded.deliveryId],
    );
    expect(attempts.rows).toEqual([
      { attempt_number: 1, outcome: "RETRYABLE_ERROR", response_status: 500 },
      { attempt_number: 2, outcome: "RETRYABLE_ERROR", response_status: 500 },
    ]);
  });

  it("8. moves permanent 400 error and PAUSED endpoint straight to DLQ (PAUSED sends 0 HTTP requests)", async () => {
    mockA.setHandler((_req, _body, res) => {
      res.writeHead(400, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: "bad request" }));
    });

    const sender = createSafeWebhookSender({
      policy: {
        allowHttp: true,
        unsafeAllowPrivateIps: true,
        allowedPorts: [mockA.port],
      },
    });
    const processor = createDeliveryProcessor({
      pool,
      sender,
      encryptionKey,
      config: {
        httpTimeoutMs: 5_000,
        retryBaseMs: 10_000,
        retryMaxMs: 60_000,
      },
      logger: createSilentLogger(),
    });

    // 400 permanent error
    const seeded400 = await seedDeliveryScenario({
      url: `${mockA.baseUrl}/bad-request`,
      maxAttempts: 5,
    });
    await markDeliveryEnqueued(seeded400.deliveryId);
    await processor.handleMessage(seeded400.outboxMessage);

    const res400 = await pool.query<{
      status: string;
      last_http_status: number | null;
      last_error_code: string | null;
    }>(
      "SELECT status, last_http_status, last_error_code FROM deliveries WHERE id = $1",
      [seeded400.deliveryId],
    );
    expect(res400.rows[0]).toEqual({
      status: "DLQ",
      last_http_status: 400,
      last_error_code: "HTTP_400",
    });

    // PAUSED endpoint
    mockA.reset();
    const seededPaused = await seedDeliveryScenario({
      url: `${mockA.baseUrl}/paused`,
      maxAttempts: 5,
    });
    await updateEndpoint(pool, seededPaused.tenantId, seededPaused.endpointId, {
      status: "PAUSED",
    });

    await markDeliveryEnqueued(seededPaused.deliveryId);
    await processor.handleMessage(seededPaused.outboxMessage);

    expect(mockA.requests).toHaveLength(0);

    const resPaused = await pool.query<{
      status: string;
      last_error_code: string | null;
    }>("SELECT status, last_error_code FROM deliveries WHERE id = $1", [
      seededPaused.deliveryId,
    ]);
    expect(resPaused.rows[0]).toEqual({
      status: "DLQ",
      last_error_code: "ENDPOINT_INACTIVE",
    });

    const attemptPaused = await pool.query<{ outcome: string }>(
      "SELECT outcome FROM delivery_attempts WHERE delivery_id = $1",
      [seededPaused.deliveryId],
    );
    expect(attemptPaused.rows).toEqual([{ outcome: "PERMANENT_ERROR" }]);
  });

  it("9. truncates oversized 256 KiB response body safely within RESPONSE_EXCERPT_BYTES", async () => {
    const giantBody = "X".repeat(256 * 1024);
    mockA.setHandler((_req, _body, res) => {
      res.writeHead(200, { "Content-Type": "text/plain" });
      res.end(giantBody);
    });

    const seeded = await seedDeliveryScenario({
      url: `${mockA.baseUrl}/giant-response`,
    });

    const excerptLimit = 512;
    const sender = createSafeWebhookSender({
      policy: {
        allowHttp: true,
        unsafeAllowPrivateIps: true,
        allowedPorts: [mockA.port],
      },
      maxResponseBytes: 4_096,
      responseExcerptBytes: excerptLimit,
    });
    const processor = createDeliveryProcessor({
      pool,
      sender,
      encryptionKey,
      config: {
        httpTimeoutMs: 5_000,
        retryBaseMs: 10_000,
        retryMaxMs: 60_000,
      },
      logger: createSilentLogger(),
    });

    await markDeliveryEnqueued(seeded.deliveryId);
    await processor.handleMessage(seeded.outboxMessage);

    const deliveryRes = await pool.query<{ status: string }>(
      "SELECT status FROM deliveries WHERE id = $1",
      [seeded.deliveryId],
    );
    expect(deliveryRes.rows[0]?.status).toBe("SUCCEEDED");

    const attemptRes = await pool.query<{ response_body_excerpt: string | null }>(
      "SELECT response_body_excerpt FROM delivery_attempts WHERE delivery_id = $1",
      [seeded.deliveryId],
    );
    const excerpt = attemptRes.rows[0]?.response_body_excerpt ?? "";
    expect(Buffer.byteLength(excerpt, "utf8")).toBeLessThanOrEqual(excerptLimit);
    expect(excerpt.length).toBeGreaterThan(0);
  });

  it("10. refuses insecure boot configuration in production", () => {
    const validHexKey = encryptionKey.toString("hex");
    expect(() =>
      loadWorkerConfig({
        NODE_ENV: "production",
        DATABASE_URL: pgContainer.getConnectionUri(),
        KAFKA_BROKERS: kafkaBroker,
        SECRET_ENCRYPTION_KEY: validHexKey,
        UNSAFE_ALLOW_PRIVATE_IPS: "true",
      }),
    ).toThrow(/production/i);

    expect(() =>
      loadWorkerConfig({
        NODE_ENV: "production",
        DATABASE_URL: pgContainer.getConnectionUri(),
        KAFKA_BROKERS: kafkaBroker,
        SECRET_ENCRYPTION_KEY: validHexKey,
        ALLOW_HTTP_DESTINATIONS: "true",
      }),
    ).toThrow(/production/i);
  });

  it("11. reports /healthz & /readyz accurately and shuts down consumer + health server gracefully", async () => {
    let stopping = false;
    const consumer = new KafkaWebhookConsumer({
      brokers: [kafkaBroker],
      clientId: "delivery-worker-shutdown-test",
      groupId: `delivery-worker-shutdown-${randomBytes(4).toString("hex")}`,
      topic: WEBHOOK_TOPICS.fresh,
      fromBeginning: false,
      concurrency: 1,
    });

    const healthServer = buildHealthServer({
      pool,
      consumer,
      isStopping: () => stopping,
      logger: false,
    });

    // Before connect: /readyz returns 503 Problem Details
    const notReadyRes = await healthServer.inject({
      method: "GET",
      url: "/readyz",
    });
    expect(notReadyRes.statusCode).toBe(503);
    expect(problemDetailsSchema.parse(notReadyRes.json()).code).toBe(
      "BROKER_UNAVAILABLE",
    );

    await consumer.connect();
    await consumer.start(async () => undefined);

    const healthRes = await healthServer.inject({
      method: "GET",
      url: "/healthz",
    });
    expect(healthRes.statusCode).toBe(200);
    expect(healthRes.json()).toEqual({
      status: "ok",
      service: "delivery-worker",
      stopping: false,
    });

    const readyRes = await healthServer.inject({
      method: "GET",
      url: "/readyz",
    });
    expect(readyRes.statusCode).toBe(200);
    expect(readyRes.json()).toEqual({
      status: "ready",
      service: "delivery-worker",
    });

    // During shutdown: /readyz returns 503 and consumer disconnects cleanly
    stopping = true;
    const stoppingRes = await healthServer.inject({
      method: "GET",
      url: "/readyz",
    });
    expect(stoppingRes.statusCode).toBe(503);

    await consumer.disconnect();
    expect(consumer.isConnected()).toBe(false);
    await healthServer.close();
  });
});
