import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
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
  problemDetailsSchema,
  WEBHOOK_TOPICS,
  webhookOutboxEnvelopeSchema,
} from "../../modules/contracts/src/index.js";
import {
  createEndpoint,
  createPool,
  createTenant,
  ingestEventWithOutbox,
  type Pool,
} from "../../modules/persistence/src/index.js";
import {
  Kafka,
  kafkaLogLevel,
  KafkaOutboxPublisher,
  type MessagePublisher,
} from "../../modules/messaging/src/index.js";
import {
  createOutboxRelay,
  type RelayLogger,
  type RelayRuntimeConfig,
} from "../../apps/outbox-relay/src/relay.js";
import { buildHealthServer } from "../../apps/outbox-relay/src/health-server.js";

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

interface ConsumedKafkaMessage {
  topic: string;
  partition: number;
  offset: string;
  key: string | null;
  value: string;
  headers: Record<string, string>;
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

function createSilentLogger(): RelayLogger {
  return {
    info: vi.fn(),
    warn: vi.fn(),
    error: vi.fn(),
    debug: vi.fn(),
  };
}

function decodeHeaders(
  rawHeaders: Record<string, Buffer | string | (Buffer | string)[] | undefined> | undefined,
): Record<string, string> {
  const result: Record<string, string> = {};
  if (rawHeaders === undefined) {
    return result;
  }
  for (const [key, val] of Object.entries(rawHeaders)) {
    if (typeof val === "string") {
      result[key] = val;
    } else if (Buffer.isBuffer(val)) {
      result[key] = val.toString("utf8");
    }
  }
  return result;
}

describe("Outbox Relay integration (PostgreSQL + Kafka Testcontainers)", () => {
  let pgContainer: StartedPostgreSqlContainer;
  let kafkaContainer: StartedTestContainer;
  let kafkaBroker: string;
  let pool: Pool;
  let publisher: KafkaOutboxPublisher;

  const receivedMessages: ConsumedKafkaMessage[] = [];
  const messageWaiters: Array<() => void> = [];
  let kafkaConsumer: ReturnType<Kafka["consumer"]>;

  function notifyMessageWaiters(): void {
    for (const waiter of messageWaiters.splice(0)) {
      waiter();
    }
  }

  function waitForMessages(
    predicate: (msg: ConsumedKafkaMessage) => boolean,
    expectedCount: number,
    timeoutMs = 15_000,
  ): Promise<ConsumedKafkaMessage[]> {
    const matched = receivedMessages.filter(predicate);
    if (matched.length >= expectedCount) {
      return Promise.resolve(matched);
    }

    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        const current = receivedMessages.filter(predicate);
        reject(
          new Error(
            `Timed out waiting for ${expectedCount} Kafka messages (received ${current.length})`,
          ),
        );
      }, timeoutMs);

      const check = (): void => {
        const current = receivedMessages.filter(predicate);
        if (current.length >= expectedCount) {
          clearTimeout(timer);
          resolve(current);
        } else {
          messageWaiters.push(check);
        }
      };

      messageWaiters.push(check);
    });
  }

  function makeRelayConfig(
    overrides: Partial<RelayRuntimeConfig> = {},
  ): RelayRuntimeConfig {
    return {
      outboxBatchSize: 50,
      outboxPollIntervalMs: 50,
      outboxMaxAttempts: 5,
      outboxRetryBaseMs: 500,
      outboxRetryMaxMs: 5_000,
      dbStatementTimeoutMs: 5_000,
      dbIdleTxTimeoutMs: 15_000,
      ...overrides,
    };
  }

  async function seedTenantAndEndpoints(
    name: string,
    endpointCount: number,
    eventType = "order.created",
  ): Promise<{ tenantId: string; endpointIds: string[] }> {
    const apiKeyHash = createHash("sha256")
      .update(`${name}-${Math.random()}`)
      .digest("hex");
    const tenant = await createTenant(pool, { name, apiKeyHash });
    const endpointIds: string[] = [];

    for (let i = 0; i < endpointCount; i += 1) {
      const endpoint = await createEndpoint(pool, {
        tenantId: tenant.id,
        url: `https://receiver.example.com/webhooks/${name}/${i}`,
        eventTypes: [eventType],
        signingSecretEncrypted: "v1:aXZiYXNlNjQ=:dGFnYmFzZTY0:Y3RiYXNlNjQ=",
        rateLimitRps: 10,
        rateLimitBurst: 20,
        maxConcurrency: 5,
        maxAttempts: 5,
      });
      endpointIds.push(endpoint.id);
    }

    return { tenantId: tenant.id, endpointIds };
  }

  beforeAll(async () => {
    const kafkaExternalPort = await getFreePort();

    const [startedPg, startedKafka] = await Promise.all([
      new PostgreSqlContainer("postgres:16-alpine")
        .withDatabase("hookgrid_relay_test")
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
    ]);

    pgContainer = startedPg;
    kafkaContainer = startedKafka;
    kafkaBroker = `127.0.0.1:${kafkaExternalPort}`;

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
      clientId: "hookgrid-relay-test-producer",
      requestTimeoutMs: 5_000,
    });
    await publisher.connect();

    const kafka = new Kafka({
      clientId: "hookgrid-relay-test-consumer",
      brokers: [kafkaBroker],
      logLevel: kafkaLogLevel.NOTHING,
    });

    kafkaConsumer = kafka.consumer({
      groupId: `hookgrid-relay-test-group-${Date.now()}`,
    });
    await kafkaConsumer.connect();
    await kafkaConsumer.subscribe({
      topic: WEBHOOK_TOPICS.fresh,
      fromBeginning: true,
    });

    const consumerReady = new Promise<void>((resolve) => {
      kafkaConsumer.on(kafkaConsumer.events.GROUP_JOIN, () => resolve());
    });

    await kafkaConsumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        receivedMessages.push({
          topic,
          partition,
          offset: message.offset,
          key: message.key ? message.key.toString("utf8") : null,
          value: message.value ? message.value.toString("utf8") : "",
          headers: decodeHeaders(message.headers),
        });
        notifyMessageWaiters();
      },
    });

    await consumerReady;
  });

  afterAll(async () => {
    if (kafkaConsumer !== undefined) {
      await kafkaConsumer.disconnect();
    }
    if (publisher !== undefined) {
      await publisher.disconnect();
    }
    if (pool !== undefined) {
      await pool.end();
    }
    if (kafkaContainer !== undefined) {
      await kafkaContainer.stop();
    }
    if (pgContainer !== undefined) {
      await pgContainer.stop();
    }
  });

  beforeEach(async () => {
    await pool.query("DELETE FROM outbox");
  });

  it("1. relays pending outbox rows to Kafka, updates deliveries, and propagates W3C traceparent without secrets", async () => {
    const { tenantId, endpointIds } = await seedTenantAndEndpoints(
      "happy-path",
      2,
    );

    const ingested = await ingestEventWithOutbox(pool, {
      tenantId,
      eventType: "order.created",
      payload: { orderId: "ord_1001", total: 4200 },
      payloadHash: "hash-happy-1",
      traceparent: VALID_TRACEPARENT,
    });
    expect(ingested.status).toBe("created");
    if (ingested.status !== "created") return;

    const relay = createOutboxRelay({
      pool,
      publisher,
      config: makeRelayConfig(),
      logger: createSilentLogger(),
      random: () => 0.5,
    });

    const summary = await relay.runOnce();
    expect(summary).toEqual({
      claimed: 2,
      enqueued: 2,
      retried: 0,
      failed: 0,
      hadTransientFailure: false,
    });

    const outboxRows = await pool.query<{
      id: string;
      delivery_id: string;
      status: string;
      published_at: string | null;
      last_error: string | null;
    }>(
      `SELECT id, delivery_id, status, published_at, last_error
       FROM outbox
       WHERE event_id = $1`,
      [ingested.event.id],
    );
    expect(outboxRows.rows).toHaveLength(2);
    for (const row of outboxRows.rows) {
      expect(row.status).toBe("ENQUEUED");
      expect(row.published_at).not.toBeNull();
      expect(row.last_error).toBeNull();
    }

    const deliveryRows = await pool.query<{ id: string; status: string }>(
      `SELECT id, status FROM deliveries WHERE event_id = $1`,
      [ingested.event.id],
    );
    expect(deliveryRows.rows).toHaveLength(2);
    for (const row of deliveryRows.rows) {
      expect(row.status).toBe("ENQUEUED");
    }

    const messages = await waitForMessages(
      (msg) => msg.headers.event_id === ingested.event.id,
      2,
    );
    expect(messages).toHaveLength(2);

    const keys = messages.map((msg) => msg.key).sort();
    expect(keys).toEqual([...endpointIds].sort());

    const outboxIdSet = new Set(outboxRows.rows.map((r) => r.id));
    for (const msg of messages) {
      expect(msg.headers.event_id).toBe(ingested.event.id);
      expect(msg.headers.tenant_id).toBe(tenantId);
      expect(msg.headers.event_type).toBe("order.created");
      expect(msg.headers.traceparent).toBe(VALID_TRACEPARENT);
      expect(msg.headers.outbox_id).toBeDefined();
      expect(outboxIdSet.has(msg.headers.outbox_id ?? "")).toBe(true);
      expect(msg.headers.delivery_id).toBeDefined();

      const envelope = webhookOutboxEnvelopeSchema.parse(JSON.parse(msg.value));
      expect(envelope.eventId).toBe(ingested.event.id);
      expect(envelope.tenantId).toBe(tenantId);
      expect(envelope.endpointId).toBe(msg.key);
      expect(envelope.deliveryId).toBe(msg.headers.delivery_id);
      expect(envelope.data).toEqual({ orderId: "ord_1001", total: 4200 });

      expect(msg.value).not.toContain("signing_secret");
      expect(msg.value).not.toContain("api_key");
      expect(msg.value).not.toContain("whsec_");
      expect(msg.value).not.toContain("hg_live_");
    }
  });

  it("2. supports concurrent multi-replica polling via FOR UPDATE SKIP LOCKED without double claiming", async () => {
    const { tenantId } = await seedTenantAndEndpoints("concurrent-replicas", 1);

    for (let i = 0; i < 20; i += 1) {
      await ingestEventWithOutbox(pool, {
        tenantId,
        eventType: "order.created",
        payload: { seq: i },
        payloadHash: `hash-concurrent-${i}`,
        traceparent: VALID_TRACEPARENT,
      });
    }

    const publisherA = new KafkaOutboxPublisher({
      brokers: [kafkaBroker],
      clientId: "relay-replica-a",
      requestTimeoutMs: 5_000,
    });
    const publisherB = new KafkaOutboxPublisher({
      brokers: [kafkaBroker],
      clientId: "relay-replica-b",
      requestTimeoutMs: 5_000,
    });

    await Promise.all([publisherA.connect(), publisherB.connect()]);

    try {
      const relayA = createOutboxRelay({
        pool,
        publisher: publisherA,
        config: makeRelayConfig({ outboxBatchSize: 10 }),
        logger: createSilentLogger(),
        random: () => 0.5,
      });
      const relayB = createOutboxRelay({
        pool,
        publisher: publisherB,
        config: makeRelayConfig({ outboxBatchSize: 10 }),
        logger: createSilentLogger(),
        random: () => 0.5,
      });

      const [summaryA, summaryB] = await Promise.all([
        relayA.runOnce(),
        relayB.runOnce(),
      ]);

      expect(summaryA.claimed + summaryB.claimed).toBe(20);
      expect(summaryA.enqueued + summaryB.enqueued).toBe(20);
      expect(summaryA.failed + summaryB.failed).toBe(0);
      expect(summaryA.retried + summaryB.retried).toBe(0);

      const pendingCheck = await pool.query<{ status: string }>(
        `SELECT status FROM outbox WHERE tenant_id = $1`,
        [tenantId],
      );
      expect(pendingCheck.rows).toHaveLength(20);
      expect(pendingCheck.rows.every((r) => r.status === "ENQUEUED")).toBe(true);

      const messages = await waitForMessages(
        (msg) => msg.headers.tenant_id === tenantId,
        20,
      );
      expect(messages).toHaveLength(20);

      const distinctOutboxIds = new Set(
        messages.map((msg) => msg.headers.outbox_id),
      );
      expect(distinctOutboxIds.size).toBe(20);
    } finally {
      await Promise.all([publisherA.disconnect(), publisherB.disconnect()]);
    }
  });

  it("3. retains PENDING rows with backoff when broker is unavailable and recovers with zero loss", async () => {
    const { tenantId } = await seedTenantAndEndpoints("broker-recovery", 1);

    const ingested = await ingestEventWithOutbox(pool, {
      tenantId,
      eventType: "order.created",
      payload: { recovery: true },
      payloadHash: "hash-recovery",
      traceparent: VALID_TRACEPARENT,
    });
    expect(ingested.status).toBe("created");
    if (ingested.status !== "created") return;

    const unreachablePort = await getFreePort();
    const unreachablePublisher = new KafkaOutboxPublisher({
      brokers: [`127.0.0.1:${unreachablePort}`],
      clientId: "relay-unreachable-test",
      requestTimeoutMs: 500,
      connectionTimeoutMs: 300,
    });

    const failingRelay = createOutboxRelay({
      pool,
      publisher: unreachablePublisher,
      config: makeRelayConfig({
        outboxRetryBaseMs: 2_000,
        outboxRetryMaxMs: 10_000,
      }),
      logger: createSilentLogger(),
      random: () => 0.5,
    });

    try {
      const failedSummary = await failingRelay.runOnce();
      expect(failedSummary).toEqual({
        claimed: 1,
        enqueued: 0,
        retried: 1,
        failed: 0,
        hadTransientFailure: true,
      });
    } finally {
      await unreachablePublisher.disconnect();
    }

    const afterFailure = await pool.query<{
      id: string;
      status: string;
      attempt_count: number;
      is_in_future: boolean;
      last_error: string | null;
    }>(
      `SELECT
         id,
         status,
         attempt_count,
         (next_attempt_at > now()) AS is_in_future,
         last_error
       FROM outbox
       WHERE event_id = $1`,
      [ingested.event.id],
    );

    const rowAfterFailure = afterFailure.rows[0];
    expect(rowAfterFailure).toBeDefined();
    expect(rowAfterFailure?.status).toBe("PENDING");
    expect(rowAfterFailure?.attempt_count).toBe(1);
    expect(rowAfterFailure?.is_in_future).toBe(true);
    expect(rowAfterFailure?.last_error).toBeTruthy();

    await pool.query(
      `UPDATE outbox
       SET next_attempt_at = now() - interval '1 second'
       WHERE event_id = $1`,
      [ingested.event.id],
    );

    const healthyRelay = createOutboxRelay({
      pool,
      publisher,
      config: makeRelayConfig(),
      logger: createSilentLogger(),
      random: () => 0.5,
    });

    const recoveredSummary = await healthyRelay.runOnce();
    expect(recoveredSummary).toEqual({
      claimed: 1,
      enqueued: 1,
      retried: 0,
      failed: 0,
      hadTransientFailure: false,
    });

    const afterRecovery = await pool.query<{
      status: string;
      last_error: string | null;
      published_at: string | null;
    }>(
      `SELECT status, last_error, published_at
       FROM outbox
       WHERE event_id = $1`,
      [ingested.event.id],
    );
    expect(afterRecovery.rows[0]?.status).toBe("ENQUEUED");
    expect(afterRecovery.rows[0]?.last_error).toBeNull();
    expect(afterRecovery.rows[0]?.published_at).not.toBeNull();

    const messages = await waitForMessages(
      (msg) => msg.headers.event_id === ingested.event.id,
      1,
    );
    expect(messages).toHaveLength(1);
  });

  it("4. handles crash between Kafka publish and DB commit (at-least-once) without regressing deliveries.status", async () => {
    const { tenantId } = await seedTenantAndEndpoints("crash-at-least-once", 4);

    const ingested = await ingestEventWithOutbox(pool, {
      tenantId,
      eventType: "order.created",
      payload: { crashTest: true },
      payloadHash: "hash-crash",
      traceparent: VALID_TRACEPARENT,
    });
    expect(ingested.status).toBe("created");
    if (ingested.status !== "created") return;

    const deliveriesResult = await pool.query<{ id: string }>(
      `SELECT id FROM deliveries WHERE event_id = $1 ORDER BY created_at, id`,
      [ingested.event.id],
    );
    expect(deliveriesResult.rows).toHaveLength(4);

    const pendingDeliveryId = deliveriesResult.rows[0]?.id;
    const succeededDeliveryId = deliveriesResult.rows[1]?.id;
    const deliveringDeliveryId = deliveriesResult.rows[2]?.id;
    const dlqDeliveryId = deliveriesResult.rows[3]?.id;

    expect(pendingDeliveryId).toBeDefined();
    expect(succeededDeliveryId).toBeDefined();
    expect(deliveringDeliveryId).toBeDefined();
    expect(dlqDeliveryId).toBeDefined();

    await pool.query(
      `UPDATE deliveries SET status = 'SUCCEEDED' WHERE id = $1`,
      [succeededDeliveryId],
    );
    await pool.query(
      `UPDATE deliveries SET status = 'DELIVERING' WHERE id = $1`,
      [deliveringDeliveryId],
    );
    await pool.query(`UPDATE deliveries SET status = 'DLQ' WHERE id = $1`, [
      dlqDeliveryId,
    ]);

    const relay = createOutboxRelay({
      pool,
      publisher,
      config: makeRelayConfig(),
      logger: createSilentLogger(),
      random: () => 0.5,
    });

    await pool.query(`
      CREATE OR REPLACE FUNCTION fail_outbox_enqueue_once()
      RETURNS TRIGGER AS $$
      BEGIN
        IF NEW.status = 'ENQUEUED' THEN
          RAISE EXCEPTION 'Simulated crash after Kafka publish before DB commit';
        END IF;
        RETURN NEW;
      END;
      $$ LANGUAGE plpgsql;
    `);
    await pool.query(`
      CREATE TRIGGER trg_fail_outbox_enqueue
      BEFORE UPDATE ON outbox
      FOR EACH ROW
      EXECUTE FUNCTION fail_outbox_enqueue_once();
    `);

    try {
      await expect(relay.runOnce()).rejects.toThrow(
        /Simulated crash after Kafka publish before DB commit/,
      );

      const rolledBackRows = await pool.query<{ status: string }>(
        `SELECT status FROM outbox WHERE event_id = $1`,
        [ingested.event.id],
      );
      expect(rolledBackRows.rows.every((r) => r.status === "PENDING")).toBe(
        true,
      );
    } finally {
      await pool.query(
        "DROP TRIGGER IF EXISTS trg_fail_outbox_enqueue ON outbox",
      );
      await pool.query("DROP FUNCTION IF EXISTS fail_outbox_enqueue_once()");
    }

    const secondSummary = await relay.runOnce();
    expect(secondSummary).toEqual({
      claimed: 4,
      enqueued: 4,
      retried: 0,
      failed: 0,
      hadTransientFailure: false,
    });

    const dupMessages = await waitForMessages(
      (msg) => msg.headers.delivery_id === pendingDeliveryId,
      2,
    );
    expect(dupMessages).toHaveLength(2);
    for (const msg of dupMessages) {
      expect(msg.headers.event_id).toBe(ingested.event.id);
      expect(msg.headers.delivery_id).toBe(pendingDeliveryId);
    }

    const finalDeliveries = await pool.query<{ id: string; status: string }>(
      `SELECT id, status FROM deliveries WHERE event_id = $1`,
      [ingested.event.id],
    );
    const statusById = new Map(
      finalDeliveries.rows.map((row) => [row.id, row.status]),
    );
    expect(statusById.get(pendingDeliveryId ?? "")).toBe("ENQUEUED");
    expect(statusById.get(succeededDeliveryId ?? "")).toBe("SUCCEEDED");
    expect(statusById.get(deliveringDeliveryId ?? "")).toBe("DELIVERING");
    expect(statusById.get(dlqDeliveryId ?? "")).toBe("DLQ");
  });

  it("5. transitions row to FAILED with truncated sanitized last_error upon exhausting maxAttempts", async () => {
    const { tenantId } = await seedTenantAndEndpoints("exhaust-attempts", 1);

    const ingested = await ingestEventWithOutbox(pool, {
      tenantId,
      eventType: "order.created",
      payload: { exhaust: true },
      payloadHash: "hash-exhaust",
      traceparent: VALID_TRACEPARENT,
    });
    expect(ingested.status).toBe("created");
    if (ingested.status !== "created") return;

    const maxAttempts = 4;
    await pool.query(
      `UPDATE outbox SET attempt_count = $1 WHERE event_id = $2`,
      [maxAttempts - 1, ingested.event.id],
    );

    const longNoisyError = `Broker error line 1\n\r\tline 2 ${"x".repeat(700)}`;
    const failingPublisher: MessagePublisher = {
      connect: async () => undefined,
      disconnect: async () => undefined,
      isConnected: () => false,
      publishOutboxBatch: async (records) => ({
        succeededIds: [],
        transientFailures: records.map((r) => ({
          id: r.id,
          error: longNoisyError,
        })),
        permanentFailures: [],
      }),
    };

    const relay = createOutboxRelay({
      pool,
      publisher: failingPublisher,
      config: makeRelayConfig({ outboxMaxAttempts: maxAttempts }),
      logger: createSilentLogger(),
      random: () => 0.5,
    });

    const summary = await relay.runOnce();
    expect(summary).toEqual({
      claimed: 1,
      enqueued: 0,
      retried: 0,
      failed: 1,
      hadTransientFailure: true,
    });

    const rowResult = await pool.query<{
      status: string;
      attempt_count: number;
      last_error: string | null;
    }>(
      `SELECT status, attempt_count, last_error
       FROM outbox
       WHERE event_id = $1`,
      [ingested.event.id],
    );
    const row = rowResult.rows[0];
    expect(row?.status).toBe("FAILED");
    expect(row?.attempt_count).toBe(maxAttempts);
    expect(row?.last_error).toBeTruthy();
    expect((row?.last_error ?? "").length).toBeLessThanOrEqual(500);
    expect(row?.last_error).not.toContain("\n");
    expect(row?.last_error).not.toContain("\r");

    const nextPoll = await relay.runOnce();
    expect(nextPoll.claimed).toBe(0);
  });

  it("6. isolates a permanent failure inside a batch without blocking valid rows", async () => {
    const { tenantId } = await seedTenantAndEndpoints("permanent-isolation", 2);

    const ingested = await ingestEventWithOutbox(pool, {
      tenantId,
      eventType: "order.created",
      payload: { isolated: true },
      payloadHash: "hash-isolated",
      traceparent: VALID_TRACEPARENT,
    });
    expect(ingested.status).toBe("created");
    if (ingested.status !== "created") return;

    const outboxRows = await pool.query<{ id: string }>(
      `SELECT id FROM outbox WHERE event_id = $1 ORDER BY id`,
      [ingested.event.id],
    );
    expect(outboxRows.rows).toHaveLength(2);
    const validOutboxId = outboxRows.rows[0]?.id;
    const poisonedOutboxId = outboxRows.rows[1]?.id;
    expect(validOutboxId).toBeDefined();
    expect(poisonedOutboxId).toBeDefined();

    const mixedPublisher: MessagePublisher = {
      connect: () => publisher.connect(),
      disconnect: () => publisher.disconnect(),
      isConnected: () => publisher.isConnected(),
      publishOutboxBatch: (records) =>
        publisher.publishOutboxBatch(
          records.map((record) =>
            record.id === poisonedOutboxId
              ? { ...record, topic: "webhooks.invalid" }
              : record,
          ),
        ),
    };

    const relay = createOutboxRelay({
      pool,
      publisher: mixedPublisher,
      config: makeRelayConfig(),
      logger: createSilentLogger(),
      random: () => 0.5,
    });

    const summary = await relay.runOnce();
    expect(summary).toEqual({
      claimed: 2,
      enqueued: 1,
      retried: 0,
      failed: 1,
      hadTransientFailure: false,
    });

    const updated = await pool.query<{
      id: string;
      status: string;
      last_error: string | null;
    }>(
      `SELECT id, status, last_error FROM outbox WHERE event_id = $1`,
      [ingested.event.id],
    );
    const byId = new Map(updated.rows.map((r) => [r.id, r]));

    expect(byId.get(validOutboxId ?? "")?.status).toBe("ENQUEUED");
    expect(byId.get(poisonedOutboxId ?? "")?.status).toBe("FAILED");
    expect(byId.get(poisonedOutboxId ?? "")?.last_error).toContain(
      "Invalid outbox topic",
    );

    const messages = await waitForMessages(
      (msg) => msg.headers.outbox_id === validOutboxId,
      1,
    );
    expect(messages).toHaveLength(1);
  });

  it("7. skips rows scheduled in the future (next_attempt_at > now())", async () => {
    const { tenantId } = await seedTenantAndEndpoints("future-row", 1);

    const ingested = await ingestEventWithOutbox(pool, {
      tenantId,
      eventType: "order.created",
      payload: { future: true },
      payloadHash: "hash-future",
      traceparent: VALID_TRACEPARENT,
    });
    expect(ingested.status).toBe("created");
    if (ingested.status !== "created") return;

    await pool.query(
      `UPDATE outbox
       SET next_attempt_at = now() + interval '1 hour'
       WHERE event_id = $1`,
      [ingested.event.id],
    );

    const relay = createOutboxRelay({
      pool,
      publisher,
      config: makeRelayConfig(),
      logger: createSilentLogger(),
      random: () => 0.5,
    });

    const summary = await relay.runOnce();
    expect(summary.claimed).toBe(0);

    const statusResult = await pool.query<{ status: string }>(
      `SELECT status FROM outbox WHERE event_id = $1`,
      [ingested.event.id],
    );
    expect(statusResult.rows[0]?.status).toBe("PENDING");
  });

  it("8. omits malformed traceparent header while still publishing the message and logging warn", async () => {
    const { tenantId } = await seedTenantAndEndpoints("malformed-trace", 1);

    const ingested = await ingestEventWithOutbox(pool, {
      tenantId,
      eventType: "order.created",
      payload: { malformedTrace: true },
      payloadHash: "hash-malformed-trace",
      traceparent: VALID_TRACEPARENT,
    });
    expect(ingested.status).toBe("created");
    if (ingested.status !== "created") return;

    await pool.query(
      `UPDATE outbox
       SET
         traceparent = 'bad-traceparent',
         headers = jsonb_set(headers, '{traceparent}', '"bad-header-traceparent"'::jsonb)
       WHERE event_id = $1`,
      [ingested.event.id],
    );

    const spyLogger = createSilentLogger();
    const relay = createOutboxRelay({
      pool,
      publisher,
      config: makeRelayConfig(),
      logger: spyLogger,
      random: () => 0.5,
    });

    const summary = await relay.runOnce();
    expect(summary.enqueued).toBe(1);
    expect(spyLogger.warn).toHaveBeenCalled();

    const messages = await waitForMessages(
      (msg) => msg.headers.event_id === ingested.event.id,
      1,
    );
    expect(messages).toHaveLength(1);
    expect(messages[0]?.headers.traceparent).toBeUndefined();
    expect(messages[0]?.headers.outbox_id).toBeDefined();
    expect(messages[0]?.headers.event_id).toBe(ingested.event.id);
  });

  it("9. uses idx_outbox_pending_poll in EXPLAIN when enable_seqscan = off", async () => {
    const { tenantId } = await seedTenantAndEndpoints("explain-index", 1);
    await ingestEventWithOutbox(pool, {
      tenantId,
      eventType: "order.created",
      payload: { explain: true },
      payloadHash: "hash-explain",
      traceparent: VALID_TRACEPARENT,
    });

    const client = await pool.connect();
    try {
      await client.query("BEGIN");
      await client.query("SET LOCAL enable_seqscan = off");
      const explainResult = await client.query<{ "QUERY PLAN": string }>(
        `EXPLAIN
         SELECT
           id,
           tenant_id,
           event_id,
           delivery_id,
           topic,
           message_key,
           headers,
           payload,
           traceparent,
           attempt_count,
           created_at
         FROM outbox
         WHERE status = 'PENDING'
           AND next_attempt_at <= now()
         ORDER BY next_attempt_at, created_at
         LIMIT 50
         FOR UPDATE SKIP LOCKED`,
      );
      await client.query("ROLLBACK");

      const plan = explainResult.rows
        .map((row) => row["QUERY PLAN"])
        .join("\n");
      expect(plan).toContain("idx_outbox_pending_poll");
    } finally {
      client.release();
    }
  });

  it("10. exposes /healthz and /readyz RFC 9457 probes and shuts down gracefully without hanging handles", async () => {
    let connectedFlag = true;
    const togglePublisher: MessagePublisher = {
      connect: async () => {
        connectedFlag = true;
      },
      disconnect: async () => {
        connectedFlag = false;
      },
      isConnected: () => connectedFlag,
      publishOutboxBatch: (records) => publisher.publishOutboxBatch(records),
    };

    const relay = createOutboxRelay({
      pool,
      publisher: togglePublisher,
      config: makeRelayConfig({ outboxPollIntervalMs: 5_000 }),
      logger: createSilentLogger(),
      random: () => 0.5,
    });

    const healthServer = buildHealthServer({
      pool,
      publisher: togglePublisher,
      relay,
      logger: false,
    });

    try {
      relay.start();
      expect(relay.getSnapshot().running).toBe(true);

      const healthRes = await healthServer.inject({
        method: "GET",
        url: "/healthz",
      });
      expect(healthRes.statusCode).toBe(200);
      expect(healthRes.json()).toMatchObject({
        status: "ok",
        service: "outbox-relay",
        running: true,
      });

      const readyRes = await healthServer.inject({
        method: "GET",
        url: "/readyz",
      });
      expect(readyRes.statusCode).toBe(200);
      expect(readyRes.json()).toEqual({
        status: "ready",
        service: "outbox-relay",
      });

      connectedFlag = false;
      const brokerDownRes = await healthServer.inject({
        method: "GET",
        url: "/readyz",
      });
      expect(brokerDownRes.statusCode).toBe(503);
      expect(
        String(brokerDownRes.headers["content-type"]).startsWith(
          "application/problem+json",
        ),
      ).toBe(true);
      const brokerProblem = problemDetailsSchema.parse(brokerDownRes.json());
      expect(brokerProblem.code).toBe("BROKER_UNAVAILABLE");

      connectedFlag = true;
      await relay.stop();
      expect(relay.getSnapshot().running).toBe(false);
      expect(relay.isStopping()).toBe(true);

      const stoppingRes = await healthServer.inject({
        method: "GET",
        url: "/readyz",
      });
      expect(stoppingRes.statusCode).toBe(503);
      expect(
        String(stoppingRes.headers["content-type"]).startsWith(
          "application/problem+json",
        ),
      ).toBe(true);
      problemDetailsSchema.parse(stoppingRes.json());
    } finally {
      await relay.stop();
      await healthServer.close();
      await togglePublisher.disconnect();
    }
  });
});
