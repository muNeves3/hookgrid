import pino from "pino";
import { WEBHOOK_TOPICS } from "@hookgrid/contracts";
import { createPool } from "@hookgrid/persistence";
import { KafkaWebhookConsumer } from "@hookgrid/messaging";
import { createSafeWebhookSender } from "@hookgrid/security-egress";
import { loadConfig } from "./config.js";
import { createDeliveryProcessor } from "./delivery-processor.js";
import { buildHealthServer } from "./health-server.js";

const config = loadConfig();

const logger = pino({
  level: config.logLevel,
  base: { service: "delivery-worker" },
  redact: [
    "req.headers.authorization",
    'req.headers["x-api-key"]',
    'req.headers["x-admin-key"]',
    "*.password",
    "*.secret",
    "*.signingSecret",
    "*.previousSecret",
    "*.secretEncryptionKey",
    "*.apiKey",
    "*.databaseUrl",
  ],
});

const pool = createPool({
  connectionString: config.databaseUrl,
  maxConnections: config.dbPoolMax,
});

const consumer = new KafkaWebhookConsumer({
  brokers: config.kafkaBrokers,
  clientId: config.kafkaClientId,
  groupId: config.kafkaGroupId,
  topic: WEBHOOK_TOPICS.fresh,
  fromBeginning: config.kafkaFromBeginning,
  concurrency: config.workerConcurrency,
});

const sender = createSafeWebhookSender({
  policy: {
    allowHttp: config.allowHttpDestinations,
    unsafeAllowPrivateIps: config.unsafeAllowPrivateIps,
    allowedPorts: config.allowedPorts,
  },
  maxResponseBytes: config.maxResponseBytes,
  responseExcerptBytes: config.responseExcerptBytes,
});

const processor = createDeliveryProcessor({
  pool,
  sender,
  encryptionKey: config.secretEncryptionKey,
  config: {
    httpTimeoutMs: config.httpTimeoutMs,
    retryBaseMs: config.retryBaseMs,
    retryMaxMs: config.retryMaxMs,
  },
  logger,
});

let shuttingDown = false;

const healthServer = buildHealthServer({
  pool,
  consumer,
  isStopping: () => shuttingDown,
  logLevel: config.logLevel,
});

async function shutdown(signal: string): Promise<void> {
  if (shuttingDown) {
    return;
  }
  shuttingDown = true;

  logger.info({ signal }, "Shutting down delivery-worker gracefully");

  const forceExitTimer = setTimeout(() => {
    logger.error("Graceful shutdown timed out; forcing exit");
    process.exit(1);
  }, config.shutdownTimeoutMs);
  forceExitTimer.unref();

  try {
    await consumer.disconnect();
    await healthServer.close();
    await pool.end();
    clearTimeout(forceExitTimer);
    process.exit(0);
  } catch (err: unknown) {
    logger.error({ err }, "Error during graceful shutdown");
    clearTimeout(forceExitTimer);
    process.exit(1);
  }
}

process.on("SIGTERM", () => void shutdown("SIGTERM"));
process.on("SIGINT", () => void shutdown("SIGINT"));

async function start(): Promise<void> {
  await healthServer.listen({ port: config.port, host: config.host });
  await consumer.connect();
  await consumer.start((message) => processor.handleMessage(message));

  logger.info(
    {
      host: config.host,
      port: config.port,
      topic: WEBHOOK_TOPICS.fresh,
      group_id: config.kafkaGroupId,
      concurrency: config.workerConcurrency,
      allow_http_destinations: config.allowHttpDestinations,
      unsafe_allow_private_ips: config.unsafeAllowPrivateIps,
    },
    "Delivery worker started",
  );
}

start().catch(async (err: unknown) => {
  logger.error({ err }, "Failed to start delivery-worker");
  shuttingDown = true;
  try {
    await consumer.disconnect();
    await healthServer.close();
    await pool.end();
  } catch {
    // Ignore cleanup errors on startup crash.
  }
  process.exit(1);
});
