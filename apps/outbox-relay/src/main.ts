import pino from "pino";
import { computeBackoffMs } from "@hookgrid/domain";
import { createPool } from "@hookgrid/persistence";
import { KafkaOutboxPublisher } from "@hookgrid/messaging";
import { loadConfig } from "./config.js";
import { createOutboxRelay } from "./relay.js";
import { buildHealthServer } from "./health-server.js";

const INITIAL_CONNECT_ATTEMPTS = 3;

const config = loadConfig();

const logger = pino({
  level: config.logLevel,
  base: { service: "outbox-relay" },
  redact: [
    "req.headers.authorization",
    'req.headers["x-api-key"]',
    'req.headers["x-admin-key"]',
    "*.password",
    "*.secret",
    "*.signingSecret",
    "*.apiKey",
    "*.databaseUrl",
  ],
});

const pool = createPool({
  connectionString: config.databaseUrl,
  maxConnections: config.dbPoolMax,
});

const publisher = new KafkaOutboxPublisher({
  brokers: config.kafkaBrokers,
  clientId: config.kafkaClientId,
  requestTimeoutMs: config.kafkaRequestTimeoutMs,
});

const relay = createOutboxRelay({
  pool,
  publisher,
  config,
  logger,
});

const healthServer = buildHealthServer({
  pool,
  publisher,
  relay,
  logLevel: config.logLevel,
});

let shuttingDown = false;
const bootAbortController = new AbortController();

function sleepBoot(ms: number, signal: AbortSignal): Promise<void> {
  if (ms <= 0 || signal.aborted) {
    return Promise.resolve();
  }
  return new Promise((resolve) => {
    const onAbort = (): void => {
      clearTimeout(timer);
      resolve();
    };
    const timer = setTimeout(() => {
      signal.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    signal.addEventListener("abort", onAbort, { once: true });
  });
}

async function connectBrokerWithRetry(): Promise<void> {
  for (let attempt = 1; attempt <= INITIAL_CONNECT_ATTEMPTS; attempt += 1) {
    if (shuttingDown) {
      return;
    }

    try {
      await publisher.connect();
      logger.info(
        { brokers: config.kafkaBrokers, client_id: config.kafkaClientId },
        "Connected to Kafka broker",
      );
      return;
    } catch (err: unknown) {
      logger.warn(
        {
          err,
          attempt_number: attempt,
          max_attempts: INITIAL_CONNECT_ATTEMPTS,
        },
        "Failed initial Kafka broker connection",
      );

      if (attempt < INITIAL_CONNECT_ATTEMPTS && !shuttingDown) {
        const delayMs = computeBackoffMs(
          attempt,
          {
            baseDelayMs: config.outboxRetryBaseMs,
            maxDelayMs: config.outboxRetryMaxMs,
            jitter: "full",
          },
          Math.random(),
        );
        await sleepBoot(delayMs, bootAbortController.signal);
      }
    }
  }

  logger.warn(
    "Continuing startup while Kafka broker is unreachable; relay will retry with backoff and /readyz will report 503 until connected",
  );
}

async function shutdown(signal: string): Promise<void> {
  if (shuttingDown) {
    return;
  }
  shuttingDown = true;
  bootAbortController.abort();

  logger.info({ signal }, "Shutting down outbox-relay gracefully");

  const forceExitTimer = setTimeout(() => {
    logger.error("Graceful shutdown timed out; forcing exit");
    process.exit(1);
  }, config.outboxShutdownTimeoutMs);
  forceExitTimer.unref();

  try {
    await relay.stop();
    await healthServer.close();
    await publisher.disconnect();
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
  await connectBrokerWithRetry();
  if (shuttingDown) {
    return;
  }

  await healthServer.listen({ port: config.port, host: config.host });
  relay.start();

  logger.info(
    {
      host: config.host,
      port: config.port,
      batch_size: config.outboxBatchSize,
      poll_interval_ms: config.outboxPollIntervalMs,
    },
    "Outbox relay started",
  );
}

start().catch(async (err: unknown) => {
  logger.error({ err }, "Failed to start outbox-relay");
  try {
    await relay.stop();
    await healthServer.close();
    await publisher.disconnect();
    await pool.end();
  } catch {
    // Ignore cleanup errors on startup crash.
  }
  process.exit(1);
});
