import { z } from "zod";

const LOG_LEVELS = [
  "fatal",
  "error",
  "warn",
  "info",
  "debug",
  "trace",
  "silent",
] as const;

export type LogLevel = (typeof LOG_LEVELS)[number];

const kafkaBrokersSchema = z
  .string()
  .min(1, "KAFKA_BROKERS is required")
  .transform((raw) =>
    raw
      .split(",")
      .map((entry) => entry.trim())
      .filter((entry) => entry.length > 0),
  )
  .refine((brokers) => brokers.length > 0, {
    message: "KAFKA_BROKERS must contain at least one broker address",
  });

const envSchema = z
  .object({
    PORT: z.coerce.number().int().min(1).max(65535).default(3001),
    HOST: z.string().min(1).default("0.0.0.0"),
    LOG_LEVEL: z.enum(LOG_LEVELS).default("info"),
    DATABASE_URL: z.string().min(1, "DATABASE_URL is required"),
    DB_POOL_MAX: z.coerce.number().int().min(1).max(100).default(4),
    DB_STATEMENT_TIMEOUT_MS: z.coerce
      .number()
      .int()
      .min(100)
      .max(300_000)
      .default(5_000),
    DB_IDLE_TX_TIMEOUT_MS: z.coerce
      .number()
      .int()
      .min(500)
      .max(300_000)
      .default(15_000),
    KAFKA_BROKERS: kafkaBrokersSchema,
    KAFKA_CLIENT_ID: z.string().min(1).default("hookgrid-outbox-relay"),
    KAFKA_REQUEST_TIMEOUT_MS: z.coerce
      .number()
      .int()
      .min(100)
      .max(120_000)
      .default(5_000),
    OUTBOX_BATCH_SIZE: z.coerce.number().int().min(1).max(500).default(50),
    OUTBOX_POLL_INTERVAL_MS: z.coerce
      .number()
      .int()
      .min(10)
      .max(60_000)
      .default(250),
    OUTBOX_MAX_ATTEMPTS: z.coerce.number().int().min(1).max(100).default(10),
    OUTBOX_RETRY_BASE_MS: z.coerce
      .number()
      .int()
      .min(1)
      .max(300_000)
      .default(500),
    OUTBOX_RETRY_MAX_MS: z.coerce
      .number()
      .int()
      .min(1)
      .max(3_600_000)
      .default(30_000),
    OUTBOX_SHUTDOWN_TIMEOUT_MS: z.coerce
      .number()
      .int()
      .min(100)
      .max(120_000)
      .default(10_000),
  })
  .refine(
    (data) => data.KAFKA_REQUEST_TIMEOUT_MS < data.DB_IDLE_TX_TIMEOUT_MS,
    {
      path: ["KAFKA_REQUEST_TIMEOUT_MS"],
      message:
        "KAFKA_REQUEST_TIMEOUT_MS must be strictly less than DB_IDLE_TX_TIMEOUT_MS",
    },
  )
  .refine((data) => data.OUTBOX_RETRY_BASE_MS <= data.OUTBOX_RETRY_MAX_MS, {
    path: ["OUTBOX_RETRY_BASE_MS"],
    message:
      "OUTBOX_RETRY_BASE_MS must be less than or equal to OUTBOX_RETRY_MAX_MS",
  });

export interface OutboxRelayConfig {
  port: number;
  host: string;
  logLevel: LogLevel;
  databaseUrl: string;
  dbPoolMax: number;
  dbStatementTimeoutMs: number;
  dbIdleTxTimeoutMs: number;
  kafkaBrokers: readonly string[];
  kafkaClientId: string;
  kafkaRequestTimeoutMs: number;
  outboxBatchSize: number;
  outboxPollIntervalMs: number;
  outboxMaxAttempts: number;
  outboxRetryBaseMs: number;
  outboxRetryMaxMs: number;
  outboxShutdownTimeoutMs: number;
}

export function loadConfig(
  env: Record<string, string | undefined> = process.env,
): OutboxRelayConfig {
  const parsed = envSchema.safeParse(env);
  if (!parsed.success) {
    const details = parsed.error.issues
      .map((issue) => `${issue.path.join(".") || "env"}: ${issue.message}`)
      .join("; ");
    throw new Error(`Invalid outbox-relay configuration: ${details}`);
  }

  return {
    port: parsed.data.PORT,
    host: parsed.data.HOST,
    logLevel: parsed.data.LOG_LEVEL,
    databaseUrl: parsed.data.DATABASE_URL,
    dbPoolMax: parsed.data.DB_POOL_MAX,
    dbStatementTimeoutMs: parsed.data.DB_STATEMENT_TIMEOUT_MS,
    dbIdleTxTimeoutMs: parsed.data.DB_IDLE_TX_TIMEOUT_MS,
    kafkaBrokers: parsed.data.KAFKA_BROKERS,
    kafkaClientId: parsed.data.KAFKA_CLIENT_ID,
    kafkaRequestTimeoutMs: parsed.data.KAFKA_REQUEST_TIMEOUT_MS,
    outboxBatchSize: parsed.data.OUTBOX_BATCH_SIZE,
    outboxPollIntervalMs: parsed.data.OUTBOX_POLL_INTERVAL_MS,
    outboxMaxAttempts: parsed.data.OUTBOX_MAX_ATTEMPTS,
    outboxRetryBaseMs: parsed.data.OUTBOX_RETRY_BASE_MS,
    outboxRetryMaxMs: parsed.data.OUTBOX_RETRY_MAX_MS,
    outboxShutdownTimeoutMs: parsed.data.OUTBOX_SHUTDOWN_TIMEOUT_MS,
  };
}
