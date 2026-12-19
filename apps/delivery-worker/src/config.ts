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

function booleanEnvSchema(defaultValue: boolean) {
  return z
    .string()
    .optional()
    .transform((raw, ctx) => {
      if (raw === undefined || raw.trim() === "") {
        return defaultValue;
      }
      const normalized = raw.trim().toLowerCase();
      if (normalized === "true" || normalized === "1") {
        return true;
      }
      if (normalized === "false" || normalized === "0") {
        return false;
      }
      ctx.addIssue({
        code: "custom",
        message: "Must be a boolean ('true', 'false', '1', or '0')",
      });
      return z.NEVER;
    });
}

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

const allowedPortsSchema = z
  .string()
  .optional()
  .transform((raw, ctx): number[] | undefined => {
    if (raw === undefined || raw.trim() === "") {
      return undefined;
    }

    const parts = raw
      .split(",")
      .map((entry) => entry.trim())
      .filter((entry) => entry.length > 0);

    if (parts.length === 0) {
      return undefined;
    }

    const ports: number[] = [];
    for (const part of parts) {
      if (!/^\d+$/.test(part)) {
        ctx.addIssue({
          code: "custom",
          message: `Invalid port value in ALLOWED_PORTS: ${part}`,
        });
        return z.NEVER;
      }
      const num = Number(part);
      if (!Number.isInteger(num) || num < 1 || num > 65535) {
        ctx.addIssue({
          code: "custom",
          message: `Port out of range in ALLOWED_PORTS: ${part}`,
        });
        return z.NEVER;
      }
      ports.push(num);
    }

    return Array.from(new Set(ports));
  });

const envSchema = z
  .object({
    NODE_ENV: z.string().trim().min(1).default("development"),
    PORT: z.coerce.number().int().min(1).max(65535).default(3002),
    HOST: z.string().min(1).default("0.0.0.0"),
    LOG_LEVEL: z.enum(LOG_LEVELS).default("info"),
    DATABASE_URL: z.string().min(1, "DATABASE_URL is required"),
    DB_POOL_MAX: z.coerce.number().int().min(1).max(200).default(10),
    KAFKA_BROKERS: kafkaBrokersSchema,
    KAFKA_CLIENT_ID: z.string().min(1).default("hookgrid-delivery-worker"),
    KAFKA_GROUP_ID: z.string().min(1).default("hookgrid-delivery-worker"),
    KAFKA_FROM_BEGINNING: booleanEnvSchema(false),
    SECRET_ENCRYPTION_KEY: z
      .string()
      .regex(
        /^[0-9a-fA-F]{64}$/,
        "SECRET_ENCRYPTION_KEY must be a 64-character hex string (32 bytes)",
      ),
    WORKER_CONCURRENCY: z.coerce.number().int().min(1).max(32).default(3),
    HTTP_TIMEOUT_MS: z.coerce.number().int().min(100).max(30_000).default(5_000),
    MAX_RESPONSE_BYTES: z.coerce
      .number()
      .int()
      .min(1024)
      .max(1_048_576)
      .default(16_384),
    RESPONSE_EXCERPT_BYTES: z.coerce
      .number()
      .int()
      .min(64)
      .max(16_384)
      .default(1_024),
    RETRY_BASE_MS: z.coerce.number().int().min(1).max(300_000).default(10_000),
    RETRY_MAX_MS: z.coerce
      .number()
      .int()
      .min(1)
      .max(86_400_000)
      .default(3_600_000),
    ALLOW_HTTP_DESTINATIONS: booleanEnvSchema(false),
    UNSAFE_ALLOW_PRIVATE_IPS: booleanEnvSchema(false),
    ALLOWED_PORTS: allowedPortsSchema,
    SHUTDOWN_TIMEOUT_MS: z.coerce
      .number()
      .int()
      .min(100)
      .max(120_000)
      .default(10_000),
  })
  .refine((data) => data.RETRY_BASE_MS <= data.RETRY_MAX_MS, {
    path: ["RETRY_BASE_MS"],
    message: "RETRY_BASE_MS must be less than or equal to RETRY_MAX_MS",
  })
  .refine((data) => data.RESPONSE_EXCERPT_BYTES <= data.MAX_RESPONSE_BYTES, {
    path: ["RESPONSE_EXCERPT_BYTES"],
    message:
      "RESPONSE_EXCERPT_BYTES must be less than or equal to MAX_RESPONSE_BYTES",
  })
  .refine(
    (data) =>
      data.NODE_ENV !== "production" ||
      (!data.ALLOW_HTTP_DESTINATIONS && !data.UNSAFE_ALLOW_PRIVATE_IPS),
    {
      path: ["NODE_ENV"],
      message:
        "ALLOW_HTTP_DESTINATIONS and UNSAFE_ALLOW_PRIVATE_IPS must be false when NODE_ENV=production",
    },
  );

export interface DeliveryWorkerConfig {
  nodeEnv: string;
  port: number;
  host: string;
  logLevel: LogLevel;
  databaseUrl: string;
  dbPoolMax: number;
  kafkaBrokers: readonly string[];
  kafkaClientId: string;
  kafkaGroupId: string;
  kafkaFromBeginning: boolean;
  secretEncryptionKey: Buffer;
  workerConcurrency: number;
  httpTimeoutMs: number;
  maxResponseBytes: number;
  responseExcerptBytes: number;
  retryBaseMs: number;
  retryMaxMs: number;
  allowHttpDestinations: boolean;
  unsafeAllowPrivateIps: boolean;
  allowedPorts: readonly number[] | undefined;
  shutdownTimeoutMs: number;
}

export function loadConfig(
  env: Record<string, string | undefined> = process.env,
): DeliveryWorkerConfig {
  const parsed = envSchema.safeParse(env);
  if (!parsed.success) {
    const details = parsed.error.issues
      .map((issue) => `${issue.path.join(".") || "env"}: ${issue.message}`)
      .join("; ");
    throw new Error(`Invalid delivery-worker configuration: ${details}`);
  }

  return {
    nodeEnv: parsed.data.NODE_ENV,
    port: parsed.data.PORT,
    host: parsed.data.HOST,
    logLevel: parsed.data.LOG_LEVEL,
    databaseUrl: parsed.data.DATABASE_URL,
    dbPoolMax: parsed.data.DB_POOL_MAX,
    kafkaBrokers: parsed.data.KAFKA_BROKERS,
    kafkaClientId: parsed.data.KAFKA_CLIENT_ID,
    kafkaGroupId: parsed.data.KAFKA_GROUP_ID,
    kafkaFromBeginning: parsed.data.KAFKA_FROM_BEGINNING,
    secretEncryptionKey: Buffer.from(parsed.data.SECRET_ENCRYPTION_KEY, "hex"),
    workerConcurrency: parsed.data.WORKER_CONCURRENCY,
    httpTimeoutMs: parsed.data.HTTP_TIMEOUT_MS,
    maxResponseBytes: parsed.data.MAX_RESPONSE_BYTES,
    responseExcerptBytes: parsed.data.RESPONSE_EXCERPT_BYTES,
    retryBaseMs: parsed.data.RETRY_BASE_MS,
    retryMaxMs: parsed.data.RETRY_MAX_MS,
    allowHttpDestinations: parsed.data.ALLOW_HTTP_DESTINATIONS,
    unsafeAllowPrivateIps: parsed.data.UNSAFE_ALLOW_PRIVATE_IPS,
    allowedPorts: parsed.data.ALLOWED_PORTS,
    shutdownTimeoutMs: parsed.data.SHUTDOWN_TIMEOUT_MS,
  };
}
