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

const envSchema = z.object({
  PORT: z.coerce.number().int().min(1).max(65535).default(3000),
  HOST: z.string().min(1).default("0.0.0.0"),
  LOG_LEVEL: z.enum(LOG_LEVELS).default("info"),
  DATABASE_URL: z.string().min(1, "DATABASE_URL is required"),
  ADMIN_API_KEY: z
    .string()
    .min(16, "ADMIN_API_KEY must be at least 16 characters"),
  SECRET_ENCRYPTION_KEY: z
    .string()
    .regex(
      /^[0-9a-fA-F]{64}$/,
      "SECRET_ENCRYPTION_KEY must be a 64-character hex string (32 bytes)",
    ),
  BODY_LIMIT_BYTES: z.coerce
    .number()
    .int()
    .min(1024)
    .max(10 * 1024 * 1024)
    .default(262_144),
  DB_POOL_MAX: z.coerce.number().int().min(1).max(200).default(10),
});

export interface IngestionApiConfig {
  port: number;
  host: string;
  logLevel: LogLevel;
  databaseUrl: string;
  adminApiKey: string;
  secretEncryptionKey: Buffer;
  bodyLimitBytes: number;
  dbPoolMax: number;
}

export function loadConfig(
  env: Record<string, string | undefined> = process.env,
): IngestionApiConfig {
  const parsed = envSchema.safeParse(env);
  if (!parsed.success) {
    const details = parsed.error.issues
      .map((issue) => `${issue.path.join(".") || "env"}: ${issue.message}`)
      .join("; ");
    throw new Error(`Invalid ingestion-api configuration: ${details}`);
  }

  return {
    port: parsed.data.PORT,
    host: parsed.data.HOST,
    logLevel: parsed.data.LOG_LEVEL,
    databaseUrl: parsed.data.DATABASE_URL,
    adminApiKey: parsed.data.ADMIN_API_KEY,
    secretEncryptionKey: Buffer.from(parsed.data.SECRET_ENCRYPTION_KEY, "hex"),
    bodyLimitBytes: parsed.data.BODY_LIMIT_BYTES,
    dbPoolMax: parsed.data.DB_POOL_MAX,
  };
}
