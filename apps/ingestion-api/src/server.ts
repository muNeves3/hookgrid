import { createPool } from "@hookgrid/persistence";
import { buildApp } from "./app.js";
import { loadConfig } from "./config.js";

const SHUTDOWN_TIMEOUT_MS = 10_000;

const config = loadConfig();
const pool = createPool({
  connectionString: config.databaseUrl,
  maxConnections: config.dbPoolMax,
});
const app = buildApp({ pool, config });

let shuttingDown = false;

async function shutdown(signal: string): Promise<void> {
  if (shuttingDown) return;
  shuttingDown = true;

  app.log.info({ signal }, "Shutting down ingestion-api gracefully");

  const forceExitTimer = setTimeout(() => {
    app.log.error("Graceful shutdown timed out; forcing exit");
    process.exit(1);
  }, SHUTDOWN_TIMEOUT_MS);
  forceExitTimer.unref();

  try {
    await app.close();
    await pool.end();
    clearTimeout(forceExitTimer);
    process.exit(0);
  } catch (err: unknown) {
    app.log.error({ err }, "Error during graceful shutdown");
    clearTimeout(forceExitTimer);
    process.exit(1);
  }
}

process.on("SIGTERM", () => void shutdown("SIGTERM"));
process.on("SIGINT", () => void shutdown("SIGINT"));

app.listen({ port: config.port, host: config.host }).catch(async (err: unknown) => {
  app.log.error({ err }, "Failed to start ingestion-api");
  try {
    await pool.end();
  } catch {
    // Ignore pool shutdown failure on startup crash.
  }
  process.exit(1);
});
