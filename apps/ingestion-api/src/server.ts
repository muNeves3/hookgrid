import Fastify from "fastify";
import { INITIAL_EVENT_STATUS } from "@hookgrid/domain";

const PORT = Number(process.env.PORT ?? 3000);
const HOST = process.env.HOST ?? "0.0.0.0";

const app = Fastify({
  logger: {
    level: process.env.LOG_LEVEL ?? "info",
    redact: [
      "req.headers.authorization",
      'req.headers["x-api-key"]',
      "*.secret",
    ],
  },
});

app.get("/healthz", async () => {
  return {
    status: "ok",
    service: "ingestion-api",
    initialEventStatus: INITIAL_EVENT_STATUS,
  };
});

let shuttingDown = false;

async function shutdown(signal: string): Promise<void> {
  if (shuttingDown) return;
  shuttingDown = true;
  app.log.info({ signal }, "Shutting down gracefully");
  await app.close();
  process.exit(0);
}

process.on("SIGTERM", () => void shutdown("SIGTERM"));
process.on("SIGINT", () => void shutdown("SIGINT"));

app.listen({ port: PORT, host: HOST }).catch((err: unknown) => {
  app.log.error({ err }, "Failed to start ingestion-api");
  process.exit(1);
});