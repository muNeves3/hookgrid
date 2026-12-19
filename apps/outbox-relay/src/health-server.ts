import Fastify, { type FastifyInstance } from "fastify";
import {
  AppError,
  BrokerUnavailableError,
  DatabaseUnavailableError,
  NotFoundError,
  PROBLEM_CONTENT_TYPE,
  problemTypeUri,
  type ProblemDetails,
} from "@hookgrid/contracts";
import { checkDatabaseHealth, type Pool } from "@hookgrid/persistence";
import type { MessagePublisher } from "@hookgrid/messaging";
import type { OutboxRelay } from "./relay.js";

export interface BuildHealthServerOptions {
  pool: Pool;
  publisher: MessagePublisher;
  relay: OutboxRelay;
  logLevel?: string;
  logger?: boolean;
}

function getRequestInstance(rawUrl: string): string {
  const queryIdx = rawUrl.indexOf("?");
  return queryIdx === -1 ? rawUrl : rawUrl.slice(0, queryIdx);
}

export function buildHealthServer(
  options: BuildHealthServerOptions,
): FastifyInstance {
  const { pool, publisher, relay } = options;

  const loggerOption =
    options.logger === false
      ? false
      : {
          level: options.logLevel ?? "info",
          redact: [
            "req.headers.authorization",
            'req.headers["x-api-key"]',
            'req.headers["x-admin-key"]',
            "*.secret",
            "*.signingSecret",
            "*.apiKey",
          ],
        };

  const app = Fastify({
    logger: loggerOption,
  });

  app.setNotFoundHandler((request, reply) => {
    const instance = getRequestInstance(request.url);
    const problem = new NotFoundError(
      `Route ${request.method} ${instance} was not found`,
    ).toProblemDetails(instance);
    return reply
      .code(problem.status)
      .type(PROBLEM_CONTENT_TYPE)
      .send(problem);
  });

  app.setErrorHandler((err: unknown, request, reply) => {
    const instance = getRequestInstance(request.url);

    if (err instanceof AppError) {
      const problem = err.toProblemDetails(instance);
      return reply
        .code(problem.status)
        .type(PROBLEM_CONTENT_TYPE)
        .send(problem);
    }

    request.log.error({ err }, "Unhandled error in outbox-relay health server");

    const problem: ProblemDetails = {
      type: problemTypeUri("INTERNAL_ERROR"),
      title: "Internal Server Error",
      status: 500,
      detail: "An unexpected internal error occurred",
      instance,
      code: "INTERNAL_ERROR",
    };

    return reply
      .code(problem.status)
      .type(PROBLEM_CONTENT_TYPE)
      .send(problem);
  });

  app.get("/healthz", async () => {
    return {
      status: "ok",
      service: "outbox-relay",
      ...relay.getSnapshot(),
    };
  });

  app.get("/readyz", async () => {
    if (relay.isStopping()) {
      throw new AppError({
        status: 503,
        code: "INTERNAL_ERROR",
        title: "Service Unavailable",
        detail: "Outbox relay is shutting down",
      });
    }

    const dbHealthy = await checkDatabaseHealth(pool);
    if (!dbHealthy) {
      throw new DatabaseUnavailableError();
    }

    if (!publisher.isConnected()) {
      throw new BrokerUnavailableError();
    }

    return {
      status: "ready",
      service: "outbox-relay",
    };
  });

  return app;
}
