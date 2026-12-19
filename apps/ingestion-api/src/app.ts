import Fastify, {
  type FastifyInstance,
  type FastifyRequest,
} from "fastify";
import { canonicalizeJson, INITIAL_EVENT_STATUS } from "@hookgrid/domain";
import {
  createEndpointSchema,
  createTenantSchema,
  DatabaseUnavailableError,
  endpointIdParamSchema,
  eventIdParamSchema,
  ForbiddenError,
  idempotencyKeyHeaderSchema,
  IdempotencyConflictError,
  ingestEventSchema,
  listEndpointsQuerySchema,
  NotFoundError,
  parseTraceparent,
  formatTraceparent,
  rotateEndpointSecretSchema,
  UnauthorizedError,
  updateEndpointSchema,
  ValidationError,
  type CreateEndpointResponse,
  type CreateTenantResponse,
  type EndpointPublic,
  type EventWithSummaryResponse,
  type IngestEventResponse,
  type ListEndpointsResponse,
  type RotateEndpointSecretResponse,
} from "@hookgrid/contracts";
import {
  checkDatabaseHealth,
  createEndpoint,
  createTenant,
  findEndpointById,
  findEventWithSummary,
  findTenantByApiKeyHash,
  ingestEventWithOutbox,
  listEndpointsByTenant,
  rotateEndpointSecret,
  updateEndpoint,
  type Pool,
} from "@hookgrid/persistence";
import type { IngestionApiConfig } from "./config.js";
import {
  encryptSecret,
  generateApiKey,
  generateSigningSecret,
  generateSpanIdHex,
  generateTraceIdHex,
  sha256Hex,
  timingSafeEquals,
} from "./lib/crypto.js";
import { registerProblemDetailsHandlers } from "./lib/problem-details.js";

declare module "fastify" {
  interface FastifyRequest {
    traceId: string;
    spanId: string;
    traceparent: string;
    tenantId: string | undefined;
  }
}

export interface BuildAppOptions {
  pool: Pool;
  config: IngestionApiConfig;
  logger?: boolean;
}

function getRequiredTenantId(request: FastifyRequest): string {
  if (request.tenantId === undefined) {
    throw new UnauthorizedError();
  }
  return request.tenantId;
}

export function buildApp(options: BuildAppOptions): FastifyInstance {
  const { pool, config } = options;

  const loggerOption =
    options.logger === false
      ? false
      : {
          level: config.logLevel,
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
    bodyLimit: config.bodyLimitBytes,
    logger: loggerOption,
  });

  app.decorateRequest("traceId", "");
  app.decorateRequest("spanId", "");
  app.decorateRequest("traceparent", "");
  app.decorateRequest("tenantId", undefined);

  registerProblemDetailsHandlers(app);

  app.addHook("onRequest", async (request, reply) => {
    const rawHeader = request.headers.traceparent;
    const headerValue = typeof rawHeader === "string" ? rawHeader : undefined;

    if (rawHeader !== undefined) {
      const parsed = parseTraceparent(headerValue);
      if (parsed !== null) {
        request.traceId = parsed.traceId;
        request.spanId = parsed.parentId;
        request.traceparent = parsed.raw;
      } else {
        const traceId = generateTraceIdHex();
        const spanId = generateSpanIdHex();
        request.traceId = traceId;
        request.spanId = spanId;
        request.traceparent = formatTraceparent(traceId, spanId, "01");
        request.log.warn(
          { trace_id: traceId, span_id: spanId },
          "Malformed traceparent header received; generated a new W3C traceparent",
        );
      }
    } else {
      const traceId = generateTraceIdHex();
      const spanId = generateSpanIdHex();
      request.traceId = traceId;
      request.spanId = spanId;
      request.traceparent = formatTraceparent(traceId, spanId, "01");
    }

    reply.header("traceparent", request.traceparent);
  });

  const requireAdmin = async (request: FastifyRequest): Promise<void> => {
    const rawKey = request.headers["x-admin-key"];
    if (
      typeof rawKey !== "string" ||
      rawKey.length === 0 ||
      !timingSafeEquals(rawKey, config.adminApiKey)
    ) {
      throw new UnauthorizedError("Invalid or missing X-Admin-Key header");
    }
  };

  const requireTenant = async (request: FastifyRequest): Promise<void> => {
    const rawKey = request.headers["x-api-key"];
    if (typeof rawKey !== "string" || rawKey.length === 0) {
      throw new UnauthorizedError("Invalid or missing X-API-Key header");
    }

    const apiKeyHash = sha256Hex(rawKey);
    const tenant = await findTenantByApiKeyHash(pool, apiKeyHash);
    if (tenant === null) {
      throw new UnauthorizedError("Invalid or missing X-API-Key header");
    }

    if (tenant.status !== "ACTIVE") {
      throw new ForbiddenError("Tenant account is not active");
    }

    request.tenantId = tenant.id;
  };

  app.get("/healthz", async () => {
    return {
      status: "ok",
      service: "ingestion-api",
      initialEventStatus: INITIAL_EVENT_STATUS,
    };
  });

  app.get("/readyz", async () => {
    const healthy = await checkDatabaseHealth(pool);
    if (!healthy) {
      throw new DatabaseUnavailableError();
    }
    return { status: "ready" };
  });

  app.post(
    "/admin/tenants",
    { preHandler: requireAdmin },
    async (request, reply): Promise<CreateTenantResponse> => {
      const body = createTenantSchema.parse(request.body);
      const apiKey = generateApiKey();
      const apiKeyHash = sha256Hex(apiKey);

      const tenant = await createTenant(pool, {
        name: body.name,
        apiKeyHash,
      });

      request.log.info(
        {
          trace_id: request.traceId,
          span_id: request.spanId,
          tenant_id: tenant.id,
        },
        "Tenant created",
      );

      reply.code(201);
      return {
        id: tenant.id,
        name: tenant.name,
        status: tenant.status,
        apiKey,
        createdAt: tenant.createdAt,
      };
    },
  );

  app.post(
    "/endpoints",
    { preHandler: requireTenant },
    async (request, reply): Promise<CreateEndpointResponse> => {
      const tenantId = getRequiredTenantId(request);
      const body = createEndpointSchema.parse(request.body);

      const signingSecret = generateSigningSecret();
      const signingSecretEncrypted = encryptSecret(
        signingSecret,
        config.secretEncryptionKey,
      );

      const endpoint = await createEndpoint(pool, {
        tenantId,
        url: body.url,
        description: body.description,
        eventTypes: body.eventTypes,
        signingSecretEncrypted,
        rateLimitRps: body.rateLimitRps,
        rateLimitBurst: body.rateLimitBurst,
        maxConcurrency: body.maxConcurrency,
        maxAttempts: body.maxAttempts,
      });

      request.log.info(
        {
          trace_id: request.traceId,
          span_id: request.spanId,
          tenant_id: tenantId,
          endpoint_id: endpoint.id,
        },
        "Endpoint created",
      );

      reply.code(201);
      return {
        ...endpoint,
        signingSecret,
      };
    },
  );

  app.get(
    "/endpoints",
    { preHandler: requireTenant },
    async (request): Promise<ListEndpointsResponse> => {
      const tenantId = getRequiredTenantId(request);
      const query = listEndpointsQuerySchema.parse(request.query);
      return listEndpointsByTenant(pool, tenantId, query);
    },
  );

  app.get(
    "/endpoints/:endpointId",
    { preHandler: requireTenant },
    async (request): Promise<EndpointPublic> => {
      const tenantId = getRequiredTenantId(request);
      const params = endpointIdParamSchema.parse(request.params);
      const endpoint = await findEndpointById(pool, tenantId, params.endpointId);
      if (endpoint === null) {
        throw new NotFoundError("Endpoint not found");
      }
      return endpoint;
    },
  );

  app.patch(
    "/endpoints/:endpointId",
    { preHandler: requireTenant },
    async (request): Promise<EndpointPublic> => {
      const tenantId = getRequiredTenantId(request);
      const params = endpointIdParamSchema.parse(request.params);
      const body = updateEndpointSchema.parse(request.body);

      const updated = await updateEndpoint(
        pool,
        tenantId,
        params.endpointId,
        body,
      );
      if (updated === null) {
        throw new NotFoundError("Endpoint not found");
      }
      return updated;
    },
  );

  app.post(
    "/endpoints/:endpointId/rotate-secret",
    { preHandler: requireTenant },
    async (request): Promise<RotateEndpointSecretResponse> => {
      const tenantId = getRequiredTenantId(request);
      const params = endpointIdParamSchema.parse(request.params);
      const body = rotateEndpointSecretSchema.parse(request.body ?? {});

      const signingSecret = generateSigningSecret();
      const newSecretEncrypted = encryptSecret(
        signingSecret,
        config.secretEncryptionKey,
      );
      const previousSecretExpiresAt = new Date(
        Date.now() + body.gracePeriodSeconds * 1000,
      );

      const rotated = await rotateEndpointSecret(pool, {
        tenantId,
        endpointId: params.endpointId,
        newSecretEncrypted,
        previousSecretExpiresAt,
      });

      if (rotated === null) {
        throw new NotFoundError("Endpoint not found");
      }

      request.log.info(
        {
          trace_id: request.traceId,
          span_id: request.spanId,
          tenant_id: tenantId,
          endpoint_id: rotated.id,
        },
        "Endpoint signing secret rotated",
      );

      return {
        endpointId: rotated.id,
        signingSecret,
        previousSecretExpiresAt: rotated.previousSecretExpiresAt,
        updatedAt: rotated.updatedAt,
      };
    },
  );

  app.post(
    "/events",
    { preHandler: requireTenant },
    async (request, reply): Promise<IngestEventResponse> => {
      const tenantId = getRequiredTenantId(request);

      const rawIdempotencyKey = request.headers["idempotency-key"];
      if (Array.isArray(rawIdempotencyKey)) {
        throw new ValidationError("Invalid Idempotency-Key header", [
          {
            field: "Idempotency-Key",
            message: "Idempotency-Key header must not be repeated",
          },
        ]);
      }

      const parsedKey = idempotencyKeyHeaderSchema.safeParse(rawIdempotencyKey);
      if (!parsedKey.success) {
        throw new ValidationError("Invalid Idempotency-Key header", [
          {
            field: "Idempotency-Key",
            message:
              parsedKey.error.issues[0]?.message ?? "Invalid Idempotency-Key",
          },
        ]);
      }

      const body = ingestEventSchema.parse(request.body);
      const canonicalPayload = canonicalizeJson(body.payload);
      const payloadHash = sha256Hex(canonicalPayload);

      const result = await ingestEventWithOutbox(pool, {
        tenantId,
        eventType: body.eventType,
        idempotencyKey: parsedKey.data,
        payload: body.payload,
        payloadHash,
        traceparent: request.traceparent,
      });

      if (result.status === "conflict") {
        throw new IdempotencyConflictError();
      }

      const replayed = result.status === "replayed";
      reply.header("Idempotency-Replayed", String(replayed));
      reply.code(202);

      request.log.info(
        {
          trace_id: request.traceId,
          span_id: request.spanId,
          tenant_id: tenantId,
          event_id: result.event.id,
          delivery_count: result.deliveryCount,
          replayed,
        },
        "Event ingested",
      );

      return {
        eventId: result.event.id,
        eventType: result.event.eventType,
        deliveryCount: result.deliveryCount,
        replayed,
        traceId: request.traceId,
        createdAt: result.event.createdAt,
      };
    },
  );

  app.get(
    "/events/:eventId",
    { preHandler: requireTenant },
    async (request): Promise<EventWithSummaryResponse> => {
      const tenantId = getRequiredTenantId(request);
      const params = eventIdParamSchema.parse(request.params);
      const summary = await findEventWithSummary(pool, tenantId, params.eventId);
      if (summary === null) {
        throw new NotFoundError("Event not found");
      }
      return summary;
    },
  );

  return app;
}
