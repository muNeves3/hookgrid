import { z } from "zod";
import { EVENT_STATUSES } from "@hookgrid/domain";

export const uuidSchema = z.uuid();

export const WEBHOOK_TOPICS = {
  fresh: "webhooks.fresh",
  retry: "webhooks.retry",
  dlq: "webhooks.dlq",
} as const;

export const WEBHOOK_HEADERS = {
  eventId: "X-HookGrid-Event-Id",
  deliveryId: "X-HookGrid-Delivery-Id",
  timestamp: "X-HookGrid-Timestamp",
  signature: "X-HookGrid-Signature",
  traceparent: "traceparent",
} as const;

export const webhookTopicSchema = z.enum([
  WEBHOOK_TOPICS.fresh,
  WEBHOOK_TOPICS.retry,
  WEBHOOK_TOPICS.dlq,
]);

export type WebhookTopic = z.infer<typeof webhookTopicSchema>;

export const idempotencyKeyHeaderSchema = z
  .string()
  .regex(
    /^[\x21-\x7E]{1,255}$/,
    "Idempotency-Key must be 1..255 printable ASCII characters without whitespace",
  )
  .optional();

export const createTenantSchema = z
  .object({
    name: z.string().trim().min(1).max(120),
  })
  .strict();

export type CreateTenantInput = z.infer<typeof createTenantSchema>;

export const tenantStatusSchema = z.enum(["ACTIVE", "SUSPENDED"]);
export type TenantStatus = z.infer<typeof tenantStatusSchema>;

export const eventTypeSchema = z
  .string()
  .min(1)
  .max(128)
  .regex(
    /^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$/,
    "eventType must start with alphanumeric and contain only alphanumeric, '.', '_' or '-'",
  );

export const endpointUrlSchema = z
  .string()
  .min(1)
  .max(2048)
  .superRefine((value, ctx) => {
    let parsed: URL;
    try {
      parsed = new URL(value);
    } catch {
      ctx.addIssue({
        code: "custom",
        message: "Must be a valid URL",
      });
      return;
    }

    if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
      ctx.addIssue({
        code: "custom",
        message: "URL protocol must be http: or https:",
      });
    }

    if (parsed.username !== "" || parsed.password !== "") {
      ctx.addIssue({
        code: "custom",
        message: "URL must not contain embedded credentials",
      });
    }

    if (parsed.hostname.length === 0) {
      ctx.addIssue({
        code: "custom",
        message: "URL must include a hostname",
      });
    }
  });

export const endpointStatusSchema = z.enum(["ACTIVE", "PAUSED", "DISABLED"]);
export type EndpointStatus = z.infer<typeof endpointStatusSchema>;

const eventTypesArraySchema = z
  .array(eventTypeSchema)
  .min(1)
  .max(50)
  .transform((types) => Array.from(new Set(types)));

export const createEndpointSchema = z
  .object({
    url: endpointUrlSchema,
    description: z.string().max(500).optional(),
    eventTypes: eventTypesArraySchema,
    rateLimitRps: z.number().int().min(1).max(10_000).default(10),
    rateLimitBurst: z.number().int().min(1).max(20_000).default(20),
    maxConcurrency: z.number().int().min(1).max(1_000).default(5),
    maxAttempts: z.number().int().min(1).max(20).default(5),
  })
  .strict();

export type CreateEndpointInput = z.infer<typeof createEndpointSchema>;

export const updateEndpointSchema = z
  .object({
    url: endpointUrlSchema.optional(),
    description: z.string().max(500).nullable().optional(),
    eventTypes: eventTypesArraySchema.optional(),
    rateLimitRps: z.number().int().min(1).max(10_000).optional(),
    rateLimitBurst: z.number().int().min(1).max(20_000).optional(),
    maxConcurrency: z.number().int().min(1).max(1_000).optional(),
    maxAttempts: z.number().int().min(1).max(20).optional(),
    status: endpointStatusSchema.optional(),
  })
  .strict()
  .refine(
    (data) => Object.values(data).some((value) => value !== undefined),
    {
      message: "At least one field must be provided for update",
    },
  );

export type UpdateEndpointInput = z.infer<typeof updateEndpointSchema>;

export const rotateEndpointSecretSchema = z
  .object({
    gracePeriodSeconds: z.number().int().min(60).max(604_800).default(86_400),
  })
  .strict();

export type RotateEndpointSecretInput = z.infer<
  typeof rotateEndpointSecretSchema
>;

export const listEndpointsQuerySchema = z.object({
  limit: z.coerce.number().int().min(1).max(100).default(20),
  cursor: z.string().min(1).max(512).optional(),
});

export type ListEndpointsQuery = z.infer<typeof listEndpointsQuerySchema>;

export const endpointCursorPayloadSchema = z
  .object({
    createdAt: z.iso.datetime({ offset: true }),
    id: uuidSchema,
  })
  .strict();

export type EndpointCursorPayload = z.infer<typeof endpointCursorPayloadSchema>;

export const jsonObjectSchema = z
  .record(z.string(), z.unknown())
  .refine(
    (value) => value !== null && typeof value === "object" && !Array.isArray(value),
    {
      message: "Payload must be a plain JSON object",
    },
  );

export const ingestEventSchema = z
  .object({
    eventType: eventTypeSchema,
    payload: jsonObjectSchema,
  })
  .strict();

export type IngestEventInput = z.infer<typeof ingestEventSchema>;

export const webhookOutboxEnvelopeSchema = z
  .object({
    deliveryId: uuidSchema,
    eventId: uuidSchema,
    tenantId: uuidSchema,
    endpointId: uuidSchema,
    eventType: eventTypeSchema,
    occurredAt: z.iso.datetime({ offset: true }),
    data: jsonObjectSchema,
  })
  .strict();

export type WebhookOutboxEnvelope = z.infer<typeof webhookOutboxEnvelopeSchema>;

export const uuidParamSchema = z.object({
  id: uuidSchema,
});

export const endpointIdParamSchema = z.object({
  endpointId: uuidSchema,
});

export const eventIdParamSchema = z.object({
  eventId: uuidSchema,
});

export const tenantPublicSchema = z.object({
  id: uuidSchema,
  name: z.string(),
  status: tenantStatusSchema,
  createdAt: z.iso.datetime({ offset: true }),
  updatedAt: z.iso.datetime({ offset: true }),
});

export type TenantPublic = z.infer<typeof tenantPublicSchema>;

export const createTenantResponseSchema = z.object({
  id: uuidSchema,
  name: z.string(),
  status: tenantStatusSchema,
  apiKey: z.string(),
  createdAt: z.iso.datetime({ offset: true }),
});

export type CreateTenantResponse = z.infer<typeof createTenantResponseSchema>;

export const endpointPublicSchema = z.object({
  id: uuidSchema,
  tenantId: uuidSchema,
  url: z.string(),
  description: z.string().nullable(),
  eventTypes: z.array(z.string()),
  rateLimitRps: z.number().int(),
  rateLimitBurst: z.number().int(),
  maxConcurrency: z.number().int(),
  maxAttempts: z.number().int(),
  status: endpointStatusSchema,
  createdAt: z.iso.datetime({ offset: true }),
  updatedAt: z.iso.datetime({ offset: true }),
});

export type EndpointPublic = z.infer<typeof endpointPublicSchema>;

export const createEndpointResponseSchema = endpointPublicSchema.extend({
  signingSecret: z.string(),
});

export type CreateEndpointResponse = z.infer<
  typeof createEndpointResponseSchema
>;

export const rotateEndpointSecretResponseSchema = z.object({
  endpointId: uuidSchema,
  signingSecret: z.string(),
  previousSecretExpiresAt: z.iso.datetime({ offset: true }),
  updatedAt: z.iso.datetime({ offset: true }),
});

export type RotateEndpointSecretResponse = z.infer<
  typeof rotateEndpointSecretResponseSchema
>;

export const listEndpointsResponseSchema = z.object({
  items: z.array(endpointPublicSchema),
  nextCursor: z.string().nullable(),
});

export type ListEndpointsResponse = z.infer<typeof listEndpointsResponseSchema>;

export const ingestEventResponseSchema = z.object({
  eventId: uuidSchema,
  eventType: eventTypeSchema,
  deliveryCount: z.number().int().min(0),
  replayed: z.boolean(),
  traceId: z.string(),
  createdAt: z.iso.datetime({ offset: true }),
});

export type IngestEventResponse = z.infer<typeof ingestEventResponseSchema>;

export const deliveryStatusSummarySchema = z.object({
  PENDING: z.number().int().min(0),
  ENQUEUED: z.number().int().min(0),
  DELIVERING: z.number().int().min(0),
  SUCCEEDED: z.number().int().min(0),
  RETRY_SCHEDULED: z.number().int().min(0),
  DLQ: z.number().int().min(0),
});

export type DeliveryStatusSummary = z.infer<typeof deliveryStatusSummarySchema>;

export const eventStatusSchema = z.enum(EVENT_STATUSES);

export const eventWithSummaryResponseSchema = z.object({
  id: uuidSchema,
  eventType: eventTypeSchema,
  idempotencyKey: z.string().nullable(),
  traceparent: z.string().nullable(),
  createdAt: z.iso.datetime({ offset: true }),
  deliverySummary: deliveryStatusSummarySchema,
});

export type EventWithSummaryResponse = z.infer<
  typeof eventWithSummaryResponseSchema
>;
