import { describe, expect, it } from "vitest";
import {
  createEndpointSchema,
  endpointUrlSchema,
  formatTraceparent,
  idempotencyKeyHeaderSchema,
  ingestEventSchema,
  parseTraceparent,
  PROBLEM_BASE_URI,
  problemDetailsSchema,
  BrokerUnavailableError,
  IdempotencyConflictError,
  updateEndpointSchema,
  rotateEndpointSecretSchema,
  WEBHOOK_HEADERS,
  WEBHOOK_TOPICS,
  webhookTopicSchema,
} from "../src/index.js";

describe("parseTraceparent / formatTraceparent", () => {
  it("parses a valid W3C traceparent header", () => {
    const header = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    expect(parseTraceparent(header)).toEqual({
      raw: header,
      traceId: "4bf92f3577b34da6a3ce929d0e0e4736",
      parentId: "00f067aa0ba902b7",
      flags: "01",
    });
  });

  it("rejects all-zero traceId, all-zero parentId, uppercase, and malformed values", () => {
    expect(parseTraceparent(undefined)).toBeNull();
    expect(parseTraceparent("")).toBeNull();
    expect(
      parseTraceparent("00-00000000000000000000000000000000-00f067aa0ba902b7-01"),
    ).toBeNull();
    expect(
      parseTraceparent("00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01"),
    ).toBeNull();
    expect(
      parseTraceparent("00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01"),
    ).toBeNull();
    expect(
      parseTraceparent("01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
    ).toBeNull();
    expect(parseTraceparent("not-a-traceparent")).toBeNull();
  });

  it("formats a valid traceparent and rejects invalid components", () => {
    expect(
      formatTraceparent(
        "4bf92f3577b34da6a3ce929d0e0e4736",
        "00f067aa0ba902b7",
      ),
    ).toBe("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01");

    expect(() =>
      formatTraceparent(
        "00000000000000000000000000000000",
        "00f067aa0ba902b7",
      ),
    ).toThrow();
  });
});

describe("idempotencyKeyHeaderSchema", () => {
  it("accepts undefined and printable ASCII keys without spaces", () => {
    expect(idempotencyKeyHeaderSchema.parse(undefined)).toBeUndefined();
    expect(idempotencyKeyHeaderSchema.parse("evt_key-123:abc")).toBe(
      "evt_key-123:abc",
    );
    expect(idempotencyKeyHeaderSchema.parse("a".repeat(255))).toHaveLength(255);
  });

  it("rejects empty strings, spaces, control chars, and >255 length", () => {
    expect(idempotencyKeyHeaderSchema.safeParse("").success).toBe(false);
    expect(idempotencyKeyHeaderSchema.safeParse("key with space").success).toBe(
      false,
    );
    expect(idempotencyKeyHeaderSchema.safeParse("key\nnewline").success).toBe(
      false,
    );
    expect(idempotencyKeyHeaderSchema.safeParse("a".repeat(256)).success).toBe(
      false,
    );
  });
});

describe("endpointUrlSchema", () => {
  it("accepts valid http and https URLs without credentials", () => {
    expect(
      endpointUrlSchema.safeParse("https://hooks.example.com/v1/webhooks")
        .success,
    ).toBe(true);
    expect(
      endpointUrlSchema.safeParse("http://localhost:8080/webhook").success,
    ).toBe(true);
  });

  it("rejects non-http protocols, embedded credentials, invalid URLs, and >2048 chars", () => {
    expect(endpointUrlSchema.safeParse("ftp://example.com/hook").success).toBe(
      false,
    );
    expect(
      endpointUrlSchema.safeParse("javascript:alert(1)").success,
    ).toBe(false);
    expect(
      endpointUrlSchema.safeParse("https://user:pass@example.com/hook").success,
    ).toBe(false);
    expect(
      endpointUrlSchema.safeParse("https://user@example.com/hook").success,
    ).toBe(false);
    expect(endpointUrlSchema.safeParse("not a url").success).toBe(false);
    expect(
      endpointUrlSchema.safeParse(`https://example.com/${"a".repeat(2040)}`)
        .success,
    ).toBe(false);
  });
});

describe("createEndpointSchema", () => {
  it("deduplicates eventTypes and applies defaults", () => {
    const parsed = createEndpointSchema.parse({
      url: "https://hooks.example.com/events",
      eventTypes: ["order.created", "order.paid", "order.created"],
    });

    expect(parsed.eventTypes).toEqual(["order.created", "order.paid"]);
    expect(parsed.rateLimitRps).toBe(10);
    expect(parsed.rateLimitBurst).toBe(20);
    expect(parsed.maxConcurrency).toBe(5);
    expect(parsed.maxAttempts).toBe(5);
  });

  it("enforces bounds on eventTypes and rate limits", () => {
    expect(
      createEndpointSchema.safeParse({
        url: "https://hooks.example.com/events",
        eventTypes: [],
      }).success,
    ).toBe(false);

    expect(
      createEndpointSchema.safeParse({
        url: "https://hooks.example.com/events",
        eventTypes: Array.from({ length: 51 }, (_, i) => `evt.${i}`),
      }).success,
    ).toBe(false);

    expect(
      createEndpointSchema.safeParse({
        url: "https://hooks.example.com/events",
        eventTypes: ["order.created"],
        maxAttempts: 21,
      }).success,
    ).toBe(false);

    expect(
      createEndpointSchema.safeParse({
        url: "https://hooks.example.com/events",
        eventTypes: ["order.created"],
        rateLimitRps: 0,
      }).success,
    ).toBe(false);
  });
});

describe("updateEndpointSchema", () => {
  it("requires at least one field and accepts partial updates without injecting defaults", () => {
    expect(updateEndpointSchema.safeParse({}).success).toBe(false);

    const parsed = updateEndpointSchema.parse({ status: "PAUSED" });
    expect(parsed).toEqual({ status: "PAUSED" });
    expect(parsed.rateLimitRps).toBeUndefined();
    expect(parsed.maxAttempts).toBeUndefined();
  });

  it("deduplicates updated eventTypes", () => {
    const parsed = updateEndpointSchema.parse({
      eventTypes: ["a.b", "a.b", "c.d"],
    });
    expect(parsed.eventTypes).toEqual(["a.b", "c.d"]);
  });
});

describe("ingestEventSchema", () => {
  it("accepts a valid eventType and plain JSON object payload", () => {
    const parsed = ingestEventSchema.parse({
      eventType: "invoice.paid",
      payload: { invoiceId: "inv_1", amount: 1000, nested: { ok: true } },
    });
    expect(parsed.eventType).toBe("invoice.paid");
  });

  it("rejects array, null, and primitive payloads at the root", () => {
    expect(
      ingestEventSchema.safeParse({
        eventType: "invoice.paid",
        payload: [1, 2, 3],
      }).success,
    ).toBe(false);

    expect(
      ingestEventSchema.safeParse({
        eventType: "invoice.paid",
        payload: null,
      }).success,
    ).toBe(false);

    expect(
      ingestEventSchema.safeParse({
        eventType: "invoice.paid",
        payload: "raw-string",
      }).success,
    ).toBe(false);
  });
});

describe("ProblemDetails / AppError", () => {
  it("serializes IdempotencyConflictError to RFC 9457 ProblemDetails", () => {
    const err = new IdempotencyConflictError();
    const problem = err.toProblemDetails(
      "/events",
      "4bf92f3577b34da6a3ce929d0e0e4736",
    );

    expect(problemDetailsSchema.parse(problem)).toEqual({
      type: `${PROBLEM_BASE_URI}/idempotency-conflict`,
      title: "Idempotency Conflict",
      status: 409,
      detail: err.detail,
      instance: "/events",
      code: "IDEMPOTENCY_CONFLICT",
      traceId: "4bf92f3577b34da6a3ce929d0e0e4736",
    });
  });

  it("serializes BrokerUnavailableError to RFC 9457 ProblemDetails", () => {
    const err = new BrokerUnavailableError();
    const problem = err.toProblemDetails("/readyz");

    expect(problemDetailsSchema.parse(problem)).toEqual({
      type: `${PROBLEM_BASE_URI}/broker-unavailable`,
      title: "Service Unavailable",
      status: 503,
      detail: err.detail,
      instance: "/readyz",
      code: "BROKER_UNAVAILABLE",
    });
  });
});

describe("WEBHOOK_TOPICS / webhookTopicSchema", () => {
  it("accepts the three canonical webhook Kafka topics and rejects others", () => {
    expect(WEBHOOK_TOPICS).toEqual({
      fresh: "webhooks.fresh",
      retry: "webhooks.retry",
      dlq: "webhooks.dlq",
    });
    expect(webhookTopicSchema.parse(WEBHOOK_TOPICS.fresh)).toBe("webhooks.fresh");
    expect(webhookTopicSchema.parse(WEBHOOK_TOPICS.retry)).toBe("webhooks.retry");
    expect(webhookTopicSchema.parse(WEBHOOK_TOPICS.dlq)).toBe("webhooks.dlq");
    expect(webhookTopicSchema.safeParse("webhooks.unknown").success).toBe(false);
    expect(webhookTopicSchema.safeParse("").success).toBe(false);
  });
});

describe("WEBHOOK_HEADERS / rotateEndpointSecretSchema", () => {
  it("exports canonical outbound webhook header names", () => {
    expect(WEBHOOK_HEADERS).toEqual({
      eventId: "X-HookGrid-Event-Id",
      deliveryId: "X-HookGrid-Delivery-Id",
      timestamp: "X-HookGrid-Timestamp",
      signature: "X-HookGrid-Signature",
      traceparent: "traceparent",
    });
  });

  it("validates gracePeriodSeconds bounds and default", () => {
    expect(rotateEndpointSecretSchema.parse({})).toEqual({
      gracePeriodSeconds: 86_400,
    });
    expect(
      rotateEndpointSecretSchema.parse({ gracePeriodSeconds: 60 }),
    ).toEqual({ gracePeriodSeconds: 60 });
    expect(
      rotateEndpointSecretSchema.parse({ gracePeriodSeconds: 604_800 }),
    ).toEqual({ gracePeriodSeconds: 604_800 });

    expect(
      rotateEndpointSecretSchema.safeParse({ gracePeriodSeconds: 59 }).success,
    ).toBe(false);
    expect(
      rotateEndpointSecretSchema.safeParse({ gracePeriodSeconds: 604_801 })
        .success,
    ).toBe(false);
    expect(
      rotateEndpointSecretSchema.safeParse({ extra: true }).success,
    ).toBe(false);
  });
});
