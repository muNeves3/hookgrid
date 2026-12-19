import { describe, expect, it } from "vitest";
import {
  buildKafkaRecord,
  PermanentMessageBuildError,
  type OutboxMessageInput,
} from "../src/index.js";

const VALID_TRACEPARENT_A =
  "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
const VALID_TRACEPARENT_B =
  "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01";

function makeRecord(
  overrides: Partial<OutboxMessageInput> = {},
): OutboxMessageInput {
  return {
    id: "11111111-1111-4111-8111-111111111111",
    tenantId: "22222222-2222-4222-8222-222222222222",
    eventId: "33333333-3333-4333-8333-333333333333",
    deliveryId: "44444444-4444-4444-8444-444444444444",
    topic: "webhooks.fresh",
    messageKey: "55555555-5555-4555-8555-555555555555",
    headers: {
      event_id: "33333333-3333-4333-8333-333333333333",
      delivery_id: "44444444-4444-4444-8444-444444444444",
      tenant_id: "22222222-2222-4222-8222-222222222222",
      event_type: "order.created",
      traceparent: VALID_TRACEPARENT_B,
    },
    payload: {
      deliveryId: "44444444-4444-4444-8444-444444444444",
      eventId: "33333333-3333-4333-8333-333333333333",
      tenantId: "22222222-2222-4222-8222-222222222222",
      endpointId: "55555555-5555-4555-8555-555555555555",
      eventType: "order.created",
      occurredAt: "2026-12-18T12:00:00.000Z",
      data: { orderId: "ord_123" },
    },
    traceparent: VALID_TRACEPARENT_A,
    attemptCount: 0,
    createdAt: "2026-12-18T12:00:00.000Z",
    ...overrides,
  };
}

describe("buildKafkaRecord", () => {
  it("prioritizes row.traceparent over row.headers.traceparent and preserves outbox_id and message_key", () => {
    const built = buildKafkaRecord(makeRecord());

    expect(built.topic).toBe("webhooks.fresh");
    expect(built.key).toBe("55555555-5555-4555-8555-555555555555");
    expect(built.outboxId).toBe("11111111-1111-4111-8111-111111111111");
    expect(built.invalidTraceparent).toBe(false);
    expect(built.traceId).toBe("4bf92f3577b34da6a3ce929d0e0e4736");
    expect(built.headers).toEqual({
      event_id: "33333333-3333-4333-8333-333333333333",
      delivery_id: "44444444-4444-4444-8444-444444444444",
      tenant_id: "22222222-2222-4222-8222-222222222222",
      event_type: "order.created",
      outbox_id: "11111111-1111-4111-8111-111111111111",
      traceparent: VALID_TRACEPARENT_A,
    });
    expect(JSON.parse(built.value)).toEqual(makeRecord().payload);
  });

  it("falls back to row.headers.traceparent when row.traceparent is null", () => {
    const built = buildKafkaRecord(makeRecord({ traceparent: null }));

    expect(built.invalidTraceparent).toBe(false);
    expect(built.traceId).toBe("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
    expect(built.headers.traceparent).toBe(VALID_TRACEPARENT_B);
  });

  it("omits malformed traceparent and flags invalidTraceparent = true", () => {
    const malformedColumn = buildKafkaRecord(
      makeRecord({ traceparent: "not-a-valid-traceparent" }),
    );
    expect(malformedColumn.invalidTraceparent).toBe(true);
    expect(malformedColumn.traceId).toBeNull();
    expect(malformedColumn.headers.traceparent).toBeUndefined();

    const malformedHeader = buildKafkaRecord(
      makeRecord({
        traceparent: null,
        headers: {
          event_id: "33333333-3333-4333-8333-333333333333",
          traceparent: "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
        },
      }),
    );
    expect(malformedHeader.invalidTraceparent).toBe(true);
    expect(malformedHeader.traceId).toBeNull();
    expect(malformedHeader.headers.traceparent).toBeUndefined();

    const missingTraceparent = buildKafkaRecord(
      makeRecord({
        traceparent: null,
        headers: {
          event_id: "33333333-3333-4333-8333-333333333333",
        },
      }),
    );
    expect(missingTraceparent.invalidTraceparent).toBe(true);
    expect(missingTraceparent.traceId).toBeNull();
    expect(missingTraceparent.headers.traceparent).toBeUndefined();
  });

  it("ignores non-string header values and unexpected header keys", () => {
    const built = buildKafkaRecord(
      makeRecord({
        headers: {
          event_id: "33333333-3333-4333-8333-333333333333",
          delivery_id: 12345,
          tenant_id: null,
          event_type: ["order.created"],
          authorization: "Bearer should-not-propagate",
          signing_secret: "whsec_leak",
        },
      }),
    );

    expect(built.headers).toEqual({
      event_id: "33333333-3333-4333-8333-333333333333",
      outbox_id: "11111111-1111-4111-8111-111111111111",
      traceparent: VALID_TRACEPARENT_A,
    });
  });

  it("rejects invalid topic as PermanentMessageBuildError", () => {
    expect(() =>
      buildKafkaRecord(makeRecord({ topic: "webhooks.invalid" })),
    ).toThrow(PermanentMessageBuildError);
  });

  it("rejects non-serializable payloads (circular reference and BigInt) as PermanentMessageBuildError", () => {
    const circular: Record<string, unknown> = { ok: true };
    circular.self = circular;

    expect(() =>
      buildKafkaRecord(makeRecord({ payload: circular })),
    ).toThrow(PermanentMessageBuildError);

    expect(() =>
      buildKafkaRecord(makeRecord({ payload: { amount: 100n } })),
    ).toThrow(PermanentMessageBuildError);

    expect(() =>
      buildKafkaRecord(makeRecord({ payload: undefined })),
    ).toThrow(PermanentMessageBuildError);
  });
});
