import {
  parseTraceparent,
  webhookTopicSchema,
  type WebhookTopic,
} from "@hookgrid/contracts";

export interface OutboxMessageInput {
  id: string;
  tenantId: string;
  eventId: string;
  deliveryId: string | null;
  topic: string;
  messageKey: string;
  headers: Record<string, unknown>;
  payload: unknown;
  traceparent: string | null;
  attemptCount: number;
  createdAt: string;
}

export interface BuiltKafkaRecord {
  outboxId: string;
  topic: WebhookTopic;
  key: string;
  value: string;
  headers: Record<string, string>;
  traceId: string | null;
  invalidTraceparent: boolean;
}

export class PermanentMessageBuildError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "PermanentMessageBuildError";
  }
}

const PROPAGATED_HEADER_KEYS = [
  "event_id",
  "delivery_id",
  "tenant_id",
  "event_type",
] as const;

export function buildKafkaRecord(row: OutboxMessageInput): BuiltKafkaRecord {
  const parsedTopic = webhookTopicSchema.safeParse(row.topic);
  if (!parsedTopic.success) {
    throw new PermanentMessageBuildError(
      `Invalid outbox topic: ${String(row.topic)}`,
    );
  }

  let serializedPayload: string | undefined;
  try {
    serializedPayload = JSON.stringify(row.payload);
  } catch (err: unknown) {
    const reason =
      err instanceof Error ? err.message : "Payload serialization failed";
    throw new PermanentMessageBuildError(
      `Failed to serialize outbox payload: ${reason}`,
    );
  }

  if (typeof serializedPayload !== "string") {
    throw new PermanentMessageBuildError(
      "Outbox payload serialized to undefined",
    );
  }

  const headers: Record<string, string> = {};
  for (const key of PROPAGATED_HEADER_KEYS) {
    const value = row.headers[key];
    if (typeof value === "string") {
      headers[key] = value;
    }
  }
  headers.outbox_id = row.id;

  let traceId: string | null = null;
  let invalidTraceparent = false;

  if (row.traceparent !== null) {
    const parsed = parseTraceparent(row.traceparent);
    if (parsed !== null) {
      headers.traceparent = parsed.raw;
      traceId = parsed.traceId;
    } else {
      invalidTraceparent = true;
    }
  } else {
    const headerTraceparent = row.headers.traceparent;
    if (typeof headerTraceparent === "string") {
      const parsed = parseTraceparent(headerTraceparent);
      if (parsed !== null) {
        headers.traceparent = parsed.raw;
        traceId = parsed.traceId;
      } else {
        invalidTraceparent = true;
      }
    } else {
      invalidTraceparent = true;
    }
  }

  return {
    outboxId: row.id,
    topic: parsedTopic.data,
    key: row.messageKey,
    value: serializedPayload,
    headers,
    traceId,
    invalidTraceparent,
  };
}
