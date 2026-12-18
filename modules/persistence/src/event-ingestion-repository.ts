import type { Pool } from "pg";
import {
  EVENT_STATUSES,
  type EventStatus,
} from "@hookgrid/domain";
import type {
  DeliveryStatusSummary,
  EventWithSummaryResponse,
  WebhookOutboxEnvelope,
} from "@hookgrid/contracts";
import { withTransaction, type Queryable } from "./transaction.js";

export interface IngestEventParams {
  tenantId: string;
  eventType: string;
  idempotencyKey?: string;
  payload: Record<string, unknown>;
  payloadHash: string;
  traceparent: string;
}

export interface IngestedEventRecord {
  id: string;
  tenantId: string;
  eventType: string;
  idempotencyKey: string | null;
  payloadHash: string;
  traceparent: string | null;
  createdAt: string;
}

export type IngestEventWithOutboxResult =
  | {
      status: "created";
      event: IngestedEventRecord;
      deliveryCount: number;
    }
  | {
      status: "replayed";
      event: IngestedEventRecord;
      deliveryCount: number;
    }
  | {
      status: "conflict";
    };

interface EventRow {
  id: string;
  tenant_id: string;
  event_type: string;
  idempotency_key: string | null;
  payload_hash: string;
  traceparent: string | null;
  created_at: string;
}

interface MatchedEndpointRow {
  id: string;
  max_attempts: number;
}

interface InsertedDeliveryRow {
  id: string;
  endpoint_id: string;
}

interface CountRow {
  count: number;
}

interface EventSummaryRow {
  id: string;
  event_type: string;
  idempotency_key: string | null;
  traceparent: string | null;
  created_at: string;
}

interface DeliveryStatusCountRow {
  status: EventStatus;
  count: number;
}

function mapEventRow(row: EventRow): IngestedEventRecord {
  return {
    id: row.id,
    tenantId: row.tenant_id,
    eventType: row.event_type,
    idempotencyKey: row.idempotency_key,
    payloadHash: row.payload_hash,
    traceparent: row.traceparent,
    createdAt: row.created_at,
  };
}

export async function ingestEventWithOutbox(
  pool: Pool,
  input: IngestEventParams,
): Promise<IngestEventWithOutboxResult> {
  return withTransaction(pool, async (client) => {
    const insertEventResult = await client.query<EventRow>(
      `INSERT INTO events (
         tenant_id,
         event_type,
         idempotency_key,
         payload,
         payload_hash,
         traceparent
       )
       VALUES ($1, $2, $3, $4::jsonb, $5, $6)
       ON CONFLICT (tenant_id, idempotency_key)
       WHERE idempotency_key IS NOT NULL
       DO NOTHING
       RETURNING
         id,
         tenant_id,
         event_type,
         idempotency_key,
         payload_hash,
         traceparent,
         to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS created_at`,
      [
        input.tenantId,
        input.eventType,
        input.idempotencyKey ?? null,
        JSON.stringify(input.payload),
        input.payloadHash,
        input.traceparent,
      ],
    );

    const insertedRow = insertEventResult.rows[0];
    if (insertedRow === undefined) {
      if (input.idempotencyKey === undefined) {
        throw new Error("Event insert returned no rows without idempotency key");
      }

      const existingResult = await client.query<EventRow>(
        `SELECT
           id,
           tenant_id,
           event_type,
           idempotency_key,
           payload_hash,
           traceparent,
           to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS created_at
         FROM events
         WHERE tenant_id = $1 AND idempotency_key = $2`,
        [input.tenantId, input.idempotencyKey],
      );

      const existingRow = existingResult.rows[0];
      if (existingRow === undefined) {
        throw new Error(
          "Idempotency conflict occurred but existing event row was not found",
        );
      }

      if (
        existingRow.event_type !== input.eventType ||
        existingRow.payload_hash !== input.payloadHash
      ) {
        return { status: "conflict" };
      }

      const countResult = await client.query<CountRow>(
        `SELECT COUNT(*)::int AS count
         FROM deliveries
         WHERE tenant_id = $1 AND event_id = $2`,
        [input.tenantId, existingRow.id],
      );

      const deliveryCount = countResult.rows[0]?.count ?? 0;

      return {
        status: "replayed",
        event: mapEventRow(existingRow),
        deliveryCount,
      };
    }

    const event = mapEventRow(insertedRow);

    const matchedEndpointsResult = await client.query<MatchedEndpointRow>(
      `SELECT id, max_attempts
       FROM endpoints
       WHERE tenant_id = $1
         AND status = 'ACTIVE'
         AND event_types @> ARRAY[$2]::text[]`,
      [input.tenantId, input.eventType],
    );

    const matchedEndpoints = matchedEndpointsResult.rows;
    if (matchedEndpoints.length === 0) {
      return {
        status: "created",
        event,
        deliveryCount: 0,
      };
    }

    const deliveryTenantIds: string[] = [];
    const deliveryEventIds: string[] = [];
    const deliveryEndpointIds: string[] = [];
    const deliveryMaxAttempts: number[] = [];

    for (const endpoint of matchedEndpoints) {
      deliveryTenantIds.push(input.tenantId);
      deliveryEventIds.push(event.id);
      deliveryEndpointIds.push(endpoint.id);
      deliveryMaxAttempts.push(endpoint.max_attempts);
    }

    const insertedDeliveriesResult = await client.query<InsertedDeliveryRow>(
      `INSERT INTO deliveries (
         tenant_id,
         event_id,
         endpoint_id,
         status,
         attempt_count,
         max_attempts,
         next_attempt_at
       )
       SELECT
         t.tenant_id,
         t.event_id,
         t.endpoint_id,
         'PENDING',
         0,
         t.max_attempts,
         now()
       FROM UNNEST($1::uuid[], $2::uuid[], $3::uuid[], $4::int[])
         AS t(tenant_id, event_id, endpoint_id, max_attempts)
       RETURNING id, endpoint_id`,
      [
        deliveryTenantIds,
        deliveryEventIds,
        deliveryEndpointIds,
        deliveryMaxAttempts,
      ],
    );

    const insertedDeliveries = insertedDeliveriesResult.rows;

    const outboxTenantIds: string[] = [];
    const outboxEventIds: string[] = [];
    const outboxDeliveryIds: string[] = [];
    const outboxMessageKeys: string[] = [];
    const outboxHeaders: string[] = [];
    const outboxPayloads: string[] = [];
    const outboxTraceparents: string[] = [];

    for (const delivery of insertedDeliveries) {
      const headers = {
        event_id: event.id,
        delivery_id: delivery.id,
        tenant_id: input.tenantId,
        event_type: event.eventType,
        traceparent: input.traceparent,
      };

      const envelope: WebhookOutboxEnvelope = {
        deliveryId: delivery.id,
        eventId: event.id,
        tenantId: input.tenantId,
        endpointId: delivery.endpoint_id,
        eventType: event.eventType,
        occurredAt: event.createdAt,
        data: input.payload,
      };

      outboxTenantIds.push(input.tenantId);
      outboxEventIds.push(event.id);
      outboxDeliveryIds.push(delivery.id);
      outboxMessageKeys.push(delivery.endpoint_id);
      outboxHeaders.push(JSON.stringify(headers));
      outboxPayloads.push(JSON.stringify(envelope));
      outboxTraceparents.push(input.traceparent);
    }

    await client.query(
      `INSERT INTO outbox (
         tenant_id,
         event_id,
         delivery_id,
         topic,
         message_key,
         headers,
         payload,
         traceparent,
         status,
         next_attempt_at
       )
       SELECT
         t.tenant_id,
         t.event_id,
         t.delivery_id,
         'webhooks.fresh',
         t.message_key,
         t.headers,
         t.payload,
         t.traceparent,
         'PENDING',
         now()
       FROM UNNEST(
         $1::uuid[],
         $2::uuid[],
         $3::uuid[],
         $4::text[],
         $5::jsonb[],
         $6::jsonb[],
         $7::text[]
       ) AS t(tenant_id, event_id, delivery_id, message_key, headers, payload, traceparent)`,
      [
        outboxTenantIds,
        outboxEventIds,
        outboxDeliveryIds,
        outboxMessageKeys,
        outboxHeaders,
        outboxPayloads,
        outboxTraceparents,
      ],
    );

    return {
      status: "created",
      event,
      deliveryCount: insertedDeliveries.length,
    };
  });
}

export async function findEventWithSummary(
  db: Queryable,
  tenantId: string,
  eventId: string,
): Promise<EventWithSummaryResponse | null> {
  const eventResult = await db.query<EventSummaryRow>(
    `SELECT
       id,
       event_type,
       idempotency_key,
       traceparent,
       to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS created_at
     FROM events
     WHERE tenant_id = $1 AND id = $2`,
    [tenantId, eventId],
  );

  const eventRow = eventResult.rows[0];
  if (eventRow === undefined) {
    return null;
  }

  const countsResult = await db.query<DeliveryStatusCountRow>(
    `SELECT status, COUNT(*)::int AS count
     FROM deliveries
     WHERE tenant_id = $1 AND event_id = $2
     GROUP BY status`,
    [tenantId, eventId],
  );

  const deliverySummary: DeliveryStatusSummary = {
    PENDING: 0,
    ENQUEUED: 0,
    DELIVERING: 0,
    SUCCEEDED: 0,
    RETRY_SCHEDULED: 0,
    DLQ: 0,
  };

  for (const row of countsResult.rows) {
    if (EVENT_STATUSES.includes(row.status)) {
      deliverySummary[row.status] = row.count;
    }
  }

  return {
    id: eventRow.id,
    eventType: eventRow.event_type,
    idempotencyKey: eventRow.idempotency_key,
    traceparent: eventRow.traceparent,
    createdAt: eventRow.created_at,
    deliverySummary,
  };
}
