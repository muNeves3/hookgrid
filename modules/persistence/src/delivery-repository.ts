import type { Pool } from "pg";
import { canTransition, type EventStatus } from "@hookgrid/domain";
import type { EndpointStatus } from "@hookgrid/contracts";
import { sanitizeErrorMessage } from "./outbox-repository.js";
import { withTransaction } from "./transaction.js";

export type DeliveryAttemptOutcome =
  | "SUCCEEDED"
  | "RETRYABLE_ERROR"
  | "PERMANENT_ERROR"
  | "TIMEOUT"
  | "CIRCUIT_OPEN"
  | "SSRF_BLOCKED"
  | "RATE_LIMITED";

export type DeliveryTerminalOrRetryStatus =
  | "SUCCEEDED"
  | "RETRY_SCHEDULED"
  | "DLQ";

export interface ClaimDeliveryForAttemptParams {
  deliveryId: string;
  tenantId: string;
}

export interface ClaimedDeliveryInfo {
  id: string;
  tenantId: string;
  eventId: string;
  endpointId: string;
  status: "DELIVERING";
  attemptCount: number;
  maxAttempts: number;
}

export interface ClaimedEndpointInfo {
  id: string;
  url: string;
  status: EndpointStatus;
  signingSecretEncrypted: string;
  previousSecretEncrypted: string | null;
  previousSecretExpiresAt: Date | null;
  maxAttempts: number;
}

export type ClaimDeliveryResult =
  | { kind: "not_found" }
  | { kind: "already_succeeded" }
  | { kind: "in_dlq" }
  | { kind: "not_ready"; status: "PENDING" | "RETRY_SCHEDULED" }
  | { kind: "in_progress" }
  | {
      kind: "claimed";
      delivery: ClaimedDeliveryInfo;
      endpoint: ClaimedEndpointInfo;
      attemptNumber: number;
    };

export interface RecordDeliveryOutcomeInput {
  deliveryId: string;
  tenantId: string;
  attemptNumber: number;
  nextStatus: DeliveryTerminalOrRetryStatus;
  nextAttemptAt: Date | null;
  responseStatus: number | null;
  latencyMs: number | null;
  outcome: DeliveryAttemptOutcome;
  lastErrorCode: string | null;
  errorMessage: string | null;
  responseBodyExcerpt: string | null;
  traceId: string | null;
}

export interface RecordDeliveryOutcomeResult {
  updated: boolean;
}

interface DeliveryJoinRow {
  id: string;
  tenant_id: string;
  event_id: string;
  endpoint_id: string;
  status: EventStatus;
  attempt_count: number;
  max_attempts: number;
  url: string;
  endpoint_status: EndpointStatus;
  signing_secret_encrypted: string;
  previous_secret_encrypted: string | null;
  previous_secret_expires_at: string | null;
}

export async function claimDeliveryForAttempt(
  pool: Pool,
  input: ClaimDeliveryForAttemptParams,
): Promise<ClaimDeliveryResult> {
  return withTransaction(pool, async (client) => {
    const selectResult = await client.query<DeliveryJoinRow>(
      `SELECT d.id,
              d.tenant_id,
              d.event_id,
              d.endpoint_id,
              d.status,
              d.attempt_count,
              d.max_attempts,
              e.url,
              e.status AS endpoint_status,
              e.signing_secret_encrypted,
              e.previous_secret_encrypted,
              to_char(e.previous_secret_expires_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS previous_secret_expires_at
       FROM deliveries d
       JOIN endpoints e ON e.id = d.endpoint_id AND e.tenant_id = d.tenant_id
       WHERE d.id = $1 AND d.tenant_id = $2
       FOR UPDATE OF d`,
      [input.deliveryId, input.tenantId],
    );

    const row = selectResult.rows[0];
    if (row === undefined) {
      return { kind: "not_found" };
    }

    switch (row.status) {
      case "SUCCEEDED":
        return { kind: "already_succeeded" };
      case "DLQ":
        return { kind: "in_dlq" };
      case "PENDING":
      case "RETRY_SCHEDULED":
        return { kind: "not_ready", status: row.status };
      case "DELIVERING":
        return { kind: "in_progress" };
      case "ENQUEUED": {
        if (!canTransition("ENQUEUED", "DELIVERING")) {
          throw new Error("Invalid state transition ENQUEUED -> DELIVERING");
        }

        const attemptNumber = row.attempt_count + 1;
        const updateResult = await client.query(
          `UPDATE deliveries
           SET status = 'DELIVERING',
               attempt_count = $3,
               updated_at = now()
           WHERE id = $1 AND tenant_id = $2 AND status = 'ENQUEUED'`,
          [row.id, row.tenant_id, attemptNumber],
        );

        if ((updateResult.rowCount ?? 0) === 0) {
          return { kind: "in_progress" };
        }

        return {
          kind: "claimed",
          attemptNumber,
          delivery: {
            id: row.id,
            tenantId: row.tenant_id,
            eventId: row.event_id,
            endpointId: row.endpoint_id,
            status: "DELIVERING",
            attemptCount: attemptNumber,
            maxAttempts: row.max_attempts,
          },
          endpoint: {
            id: row.endpoint_id,
            url: row.url,
            status: row.endpoint_status,
            signingSecretEncrypted: row.signing_secret_encrypted,
            previousSecretEncrypted: row.previous_secret_encrypted,
            previousSecretExpiresAt:
              row.previous_secret_expires_at !== null
                ? new Date(row.previous_secret_expires_at)
                : null,
            maxAttempts: row.max_attempts,
          },
        };
      }
    }
  });
}

export async function recordDeliveryOutcome(
  pool: Pool,
  input: RecordDeliveryOutcomeInput,
): Promise<RecordDeliveryOutcomeResult> {
  if (!canTransition("DELIVERING", input.nextStatus)) {
    throw new RangeError(
      `Invalid delivery transition: DELIVERING -> ${input.nextStatus}`,
    );
  }

  return withTransaction(pool, async (client) => {
    const updateResult = await client.query(
      `UPDATE deliveries
       SET status = $3,
           next_attempt_at = $4::timestamptz,
           last_http_status = $5,
           last_error_code = $6,
           delivered_at = CASE WHEN $3 = 'SUCCEEDED' THEN now() ELSE delivered_at END,
           updated_at = now()
       WHERE id = $1 AND tenant_id = $2 AND status = 'DELIVERING'`,
      [
        input.deliveryId,
        input.tenantId,
        input.nextStatus,
        input.nextAttemptAt !== null ? input.nextAttemptAt.toISOString() : null,
        input.responseStatus,
        input.lastErrorCode,
      ],
    );

    if ((updateResult.rowCount ?? 0) === 0) {
      return { updated: false };
    }

    const sanitizedError =
      input.errorMessage !== null
        ? sanitizeErrorMessage(input.errorMessage, 500)
        : null;

    await client.query(
      `INSERT INTO delivery_attempts (
         tenant_id,
         delivery_id,
         attempt_number,
         response_status,
         latency_ms,
         outcome,
         error_message,
         response_body_excerpt,
         trace_id
       )
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`,
      [
        input.tenantId,
        input.deliveryId,
        input.attemptNumber,
        input.responseStatus,
        input.latencyMs !== null ? Math.max(0, Math.round(input.latencyMs)) : null,
        input.outcome,
        sanitizedError,
        input.responseBodyExcerpt,
        input.traceId,
      ],
    );

    return { updated: true };
  });
}
