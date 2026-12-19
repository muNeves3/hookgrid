import type { Pool } from "pg";
import { computeBackoffMs } from "@hookgrid/domain";
import { withTransaction } from "./transaction.js";

export interface OutboxRecord {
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

export interface OutboxFailure {
  id: string;
  error: string;
}

export interface OutboxPublishBatchResult {
  succeededIds: string[];
  transientFailures: OutboxFailure[];
  permanentFailures: OutboxFailure[];
}

export interface OutboxBatchSummary {
  claimed: number;
  enqueued: number;
  retried: number;
  failed: number;
  hadTransientFailure: boolean;
}

export interface ProcessPendingOutboxBatchOptions {
  batchSize: number;
  maxAttempts: number;
  retryBaseMs: number;
  retryMaxMs: number;
  statementTimeoutMs: number;
  idleInTransactionSessionTimeoutMs: number;
  random?: () => number;
}

export type OutboxPublishBatchFn = (
  records: readonly OutboxRecord[],
) => Promise<OutboxPublishBatchResult>;

interface ClaimedOutboxRow {
  id: string;
  tenant_id: string;
  event_id: string;
  delivery_id: string | null;
  topic: string;
  message_key: string;
  headers: unknown;
  payload: unknown;
  traceparent: string | null;
  attempt_count: number;
  created_at: string;
}

export function sanitizeErrorMessage(raw: string, maxLen = 500): string {
  if (maxLen <= 0) {
    return "";
  }

  let cleaned = "";
  let prevWasSpace = true;

  for (let i = 0; i < raw.length; i += 1) {
    const code = raw.charCodeAt(i);
    const isControlOrWhitespace = code <= 0x20 || code === 0x7f;

    if (isControlOrWhitespace) {
      if (!prevWasSpace) {
        cleaned += " ";
        prevWasSpace = true;
      }
    } else {
      cleaned += raw.charAt(i);
      prevWasSpace = false;
    }

    if (cleaned.length >= maxLen + 1) {
      break;
    }
  }

  return cleaned.trim().slice(0, maxLen);
}

function normalizeHeaders(raw: unknown): Record<string, unknown> {
  if (raw === null || typeof raw !== "object" || Array.isArray(raw)) {
    return {};
  }
  const normalized: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(raw)) {
    normalized[key] = value;
  }
  return normalized;
}

function mapOutboxRow(row: ClaimedOutboxRow): OutboxRecord {
  return {
    id: row.id,
    tenantId: row.tenant_id,
    eventId: row.event_id,
    deliveryId: row.delivery_id,
    topic: row.topic,
    messageKey: row.message_key,
    headers: normalizeHeaders(row.headers),
    payload: row.payload,
    traceparent: row.traceparent,
    attemptCount: row.attempt_count,
    createdAt: row.created_at,
  };
}

function assertPositiveInt(value: number, name: string): void {
  if (!Number.isInteger(value) || value < 1) {
    throw new RangeError(`${name} must be an integer >= 1`);
  }
}

export async function processPendingOutboxBatch(
  pool: Pool,
  options: ProcessPendingOutboxBatchOptions,
  publishBatch: OutboxPublishBatchFn,
): Promise<OutboxBatchSummary> {
  assertPositiveInt(options.batchSize, "batchSize");
  assertPositiveInt(options.maxAttempts, "maxAttempts");
  assertPositiveInt(options.statementTimeoutMs, "statementTimeoutMs");
  assertPositiveInt(
    options.idleInTransactionSessionTimeoutMs,
    "idleInTransactionSessionTimeoutMs",
  );

  const randomFn = options.random ?? Math.random;

  return withTransaction(pool, async (client) => {
    await client.query(
      `SELECT
         set_config('statement_timeout', $1, true),
         set_config('idle_in_transaction_session_timeout', $2, true)`,
      [
        `${options.statementTimeoutMs}ms`,
        `${options.idleInTransactionSessionTimeoutMs}ms`,
      ],
    );

    const claimedResult = await client.query<ClaimedOutboxRow>(
      `SELECT
         id,
         tenant_id,
         event_id,
         delivery_id,
         topic,
         message_key,
         headers,
         payload,
         traceparent,
         attempt_count,
         to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS created_at
       FROM outbox
       WHERE status = 'PENDING'
         AND next_attempt_at <= now()
       ORDER BY next_attempt_at, created_at
       LIMIT $1
       FOR UPDATE SKIP LOCKED`,
      [options.batchSize],
    );

    if (claimedResult.rows.length === 0) {
      return {
        claimed: 0,
        enqueued: 0,
        retried: 0,
        failed: 0,
        hadTransientFailure: false,
      };
    }

    const records = claimedResult.rows.map(mapOutboxRow);
    const recordsById = new Map<string, OutboxRecord>();
    for (const record of records) {
      recordsById.set(record.id, record);
    }

    let publishResult: OutboxPublishBatchResult;
    try {
      publishResult = await publishBatch(records);
    } catch (err: unknown) {
      const rawMessage =
        err instanceof Error ? err.message : "Unexpected publish batch error";
      const sanitized =
        sanitizeErrorMessage(rawMessage) || "Unexpected publish batch error";
      publishResult = {
        succeededIds: [],
        transientFailures: records.map((record) => ({
          id: record.id,
          error: sanitized,
        })),
        permanentFailures: [],
      };
    }

    const handledIds = new Set<string>();
    const succeededIds: string[] = [];
    const deliveryIdsToEnqueue = new Set<string>();

    for (const id of publishResult.succeededIds) {
      const record = recordsById.get(id);
      if (record === undefined || handledIds.has(id)) {
        continue;
      }
      handledIds.add(id);
      succeededIds.push(id);
      if (record.deliveryId !== null) {
        deliveryIdsToEnqueue.add(record.deliveryId);
      }
    }

    const retryIds: string[] = [];
    const retryAttemptCounts: number[] = [];
    const retryDelayMsList: number[] = [];
    const retryErrors: string[] = [];

    const failedIds: string[] = [];
    const failedAttemptCounts: number[] = [];
    const failedErrors: string[] = [];

    let hadTransientFailure = false;

    for (const failure of publishResult.transientFailures) {
      const record = recordsById.get(failure.id);
      if (record === undefined || handledIds.has(failure.id)) {
        continue;
      }
      handledIds.add(failure.id);
      hadTransientFailure = true;

      const nextAttemptCount = record.attemptCount + 1;
      const sanitizedError =
        sanitizeErrorMessage(failure.error) || "Transient publish failure";

      if (nextAttemptCount >= options.maxAttempts) {
        failedIds.push(record.id);
        failedAttemptCounts.push(nextAttemptCount);
        failedErrors.push(sanitizedError);
      } else {
        const delayMs = computeBackoffMs(
          nextAttemptCount,
          {
            baseDelayMs: options.retryBaseMs,
            maxDelayMs: options.retryMaxMs,
            jitter: "full",
          },
          randomFn(),
        );
        retryIds.push(record.id);
        retryAttemptCounts.push(nextAttemptCount);
        retryDelayMsList.push(Math.max(1, delayMs));
        retryErrors.push(sanitizedError);
      }
    }

    for (const failure of publishResult.permanentFailures) {
      const record = recordsById.get(failure.id);
      if (record === undefined || handledIds.has(failure.id)) {
        continue;
      }
      handledIds.add(failure.id);

      const nextAttemptCount = record.attemptCount + 1;
      const sanitizedError =
        sanitizeErrorMessage(failure.error) || "Permanent publish failure";

      failedIds.push(record.id);
      failedAttemptCounts.push(nextAttemptCount);
      failedErrors.push(sanitizedError);
    }

    // Defensive guard: if publishBatch omitted any claimed record, treat it as transient
    // so it cannot spin in a hot-loop with attempt_count unchanged.
    for (const record of records) {
      if (handledIds.has(record.id)) {
        continue;
      }
      handledIds.add(record.id);
      hadTransientFailure = true;

      const nextAttemptCount = record.attemptCount + 1;
      const sanitizedError = "Outbox record was not accounted for by publisher";

      if (nextAttemptCount >= options.maxAttempts) {
        failedIds.push(record.id);
        failedAttemptCounts.push(nextAttemptCount);
        failedErrors.push(sanitizedError);
      } else {
        const delayMs = computeBackoffMs(
          nextAttemptCount,
          {
            baseDelayMs: options.retryBaseMs,
            maxDelayMs: options.retryMaxMs,
            jitter: "full",
          },
          randomFn(),
        );
        retryIds.push(record.id);
        retryAttemptCounts.push(nextAttemptCount);
        retryDelayMsList.push(Math.max(1, delayMs));
        retryErrors.push(sanitizedError);
      }
    }

    if (succeededIds.length > 0) {
      await client.query(
        `UPDATE outbox
         SET
           status = 'ENQUEUED',
           published_at = now(),
           last_error = NULL
         WHERE id = ANY($1::uuid[])
           AND status = 'PENDING'`,
        [succeededIds],
      );

      if (deliveryIdsToEnqueue.size > 0) {
        await client.query(
          `UPDATE deliveries
           SET
             status = 'ENQUEUED',
             updated_at = now()
           WHERE id = ANY($1::uuid[])
             AND status IN ('PENDING', 'RETRY_SCHEDULED')`,
          [Array.from(deliveryIdsToEnqueue)],
        );
      }
    }

    if (retryIds.length > 0) {
      await client.query(
        `UPDATE outbox AS o
         SET
           status = 'PENDING',
           attempt_count = v.attempt_count,
           next_attempt_at = now() + (v.delay_ms * interval '1 millisecond'),
           last_error = v.last_error
         FROM UNNEST($1::uuid[], $2::int[], $3::bigint[], $4::text[])
           AS v(id, attempt_count, delay_ms, last_error)
         WHERE o.id = v.id
           AND o.status = 'PENDING'`,
        [retryIds, retryAttemptCounts, retryDelayMsList, retryErrors],
      );
    }

    if (failedIds.length > 0) {
      await client.query(
        `UPDATE outbox AS o
         SET
           status = 'FAILED',
           attempt_count = v.attempt_count,
           next_attempt_at = now(),
           last_error = v.last_error
         FROM UNNEST($1::uuid[], $2::int[], $3::text[])
           AS v(id, attempt_count, last_error)
         WHERE o.id = v.id
           AND o.status = 'PENDING'`,
        [failedIds, failedAttemptCounts, failedErrors],
      );
    }

    return {
      claimed: records.length,
      enqueued: succeededIds.length,
      retried: retryIds.length,
      failed: failedIds.length,
      hadTransientFailure,
    };
  });
}
