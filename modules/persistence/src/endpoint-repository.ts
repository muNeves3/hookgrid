import {
  endpointCursorPayloadSchema,
  type EndpointCursorPayload,
  type EndpointPublic,
  type EndpointStatus,
  type UpdateEndpointInput,
} from "@hookgrid/contracts";
import { InvalidCursorError } from "./errors.js";
import type { Queryable } from "./transaction.js";

export interface CreateEndpointParams {
  tenantId: string;
  url: string;
  description?: string | null;
  eventTypes: readonly string[];
  signingSecretEncrypted: string;
  rateLimitRps: number;
  rateLimitBurst: number;
  maxConcurrency: number;
  maxAttempts: number;
}

export interface ListEndpointsParams {
  limit: number;
  cursor?: string;
}

export interface ListEndpointsResult {
  items: EndpointPublic[];
  nextCursor: string | null;
}

export interface RotateEndpointSecretParams {
  tenantId: string;
  endpointId: string;
  newSecretEncrypted: string;
  previousSecretExpiresAt: Date;
}

export interface RotatedEndpointSecretRecord {
  id: string;
  previousSecretExpiresAt: string;
  updatedAt: string;
}

interface RotatedEndpointSecretRow {
  id: string;
  previous_secret_expires_at: string;
  updated_at: string;
}

interface EndpointRow {
  id: string;
  tenant_id: string;
  url: string;
  description: string | null;
  event_types: string[];
  rate_limit_rps: number;
  rate_limit_burst: number;
  max_concurrency: number;
  max_attempts: number;
  status: EndpointStatus;
  created_at: string;
  updated_at: string;
}

const ENDPOINT_PUBLIC_COLUMNS = `
  id,
  tenant_id,
  url,
  description,
  event_types,
  rate_limit_rps,
  rate_limit_burst,
  max_concurrency,
  max_attempts,
  status,
  to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS created_at,
  to_char(updated_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS updated_at
`;

function mapEndpointRow(row: EndpointRow): EndpointPublic {
  return {
    id: row.id,
    tenantId: row.tenant_id,
    url: row.url,
    description: row.description,
    eventTypes: row.event_types,
    rateLimitRps: row.rate_limit_rps,
    rateLimitBurst: row.rate_limit_burst,
    maxConcurrency: row.max_concurrency,
    maxAttempts: row.max_attempts,
    status: row.status,
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  };
}

function encodeCursor(payload: EndpointCursorPayload): string {
  return Buffer.from(JSON.stringify(payload), "utf8").toString("base64url");
}

function decodeCursor(cursor: string): EndpointCursorPayload {
  let rawJson: unknown;
  try {
    const decoded = Buffer.from(cursor, "base64url").toString("utf8");
    rawJson = JSON.parse(decoded);
  } catch {
    throw new InvalidCursorError("Invalid pagination cursor encoding");
  }

  const parsed = endpointCursorPayloadSchema.safeParse(rawJson);
  if (!parsed.success) {
    throw new InvalidCursorError("Invalid pagination cursor structure");
  }
  return parsed.data;
}

export async function createEndpoint(
  db: Queryable,
  input: CreateEndpointParams,
): Promise<EndpointPublic> {
  const result = await db.query<EndpointRow>(
    `INSERT INTO endpoints (
       tenant_id,
       url,
       description,
       event_types,
       signing_secret_encrypted,
       rate_limit_rps,
       rate_limit_burst,
       max_concurrency,
       max_attempts
     )
     VALUES ($1, $2, $3, $4::text[], $5, $6, $7, $8, $9)
     RETURNING ${ENDPOINT_PUBLIC_COLUMNS}`,
    [
      input.tenantId,
      input.url,
      input.description ?? null,
      [...input.eventTypes],
      input.signingSecretEncrypted,
      input.rateLimitRps,
      input.rateLimitBurst,
      input.maxConcurrency,
      input.maxAttempts,
    ],
  );

  const row = result.rows[0];
  if (row === undefined) {
    throw new Error("Failed to insert endpoint row");
  }

  return mapEndpointRow(row);
}

export async function findEndpointById(
  db: Queryable,
  tenantId: string,
  endpointId: string,
): Promise<EndpointPublic | null> {
  const result = await db.query<EndpointRow>(
    `SELECT ${ENDPOINT_PUBLIC_COLUMNS}
     FROM endpoints
     WHERE tenant_id = $1 AND id = $2`,
    [tenantId, endpointId],
  );

  const row = result.rows[0];
  return row === undefined ? null : mapEndpointRow(row);
}

export async function listEndpointsByTenant(
  db: Queryable,
  tenantId: string,
  options: ListEndpointsParams,
): Promise<ListEndpointsResult> {
  const fetchLimit = options.limit + 1;

  let result;
  if (options.cursor !== undefined) {
    const decoded = decodeCursor(options.cursor);
    result = await db.query<EndpointRow>(
      `SELECT ${ENDPOINT_PUBLIC_COLUMNS}
       FROM endpoints
       WHERE tenant_id = $1
         AND (created_at, id) < ($2::timestamptz, $3::uuid)
       ORDER BY created_at DESC, id DESC
       LIMIT $4`,
      [tenantId, decoded.createdAt, decoded.id, fetchLimit],
    );
  } else {
    result = await db.query<EndpointRow>(
      `SELECT ${ENDPOINT_PUBLIC_COLUMNS}
       FROM endpoints
       WHERE tenant_id = $1
       ORDER BY created_at DESC, id DESC
       LIMIT $2`,
      [tenantId, fetchLimit],
    );
  }

  const hasMore = result.rows.length > options.limit;
  const pageRows = hasMore
    ? result.rows.slice(0, options.limit)
    : result.rows;
  const items = pageRows.map(mapEndpointRow);

  const lastItem = items[items.length - 1];
  const nextCursor =
    hasMore && lastItem !== undefined
      ? encodeCursor({ createdAt: lastItem.createdAt, id: lastItem.id })
      : null;

  return {
    items,
    nextCursor,
  };
}

export async function updateEndpoint(
  db: Queryable,
  tenantId: string,
  endpointId: string,
  patch: UpdateEndpointInput,
): Promise<EndpointPublic | null> {
  const setClauses: string[] = [];
  const values: unknown[] = [];

  const pushColumn = (columnExpr: string, value: unknown): void => {
    values.push(value);
    const paramIdx = values.length;
    setClauses.push(columnExpr.replace("$PARAM", `$${paramIdx}`));
  };

  if (patch.url !== undefined) {
    pushColumn("url = $PARAM", patch.url);
  }
  if (patch.description !== undefined) {
    pushColumn("description = $PARAM", patch.description);
  }
  if (patch.eventTypes !== undefined) {
    pushColumn("event_types = $PARAM::text[]", [...patch.eventTypes]);
  }
  if (patch.rateLimitRps !== undefined) {
    pushColumn("rate_limit_rps = $PARAM", patch.rateLimitRps);
  }
  if (patch.rateLimitBurst !== undefined) {
    pushColumn("rate_limit_burst = $PARAM", patch.rateLimitBurst);
  }
  if (patch.maxConcurrency !== undefined) {
    pushColumn("max_concurrency = $PARAM", patch.maxConcurrency);
  }
  if (patch.maxAttempts !== undefined) {
    pushColumn("max_attempts = $PARAM", patch.maxAttempts);
  }
  if (patch.status !== undefined) {
    pushColumn("status = $PARAM", patch.status);
  }

  if (setClauses.length === 0) {
    return findEndpointById(db, tenantId, endpointId);
  }

  setClauses.push("updated_at = now()");

  values.push(tenantId);
  const tenantParam = values.length;
  values.push(endpointId);
  const endpointParam = values.length;

  const result = await db.query<EndpointRow>(
    `UPDATE endpoints
     SET ${setClauses.join(", ")}
     WHERE tenant_id = $${tenantParam} AND id = $${endpointParam}
     RETURNING ${ENDPOINT_PUBLIC_COLUMNS}`,
    values,
  );

  const row = result.rows[0];
  return row === undefined ? null : mapEndpointRow(row);
}

export async function rotateEndpointSecret(
  db: Queryable,
  input: RotateEndpointSecretParams,
): Promise<RotatedEndpointSecretRecord | null> {
  const result = await db.query<RotatedEndpointSecretRow>(
    `UPDATE endpoints
     SET previous_secret_encrypted = signing_secret_encrypted,
         previous_secret_expires_at = $3::timestamptz,
         signing_secret_encrypted = $4,
         updated_at = now()
     WHERE id = $1 AND tenant_id = $2
     RETURNING
       id,
       to_char(previous_secret_expires_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS previous_secret_expires_at,
       to_char(updated_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS updated_at`,
    [
      input.endpointId,
      input.tenantId,
      input.previousSecretExpiresAt.toISOString(),
      input.newSecretEncrypted,
    ],
  );

  const row = result.rows[0];
  if (row === undefined) {
    return null;
  }

  return {
    id: row.id,
    previousSecretExpiresAt: row.previous_secret_expires_at,
    updatedAt: row.updated_at,
  };
}
