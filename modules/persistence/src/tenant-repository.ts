import type { TenantPublic, TenantStatus } from "@hookgrid/contracts";
import type { Queryable } from "./transaction.js";

export interface CreateTenantParams {
  name: string;
  apiKeyHash: string;
}

export interface TenantAuthRecord {
  id: string;
  name: string;
  status: TenantStatus;
}

interface TenantRow {
  id: string;
  name: string;
  status: TenantStatus;
  created_at: string;
  updated_at: string;
}

interface TenantAuthRow {
  id: string;
  name: string;
  status: TenantStatus;
}

export async function createTenant(
  db: Queryable,
  input: CreateTenantParams,
): Promise<TenantPublic> {
  const result = await db.query<TenantRow>(
    `INSERT INTO tenants (name, api_key_hash)
     VALUES ($1, $2)
     RETURNING
       id,
       name,
       status,
       to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS created_at,
       to_char(updated_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS updated_at`,
    [input.name, input.apiKeyHash],
  );

  const row = result.rows[0];
  if (row === undefined) {
    throw new Error("Failed to insert tenant row");
  }

  return {
    id: row.id,
    name: row.name,
    status: row.status,
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  };
}

export async function findTenantByApiKeyHash(
  db: Queryable,
  apiKeyHash: string,
): Promise<TenantAuthRecord | null> {
  const result = await db.query<TenantAuthRow>(
    `SELECT id, name, status
     FROM tenants
     WHERE api_key_hash = $1`,
    [apiKeyHash],
  );

  const row = result.rows[0];
  if (row === undefined) {
    return null;
  }

  return {
    id: row.id,
    name: row.name,
    status: row.status,
  };
}
