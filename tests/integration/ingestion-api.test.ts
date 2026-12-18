import { readFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  afterAll,
  beforeAll,
  describe,
  expect,
  it,
} from "vitest";
import {
  PostgreSqlContainer,
  type StartedPostgreSqlContainer,
} from "@testcontainers/postgresql";
import { buildApp } from "../../apps/ingestion-api/src/app.js";
import type { IngestionApiConfig } from "../../apps/ingestion-api/src/config.js";
import {
  createEndpointResponseSchema,
  createTenantResponseSchema,
  endpointPublicSchema,
  eventWithSummaryResponseSchema,
  ingestEventResponseSchema,
  listEndpointsResponseSchema,
  parseTraceparent,
  problemDetailsSchema,
  webhookOutboxEnvelopeSchema,
} from "../../modules/contracts/src/index.js";
import {
  createPool,
  type Pool,
} from "../../modules/persistence/src/index.js";

const CURRENT_DIR = path.dirname(fileURLToPath(import.meta.url));
const MIGRATIONS_DIR = path.resolve(
  CURRENT_DIR,
  "../../modules/persistence/src/db/migrations",
);

const MIGRATION_FILES = [
  "V001__tenants_endpoints.sql",
  "V002__events_outbox.sql",
  "V003__delivery_attempts_dlq.sql",
] as const;

const TEST_ADMIN_KEY = "test-admin-secret-key-0123456789";
const TEST_ENCRYPTION_KEY_HEX =
  "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

function assertProblemResponse(
  headers: Record<string, unknown>,
  body: string,
  expectedStatus: number,
  expectedCode: string,
) {
  const contentType = headers["content-type"];
  expect(typeof contentType).toBe("string");
  expect(String(contentType).startsWith("application/problem+json")).toBe(true);

  const parsed = problemDetailsSchema.parse(JSON.parse(body));
  expect(parsed.status).toBe(expectedStatus);
  expect(parsed.code).toBe(expectedCode);
  return parsed;
}

describe("Ingestion API integration (PostgreSQL Testcontainers)", () => {
  let container: StartedPostgreSqlContainer;
  let pool: Pool;
  let app: ReturnType<typeof buildApp>;

  async function createTestTenant(name: string): Promise<{
    id: string;
    apiKey: string;
  }> {
    const res = await app.inject({
      method: "POST",
      url: "/admin/tenants",
      headers: {
        "x-admin-key": TEST_ADMIN_KEY,
        "content-type": "application/json",
      },
      payload: { name },
    });
    expect(res.statusCode).toBe(201);
    const body = createTenantResponseSchema.parse(res.json());
    return { id: body.id, apiKey: body.apiKey };
  }

  async function createTestEndpoint(
    apiKey: string,
    payload: {
      url: string;
      eventTypes: string[];
      description?: string;
      maxAttempts?: number;
    },
  ) {
    const res = await app.inject({
      method: "POST",
      url: "/endpoints",
      headers: {
        "x-api-key": apiKey,
        "content-type": "application/json",
      },
      payload,
    });
    expect(res.statusCode).toBe(201);
    return createEndpointResponseSchema.parse(res.json());
  }

  beforeAll(async () => {
    container = await new PostgreSqlContainer("postgres:16-alpine")
      .withDatabase("hookgrid_test")
      .withUsername("hookgrid")
      .withPassword("hookgrid_test_pass")
      .start();

    const connectionString = container.getConnectionUri();
    pool = createPool({
      connectionString,
      maxConnections: 15,
    });

    for (const fileName of MIGRATION_FILES) {
      const sql = await readFile(path.join(MIGRATIONS_DIR, fileName), "utf8");
      await pool.query(sql);
    }

    const config: IngestionApiConfig = {
      port: 0,
      host: "127.0.0.1",
      logLevel: "silent",
      databaseUrl: connectionString,
      adminApiKey: TEST_ADMIN_KEY,
      secretEncryptionKey: Buffer.from(TEST_ENCRYPTION_KEY_HEX, "hex"),
      bodyLimitBytes: 262_144,
      dbPoolMax: 15,
    };

    app = buildApp({ pool, config, logger: false });
    await app.ready();
  });

  afterAll(async () => {
    if (app !== undefined) {
      await app.close();
    }
    if (pool !== undefined) {
      await pool.end();
    }
    if (container !== undefined) {
      await container.stop();
    }
  });

  it("1. responds 200 on GET /healthz and GET /readyz", async () => {
    const health = await app.inject({ method: "GET", url: "/healthz" });
    expect(health.statusCode).toBe(200);
    expect(health.json()).toEqual({
      status: "ok",
      service: "ingestion-api",
      initialEventStatus: "PENDING",
    });

    const ready = await app.inject({ method: "GET", url: "/readyz" });
    expect(ready.statusCode).toBe(200);
    expect(ready.json()).toEqual({ status: "ready" });
  });

  it("2. enforces X-Admin-Key on POST /admin/tenants and stores only api_key_hash", async () => {
    const missingAuth = await app.inject({
      method: "POST",
      url: "/admin/tenants",
      headers: { "content-type": "application/json" },
      payload: { name: "Unauthorized Corp" },
    });
    expect(missingAuth.statusCode).toBe(401);
    assertProblemResponse(
      missingAuth.headers,
      missingAuth.body,
      401,
      "UNAUTHORIZED",
    );

    const wrongAuth = await app.inject({
      method: "POST",
      url: "/admin/tenants",
      headers: {
        "x-admin-key": "wrong-admin-key-value",
        "content-type": "application/json",
      },
      payload: { name: "Wrong Key Corp" },
    });
    expect(wrongAuth.statusCode).toBe(401);
    assertProblemResponse(
      wrongAuth.headers,
      wrongAuth.body,
      401,
      "UNAUTHORIZED",
    );

    const created = await app.inject({
      method: "POST",
      url: "/admin/tenants",
      headers: {
        "x-admin-key": TEST_ADMIN_KEY,
        "content-type": "application/json",
      },
      payload: { name: "Acme Corp" },
    });
    expect(created.statusCode).toBe(201);
    const body = createTenantResponseSchema.parse(created.json());
    expect(body.apiKey.startsWith("hg_live_")).toBe(true);
    expect(body.status).toBe("ACTIVE");

    const dbRow = await pool.query<{ api_key_hash: string }>(
      "SELECT api_key_hash FROM tenants WHERE id = $1",
      [body.id],
    );
    expect(dbRow.rowCount).toBe(1);
    const storedHash = dbRow.rows[0]?.api_key_hash;
    expect(storedHash).toBeDefined();
    expect(storedHash).not.toBe(body.apiKey);
    expect(storedHash).toMatch(/^[0-9a-f]{64}$/);
  });

  it("3. supports endpoint CRUD, cursor pagination, encrypted secrets, and cross-tenant isolation", async () => {
    const tenantA = await createTestTenant("Tenant A");
    const tenantB = await createTestTenant("Tenant B");

    const ep1 = await createTestEndpoint(tenantA.apiKey, {
      url: "https://a.example.com/hook-1",
      eventTypes: ["order.created", "order.created"],
      description: "First endpoint",
    });
    const ep2 = await createTestEndpoint(tenantA.apiKey, {
      url: "https://a.example.com/hook-2",
      eventTypes: ["order.paid"],
    });
    const ep3 = await createTestEndpoint(tenantA.apiKey, {
      url: "https://a.example.com/hook-3",
      eventTypes: ["order.refunded"],
    });

    expect(ep1.eventTypes).toEqual(["order.created"]);
    expect(ep1.signingSecret.startsWith("whsec_")).toBe(true);

    const secretCheck = await pool.query<{ signing_secret_encrypted: string }>(
      "SELECT signing_secret_encrypted FROM endpoints WHERE id = $1",
      [ep1.id],
    );
    const encrypted = secretCheck.rows[0]?.signing_secret_encrypted;
    expect(encrypted).toBeDefined();
    expect(encrypted?.startsWith("v1:")).toBe(true);
    expect(encrypted).not.toBe(ep1.signingSecret);
    expect(encrypted).not.toContain(ep1.signingSecret);

    // Cursor pagination: page 1 (limit=2) -> page 2 (remaining 1)
    const page1Res = await app.inject({
      method: "GET",
      url: "/endpoints?limit=2",
      headers: { "x-api-key": tenantA.apiKey },
    });
    expect(page1Res.statusCode).toBe(200);
    const page1 = listEndpointsResponseSchema.parse(page1Res.json());
    expect(page1.items).toHaveLength(2);
    expect(page1.nextCursor).not.toBeNull();
    for (const item of page1.items) {
      expect("signingSecret" in item).toBe(false);
      expect("signingSecretEncrypted" in item).toBe(false);
    }

    const page2Res = await app.inject({
      method: "GET",
      url: `/endpoints?limit=2&cursor=${encodeURIComponent(page1.nextCursor ?? "")}`,
      headers: { "x-api-key": tenantA.apiKey },
    });
    expect(page2Res.statusCode).toBe(200);
    const page2 = listEndpointsResponseSchema.parse(page2Res.json());
    expect(page2.items).toHaveLength(1);
    expect(page2.nextCursor).toBeNull();

    const returnedIds = new Set([
      ...page1.items.map((i) => i.id),
      ...page2.items.map((i) => i.id),
    ]);
    expect(returnedIds).toEqual(new Set([ep1.id, ep2.id, ep3.id]));

    // Detail endpoint omits secret
    const detailRes = await app.inject({
      method: "GET",
      url: `/endpoints/${ep1.id}`,
      headers: { "x-api-key": tenantA.apiKey },
    });
    expect(detailRes.statusCode).toBe(200);
    const detailJson: unknown = detailRes.json();
    expect(detailJson).not.toHaveProperty("signingSecret");
    expect(detailJson).not.toHaveProperty("signingSecretEncrypted");
    expect(endpointPublicSchema.parse(detailJson).id).toBe(ep1.id);

    // PATCH updates status and eventTypes
    const patchRes = await app.inject({
      method: "PATCH",
      url: `/endpoints/${ep1.id}`,
      headers: {
        "x-api-key": tenantA.apiKey,
        "content-type": "application/json",
      },
      payload: {
        status: "PAUSED",
        eventTypes: ["order.created", "order.cancelled"],
      },
    });
    expect(patchRes.statusCode).toBe(200);
    const patched = endpointPublicSchema.parse(patchRes.json());
    expect(patched.status).toBe("PAUSED");
    expect(patched.eventTypes).toEqual(["order.created", "order.cancelled"]);

    // Cross-tenant isolation: Tenant B receives 404 for Tenant A's endpoint
    const crossGet = await app.inject({
      method: "GET",
      url: `/endpoints/${ep1.id}`,
      headers: { "x-api-key": tenantB.apiKey },
    });
    expect(crossGet.statusCode).toBe(404);
    assertProblemResponse(crossGet.headers, crossGet.body, 404, "NOT_FOUND");

    const crossPatch = await app.inject({
      method: "PATCH",
      url: `/endpoints/${ep1.id}`,
      headers: {
        "x-api-key": tenantB.apiKey,
        "content-type": "application/json",
      },
      payload: { status: "DISABLED" },
    });
    expect(crossPatch.statusCode).toBe(404);
    assertProblemResponse(
      crossPatch.headers,
      crossPatch.body,
      404,
      "NOT_FOUND",
    );
  });

  it("4. fans out POST /events atomically to subscribed ACTIVE endpoints with outbox envelopes", async () => {
    const tenant = await createTestTenant("Fanout Tenant");
    const sub1 = await createTestEndpoint(tenant.apiKey, {
      url: "https://fanout.example.com/sub-1",
      eventTypes: ["payment.captured", "payment.failed"],
      maxAttempts: 6,
    });
    const sub2 = await createTestEndpoint(tenant.apiKey, {
      url: "https://fanout.example.com/sub-2",
      eventTypes: ["payment.captured"],
      maxAttempts: 4,
    });
    await createTestEndpoint(tenant.apiKey, {
      url: "https://fanout.example.com/unsubscribed",
      eventTypes: ["user.deleted"],
    });

    const incomingTraceparent =
      "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    const res = await app.inject({
      method: "POST",
      url: "/events",
      headers: {
        "x-api-key": tenant.apiKey,
        "content-type": "application/json",
        traceparent: incomingTraceparent,
        "idempotency-key": "fanout-key-001",
      },
      payload: {
        eventType: "payment.captured",
        payload: { paymentId: "pay_123", amount: 5000 },
      },
    });

    expect(res.statusCode).toBe(202);
    expect(res.headers["idempotency-replayed"]).toBe("false");
    expect(res.headers.traceparent).toBe(incomingTraceparent);

    const body = ingestEventResponseSchema.parse(res.json());
    expect(body.deliveryCount).toBe(2);
    expect(body.replayed).toBe(false);
    expect(body.traceId).toBe("4bf92f3577b34da6a3ce929d0e0e4736");

    const eventRows = await pool.query<{
      id: string;
      traceparent: string;
    }>("SELECT id, traceparent FROM events WHERE id = $1", [body.eventId]);
    expect(eventRows.rowCount).toBe(1);
    expect(eventRows.rows[0]?.traceparent).toBe(incomingTraceparent);

    const deliveryRows = await pool.query<{
      id: string;
      endpoint_id: string;
      status: string;
      max_attempts: number;
    }>(
      "SELECT id, endpoint_id, status, max_attempts FROM deliveries WHERE event_id = $1",
      [body.eventId],
    );
    expect(deliveryRows.rowCount).toBe(2);
    expect(deliveryRows.rows.every((d) => d.status === "PENDING")).toBe(true);
    const deliveryByEndpoint = new Map(
      deliveryRows.rows.map((d) => [d.endpoint_id, d]),
    );
    expect(deliveryByEndpoint.get(sub1.id)?.max_attempts).toBe(6);
    expect(deliveryByEndpoint.get(sub2.id)?.max_attempts).toBe(4);

    const outboxRows = await pool.query<{
      delivery_id: string;
      topic: string;
      message_key: string;
      status: string;
      traceparent: string;
      headers: Record<string, unknown>;
      payload: Record<string, unknown>;
    }>(
      `SELECT delivery_id, topic, message_key, status, traceparent, headers, payload
       FROM outbox
       WHERE event_id = $1`,
      [body.eventId],
    );
    expect(outboxRows.rowCount).toBe(2);

    for (const row of outboxRows.rows) {
      expect(row.status).toBe("PENDING");
      expect(row.topic).toBe("webhooks.fresh");
      expect(row.traceparent).toBe(incomingTraceparent);

      const matchedDelivery = deliveryByEndpoint.get(row.message_key);
      expect(matchedDelivery).toBeDefined();
      expect(row.delivery_id).toBe(matchedDelivery?.id);

      expect(row.headers).toEqual({
        event_id: body.eventId,
        delivery_id: row.delivery_id,
        tenant_id: tenant.id,
        event_type: "payment.captured",
        traceparent: incomingTraceparent,
      });

      const envelope = webhookOutboxEnvelopeSchema.parse(row.payload);
      expect(envelope.deliveryId).toBe(row.delivery_id);
      expect(envelope.endpointId).toBe(row.message_key);
      expect(envelope.data).toEqual({ paymentId: "pay_123", amount: 5000 });

      const serialized =
        JSON.stringify(row.payload) + JSON.stringify(row.headers);
      expect(serialized).not.toContain(sub1.signingSecret);
      expect(serialized).not.toContain(sub2.signingSecret);
      expect(serialized).not.toContain(tenant.apiKey);
    }

    // Verify GET /events/:eventId summary
    const summaryRes = await app.inject({
      method: "GET",
      url: `/events/${body.eventId}`,
      headers: { "x-api-key": tenant.apiKey },
    });
    expect(summaryRes.statusCode).toBe(200);
    const summary = eventWithSummaryResponseSchema.parse(summaryRes.json());
    expect(summary.id).toBe(body.eventId);
    expect(summary.deliverySummary).toEqual({
      PENDING: 2,
      ENQUEUED: 0,
      DELIVERING: 0,
      SUCCEEDED: 0,
      RETRY_SCHEDULED: 0,
      DLQ: 0,
    });
  });

  it("5. accepts POST /events with 0 subscribed endpoints and creates 0 deliveries/outbox rows", async () => {
    const tenant = await createTestTenant("No Sub Tenant");

    const res = await app.inject({
      method: "POST",
      url: "/events",
      headers: {
        "x-api-key": tenant.apiKey,
        "content-type": "application/json",
      },
      payload: {
        eventType: "orphan.event",
        payload: { hello: "world" },
      },
    });

    expect(res.statusCode).toBe(202);
    const body = ingestEventResponseSchema.parse(res.json());
    expect(body.deliveryCount).toBe(0);
    expect(body.replayed).toBe(false);

    const eventsCount = await pool.query<{ count: number }>(
      "SELECT COUNT(*)::int AS count FROM events WHERE id = $1",
      [body.eventId],
    );
    const deliveriesCount = await pool.query<{ count: number }>(
      "SELECT COUNT(*)::int AS count FROM deliveries WHERE event_id = $1",
      [body.eventId],
    );
    const outboxCount = await pool.query<{ count: number }>(
      "SELECT COUNT(*)::int AS count FROM outbox WHERE event_id = $1",
      [body.eventId],
    );

    expect(eventsCount.rows[0]?.count).toBe(1);
    expect(deliveriesCount.rows[0]?.count).toBe(0);
    expect(outboxCount.rows[0]?.count).toBe(0);
  });

  it("6. replays idempotent POST /events when payload has different key order", async () => {
    const tenant = await createTestTenant("Idem Replay Tenant");
    await createTestEndpoint(tenant.apiKey, {
      url: "https://idem.example.com/hook",
      eventTypes: ["order.updated"],
    });

    const first = await app.inject({
      method: "POST",
      url: "/events",
      headers: {
        "x-api-key": tenant.apiKey,
        "content-type": "application/json",
        "idempotency-key": "idem-order-key-1",
      },
      payload: {
        eventType: "order.updated",
        payload: { b: 2, a: 1, nested: { y: true, x: "ok" } },
      },
    });
    expect(first.statusCode).toBe(202);
    expect(first.headers["idempotency-replayed"]).toBe("false");
    const firstBody = ingestEventResponseSchema.parse(first.json());

    const second = await app.inject({
      method: "POST",
      url: "/events",
      headers: {
        "x-api-key": tenant.apiKey,
        "content-type": "application/json",
        "idempotency-key": "idem-order-key-1",
      },
      payload: {
        eventType: "order.updated",
        payload: { nested: { x: "ok", y: true }, a: 1, b: 2 },
      },
    });
    expect(second.statusCode).toBe(202);
    expect(second.headers["idempotency-replayed"]).toBe("true");
    const secondBody = ingestEventResponseSchema.parse(second.json());

    expect(secondBody.eventId).toBe(firstBody.eventId);
    expect(secondBody.deliveryCount).toBe(1);
    expect(secondBody.replayed).toBe(true);

    const outboxCount = await pool.query<{ count: number }>(
      "SELECT COUNT(*)::int AS count FROM outbox WHERE tenant_id = $1",
      [tenant.id],
    );
    expect(outboxCount.rows[0]?.count).toBe(1);
  });

  it("7. returns 409 IDEMPOTENCY_CONFLICT when Idempotency-Key is reused with different payload or eventType", async () => {
    const tenant = await createTestTenant("Idem Conflict Tenant");
    await createTestEndpoint(tenant.apiKey, {
      url: "https://conflict.example.com/hook",
      eventTypes: ["invoice.created", "invoice.voided"],
    });

    const first = await app.inject({
      method: "POST",
      url: "/events",
      headers: {
        "x-api-key": tenant.apiKey,
        "content-type": "application/json",
        "idempotency-key": "idem-conflict-key",
      },
      payload: {
        eventType: "invoice.created",
        payload: { amount: 100 },
      },
    });
    expect(first.statusCode).toBe(202);

    const diffPayload = await app.inject({
      method: "POST",
      url: "/events",
      headers: {
        "x-api-key": tenant.apiKey,
        "content-type": "application/json",
        "idempotency-key": "idem-conflict-key",
      },
      payload: {
        eventType: "invoice.created",
        payload: { amount: 999 },
      },
    });
    expect(diffPayload.statusCode).toBe(409);
    assertProblemResponse(
      diffPayload.headers,
      diffPayload.body,
      409,
      "IDEMPOTENCY_CONFLICT",
    );

    const diffEventType = await app.inject({
      method: "POST",
      url: "/events",
      headers: {
        "x-api-key": tenant.apiKey,
        "content-type": "application/json",
        "idempotency-key": "idem-conflict-key",
      },
      payload: {
        eventType: "invoice.voided",
        payload: { amount: 100 },
      },
    });
    expect(diffEventType.statusCode).toBe(409);
    assertProblemResponse(
      diffEventType.headers,
      diffEventType.body,
      409,
      "IDEMPOTENCY_CONFLICT",
    );

    const eventCount = await pool.query<{ count: number }>(
      "SELECT COUNT(*)::int AS count FROM events WHERE tenant_id = $1",
      [tenant.id],
    );
    const outboxCount = await pool.query<{ count: number }>(
      "SELECT COUNT(*)::int AS count FROM outbox WHERE tenant_id = $1",
      [tenant.id],
    );
    expect(eventCount.rows[0]?.count).toBe(1);
    expect(outboxCount.rows[0]?.count).toBe(1);
  });

  it("8. handles 10 concurrent POST /events with identical Idempotency-Key cleanly", async () => {
    const tenant = await createTestTenant("Concurrent Tenant");
    await createTestEndpoint(tenant.apiKey, {
      url: "https://race.example.com/hook-1",
      eventTypes: ["race.event"],
    });
    await createTestEndpoint(tenant.apiKey, {
      url: "https://race.example.com/hook-2",
      eventTypes: ["race.event"],
    });

    const responses = await Promise.all(
      Array.from({ length: 10 }, () =>
        app.inject({
          method: "POST",
          url: "/events",
          headers: {
            "x-api-key": tenant.apiKey,
            "content-type": "application/json",
            "idempotency-key": "concurrent-key-999",
          },
          payload: {
            eventType: "race.event",
            payload: { seq: 1, ok: true },
          },
        }),
      ),
    );

    const eventIds = new Set<string>();
    let createdCount = 0;
    let replayedCount = 0;

    for (const res of responses) {
      expect(res.statusCode).toBe(202);
      const parsed = ingestEventResponseSchema.parse(res.json());
      eventIds.add(parsed.eventId);
      expect(parsed.deliveryCount).toBe(2);
      if (parsed.replayed) {
        replayedCount += 1;
      } else {
        createdCount += 1;
      }
    }

    expect(eventIds.size).toBe(1);
    expect(createdCount).toBe(1);
    expect(replayedCount).toBe(9);

    const eventsCount = await pool.query<{ count: number }>(
      "SELECT COUNT(*)::int AS count FROM events WHERE tenant_id = $1",
      [tenant.id],
    );
    const deliveriesCount = await pool.query<{ count: number }>(
      "SELECT COUNT(*)::int AS count FROM deliveries WHERE tenant_id = $1",
      [tenant.id],
    );
    const outboxCount = await pool.query<{ count: number }>(
      "SELECT COUNT(*)::int AS count FROM outbox WHERE tenant_id = $1",
      [tenant.id],
    );
    expect(eventsCount.rows[0]?.count).toBe(1);
    expect(deliveriesCount.rows[0]?.count).toBe(2);
    expect(outboxCount.rows[0]?.count).toBe(2);
  });

  it("9. rolls back events, deliveries, and outbox atomically when outbox INSERT fails", async () => {
    const tenant = await createTestTenant("Rollback Tenant");
    await createTestEndpoint(tenant.apiKey, {
      url: "https://rollback.example.com/hook",
      eventTypes: ["rollback.test"],
    });

    await pool.query(`
      CREATE OR REPLACE FUNCTION test_fail_outbox_insert()
      RETURNS trigger AS $$
      BEGIN
        RAISE EXCEPTION 'simulated_outbox_write_failure_sql_detail';
      END;
      $$ LANGUAGE plpgsql;
    `);
    await pool.query(`
      CREATE TRIGGER trg_test_fail_outbox_insert
      BEFORE INSERT ON outbox
      FOR EACH ROW
      EXECUTE FUNCTION test_fail_outbox_insert();
    `);

    try {
      const res = await app.inject({
        method: "POST",
        url: "/events",
        headers: {
          "x-api-key": tenant.apiKey,
          "content-type": "application/json",
          "idempotency-key": "rollback-key-1",
        },
        payload: {
          eventType: "rollback.test",
          payload: { attempt: 1 },
        },
      });

      expect(res.statusCode).toBe(500);
      const problem = assertProblemResponse(
        res.headers,
        res.body,
        500,
        "INTERNAL_ERROR",
      );
      expect(problem.detail).not.toContain("simulated_outbox_write_failure");
      expect(res.body).not.toContain("simulated_outbox_write_failure");

      const eventsCount = await pool.query<{ count: number }>(
        "SELECT COUNT(*)::int AS count FROM events WHERE tenant_id = $1",
        [tenant.id],
      );
      const deliveriesCount = await pool.query<{ count: number }>(
        "SELECT COUNT(*)::int AS count FROM deliveries WHERE tenant_id = $1",
        [tenant.id],
      );
      const outboxCount = await pool.query<{ count: number }>(
        "SELECT COUNT(*)::int AS count FROM outbox WHERE tenant_id = $1",
        [tenant.id],
      );
      expect(eventsCount.rows[0]?.count).toBe(0);
      expect(deliveriesCount.rows[0]?.count).toBe(0);
      expect(outboxCount.rows[0]?.count).toBe(0);
    } finally {
      await pool.query(
        "DROP TRIGGER IF EXISTS trg_test_fail_outbox_insert ON outbox",
      );
      await pool.query("DROP FUNCTION IF EXISTS test_fail_outbox_insert()");
    }
  });

  it("10. returns RFC 9457 Problem Details for auth, malformed JSON, invalid payload, bad Idempotency-Key, and 404", async () => {
    const tenant = await createTestTenant("Errors Tenant");

    const noApiKey = await app.inject({
      method: "POST",
      url: "/events",
      headers: { "content-type": "application/json" },
      payload: { eventType: "x.y", payload: {} },
    });
    expect(noApiKey.statusCode).toBe(401);
    assertProblemResponse(
      noApiKey.headers,
      noApiKey.body,
      401,
      "UNAUTHORIZED",
    );

    const malformedJson = await app.inject({
      method: "POST",
      url: "/events",
      headers: {
        "x-api-key": tenant.apiKey,
        "content-type": "application/json",
      },
      payload: "{not valid json",
    });
    expect(malformedJson.statusCode).toBe(400);
    assertProblemResponse(
      malformedJson.headers,
      malformedJson.body,
      400,
      "VALIDATION_ERROR",
    );

    const arrayPayload = await app.inject({
      method: "POST",
      url: "/events",
      headers: {
        "x-api-key": tenant.apiKey,
        "content-type": "application/json",
      },
      payload: { eventType: "x.y", payload: [1, 2, 3] },
    });
    expect(arrayPayload.statusCode).toBe(400);
    assertProblemResponse(
      arrayPayload.headers,
      arrayPayload.body,
      400,
      "VALIDATION_ERROR",
    );

    const badIdemKey = await app.inject({
      method: "POST",
      url: "/events",
      headers: {
        "x-api-key": tenant.apiKey,
        "content-type": "application/json",
        "idempotency-key": "invalid key with space",
      },
      payload: { eventType: "x.y", payload: { ok: true } },
    });
    expect(badIdemKey.statusCode).toBe(400);
    assertProblemResponse(
      badIdemKey.headers,
      badIdemKey.body,
      400,
      "VALIDATION_ERROR",
    );

    const notFound = await app.inject({
      method: "GET",
      url: "/does-not-exist",
    });
    expect(notFound.statusCode).toBe(404);
    assertProblemResponse(notFound.headers, notFound.body, 404, "NOT_FOUND");
  });

  it("11. replaces malformed traceparent with a newly generated valid W3C traceparent", async () => {
    const tenant = await createTestTenant("Traceparent Tenant");

    const res = await app.inject({
      method: "POST",
      url: "/events",
      headers: {
        "x-api-key": tenant.apiKey,
        "content-type": "application/json",
        traceparent: "invalid-traceparent-value",
      },
      payload: {
        eventType: "trace.test",
        payload: { ok: true },
      },
    });

    expect(res.statusCode).toBe(202);
    const body = ingestEventResponseSchema.parse(res.json());
    const responseHeader = String(res.headers.traceparent);
    const parsedHeader = parseTraceparent(responseHeader);
    expect(parsedHeader).not.toBeNull();
    expect(parsedHeader?.traceId).toBe(body.traceId);

    const row = await pool.query<{ traceparent: string | null }>(
      "SELECT traceparent FROM events WHERE id = $1",
      [body.eventId],
    );
    const stored = row.rows[0]?.traceparent ?? undefined;
    expect(stored).toBe(responseHeader);
    expect(parseTraceparent(stored)).not.toBeNull();
  });

  it("12. uses idx_endpoints_event_types_gin in EXPLAIN for endpoint matching query", async () => {
    const tenant = await createTestTenant("GIN Plan Tenant");
    await createTestEndpoint(tenant.apiKey, {
      url: "https://gin.example.com/hook",
      eventTypes: ["gin.checked"],
    });

    // Seed enough non-matching endpoints for the same tenant so the planner
    // prefers the GIN index over scanning only idx_endpoints_tenant_active.
    await pool.query(
      `INSERT INTO endpoints (tenant_id, url, event_types, signing_secret_encrypted)
       SELECT
         $1::uuid,
         'https://gin.example.com/other/' || g,
         ARRAY['other.event.' || g]::text[],
         'v1:dummy:dummy:dummy'
       FROM generate_series(1, 150) AS g`,
      [tenant.id],
    );
    await pool.query("ANALYZE endpoints");

    const client = await pool.connect();
    try {
      await client.query("BEGIN");
      await client.query("SET LOCAL enable_seqscan = off");
      const explain = await client.query<{ "QUERY PLAN": string }>(
        `EXPLAIN (FORMAT TEXT)
         SELECT id, max_attempts
         FROM endpoints
         WHERE tenant_id = $1
           AND status = 'ACTIVE'
           AND event_types @> ARRAY[$2]::text[]`,
        [tenant.id, "gin.checked"],
      );
      await client.query("ROLLBACK");

      const planText = explain.rows.map((r) => r["QUERY PLAN"]).join("\n");
      expect(planText).toContain("idx_endpoints_event_types_gin");
    } finally {
      client.release();
    }
  });
});
