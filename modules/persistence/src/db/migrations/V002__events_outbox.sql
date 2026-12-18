CREATE TABLE events (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id UUID NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
  event_type TEXT NOT NULL,
  idempotency_key TEXT,
  payload JSONB NOT NULL,
  payload_hash TEXT NOT NULL,
  traceparent TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  CONSTRAINT uq_events_id_tenant UNIQUE (id, tenant_id)
);

CREATE UNIQUE INDEX uq_events_tenant_idempotency
  ON events (tenant_id, idempotency_key)
  WHERE idempotency_key IS NOT NULL;

CREATE INDEX idx_events_tenant_created
  ON events (tenant_id, created_at DESC);

CREATE TABLE outbox (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id UUID NOT NULL,
  event_id UUID NOT NULL,
  topic TEXT NOT NULL DEFAULT 'webhooks.fresh'
    CHECK (topic IN ('webhooks.fresh', 'webhooks.retry', 'webhooks.dlq')),
  message_key TEXT NOT NULL,
  headers JSONB NOT NULL DEFAULT '{}'::jsonb,
  payload JSONB NOT NULL,
  traceparent TEXT,
  status TEXT NOT NULL DEFAULT 'PENDING'
    CHECK (status IN ('PENDING', 'ENQUEUED', 'FAILED')),
  attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
  next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  last_error TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  published_at TIMESTAMPTZ,
  CONSTRAINT fk_outbox_event_tenant
    FOREIGN KEY (event_id, tenant_id)
    REFERENCES events (id, tenant_id)
    ON DELETE CASCADE
);

CREATE INDEX idx_outbox_pending_poll
  ON outbox (next_attempt_at, created_at)
  WHERE status = 'PENDING';

CREATE INDEX idx_outbox_event_id
  ON outbox (event_id);
