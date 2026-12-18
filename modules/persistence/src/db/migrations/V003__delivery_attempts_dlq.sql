CREATE TABLE deliveries (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id UUID NOT NULL,
  event_id UUID NOT NULL,
  endpoint_id UUID NOT NULL,
  status TEXT NOT NULL DEFAULT 'PENDING'
    CHECK (status IN ('PENDING', 'ENQUEUED', 'DELIVERING', 'SUCCEEDED', 'RETRY_SCHEDULED', 'DLQ')),
  attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
  max_attempts INTEGER NOT NULL CHECK (max_attempts BETWEEN 1 AND 20),
  next_attempt_at TIMESTAMPTZ,
  last_http_status INTEGER,
  last_error_code TEXT,
  delivered_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  CONSTRAINT uq_deliveries_event_endpoint UNIQUE (event_id, endpoint_id),
  CONSTRAINT fk_deliveries_event_tenant
    FOREIGN KEY (event_id, tenant_id)
    REFERENCES events (id, tenant_id)
    ON DELETE CASCADE,
  CONSTRAINT fk_deliveries_endpoint_tenant
    FOREIGN KEY (endpoint_id, tenant_id)
    REFERENCES endpoints (id, tenant_id)
    ON DELETE RESTRICT
);

CREATE INDEX idx_deliveries_retry_poll
  ON deliveries (next_attempt_at)
  WHERE status = 'RETRY_SCHEDULED';

CREATE INDEX idx_deliveries_dlq_cursor
  ON deliveries (tenant_id, updated_at DESC, id DESC)
  WHERE status = 'DLQ';

CREATE INDEX idx_deliveries_endpoint_recent
  ON deliveries (endpoint_id, created_at DESC, id DESC);

CREATE TABLE delivery_attempts (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id UUID NOT NULL,
  delivery_id UUID NOT NULL REFERENCES deliveries(id) ON DELETE CASCADE,
  attempt_number INTEGER NOT NULL CHECK (attempt_number > 0),
  request_timestamp TIMESTAMPTZ NOT NULL DEFAULT now(),
  response_status INTEGER,
  latency_ms INTEGER CHECK (latency_ms IS NULL OR latency_ms >= 0),
  outcome TEXT NOT NULL CHECK (outcome IN (
    'SUCCEEDED',
    'RETRYABLE_ERROR',
    'PERMANENT_ERROR',
    'TIMEOUT',
    'CIRCUIT_OPEN',
    'SSRF_BLOCKED',
    'RATE_LIMITED'
  )),
  error_message TEXT,
  response_body_excerpt TEXT,
  trace_id TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  CONSTRAINT uq_attempts_delivery_number UNIQUE (delivery_id, attempt_number)
);

CREATE INDEX idx_attempts_delivery_id
  ON delivery_attempts (delivery_id, attempt_number DESC);

CREATE TABLE dlq_replays (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id UUID NOT NULL,
  delivery_id UUID NOT NULL REFERENCES deliveries(id) ON DELETE CASCADE,
  requested_by TEXT NOT NULL,
  reason TEXT,
  previous_attempt_count INTEGER NOT NULL CHECK (previous_attempt_count >= 0),
  requested_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_dlq_replays_delivery
  ON dlq_replays (delivery_id, requested_at DESC);

ALTER TABLE outbox
  ADD COLUMN delivery_id UUID REFERENCES deliveries(id) ON DELETE CASCADE;

CREATE INDEX idx_outbox_delivery_id
  ON outbox (delivery_id)
  WHERE delivery_id IS NOT NULL;
