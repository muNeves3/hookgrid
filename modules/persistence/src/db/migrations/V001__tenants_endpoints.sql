CREATE TABLE tenants (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  name TEXT NOT NULL,
  api_key_hash TEXT NOT NULL UNIQUE,
  status TEXT NOT NULL DEFAULT 'ACTIVE'
    CHECK (status IN ('ACTIVE', 'SUSPENDED')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE endpoints (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
  url TEXT NOT NULL CHECK (url ~ '^https?://'),
  description TEXT,
  event_types TEXT[] NOT NULL CHECK (cardinality(event_types) > 0),
  signing_secret_encrypted TEXT NOT NULL,
  previous_secret_encrypted TEXT,
  previous_secret_expires_at TIMESTAMPTZ,
  rate_limit_rps INTEGER NOT NULL DEFAULT 10 CHECK (rate_limit_rps > 0),
  rate_limit_burst INTEGER NOT NULL DEFAULT 20 CHECK (rate_limit_burst > 0),
  max_concurrency INTEGER NOT NULL DEFAULT 5 CHECK (max_concurrency > 0),
  max_attempts INTEGER NOT NULL DEFAULT 5 CHECK (max_attempts BETWEEN 1 AND 20),
  status TEXT NOT NULL DEFAULT 'ACTIVE'
    CHECK (status IN ('ACTIVE', 'PAUSED', 'DISABLED')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  CONSTRAINT uq_endpoints_id_tenant UNIQUE (id, tenant_id)
);

CREATE INDEX idx_endpoints_tenant_active
  ON endpoints (tenant_id)
  WHERE status = 'ACTIVE';

CREATE INDEX idx_endpoints_event_types_gin
  ON endpoints USING GIN (event_types);
