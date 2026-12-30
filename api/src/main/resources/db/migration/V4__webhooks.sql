-- This migration adds tenant-scoped webhook subscriptions and durable delivery state.
CREATE TABLE webhook_endpoints (
    id UUID NOT NULL PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    url TEXT NOT NULL,
    event_types JSONB NOT NULL CHECK (jsonb_typeof(event_types) = 'array'),
    encrypted_secret TEXT NOT NULL,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, id)
);

CREATE INDEX webhook_endpoints_enabled_tenant
    ON webhook_endpoints (tenant_id, id)
    WHERE enabled;

CREATE TABLE webhook_deliveries (
    id UUID NOT NULL PRIMARY KEY,
    endpoint_id UUID NOT NULL,
    tenant_id TEXT NOT NULL,
    event_id UUID NOT NULL,
    event_type TEXT NOT NULL,
    event_body TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING', 'IN_PROGRESS', 'DELIVERED', 'DEAD')),
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    delivered_at TIMESTAMPTZ,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_error TEXT,
    lease_token UUID,
    lease_until TIMESTAMPTZ,
    lease_started_at TIMESTAMPTZ,
    UNIQUE (endpoint_id, event_id),
    FOREIGN KEY (tenant_id, endpoint_id) REFERENCES webhook_endpoints (tenant_id, id)
);

CREATE INDEX webhook_deliveries_due
    ON webhook_deliveries (next_attempt_at, created_at)
    WHERE status IN ('PENDING', 'IN_PROGRESS');
CREATE INDEX webhook_deliveries_tenant_endpoint
    ON webhook_deliveries (tenant_id, endpoint_id, created_at DESC);

CREATE TABLE webhook_delivery_attempts (
    id BIGSERIAL PRIMARY KEY,
    delivery_id UUID NOT NULL REFERENCES webhook_deliveries (id),
    attempt_number INTEGER NOT NULL CHECK (attempt_number > 0),
    started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at TIMESTAMPTZ,
    response_status INTEGER,
    error TEXT
);

CREATE INDEX webhook_attempts_by_delivery
    ON webhook_delivery_attempts (delivery_id, attempt_number);
