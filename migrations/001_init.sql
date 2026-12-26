-- Tomato PostgreSQL Schema (Evaluation + Production-aligned Core)

CREATE TABLE IF NOT EXISTS schema_migrations (
    version TEXT PRIMARY KEY,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS users (
    id UUID PRIMARY KEY,
    role TEXT NOT NULL CHECK (role IN ('customer', 'restaurant', 'rider', 'admin')),
    name TEXT NOT NULL,
    email TEXT UNIQUE,
    password_hash TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS restaurants (
    id UUID PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    lat DOUBLE PRECISION NOT NULL,
    lng DOUBLE PRECISION NOT NULL,
    avg_prep_seconds INT NOT NULL DEFAULT 600,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS riders (
    id UUID PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    capacity INT NOT NULL DEFAULT 2 CHECK (capacity >= 1),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Separate from riders capacity records to avoid lock contention with 5s GPS pings.
CREATE TABLE IF NOT EXISTS rider_locations (
    rider_id UUID PRIMARY KEY REFERENCES riders(id) ON DELETE CASCADE,
    lat DOUBLE PRECISION NOT NULL,
    lng DOUBLE PRECISION NOT NULL,
    speed_mps DOUBLE PRECISION NOT NULL DEFAULT 6.1,
    heading DOUBLE PRECISION NOT NULL DEFAULT 0,
    sample_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    is_online BOOLEAN NOT NULL DEFAULT TRUE,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_rider_locations_online_seen
    ON rider_locations (is_online, last_seen_at DESC)
    INCLUDE (lat, lng, speed_mps);

CREATE INDEX IF NOT EXISTS idx_rider_locations_spatial
    ON rider_locations (lat, lng)
    WHERE is_online = TRUE;

CREATE TABLE IF NOT EXISTS orders (
    id UUID PRIMARY KEY,
    customer_id UUID NOT NULL REFERENCES users(id),
    restaurant_id UUID NOT NULL REFERENCES restaurants(id),
    rider_id UUID REFERENCES riders(id),
    status TEXT NOT NULL CHECK (status IN ('PLACED', 'ACCEPTED', 'READY', 'PICKED_UP', 'DELIVERED', 'CANCELLED')),
    payment_status TEXT NOT NULL DEFAULT 'PENDING' CHECK (payment_status IN ('PENDING', 'PAID', 'REFUND_PENDING', 'REFUNDED')),
    total BIGINT NOT NULL CHECK (total > 0),
    items JSONB NOT NULL DEFAULT '[]'::jsonb,
    dropoff_lat DOUBLE PRECISION NOT NULL,
    dropoff_lng DOUBLE PRECISION NOT NULL,
    dropoff_address TEXT NOT NULL DEFAULT '',
    version BIGINT NOT NULL DEFAULT 1,
    promised_eta_seconds INT NOT NULL DEFAULT 1800,
    current_eta_seconds INT,
    eta_quality TEXT NOT NULL DEFAULT 'ESTIMATED',
    surge_multiplier DOUBLE PRECISION NOT NULL DEFAULT 1.0,
    cancel_reason TEXT,
    placed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    paid_at TIMESTAMPTZ,
    accepted_at TIMESTAMPTZ,
    ready_at TIMESTAMPTZ,
    picked_up_at TIMESTAMPTZ,
    delivered_at TIMESTAMPTZ,
    cancelled_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_orders_customer ON orders (customer_id, placed_at DESC);
CREATE INDEX IF NOT EXISTS idx_orders_restaurant ON orders (restaurant_id, status, placed_at DESC);
CREATE INDEX IF NOT EXISTS idx_orders_rider_active ON orders (rider_id, status) WHERE rider_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_orders_ready ON orders (ready_at ASC) WHERE status = 'READY';

CREATE TABLE IF NOT EXISTS idempotency_keys (
    id UUID PRIMARY KEY,
    actor_id UUID NOT NULL,
    endpoint TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status_code INT NOT NULL,
    response_body JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (actor_id, endpoint, idempotency_key)
);

CREATE TABLE IF NOT EXISTS operation_receipts (
    actor_id UUID NOT NULL,
    operation_key TEXT NOT NULL,
    order_id UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    target_status TEXT NOT NULL,
    status_code INT NOT NULL,
    response_body JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (actor_id, operation_key)
);

CREATE TABLE IF NOT EXISTS payment_events (
    id UUID PRIMARY KEY,
    provider_event_id TEXT NOT NULL UNIQUE,
    order_id UUID NOT NULL REFERENCES orders(id),
    event_type TEXT NOT NULL,
    amount BIGINT NOT NULL,
    raw_payload JSONB NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_paid_order
    ON payment_events (order_id)
    WHERE event_type = 'payment.succeeded';

CREATE TABLE IF NOT EXISTS refunds (
    id UUID PRIMARY KEY,
    order_id UUID NOT NULL UNIQUE REFERENCES orders(id),
    refund_operation_id UUID NOT NULL UNIQUE,
    amount BIGINT NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'REFUNDED', 'FAILED')),
    reason TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Both pending offers and confirmed assignments occupy physical rider slots.
CREATE TABLE IF NOT EXISTS dispatch_claims (
    id UUID PRIMARY KEY,
    order_id UUID NOT NULL REFERENCES orders(id),
    rider_id UUID NOT NULL REFERENCES riders(id),
    slot_index INT NOT NULL CHECK (slot_index >= 0),
    status TEXT NOT NULL CHECK (status IN ('OFFERED', 'ACCEPTED', 'EXPIRED', 'REJECTED', 'CANCELLED', 'COMPLETED')),
    generation INT NOT NULL DEFAULT 1,
    batched BOOLEAN NOT NULL DEFAULT FALSE,
    distance_km DOUBLE PRECISION NOT NULL DEFAULT 0,
    offered_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at TIMESTAMPTZ NOT NULL,
    accepted_at TIMESTAMPTZ,
    closed_at TIMESTAMPTZ
);

-- At most one live claim per order at any instant.
CREATE UNIQUE INDEX IF NOT EXISTS uq_live_claim_per_order
    ON dispatch_claims (order_id)
    WHERE status IN ('OFFERED', 'ACCEPTED');

-- At most one live claim per physical rider slot at any instant.
CREATE UNIQUE INDEX IF NOT EXISTS uq_live_claim_per_rider_slot
    ON dispatch_claims (rider_id, slot_index)
    WHERE status IN ('OFFERED', 'ACCEPTED');

CREATE INDEX IF NOT EXISTS idx_dispatch_claims_rider_active
    ON dispatch_claims (rider_id, status, expires_at);

CREATE INDEX IF NOT EXISTS idx_dispatch_claims_order_hist
    ON dispatch_claims (order_id, offered_at DESC);

CREATE TABLE IF NOT EXISTS dispatch_jobs (
    id UUID PRIMARY KEY,
    order_id UUID NOT NULL UNIQUE REFERENCES orders(id) ON DELETE CASCADE,
    status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'DONE', 'CANCELLED')),
    priority DOUBLE PRECISION NOT NULL DEFAULT 0,
    attempts INT NOT NULL DEFAULT 0,
    generation INT NOT NULL DEFAULT 1,
    available_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    locked_until TIMESTAMPTZ,
    locked_by TEXT,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_dispatch_jobs_due
    ON dispatch_jobs (priority DESC, available_at ASC)
    WHERE status = 'PENDING';

CREATE TABLE IF NOT EXISTS order_events (
    id BIGSERIAL PRIMARY KEY,
    event_id UUID NOT NULL UNIQUE,
    order_id UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    order_version BIGINT NOT NULL,
    event_type TEXT NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_order_events_order
    ON order_events (order_id, id ASC);
