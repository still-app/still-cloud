-- Creem one-time lifetime checkout and webhook idempotency tables.
-- Coexists cleanly alongside Paddle billing tables and shared billing_lifetime_grants.

ALTER TABLE billing_lifetime_grants
    ADD COLUMN IF NOT EXISTS provider TEXT NOT NULL DEFAULT 'paddle';

CREATE TABLE IF NOT EXISTS creem_checkouts (
    id UUID PRIMARY KEY,
    user_id TEXT NOT NULL REFERENCES cloud_users(id) ON DELETE CASCADE,
    product_id TEXT NOT NULL,
    creem_checkout_id TEXT UNIQUE,
    creem_order_id TEXT UNIQUE,
    creem_customer_id TEXT,
    checkout_url TEXT,
    status TEXT NOT NULL DEFAULT 'open'
        CHECK (status IN ('open', 'completed', 'refunded', 'disputed', 'expired')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS creem_checkouts_user_idx
    ON creem_checkouts (user_id, updated_at DESC);

CREATE TABLE IF NOT EXISTS creem_webhook_events (
    id TEXT PRIMARY KEY,
    event_type TEXT NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
