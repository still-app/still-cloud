CREATE TABLE billing_checkouts (
    id UUID PRIMARY KEY,
    user_id TEXT NOT NULL REFERENCES cloud_users(id) ON DELETE CASCADE,
    transaction_id TEXT UNIQUE,
    checkout_url TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX billing_checkouts_user_idx ON billing_checkouts(user_id, created_at DESC);

CREATE TABLE billing_subscriptions (
    id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL REFERENCES cloud_users(id) ON DELETE CASCADE,
    customer_id TEXT NOT NULL,
    status TEXT NOT NULL,
    eligible BOOLEAN NOT NULL,
    valid_until TIMESTAMPTZ,
    provider_updated_at TIMESTAMPTZ NOT NULL,
    checked_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX billing_subscriptions_user_idx ON billing_subscriptions(user_id);

-- Keep only routing fields, never a raw webhook containing billing details.
CREATE TABLE billing_events (
    id TEXT PRIMARY KEY,
    event_type TEXT NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL,
    subscription_id TEXT NOT NULL,
    transaction_id TEXT,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    processed_at TIMESTAMPTZ
);
CREATE INDEX billing_events_pending_idx ON billing_events(next_attempt_at)
    WHERE processed_at IS NULL;
