-- Retain verified money movements separately from subscription notifications.
-- A refund of an earlier period must not permanently revoke a later renewal.
ALTER TABLE billing_subscriptions ADD COLUMN period_start TIMESTAMPTZ;

CREATE TABLE billing_transactions (
    id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL REFERENCES cloud_users(id) ON DELETE CASCADE,
    subscription_id TEXT NOT NULL,
    customer_id TEXT NOT NULL,
    origin TEXT,
    status TEXT NOT NULL,
    currency_code TEXT NOT NULL,
    total_minor BIGINT NOT NULL CHECK (total_minor >= 0),
    period_start TIMESTAMPTZ,
    period_end TIMESTAMPTZ,
    provider_updated_at TIMESTAMPTZ NOT NULL,
    checked_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX billing_transactions_subscription_period_idx
    ON billing_transactions(subscription_id, period_start, period_end);
CREATE INDEX billing_transactions_user_idx ON billing_transactions(user_id);

CREATE TABLE billing_adjustments (
    id TEXT PRIMARY KEY,
    transaction_id TEXT NOT NULL REFERENCES billing_transactions(id) ON DELETE CASCADE,
    action TEXT NOT NULL,
    kind TEXT NOT NULL,
    status TEXT NOT NULL,
    currency_code TEXT NOT NULL,
    total_minor BIGINT NOT NULL CHECK (total_minor >= 0),
    provider_updated_at TIMESTAMPTZ NOT NULL,
    checked_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX billing_adjustments_transaction_idx ON billing_adjustments(transaction_id);

-- A signed adjustment can precede the transaction's local subscription mapping.
-- The inbox stores only routing identifiers; provider reconciliation validates
-- ownership before any entitlement changes.
ALTER TABLE billing_events
    ADD COLUMN adjustment_id TEXT,
    DROP CONSTRAINT billing_events_have_route,
    ADD CONSTRAINT billing_events_have_route CHECK (
        subscription_id IS NOT NULL OR checkout_id IS NOT NULL OR adjustment_id IS NOT NULL
    );
