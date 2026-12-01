-- Support one-time lifetime purchases alongside existing recurring subscriptions.
-- One-time transactions have no subscription_id and no billing period bounds.
ALTER TABLE billing_transactions
    ALTER COLUMN subscription_id DROP NOT NULL;

CREATE INDEX billing_transactions_one_time_user_idx
    ON billing_transactions(user_id, provider_updated_at DESC)
    WHERE subscription_id IS NULL;

ALTER TABLE billing_events
    DROP CONSTRAINT billing_events_have_route,
    ADD CONSTRAINT billing_events_have_route CHECK (
        subscription_id IS NOT NULL
        OR checkout_id IS NOT NULL
        OR adjustment_id IS NOT NULL
        OR transaction_id IS NOT NULL
    );
