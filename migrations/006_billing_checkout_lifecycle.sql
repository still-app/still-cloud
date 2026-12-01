-- Persist an attempt before contacting the provider. An uncertain external
-- result must keep its original ownership rather than creating a new charge.
ALTER TABLE billing_checkouts
    ADD COLUMN phase TEXT NOT NULL DEFAULT 'legacy'
        CHECK (phase IN ('legacy', 'pending', 'open', 'paid', 'closed')),
    ADD COLUMN provider_status TEXT,
    ADD COLUMN updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    ADD COLUMN recovery_after TEXT,
    ADD COLUMN recovery_through TIMESTAMPTZ;

-- Paid history is intentionally not unique: older deployments may already
-- contain multiple payments. Reconciliation must preserve those facts.
CREATE UNIQUE INDEX billing_checkouts_one_unresolved_per_user
    ON billing_checkouts(user_id) WHERE phase IN ('pending', 'open');

-- A transaction can exist before its subscription. Keep its original intent
-- in the durable routing inbox rather than inventing a subscription ID.
ALTER TABLE billing_events
    ALTER COLUMN subscription_id DROP NOT NULL,
    ADD COLUMN checkout_id UUID REFERENCES billing_checkouts(id) ON DELETE CASCADE,
    ADD CONSTRAINT billing_events_have_route
        CHECK (subscription_id IS NOT NULL OR checkout_id IS NOT NULL);

CREATE INDEX billing_events_pending_checkout_idx
    ON billing_events(checkout_id, next_attempt_at)
    WHERE checkout_id IS NOT NULL AND processed_at IS NULL;
