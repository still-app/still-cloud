-- Expand sync_changes entity types to cover all persisted non-secret desktop state,
-- add indexes for bounded compaction/cleanup, and preserve lifetime license recovery
-- across cloud data deletion.
ALTER TABLE sync_changes DROP CONSTRAINT IF EXISTS sync_changes_entity_type_check;
ALTER TABLE sync_changes ADD CONSTRAINT sync_changes_entity_type_check CHECK (
    entity_type IN (
        'favorite',
        'history',
        'rotation_rule',
        'source',
        'preference',
        'metadata_override',
        'taste_profile',
        'widget_instance',
        'widget_plugin',
        'hidden_asset',
        'source_instance',
        'source_content',
        'plugin_channel',
        'content_policy',
        'story_translation'
    )
);

CREATE INDEX IF NOT EXISTS sync_changes_user_entity_seq_idx
    ON sync_changes (user_id, entity_type, entity_id, sequence DESC);

CREATE INDEX IF NOT EXISTS wallpaper_sync_events_expires_idx
    ON wallpaper_sync_events (expires_at);

-- Minimal license recovery ledger intentionally NOT referencing cloud_users so
-- deleting synced cloud data does not forfeit a paid lifetime entitlement for
-- the same OIDC subject, while refund/chargeback webhooks still revoke it.
CREATE TABLE IF NOT EXISTS billing_lifetime_grants (
    user_id TEXT PRIMARY KEY,
    transaction_id TEXT NOT NULL UNIQUE,
    granted_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    revoked_at TIMESTAMPTZ
);

INSERT INTO billing_lifetime_grants (user_id, transaction_id)
SELECT DISTINCT ON (t.user_id) t.user_id, t.id
FROM billing_transactions t
JOIN entitlements e ON e.user_id = t.user_id
WHERE t.subscription_id IS NULL
  AND t.status IN ('paid', 'completed')
  AND e.plan = 'lifetime'
  AND e.status = 'active'
ORDER BY t.user_id, t.provider_updated_at DESC
ON CONFLICT (user_id) DO NOTHING;
