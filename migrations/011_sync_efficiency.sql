-- Store exact JSON payload byte length alongside sync_changes rows so push
-- quota checks and pull page-size budgeting avoid O(N) JSONB-to-text scans.
ALTER TABLE sync_changes
    ADD COLUMN IF NOT EXISTS payload_bytes INTEGER NOT NULL DEFAULT 0;

UPDATE sync_changes
SET payload_bytes = octet_length(COALESCE(payload, 'null'::jsonb)::text)
WHERE payload_bytes = 0 AND payload IS NOT NULL;

CREATE INDEX IF NOT EXISTS sync_changes_user_bytes_idx
    ON sync_changes (user_id) INCLUDE (payload_bytes);
