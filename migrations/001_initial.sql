CREATE TABLE cloud_users (
    id TEXT PRIMARY KEY,
    email TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE entitlements (
    user_id TEXT PRIMARY KEY REFERENCES cloud_users(id) ON DELETE CASCADE,
    plan TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('active', 'trialing', 'past_due', 'expired', 'revoked')),
    source TEXT NOT NULL,
    valid_until TIMESTAMPTZ,
    features JSONB NOT NULL DEFAULT '{}'::jsonb,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE devices (
    user_id TEXT NOT NULL REFERENCES cloud_users(id) ON DELETE CASCADE,
    device_id TEXT NOT NULL,
    name TEXT NOT NULL,
    platform TEXT NOT NULL,
    client_version TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    revoked_at TIMESTAMPTZ,
    PRIMARY KEY (user_id, device_id),
    CHECK (char_length(device_id) BETWEEN 1 AND 128),
    CHECK (char_length(name) BETWEEN 1 AND 128),
    CHECK (char_length(platform) BETWEEN 1 AND 32),
    CHECK (char_length(client_version) BETWEEN 1 AND 64)
);

CREATE TABLE sync_changes (
    sequence BIGSERIAL PRIMARY KEY,
    user_id TEXT NOT NULL REFERENCES cloud_users(id) ON DELETE CASCADE,
    device_id TEXT NOT NULL,
    client_change_id UUID NOT NULL,
    entity_type TEXT NOT NULL CHECK (
        entity_type IN ('favorite', 'history', 'rotation_rule', 'source', 'preference')
    ),
    entity_id TEXT NOT NULL,
    operation TEXT NOT NULL CHECK (operation IN ('upsert', 'delete')),
    payload JSONB,
    client_changed_at TIMESTAMPTZ NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (user_id, client_change_id),
    FOREIGN KEY (user_id, device_id) REFERENCES devices(user_id, device_id) ON DELETE CASCADE,
    CHECK (char_length(entity_id) BETWEEN 1 AND 256),
    CHECK ((operation = 'upsert' AND payload IS NOT NULL) OR operation = 'delete')
);

CREATE INDEX sync_changes_user_sequence_idx ON sync_changes(user_id, sequence);
CREATE INDEX sync_changes_user_entity_idx ON sync_changes(user_id, entity_type, entity_id, sequence DESC);
