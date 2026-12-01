CREATE TABLE local_auth_users (
    user_id TEXT PRIMARY KEY REFERENCES cloud_users(id) ON DELETE CASCADE,
    email TEXT NOT NULL UNIQUE,
    password_hash TEXT NOT NULL,
    display_name TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (email = lower(email)),
    CHECK (char_length(email) BETWEEN 3 AND 254)
);

CREATE TABLE local_refresh_tokens (
    token_hash TEXT PRIMARY KEY,
    user_id TEXT NOT NULL REFERENCES cloud_users(id) ON DELETE CASCADE,
    family_id UUID NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    revoked_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX local_refresh_tokens_user_idx ON local_refresh_tokens(user_id);
CREATE INDEX local_refresh_tokens_family_idx ON local_refresh_tokens(family_id);

ALTER TABLE sync_changes DROP CONSTRAINT IF EXISTS sync_changes_entity_type_check;
ALTER TABLE sync_changes ADD CONSTRAINT sync_changes_entity_type_check CHECK (
    entity_type IN (
        'favorite',
        'history',
        'rotation_rule',
        'source',
        'preference',
        'metadata_override',
        'taste_profile'
    )
);
