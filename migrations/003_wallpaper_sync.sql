CREATE TABLE wallpaper_sync_blobs (
    user_id TEXT NOT NULL REFERENCES cloud_users(id) ON DELETE CASCADE,
    sha256 TEXT NOT NULL,
    mime_type TEXT NOT NULL CHECK (mime_type IN ('image/jpeg', 'image/png', 'image/webp')),
    byte_size BIGINT NOT NULL CHECK (byte_size > 0 AND byte_size <= 26214400),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (user_id, sha256),
    CHECK (char_length(sha256) = 64)
);

CREATE TABLE wallpaper_sync_events (
    sequence BIGSERIAL PRIMARY KEY,
    event_id UUID NOT NULL,
    user_id TEXT NOT NULL REFERENCES cloud_users(id) ON DELETE CASCADE,
    origin_device_id TEXT NOT NULL,
    intent TEXT NOT NULL,
    target_mode TEXT NOT NULL CHECK (
        target_mode IN ('all_authorized', 'selected_devices', 'device_groups')
    ),
    target_device_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
    target_group_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
    payload JSONB NOT NULL,
    sent_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (user_id, event_id),
    CHECK (char_length(origin_device_id) BETWEEN 1 AND 128),
    CHECK (char_length(intent) BETWEEN 1 AND 64)
);

CREATE INDEX wallpaper_sync_events_user_sequence_idx
    ON wallpaper_sync_events(user_id, sequence);
CREATE INDEX wallpaper_sync_events_user_expires_idx
    ON wallpaper_sync_events(user_id, expires_at);

CREATE TABLE wallpaper_sync_acks (
    user_id TEXT NOT NULL REFERENCES cloud_users(id) ON DELETE CASCADE,
    event_id UUID NOT NULL,
    device_id TEXT NOT NULL,
    transfer_state TEXT NOT NULL,
    reused_local BOOLEAN NOT NULL,
    apply_state TEXT NOT NULL,
    reason TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (user_id, event_id, device_id),
    FOREIGN KEY (user_id, event_id)
        REFERENCES wallpaper_sync_events(user_id, event_id) ON DELETE CASCADE,
    CHECK (char_length(device_id) BETWEEN 1 AND 128),
    CHECK (char_length(transfer_state) BETWEEN 1 AND 64),
    CHECK (char_length(apply_state) BETWEEN 1 AND 64)
);

CREATE INDEX wallpaper_sync_acks_user_event_idx
    ON wallpaper_sync_acks(user_id, event_id);

CREATE TABLE wallpaper_sync_groups (
    user_id TEXT NOT NULL REFERENCES cloud_users(id) ON DELETE CASCADE,
    group_id TEXT NOT NULL,
    name TEXT NOT NULL,
    device_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (user_id, group_id),
    CHECK (char_length(group_id) BETWEEN 1 AND 128),
    CHECK (char_length(name) BETWEEN 1 AND 128)
);
