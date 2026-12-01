-- Ephemeral R2 blob relay metadata: per-blob TTL, backend tag, and E2EE
-- ciphertext MIME type (`application/octet-stream`).
ALTER TABLE wallpaper_sync_blobs
    ADD COLUMN IF NOT EXISTS expires_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS storage_backend TEXT NOT NULL DEFAULT 'local';

ALTER TABLE wallpaper_sync_blobs
    DROP CONSTRAINT IF EXISTS wallpaper_sync_blobs_storage_backend_check,
    ADD CONSTRAINT wallpaper_sync_blobs_storage_backend_check
        CHECK (storage_backend IN ('local', 'r2'));

ALTER TABLE wallpaper_sync_blobs
    DROP CONSTRAINT IF EXISTS wallpaper_sync_blobs_mime_type_check,
    ADD CONSTRAINT wallpaper_sync_blobs_mime_type_check
        CHECK (mime_type IN (
            'image/jpeg',
            'image/png',
            'image/webp',
            'image/bmp',
            'application/octet-stream'
        ));

CREATE INDEX IF NOT EXISTS wallpaper_sync_blobs_expires_idx
    ON wallpaper_sync_blobs (expires_at)
    WHERE expires_at IS NOT NULL;
