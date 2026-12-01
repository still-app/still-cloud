-- The website owns opaque sessions independently of a Cloud data account.
-- Only hashes of cookie identifiers and authenticated encrypted payloads persist.
CREATE TABLE web_sessions (
    id_hash BYTEA PRIMARY KEY CHECK (octet_length(id_hash) = 32),
    encrypted_payload BYTEA NOT NULL
        CHECK (octet_length(encrypted_payload) BETWEEN 29 AND 262172),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (expires_at > created_at)
);
CREATE INDEX web_sessions_expiry_idx ON web_sessions(expires_at);
