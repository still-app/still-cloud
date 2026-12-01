# Still Cloud

**Self-hostable sync server for Still Desktop.**

English | [简体中文](README.zh-CN.md)

Still Cloud is a lightweight Rust and PostgreSQL server that synchronizes wallpaper metadata, favorites, notes, schedules, and bounded wallpaper relays across your devices. It runs standalone in `self_hosted` mode with built-in email/password authentication — no external identity provider or managed account is required.

Licensed under **AGPL-3.0-only**; see [LICENSE](LICENSE).

---

## Quick Start (Docker Compose)

```sh
cp .env.example .env
# Generate a strong database password:
# openssl rand -hex 32
# Edit .env and set POSTGRES_PASSWORD to that value.
chmod 600 .env
docker compose up -d --build
```

Verify the running service:

```sh
curl --fail http://127.0.0.1:8080/readyz
curl --fail http://127.0.0.1:8080/v1/server-info
```

`/v1/server-info` reports `self_hosted` mode and password authentication. In **Still Desktop**, open **Account & Sync**, enter your server URL, click **Detect**, and create an account or sign in.

## Networking & HTTPS

By default, the container binds only to `127.0.0.1:8080`.

- **Private LAN / Tailscale**: Set `STILL_BIND_HOST` to your private interface (or `0.0.0.0`) and enable private-network HTTP in Still Desktop.
- **Public Internet**: Terminate TLS with a reverse proxy. A minimal [Caddyfile](Caddyfile) is included — replace `still.example.com` with your domain and run `caddy run --config Caddyfile`.

## Configuration

Edit `.env` and apply changes with `docker compose up -d`:

| Variable | Default | Description |
| --- | --- | --- |
| `POSTGRES_PASSWORD` | *(required)* | Random PostgreSQL password (must match the initialized volume) |
| `STILL_JWT_SECRET` | *(auto)* | Optional ≥32-byte signing key; auto-generated in `still_blobs/.jwt-secret` if omitted |
| `STILL_ALLOW_REGISTRATION` | `true` | Set `false` after creating your accounts |
| `STILL_REGISTRATION_INVITE_CODE` | *(empty)* | Optional invite code required for new registrations |
| `STILL_MAX_USER_BLOB_QUOTA_MB` | `4096` | Wallpaper relay storage quota per user (MiB) |
| `STILL_BIND_HOST` / `STILL_PORT` | `127.0.0.1` / `8080` | Published interface and port |

## Backups & Upgrades

Data persists in the `still_postgres` and `still_blobs` Docker named volumes.

- Before upgrading, stop API writes and back up both volumes (including `still_blobs/.jwt-secret`).
- Never run `docker compose down -v` during upgrades — that deletes persistent volumes.
- Update source files and run `docker compose up -d --build`. Database migrations run automatically on startup.

## Building from Source

Requires **Rust 1.97+** and **PostgreSQL 16**.

```sh
export STILL_CLOUD_MODE=self_hosted
export STILL_CLOUD_BLOB_DIR=./blobs
cargo test --locked
cargo run --locked --release
```

### Local Auth Endpoints

- `POST /v1/auth/register` — register with `email`, `password` (and optional `inviteCode`)
- `POST /v1/auth/login` — sign in with `email` and `password`
- `POST /v1/auth/refresh` / `POST /v1/auth/logout` — rotate or revoke `refreshToken`
