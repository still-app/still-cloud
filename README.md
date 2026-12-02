# Still Cloud

**Self-hostable sync server for Still Desktop.**

English · [简体中文](README.zh-CN.md) · [Changelog](CHANGELOG.md) · [License (AGPL-3.0-only)](LICENSE)

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/cloud-architecture-dark.png" />
    <source media="(prefers-color-scheme: light)" srcset="assets/cloud-architecture-light.png" />
    <img alt="Still Cloud sync server architecture" src="assets/cloud-architecture-light.png" width="100%" />
  </picture>
</p>

Still Cloud is a lightweight Rust and PostgreSQL server that synchronizes wallpaper metadata, favorites, notes, schedules, and bounded wallpaper relays across your devices. In `self_hosted` mode it includes built-in email/password authentication with no external identity provider or billing dependency, and personal wallpaper-source API keys always stay on your client devices.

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

`/v1/server-info` reports `self_hosted` mode and built-in password authentication. In **Still Desktop**, open **Account & Sync**, enter your server URL, click **Detect**, and create an account or sign in.

## Networking & HTTPS

By default, the container binds only to `127.0.0.1:8080`.

- **Private LAN / Tailscale**: Set `STILL_BIND_HOST` to your private interface (or `0.0.0.0`) and allow private-network HTTP in Still Desktop.
- **Public Internet**: Terminate TLS with a reverse proxy. A minimal [Caddyfile](Caddyfile) is included; replace `still.example.com` with your domain and run `caddy run --config Caddyfile`.

## Configuration

Edit `.env` and apply changes with `docker compose up -d`:

| Variable | Default | Description |
| --- | --- | --- |
| `POSTGRES_PASSWORD` | *(required)* | Random PostgreSQL password (must match the initialized volume) |
| `STILL_JWT_SECRET` | *(auto)* | Optional >=32-byte signing key; auto-generated in `still_blobs/.jwt-secret` if omitted |
| `STILL_ALLOW_REGISTRATION` | `true` | Set `false` after creating your accounts |
| `STILL_REGISTRATION_INVITE_CODE` | *(empty)* | Optional invite code required for new registrations |
| `STILL_MAX_USER_BLOB_QUOTA_MB` | `4096` | Wallpaper relay storage quota per user (MiB) |
| `STILL_BIND_HOST` / `STILL_PORT` | `127.0.0.1` / `8080` | Published interface and port |

## API Endpoints

| Scope | Endpoints |
| --- | --- |
| Discovery & probes | `GET /healthz`, `GET /readyz`, `GET /v1/server-info` |
| Built-in auth | `POST /v1/auth/register`, `POST /v1/auth/login`, `POST /v1/auth/refresh`, `POST /v1/auth/logout` |
| Devices | `GET /v1/devices`, `PUT /v1/devices/:id`, `DELETE /v1/devices/:id` |
| Sync & relay | `POST /v1/sync/push`, `GET /v1/sync/pull`, `/v1/wallpaper-sync/*` |
| Account | `GET /v1/account`, `GET /v1/entitlement`, `GET /v1/account/export`, `DELETE /v1/account` |

## Backups & Upgrades

Data persists in the `still_postgres` and `still_blobs` Docker named volumes.

- Before upgrading, stop API writes and back up both volumes (`docker compose exec -T db pg_dump -U still -Fc still > still-backup.dump`, plus `still_blobs/.jwt-secret`).
- Never run `docker compose down -v` during upgrades; that deletes persistent volumes.
- Update source files and run `docker compose up -d --build`. Database migrations run automatically on startup.

## Building from Source

Requires **Rust 1.88+** (Docker build uses `1.97`) and **PostgreSQL 16**.

```sh
export STILL_CLOUD_MODE=self_hosted
export DATABASE_URL=postgres://still:password@127.0.0.1:5432/still
export STILL_CLOUD_BLOB_DIR=./blobs
cargo test --locked
cargo run --locked --release
```
