# Changelog

All notable changes to Still Cloud will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0] - 2026-12-01

### Added

- Standalone Rust and PostgreSQL (`postgres:16-alpine`) sync server packaged for Docker Compose with read-only root filesystem and included `Caddyfile`.
- Built-in `self_hosted` email/password registration and login (`/v1/auth/*`), PBKDF2-HMAC-SHA256 hashing, HS256 JWT + rotating 256-bit refresh tokens, optional invite codes, and per-IP rate limiting.
- External OIDC JWKS authentication and billing webhook support in `hosted` mode.
- Append-only incremental metadata sync (`POST /v1/sync/push`, `GET /v1/sync/pull`), device registration and revocation (`/v1/devices/*`), and bounded ephemeral wallpaper relay (`/v1/wallpaper-sync/*`).
- Atomic streaming JSON account export (`GET /v1/account/export`) and cascading account deletion (`DELETE /v1/account`).

[Unreleased]: https://github.com/still-app/still-cloud/compare/v0.1.0...main
[0.1.0]: https://github.com/still-app/still-cloud/releases/tag/v0.1.0
