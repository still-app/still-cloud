# Still Cloud

**面向 Still 桌面端的独立自托管同步服务端。**

[English](README.md) · 简体中文 · [Changelog](CHANGELOG.md) · [开源许可（AGPL-3.0-only）](LICENSE)

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/cloud-architecture-dark.png" />
    <source media="(prefers-color-scheme: light)" srcset="assets/cloud-architecture-light.png" />
    <img alt="Still Cloud 同步服务端架构" src="assets/cloud-architecture-light.png" width="100%" />
  </picture>
</p>

Still Cloud 是基于 Rust 与 PostgreSQL 的轻量级同步服务端，用于在多台设备之间同步壁纸元数据、收藏、备注、轮播规则与限时壁纸中转。`self_hosted` 模式下内置邮箱/密码认证，无需外部认证中心或订阅系统；用户在桌面端填写的图源个人凭据始终保存在本机，不会上传至服务端。

---

## 快速部署（Docker Compose）

```sh
cp .env.example .env
# 生成高强度随机数据库密码：openssl rand -hex 32
# 将密码写入 .env 中的 POSTGRES_PASSWORD
chmod 600 .env
docker compose up -d --build
```

验证服务就绪：

```sh
curl --fail http://127.0.0.1:8080/readyz
curl --fail http://127.0.0.1:8080/v1/server-info
```

在 **Still 桌面端** 打开 **账户与同步**，填写你的服务器地址并点击 **检测**，随后注册或登录即可。

## 网络、配置与备份

- 默认仅监听 `127.0.0.1:8080`；局域网/内网穿透访问请调整 `STILL_BIND_HOST`，公网部署请配合反向代理或内置 [Caddyfile](Caddyfile) 启用 HTTPS。
- 可通过 `.env` 调整 `STILL_ALLOW_REGISTRATION`、`STILL_REGISTRATION_INVITE_CODE`、`STILL_MAX_USER_BLOB_QUOTA_MB`（默认 `4096` MiB）等参数。
- 持久化数据存放在 `still_postgres` 与 `still_blobs` 两个命名卷中；升级前请使用 `pg_dump` 备份数据库并保留 `.jwt-secret`，切勿执行 `docker compose down -v`。
