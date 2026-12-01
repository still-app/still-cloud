# Still Cloud

**面向 Still 桌面端的独立自托管同步服务端。**

[English](README.md) | 简体中文

Still Cloud 是基于 Rust 与 PostgreSQL 的轻量级同步服务端，用于在多台设备之间同步壁纸元数据、收藏、备注、自动轮换规则与壁纸中转。默认以 `self_hosted` 模式运行并内置邮箱/密码认证，无需外部认证中心或托管账户。

采用 **AGPL-3.0-only** 协议开源，详见 [LICENSE](LICENSE)。

---

## 快速部署（Docker Compose）

```sh
cp .env.example .env
# 生成高强度随机密码：openssl rand -hex 32
# 将密码写入 .env 中的 POSTGRES_PASSWORD
chmod 600 .env
docker compose up -d --build
```

验证服务就绪：

```sh
curl --fail http://127.0.0.1:8080/readyz
curl --fail http://127.0.0.1:8080/v1/server-info
```

在 Still 桌面端进入 **账户与同步**，填写服务器地址并点击 **检测**，随后注册或登录即可。

## 公网与备份说明

- 默认仅监听 `127.0.0.1:8080`；局域网访问请调整 `STILL_BIND_HOST`，公网访问请配合 [Caddyfile](Caddyfile) 启用 HTTPS。
- 数据与图片中转分别持久化在 `still_postgres` 与 `still_blobs` 卷中；升级前请先停止写入并备份两卷（含 `.jwt-secret`），切勿执行 `docker compose down -v`。
