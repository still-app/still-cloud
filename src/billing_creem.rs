use std::{env, fs, sync::Arc, time::Duration};

use anyhow::{Context, Result, anyhow, ensure};
use axum::{
    body::Bytes,
    extract::State,
    http::{HeaderMap, StatusCode},
};
use hmac::{Hmac, Mac};
use reqwest::Method;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::Sha256;
use sqlx_core::{query::query, query_scalar::query_scalar, row::Row};
use sqlx_postgres::{PgPool, Postgres};
use tracing::{info, warn};
use uuid::Uuid;

use crate::{ApiError, AppState};

// Secrets intentionally have no Debug implementation and are read from files.
pub(crate) struct Creem {
    api: &'static str,
    api_key: String,
    webhook_secret: String,
    product_id: String,
    success_url: String,
    client: reqwest::Client,
}

impl Creem {
    pub(crate) fn from_env() -> Result<Option<Arc<Self>>> {
        let Ok(key_file) = env::var("CREEM_API_KEY_FILE") else {
            for name in [
                "CREEM_WEBHOOK_SECRET_FILE",
                "CREEM_PRODUCT_ID",
                "CREEM_ENVIRONMENT",
            ] {
                ensure!(
                    env::var(name).is_err(),
                    "{name} requires CREEM_API_KEY_FILE"
                );
            }
            return Ok(None);
        };
        let test_mode = match env::var("CREEM_ENVIRONMENT").as_deref() {
            Ok("test") | Ok("sandbox") => true,
            Ok("production") | Ok("live") => false,
            _ => return Err(anyhow!("CREEM_ENVIRONMENT must be test or production")),
        };
        let secret_file = env::var("CREEM_WEBHOOK_SECRET_FILE")
            .context("CREEM_WEBHOOK_SECRET_FILE is required")?;
        let product_id = env::var("CREEM_PRODUCT_ID")
            .context("CREEM_PRODUCT_ID is required")?
            .trim()
            .to_owned();
        ensure!(
            valid_creem_id(&product_id, "prod_"),
            "CREEM_PRODUCT_ID must start with 'prod_'"
        );
        let public_base = env::var("PUBLIC_BASE_URL")
            .unwrap_or_else(|_| "https://still.numolen.com".to_owned())
            .trim()
            .trim_end_matches('/')
            .to_owned();
        let success_url = format!("{public_base}/account?billing=success");
        let api_key = fs::read_to_string(key_file)?.trim().to_owned();
        let webhook_secret = fs::read_to_string(secret_file)?.trim().to_owned();
        ensure!(
            !api_key.is_empty() && !webhook_secret.is_empty(),
            "Creem secret files must not be empty"
        );
        Ok(Some(Arc::new(Self {
            api: if test_mode {
                "https://test-api.creem.io"
            } else {
                "https://api.creem.io"
            },
            api_key,
            webhook_secret,
            product_id,
            success_url,
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(12))
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
        })))
    }

    #[cfg(test)]
    pub(crate) fn for_test(
        api: &'static str,
        api_key: &str,
        webhook_secret: &str,
        product_id: &str,
    ) -> Arc<Self> {
        Arc::new(Self {
            api,
            api_key: api_key.to_owned(),
            webhook_secret: webhook_secret.to_owned(),
            product_id: product_id.to_owned(),
            success_url: "https://still.numolen.com/account?billing=success".to_owned(),
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .expect("reqwest client"),
        })
    }

    async fn request(&self, method: Method, path: &str, body: Option<Value>) -> Result<Value> {
        let mut request = self
            .client
            .request(method, format!("{}{path}", self.api))
            .header("x-api-key", &self.api_key)
            .header("Accept", "application/json");
        if let Some(body) = body {
            request = request.json(&body);
        }
        let mut response = request.send().await.context("Creem request failed")?;
        if !response.status().is_success() {
            return Err(anyhow!("Creem returned HTTP {}", response.status()));
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .context("Creem response interrupted")?
        {
            ensure!(
                bytes.len().saturating_add(chunk.len()) <= 2 * 1024 * 1024,
                "Creem response exceeds size limit"
            );
            bytes.extend_from_slice(&chunk);
        }
        serde_json::from_slice(&bytes).context("Invalid Creem JSON response")
    }
}

fn valid_creem_id(value: &str, prefix: &str) -> bool {
    value.starts_with(prefix)
        && value.len() > prefix.len() + 4
        && value.len() <= 96
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn trusted_creem_url(raw: &str) -> bool {
    reqwest::Url::parse(raw).is_ok_and(|url| {
        url.scheme() == "https"
            && url.username().is_empty()
            && url.password().is_none()
            && matches!(url.port(), None | Some(443))
            && url
                .host_str()
                .is_some_and(|host| host == "creem.io" || host.ends_with(".creem.io"))
    })
}

/// Verifies the `creem-signature` header: bare hex HMAC-SHA256 over the raw
/// request body bytes using the endpoint's webhook signing secret.
pub(crate) fn verify_signature(secret: &[u8], signature_header: &str, raw_body: &[u8]) -> bool {
    let sig = signature_header.trim();
    if sig.is_empty() {
        return false;
    }
    let Ok(decoded) = hex::decode(sig) else {
        return false;
    };
    let mut mac = Hmac::<Sha256>::new_from_slice(secret).expect("HMAC accepts any key length");
    mac.update(raw_body);
    mac.verify_slice(&decoded).is_ok()
}

pub(crate) async fn has_active_lifetime(
    db: &PgPool,
    user_id: &str,
) -> Result<bool, sqlx_core::Error> {
    query_scalar::<Postgres, bool>(
        "SELECT EXISTS(SELECT 1 FROM billing_lifetime_grants \
         WHERE user_id = $1 AND provider = 'creem' AND revoked_at IS NULL)",
    )
    .bind(user_id)
    .fetch_one(db)
    .await
}

pub(crate) async fn latest_customer_id(
    db: &PgPool,
    user_id: &str,
) -> Result<Option<String>, sqlx_core::Error> {
    query_scalar::<Postgres, String>(
        "SELECT creem_customer_id FROM creem_checkouts \
         WHERE user_id = $1 AND creem_customer_id IS NOT NULL \
         ORDER BY updated_at DESC LIMIT 1",
    )
    .bind(user_id)
    .fetch_optional(db)
    .await
}

pub(crate) async fn begin_checkout(
    creem: &Creem,
    db: &PgPool,
    user_id: &str,
    email: Option<&str>,
) -> Result<String, ApiError> {
    // Acquire per-user lock and ensure the user does not already hold active access.
    let mut tx = db.begin().await?;
    query("SELECT id FROM cloud_users WHERE id = $1 FOR UPDATE")
        .bind(user_id)
        .execute(&mut *tx)
        .await?;

    let has_active_sub = query_scalar::<Postgres, bool>(
        "SELECT EXISTS(SELECT 1 FROM billing_subscriptions \
         WHERE user_id = $1 AND status IN ('active','trialing','past_due','paused') \
         AND (valid_until IS NULL OR valid_until > now()))",
    )
    .bind(user_id)
    .fetch_one(&mut *tx)
    .await?;
    let has_lifetime = query_scalar::<Postgres, bool>(
        "SELECT EXISTS(SELECT 1 FROM billing_lifetime_grants \
         WHERE user_id = $1 AND revoked_at IS NULL)",
    )
    .bind(user_id)
    .fetch_one(&mut *tx)
    .await?;
    if has_active_sub || has_lifetime {
        return Err(ApiError::Conflict {
            code: "subscription_in_use",
            message: "account already has active Still Cloud access".to_owned(),
        });
    }

    // Reuse an existing fresh open checkout URL created in the last 30 minutes
    // to avoid proliferating duplicate checkout sessions on double-clicks.
    if let Some(existing_url) = query_scalar::<Postgres, String>(
        "SELECT checkout_url FROM creem_checkouts \
         WHERE user_id = $1 AND product_id = $2 AND status = 'open' \
           AND checkout_url IS NOT NULL AND created_at > now() - interval '30 minutes' \
         ORDER BY created_at DESC LIMIT 1",
    )
    .bind(user_id)
    .bind(&creem.product_id)
    .fetch_optional(&mut *tx)
    .await?
        && trusted_creem_url(&existing_url)
    {
        tx.commit().await?;
        return Ok(existing_url);
    }

    let intent_id = Uuid::new_v4();
    query(
        "INSERT INTO creem_checkouts (id, user_id, product_id, status) \
         VALUES ($1, $2, $3, 'open')",
    )
    .bind(intent_id)
    .bind(user_id)
    .bind(&creem.product_id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;

    let mut payload = json!({
        "product_id": creem.product_id,
        "request_id": intent_id.to_string(),
        "success_url": creem.success_url,
        "metadata": {
            "still_checkout_id": intent_id.to_string(),
            "still_user_id": user_id,
        }
    });
    if let Some(addr) = email.map(str::trim).filter(|e| !e.is_empty()) {
        payload["customer"] = json!({ "email": addr });
    }

    let response = creem
        .request(Method::POST, "/v1/checkouts", Some(payload))
        .await
        .map_err(|error| {
            warn!(%error, "Creem checkout creation failed");
            ApiError::BillingUnavailable
        })?;

    let checkout_url = response["checkout_url"]
        .as_str()
        .filter(|url| trusted_creem_url(url))
        .ok_or_else(|| {
            warn!("Creem returned missing or untrusted checkout_url");
            ApiError::BillingUnavailable
        })?
        .to_owned();
    let creem_checkout_id = response["id"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty() && s.len() <= 128)
        .map(str::to_owned);

    query(
        "UPDATE creem_checkouts \
         SET creem_checkout_id = COALESCE($2, creem_checkout_id), \
             checkout_url = $3, updated_at = now() \
         WHERE id = $1",
    )
    .bind(intent_id)
    .bind(&creem_checkout_id)
    .bind(&checkout_url)
    .execute(db)
    .await?;

    Ok(checkout_url)
}

pub(crate) async fn customer_portal(
    creem: &Creem,
    db: &PgPool,
    user_id: &str,
) -> Result<String, ApiError> {
    let customer_id = latest_customer_id(db, user_id)
        .await?
        .ok_or(ApiError::NotFound)?;
    let response = creem
        .request(
            Method::POST,
            "/v1/customers/billing",
            Some(json!({ "customer_id": customer_id })),
        )
        .await
        .map_err(|error| {
            warn!(%error, "Creem customer portal creation failed");
            ApiError::BillingUnavailable
        })?;
    let url = response["customer_portal_link"]
        .as_str()
        .filter(|u| trusted_creem_url(u))
        .ok_or(ApiError::BillingUnavailable)?;
    Ok(url.to_owned())
}

#[derive(Deserialize)]
struct CreemWebhookEnvelope {
    id: String,
    #[serde(rename = "eventType")]
    event_type: String,
    object: Value,
}

fn extract_str<'a>(value: &'a Value, paths: &[&[&str]]) -> Option<&'a str> {
    for path in paths {
        if let Some(s) = path
            .iter()
            .try_fold(value, |cursor, key| cursor.get(*key))
            .and_then(|leaf| leaf.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(s);
        }
    }
    None
}

pub(crate) async fn webhook(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<StatusCode, ApiError> {
    let creem = state.creem.as_ref().ok_or(ApiError::BillingUnavailable)?;
    let signature = headers
        .get("creem-signature")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !verify_signature(creem.webhook_secret.as_bytes(), signature, &body) {
        return Err(ApiError::Forbidden("invalid webhook signature".into()));
    }

    let envelope: CreemWebhookEnvelope = serde_json::from_slice(&body)
        .map_err(|_| ApiError::BadRequest("invalid Creem webhook event".into()))?;
    if envelope.id.trim().is_empty() || envelope.id.len() > 128 {
        return Err(ApiError::BadRequest("invalid Creem event id".into()));
    }

    let mut tx = state.db.begin().await?;
    let inserted = query(
        "INSERT INTO creem_webhook_events (id, event_type) VALUES ($1, $2) \
         ON CONFLICT (id) DO NOTHING",
    )
    .bind(&envelope.id)
    .bind(&envelope.event_type)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    if inserted == 0 {
        tx.commit().await?;
        return Ok(StatusCode::OK);
    }

    match envelope.event_type.as_str() {
        "checkout.completed" => {
            let obj = &envelope.object;
            let product_id = extract_str(obj, &[&["product", "id"], &["product_id"]]);
            if product_id != Some(creem.product_id.as_str()) {
                warn!(
                    event_id = %envelope.id,
                    received_product = ?product_id,
                    "Ignoring Creem checkout.completed for non-configured product"
                );
                tx.commit().await?;
                return Ok(StatusCode::OK);
            }

            let intent_uuid =
                extract_str(obj, &[&["request_id"], &["metadata", "still_checkout_id"]])
                    .and_then(|raw| Uuid::parse_str(raw).ok());
            let creem_checkout_id = extract_str(obj, &[&["id"]]);
            let creem_order_id = extract_str(obj, &[&["order", "id"], &["order_id"], &["id"]]);
            let creem_customer_id = extract_str(obj, &[&["customer", "id"], &["customer_id"]]);

            // Strictly bind to a server-issued checkout intent so forged metadata
            // can never assign entitlement to an arbitrary user.
            let checkout_row = if let Some(intent) = intent_uuid {
                query("SELECT id, user_id FROM creem_checkouts WHERE id = $1 FOR UPDATE")
                    .bind(intent)
                    .fetch_optional(&mut *tx)
                    .await?
            } else if let Some(cid) = creem_checkout_id {
                query(
                    "SELECT id, user_id FROM creem_checkouts WHERE creem_checkout_id = $1 FOR UPDATE",
                )
                .bind(cid)
                .fetch_optional(&mut *tx)
                .await?
            } else {
                None
            };

            let Some(row) = checkout_row else {
                warn!(
                    event_id = %envelope.id,
                    "Ignoring Creem checkout.completed without matching server checkout intent"
                );
                tx.commit().await?;
                return Ok(StatusCode::OK);
            };
            let checkout_id: Uuid = row.get("id");
            let user_id: String = row.get("user_id");
            let grant_txn_id = format!(
                "creem:{}",
                creem_order_id.or(creem_checkout_id).unwrap_or(&envelope.id)
            );

            query(
                "UPDATE creem_checkouts \
                 SET status = 'completed', \
                     creem_checkout_id = COALESCE($2, creem_checkout_id), \
                     creem_order_id = COALESCE($3, creem_order_id), \
                     creem_customer_id = COALESCE($4, creem_customer_id), \
                     updated_at = now() \
                 WHERE id = $1",
            )
            .bind(checkout_id)
            .bind(creem_checkout_id)
            .bind(creem_order_id)
            .bind(creem_customer_id)
            .execute(&mut *tx)
            .await?;

            query(
                "INSERT INTO billing_lifetime_grants (user_id, transaction_id, provider, revoked_at) \
                 VALUES ($1, $2, 'creem', NULL) \
                 ON CONFLICT (user_id) DO UPDATE \
                   SET transaction_id = EXCLUDED.transaction_id, \
                       provider = 'creem', \
                       revoked_at = NULL",
            )
            .bind(&user_id)
            .bind(&grant_txn_id)
            .execute(&mut *tx)
            .await?;

            query(
                "UPDATE entitlements \
                 SET plan = 'lifetime', source = 'creem', status = 'active', \
                     valid_until = NULL, features = jsonb_build_object('sync', true), \
                     updated_at = now() \
                 WHERE user_id = $1",
            )
            .bind(&user_id)
            .execute(&mut *tx)
            .await?;

            info!(user_id = %user_id, checkout_id = %checkout_id, "Granted Still Cloud lifetime via Creem");
        }
        "refund.created" | "dispute.created" => {
            let obj = &envelope.object;
            let new_status = if envelope.event_type == "dispute.created" {
                "disputed"
            } else {
                "refunded"
            };
            let order_id = extract_str(
                obj,
                &[
                    &["order", "id"],
                    &["order_id"],
                    &["transaction", "order"],
                    &["transaction_id"],
                ],
            );
            let checkout_id_str = extract_str(obj, &[&["checkout", "id"], &["checkout_id"]]);
            let intent_uuid =
                extract_str(obj, &[&["metadata", "still_checkout_id"], &["request_id"]])
                    .and_then(|raw| Uuid::parse_str(raw).ok());

            let matched_user: Option<String> = if let Some(intent) = intent_uuid {
                query_scalar::<Postgres, String>(
                    "UPDATE creem_checkouts SET status = $2, updated_at = now() \
                     WHERE id = $1 RETURNING user_id",
                )
                .bind(intent)
                .bind(new_status)
                .fetch_optional(&mut *tx)
                .await?
            } else if let Some(oid) = order_id {
                query_scalar::<Postgres, String>(
                    "UPDATE creem_checkouts SET status = $2, updated_at = now() \
                     WHERE creem_order_id = $1 OR creem_checkout_id = $1 RETURNING user_id",
                )
                .bind(oid)
                .bind(new_status)
                .fetch_optional(&mut *tx)
                .await?
            } else if let Some(cid) = checkout_id_str {
                query_scalar::<Postgres, String>(
                    "UPDATE creem_checkouts SET status = $2, updated_at = now() \
                     WHERE creem_checkout_id = $1 RETURNING user_id",
                )
                .bind(cid)
                .bind(new_status)
                .fetch_optional(&mut *tx)
                .await?
            } else {
                None
            };

            let target_user = match matched_user {
                Some(uid) => Some(uid),
                None => {
                    // Fallback to preserved lifetime grant ledger if user deleted cloud_users.
                    if let Some(oid) = order_id.or(checkout_id_str) {
                        query_scalar::<Postgres, String>(
                            "SELECT user_id FROM billing_lifetime_grants \
                             WHERE provider = 'creem' AND transaction_id = $1 AND revoked_at IS NULL",
                        )
                        .bind(format!("creem:{oid}"))
                        .fetch_optional(&mut *tx)
                        .await?
                    } else {
                        None
                    }
                }
            };

            if let Some(user_id) = target_user {
                query(
                    "UPDATE billing_lifetime_grants SET revoked_at = now() \
                     WHERE user_id = $1 AND provider = 'creem' AND revoked_at IS NULL",
                )
                .bind(&user_id)
                .execute(&mut *tx)
                .await?;

                query(
                    "UPDATE entitlements \
                     SET status = 'revoked', features = jsonb_build_object('sync', false), \
                         updated_at = now() \
                     WHERE user_id = $1 AND source = 'creem'",
                )
                .bind(&user_id)
                .execute(&mut *tx)
                .await?;

                info!(user_id = %user_id, reason = new_status, "Revoked Still Cloud Creem lifetime entitlement");
            }
        }
        _ => {}
    }

    tx.commit().await?;
    Ok(StatusCode::OK)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verifies_creem_hmac_signature_and_rejects_tampering() {
        let body = br#"{"id":"evt_1","eventType":"checkout.completed","object":{}}"#;
        let secret = b"whsec_test_secret";
        let mut mac = Hmac::<Sha256>::new_from_slice(secret).unwrap();
        mac.update(body);
        let sig = hex::encode(mac.finalize().into_bytes());

        assert!(verify_signature(secret, &sig, body));
        assert!(!verify_signature(secret, "", body));
        assert!(!verify_signature(secret, "not-hex", body));
        assert!(!verify_signature(b"wrong-secret", &sig, body));
        assert!(!verify_signature(secret, &sig, b"tampered"));
    }

    #[test]
    fn validates_trusted_creem_urls() {
        assert!(trusted_creem_url("https://checkout.creem.io/ch_123"));
        assert!(trusted_creem_url("https://creem.io/billing/portal/abc"));
        assert!(!trusted_creem_url("http://checkout.creem.io/ch_123"));
        assert!(!trusted_creem_url("https://evilcreem.io/ch_123"));
        assert!(!trusted_creem_url(
            "https://user:pass@checkout.creem.io/ch_123"
        ));
    }

    #[tokio::test]
    async fn creem_webhook_grants_recovers_and_revokes_lifetime_entitlement() {
        let Ok(url) = std::env::var("STILL_CLOUD_TEST_DATABASE_URL") else {
            return;
        };
        let pool = sqlx_postgres::PgPoolOptions::new()
            .max_connections(4)
            .connect(&url)
            .await
            .expect("connect test postgres");
        crate::storage::run_migrations(&pool).await.unwrap();

        let uid = format!("creem-user-{}", Uuid::new_v4());
        let secret = "whsec_creem_integration_secret";
        let product_id = "prod_test_still_lifetime";
        let creem = Creem::for_test(
            "https://test-api.creem.io",
            "creem_test_key",
            secret,
            product_id,
        );
        let state = AppState {
            db: pool.clone(),
            mode: crate::config::CloudMode::Hosted,
            signup_policy: crate::config::SignupPolicy::HostedFree,
            auth: Arc::new(
                crate::auth::Authenticator::new(
                    None,
                    Some(Arc::new(crate::local_auth::LocalAuth::new(
                        &[11; 32], false, None,
                    ))),
                )
                .await
                .unwrap(),
            ),
            paddle: None,
            creem: Some(creem),
            blob_dir: std::env::temp_dir(),
            max_user_blob_quota_bytes: 0,
            blob_ttl_hours: 72,
            r2: None,
            social_providers: Vec::new(),
            latest_release_file: None,
            sync_events: Arc::new(crate::SyncEventHub::default()),
            state_sync_events: Arc::new(crate::SyncEventHub::default()),
            trust_proxy: false,
            api_rate_limiter: Arc::new(crate::state::ApiRateLimiter::default()),
        };

        query("INSERT INTO cloud_users (id, email) VALUES ($1, $2)")
            .bind(&uid)
            .bind("creem@example.test")
            .execute(&pool)
            .await
            .unwrap();
        query(
            "INSERT INTO entitlements (user_id, plan, status, source, features) \
             VALUES ($1, 'free', 'expired', 'hosted', '{\"sync\":false}')",
        )
        .bind(&uid)
        .execute(&pool)
        .await
        .unwrap();

        let intent = Uuid::new_v4();
        let order_id = format!("ord_{}", Uuid::new_v4().simple());
        let checkout_id = format!("ch_{}", Uuid::new_v4().simple());
        query(
            "INSERT INTO creem_checkouts (id, user_id, product_id, creem_checkout_id, status) \
             VALUES ($1, $2, $3, $4, 'open')",
        )
        .bind(intent)
        .bind(&uid)
        .bind(product_id)
        .bind(&checkout_id)
        .execute(&pool)
        .await
        .unwrap();

        let sign = |payload: &[u8]| -> HeaderMap {
            let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).unwrap();
            mac.update(payload);
            let mut h = HeaderMap::new();
            h.insert(
                "creem-signature",
                hex::encode(mac.finalize().into_bytes()).parse().unwrap(),
            );
            h
        };

        // 1. Bad signature rejected with 403
        let evt_body = serde_json::to_vec(&json!({
            "id": format!("evt_{}", Uuid::new_v4().simple()),
            "eventType": "checkout.completed",
            "object": {
                "id": checkout_id,
                "request_id": intent.to_string(),
                "product": { "id": product_id },
                "order": { "id": order_id },
                "customer": { "id": "cust_test_123" },
                "metadata": { "still_checkout_id": intent.to_string() }
            }
        }))
        .unwrap();
        let bad = webhook(
            State(state.clone()),
            HeaderMap::new(),
            Bytes::from(evt_body.clone()),
        )
        .await;
        assert!(matches!(bad, Err(ApiError::Forbidden(_))));

        // 2. Valid checkout.completed grants lifetime entitlement
        let ok = webhook(
            State(state.clone()),
            sign(&evt_body),
            Bytes::from(evt_body.clone()),
        )
        .await
        .unwrap();
        assert_eq!(ok, StatusCode::OK);
        // Replay is idempotent
        let replay = webhook(State(state.clone()), sign(&evt_body), Bytes::from(evt_body))
            .await
            .unwrap();
        assert_eq!(replay, StatusCode::OK);

        let ent = query("SELECT plan, status, source FROM entitlements WHERE user_id = $1")
            .bind(&uid)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(ent.get::<String, _>("plan"), "lifetime");
        assert_eq!(ent.get::<String, _>("status"), "active");
        assert_eq!(ent.get::<String, _>("source"), "creem");
        assert!(has_active_lifetime(&pool, &uid).await.unwrap());
        assert_eq!(
            latest_customer_id(&pool, &uid).await.unwrap().as_deref(),
            Some("cust_test_123")
        );

        // 3. Refund revokes entitlement and lifetime grant
        let refund_body = serde_json::to_vec(&json!({
            "id": format!("evt_{}", Uuid::new_v4().simple()),
            "eventType": "refund.created",
            "object": {
                "id": "ref_test_1",
                "order": { "id": order_id },
                "metadata": { "still_checkout_id": intent.to_string() }
            }
        }))
        .unwrap();
        let rev = webhook(
            State(state.clone()),
            sign(&refund_body),
            Bytes::from(refund_body),
        )
        .await
        .unwrap();
        assert_eq!(rev, StatusCode::OK);

        let ent_after = query("SELECT status FROM entitlements WHERE user_id = $1")
            .bind(&uid)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(ent_after.get::<String, _>("status"), "revoked");
        assert!(!has_active_lifetime(&pool, &uid).await.unwrap());

        // Cleanup test rows
        let _ = query("DELETE FROM cloud_users WHERE id = $1")
            .bind(&uid)
            .execute(&pool)
            .await;
        let _ = query("DELETE FROM billing_lifetime_grants WHERE user_id = $1")
            .bind(&uid)
            .execute(&pool)
            .await;
    }

    #[test]
    fn extract_str_advances_across_missing_candidate_paths() {
        let payload = json!({
            "id": "ref_1",
            "order_id": "ord_fallback_999"
        });
        let found = extract_str(
            &payload,
            &[
                &["order", "id"],
                &["order_id"],
                &["transaction", "order"],
                &["transaction", "id"],
                &["transaction_id"],
            ],
        );
        assert_eq!(found, Some("ord_fallback_999"));
    }
}
