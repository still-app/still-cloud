use std::{collections::BTreeSet, env, fs, sync::Arc, time::Duration};

use anyhow::{Context, Result, anyhow, ensure};
use axum::{
    Json,
    body::Bytes,
    extract::{Extension, State},
    http::{HeaderMap, StatusCode},
};
use chrono::{DateTime, Utc};
use hmac::{Hmac, Mac};
use reqwest::Method;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::Sha256;
use sqlx_core::{query::query, query_scalar::query_scalar, row::Row, transaction::Transaction};
use sqlx_postgres::{PgPool, Postgres};
use tracing::warn;
use uuid::Uuid;

use crate::{ApiError, AppState, AuthUser};

#[path = "billing_adjustments.rs"]
mod adjustments;
#[path = "billing_checkout.rs"]
mod checkout_attempts;
#[path = "billing_web.rs"]
mod web;
pub(crate) use web::checkout_page;

#[derive(Debug)]
struct PaddleHttpError(StatusCode);

impl std::fmt::Display for PaddleHttpError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "Paddle returned HTTP {}", self.0)
    }
}
impl std::error::Error for PaddleHttpError {}

// Secrets intentionally have no Debug implementation and are read from files.
pub(crate) struct Paddle {
    api: &'static str,
    api_key: String,
    webhook_secret: String,
    client_token: String,
    prices: Vec<String>,
    sandbox: bool,
    client: reqwest::Client,
}

impl Paddle {
    pub(crate) fn from_env() -> Result<Option<Arc<Self>>> {
        let Ok(key_file) = env::var("PADDLE_API_KEY_FILE") else {
            for name in [
                "PADDLE_WEBHOOK_SECRET_FILE",
                "PADDLE_CLIENT_TOKEN",
                "PADDLE_PRICE_IDS",
            ] {
                ensure!(
                    env::var(name).is_err(),
                    "{name} requires PADDLE_API_KEY_FILE"
                );
            }
            return Ok(None);
        };
        let sandbox = match env::var("PADDLE_ENVIRONMENT").as_deref() {
            Ok("sandbox") => true,
            Ok("production") => false,
            _ => return Err(anyhow!("PADDLE_ENVIRONMENT must be sandbox or production")),
        };
        let secret_file = env::var("PADDLE_WEBHOOK_SECRET_FILE")?;
        let client_token = env::var("PADDLE_CLIENT_TOKEN")?;
        ensure!(
            client_token.starts_with(if sandbox { "test_" } else { "live_" })
                && client_token
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_'),
            "PADDLE_CLIENT_TOKEN must match the selected environment"
        );
        let prices: Vec<_> = env::var("PADDLE_PRICE_IDS")?
            .split(',')
            .map(str::trim)
            .map(str::to_owned)
            .collect();
        ensure!(
            !prices.is_empty() && prices.iter().all(|p| provider_id(p, "pri_")),
            "PADDLE_PRICE_IDS is invalid"
        );
        let api_key = fs::read_to_string(key_file)?.trim().to_owned();
        let webhook_secret = fs::read_to_string(secret_file)?.trim().to_owned();
        ensure!(
            !api_key.is_empty() && !webhook_secret.is_empty(),
            "Paddle secret files must not be empty"
        );
        Ok(Some(Arc::new(Self {
            api: if sandbox {
                "https://sandbox-api.paddle.com"
            } else {
                "https://api.paddle.com"
            },
            api_key,
            webhook_secret,
            client_token,
            prices,
            sandbox,
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
        })))
    }

    async fn request(&self, method: Method, path: &str, body: Option<Value>) -> Result<Value> {
        self.request_envelope(method, path, body)
            .await?
            .get("data")
            .cloned()
            .context("Missing Paddle response data")
    }

    async fn request_envelope(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<Value> {
        let mut request = self
            .client
            .request(method, format!("{}{path}", self.api))
            .bearer_auth(&self.api_key)
            .header("Paddle-Version", "1");
        if let Some(body) = body {
            request = request.json(&body);
        }
        // Never surface provider bodies: they can contain customer data.
        let mut response = request.send().await.context("Paddle request failed")?;
        if !response.status().is_success() {
            return Err(PaddleHttpError(response.status()).into());
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .context("Paddle response interrupted")?
        {
            ensure!(
                bytes.len().saturating_add(chunk.len()) <= 4 * 1024 * 1024,
                "Paddle response exceeds size limit"
            );
            bytes.extend_from_slice(&chunk);
        }
        serde_json::from_slice(&bytes).context("Invalid Paddle response")
    }

    pub(crate) fn start(self: &Arc<Self>, db: PgPool) {
        let paddle = self.clone();
        tokio::spawn(async move {
            let mut timer = tokio::time::interval(Duration::from_secs(5));
            let mut maintenance_at = 0;
            loop {
                timer.tick().await;
                if Utc::now().timestamp() >= maintenance_at {
                    let maintenance = maintain_queue(&db).await;
                    if let Err(error) = maintenance {
                        warn!(%error, "Paddle maintenance failed");
                    }
                    maintenance_at = Utc::now().timestamp() + 3600;
                }
                for _ in 0..16 {
                    match paddle.process_one(&db).await {
                        Ok(true) => {}
                        Ok(false) => break,
                        Err(error) => {
                            warn!(%error, "Paddle reconciliation failed");
                            break;
                        }
                    }
                }
            }
        });
    }

    async fn process_one(&self, db: &PgPool) -> Result<bool> {
        let mut tx = db.begin().await?;
        let event = query(
            "SELECT id, subscription_id, transaction_id, checkout_id, adjustment_id FROM billing_events \
            WHERE processed_at IS NULL AND next_attempt_at <= now() \
            ORDER BY next_attempt_at LIMIT 1",
        )
        .fetch_optional(&mut *tx)
        .await?;
        let Some(event) = event else {
            return Ok(false);
        };
        let event_id: String = event.get("id");
        let mut subscription_id: Option<String> = event.get("subscription_id");
        let mut transaction_id: Option<String> = event.get("transaction_id");
        let checkout_id: Option<Uuid> = event.get("checkout_id");
        if let Some(id) = event.get::<Option<String>, _>("adjustment_id") {
            match adjustments::resolve_route(self, &id).await {
                Ok((subscription, transaction)) => {
                    subscription_id = subscription;
                    transaction_id = Some(transaction);
                }
                Err(error) => {
                    tx.rollback().await?;
                    query("UPDATE billing_events SET next_attempt_at=now()+interval '1 minute' WHERE id=$1").bind(&event_id).execute(db).await?;
                    return Err(error);
                }
            }
        }
        let user_id = if let Some(checkout_id) = checkout_id {
            query_scalar::<Postgres, String>("SELECT user_id FROM billing_checkouts WHERE id=$1")
                .bind(checkout_id)
                .fetch_optional(&mut *tx)
                .await?
        } else {
            query_scalar::<Postgres, String>(
                "SELECT user_id FROM billing_subscriptions WHERE id=$1 \
            UNION SELECT user_id FROM billing_transactions WHERE id=$2 \
            UNION SELECT user_id FROM billing_checkouts WHERE transaction_id=$2 \
            UNION SELECT user_id FROM billing_lifetime_grants WHERE transaction_id=$2 LIMIT 1",
            )
            .bind(&subscription_id)
            .bind(&transaction_id)
            .fetch_optional(&mut *tx)
            .await?
        };
        let Some(user_id) = user_id else {
            // Lifecycle events may arrive before subscription.created. Retry
            // after the server-issued checkout establishes ownership.
            query(
                "UPDATE billing_events SET next_attempt_at=now()+interval '1 minute' WHERE id=$1",
            )
            .bind(&event_id)
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            return Ok(true);
        };
        // All lifecycle writers acquire account ownership before the checkout
        // row. This shares one admission boundary with creation and deletion.
        let exists =
            query_scalar::<Postgres, String>("SELECT id FROM cloud_users WHERE id=$1 FOR UPDATE")
                .bind(&user_id)
                .fetch_optional(&mut *tx)
                .await?;
        if exists.is_none() {
            if let Some(txn_id) = transaction_id.as_deref() {
                let has_grant = query_scalar::<Postgres, bool>(
                    "SELECT EXISTS(SELECT 1 FROM billing_lifetime_grants \
                     WHERE user_id = $1 AND transaction_id = $2 AND revoked_at IS NULL)",
                )
                .bind(&user_id)
                .bind(txn_id)
                .fetch_one(&mut *tx)
                .await?;
                if has_grant {
                    if let Err(error) = adjustments::reconcile_deleted_lifetime_grant(
                        self, &mut tx, &user_id, txn_id,
                    )
                    .await
                    {
                        tx.rollback().await?;
                        query(
                            "UPDATE billing_events SET next_attempt_at=now()+interval '1 minute' WHERE id=$1",
                        )
                        .bind(&event_id)
                        .execute(db)
                        .await?;
                        return Err(error);
                    }
                    query("UPDATE billing_events SET processed_at=now() WHERE id=$1")
                        .bind(&event_id)
                        .execute(&mut *tx)
                        .await?;
                }
            }
            tx.commit().await?;
            return Ok(true);
        }
        // Claim only after account ownership. Deletion takes the same account
        // lock before cascading checkouts/events; event-first locking deadlocks.
        let claimed = query_scalar::<Postgres, String>(
            "SELECT id FROM billing_events WHERE id=$1 AND processed_at IS NULL \
             AND next_attempt_at<=now() FOR UPDATE SKIP LOCKED",
        )
        .bind(&event_id)
        .fetch_optional(&mut *tx)
        .await?;
        if claimed.is_none() {
            tx.commit().await?;
            return Ok(true);
        }
        let mut one_time_transaction: Option<Value> = None;
        if let Some(checkout_id) = checkout_id {
            match checkout_attempts::reconcile_event(
                self,
                &mut tx,
                checkout_id,
                transaction_id.as_deref(),
            )
            .await
            {
                Ok(checkout_attempts::Resolution::Retry) => {
                    query("UPDATE billing_events SET next_attempt_at=now()+interval '1 minute' WHERE id=$1").bind(&event_id).execute(&mut *tx).await?;
                    tx.commit().await?;
                    return Ok(true);
                }
                Ok(checkout_attempts::Resolution::Subscription(id, owner)) => {
                    ensure!(owner == user_id, "Paddle checkout ownership changed");
                    subscription_id = Some(id);
                }
                Ok(checkout_attempts::Resolution::OneTime(value, owner)) => {
                    ensure!(owner == user_id, "Paddle checkout ownership changed");
                    one_time_transaction = Some(value);
                }
                Ok(checkout_attempts::Resolution::Done) => {
                    query("UPDATE billing_events SET processed_at=now() WHERE id=$1")
                        .bind(&event_id)
                        .execute(&mut *tx)
                        .await?;
                    tx.commit().await?;
                    return Ok(true);
                }
                Err(error) => {
                    query("UPDATE billing_events SET next_attempt_at=now()+interval '1 minute' WHERE id=$1").bind(&event_id).execute(&mut *tx).await?;
                    tx.commit().await?;
                    return Err(error);
                }
            }
        }
        if subscription_id.is_none() {
            let value = match one_time_transaction {
                Some(value) => value,
                None => {
                    let txn_id = transaction_id
                        .as_deref()
                        .filter(|id| provider_id(id, "txn_"))
                        .context("Billing event has no subscription or transaction route")?;
                    match self
                        .request(Method::GET, &format!("/transactions/{txn_id}"), None)
                        .await
                    {
                        Ok(value) => value,
                        Err(error) => {
                            query("UPDATE billing_events SET next_attempt_at=now()+interval '1 minute' WHERE id=$1")
                                .bind(&event_id).execute(&mut *tx).await?;
                            tx.commit().await?;
                            return Err(error);
                        }
                    }
                }
            };
            if let Err(error) =
                adjustments::reconcile_one_time(self, &mut tx, &user_id, &value).await
            {
                tx.rollback().await?;
                query(
                    "UPDATE billing_events SET next_attempt_at=now()+interval '1 minute' WHERE id=$1",
                )
                .bind(&event_id)
                .execute(db)
                .await?;
                return Err(error);
            }
            adjustments::project(&mut tx, &user_id).await?;
            query("UPDATE billing_events SET processed_at=now() WHERE id=$1")
                .bind(&event_id)
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
            return Ok(true);
        }
        let subscription_id = subscription_id.context("Billing event has no subscription route")?;
        // Fetch current provider state instead of applying delivery snapshots.
        // This makes delayed and out-of-order notifications converge.
        let response = self
            .request(
                Method::GET,
                &format!("/subscriptions/{subscription_id}"),
                None,
            )
            .await;
        let subscription: Subscription = match response.and_then(|v| Ok(serde_json::from_value(v)?))
        {
            Ok(value) => value,
            Err(error) => {
                query("UPDATE billing_events SET next_attempt_at=now()+interval '1 minute' WHERE id=$1")
                    .bind(&event_id).execute(&mut *tx).await?;
                tx.commit().await?;
                return Err(error);
            }
        };
        ensure!(
            subscription.id == subscription_id && provider_id(&subscription.customer_id, "ctm_"),
            "Invalid Paddle subscription identity"
        );
        let eligible = subscription.current_billing_period.is_some()
            && subscription
                .items
                .iter()
                .any(|item| self.prices.contains(&item.price.id));
        if let Some(period) = &subscription.current_billing_period {
            ensure!(
                period.starts_at < period.ends_at,
                "Invalid subscription billing period"
            );
        }
        let period_start = subscription
            .current_billing_period
            .as_ref()
            .map(|period| period.starts_at);
        let valid_until = subscription
            .current_billing_period
            .as_ref()
            .map(|period| period.ends_at);
        let changed = query("INSERT INTO billing_subscriptions \
            (id,user_id,customer_id,status,eligible,valid_until,provider_updated_at,period_start) VALUES ($1,$2,$3,$4,$5,$6,$7,$8) \
            ON CONFLICT(id) DO UPDATE SET status=EXCLUDED.status, eligible=EXCLUDED.eligible, \
            valid_until=EXCLUDED.valid_until, period_start=EXCLUDED.period_start, provider_updated_at=EXCLUDED.provider_updated_at, checked_at=now() \
            WHERE billing_subscriptions.user_id=EXCLUDED.user_id \
            AND billing_subscriptions.customer_id=EXCLUDED.customer_id \
            AND billing_subscriptions.provider_updated_at <= EXCLUDED.provider_updated_at")
            .bind(&subscription_id).bind(&user_id).bind(&subscription.customer_id)
            .bind(&subscription.status).bind(eligible).bind(valid_until).bind(subscription.updated_at).bind(period_start)
            .execute(&mut *tx).await?.rows_affected();
        if changed == 0 {
            let owned = query_scalar::<Postgres,bool>("SELECT EXISTS(SELECT 1 FROM billing_subscriptions WHERE id=$1 AND user_id=$2 AND customer_id=$3)").bind(&subscription_id).bind(&user_id).bind(&subscription.customer_id).fetch_one(&mut *tx).await?;
            ensure!(owned, "Paddle subscription ownership changed");
        }
        if let Err(error) = adjustments::reconcile(
            self,
            &mut tx,
            &user_id,
            &subscription,
            transaction_id.as_deref(),
        )
        .await
        {
            tx.rollback().await?;
            query(
                "UPDATE billing_events SET next_attempt_at=now()+interval '1 minute' WHERE id=$1",
            )
            .bind(&event_id)
            .execute(db)
            .await?;
            return Err(error);
        }
        adjustments::project(&mut tx, &user_id).await?;
        query("UPDATE billing_events SET processed_at=now() WHERE id=$1")
            .bind(&event_id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(true)
    }
}

async fn maintain_queue(db: &PgPool) -> Result<(), sqlx_core::Error> {
    query("DELETE FROM billing_events WHERE received_at < now()-interval '30 days'")
        .execute(db)
        .await?;
    // A paused subscription can resume without a new checkout. Keep checking it
    // so a missed resume notification cannot strand a paying account forever.
    query("INSERT INTO billing_events (id,event_type,occurred_at,subscription_id) \
        SELECT 'reconcile_'||gen_random_uuid()::text,'subscription.reconcile',now(),s.id \
        FROM billing_subscriptions s WHERE checked_at < now()-interval '1 hour' \
        AND status IN ('active','trialing','past_due','paused') \
        AND NOT EXISTS(SELECT 1 FROM billing_events e WHERE e.subscription_id=s.id AND e.processed_at IS NULL)")
        .execute(db)
        .await?;
    query("INSERT INTO billing_events(id,event_type,occurred_at,checkout_id) \
        SELECT 'checkout_'||gen_random_uuid()::text,'checkout.reconcile',now(),c.id \
        FROM billing_checkouts c WHERE phase IN('legacy','pending','open') AND updated_at<now()-interval '1 hour' \
        AND NOT EXISTS(SELECT 1 FROM billing_events e WHERE e.checkout_id=c.id AND e.processed_at IS NULL)")
        .execute(db).await?;
    Ok(())
}

#[derive(Deserialize)]
struct Subscription {
    id: String,
    customer_id: String,
    status: String,
    updated_at: DateTime<Utc>,
    current_billing_period: Option<BillingPeriod>,
    items: Vec<SubscriptionItem>,
}
#[derive(Deserialize)]
struct BillingPeriod {
    starts_at: DateTime<Utc>,
    ends_at: DateTime<Utc>,
}
#[derive(Deserialize)]
struct SubscriptionItem {
    price: Price,
}
#[derive(Deserialize)]
struct Price {
    id: String,
}

fn provider_id(value: &str, prefix: &str) -> bool {
    value.len() == prefix.len() + 26
        && value.starts_with(prefix)
        && value[prefix.len()..]
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
}

fn verify_signature(secret: &[u8], header: &str, body: &[u8], now: i64) -> bool {
    let mut timestamp = None;
    let mut signatures = Vec::new();
    for field in header.split(';') {
        let Some((key, value)) = field.trim().split_once('=') else {
            continue;
        };
        match key {
            "ts" if timestamp.is_none() => timestamp = Some(value),
            "ts" => return false,
            "h1" => signatures.push(value),
            _ => {}
        }
    }
    let Some(timestamp) = timestamp else {
        return false;
    };
    let Ok(seconds) = timestamp.parse::<i64>() else {
        return false;
    };
    if now.abs_diff(seconds) > 300 {
        return false;
    }
    let mut mac = Hmac::<Sha256>::new_from_slice(secret).expect("HMAC accepts any key length");
    mac.update(timestamp.as_bytes());
    mac.update(b":");
    mac.update(body);
    signatures.iter().any(|signature| {
        hex::decode(signature).is_ok_and(|decoded| mac.clone().verify_slice(&decoded).is_ok())
    })
}

#[derive(Deserialize)]
struct Event {
    event_id: String,
    event_type: String,
    occurred_at: DateTime<Utc>,
    data: Value,
}

pub(crate) async fn webhook(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<StatusCode, ApiError> {
    let paddle = state.paddle.as_ref().ok_or(ApiError::BillingUnavailable)?;
    let signature = headers
        .get("Paddle-Signature")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !verify_signature(
        paddle.webhook_secret.as_bytes(),
        signature,
        &body,
        Utc::now().timestamp(),
    ) {
        return Err(ApiError::Forbidden("invalid webhook signature".into()));
    }
    let event: Event = serde_json::from_slice(&body)
        .map_err(|_| ApiError::BadRequest("invalid Paddle event".into()))?;
    if adjustments::queue_notification(&state.db, &event).await? {
        return Ok(StatusCode::OK);
    }
    if checkout_attempts::queue_notification(&state.db, &event).await? {
        return Ok(StatusCode::OK);
    }
    let (subscription, transaction) = if event.event_type.starts_with("subscription.") {
        (
            event.data["id"].as_str(),
            event.data["transaction_id"].as_str(),
        )
    } else if event.event_type == "transaction.completed" {
        (
            event.data["subscription_id"].as_str(),
            event.data["id"].as_str(),
        )
    } else {
        return Ok(StatusCode::OK);
    };
    let Some(subscription) = subscription else {
        return Ok(StatusCode::OK);
    };
    if !provider_id(&event.event_id, "evt_")
        || !provider_id(subscription, "sub_")
        || transaction.is_some_and(|id| !provider_id(id, "txn_"))
    {
        return Err(ApiError::BadRequest("invalid Paddle identifier".into()));
    }
    query(
        "INSERT INTO billing_events (id,event_type,occurred_at,subscription_id,transaction_id) \
        VALUES ($1,$2,$3,$4,$5) ON CONFLICT(id) DO NOTHING",
    )
    .bind(event.event_id)
    .bind(event.event_type)
    .bind(event.occurred_at)
    .bind(subscription)
    .bind(transaction)
    .execute(&state.db)
    .await?;
    Ok(StatusCode::OK)
}

pub(crate) async fn status(
    State(state): State<AppState>,
    Extension(user): Extension<AuthUser>,
) -> Result<Json<Value>, ApiError> {
    if state.paddle.is_some() {
        checkout_attempts::schedule(&state.db, &user.id)
            .await
            .map_err(|error| {
                warn!(%error, "Paddle status reconciliation failed");
                ApiError::BillingUnavailable
            })?;
    }
    let customer = management_customer(&state.db, &user.id).await?;
    let creem_customer = crate::billing_creem::latest_customer_id(&state.db, &user.id).await?;
    let active_sub = query_scalar::<Postgres, bool>(
        "SELECT EXISTS(SELECT 1 FROM billing_subscriptions \
         WHERE user_id=$1 AND eligible=true AND status IN ('active','trialing') AND valid_until>now())",
    )
    .bind(&user.id)
    .fetch_one(&state.db)
    .await?;
    let active_paddle_lifetime = adjustments::has_active_one_time_pool(&state.db, &user.id).await?;
    let active_creem_lifetime =
        crate::billing_creem::has_active_lifetime(&state.db, &user.id).await?;
    let active_lifetime = active_paddle_lifetime || active_creem_lifetime;
    let active = active_sub || active_lifetime;
    let pending = query_scalar::<Postgres, bool>(
        "SELECT EXISTS(SELECT 1 FROM billing_checkouts WHERE user_id=$1 AND phase='pending')",
    )
    .bind(&user.id)
    .fetch_one(&state.db)
    .await?;
    let available = state.creem.is_some() || state.paddle.is_some();
    let provider = if state.creem.is_some() {
        "creem"
    } else if state.paddle.is_some() {
        "paddle"
    } else {
        "none"
    };
    let can_manage = (state.creem.is_some() && creem_customer.is_some())
        || (state.paddle.is_some() && customer.is_some());
    Ok(Json(json!({
        "available": available,
        "provider": provider,
        "canManage": can_manage,
        "hasActiveSubscription": active,
        "lifetime": active_lifetime,
        "checkoutPending": pending,
    })))
}

// The caller holds the cloud_users row lock, shared with checkout creation and
// subscription reconciliation. Never erase the only customer-portal binding
// while a subscription can still renew or an outstanding checkout can be paid.
pub(crate) async fn prepare_account_deletion(
    state: &AppState,
    tx: &mut Transaction<'_, Postgres>,
    user_id: &str,
) -> Result<(), ApiError> {
    let pending = query_scalar::<Postgres, bool>(
        "SELECT EXISTS(SELECT 1 FROM billing_checkouts WHERE user_id=$1 AND phase='pending') \
         OR EXISTS(SELECT 1 FROM creem_checkouts WHERE user_id=$1 AND status='open' \
                   AND created_at > now() - interval '30 minutes')",
    )
    .bind(user_id)
    .fetch_one(&mut **tx)
    .await?;
    if pending {
        return Err(ApiError::BillingAccountInUse);
    }
    let mut subscriptions: BTreeSet<String> =
        query_scalar::<Postgres, String>("SELECT id FROM billing_subscriptions WHERE user_id=$1")
            .bind(user_id)
            .fetch_all(&mut **tx)
            .await?
            .into_iter()
            .collect();
    let transactions = query_scalar::<Postgres, String>(
        "SELECT transaction_id FROM billing_checkouts WHERE user_id=$1 AND transaction_id IS NOT NULL",
    )
    .bind(user_id)
    .fetch_all(&mut **tx)
    .await?;
    if subscriptions.is_empty() && transactions.is_empty() {
        return Ok(());
    }
    let paddle = state.paddle.as_ref().ok_or(ApiError::BillingUnavailable)?;
    for id in transactions {
        let path = format!("/transactions/{id}");
        let transaction = paddle
            .request(Method::GET, &path, None)
            .await
            .map_err(|_| ApiError::BillingUnavailable)?;
        match transaction["status"].as_str() {
            Some("canceled") => {}
            Some("draft" | "ready") => {
                let canceled = paddle
                    .request(Method::PATCH, &path, Some(json!({"status":"canceled"})))
                    .await
                    .map_err(|_| ApiError::BillingUnavailable)?;
                if canceled["status"] != "canceled" {
                    return Err(ApiError::BillingAccountInUse);
                }
            }
            Some("paid" | "completed") => {
                if let Some(subscription) = transaction["subscription_id"]
                    .as_str()
                    .filter(|id| provider_id(id, "sub_"))
                {
                    subscriptions.insert(subscription.to_owned());
                } else {
                    let is_recurring = !transaction["billing_period"].is_null()
                        || transaction["items"].as_array().is_some_and(|items| {
                            items
                                .iter()
                                .any(|item| !item["price"]["billing_cycle"].is_null())
                        });
                    if is_recurring {
                        return Err(ApiError::BillingAccountInUse);
                    }
                }
            }
            _ => return Err(ApiError::BillingAccountInUse),
        }
    }
    for id in subscriptions {
        let subscription = paddle
            .request(Method::GET, &format!("/subscriptions/{id}"), None)
            .await
            .map_err(|_| ApiError::BillingUnavailable)?;
        if subscription["status"] != "canceled" {
            return Err(ApiError::BillingAccountInUse);
        }
    }
    Ok(())
}

pub(crate) async fn checkout(
    State(state): State<AppState>,
    Extension(user): Extension<AuthUser>,
) -> Result<Json<Value>, ApiError> {
    if let Some(creem) = state.creem.as_ref() {
        let url =
            crate::billing_creem::begin_checkout(creem, &state.db, &user.id, user.email.as_deref())
                .await?;
        return Ok(Json(json!({"url": url})));
    }
    let paddle = state.paddle.as_ref().ok_or(ApiError::BillingUnavailable)?;
    let url = checkout_attempts::begin(paddle, &state.db, &user.id).await?;
    Ok(Json(json!({"url": url})))
}

pub(crate) async fn portal(
    State(state): State<AppState>,
    Extension(user): Extension<AuthUser>,
) -> Result<Json<Value>, ApiError> {
    if let Some(creem) = state.creem.as_ref()
        && crate::billing_creem::latest_customer_id(&state.db, &user.id)
            .await?
            .is_some()
    {
        let url = crate::billing_creem::customer_portal(creem, &state.db, &user.id).await?;
        return Ok(Json(json!({"url": url})));
    }
    let paddle = state.paddle.as_ref().ok_or(ApiError::BillingUnavailable)?;
    let customer = management_customer(&state.db, &user.id)
        .await?
        .ok_or(ApiError::NotFound)?;
    let value = paddle
        .request(
            Method::POST,
            &format!("/customers/{customer}/portal-sessions"),
            Some(json!({})),
        )
        .await
        .map_err(|error| {
            warn!(%error,"Paddle portal failed");
            ApiError::BillingUnavailable
        })?;
    let url = value["urls"]["general"]["overview"]
        .as_str()
        .filter(|v| v.starts_with("https://"))
        .ok_or(ApiError::BillingUnavailable)?;
    Ok(Json(json!({"url":url})))
}

async fn management_customer(db: &PgPool, user_id: &str) -> Result<Option<String>, ApiError> {
    if let Some(customer) = query_scalar::<Postgres, String>(
        "SELECT customer_id FROM billing_subscriptions WHERE user_id=$1 \
        ORDER BY (status IN ('active','trialing','past_due','paused')) DESC, \
        valid_until DESC NULLS LAST,provider_updated_at DESC,id DESC LIMIT 1",
    )
    .bind(user_id)
    .fetch_optional(db)
    .await?
    {
        return Ok(Some(customer));
    }
    Ok(query_scalar(
        "SELECT customer_id FROM billing_transactions WHERE user_id=$1 \
        ORDER BY provider_updated_at DESC,id DESC LIMIT 1",
    )
    .bind(user_id)
    .fetch_optional(db)
    .await?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn authenticates_raw_bytes_and_rejects_replays_and_tampering() {
        let body = br#"{"event_type":"subscription.created"}"#;
        let mut mac = Hmac::<Sha256>::new_from_slice(b"endpoint-secret").unwrap();
        mac.update(b"1700000000:");
        mac.update(body);
        let signature = hex::encode(mac.finalize().into_bytes());
        let header = format!("ts=1700000000;h1=00;h1={signature}");
        assert!(verify_signature(
            b"endpoint-secret",
            &header,
            body,
            1700000300
        ));
        assert!(!verify_signature(
            b"endpoint-secret",
            &header,
            body,
            1700000301
        ));
        assert!(!verify_signature(
            b"endpoint-secret",
            &header,
            b"changed",
            1700000000
        ));
        assert!(!verify_signature(
            b"another-secret",
            &header,
            body,
            1700000000
        ));
        assert!(!verify_signature(
            b"endpoint-secret",
            &format!("{header};ts=1700000000"),
            body,
            1700000000
        ));
    }
}

#[cfg(test)]
#[path = "billing_tests.rs"]
mod reconciliation_tests;

#[cfg(test)]
#[path = "billing_test_provider.rs"]
mod test_provider;

#[cfg(test)]
#[path = "billing_checkout_tests.rs"]
mod checkout_tests;

#[cfg(test)]
#[path = "billing_adjustments_tests.rs"]
mod adjustments_tests;

#[cfg(test)]
#[path = "billing_admission_tests.rs"]
mod admission_tests;
