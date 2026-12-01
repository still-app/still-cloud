//! Durable checkout ownership and lifecycle. A provider create is attempted only
//! once per persisted intent; uncertain outcomes are recovered, never retried as
//! a second charge. This module does not grant subscription entitlements.
use anyhow::{Context, Result, bail, ensure};
use chrono::{DateTime, Utc};
use reqwest::Method;
use serde_json::{Value, json};
use sqlx_core::{query::query, query_scalar::query_scalar, row::Row, transaction::Transaction};
use sqlx_postgres::{PgPool, Postgres};
use uuid::Uuid;

use super::{Event, Paddle, PaddleHttpError, provider_id};
use crate::ApiError;

pub(super) enum Resolution {
    Retry,
    Done,
    Subscription(String, String), // verified subscription ID and owner
    OneTime(Value, String),       // verified one-time transaction and owner
}

struct ProviderTransaction {
    id: String,
    status: String,
    checkout_url: Option<String>,
    subscription_id: Option<String>,
    is_recurring: bool,
}

fn verified_transaction(
    value: &Value,
    intent: Uuid,
    expected: Option<&str>,
    paddle: &Paddle,
) -> Result<ProviderTransaction> {
    let id = value["id"]
        .as_str()
        .filter(|id| provider_id(id, "txn_"))
        .context("Invalid Paddle transaction identity")?;
    ensure!(
        expected.is_none_or(|expected| expected == id),
        "Paddle transaction identity changed"
    );
    ensure!(
        value["custom_data"]["still_checkout"]
            .as_str()
            .and_then(|v| Uuid::parse_str(v).ok())
            == Some(intent),
        "Paddle transaction is not bound to this checkout intent"
    );
    ensure!(
        value["collection_mode"] == "automatic",
        "Checkout is not automatically collected"
    );
    let items = value["items"]
        .as_array()
        .context("Missing Paddle transaction items")?;
    ensure!(
        items.len() == 1
            && items[0]["quantity"] == 1
            && items[0]["price"]["id"]
                .as_str()
                .is_some_and(|id| paddle.prices.iter().any(|allowed| allowed == id)),
        "Paddle transaction has unexpected checkout items"
    );
    let status = value["status"]
        .as_str()
        .context("Missing Paddle transaction status")?;
    ensure!(
        matches!(
            status,
            "draft" | "ready" | "billed" | "past_due" | "paid" | "completed" | "canceled"
        ),
        "Unsupported Paddle transaction status"
    );
    let subscription_id = value["subscription_id"].as_str().map(str::to_owned);
    ensure!(
        subscription_id
            .as_deref()
            .is_none_or(|id| provider_id(id, "sub_")),
        "Invalid Paddle transaction subscription"
    );
    let is_recurring =
        !value["billing_period"].is_null() || !items[0]["price"]["billing_cycle"].is_null();
    let checkout_url = value["checkout"]["url"]
        .as_str()
        .filter(|url| {
            reqwest::Url::parse(url).is_ok_and(|uri| {
                uri.scheme() == "https"
                    && uri.host_str().is_some()
                    && uri.username().is_empty()
                    && uri.password().is_none()
            })
        })
        .map(str::to_owned);
    Ok(ProviderTransaction {
        id: id.into(),
        status: status.into(),
        checkout_url,
        subscription_id,
        is_recurring,
    })
}

async fn enqueue(tx: &mut Transaction<'_, Postgres>, intent: Uuid) -> Result<()> {
    query("INSERT INTO billing_events(id,event_type,occurred_at,checkout_id) \
        SELECT $1,'checkout.reconcile',now(),$2 \
        WHERE NOT EXISTS(SELECT 1 FROM billing_events WHERE checkout_id=$2 AND processed_at IS NULL)")
        .bind(format!("checkout_{}", Uuid::new_v4())).bind(intent).execute(&mut **tx).await?;
    Ok(())
}

pub(super) async fn schedule(db: &PgPool, user: &str) -> Result<()> {
    let mut tx = db.begin().await?;
    for id in query_scalar::<Postgres, Uuid>(
        "SELECT id FROM billing_checkouts WHERE user_id=$1 AND phase IN('legacy','pending','open')",
    )
    .bind(user)
    .fetch_all(&mut *tx)
    .await?
    {
        enqueue(&mut tx, id).await?;
    }
    tx.commit().await?;
    Ok(())
}

/// Only recognized events for an existing server-issued intent enter the inbox.
/// Provider bodies and customer information are never stored in that inbox.
pub(super) async fn queue_notification(db: &PgPool, event: &Event) -> Result<bool, ApiError> {
    let transaction_event = matches!(
        event.event_type.as_str(),
        "transaction.created"
            | "transaction.updated"
            | "transaction.paid"
            | "transaction.completed"
            | "transaction.canceled"
            | "transaction.payment_failed"
    );
    if !transaction_event && !event.event_type.starts_with("subscription.") {
        return Ok(false);
    }
    let transaction = if transaction_event {
        event.data["id"].as_str()
    } else {
        event.data["transaction_id"].as_str()
    };
    let subscription = if transaction_event {
        event.data["subscription_id"].as_str()
    } else {
        event.data["id"].as_str()
    };
    if !provider_id(&event.event_id, "evt_")
        || transaction.is_some_and(|id| !provider_id(id, "txn_"))
        || subscription.is_some_and(|id| !provider_id(id, "sub_"))
    {
        return Err(ApiError::BadRequest("invalid Paddle identifier".into()));
    }
    let reference = event.data["custom_data"]["still_checkout"]
        .as_str()
        .and_then(|id| Uuid::parse_str(id).ok());
    let mut tx = db.begin().await?;
    let intent = query_scalar::<Postgres, Uuid>(
        "SELECT id FROM billing_checkouts WHERE transaction_id=$1 \
        UNION ALL SELECT id FROM billing_checkouts WHERE id=$2 \
        AND NOT EXISTS(SELECT 1 FROM billing_checkouts WHERE transaction_id=$1) LIMIT 1",
    )
    .bind(transaction)
    .bind(reference)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(intent) = intent else {
        tx.commit().await?;
        // Recurring payments have no original checkout intent. Let the common
        // subscription inbox route completed renewals by their subscription.
        return Ok(transaction_event
            && !(event.event_type == "transaction.completed" && subscription.is_some()));
    };
    query("INSERT INTO billing_events(id,event_type,occurred_at,subscription_id,transaction_id,checkout_id) \
        VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(id) DO NOTHING")
        .bind(&event.event_id).bind(&event.event_type).bind(event.occurred_at).bind(subscription).bind(transaction).bind(intent).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(true)
}

async fn locate(
    paddle: &Paddle,
    tx: &mut Transaction<'_, Postgres>,
    intent: Uuid,
    created: DateTime<Utc>,
    after: Option<String>,
    through: Option<DateTime<Utc>>,
) -> Result<Option<Value>> {
    let through = through.unwrap_or_else(Utc::now);
    let mut after = after;
    // Persist progress over a fixed scan window. A busy merchant cannot strand
    // recovery by continually adding newer transactions to an unbounded scan.
    for _ in 0..3 {
        let mut url = reqwest::Url::parse(&format!("{}/transactions", paddle.api))?;
        {
            let mut query = url.query_pairs_mut();
            query
                .append_pair("origin", "api")
                .append_pair("per_page", "30")
                .append_pair("order_by", "id[ASC]")
                .append_pair(
                    "created_at[GTE]",
                    &(created - chrono::Duration::minutes(5)).to_rfc3339(),
                )
                .append_pair("created_at[LTE]", &through.to_rfc3339());
            if let Some(after) = &after {
                query.append_pair("after", after);
            }
        }
        let path = format!("{}?{}", url.path(), url.query().unwrap_or_default());
        let response = paddle.request_envelope(Method::GET, &path, None).await?;
        let values = response["data"]
            .as_array()
            .context("Missing Paddle transaction page")?;
        ensure!(
            values.len() <= 30,
            "Paddle transaction page exceeds its declared limit"
        );
        for value in values {
            if value["custom_data"]["still_checkout"]
                .as_str()
                .and_then(|v| Uuid::parse_str(v).ok())
                == Some(intent)
            {
                return Ok(Some(value.clone()));
            }
        }
        let more = response["meta"]["pagination"]["has_more"]
            .as_bool()
            .context("Missing Paddle pagination status")?;
        if !more {
            // Absence is not proof that a timed-out create never took effect.
            // Keep ownership and rescan later; never issue a second POST here.
            query("UPDATE billing_checkouts SET recovery_after=NULL,recovery_through=NULL WHERE id=$1")
                .bind(intent).execute(&mut **tx).await?;
            return Ok(None);
        }
        let next = values
            .last()
            .and_then(|v| v["id"].as_str())
            .filter(|id| provider_id(id, "txn_"))
            .context("Invalid Paddle pagination cursor")?;
        ensure!(
            after.as_deref() != Some(next),
            "Paddle pagination did not advance"
        );
        after = Some(next.into());
        query("UPDATE billing_checkouts SET recovery_after=$2,recovery_through=$3 WHERE id=$1")
            .bind(intent)
            .bind(&after)
            .bind(through)
            .execute(&mut **tx)
            .await?;
    }
    Ok(None)
}

async fn save_transaction(
    tx: &mut Transaction<'_, Postgres>,
    intent: Uuid,
    transaction: &ProviderTransaction,
) -> Result<()> {
    let phase = match transaction.status.as_str() {
        "canceled" => "closed",
        "paid" | "completed" => "paid",
        _ => "open",
    };
    // Closed ownership is terminal. A late create response cannot resurrect a
    // checkout canceled by another request, and paid must never regress to open.
    query(
        "UPDATE billing_checkouts SET transaction_id=COALESCE(transaction_id,$2), \
        checkout_url=COALESCE($3,checkout_url),provider_status=$4, \
        phase=CASE WHEN phase='closed' THEN 'closed' WHEN phase='paid' AND $5='open' THEN 'paid' \
                   WHEN phase='legacy' AND $5='open' THEN 'legacy' ELSE $5 END, \
        updated_at=now(),recovery_after=NULL,recovery_through=NULL \
        WHERE id=$1 AND (transaction_id IS NULL OR transaction_id=$2)",
    )
    .bind(intent)
    .bind(&transaction.id)
    .bind(&transaction.checkout_url)
    .bind(&transaction.status)
    .bind(phase)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub(super) async fn reconcile_event(
    paddle: &Paddle,
    tx: &mut Transaction<'_, Postgres>,
    intent: Uuid,
    notified_transaction: Option<&str>,
) -> Result<Resolution> {
    let row = query("SELECT user_id,transaction_id,phase,created_at,recovery_after,recovery_through FROM billing_checkouts WHERE id=$1 FOR UPDATE")
        .bind(intent).fetch_optional(&mut **tx).await?;
    let Some(row) = row else {
        return Ok(Resolution::Done);
    };
    let user: String = row.get("user_id");
    let phase: String = row.get("phase");
    if phase == "closed" {
        return Ok(Resolution::Done);
    }
    let known: Option<String> = row.get("transaction_id");
    if known
        .as_deref()
        .zip(notified_transaction)
        .is_some_and(|(known, notified)| known != notified)
    {
        return Ok(Resolution::Done);
    }
    let value = if let Some(id) = known.as_deref().or(notified_transaction) {
        paddle
            .request(Method::GET, &format!("/transactions/{id}"), None)
            .await?
    } else {
        let Some(value) = locate(
            paddle,
            tx,
            intent,
            row.get("created_at"),
            row.get("recovery_after"),
            row.get("recovery_through"),
        )
        .await?
        else {
            return Ok(Resolution::Retry);
        };
        value
    };
    let transaction = verified_transaction(
        &value,
        intent,
        known.as_deref().or(notified_transaction),
        paddle,
    )?;
    save_transaction(tx, intent, &transaction).await?;
    match transaction.status.as_str() {
        "paid" | "completed" => match transaction.subscription_id {
            Some(subscription) => Ok(Resolution::Subscription(subscription, user)),
            None if !transaction.is_recurring => Ok(Resolution::OneTime(value, user)),
            None => Ok(Resolution::Retry),
        },
        _ => Ok(Resolution::Done),
    }
}

fn pending() -> ApiError {
    ApiError::Conflict { code:"checkout_pending",message:"Payment preparation is being confirmed. Do not start another payment; refresh this account or contact support if it remains pending.".into() }
}
fn subscription_in_use() -> ApiError {
    ApiError::Conflict {
        code: "subscription_in_use",
        message: "This account already has active Still Cloud access.".into(),
    }
}

async fn close(tx: &mut Transaction<'_, Postgres>, id: Uuid) -> Result<()> {
    query("UPDATE billing_checkouts SET phase='closed',updated_at=now() WHERE id=$1")
        .bind(id)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

enum Admission {
    Create(Uuid),
    Reuse(String),
    Pending,
    ExistingSubscription,
}

/// The one account admission boundary owns legacy adoption, link reuse and a
/// new durable reservation. It commits before the single external create call.
async fn admit(paddle: &Paddle, db: &PgPool, user: &str) -> Result<Admission> {
    let mut tx = db.begin().await?;
    ensure!(
        query_scalar::<Postgres, String>("SELECT id FROM cloud_users WHERE id=$1 FOR UPDATE")
            .bind(user)
            .fetch_optional(&mut *tx)
            .await?
            .is_some(),
        "Checkout account no longer exists"
    );
    let rows = query("SELECT id,transaction_id,phase FROM billing_checkouts WHERE user_id=$1 AND phase<>'closed' ORDER BY created_at DESC,id")
        .bind(user).fetch_all(&mut *tx).await?;
    let mut open = Vec::new();
    let mut waiting = false;
    let mut subscribed = false;
    for row in rows {
        let id: Uuid = row.get("id");
        let transaction_id: Option<String> = row.get("transaction_id");
        let Some(transaction_id) = transaction_id else {
            enqueue(&mut tx, id).await?;
            waiting = true;
            continue;
        };
        let value = paddle
            .request(
                Method::GET,
                &format!("/transactions/{transaction_id}"),
                None,
            )
            .await?;
        let transaction = verified_transaction(&value, id, Some(&transaction_id), paddle)?;
        match transaction.status.as_str() {
            "canceled" => {
                save_transaction(&mut tx, id, &transaction).await?;
            }
            "paid" | "completed" => {
                if let Some(subscription) = &transaction.subscription_id {
                    let current = paddle
                        .request(Method::GET, &format!("/subscriptions/{subscription}"), None)
                        .await?;
                    ensure!(
                        current["id"] == *subscription,
                        "Paddle subscription identity changed"
                    );
                    if current["status"] == "canceled" {
                        save_transaction(&mut tx, id, &transaction).await?;
                        close(&mut tx, id).await?;
                    } else {
                        save_transaction(&mut tx, id, &transaction).await?;
                        enqueue(&mut tx, id).await?;
                        subscribed = true;
                    }
                } else if !transaction.is_recurring {
                    save_transaction(&mut tx, id, &transaction).await?;
                    super::adjustments::reconcile_one_time(paddle, &mut tx, user, &value).await?;
                    super::adjustments::project(&mut tx, user).await?;
                    if super::adjustments::has_active_one_time(&mut tx, user).await? {
                        subscribed = true;
                    } else {
                        close(&mut tx, id).await?;
                    }
                } else {
                    save_transaction(&mut tx, id, &transaction).await?;
                    enqueue(&mut tx, id).await?;
                    waiting = true;
                }
            }
            _ => {
                open.push((id, transaction));
            }
        }
    }
    // Reconcile subscriptions created by older versions even if their original
    // checkout row was already closed. A failed payment is managed, not bought
    // again as a second recurring subscription.
    if !subscribed && !waiting && super::adjustments::has_active_one_time(&mut tx, user).await? {
        subscribed = true;
    }
    if !subscribed && !waiting {
        for id in query_scalar::<Postgres, String>(
            "SELECT id FROM billing_subscriptions WHERE user_id=$1 AND status<>'canceled'",
        )
        .bind(user)
        .fetch_all(&mut *tx)
        .await?
        {
            let value = paddle
                .request(Method::GET, &format!("/subscriptions/{id}"), None)
                .await?;
            ensure!(value["id"] == id, "Paddle subscription identity changed");
            if value["status"] != "canceled" {
                subscribed = true;
                break;
            }
        }
    }
    let keep = if !subscribed && !waiting {
        open.first().map(|(id, _)| *id)
    } else {
        None
    };
    let mut reusable = None;
    for (id, transaction) in open {
        if Some(id) == keep {
            reusable = Some((id, transaction));
        } else {
            let value = paddle
                .request(
                    Method::PATCH,
                    &format!("/transactions/{}", transaction.id),
                    Some(json!({"status":"canceled"})),
                )
                .await?;
            let canceled = verified_transaction(&value, id, Some(&transaction.id), paddle)?;
            ensure!(
                canceled.status == "canceled",
                "Paddle did not confirm checkout cancellation"
            );
            save_transaction(&mut tx, id, &canceled).await?;
        }
    }
    let reusable = if let Some((id, transaction)) = reusable {
        save_transaction(&mut tx, id, &transaction).await?;
        query("UPDATE billing_checkouts SET phase='open',updated_at=now() WHERE id=$1")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        transaction.checkout_url
    } else {
        None
    };
    let decision = if subscribed {
        Admission::ExistingSubscription
    } else if waiting {
        Admission::Pending
    } else if keep.is_some() {
        match reusable {
            Some(url) => Admission::Reuse(url),
            None => Admission::Pending,
        }
    } else {
        let id = Uuid::new_v4();
        query("INSERT INTO billing_checkouts(id,user_id,phase) VALUES($1,$2,'pending')")
            .bind(id)
            .bind(user)
            .execute(&mut *tx)
            .await?;
        enqueue(&mut tx, id).await?;
        Admission::Create(id)
    };
    tx.commit().await?;
    Ok(decision)
}

pub(super) async fn begin(paddle: &Paddle, db: &PgPool, user: &str) -> Result<String, ApiError> {
    let decision = admit(paddle, db, user).await.map_err(|error| {
        tracing::warn!(%error,"Paddle checkout admission failed");
        ApiError::BillingUnavailable
    })?;
    let intent = match decision {
        Admission::Reuse(url) => return Ok(url),
        Admission::Pending => return Err(pending()),
        Admission::ExistingSubscription => return Err(subscription_in_use()),
        Admission::Create(id) => id,
    };
    let created = paddle.request(Method::POST,"/transactions",Some(json!({"items":[{"price_id":paddle.prices[0],"quantity":1}],"collection_mode":"automatic","custom_data":{"still_checkout":intent}}))).await;
    let value = match created {
        Ok(value) => value,
        Err(error) => {
            if error
                .downcast_ref::<PaddleHttpError>()
                .is_some_and(|error| matches!(error.0.as_u16(), 400 | 401 | 403 | 404 | 405 | 422))
            {
                query("UPDATE billing_checkouts SET phase='closed',updated_at=now() WHERE id=$1 AND phase='pending' AND transaction_id IS NULL").bind(intent).execute(db).await?;
                return Err(ApiError::BillingUnavailable);
            }
            tracing::warn!(%error,"Paddle checkout outcome remains unconfirmed");
            return Err(pending());
        }
    };
    let confirmed = async {
        let transaction = verified_transaction(&value, intent, None, paddle)?;
        let mut tx = db.begin().await?;
        let row =
            query("SELECT transaction_id,phase FROM billing_checkouts WHERE id=$1 FOR UPDATE")
                .bind(intent)
                .fetch_optional(&mut *tx)
                .await?
                .context("Checkout intent no longer exists")?;
        let existing: Option<String> = row.get("transaction_id");
        ensure!(
            existing.as_deref().is_none_or(|id| id == transaction.id),
            "Paddle returned a conflicting checkout transaction"
        );
        let phase: String = row.get("phase");
        if phase == "closed" || phase == "paid" {
            bail!("Checkout was already settled");
        }
        save_transaction(&mut tx, intent, &transaction).await?;
        let url = transaction
            .checkout_url
            .context("Paddle checkout URL is not available yet")?;
        tx.commit().await?;
        Ok::<_, anyhow::Error>(url)
    }
    .await;
    confirmed.map_err(|error| {
        tracing::warn!(%error,"Paddle checkout binding will be recovered");
        pending()
    })
}
