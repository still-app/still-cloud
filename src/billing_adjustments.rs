//! Verified money movements and a period-scoped entitlement projection.
//! No command in this module creates a refund, charge or subscription change.
use std::collections::HashSet;

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use reqwest::Method;
use serde_json::Value;
use sqlx_core::{query::query, transaction::Transaction};
use sqlx_postgres::{PgPool, Postgres};

use super::{Event, Paddle, Subscription, provider_id};
use crate::ApiError;

pub(super) async fn queue_notification(db: &PgPool, event: &Event) -> Result<bool, ApiError> {
    if !matches!(
        event.event_type.as_str(),
        "adjustment.created" | "adjustment.updated"
    ) {
        return Ok(false);
    }
    let id = event.data["id"]
        .as_str()
        .filter(|id| provider_id(id, "adj_"));
    let transaction = event.data["transaction_id"]
        .as_str()
        .filter(|id| provider_id(id, "txn_"));
    let subscription = event.data["subscription_id"].as_str();
    if !provider_id(&event.event_id, "evt_")
        || id.is_none()
        || transaction.is_none()
        || subscription.is_some_and(|id| !provider_id(id, "sub_"))
    {
        return Err(ApiError::BadRequest(
            "invalid Paddle adjustment identifier".into(),
        ));
    }
    query("INSERT INTO billing_events(id,event_type,occurred_at,adjustment_id,transaction_id,subscription_id) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(id) DO NOTHING")
        .bind(&event.event_id).bind(&event.event_type).bind(event.occurred_at).bind(id).bind(transaction).bind(subscription).execute(db).await?;
    Ok(true)
}

// Paddle exposes adjustment reads through the list endpoint with an ID filter.
// Treat a notification as a hint; its possibly stale status is never applied.
pub(super) async fn resolve_route(paddle: &Paddle, id: &str) -> Result<(Option<String>, String)> {
    ensure!(provider_id(id, "adj_"), "Invalid adjustment route");
    let values = paddle
        .request(Method::GET, &format!("/adjustments?id={id}"), None)
        .await?;
    let values = values
        .as_array()
        .context("Missing Paddle adjustment result")?;
    ensure!(
        values.len() == 1 && values[0]["id"] == id,
        "Paddle adjustment is not available yet"
    );
    let subscription = match values[0]["subscription_id"].as_str() {
        Some(sub) => {
            ensure!(provider_id(sub, "sub_"), "Invalid adjustment subscription");
            Some(sub.to_owned())
        }
        None => None,
    };
    let transaction = values[0]["transaction_id"]
        .as_str()
        .filter(|id| provider_id(id, "txn_"))
        .context("Adjustment has no transaction route")?;
    Ok((subscription, transaction.into()))
}

fn timestamp(value: &Value) -> Result<DateTime<Utc>> {
    Ok(
        DateTime::parse_from_rfc3339(value.as_str().context("Missing Paddle timestamp")?)?
            .with_timezone(&Utc),
    )
}
fn money(value: &Value, allow_negative: bool) -> Result<i64> {
    let raw = value.as_str().context("Missing Paddle minor-unit amount")?;
    ensure!(
        !raw.is_empty()
            && raw.len() <= 20
            && raw
                .strip_prefix('-')
                .unwrap_or(raw)
                .bytes()
                .all(|b| b.is_ascii_digit()),
        "Invalid Paddle minor-unit amount"
    );
    let value: i64 = raw.parse()?;
    ensure!(allow_negative || value >= 0, "Negative Paddle amount");
    value.checked_abs().context("Paddle amount is out of range")
}

async fn store_transaction(
    paddle: &Paddle,
    tx: &mut Transaction<'_, Postgres>,
    user: &str,
    subscription_id: Option<&str>,
    customer_id: &str,
    value: &Value,
) -> Result<String> {
    let id = value["id"]
        .as_str()
        .filter(|id| provider_id(id, "txn_"))
        .context("Invalid Paddle transaction")?;
    let subscription_matches = match subscription_id {
        Some(sub) => value["subscription_id"] == sub,
        None => value["subscription_id"].is_null(),
    };
    ensure!(
        subscription_matches && value["customer_id"] == customer_id,
        "Paddle financial ownership changed"
    );
    let status = value["status"]
        .as_str()
        .context("Missing transaction status")?;
    ensure!(
        matches!(
            status,
            "draft" | "ready" | "billed" | "past_due" | "paid" | "completed" | "canceled"
        ),
        "Invalid transaction status"
    );
    let currency = value["currency_code"]
        .as_str()
        .filter(|v| v.len() == 3 && v.bytes().all(|b| b.is_ascii_uppercase()))
        .context("Invalid transaction currency")?;
    let origin = value["origin"]
        .as_str()
        .context("Missing transaction origin")?;
    ensure!(
        matches!(
            origin,
            "api"
                | "web"
                | "subscription_recurring"
                | "subscription_import"
                | "subscription_update"
                | "subscription_charge"
                | "subscription_payment_method_change"
        ),
        "Unsupported transaction origin"
    );
    // Only configured Still prices can support Still Cloud entitlements.
    ensure!(
        value["items"]
            .as_array()
            .is_some_and(|items| items.iter().any(|item| item["price"]["id"]
                .as_str()
                .is_some_and(|id| paddle.prices.iter().any(|p| p == id)))),
        "Transaction has no eligible price"
    );
    let (start, end) = if value["billing_period"].is_null() {
        (None, None)
    } else {
        let start = timestamp(&value["billing_period"]["starts_at"])?;
        let end = timestamp(&value["billing_period"]["ends_at"])?;
        ensure!(start < end, "Invalid transaction period");
        (Some(start), Some(end))
    };
    let result = query("INSERT INTO billing_transactions(id,user_id,subscription_id,customer_id,origin,status,currency_code,total_minor,period_start,period_end,provider_updated_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) ON CONFLICT(id) DO UPDATE SET origin=EXCLUDED.origin,status=EXCLUDED.status,currency_code=EXCLUDED.currency_code,total_minor=EXCLUDED.total_minor,period_start=EXCLUDED.period_start,period_end=EXCLUDED.period_end,provider_updated_at=EXCLUDED.provider_updated_at,checked_at=now() WHERE billing_transactions.user_id=EXCLUDED.user_id AND billing_transactions.subscription_id IS NOT DISTINCT FROM EXCLUDED.subscription_id AND billing_transactions.customer_id=EXCLUDED.customer_id AND billing_transactions.provider_updated_at<=EXCLUDED.provider_updated_at")
        .bind(id).bind(user).bind(subscription_id).bind(customer_id).bind(origin).bind(status).bind(currency).bind(money(&value["details"]["totals"]["grand_total"],false)?).bind(start).bind(end).bind(timestamp(&value["updated_at"])?).execute(&mut **tx).await?;
    // Existing rows are still checked by the immutable identity in SQL. A stale
    // snapshot is harmless, but another account may never own this transaction.
    if result.rows_affected() == 0 {
        let owner=sqlx_core::query_scalar::query_scalar::<Postgres,bool>("SELECT EXISTS(SELECT 1 FROM billing_transactions WHERE id=$1 AND user_id=$2 AND subscription_id IS NOT DISTINCT FROM $3 AND customer_id=$4)").bind(id).bind(user).bind(subscription_id).bind(customer_id).fetch_one(&mut **tx).await?;
        ensure!(owner, "Paddle transaction is owned by another account");
    }
    Ok(id.into())
}

async fn store_adjustment(
    tx: &mut Transaction<'_, Postgres>,
    subscription_id: Option<&str>,
    customer_id: &str,
    transaction: &str,
    currency: &str,
    value: &Value,
) -> Result<()> {
    let id = value["id"]
        .as_str()
        .filter(|id| provider_id(id, "adj_"))
        .context("Invalid Paddle adjustment")?;
    let subscription_matches = match subscription_id {
        Some(sub) => value["subscription_id"] == sub,
        None => value["subscription_id"].is_null(),
    };
    ensure!(
        value["transaction_id"] == transaction
            && subscription_matches
            && value["customer_id"] == customer_id
            && value["currency_code"] == currency,
        "Paddle adjustment ownership/currency changed"
    );
    let action = value["action"]
        .as_str()
        .context("Missing adjustment action")?;
    ensure!(
        matches!(
            action,
            "refund"
                | "credit"
                | "chargeback"
                | "chargeback_reverse"
                | "chargeback_warning"
                | "chargeback_warning_reverse"
                | "credit_reverse"
        ),
        "Unsupported adjustment action"
    );
    let kind = value["type"].as_str().context("Missing adjustment type")?;
    ensure!(
        matches!(kind, "full" | "partial"),
        "Invalid adjustment type"
    );
    let status = value["status"]
        .as_str()
        .context("Missing adjustment status")?;
    ensure!(
        matches!(
            status,
            "pending_approval" | "approved" | "rejected" | "reversed"
        ),
        "Invalid adjustment status"
    );
    let total = money(&value["totals"]["total"], action.ends_with("_reverse"))?;
    query("INSERT INTO billing_adjustments(id,transaction_id,action,kind,status,currency_code,total_minor,provider_updated_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT(id) DO UPDATE SET action=EXCLUDED.action,kind=EXCLUDED.kind,status=EXCLUDED.status,currency_code=EXCLUDED.currency_code,total_minor=EXCLUDED.total_minor,provider_updated_at=EXCLUDED.provider_updated_at,checked_at=now() WHERE billing_adjustments.transaction_id=EXCLUDED.transaction_id AND billing_adjustments.provider_updated_at<=EXCLUDED.provider_updated_at")
        .bind(id).bind(transaction).bind(action).bind(kind).bind(status).bind(currency).bind(total).bind(timestamp(&value["updated_at"])?).execute(&mut **tx).await?;
    Ok(())
}

async fn refresh_transaction(
    paddle: &Paddle,
    tx: &mut Transaction<'_, Postgres>,
    user: &str,
    subscription_id: Option<&str>,
    customer_id: &str,
    value: &Value,
) -> Result<()> {
    let id = store_transaction(paddle, tx, user, subscription_id, customer_id, value).await?;
    let currency = value["currency_code"]
        .as_str()
        .context("Missing transaction currency")?;
    let mut after = None::<String>;
    for _ in 0..20 {
        let path = format!(
            "/adjustments?transaction_id={id}&per_page=50&order_by=id[ASC]{}",
            after
                .as_ref()
                .map(|v| format!("&after={v}"))
                .unwrap_or_default()
        );
        let response = paddle.request_envelope(Method::GET, &path, None).await?;
        let values = response["data"]
            .as_array()
            .context("Missing adjustment page")?;
        ensure!(values.len() <= 50, "Adjustment page exceeds limit");
        for value in values {
            store_adjustment(tx, subscription_id, customer_id, &id, currency, value).await?;
        }
        if response["meta"]["pagination"]["has_more"]
            .as_bool()
            .context("Missing adjustment pagination")?
        {
            let next = values
                .last()
                .and_then(|v| v["id"].as_str())
                .filter(|id| provider_id(id, "adj_"))
                .context("Invalid adjustment cursor")?;
            ensure!(
                after.as_deref() != Some(next),
                "Adjustment pagination did not advance"
            );
            after = Some(next.into());
        } else {
            return Ok(());
        }
    }
    anyhow::bail!("Adjustment reconciliation exceeds its bounded page budget")
}

/// Reconciles refund/chargeback adjustments against a preserved lifetime grant
/// after the user deleted their `cloud_users` row.
pub(super) async fn reconcile_deleted_lifetime_grant(
    paddle: &Paddle,
    tx: &mut Transaction<'_, Postgres>,
    user_id: &str,
    transaction_id: &str,
) -> Result<()> {
    ensure!(
        provider_id(transaction_id, "txn_"),
        "Invalid transaction route"
    );
    let txn = paddle
        .request(
            Method::GET,
            &format!("/transactions/{transaction_id}"),
            None,
        )
        .await?;
    let total_minor = money(&txn["details"]["totals"]["grand_total"], false)?;
    let mut refunded: i64 = 0;
    let mut disputed = false;
    let mut fully_refunded = false;
    let mut after = None::<String>;
    for _ in 0..20 {
        let path = format!(
            "/adjustments?transaction_id={transaction_id}&per_page=50&order_by=id[ASC]{}",
            after
                .as_ref()
                .map(|v| format!("&after={v}"))
                .unwrap_or_default()
        );
        let response = paddle.request_envelope(Method::GET, &path, None).await?;
        let values = response["data"]
            .as_array()
            .context("Missing adjustment page")?;
        ensure!(values.len() <= 50, "Adjustment page exceeds limit");
        for value in values {
            let action = value["action"].as_str().unwrap_or_default();
            let status = value["status"].as_str().unwrap_or_default();
            let kind = value["type"].as_str().unwrap_or_default();
            if status == "approved" {
                if action == "chargeback" {
                    disputed = true;
                } else if action == "refund" {
                    if kind == "full" {
                        fully_refunded = true;
                    }
                    refunded = refunded.saturating_add(money(&value["totals"]["total"], false)?);
                }
            }
        }
        if response["meta"]["pagination"]["has_more"]
            .as_bool()
            .context("Missing adjustment pagination")?
        {
            let next = values
                .last()
                .and_then(|v| v["id"].as_str())
                .filter(|id| provider_id(id, "adj_"))
                .context("Invalid adjustment cursor")?;
            ensure!(
                after.as_deref() != Some(next),
                "Adjustment pagination did not advance"
            );
            after = Some(next.into());
        } else {
            break;
        }
    }
    let revoked = disputed || fully_refunded || (total_minor > 0 && refunded >= total_minor);
    if revoked {
        query(
            "UPDATE billing_lifetime_grants SET revoked_at = now() \
             WHERE user_id = $1 AND transaction_id = $2 AND revoked_at IS NULL",
        )
        .bind(user_id)
        .bind(transaction_id)
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

pub(super) async fn reconcile_one_time(
    paddle: &Paddle,
    tx: &mut Transaction<'_, Postgres>,
    user: &str,
    value: &Value,
) -> Result<()> {
    ensure!(
        value["subscription_id"].is_null(),
        "Expected one-time transaction without subscription"
    );
    let customer_id = value["customer_id"]
        .as_str()
        .filter(|id| provider_id(id, "ctm_"))
        .context("Invalid Paddle customer identity")?;
    refresh_transaction(paddle, tx, user, None, customer_id, value).await
}

pub(super) async fn active_one_time_transaction_id(
    tx: &mut Transaction<'_, Postgres>,
    user: &str,
) -> Result<Option<String>> {
    let active_id = sqlx_core::query_scalar::query_scalar::<Postgres, String>(
        r#"
        WITH funding AS (
            SELECT t.id, t.total_minor, t.provider_updated_at,
                COALESCE(bool_or(a.action='chargeback' AND a.status='approved'),false) AS disputed,
                COALESCE(bool_or(a.action='refund' AND a.kind='full' AND a.status='approved'),false) AS fully_refunded,
                COALESCE(sum(a.total_minor) FILTER(WHERE a.action='refund' AND a.status='approved'),0) AS refunded
            FROM billing_transactions t
            LEFT JOIN billing_adjustments a ON a.transaction_id=t.id
            WHERE t.user_id=$1 AND t.subscription_id IS NULL AND t.status IN('paid','completed')
              AND EXISTS(SELECT 1 FROM billing_checkouts c WHERE c.user_id=t.user_id AND c.transaction_id=t.id)
            GROUP BY t.id, t.total_minor, t.provider_updated_at
        )
        SELECT id FROM funding
        WHERE NOT disputed AND NOT fully_refunded AND (total_minor=0 OR refunded<total_minor)
        ORDER BY provider_updated_at DESC
        LIMIT 1
        "#,
    )
    .bind(user)
    .fetch_optional(&mut **tx)
    .await?;
    Ok(active_id)
}

pub(super) async fn has_active_one_time(
    tx: &mut Transaction<'_, Postgres>,
    user: &str,
) -> Result<bool> {
    Ok(active_one_time_transaction_id(tx, user).await?.is_some())
}

pub(super) async fn has_active_one_time_pool(
    db: &sqlx_postgres::PgPool,
    user: &str,
) -> Result<bool, sqlx_core::Error> {
    sqlx_core::query_scalar::query_scalar::<Postgres, bool>(
        r#"
        WITH funding AS (
            SELECT t.id, t.total_minor,
                COALESCE(bool_or(a.action='chargeback' AND a.status='approved'),false) AS disputed,
                COALESCE(bool_or(a.action='refund' AND a.kind='full' AND a.status='approved'),false) AS fully_refunded,
                COALESCE(sum(a.total_minor) FILTER(WHERE a.action='refund' AND a.status='approved'),0) AS refunded
            FROM billing_transactions t
            LEFT JOIN billing_adjustments a ON a.transaction_id=t.id
            WHERE t.user_id=$1 AND t.subscription_id IS NULL AND t.status IN('paid','completed')
              AND EXISTS(SELECT 1 FROM billing_checkouts c WHERE c.user_id=t.user_id AND c.transaction_id=t.id)
            GROUP BY t.id
        )
        SELECT EXISTS(
            SELECT 1 FROM funding
            WHERE NOT disputed AND NOT fully_refunded AND (total_minor=0 OR refunded<total_minor)
        )
        "#,
    )
    .bind(user)
    .fetch_one(db)
    .await
}

pub(super) async fn reconcile(
    paddle: &Paddle,
    tx: &mut Transaction<'_, Postgres>,
    user: &str,
    subscription: &Subscription,
    notified_transaction: Option<&str>,
) -> Result<()> {
    let mut seen = HashSet::new();
    if let Some(id) = notified_transaction {
        ensure!(provider_id(id, "txn_"), "Invalid transaction route");
        let value = paddle
            .request(Method::GET, &format!("/transactions/{id}"), None)
            .await?;
        refresh_transaction(
            paddle,
            tx,
            user,
            Some(&subscription.id),
            &subscription.customer_id,
            &value,
        )
        .await?;
        seen.insert(id.to_owned());
    }
    let mut after = None::<String>;
    for _ in 0..20 {
        let path = format!(
            "/transactions?subscription_id={}&status=paid,completed&per_page=30&order_by=id[ASC]{}",
            subscription.id,
            after
                .as_ref()
                .map(|v| format!("&after={v}"))
                .unwrap_or_default()
        );
        let response = paddle.request_envelope(Method::GET, &path, None).await?;
        let values = response["data"]
            .as_array()
            .context("Missing subscription transaction page")?;
        ensure!(values.len() <= 30, "Transaction page exceeds limit");
        for value in values {
            let id = value["id"]
                .as_str()
                .filter(|id| provider_id(id, "txn_"))
                .context("Invalid transaction identity")?;
            if !matches!(value["status"].as_str(), Some("paid" | "completed"))
                || !seen.insert(id.to_owned())
            {
                continue;
            }
            refresh_transaction(
                paddle,
                tx,
                user,
                Some(&subscription.id),
                &subscription.customer_id,
                value,
            )
            .await?;
        }
        if response["meta"]["pagination"]["has_more"]
            .as_bool()
            .context("Missing transaction pagination")?
        {
            let next = values
                .last()
                .and_then(|v| v["id"].as_str())
                .filter(|id| provider_id(id, "txn_"))
                .context("Invalid transaction cursor")?;
            ensure!(
                after.as_deref() != Some(next),
                "Transaction pagination did not advance"
            );
            after = Some(next.into());
        } else {
            return Ok(());
        }
    }
    anyhow::bail!("Subscription financial reconciliation exceeds its bounded page budget")
}

pub(super) async fn project(tx: &mut Transaction<'_, Postgres>, user: &str) -> Result<()> {
    if let Some(txn_id) = active_one_time_transaction_id(tx, user).await? {
        query(
            "INSERT INTO billing_lifetime_grants (user_id, transaction_id, revoked_at) \
             VALUES ($1, $2, NULL) \
             ON CONFLICT (user_id) DO UPDATE \
               SET transaction_id = EXCLUDED.transaction_id, revoked_at = NULL",
        )
        .bind(user)
        .bind(&txn_id)
        .execute(&mut **tx)
        .await?;
        query(
            "UPDATE entitlements SET plan='lifetime',source='paddle',status='active',\
             valid_until=NULL,features=jsonb_build_object('sync',true),updated_at=now() \
             WHERE user_id=$1",
        )
        .bind(user)
        .execute(&mut **tx)
        .await?;
        return Ok(());
    }
    let updated_subscription = query(r#"
        WITH funding AS (
            SELECT t.*,
                COALESCE(bool_or(a.action='chargeback' AND a.status='approved'),false) AS disputed,
                COALESCE(bool_or(a.action='refund' AND a.kind='full' AND a.status='approved'),false) AS fully_refunded,
                COALESCE(sum(a.total_minor) FILTER(WHERE a.action='refund' AND a.status='approved'),0) AS refunded
            FROM billing_transactions t
            LEFT JOIN billing_adjustments a ON a.transaction_id=t.id
            WHERE t.user_id=$1 AND t.subscription_id IS NOT NULL AND t.status IN('paid','completed')
              AND (t.origin IN('subscription_recurring','subscription_import') OR EXISTS(
                  SELECT 1 FROM billing_checkouts c WHERE c.user_id=t.user_id AND c.transaction_id=t.id))
            GROUP BY t.id
        ), periods AS (
            SELECT s.*,count(t.id)>0 AS has_funding,
                COALESCE(bool_or(NOT t.disputed AND NOT t.fully_refunded
                    AND (t.total_minor=0 OR t.refunded<t.total_minor)),false) AS funded
            FROM billing_subscriptions s
            LEFT JOIN funding t ON t.subscription_id=s.id
                AND t.period_start<=s.period_start AND t.period_end>=s.valid_until
            WHERE s.user_id=$1 GROUP BY s.id
        ), selected AS (
            SELECT *,has_funding AND NOT funded AS blocked FROM periods
            ORDER BY (eligible AND status IN('active','trialing') AND valid_until>now()
                AND (NOT has_funding OR funded)) DESC,
                valid_until DESC NULLS LAST,provider_updated_at DESC LIMIT 1
        )
        UPDATE entitlements SET plan='sync',source='paddle',
            status=CASE WHEN s.blocked THEN 'revoked'
                WHEN s.eligible AND s.status IN('active','trialing') THEN s.status
                WHEN s.status='past_due' THEN 'past_due' ELSE 'revoked' END,
            valid_until=s.valid_until,
            features=jsonb_build_object('sync',s.eligible AND NOT s.blocked),updated_at=now()
        FROM selected s WHERE entitlements.user_id=$1
    "#)
        .bind(user).execute(&mut **tx).await?.rows_affected();
    if updated_subscription == 0 {
        let had_one_time = sqlx_core::query_scalar::query_scalar::<Postgres, bool>(
            "SELECT EXISTS(SELECT 1 FROM billing_transactions WHERE user_id=$1 AND subscription_id IS NULL)",
        )
        .bind(user)
        .fetch_one(&mut **tx)
        .await?;
        if had_one_time {
            query(
                "UPDATE billing_lifetime_grants SET revoked_at = now() \
                 WHERE user_id = $1 AND revoked_at IS NULL",
            )
            .bind(user)
            .execute(&mut **tx)
            .await?;
            query(
                "UPDATE entitlements SET plan='lifetime',source='paddle',status='revoked',\
                 valid_until=NULL,features=jsonb_build_object('sync',false),updated_at=now() \
                 WHERE user_id=$1",
            )
            .bind(user)
            .execute(&mut **tx)
            .await?;
        }
    }
    Ok(())
}
