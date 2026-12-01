//! Real PostgreSQL and loopback-only provider tests. No actual money moves.
use std::sync::atomic::Ordering;

use chrono::{Duration, Utc};
use serde_json::{Value, json};
use sqlx_core::{query::query, query_scalar::query_scalar};
use sqlx_postgres::{PgPool, Postgres};
use uuid::Uuid;

use super::{
    checkout_tests::{notify, seed, state},
    reconciliation_tests::{cleanup, isolated_pool},
    test_provider::{CUSTOMER, Provider, SUBSCRIPTION, period, transaction},
};

const TRANSACTION: &str = "txn_00000000000000000000000009";

async fn setup(pool: &PgPool, provider: &Provider) -> crate::AppState {
    seed(pool).await;
    let intent = Uuid::new_v4();
    let value = transaction(TRANSACTION, intent, "completed");
    provider
        .data
        .transactions
        .lock()
        .unwrap()
        .insert(TRANSACTION.into(), value.clone());
    query("INSERT INTO billing_checkouts(id,user_id,transaction_id,phase) VALUES($1,'checkout-fixture',$2,'paid')").bind(intent).bind(TRANSACTION).execute(pool).await.unwrap();
    let app = state(pool, provider).await;
    notify(
        &app,
        1,
        "subscription.created",
        json!({"id":SUBSCRIPTION,"transaction_id":TRANSACTION}),
    )
    .await;
    assert!(provider.paddle.process_one(pool).await.unwrap());
    assert_eq!(access(pool).await, "active");
    app
}
async fn access(pool: &PgPool) -> String {
    query_scalar::<Postgres, String>(
        "SELECT status FROM entitlements WHERE user_id='checkout-fixture'",
    )
    .fetch_one(pool)
    .await
    .unwrap()
}
fn adjustment(
    id: u32,
    transaction: &str,
    action: &str,
    kind: &str,
    status: &str,
    total: i64,
    version: i64,
) -> Value {
    json!({"id":format!("adj_{id:026}"),"transaction_id":transaction,"subscription_id":SUBSCRIPTION,"customer_id":CUSTOMER,
        "action":action,"type":kind,"status":status,"currency_code":"USD","totals":{"total":total.to_string()},"updated_at":Utc::now()+Duration::seconds(version)})
}
async fn changed(
    provider: &Provider,
    app: &crate::AppState,
    pool: &PgPool,
    event: u32,
    value: Value,
) {
    provider
        .data
        .adjustments
        .lock()
        .unwrap()
        .insert(value["id"].as_str().unwrap().into(), value.clone());
    notify(app, event, "adjustment.updated", value).await;
    assert!(provider.paddle.process_one(pool).await.unwrap());
}

#[tokio::test]
#[ignore = "requires an explicitly isolated STILL_CLOUD_TEST_DATABASE_URL"]
async fn partial_refunds_accumulate_only_after_approval_and_new_paid_period_recovers() {
    let (admin, pool, schema) = isolated_pool().await;
    let provider = Provider::start().await;
    let app = setup(&pool, &provider).await;
    changed(
        &provider,
        &app,
        &pool,
        2,
        adjustment(
            1,
            TRANSACTION,
            "refund",
            "full",
            "pending_approval",
            1000,
            1,
        ),
    )
    .await;
    assert_eq!(access(&pool).await, "active");
    changed(
        &provider,
        &app,
        &pool,
        3,
        adjustment(1, TRANSACTION, "refund", "full", "rejected", 1000, 2),
    )
    .await;
    assert_eq!(access(&pool).await, "active");
    changed(
        &provider,
        &app,
        &pool,
        4,
        adjustment(2, TRANSACTION, "refund", "partial", "approved", 400, 3),
    )
    .await;
    assert_eq!(access(&pool).await, "active");
    changed(
        &provider,
        &app,
        &pool,
        5,
        adjustment(3, TRANSACTION, "refund", "partial", "approved", 600, 4),
    )
    .await;
    assert_eq!(access(&pool).await, "revoked");
    notify(&app, 6, "subscription.updated", json!({"id":SUBSCRIPTION})).await;
    assert!(provider.paddle.process_one(&pool).await.unwrap());
    assert_eq!(
        access(&pool).await,
        "revoked",
        "ordinary active subscription must not erase financial adjustment"
    );
    provider.data.period_shift.store(1, Ordering::SeqCst);
    let id = "txn_00000000000000000000000010";
    let mut next = transaction(id, Uuid::new_v4(), "completed");
    let (start, end) = period(1);
    next["billing_period"] = json!({"starts_at":start,"ends_at":end});
    next["origin"] = json!("subscription_recurring");
    next["custom_data"] = Value::Null;
    provider
        .data
        .transactions
        .lock()
        .unwrap()
        .insert(id.into(), next.clone());
    notify(&app, 7, "transaction.completed", next).await;
    assert!(provider.paddle.process_one(&pool).await.unwrap());
    assert_eq!(
        access(&pool).await,
        "active",
        "past-period refunds cannot permanently block a later paid renewal"
    );
    cleanup(admin, pool, schema).await;
}

#[tokio::test]
#[ignore = "requires an explicitly isolated STILL_CLOUD_TEST_DATABASE_URL"]
async fn chargeback_warning_is_informational_actual_chargeback_revokes_and_reversal_restores() {
    let (admin, pool, schema) = isolated_pool().await;
    let provider = Provider::start().await;
    let app = setup(&pool, &provider).await;
    changed(
        &provider,
        &app,
        &pool,
        2,
        adjustment(
            1,
            TRANSACTION,
            "chargeback_warning",
            "full",
            "approved",
            1000,
            1,
        ),
    )
    .await;
    assert_eq!(access(&pool).await, "active");
    changed(
        &provider,
        &app,
        &pool,
        3,
        adjustment(2, TRANSACTION, "chargeback", "full", "approved", 1000, 2),
    )
    .await;
    assert_eq!(access(&pool).await, "revoked");
    provider.data.adjustments.lock().unwrap().insert(
        format!("adj_{:026}", 2),
        adjustment(2, TRANSACTION, "chargeback", "full", "reversed", 1000, 3),
    );
    changed(
        &provider,
        &app,
        &pool,
        4,
        adjustment(
            3,
            TRANSACTION,
            "chargeback_reverse",
            "full",
            "approved",
            -1000,
            4,
        ),
    )
    .await;
    assert_eq!(access(&pool).await, "active");
    assert_eq!(
        query_scalar::<Postgres, i64>(
            "SELECT total_minor FROM billing_adjustments WHERE action='chargeback_reverse'"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        1000
    );
    cleanup(admin, pool, schema).await;
}

#[tokio::test]
#[ignore = "requires an explicitly isolated STILL_CLOUD_TEST_DATABASE_URL"]
async fn full_refund_uses_current_provider_state_and_deduplicates_out_of_order_notifications() {
    let (admin, pool, schema) = isolated_pool().await;
    let provider = Provider::start().await;
    let app = setup(&pool, &provider).await;
    let current = adjustment(1, TRANSACTION, "refund", "full", "approved", 1000, 100);
    provider
        .data
        .adjustments
        .lock()
        .unwrap()
        .insert(current["id"].as_str().unwrap().into(), current.clone());
    let old = adjustment(
        1,
        TRANSACTION,
        "refund",
        "full",
        "pending_approval",
        1000,
        0,
    );
    notify(&app, 2, "adjustment.created", old.clone()).await;
    notify(&app, 2, "adjustment.created", old.clone()).await;
    assert!(provider.paddle.process_one(&pool).await.unwrap());
    assert_eq!(access(&pool).await, "revoked");
    assert!(!provider.paddle.process_one(&pool).await.unwrap());
    provider
        .data
        .adjustments
        .lock()
        .unwrap()
        .insert(old["id"].as_str().unwrap().into(), old.clone());
    notify(&app, 3, "adjustment.updated", old).await;
    assert!(provider.paddle.process_one(&pool).await.unwrap());
    assert_eq!(
        access(&pool).await,
        "revoked",
        "stale provider response must not regress ledger state"
    );
    assert_eq!(
        query_scalar::<Postgres, i64>("SELECT count(*) FROM billing_adjustments")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
    cleanup(admin, pool, schema).await;
}

#[tokio::test]
#[ignore = "requires an explicitly isolated STILL_CLOUD_TEST_DATABASE_URL"]
async fn proration_refund_does_not_remove_an_independent_paid_period() {
    let (admin, pool, schema) = isolated_pool().await;
    let provider = Provider::start().await;
    let app = setup(&pool, &provider).await;
    let id = "txn_00000000000000000000000010";
    let mut value = transaction(id, Uuid::new_v4(), "completed");
    value["origin"] = json!("subscription_update");
    value["custom_data"] = Value::Null;
    provider
        .data
        .transactions
        .lock()
        .unwrap()
        .insert(id.into(), value);
    changed(
        &provider,
        &app,
        &pool,
        2,
        adjustment(1, id, "refund", "full", "approved", 1000, 1),
    )
    .await;
    assert_eq!(access(&pool).await, "active");
    changed(
        &provider,
        &app,
        &pool,
        3,
        adjustment(2, TRANSACTION, "refund", "full", "approved", 1000, 2),
    )
    .await;
    assert_eq!(access(&pool).await, "revoked");
    let id2 = "txn_00000000000000000000000011";
    let mut paid = transaction(id2, Uuid::new_v4(), "completed");
    paid["origin"] = json!("subscription_recurring");
    paid["custom_data"] = Value::Null;
    provider
        .data
        .transactions
        .lock()
        .unwrap()
        .insert(id2.into(), paid.clone());
    notify(&app, 4, "transaction.completed", paid).await;
    assert!(provider.paddle.process_one(&pool).await.unwrap());
    assert_eq!(
        access(&pool).await,
        "active",
        "a separate verified funding payment may support the same period"
    );
    cleanup(admin, pool, schema).await;
}

#[tokio::test]
#[ignore = "requires an explicitly isolated STILL_CLOUD_TEST_DATABASE_URL"]
async fn early_adjustment_retries_until_ownership_exists_and_failed_financial_validation_never_acks()
 {
    let (admin, pool, schema) = isolated_pool().await;
    let provider = Provider::start().await;
    seed(&pool).await;
    let intent = Uuid::new_v4();
    let value = transaction(TRANSACTION, intent, "completed");
    provider
        .data
        .transactions
        .lock()
        .unwrap()
        .insert(TRANSACTION.into(), value.clone());
    let adjusted = adjustment(1, TRANSACTION, "refund", "full", "approved", 1000, 1);
    provider
        .data
        .adjustments
        .lock()
        .unwrap()
        .insert(adjusted["id"].as_str().unwrap().into(), adjusted.clone());
    let app = state(&pool, &provider).await;
    notify(&app, 1, "adjustment.created", adjusted).await;
    assert!(provider.paddle.process_one(&pool).await.unwrap());
    assert_eq!(
        query_scalar::<Postgres, i64>(
            "SELECT count(*) FROM billing_events WHERE processed_at IS NULL"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        1
    );
    query("INSERT INTO billing_checkouts(id,user_id,transaction_id,phase) VALUES($1,'checkout-fixture',$2,'paid')").bind(intent).bind(TRANSACTION).execute(&pool).await.unwrap();
    query("UPDATE billing_events SET next_attempt_at=now()")
        .execute(&pool)
        .await
        .unwrap();
    provider
        .data
        .transactions
        .lock()
        .unwrap()
        .get_mut(TRANSACTION)
        .unwrap()["customer_id"] = json!("ctm_00000000000000000000000000");
    assert!(provider.paddle.process_one(&pool).await.is_err());
    assert_eq!(
        query_scalar::<Postgres, i64>("SELECT count(*) FROM billing_transactions")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        query_scalar::<Postgres, i64>(
            "SELECT count(*) FROM billing_events WHERE processed_at IS NULL"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        1
    );
    provider
        .data
        .transactions
        .lock()
        .unwrap()
        .insert(TRANSACTION.into(), value);
    query("UPDATE billing_events SET next_attempt_at=now()")
        .execute(&pool)
        .await
        .unwrap();
    assert!(provider.paddle.process_one(&pool).await.unwrap());
    assert_eq!(access(&pool).await, "revoked");
    cleanup(admin, pool, schema).await;
}

#[tokio::test]
#[ignore = "requires an explicitly isolated STILL_CLOUD_TEST_DATABASE_URL"]
async fn one_time_lifetime_purchase_grants_permanent_access_handles_refund_and_allows_deletion() {
    let (admin, pool, schema) = isolated_pool().await;
    let provider = Provider::start().await;
    seed(&pool).await;
    let app = state(&pool, &provider).await;
    let intent = Uuid::new_v4();
    let one_time = json!({
        "id": TRANSACTION,
        "status": "completed",
        "custom_data": { "still_checkout": intent },
        "collection_mode": "automatic",
        "customer_id": CUSTOMER,
        "currency_code": "USD",
        "origin": "api",
        "updated_at": Utc::now(),
        "billing_period": null,
        "details": { "totals": { "grand_total": "499" } },
        "items": [{ "price": { "id": super::test_provider::PRICE, "billing_cycle": null }, "quantity": 1 }],
        "checkout": { "url": format!("https://checkout.example.invalid/pay?_ptxn={TRANSACTION}") },
        "subscription_id": null
    });
    provider
        .data
        .transactions
        .lock()
        .unwrap()
        .insert(TRANSACTION.into(), one_time.clone());
    query("INSERT INTO billing_checkouts(id,user_id,transaction_id,phase) VALUES($1,'checkout-fixture',$2,'open')")
        .bind(intent)
        .bind(TRANSACTION)
        .execute(&pool)
        .await
        .unwrap();
    notify(&app, 10, "transaction.completed", one_time).await;
    assert!(provider.paddle.process_one(&pool).await.unwrap());
    assert_eq!(access(&pool).await, "active");
    let (plan, valid_until): (String, Option<chrono::DateTime<Utc>>) =
        sqlx_core::query_as::query_as(
            "SELECT plan, valid_until FROM entitlements WHERE user_id='checkout-fixture'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(plan, "lifetime");
    assert!(valid_until.is_none());

    // Duplicate checkout is blocked while lifetime access is active.
    let dup = super::checkout_attempts::begin(&provider.paddle, &pool, "checkout-fixture").await;
    assert!(dup.is_err());

    // Full refund revokes lifetime access cleanly.
    let refund = json!({
        "id": "adj_00000000000000000000000088",
        "transaction_id": TRANSACTION,
        "subscription_id": null,
        "customer_id": CUSTOMER,
        "action": "refund",
        "type": "full",
        "status": "approved",
        "currency_code": "USD",
        "totals": { "total": "499" },
        "updated_at": Utc::now() + Duration::seconds(5)
    });
    changed(&provider, &app, &pool, 11, refund).await;
    assert_eq!(access(&pool).await, "revoked");

    // Settled one-time purchase does not block account deletion.
    let mut tx = pool.begin().await.unwrap();
    assert!(
        super::prepare_account_deletion(&app, &mut tx, "checkout-fixture")
            .await
            .is_ok()
    );
    tx.rollback().await.unwrap();
    cleanup(admin, pool, schema).await;
}

#[tokio::test]
#[ignore = "requires an explicitly isolated STILL_CLOUD_TEST_DATABASE_URL"]
async fn lifetime_grant_recovers_after_cloud_delete_and_revokes_on_post_delete_refund() {
    let (admin, pool, schema) = isolated_pool().await;
    let provider = Provider::start().await;
    seed(&pool).await;
    let app = state(&pool, &provider).await;
    let intent = Uuid::new_v4();
    let one_time = json!({
        "id": TRANSACTION,
        "status": "completed",
        "custom_data": { "still_checkout": intent },
        "collection_mode": "automatic",
        "customer_id": CUSTOMER,
        "currency_code": "USD",
        "origin": "api",
        "updated_at": Utc::now(),
        "billing_period": null,
        "details": { "totals": { "grand_total": "499" } },
        "items": [{ "price": { "id": super::test_provider::PRICE, "billing_cycle": null }, "quantity": 1 }],
        "checkout": { "url": format!("https://checkout.example.invalid/pay?_ptxn={TRANSACTION}") },
        "subscription_id": null
    });
    provider
        .data
        .transactions
        .lock()
        .unwrap()
        .insert(TRANSACTION.into(), one_time.clone());
    query("INSERT INTO billing_checkouts(id,user_id,transaction_id,phase) VALUES($1,'checkout-fixture',$2,'open')")
        .bind(intent)
        .bind(TRANSACTION)
        .execute(&pool)
        .await
        .unwrap();
    notify(&app, 20, "transaction.completed", one_time).await;
    assert!(provider.paddle.process_one(&pool).await.unwrap());
    assert_eq!(access(&pool).await, "active");

    // Delete cloud_users (simulating "Delete Cloud Data").
    query("DELETE FROM cloud_users WHERE id = 'checkout-fixture'")
        .execute(&pool)
        .await
        .unwrap();

    // Signing in again with the same OIDC sub restores active lifetime access!
    let claims: crate::auth::TokenClaims = serde_json::from_value(json!({
        "sub": "checkout-fixture",
        "email": "buyer@example.test",
        "email_verified": true,
        "iss": "https://id.example.test",
        "aud": "still-api",
        "exp": 4_000_000_000_u64
    }))
    .unwrap();
    crate::storage::ensure_user(&pool, &claims, crate::config::SignupPolicy::HostedFree)
        .await
        .unwrap();
    let (plan, status): (String, String) = sqlx_core::query_as::query_as(
        "SELECT plan, status FROM entitlements WHERE user_id='checkout-fixture'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(plan, "lifetime");
    assert_eq!(status, "active");

    // Delete cloud_users again, then a refund arrives while user is absent.
    query("DELETE FROM cloud_users WHERE id = 'checkout-fixture'")
        .execute(&pool)
        .await
        .unwrap();
    let refund = json!({
        "id": "adj_00000000000000000000000099",
        "transaction_id": TRANSACTION,
        "subscription_id": null,
        "customer_id": CUSTOMER,
        "action": "refund",
        "type": "full",
        "status": "approved",
        "currency_code": "USD",
        "totals": { "total": "499" },
        "updated_at": Utc::now() + Duration::seconds(10)
    });
    changed(&provider, &app, &pool, 21, refund).await;

    // Signing in after the post-delete refund must NOT restore lifetime access.
    crate::storage::ensure_user(&pool, &claims, crate::config::SignupPolicy::HostedFree)
        .await
        .unwrap();
    let (post_plan, post_status): (String, String) = sqlx_core::query_as::query_as(
        "SELECT plan, status FROM entitlements WHERE user_id='checkout-fixture'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(post_plan, "free");
    assert_eq!(post_status, "expired");

    cleanup(admin, pool, schema).await;
}
