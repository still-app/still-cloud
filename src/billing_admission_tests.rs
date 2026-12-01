//! Regressions for ownership admission, independent of refund arithmetic.
use super::{
    management_customer,
    reconciliation_tests::{cleanup, isolated_pool},
    test_provider::Provider,
};
use sqlx_core::{query::query, query_scalar::query_scalar};
use std::time::{Duration, Instant};
use uuid::Uuid;

#[tokio::test]
#[ignore = "requires an explicitly isolated STILL_CLOUD_TEST_DATABASE_URL"]
async fn management_keeps_the_renewing_customer_ahead_of_recently_checked_canceled_history() {
    let (admin, pool, schema) = isolated_pool().await;
    query("INSERT INTO cloud_users(id) VALUES('portal-owner')")
        .execute(&pool)
        .await
        .unwrap();
    for (id, customer, status, checked) in [
        ("sub-current", "ctm-current", "active", "1 hour"),
        ("sub-old", "ctm-old", "canceled", "0 hours"),
    ] {
        query("INSERT INTO billing_subscriptions(id,user_id,customer_id,status,eligible,valid_until,provider_updated_at,checked_at) VALUES($1,'portal-owner',$2,$3,true,now()+interval '1 day',now(),now()-$4::interval)")
            .bind(id).bind(customer).bind(status).bind(checked).execute(&pool).await.unwrap();
    }
    assert_eq!(
        management_customer(&pool, "portal-owner")
            .await
            .unwrap()
            .as_deref(),
        Some("ctm-current")
    );
    query("UPDATE billing_subscriptions SET status='past_due' WHERE id='sub-current'")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        management_customer(&pool, "portal-owner")
            .await
            .unwrap()
            .as_deref(),
        Some("ctm-current")
    );
    cleanup(admin, pool, schema).await;
}

#[tokio::test]
#[ignore = "requires an explicitly isolated STILL_CLOUD_TEST_DATABASE_URL"]
async fn worker_waiting_for_an_account_never_blocks_its_checkout_event_cascade() {
    let provider = Provider::start().await;
    let (admin, pool, schema) = isolated_pool().await;
    query("INSERT INTO cloud_users(id) VALUES('delete-owner')")
        .execute(&pool)
        .await
        .unwrap();
    let checkout = Uuid::new_v4();
    query("INSERT INTO billing_checkouts(id,user_id,phase) VALUES($1,'delete-owner','open')")
        .bind(checkout)
        .execute(&pool)
        .await
        .unwrap();
    query("INSERT INTO billing_events(id,event_type,occurred_at,checkout_id) VALUES('lock-fixture','checkout.reconcile',now(),$1)")
        .bind(checkout).execute(&pool).await.unwrap();
    let mut deleting = pool.begin().await.unwrap();
    query("SELECT id FROM cloud_users WHERE id='delete-owner' FOR UPDATE")
        .execute(&mut *deleting)
        .await
        .unwrap();
    let worker_pool = pool.clone();
    let paddle = provider.paddle.clone();
    let worker = tokio::spawn(async move { paddle.process_one(&worker_pool).await });
    let start = Instant::now();
    loop {
        let waiting: bool = query_scalar("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND query='SELECT id FROM cloud_users WHERE id=$1 FOR UPDATE' AND wait_event_type='Lock')")
            .fetch_one(&admin).await.unwrap();
        if waiting {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(3),
            "worker did not reach account admission"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // Former event-first admission deadlocked here against the worker's row.
    tokio::time::timeout(
        Duration::from_secs(2),
        query("DELETE FROM cloud_users WHERE id='delete-owner'").execute(&mut *deleting),
    )
    .await
    .expect("account cascade was blocked by the worker")
    .unwrap();
    deleting.commit().await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(2), worker)
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    );
    let remaining: i64 =
        query_scalar("SELECT count(*) FROM billing_events WHERE id='lock-fixture'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(remaining, 0);
    cleanup(admin, pool, schema).await;
}
