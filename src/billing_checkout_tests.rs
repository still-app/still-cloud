use std::sync::{Arc, atomic::Ordering};

use axum::{
    body::Bytes,
    extract::State,
    http::{HeaderMap, StatusCode},
};
use hmac::{Hmac, Mac};
use serde_json::{Value, json};
use sha2::Sha256;
use sqlx_core::{query::query, query_scalar::query_scalar};
use sqlx_postgres::{PgPool, Postgres};
use uuid::Uuid;

use super::{
    checkout_attempts,
    reconciliation_tests::{cleanup, isolated_pool},
    test_provider::{Provider, SUBSCRIPTION, transaction},
    webhook,
};
use crate::{
    ApiError, AppState, SyncEventHub, auth::Authenticator, config::CloudMode, local_auth::LocalAuth,
};

pub(super) async fn seed(pool: &PgPool) {
    query("INSERT INTO cloud_users(id) VALUES('checkout-fixture')")
        .execute(pool)
        .await
        .unwrap();
    query("INSERT INTO entitlements(user_id,plan,status,source,features) VALUES('checkout-fixture','preview','trialing','bootstrap','{\"sync\":true}')").execute(pool).await.unwrap();
}
pub(super) async fn state(pool: &PgPool, provider: &Provider) -> AppState {
    AppState {
        db: pool.clone(),
        mode: CloudMode::Hosted,
        signup_policy: crate::config::SignupPolicy::HostedFree,
        auth: Arc::new(
            Authenticator::new(None, Some(Arc::new(LocalAuth::new(&[7; 32], false, None))))
                .await
                .unwrap(),
        ),
        paddle: Some(provider.paddle.clone()),
        creem: None,
        blob_dir: std::env::temp_dir(),
        max_user_blob_quota_bytes: 0,
        blob_ttl_hours: 72,
        r2: None,
        unsplash: None,
        social_providers: Vec::new(),
        latest_release_file: None,
        sync_events: Arc::new(SyncEventHub::default()),
        state_sync_events: Arc::new(SyncEventHub::default()),
        trust_proxy: false,
        api_rate_limiter: Arc::new(crate::state::ApiRateLimiter::default()),
    }
}
pub(super) async fn notify(state: &AppState, event_id: u32, kind: &str, data: Value) {
    let body=serde_json::to_vec(&json!({"event_id":format!("evt_{event_id:026}"),"event_type":kind,"occurred_at":chrono::Utc::now(),"data":data})).unwrap();
    let ts = chrono::Utc::now().timestamp();
    let mut mac = Hmac::<Sha256>::new_from_slice(b"fixture-webhook-secret").unwrap();
    mac.update(format!("{ts}:").as_bytes());
    mac.update(&body);
    let signature = hex::encode(mac.finalize().into_bytes());
    let mut headers = HeaderMap::new();
    headers.insert(
        "Paddle-Signature",
        format!("ts={ts};h1={signature}").parse().unwrap(),
    );
    assert_eq!(
        webhook(State(state.clone()), headers, Bytes::from(body))
            .await
            .unwrap(),
        StatusCode::OK
    );
}

#[tokio::test]
#[ignore = "requires an explicitly isolated STILL_CLOUD_TEST_DATABASE_URL"]
async fn lost_create_response_recovers_by_durable_signed_notification_without_a_second_post() {
    let (admin, pool, schema) = isolated_pool().await;
    seed(&pool).await;
    let provider = Provider::start().await;
    provider.data.lose_next.store(true, Ordering::SeqCst);
    let result = checkout_attempts::begin(&provider.paddle, &pool, "checkout-fixture").await;
    assert!(matches!(
        result,
        Err(ApiError::Conflict {
            code: "checkout_pending",
            ..
        })
    ));
    assert_eq!(provider.data.posts.load(Ordering::SeqCst), 1);
    assert_eq!(
        query_scalar::<Postgres, String>("SELECT phase FROM billing_checkouts")
            .fetch_one(&pool)
            .await
            .unwrap(),
        "pending"
    );
    let intent = query_scalar::<Postgres, Uuid>("SELECT id FROM billing_checkouts")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(matches!(
        checkout_attempts::begin(&provider.paddle, &pool, "checkout-fixture").await,
        Err(ApiError::Conflict {
            code: "checkout_pending",
            ..
        })
    ));
    assert_eq!(provider.data.posts.load(Ordering::SeqCst), 1);
    let app = state(&pool, &provider).await;
    let mut deletion = pool.begin().await.unwrap();
    query("SELECT id FROM cloud_users WHERE id='checkout-fixture' FOR UPDATE")
        .execute(&mut *deletion)
        .await
        .unwrap();
    assert!(matches!(
        super::prepare_account_deletion(&app, &mut deletion, "checkout-fixture").await,
        Err(ApiError::BillingAccountInUse)
    ));
    deletion.rollback().await.unwrap();
    query("UPDATE billing_events SET next_attempt_at=now()+interval '1 hour'")
        .execute(&pool)
        .await
        .unwrap();
    let value = provider
        .data
        .transactions
        .lock()
        .unwrap()
        .values()
        .next()
        .unwrap()
        .clone();
    notify(&app, 1, "transaction.created", value.clone()).await;
    notify(&app, 1, "transaction.created", value).await;
    assert_eq!(query_scalar::<Postgres,i64>("SELECT count(*) FROM billing_events WHERE id='evt_00000000000000000000000001' AND subscription_id IS NULL AND checkout_id=$1").bind(intent).fetch_one(&pool).await.unwrap(),1);
    assert!(provider.paddle.process_one(&pool).await.unwrap());
    query("UPDATE billing_checkouts SET created_at=now()-interval '2 days'")
        .execute(&pool)
        .await
        .unwrap();
    let url = checkout_attempts::begin(&provider.paddle, &pool, "checkout-fixture")
        .await
        .unwrap();
    assert!(url.contains("_ptxn=txn_"));
    assert_eq!(provider.data.posts.load(Ordering::SeqCst), 1);
    assert_eq!(
        query_scalar::<Postgres, String>("SELECT phase FROM billing_checkouts")
            .fetch_one(&pool)
            .await
            .unwrap(),
        "open"
    );
    cleanup(admin, pool, schema).await;
}

#[tokio::test]
#[ignore = "requires an explicitly isolated STILL_CLOUD_TEST_DATABASE_URL"]
async fn concurrent_checkout_calls_share_one_durable_create_admission() {
    let (admin, pool, schema) = isolated_pool().await;
    seed(&pool).await;
    let provider = Provider::start().await;
    provider.data.hold_next.store(true, Ordering::SeqCst);
    let first = {
        let paddle = provider.paddle.clone();
        let pool = pool.clone();
        tokio::spawn(
            async move { checkout_attempts::begin(&paddle, &pool, "checkout-fixture").await },
        )
    };
    provider.data.started.notified().await;
    assert!(matches!(
        checkout_attempts::begin(&provider.paddle, &pool, "checkout-fixture").await,
        Err(ApiError::Conflict {
            code: "checkout_pending",
            ..
        })
    ));
    assert_eq!(provider.data.posts.load(Ordering::SeqCst), 1);
    provider.data.release.notify_one();
    assert!(first.await.unwrap().unwrap().starts_with("https://"));
    assert_eq!(
        query_scalar::<Postgres, i64>("SELECT count(*) FROM billing_checkouts")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
    cleanup(admin, pool, schema).await;
}

#[tokio::test]
#[ignore = "requires an explicitly isolated STILL_CLOUD_TEST_DATABASE_URL"]
async fn old_legacy_links_reuse_one_and_confirm_cancellation_of_other_payable_links() {
    let (admin, pool, schema) = isolated_pool().await;
    seed(&pool).await;
    let provider = Provider::start().await;
    let mut expected = String::new();
    for index in 1..=2 {
        let intent = Uuid::new_v4();
        let id = format!("txn_{index:026}");
        let value = transaction(&id, intent, "draft");
        provider
            .data
            .transactions
            .lock()
            .unwrap()
            .insert(id.clone(), value);
        query("INSERT INTO billing_checkouts(id,user_id,transaction_id,checkout_url,created_at) VALUES($1,'checkout-fixture',$2,'https://old.example.invalid',now()-$3*interval '1 day')").bind(intent).bind(&id).bind(index).execute(&pool).await.unwrap();
        if index == 1 {
            expected = id;
        }
    }
    let url = checkout_attempts::begin(&provider.paddle, &pool, "checkout-fixture")
        .await
        .unwrap();
    assert!(url.ends_with(&expected));
    assert_eq!(provider.data.posts.load(Ordering::SeqCst), 0);
    assert_eq!(
        query_scalar::<Postgres, i64>(
            "SELECT count(*) FROM billing_checkouts WHERE phase='closed'"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        1
    );
    assert_eq!(
        query_scalar::<Postgres, i64>("SELECT count(*) FROM billing_checkouts WHERE phase='open'")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        provider
            .data
            .transactions
            .lock()
            .unwrap()
            .values()
            .filter(|v| v["status"] == "canceled")
            .count(),
        1
    );
    assert_eq!(query_scalar::<Postgres,i64>("SELECT count(*) FROM billing_checkouts WHERE phase='closed' AND provider_status='canceled'").fetch_one(&pool).await.unwrap(),1);
    cleanup(admin, pool, schema).await;
}

#[tokio::test]
#[ignore = "requires an explicitly isolated STILL_CLOUD_TEST_DATABASE_URL"]
async fn explicit_provider_rejection_closes_attempt_but_never_treats_unknown_as_rejected() {
    let (admin, pool, schema) = isolated_pool().await;
    seed(&pool).await;
    let provider = Provider::start().await;
    provider.data.reject_next.store(true, Ordering::SeqCst);
    assert!(matches!(
        checkout_attempts::begin(&provider.paddle, &pool, "checkout-fixture").await,
        Err(ApiError::BillingUnavailable)
    ));
    assert_eq!(
        query_scalar::<Postgres, String>("SELECT phase FROM billing_checkouts")
            .fetch_one(&pool)
            .await
            .unwrap(),
        "closed"
    );
    assert!(
        checkout_attempts::begin(&provider.paddle, &pool, "checkout-fixture")
            .await
            .unwrap()
            .starts_with("https://")
    );
    assert_eq!(provider.data.posts.load(Ordering::SeqCst), 2);
    assert_eq!(provider.data.transactions.lock().unwrap().len(), 1);
    cleanup(admin, pool, schema).await;
}

#[tokio::test]
#[ignore = "requires an explicitly isolated STILL_CLOUD_TEST_DATABASE_URL"]
async fn existing_paid_and_past_due_subscription_is_managed_instead_of_purchased_again() {
    let (admin, pool, schema) = isolated_pool().await;
    seed(&pool).await;
    let provider = Provider::start().await;
    *provider.data.subscription_status.lock().unwrap() = "past_due".into();
    let intent = Uuid::new_v4();
    let id = "txn_00000000000000000000000009";
    provider
        .data
        .transactions
        .lock()
        .unwrap()
        .insert(id.into(), transaction(id, intent, "completed"));
    query(
        "INSERT INTO billing_checkouts(id,user_id,transaction_id) VALUES($1,'checkout-fixture',$2)",
    )
    .bind(intent)
    .bind(id)
    .execute(&pool)
    .await
    .unwrap();
    assert!(matches!(
        checkout_attempts::begin(&provider.paddle, &pool, "checkout-fixture").await,
        Err(ApiError::Conflict {
            code: "subscription_in_use",
            ..
        })
    ));
    assert_eq!(provider.data.posts.load(Ordering::SeqCst), 0);
    assert!(provider.paddle.process_one(&pool).await.unwrap());
    assert_eq!(
        query_scalar::<Postgres, String>("SELECT status FROM billing_subscriptions WHERE id=$1")
            .bind(SUBSCRIPTION)
            .fetch_one(&pool)
            .await
            .unwrap(),
        "past_due"
    );
    *provider.data.subscription_status.lock().unwrap() = "canceled".into();
    assert!(
        checkout_attempts::begin(&provider.paddle, &pool, "checkout-fixture")
            .await
            .unwrap()
            .starts_with("https://")
    );
    assert_eq!(provider.data.posts.load(Ordering::SeqCst), 1);
    cleanup(admin, pool, schema).await;
}

#[tokio::test]
#[ignore = "requires an explicitly isolated STILL_CLOUD_TEST_DATABASE_URL"]
async fn unknown_creation_recovery_resumes_bounded_provider_pages_without_reposting() {
    let (admin, pool, schema) = isolated_pool().await;
    seed(&pool).await;
    let provider = Provider::start().await;
    let intent = Uuid::new_v4();
    query(
        "INSERT INTO billing_checkouts(id,user_id,phase) VALUES($1,'checkout-fixture','pending')",
    )
    .bind(intent)
    .execute(&pool)
    .await
    .unwrap();
    checkout_attempts::schedule(&pool, "checkout-fixture")
        .await
        .unwrap();
    let mut values = Vec::new();
    for index in 1..=95 {
        let id = format!("txn_{index:026}");
        values.push(transaction(
            &id,
            if index == 95 { intent } else { Uuid::new_v4() },
            "draft",
        ));
    }
    *provider.data.list_values.lock().unwrap() = Some(values);
    assert!(provider.paddle.process_one(&pool).await.unwrap());
    assert_eq!(
        query_scalar::<Postgres, String>("SELECT recovery_after FROM billing_checkouts")
            .fetch_one(&pool)
            .await
            .unwrap(),
        format!("txn_{:026}", 90)
    );
    query("UPDATE billing_events SET next_attempt_at=now()")
        .execute(&pool)
        .await
        .unwrap();
    assert!(provider.paddle.process_one(&pool).await.unwrap());
    assert_eq!(
        query_scalar::<Postgres, String>("SELECT phase FROM billing_checkouts")
            .fetch_one(&pool)
            .await
            .unwrap(),
        "open"
    );
    assert_eq!(provider.data.posts.load(Ordering::SeqCst), 0);
    assert_eq!(
        provider
            .data
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|line| line.starts_with("GET /transactions?"))
            .count(),
        4
    );
    cleanup(admin, pool, schema).await;
}
