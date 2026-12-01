//! Real HTTP and PostgreSQL coverage for deletion of a locally authenticated user.
use std::{net::SocketAddr, sync::Arc};

use reqwest::StatusCode;
use sqlx_core::{query::query, query_scalar::query_scalar};
use sqlx_postgres::{PgPoolOptions, Postgres};
use uuid::Uuid;

use super::{Authenticator, LocalAuth};
use crate::{
    AppState, SyncEventHub,
    config::{CloudMode, SignupPolicy},
};

#[tokio::test]
#[ignore = "requires an explicitly isolated STILL_CLOUD_TEST_DATABASE_URL"]
async fn deleted_local_account_rejects_unexpired_tokens_without_reprovisioning() {
    let url = std::env::var("STILL_CLOUD_TEST_DATABASE_URL")
        .expect("dedicated PostgreSQL test database required");
    let admin = PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .unwrap();
    let schema = format!("still_auth_test_{}", Uuid::new_v4().simple());
    query(&format!("CREATE SCHEMA {schema}"))
        .execute(&admin)
        .await
        .unwrap();
    let search_path = format!("SET search_path TO {schema}");
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .after_connect(move |conn, _| {
            let sql = search_path.clone();
            Box::pin(async move {
                query(&sql).execute(conn).await?;
                Ok(())
            })
        })
        .connect(&url)
        .await
        .unwrap();
    crate::storage::run_migrations(&pool).await.unwrap();
    let user_id = format!("local:{}", Uuid::new_v4());
    query("INSERT INTO cloud_users(id,email) VALUES($1,'fixture@example.test')")
        .bind(&user_id)
        .execute(&pool)
        .await
        .unwrap();
    query("INSERT INTO local_auth_users(user_id,email,password_hash) VALUES($1,'fixture@example.test','not-used-by-this-token-test')")
        .bind(&user_id).execute(&pool).await.unwrap();
    // Public test signing fixture, not a deployment key. The token is freshly
    // issued and still has its full production lifetime when deletion occurs.
    let local = Arc::new(LocalAuth::new(
        b"public-test-key-for-local-account-lifecycle",
        true,
        None,
    ));
    let (token, lifetime) = local
        .issue_access_token(&user_id, "fixture@example.test")
        .unwrap();
    assert_eq!(lifetime, 3600);
    let blob_dir = std::env::temp_dir().join(format!("still-auth-{}", Uuid::new_v4()));
    let state = AppState {
        db: pool.clone(),
        mode: CloudMode::SelfHosted,
        signup_policy: SignupPolicy::SelfHosted,
        auth: Arc::new(Authenticator::new(None, Some(local)).await.unwrap()),
        paddle: None,
        creem: None,
        blob_dir,
        max_user_blob_quota_bytes: 1024 * 1024,
        blob_ttl_hours: 0,
        r2: None,
        unsplash: None,
        social_providers: Vec::new(),
        latest_release_file: None,
        sync_events: Arc::new(SyncEventHub::default()),
        state_sync_events: Arc::new(SyncEventHub::default()),
        trust_proxy: false,
        api_rate_limiter: Arc::new(crate::state::ApiRateLimiter::default()),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            crate::build_router(state).into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await
        .unwrap();
    });
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    assert_eq!(
        client
            .get(format!("{base}/v1/account"))
            .bearer_auth(&token)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        client
            .delete(format!("{base}/v1/account?confirm=DELETE"))
            .bearer_auth(&token)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NO_CONTENT
    );
    for path in [
        "/v1/account",
        "/v1/entitlement",
        "/v1/devices",
        "/v1/account/export",
    ] {
        assert_eq!(
            client
                .get(format!("{base}{path}"))
                .bearer_auth(&token)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED,
            "{path}"
        );
    }
    assert_eq!(
        client
            .head(format!("{base}/v1/wallpaper-sync/blobs/{}", "0".repeat(64)))
            .bearer_auth(&token)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    for table in ["cloud_users", "local_auth_users", "entitlements"] {
        let count = query_scalar::<Postgres, i64>(&format!("SELECT count(*) FROM {table}"))
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(count, 0, "old access token recreated {table}");
    }
    server.abort();
    let _ = server.await;
    pool.close().await;
    query(&format!("DROP SCHEMA {schema} CASCADE"))
        .execute(&admin)
        .await
        .unwrap();
    admin.close().await;
}
