use super::*;
use crate::config::{CloudMode, Config};
use serde_json::json;
use sqlx_core::row::Row;
use sqlx_postgres::PgPoolOptions;
use uuid::Uuid;

#[test]
fn hosted_preview_access_requires_explicit_operator_configuration() {
    let make = |preview: Option<&str>| {
        Config::from_lookup(|key| match key {
            "DATABASE_URL" => Some("postgres://fixture:fixture@127.0.0.1/fixture".into()),
            "OIDC_ISSUER" => Some("https://identity.example.invalid/realms/still".into()),
            "OIDC_AUDIENCE" => Some("still-api".into()),
            "OIDC_JWKS_URL" => Some("https://identity.example.invalid/realms/still/certs".into()),
            "STILL_HOSTED_PREVIEW_ENABLED" => preview.map(str::to_owned),
            _ => None,
        })
    };
    assert_eq!(make(None).unwrap().mode, CloudMode::Hosted);
    assert_eq!(make(None).unwrap().signup_policy, SignupPolicy::HostedFree);
    assert_eq!(
        make(Some("true")).unwrap().signup_policy,
        SignupPolicy::HostedPreview
    );
    assert_eq!(
        make(Some("false")).unwrap().signup_policy,
        SignupPolicy::HostedFree
    );
    assert!(make(Some("invalid")).is_err());
}

fn claims() -> TokenClaims {
    serde_json::from_value(json!({
        "sub": format!("signup-test-{}", Uuid::new_v4()), "email": "fixture@example.invalid",
        "email_verified": true, "exp": 4_000_000_000_u64,
        "iss": "https://identity.example.invalid/realms/still", "aud": "still-api"
    }))
    .unwrap()
}

#[tokio::test]
#[ignore = "requires an explicitly isolated STILL_CLOUD_TEST_DATABASE_URL"]
async fn signup_policy_preserves_old_access_and_does_not_restart_trial_after_paid_account_deletion()
{
    let url =
        std::env::var("STILL_CLOUD_TEST_DATABASE_URL").expect("dedicated test database required");
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await
        .unwrap();
    run_migrations(&pool).await.unwrap();
    let paid = claims();
    for _ in 0..2 {
        ensure_user(&pool, &paid, SignupPolicy::HostedFree)
            .await
            .unwrap();
        assert!(require_sync_entitlement(&pool, &paid.sub).await.is_err());
        let row = query("SELECT plan,status,source,valid_until IS NULL AS no_expiry FROM entitlements WHERE user_id=$1")
            .bind(&paid.sub).fetch_one(&pool).await.unwrap();
        assert_eq!(row.get::<String, _>("plan"), "free");
        assert_eq!(row.get::<String, _>("status"), "expired");
        assert!(row.get::<bool, _>("no_expiry"));
        query("DELETE FROM cloud_users WHERE id=$1")
            .bind(&paid.sub)
            .execute(&pool)
            .await
            .unwrap();
    }
    let preview = claims();
    ensure_user(&pool, &preview, SignupPolicy::HostedPreview)
        .await
        .unwrap();
    query("UPDATE entitlements SET valid_until=now()+interval '1 day' WHERE user_id=$1")
        .bind(&preview.sub)
        .execute(&pool)
        .await
        .unwrap();
    let before: chrono::DateTime<chrono::Utc> =
        query_scalar("SELECT valid_until FROM entitlements WHERE user_id=$1")
            .bind(&preview.sub)
            .fetch_one(&pool)
            .await
            .unwrap();
    ensure_user(&pool, &preview, SignupPolicy::HostedFree)
        .await
        .unwrap();
    ensure_user(&pool, &preview, SignupPolicy::HostedPreview)
        .await
        .unwrap();
    let after: chrono::DateTime<chrono::Utc> =
        query_scalar("SELECT valid_until FROM entitlements WHERE user_id=$1")
            .bind(&preview.sub)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(before, after);
    require_sync_entitlement(&pool, &preview.sub).await.unwrap();
    let local = claims();
    ensure_user(&pool, &local, SignupPolicy::SelfHosted)
        .await
        .unwrap();
    require_sync_entitlement(&pool, &local.sub).await.unwrap();
    let permanent: bool = query_scalar(
        "SELECT source='self_hosted' AND valid_until IS NULL FROM entitlements WHERE user_id=$1",
    )
    .bind(&local.sub)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(permanent);
    for user in [preview, local] {
        query("DELETE FROM cloud_users WHERE id=$1")
            .bind(&user.sub)
            .execute(&pool)
            .await
            .unwrap();
    }
    pool.close().await;
}
