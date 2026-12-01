//! Opt-in billing persistence tests use a dedicated PostgreSQL schema and a
//! loopback provider fixture. They never contact Paddle or use merchant keys.

use sqlx_core::{query::query, query_scalar::query_scalar};
use sqlx_postgres::{PgPool, PgPoolOptions, Postgres};

use uuid::Uuid;

use super::{
    maintain_queue,
    test_provider::{CUSTOMER, Provider, SUBSCRIPTION},
};

pub(super) async fn isolated_pool() -> (PgPool, PgPool, String) {
    let url = std::env::var("STILL_CLOUD_TEST_DATABASE_URL")
        .expect("set a dedicated PostgreSQL test database URL");
    let admin = PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .unwrap();
    let schema = format!("still_billing_test_{}", Uuid::new_v4().simple());
    query(&format!("CREATE SCHEMA {schema}"))
        .execute(&admin)
        .await
        .unwrap();
    let search_path = format!("SET search_path TO {schema}");
    let pool = PgPoolOptions::new()
        .max_connections(3)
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
    (admin, pool, schema)
}

pub(super) async fn cleanup(admin: PgPool, pool: PgPool, schema: String) {
    pool.close().await;
    query(&format!("DROP SCHEMA {schema} CASCADE"))
        .execute(&admin)
        .await
        .unwrap();
    admin.close().await;
}

#[tokio::test]
#[ignore = "requires an explicitly isolated STILL_CLOUD_TEST_DATABASE_URL"]
async fn paused_subscription_recovers_after_a_missed_resume_webhook() {
    let (admin, pool, schema) = isolated_pool().await;
    query("INSERT INTO cloud_users(id) VALUES('billing-fixture')")
        .execute(&pool)
        .await
        .unwrap();
    query("INSERT INTO entitlements(user_id,plan,status,source,features) VALUES('billing-fixture','sync','revoked','paddle','{\"sync\":false}')").execute(&pool).await.unwrap();
    query("INSERT INTO billing_subscriptions(id,user_id,customer_id,status,eligible,provider_updated_at,checked_at) VALUES($1,'billing-fixture',$2,'paused',false,now()-interval '3 hours',now()-interval '2 hours')")
        .bind(SUBSCRIPTION).bind(CUSTOMER).execute(&pool).await.unwrap();
    maintain_queue(&pool).await.unwrap();
    assert_eq!(
        query_scalar::<Postgres, i64>(
            "SELECT count(*) FROM billing_events WHERE subscription_id=$1 AND processed_at IS NULL"
        )
        .bind(SUBSCRIPTION)
        .fetch_one(&pool)
        .await
        .unwrap(),
        1
    );
    maintain_queue(&pool).await.unwrap();
    assert_eq!(
        query_scalar::<Postgres, i64>(
            "SELECT count(*) FROM billing_events WHERE subscription_id=$1 AND processed_at IS NULL"
        )
        .bind(SUBSCRIPTION)
        .fetch_one(&pool)
        .await
        .unwrap(),
        1
    );
    let provider = Provider::start().await;
    let paddle = &provider.paddle;
    assert!(paddle.process_one(&pool).await.unwrap());
    assert!(query_scalar::<Postgres,bool>("SELECT status='active' AND valid_until>now() AND (features->>'sync')::boolean FROM entitlements WHERE user_id='billing-fixture'").fetch_one(&pool).await.unwrap());
    assert_eq!(
        query_scalar::<Postgres, i64>(
            "SELECT count(*) FROM billing_events WHERE processed_at IS NOT NULL"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        1
    );
    assert!(!paddle.process_one(&pool).await.unwrap());
    cleanup(admin, pool, schema).await;
}
