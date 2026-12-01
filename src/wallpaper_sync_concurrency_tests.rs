//! Explicit opt-in PostgreSQL concurrency coverage. Uses a random private schema
//! and never reads application accounts. The test DB must permit CREATE SCHEMA.
use std::time::Duration;

use sqlx_core::{query::query, query_scalar::query_scalar};
use sqlx_postgres::{PgConnection, PgPool, PgPoolOptions, Postgres};
use uuid::Uuid;

use super::{event_scan_upper_bound, lock_event_stream};

async fn insert(conn: &mut PgConnection) -> i64 {
    query_scalar::<Postgres, i64>(
        "INSERT INTO wallpaper_sync_events \
         (event_id,user_id,origin_device_id,intent,target_mode,payload,sent_at,expires_at) \
         VALUES ($1,'fixture','sender','live_desktop','all_authorized','{}',now(),now()+interval '1 day') \
         RETURNING sequence",
    )
    .bind(Uuid::new_v4())
    .fetch_one(conn)
    .await
    .unwrap()
}

async fn publish(pool: PgPool) -> i64 {
    let mut tx = pool.begin().await.unwrap();
    lock_event_stream(&mut tx, "fixture").await.unwrap();
    let sequence = insert(&mut tx).await;
    tx.commit().await.unwrap();
    sequence
}

#[tokio::test]
#[ignore = "requires an explicitly isolated STILL_CLOUD_TEST_DATABASE_URL"]
async fn account_scan_never_overtakes_an_uncommitted_or_new_publication() {
    let url = std::env::var("STILL_CLOUD_TEST_DATABASE_URL")
        .expect("set a dedicated PostgreSQL test database URL");
    let admin = PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .unwrap();
    let schema = format!("still_sync_test_{}", Uuid::new_v4().simple());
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
    query("INSERT INTO cloud_users(id) VALUES ('fixture')")
        .execute(&pool)
        .await
        .unwrap();

    // A reserved but uncommitted low sequence must not be overtaken by a
    // committed higher sequence which could advance a recipient's cursor.
    let mut first = pool.begin().await.unwrap();
    lock_event_stream(&mut first, "fixture").await.unwrap();
    let low = insert(&mut first).await;
    let mut later = tokio::spawn(publish(pool.clone()));
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut later)
            .await
            .is_err()
    );
    first.commit().await.unwrap();
    let high = later.await.unwrap();
    assert!(high > low);

    // A publication which arrives after this scan's upper bound waits for the
    // scan commit and is delivered by the next scan, never skipped by MAX().
    let mut scan = pool.begin().await.unwrap();
    lock_event_stream(&mut scan, "fixture").await.unwrap();
    let upper = event_scan_upper_bound(&mut scan, "fixture", 0)
        .await
        .unwrap();
    let mut concurrent = tokio::spawn(publish(pool.clone()));
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut concurrent)
            .await
            .is_err()
    );
    let seen = query_scalar::<Postgres, i64>(
        "SELECT sequence FROM wallpaper_sync_events WHERE user_id='fixture' \
         AND sequence > $1 AND sequence <= $2 ORDER BY sequence",
    )
    .bind(0_i64)
    .bind(upper)
    .fetch_all(&mut *scan)
    .await
    .unwrap();
    assert_eq!(seen, vec![low, high]);
    scan.commit().await.unwrap();
    let next = concurrent.await.unwrap();
    assert!(next > upper);
    let mut rescan = pool.begin().await.unwrap();
    lock_event_stream(&mut rescan, "fixture").await.unwrap();
    assert_eq!(
        event_scan_upper_bound(&mut rescan, "fixture", upper)
            .await
            .unwrap(),
        next
    );
    rescan.commit().await.unwrap();

    pool.close().await;
    query(&format!("DROP SCHEMA {schema} CASCADE"))
        .execute(&admin)
        .await
        .unwrap();
    admin.close().await;
}
