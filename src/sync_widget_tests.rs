//! Explicit opt-in, isolated PostgreSQL coverage for the existing sync handlers.
use std::sync::Arc;

use axum::{
    Json,
    extract::{Extension, Query, State},
};
use serde_json::json;
use sqlx_core::{query::query, raw_sql::raw_sql};
use sqlx_postgres::PgPoolOptions;
use uuid::Uuid;

use super::{ClientChange, PullQuery, PushRequest, pull_changes, push_changes};
use crate::{
    AppState, AuthUser, SyncEventHub, auth::Authenticator, config::CloudMode, local_auth::LocalAuth,
};

#[tokio::test]
#[ignore = "requires an explicitly isolated STILL_CLOUD_TEST_DATABASE_URL"]
async fn widget_settings_upgrade_push_pull_delete_round_trip() {
    let url =
        std::env::var("STILL_CLOUD_TEST_DATABASE_URL").expect("set dedicated test database URL");
    let admin = PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .unwrap();
    let schema = format!("still_widgets_test_{}", Uuid::new_v4().simple());
    query(&format!("CREATE SCHEMA {schema}"))
        .execute(&admin)
        .await
        .unwrap();
    let search_path = format!("SET search_path TO {schema}");
    let pool = PgPoolOptions::new()
        .max_connections(2)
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

    // Begin with the actual previous schema and one existing user's preference.
    for migration in [
        include_str!("../migrations/001_initial.sql"),
        include_str!("../migrations/002_billing.sql"),
        include_str!("../migrations/003_wallpaper_sync.sql"),
        include_str!("../migrations/004_self_hosted_and_sync_entities.sql"),
    ] {
        raw_sql(migration).execute(&pool).await.unwrap();
    }
    raw_sql("CREATE TABLE still_cloud_schema(version INTEGER PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT now()); INSERT INTO still_cloud_schema(version) VALUES(1),(2),(3),(4);").execute(&pool).await.unwrap();
    query("INSERT INTO cloud_users(id) VALUES('widget-fixture')")
        .execute(&pool)
        .await
        .unwrap();
    query("INSERT INTO entitlements(user_id,plan,status,source,features) VALUES('widget-fixture','self_hosted','active','test','{\"sync\":true}')").execute(&pool).await.unwrap();
    for device in ["sender", "receiver"] {
        query("INSERT INTO devices(user_id,device_id,name,platform,client_version) VALUES('widget-fixture',$1,$1,'test','test')").bind(device).execute(&pool).await.unwrap();
    }
    query("INSERT INTO sync_changes(user_id,device_id,client_change_id,entity_type,entity_id,operation,payload,client_changed_at) VALUES('widget-fixture','sender',$1,'preference','old','upsert','{\"locale\":\"zh\"}',now())").bind(Uuid::new_v4()).execute(&pool).await.unwrap();
    crate::storage::run_migrations(&pool).await.unwrap();
    crate::storage::run_migrations(&pool).await.unwrap(); // replay is idempotent

    let state = AppState {
        db: pool.clone(),
        mode: CloudMode::SelfHosted,
        signup_policy: crate::config::SignupPolicy::SelfHosted,
        auth: Arc::new(
            Authenticator::new(None, Some(Arc::new(LocalAuth::new(&[7; 32], false, None))))
                .await
                .unwrap(),
        ),
        paddle: None,
        creem: None,
        blob_dir: std::env::temp_dir(),
        max_user_blob_quota_bytes: 0,
        blob_ttl_hours: 72,
        r2: None,
        social_providers: Vec::new(),
        latest_release_file: None,
        sync_events: Arc::new(SyncEventHub::default()),
        state_sync_events: Arc::new(SyncEventHub::default()),
        trust_proxy: false,
        api_rate_limiter: Arc::new(crate::state::ApiRateLimiter::default()),
    };
    let user = AuthUser {
        id: "widget-fixture".into(),
        email: None,
    };
    let text = "本地导入箴言。".repeat(12000); // >64 KiB, including non-ASCII UTF-8
    let payload = json!({
        "schemaVersion": 1, "id": "quote-one", "plugin_id": "example.quote", "enabled": true,
        "binding": "current_wallpaper", "surface": "both",
        "config": {"show_author": true, "refresh": 3600},
        "style": {"font_family": "Georgia", "font_size": 21},
        "placement": {"anchor": "bottom_left", "offset_x": 20, "offset_y": 30},
        "text_sources": {"quote": [{"type": "imported", "id": "custom", "label": "My file", "entries": [{"text": text, "author": "Author"}]}, {"type": "remote", "id": "rss", "label": "Feed", "url": "https://example.invalid/rss", "format": "rss", "refresh_seconds": 900}]}
    });
    let change = |entity_type: &str, entity_id: &str, operation: &str, payload| ClientChange {
        client_change_id: Uuid::new_v4(),
        entity_type: entity_type.into(),
        entity_id: entity_id.into(),
        operation: operation.into(),
        payload,
        changed_at: chrono::Utc::now(),
    };
    let pushed = push_changes(
        State(state.clone()),
        Extension(user.clone()),
        Json(PushRequest {
            device_id: "sender".into(),
            changes: vec![
                change(
                    "widget_plugin",
                    "example.quote",
                    "upsert",
                    Some(json!({"enabled": false})),
                ),
                change(
                    "widget_instance",
                    "quote-one",
                    "upsert",
                    Some(payload.clone()),
                ),
            ],
        }),
    )
    .await
    .unwrap()
    .0;
    assert_eq!(pushed.accepted.len(), 2);
    let pulled = pull_changes(
        State(state.clone()),
        Extension(user.clone()),
        Query(PullQuery {
            device_id: "receiver".into(),
            cursor: Some(0),
            limit: Some(20),
            wait_seconds: None,
        }),
    )
    .await
    .unwrap()
    .0;
    assert_eq!(pulled.changes.len(), 3);
    assert_eq!(pulled.changes[0].entity_type, "preference");
    assert_eq!(pulled.changes[1].payload, Some(json!({"enabled": false})));
    assert_eq!(pulled.changes[2].payload, Some(payload.clone()));

    // Repeated edits remain bounded by byte size, not just the 200-event count.
    for _ in 0..8 {
        let _ = push_changes(
            State(state.clone()),
            Extension(user.clone()),
            Json(PushRequest {
                device_id: "sender".into(),
                changes: vec![change(
                    "widget_instance",
                    "quote-one",
                    "upsert",
                    Some(payload.clone()),
                )],
            }),
        )
        .await
        .unwrap();
    }
    let mut cursor = pulled.cursor;
    let mut count = 0;
    let mut pages = 0;
    loop {
        let page = pull_changes(
            State(state.clone()),
            Extension(user.clone()),
            Query(PullQuery {
                device_id: "receiver".into(),
                cursor: Some(cursor),
                limit: None,
                wait_seconds: None,
            }),
        )
        .await
        .unwrap()
        .0;
        assert!(serde_json::to_vec(&page).unwrap().len() < 2 * 1024 * 1024);
        assert!(page.cursor > cursor);
        for entry in &page.changes {
            assert_eq!(entry.payload, Some(payload.clone()));
        }
        count += page.changes.len();
        pages += 1;
        cursor = page.cursor;
        if !page.has_more {
            break;
        }
    }
    assert_eq!(count, 8);
    assert!(pages >= 2);

    // Enforce the instance-only limit before making any durable changes.
    let too_large = push_changes(
        State(state.clone()),
        Extension(user.clone()),
        Json(PushRequest {
            device_id: "sender".into(),
            changes: vec![change(
                "widget_instance",
                "oversized",
                "upsert",
                Some(json!({"text": "x".repeat(512 * 1024)})),
            )],
        }),
    )
    .await;
    assert!(matches!(too_large, Err(crate::ApiError::BadRequest(_))));
    let _ = push_changes(
        State(state.clone()),
        Extension(user.clone()),
        Json(PushRequest {
            device_id: "sender".into(),
            changes: vec![change("widget_instance", "quote-one", "delete", None)],
        }),
    )
    .await
    .unwrap();
    let deleted = pull_changes(
        State(state.clone()),
        Extension(user.clone()),
        Query(PullQuery {
            device_id: "receiver".into(),
            cursor: Some(cursor),
            limit: None,
            wait_seconds: None,
        }),
    )
    .await
    .unwrap()
    .0;
    assert_eq!(deleted.changes.len(), 1);
    assert_eq!(deleted.changes[0].operation, "delete");
    assert_eq!(deleted.changes[0].entity_id, "quote-one");
    assert!(deleted.changes[0].payload.is_none());

    let mut export_cursor = 0;
    let mut through = None;
    let mut exported = Vec::new();
    let mut export_pages = 0;
    loop {
        let parameters = serde_json::from_value(json!({
            "cursor": export_cursor, "throughCursor": through, "limit": 20,
        }))
        .unwrap();
        let page = crate::routes::export_account(
            State(state.clone()),
            Extension(user.clone()),
            Query(parameters),
        )
        .await
        .unwrap()
        .0;
        let page = serde_json::to_value(page).unwrap();
        assert!(serde_json::to_vec(&page).unwrap().len() < 2 * 1024 * 1024);
        let captured = page["throughCursor"].as_i64().unwrap();
        if let Some(expected) = through {
            assert_eq!(captured, expected);
        } else {
            through = Some(captured);
            // A concurrent later edit must stay outside this frozen export.
            let _ = push_changes(
                State(state.clone()),
                Extension(user.clone()),
                Json(PushRequest {
                    device_id: "sender".into(),
                    changes: vec![change(
                        "preference",
                        "after-snapshot",
                        "upsert",
                        Some(json!({"locale":"en"})),
                    )],
                }),
            )
            .await
            .unwrap();
        }
        exported.extend(page["changes"].as_array().unwrap().iter().cloned());
        export_pages += 1;
        export_cursor = page["cursor"].as_i64().unwrap();
        if page["hasMore"] == false {
            break;
        }
    }
    assert_eq!(exported.len(), 12);
    assert!(export_pages >= 2);
    assert!(
        !exported
            .iter()
            .any(|entry| entry["entityId"] == "after-snapshot")
    );
    let text_copies: Vec<_> = exported
        .iter()
        .filter(|entry| entry["entityType"] == "widget_instance" && entry["operation"] == "upsert")
        .collect();
    assert_eq!(text_copies.len(), 9);
    for entry in text_copies {
        assert_eq!(entry["payload"], payload);
    }
    pool.close().await;
    query(&format!("DROP SCHEMA {schema} CASCADE"))
        .execute(&admin)
        .await
        .unwrap();
    admin.close().await;
}

#[tokio::test]
#[ignore = "requires an explicitly isolated STILL_CLOUD_TEST_DATABASE_URL"]
async fn migration_010_entities_device_limits_maintenance_and_zero_quota_fail_fast() {
    let url = std::env::var("STILL_CLOUD_TEST_DATABASE_URL")
        .expect("STILL_CLOUD_TEST_DATABASE_URL must be set");
    let schema = format!("still_v10_{}", Uuid::new_v4().simple());
    let admin = PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .unwrap();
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
    let make_change = |entity_type: &str,
                       entity_id: &str,
                       operation: &str,
                       payload: Option<serde_json::Value>| {
        ClientChange {
            client_change_id: Uuid::new_v4(),
            entity_type: entity_type.into(),
            entity_id: entity_id.into(),
            operation: operation.into(),
            payload,
            changed_at: chrono::Utc::now(),
        }
    };
    crate::storage::run_migrations(&pool).await.unwrap();

    query("INSERT INTO cloud_users(id, email) VALUES('v10-user', 'v10@example.test')")
        .execute(&pool)
        .await
        .unwrap();
    query("INSERT INTO entitlements(user_id,plan,status,source,features) VALUES('v10-user','free','expired','hosted','{\"sync\":false}')")
        .execute(&pool)
        .await
        .unwrap();
    let state = AppState {
        db: pool.clone(),
        mode: CloudMode::Hosted,
        signup_policy: crate::config::SignupPolicy::HostedFree,
        auth: Arc::new(
            Authenticator::new(None, Some(Arc::new(LocalAuth::new(&[9; 32], false, None))))
                .await
                .unwrap(),
        ),
        paddle: None,
        creem: None,
        blob_dir: std::env::temp_dir(),
        max_user_blob_quota_bytes: 0,
        blob_ttl_hours: 72,
        r2: None,
        social_providers: Vec::new(),
        latest_release_file: None,
        sync_events: Arc::new(SyncEventHub::default()),
        state_sync_events: Arc::new(SyncEventHub::default()),
        trust_proxy: false,
        api_rate_limiter: Arc::new(crate::state::ApiRateLimiter::default()),
    };
    let user = AuthUser {
        id: "v10-user".into(),
        email: Some("v10@example.test".into()),
    };

    // Unentitled user can register up to 3 active devices, 4th fails with 403 DeviceLimitReached.
    for idx in 1..=3 {
        let input: crate::routes::DeviceInput = serde_json::from_value(json!({
            "name": format!("Device {idx}"), "platform": "windows", "clientVersion": "0.1.0"
        }))
        .unwrap();
        let _ = crate::routes::upsert_device(
            State(state.clone()),
            Extension(user.clone()),
            axum::extract::Path(format!("dev-{idx}")),
            Json(input),
        )
        .await
        .unwrap();
    }
    let fourth_input: crate::routes::DeviceInput = serde_json::from_value(json!({
        "name": "Device 4", "platform": "windows", "clientVersion": "0.1.0"
    }))
    .unwrap();
    let fourth = crate::routes::upsert_device(
        State(state.clone()),
        Extension(user.clone()),
        axum::extract::Path("dev-4".into()),
        Json(fourth_input),
    )
    .await;
    assert!(matches!(
        fourth,
        Err(crate::ApiError::DeviceLimitReached(_))
    ));

    // Revoking dev-3 blocks non-interactive upsert, but interactive reactivate=true clears revoked_at
    // and reuses the same device row (still enforcing the active-device quota).
    crate::routes::revoke_device(
        State(state.clone()),
        Extension(user.clone()),
        axum::extract::Path("dev-3".into()),
    )
    .await
    .unwrap();
    let blocked_reupsert = crate::routes::upsert_device(
        State(state.clone()),
        Extension(user.clone()),
        axum::extract::Path("dev-3".into()),
        Json(
            serde_json::from_value(json!({
                "name": "Device 3", "platform": "windows", "clientVersion": "0.1.5"
            }))
            .unwrap(),
        ),
    )
    .await;
    assert!(matches!(
        blocked_reupsert,
        Err(crate::ApiError::Forbidden(_))
    ));

    let reactivated = crate::routes::upsert_device(
        State(state.clone()),
        Extension(user.clone()),
        axum::extract::Path("dev-3".into()),
        Json(
            serde_json::from_value(json!({
                "name": "Device 3", "platform": "windows", "clientVersion": "0.1.5", "reactivate": true
            }))
            .unwrap(),
        ),
    )
    .await
    .unwrap()
    .0;
    let devices_after_reactivate =
        crate::routes::list_devices(State(state.clone()), Extension(user.clone()))
            .await
            .unwrap()
            .0;
    assert_eq!(devices_after_reactivate.len(), 3);
    assert!(serde_json::to_value(&reactivated).unwrap()["revokedAt"].is_null());

    crate::routes::revoke_device(
        State(state.clone()),
        Extension(user.clone()),
        axum::extract::Path("dev-3".into()),
    )
    .await
    .unwrap();
    let _ = crate::routes::upsert_device(
        State(state.clone()),
        Extension(user.clone()),
        axum::extract::Path("dev-4".into()),
        Json(
            serde_json::from_value(json!({
                "name": "Device 4", "platform": "windows", "clientVersion": "0.1.5"
            }))
            .unwrap(),
        ),
    )
    .await
    .unwrap();
    let full_reactivate = crate::routes::upsert_device(
        State(state.clone()),
        Extension(user.clone()),
        axum::extract::Path("dev-3".into()),
        Json(
            serde_json::from_value(json!({
                "name": "Device 3", "platform": "windows", "clientVersion": "0.1.5", "reactivate": true
            }))
            .unwrap(),
        ),
    )
    .await;
    assert!(matches!(
        full_reactivate,
        Err(crate::ApiError::DeviceLimitReached(_))
    ));
    crate::routes::revoke_device(
        State(state.clone()),
        Extension(user.clone()),
        axum::extract::Path("dev-4".into()),
    )
    .await
    .unwrap();
    let _ = crate::routes::upsert_device(
        State(state.clone()),
        Extension(user.clone()),
        axum::extract::Path("dev-3".into()),
        Json(
            serde_json::from_value(json!({
                "name": "Device 3", "platform": "windows", "clientVersion": "0.1.5", "reactivate": true
            }))
            .unwrap(),
        ),
    )
    .await
    .unwrap();

    // Upgrade entitlement to active lifetime and test all 6 newly added entity types.
    query("UPDATE entitlements SET plan='lifetime', status='active', features='{\"sync\":true}' WHERE user_id='v10-user'")
        .execute(&pool)
        .await
        .unwrap();
    let new_entities = [
        "hidden_asset",
        "source_instance",
        "source_content",
        "plugin_channel",
        "content_policy",
        "story_translation",
    ];
    let changes: Vec<_> = new_entities
        .iter()
        .map(|entity| make_change(entity, "item-1", "upsert", Some(json!({"ok": true}))))
        .collect();
    let pushed = push_changes(
        State(state.clone()),
        Extension(user.clone()),
        Json(PushRequest {
            device_id: "dev-1".into(),
            changes,
        }),
    )
    .await
    .unwrap()
    .0;
    assert_eq!(pushed.accepted.len(), 6);

    // Zero blob quota fails fast before reading upload body.
    let mut headers = axum::http::HeaderMap::new();
    headers.insert(
        axum::http::header::CONTENT_TYPE,
        "image/jpeg".parse().unwrap(),
    );
    let upload = crate::wallpaper_sync::upload_blob(
        State(state.clone()),
        Extension(user.clone()),
        headers,
        Query(crate::wallpaper_sync::DeviceQuery {
            device_id: Some("dev-1".into()),
        }),
        axum::extract::Path("a".repeat(64)),
        axum::body::Body::from(vec![1_u8, 2, 3]),
    )
    .await;
    assert!(matches!(upload, Err(crate::ApiError::QuotaExceeded(_))));

    // Maintenance compacts superseded >30d sync rows and removes expired events.
    query("UPDATE sync_changes SET received_at = now() - interval '40 days' WHERE user_id = 'v10-user' AND entity_type = 'hidden_asset'")
        .execute(&pool)
        .await
        .unwrap();
    let _ = push_changes(
        State(state.clone()),
        Extension(user.clone()),
        Json(PushRequest {
            device_id: "dev-1".into(),
            changes: vec![make_change(
                "hidden_asset",
                "item-1",
                "upsert",
                Some(json!({"ok": false})),
            )],
        }),
    )
    .await
    .unwrap();
    let (compacted, _) = crate::sync::run_maintenance(&pool).await.unwrap();
    assert_eq!(compacted, 1);

    // State sync long-poll wakes up sub-second when another device pushes.
    let current_cursor = sqlx_core::query_scalar::query_scalar::<sqlx_postgres::Postgres, i64>(
        "SELECT COALESCE(MAX(sequence), 0) FROM sync_changes WHERE user_id = 'v10-user'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    let waiter = tokio::spawn({
        let state = state.clone();
        let user = user.clone();
        async move {
            let start = tokio::time::Instant::now();
            let page = pull_changes(
                State(state),
                Extension(user),
                Query(PullQuery {
                    device_id: "dev-2".into(),
                    cursor: Some(current_cursor),
                    limit: Some(50),
                    wait_seconds: Some(5),
                }),
            )
            .await
            .unwrap()
            .0;
            (page, start.elapsed())
        }
    });
    tokio::time::sleep(std::time::Duration::from_millis(60)).await;
    let _ = push_changes(
        State(state.clone()),
        Extension(user.clone()),
        Json(PushRequest {
            device_id: "dev-1".into(),
            changes: vec![make_change(
                "preference",
                "general",
                "upsert",
                Some(json!({"locale": "zh"})),
            )],
        }),
    )
    .await
    .unwrap();
    let (woke_page, elapsed) = waiter.await.unwrap();
    assert_eq!(woke_page.changes.len(), 1);
    assert_eq!(woke_page.changes[0].entity_type, "preference");
    assert!(
        elapsed < std::time::Duration::from_secs(2),
        "expected sub-second long-poll wakeup, got {elapsed:?}"
    );

    pool.close().await;
    query(&format!("DROP SCHEMA {schema} CASCADE"))
        .execute(&admin)
        .await
        .unwrap();
    admin.close().await;
}
