use std::time::Duration as StdDuration;

use axum::{
    Json,
    extract::{Extension, Query, State},
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx_core::{query::query, query_scalar::query_scalar, row::Row};
use sqlx_postgres::{PgPool, PgRow, Postgres};
use tokio::time::Instant;
use uuid::Uuid;

use crate::{
    ApiError, AppState, AuthUser, routes::validate_length, storage::require_entitled_active_device,
};

pub(crate) const MAX_PUSH_CHANGES: usize = 100;
const MAX_PULL_CHANGES: i64 = 500;
const MAX_LONG_POLL_SECONDS: u64 = 25;
const MAX_CHANGE_PAYLOAD_BYTES: usize = 64 * 1024;
const MAX_WIDGET_PAYLOAD_BYTES: usize = 512 * 1024;
const MAX_USER_SYNC_ROWS: i64 = 50_000;
const MAX_USER_SYNC_BYTES: i64 = 50 * 1024 * 1024;
// Desktop JSON responses are bounded to 2 MiB. Budget serialized payload plus
// conservative per-event metadata before loading rows into application memory.
const MAX_PULL_PAGE_BYTES: i64 = 1024 * 1024;
pub(crate) const SYNC_ENTITIES: &[&str] = &[
    "favorite",
    "history",
    "rotation_rule",
    "source",
    "preference",
    "metadata_override",
    "taste_profile",
    "widget_instance",
    "widget_plugin",
    "hidden_asset",
    "source_instance",
    "source_content",
    "plugin_channel",
    "content_policy",
    "story_translation",
];

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PushRequest {
    device_id: String,
    changes: Vec<ClientChange>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ClientChange {
    pub(crate) client_change_id: Uuid,
    pub(crate) entity_type: String,
    pub(crate) entity_id: String,
    pub(crate) operation: String,
    pub(crate) payload: Option<Value>,
    pub(crate) changed_at: DateTime<Utc>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AcceptedChange {
    client_change_id: Uuid,
    sequence: i64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PushResponse {
    accepted: Vec<AcceptedChange>,
    cursor: i64,
}

pub(crate) async fn push_changes(
    State(state): State<AppState>,
    Extension(user): Extension<AuthUser>,
    Json(request): Json<PushRequest>,
) -> Result<Json<PushResponse>, ApiError> {
    if request.changes.is_empty() || request.changes.len() > MAX_PUSH_CHANGES {
        return Err(ApiError::BadRequest(format!(
            "changes must contain 1 to {MAX_PUSH_CHANGES} items"
        )));
    }
    require_entitled_active_device(&state.db, &user.id, &request.device_id).await?;
    let mut payload_sizes = Vec::with_capacity(request.changes.len());
    for change in &request.changes {
        payload_sizes.push(validate_change(change)?);
    }

    let mut tx = state.db.begin().await?;
    query("SELECT id FROM cloud_users WHERE id = $1 FOR UPDATE")
        .bind(&user.id)
        .execute(&mut *tx)
        .await?;
    let incoming_rows = i64::try_from(request.changes.len()).unwrap_or(i64::MAX);
    let incoming_bytes: i64 = payload_sizes
        .iter()
        .map(|&size| i64::from(size))
        .fold(0_i64, i64::saturating_add);
    let (mut existing_rows, mut existing_bytes): (i64, i64) = query(
        "SELECT COUNT(*)::BIGINT AS rows, \
                COALESCE(SUM(payload_bytes), 0)::BIGINT AS bytes \
         FROM sync_changes WHERE user_id = $1",
    )
    .bind(&user.id)
    .fetch_one(&mut *tx)
    .await
    .map(|row| (row.get("rows"), row.get("bytes")))?;
    if existing_rows.saturating_add(incoming_rows) > MAX_USER_SYNC_ROWS
        || existing_bytes.saturating_add(incoming_bytes) > MAX_USER_SYNC_BYTES
    {
        compact_user_changes(&mut tx, &user.id).await?;
        let refreshed = query(
            "SELECT COUNT(*)::BIGINT AS rows, \
                    COALESCE(SUM(payload_bytes), 0)::BIGINT AS bytes \
             FROM sync_changes WHERE user_id = $1",
        )
        .bind(&user.id)
        .fetch_one(&mut *tx)
        .await?;
        existing_rows = refreshed.get("rows");
        existing_bytes = refreshed.get("bytes");
        if existing_rows.saturating_add(incoming_rows) > MAX_USER_SYNC_ROWS
            || existing_bytes.saturating_add(incoming_bytes) > MAX_USER_SYNC_BYTES
        {
            return Err(ApiError::PayloadTooLarge(
                "sync history quota exceeded for this account".to_owned(),
            ));
        }
    }
    let mut accepted = Vec::with_capacity(request.changes.len());
    let mut cursor = 0_i64;
    for (change, payload_bytes) in request.changes.into_iter().zip(payload_sizes) {
        let sequence = query_scalar::<Postgres, i64>(
            "INSERT INTO sync_changes \
             (user_id, device_id, client_change_id, entity_type, entity_id, operation, payload, payload_bytes, client_changed_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) \
             ON CONFLICT (user_id, client_change_id) DO UPDATE \
               SET client_change_id = EXCLUDED.client_change_id \
             RETURNING sequence",
        )
        .bind(&user.id)
        .bind(&request.device_id)
        .bind(change.client_change_id)
        .bind(&change.entity_type)
        .bind(&change.entity_id)
        .bind(&change.operation)
        .bind(change.payload)
        .bind(payload_bytes)
        .bind(change.changed_at)
        .fetch_one(&mut *tx)
        .await?;
        cursor = cursor.max(sequence);
        accepted.push(AcceptedChange {
            client_change_id: change.client_change_id,
            sequence,
        });
    }
    query(
        "UPDATE devices SET last_seen_at = now() \
         WHERE user_id = $1 AND device_id = $2 \
           AND last_seen_at < now() - interval '5 minutes'",
    )
    .bind(&user.id)
    .bind(&request.device_id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    state.state_sync_events.notify(&user.id);
    Ok(Json(PushResponse { accepted, cursor }))
}

pub(crate) fn validate_change(change: &ClientChange) -> Result<i32, ApiError> {
    if !SYNC_ENTITIES.contains(&change.entity_type.as_str()) {
        return Err(ApiError::BadRequest("unsupported entityType".to_owned()));
    }
    validate_length("entityId", &change.entity_id, 1, 256)?;
    match change.operation.as_str() {
        "upsert" if change.payload.is_none() => {
            return Err(ApiError::BadRequest(
                "upsert changes require payload".to_owned(),
            ));
        }
        "upsert" | "delete" => {}
        _ => return Err(ApiError::BadRequest("unsupported operation".to_owned())),
    }
    let mut payload_bytes = 0_i32;
    if let Some(payload) = &change.payload {
        let size = serde_json::to_vec(payload)
            .map_err(|_| ApiError::BadRequest("invalid payload".to_owned()))?
            .len();
        let limit = if change.entity_type == "widget_instance" {
            MAX_WIDGET_PAYLOAD_BYTES
        } else {
            MAX_CHANGE_PAYLOAD_BYTES
        };
        if size > limit {
            return Err(ApiError::BadRequest(format!(
                "payload exceeds {limit} bytes"
            )));
        }
        payload_bytes = i32::try_from(size).unwrap_or(i32::MAX);
    }
    Ok(payload_bytes)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PullQuery {
    device_id: String,
    cursor: Option<i64>,
    limit: Option<i64>,
    wait_seconds: Option<u64>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ServerChange {
    pub(crate) sequence: i64,
    pub(crate) device_id: String,
    pub(crate) client_change_id: Uuid,
    pub(crate) entity_type: String,
    pub(crate) entity_id: String,
    pub(crate) operation: String,
    pub(crate) payload: Option<Value>,
    pub(crate) changed_at: DateTime<Utc>,
    pub(crate) received_at: DateTime<Utc>,
}

pub(crate) fn server_change_from_row(row: &PgRow) -> ServerChange {
    ServerChange {
        sequence: row.get("sequence"),
        device_id: row.get("device_id"),
        client_change_id: row.get("client_change_id"),
        entity_type: row.get("entity_type"),
        entity_id: row.get("entity_id"),
        operation: row.get("operation"),
        payload: row.get("payload"),
        changed_at: row.get("client_changed_at"),
        received_at: row.get("received_at"),
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PullResponse {
    pub(crate) changes: Vec<ServerChange>,
    pub(crate) cursor: i64,
    pub(crate) has_more: bool,
}

pub(crate) async fn pull_changes(
    State(state): State<AppState>,
    Extension(user): Extension<AuthUser>,
    Query(parameters): Query<PullQuery>,
) -> Result<Json<PullResponse>, ApiError> {
    require_entitled_active_device(&state.db, &user.id, &parameters.device_id).await?;
    let cursor = parameters.cursor.unwrap_or(0).max(0);
    let limit = parameters.limit.unwrap_or(200).clamp(1, MAX_PULL_CHANGES);
    let wait_seconds = parameters
        .wait_seconds
        .unwrap_or(0)
        .min(MAX_LONG_POLL_SECONDS);

    // Subscribe BEFORE the initial scan so a concurrent push never loses its wakeup.
    let wait_channel = if wait_seconds > 0 {
        Some(
            state
                .state_sync_events
                .try_subscribe(&user.id)
                .ok_or(ApiError::TooManyRequests)?,
        )
    } else {
        None
    };
    let mut seen_version = wait_channel.as_ref().map_or(0, |channel| channel.version());

    let mut page = read_change_page(&state.db, &user.id, cursor, limit, i64::MAX).await?;
    if let Some(channel) = wait_channel
        && page.changes.is_empty()
        && !page.has_more
    {
        let deadline = Instant::now() + StdDuration::from_secs(wait_seconds);
        let mut current_cursor = page.cursor;
        loop {
            let now = Instant::now();
            if now >= deadline {
                break;
            }
            let remaining = deadline.saturating_duration_since(now);
            if !channel.wait_since(seen_version, remaining).await {
                break;
            }
            seen_version = channel.version();
            page = read_change_page(&state.db, &user.id, current_cursor, limit, i64::MAX).await?;
            current_cursor = page.cursor;
            if !page.changes.is_empty() || page.has_more {
                break;
            }
        }
    }

    query(
        "UPDATE devices SET last_seen_at = now() \
         WHERE user_id = $1 AND device_id = $2 AND revoked_at IS NULL \
           AND last_seen_at < now() - interval '5 minutes'",
    )
    .bind(&user.id)
    .bind(&parameters.device_id)
    .execute(&state.db)
    .await?;
    Ok(Json(page))
}

/// Shared page reader for replication and account export. Both consumers have
/// the same bounded JSON decoder, and must use the last emitted event cursor.
pub(crate) async fn read_change_page(
    db: &PgPool,
    user_id: &str,
    cursor: i64,
    limit: i64,
    through: i64,
) -> Result<PullResponse, ApiError> {
    let rows = query(
        "SELECT * FROM ( \
           SELECT candidates.*, SUM(GREATEST(payload_bytes, 0) + 2048) \
             OVER (ORDER BY sequence) AS page_bytes \
           FROM (SELECT sequence, device_id, client_change_id, entity_type, entity_id, operation, \
                        payload, payload_bytes, client_changed_at, received_at \
                 FROM sync_changes WHERE user_id = $1 AND sequence > $2 AND sequence <= $3 \
                 ORDER BY sequence ASC LIMIT $4) AS candidates \
         ) AS bounded WHERE page_bytes <= $5 ORDER BY sequence",
    )
    .bind(user_id)
    .bind(cursor)
    .bind(through)
    .bind(limit.clamp(1, MAX_PULL_CHANGES))
    .bind(MAX_PULL_PAGE_BYTES)
    .fetch_all(db)
    .await?;
    let changes: Vec<_> = rows.iter().map(server_change_from_row).collect();
    let next_cursor = changes.last().map_or(cursor, |change| change.sequence);
    let has_more = query_scalar::<Postgres, bool>(
        "SELECT EXISTS(SELECT 1 FROM sync_changes WHERE user_id = $1 AND sequence > $2 AND sequence <= $3)",
    )
    .bind(user_id)
    .bind(next_cursor)
    .bind(through)
    .fetch_one(db)
    .await?;
    Ok(PullResponse {
        changes,
        cursor: next_cursor,
        has_more,
    })
}

async fn compact_user_changes(
    tx: &mut sqlx_core::transaction::Transaction<'_, Postgres>,
    user_id: &str,
) -> Result<u64, ApiError> {
    let deleted = query(
        "DELETE FROM sync_changes s \
         WHERE s.user_id = $1 \
           AND EXISTS ( \
             SELECT 1 FROM sync_changes newer \
             WHERE newer.user_id = s.user_id \
               AND newer.entity_type = s.entity_type \
               AND newer.entity_id = s.entity_id \
               AND newer.sequence > s.sequence \
           )",
    )
    .bind(user_id)
    .execute(&mut **tx)
    .await?
    .rows_affected();
    Ok(deleted)
}

/// Periodic maintenance: compacts superseded sync rows older than 30 days and
/// purges expired wallpaper sync relay events older than 1 day past expiry.
pub(crate) async fn run_maintenance(db: &PgPool) -> Result<(u64, u64), sqlx_core::error::Error> {
    let compacted = query(
        "DELETE FROM sync_changes s \
         WHERE s.received_at < now() - interval '30 days' \
           AND EXISTS ( \
             SELECT 1 FROM sync_changes newer \
             WHERE newer.user_id = s.user_id \
               AND newer.entity_type = s.entity_type \
               AND newer.entity_id = s.entity_id \
               AND newer.sequence > s.sequence \
           )",
    )
    .execute(db)
    .await?
    .rows_affected();
    let expired_events = query(
        "DELETE FROM wallpaper_sync_events \
         WHERE expires_at < now() - interval '1 day'",
    )
    .execute(db)
    .await?
    .rows_affected();
    Ok((compacted, expired_events))
}

#[cfg(test)]
#[path = "sync_widget_tests.rs"]
mod widget_tests;
