use std::{collections::HashSet, time::Duration as StdDuration};

use axum::{
    Json,
    extract::{Extension, Path as RoutePath, Query, State},
    http::HeaderMap,
};
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx_core::{query::query, query_scalar::query_scalar, row::Row};
use sqlx_postgres::{PgConnection, PgPool, PgRow, Postgres};
use tokio::time::Instant;
use uuid::Uuid;

use crate::{
    ApiError, AppState, AuthUser, routes::validate_length, storage::check_entitled_active_device,
};

pub(crate) use crate::wallpaper_sync_blobs::{
    MAX_BLOB_BYTES, blob_exists, confirm_upload_blob, download_blob, presign_download_blob,
    presign_upload_blob, purge_expired_blobs, purge_user_blobs, upload_blob,
};
pub(crate) use crate::wallpaper_sync_groups::{delete_group, list_groups, upsert_group};

pub(crate) const MAX_TARGET_DEVICES: usize = 128;
const MAX_EVENT_PAYLOAD_BYTES: usize = 64 * 1024;
const MAX_POLL_EVENTS: i64 = 200;
const MAX_LONG_POLL_SECONDS: u64 = 25;
const MAX_TARGET_GROUPS: usize = 64;
const DEVICE_ID_HEADER: &str = "x-still-device-id";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DeviceQuery {
    pub(crate) device_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PublishEventRequest {
    event_id: Option<Uuid>,
    origin_device_id: Option<String>,
    intent: String,
    target_mode: String,
    #[serde(default)]
    target_device_ids: Vec<String>,
    #[serde(default)]
    target_group_ids: Vec<String>,
    payload: Value,
    sent_at: Option<DateTime<Utc>>,
    expires_at: Option<DateTime<Utc>>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PublishEventResponse {
    sequence: i64,
    event_id: Uuid,
    created_at: DateTime<Utc>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PollEventsQuery {
    device_id: Option<String>,
    cursor: Option<i64>,
    limit: Option<i64>,
    wait_seconds: Option<u64>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SyncEventResponse {
    sequence: i64,
    event_id: Uuid,
    origin_device_id: String,
    intent: String,
    target_mode: String,
    target_device_ids: Vec<String>,
    target_group_ids: Vec<String>,
    payload: Value,
    sent_at: DateTime<Utc>,
    expires_at: DateTime<Utc>,
    created_at: DateTime<Utc>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PollEventsResponse {
    events: Vec<SyncEventResponse>,
    cursor: i64,
    has_more: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AckEventRequest {
    device_id: Option<String>,
    transfer_state: String,
    reused_local: bool,
    apply_state: String,
    reason: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AckEventResponse {
    event_id: Uuid,
    device_id: String,
    transfer_state: String,
    reused_local: bool,
    apply_state: String,
    reason: Option<String>,
    updated_at: DateTime<Utc>,
}

pub(crate) async fn publish_event(
    State(state): State<AppState>,
    Extension(user): Extension<AuthUser>,
    headers: HeaderMap,
    Query(q): Query<DeviceQuery>,
    Json(req): Json<PublishEventRequest>,
) -> Result<Json<PublishEventResponse>, ApiError> {
    let device_id = auth_device(
        &state,
        &user.id,
        &headers,
        q.device_id.as_deref(),
        req.origin_device_id.as_deref(),
    )
    .await?;
    let intent = req.intent.trim();
    validate_length("intent", intent, 1, 64)?;
    validate_target_mode(&req.target_mode)?;
    let target_devices = validate_id_list(
        "targetDeviceIds",
        &req.target_device_ids,
        MAX_TARGET_DEVICES,
    )?;
    let target_groups =
        validate_id_list("targetGroupIds", &req.target_group_ids, MAX_TARGET_GROUPS)?;
    if !req.payload.is_object() {
        return Err(ApiError::BadRequest("payload must be a JSON object".into()));
    }
    if serde_json::to_vec(&req.payload)
        .map_err(|_| ApiError::BadRequest("invalid payload".into()))?
        .len()
        > MAX_EVENT_PAYLOAD_BYTES
    {
        return Err(ApiError::BadRequest(format!(
            "payload exceeds {MAX_EVENT_PAYLOAD_BYTES} bytes"
        )));
    }
    let event_id = req.event_id.unwrap_or_else(Uuid::new_v4);
    let sent_at = req.sent_at.unwrap_or_else(Utc::now);
    let expires_at = req
        .expires_at
        .unwrap_or_else(|| sent_at + Duration::days(7));
    if expires_at <= sent_at || expires_at > sent_at + Duration::days(30) {
        return Err(ApiError::BadRequest(
            "expiresAt must be after sentAt and within 30 days".into(),
        ));
    }

    let target_devices_json = json!(target_devices);
    let target_groups_json = json!(target_groups);
    let mut tx = state.db.begin().await?;
    // PostgreSQL sequences are allocated before commit. Serialize each user's
    // publications before INSERT allocates a sequence, so a later committed
    // event can never overtake an earlier uncommitted event for that user.
    lock_event_stream(&mut tx, &user.id).await?;
    let row = query(
        "INSERT INTO wallpaper_sync_events \
         (event_id, user_id, origin_device_id, intent, target_mode, \
          target_device_ids, target_group_ids, payload, sent_at, expires_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) \
         ON CONFLICT (user_id, event_id) DO UPDATE SET event_id = EXCLUDED.event_id \
         RETURNING sequence, event_id, created_at",
    )
    .bind(event_id)
    .bind(&user.id)
    .bind(&device_id)
    .bind(intent)
    .bind(&req.target_mode)
    .bind(&target_devices_json)
    .bind(&target_groups_json)
    .bind(req.payload)
    .bind(sent_at)
    .bind(expires_at)
    .fetch_one(&mut *tx)
    .await?;

    let sequence: i64 = row.get("sequence");
    let mut superseded_evicted: Vec<(String, String)> = Vec::new();
    if intent == "live_desktop" {
        // Supersede older unexpired live_desktop events targeting the same scope
        // so an offline peer never pins stale desktop switch blobs for 7 days.
        let superseded_rows = query(
            "UPDATE wallpaper_sync_events \
             SET expires_at = now() \
             WHERE user_id = $1 AND intent = 'live_desktop' \
               AND sequence < $2 AND expires_at > now() \
               AND target_mode = $3 \
               AND target_device_ids = $4 \
               AND target_group_ids = $5 \
             RETURNING payload",
        )
        .bind(&user.id)
        .bind(sequence)
        .bind(&req.target_mode)
        .bind(&target_devices_json)
        .bind(&target_groups_json)
        .fetch_all(&mut *tx)
        .await?;
        let mut candidate_shas = HashSet::new();
        for superseded in superseded_rows {
            let payload: Value = superseded.get("payload");
            candidate_shas.extend(crate::wallpaper_sync_blobs::extract_payload_blob_shas(
                &payload,
            ));
        }
        if !candidate_shas.is_empty() {
            let sha_list: Vec<String> = candidate_shas.into_iter().collect();
            let deleted_rows = query(
                "DELETE FROM wallpaper_sync_blobs b \
                 WHERE b.user_id = $1 \
                   AND b.sha256 = ANY($2) \
                   AND NOT EXISTS ( \
                     SELECT 1 \
                     FROM wallpaper_sync_events e, \
                          jsonb_array_elements(COALESCE(e.payload->'items', '[]'::jsonb)) AS item \
                     WHERE e.user_id = $1 \
                       AND e.expires_at > now() \
                       AND (lower(item->>'sha256') = b.sha256 \
                            OR lower(item->'e2ee'->>'cipherSha256') = b.sha256) \
                   ) \
                 RETURNING b.sha256, b.storage_backend",
            )
            .bind(&user.id)
            .bind(&sha_list)
            .fetch_all(&mut *tx)
            .await?;
            superseded_evicted = deleted_rows
                .into_iter()
                .map(|r| (r.get("sha256"), r.get("storage_backend")))
                .collect();
        }
    }

    touch_device(&mut tx, &user.id, &device_id).await?;
    tx.commit().await?;
    if !superseded_evicted.is_empty() {
        crate::wallpaper_sync_blobs::remove_evicted_blobs(
            &state.blob_dir,
            state.r2.as_deref(),
            &user.id,
            &superseded_evicted,
        )
        .await;
    }
    state.sync_events.notify(&user.id);

    Ok(Json(PublishEventResponse {
        sequence,
        event_id: row.get("event_id"),
        created_at: row.get("created_at"),
    }))
}

pub(crate) async fn poll_events(
    State(state): State<AppState>,
    Extension(user): Extension<AuthUser>,
    headers: HeaderMap,
    Query(params): Query<PollEventsQuery>,
) -> Result<Json<PollEventsResponse>, ApiError> {
    let device_id = auth_device(
        &state,
        &user.id,
        &headers,
        params.device_id.as_deref(),
        None,
    )
    .await?;
    let initial_cursor = params.cursor.unwrap_or(0).max(0);
    let limit = params.limit.unwrap_or(50).clamp(1, MAX_POLL_EVENTS);
    let wait_seconds = params.wait_seconds.unwrap_or(0).min(MAX_LONG_POLL_SECONDS);

    // Subscribe BEFORE the first read so an event committed during or right
    // after the scan never loses its wakeup notification.
    let wait_channel = if wait_seconds > 0 {
        Some(
            state
                .sync_events
                .try_subscribe(&user.id)
                .ok_or(ApiError::TooManyRequests)?,
        )
    } else {
        None
    };
    let mut seen_version = wait_channel.as_ref().map_or(0, |channel| channel.version());

    let mut page = fetch_poll_page(&state.db, &user.id, &device_id, initial_cursor, limit).await?;
    if let Some(channel) = wait_channel
        && page.events.is_empty()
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
            page = fetch_poll_page(&state.db, &user.id, &device_id, current_cursor, limit).await?;
            current_cursor = page.cursor;
            if !page.events.is_empty() || page.has_more {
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
    .bind(&device_id)
    .execute(&state.db)
    .await?;

    Ok(Json(page))
}

async fn fetch_poll_page(
    db: &PgPool,
    user_id: &str,
    device_id: &str,
    cursor: i64,
    limit: i64,
) -> Result<PollEventsResponse, ApiError> {
    let mut tx = db.begin().await?;
    let upper_bound = event_scan_upper_bound(&mut tx, user_id, cursor).await?;
    let rows = query(
        "SELECT sequence, event_id, origin_device_id, intent, target_mode, \
                target_device_ids, target_group_ids, payload, sent_at, expires_at, created_at \
         FROM wallpaper_sync_events \
         WHERE user_id = $1 AND sequence > $2 AND sequence <= $5 AND expires_at > now() \
           AND origin_device_id <> $3 \
           AND (target_mode = 'all_authorized' \
                OR (target_mode = 'selected_devices' \
                    AND target_device_ids @> to_jsonb(ARRAY[$3::text])) \
                OR (target_mode = 'device_groups' AND EXISTS ( \
                    SELECT 1 FROM wallpaper_sync_groups g \
                    WHERE g.user_id = $1 \
                      AND g.device_ids @> to_jsonb(ARRAY[$3::text]) \
                      AND wallpaper_sync_events.target_group_ids @> to_jsonb(ARRAY[g.group_id]) \
                ))) \
         ORDER BY sequence ASC LIMIT $4",
    )
    .bind(user_id)
    .bind(cursor)
    .bind(device_id)
    .bind(limit + 1)
    .bind(upper_bound)
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;

    let has_more = rows.len() as i64 > limit;
    let events: Vec<_> = rows
        .iter()
        .take(limit as usize)
        .map(sync_event_from_row)
        .collect();
    let next_cursor = if has_more {
        events.last().map_or(cursor, |event| event.sequence)
    } else {
        upper_bound
    };
    Ok(PollEventsResponse {
        events,
        cursor: next_cursor,
        has_more,
    })
}

async fn lock_event_stream(conn: &mut PgConnection, user_id: &str) -> Result<(), ApiError> {
    query("SELECT id FROM cloud_users WHERE id = $1 FOR UPDATE")
        .bind(user_id)
        .fetch_one(conn)
        .await?;
    Ok(())
}

async fn event_scan_upper_bound(
    conn: &mut PgConnection,
    user_id: &str,
    cursor: i64,
) -> Result<i64, ApiError> {
    Ok(query_scalar::<Postgres, i64>(
        "SELECT COALESCE(MAX(sequence), $2) FROM wallpaper_sync_events WHERE user_id = $1",
    )
    .bind(user_id)
    .bind(cursor)
    .fetch_one(conn)
    .await?
    .max(cursor))
}

pub(crate) async fn ack_event(
    State(state): State<AppState>,
    Extension(user): Extension<AuthUser>,
    headers: HeaderMap,
    Query(q): Query<DeviceQuery>,
    RoutePath(event_id): RoutePath<Uuid>,
    Json(req): Json<AckEventRequest>,
) -> Result<Json<AckEventResponse>, ApiError> {
    let device_id = auth_device(
        &state,
        &user.id,
        &headers,
        q.device_id.as_deref(),
        req.device_id.as_deref(),
    )
    .await?;
    let transfer_state = req.transfer_state.trim();
    let apply_state = req.apply_state.trim();
    validate_length("transferState", transfer_state, 1, 64)?;
    validate_length("applyState", apply_state, 1, 64)?;
    let reason = req
        .reason
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty());
    if let Some(reason) = &reason {
        validate_length("reason", reason, 1, 512)?;
    }

    let exists = query_scalar::<Postgres, bool>(
        "SELECT EXISTS(SELECT 1 FROM wallpaper_sync_events WHERE user_id = $1 AND event_id = $2)",
    )
    .bind(&user.id)
    .bind(event_id)
    .fetch_one(&state.db)
    .await?;
    if !exists {
        return Err(ApiError::NotFound);
    }

    let updated_at = query_scalar::<Postgres, DateTime<Utc>>(
        "INSERT INTO wallpaper_sync_acks \
         (user_id, event_id, device_id, transfer_state, reused_local, apply_state, reason) \
         VALUES ($1, $2, $3, $4, $5, $6, $7) \
         ON CONFLICT (user_id, event_id, device_id) DO UPDATE SET \
           transfer_state = EXCLUDED.transfer_state, reused_local = EXCLUDED.reused_local, \
           apply_state = EXCLUDED.apply_state, reason = EXCLUDED.reason, updated_at = now() \
         RETURNING updated_at",
    )
    .bind(&user.id)
    .bind(event_id)
    .bind(&device_id)
    .bind(transfer_state)
    .bind(req.reused_local)
    .bind(apply_state)
    .bind(&reason)
    .fetch_one(&state.db)
    .await?;

    if matches!(transfer_state, "received_verified" | "reused_local")
        && let Err(error) =
            crate::wallpaper_sync_blobs::burn_delivered_event_blobs(&state, &user.id, event_id)
                .await
    {
        tracing::warn!(?error, user_id = %user.id, %event_id, "burn-after-reading blob cleanup failed");
    }

    Ok(Json(AckEventResponse {
        event_id,
        device_id,
        transfer_state: transfer_state.to_owned(),
        reused_local: req.reused_local,
        apply_state: apply_state.to_owned(),
        reason,
        updated_at,
    }))
}

pub(crate) async fn auth_device(
    state: &AppState,
    user_id: &str,
    headers: &HeaderMap,
    query_device_id: Option<&str>,
    body_device_id: Option<&str>,
) -> Result<String, ApiError> {
    let device_id = extract_device_id(headers, query_device_id, body_device_id)?;
    let (entitled, active_device) =
        check_entitled_active_device(&state.db, user_id, &device_id).await?;
    if !active_device {
        return Err(ApiError::Forbidden(
            "device is not registered or was revoked".to_owned(),
        ));
    }
    if !entitled {
        return Err(ApiError::PaymentRequired);
    }
    Ok(device_id)
}

pub(crate) async fn touch_device(
    conn: &mut PgConnection,
    user_id: &str,
    device_id: &str,
) -> Result<(), ApiError> {
    query(
        "UPDATE devices SET last_seen_at = now() \
         WHERE user_id = $1 AND device_id = $2 \
           AND last_seen_at < now() - interval '5 minutes'",
    )
    .bind(user_id)
    .bind(device_id)
    .execute(conn)
    .await?;
    Ok(())
}

pub(crate) fn extract_device_id(
    headers: &HeaderMap,
    query_device_id: Option<&str>,
    body_device_id: Option<&str>,
) -> Result<String, ApiError> {
    let header = headers.get(DEVICE_ID_HEADER).and_then(|v| v.to_str().ok());
    let mut chosen: Option<&str> = None;
    for candidate in [header, query_device_id, body_device_id]
        .into_iter()
        .flatten()
        .map(str::trim)
        .filter(|v| !v.is_empty())
    {
        if chosen.is_some_and(|prev| prev != candidate) {
            return Err(ApiError::BadRequest("conflicting deviceId values".into()));
        }
        chosen = Some(candidate);
    }
    let device_id = chosen.ok_or_else(|| {
        ApiError::BadRequest("X-Still-Device-Id header or deviceId query param is required".into())
    })?;
    validate_length("deviceId", device_id, 1, 128)?;
    Ok(device_id.to_owned())
}

pub(crate) fn validate_target_mode(mode: &str) -> Result<(), ApiError> {
    if matches!(
        mode,
        "all_authorized" | "selected_devices" | "device_groups"
    ) {
        Ok(())
    } else {
        Err(ApiError::BadRequest(
            "targetMode must be all_authorized, selected_devices, or device_groups".into(),
        ))
    }
}

pub(crate) fn validate_id_list(
    field: &str,
    items: &[String],
    max_len: usize,
) -> Result<Vec<String>, ApiError> {
    if items.len() > max_len {
        return Err(ApiError::BadRequest(format!(
            "{field} may contain at most {max_len} items"
        )));
    }
    let mut seen = HashSet::with_capacity(items.len());
    let mut cleaned = Vec::with_capacity(items.len());
    for item in items {
        let trimmed = item.trim();
        validate_length(field, trimmed, 1, 128)?;
        if seen.insert(trimmed) {
            cleaned.push(trimmed.to_owned());
        }
    }
    Ok(cleaned)
}

fn sync_event_from_row(row: &PgRow) -> SyncEventResponse {
    let list = |col| serde_json::from_value(row.get::<Value, _>(col)).unwrap_or_default();
    SyncEventResponse {
        sequence: row.get("sequence"),
        event_id: row.get("event_id"),
        origin_device_id: row.get("origin_device_id"),
        intent: row.get("intent"),
        target_mode: row.get("target_mode"),
        target_device_ids: list("target_device_ids"),
        target_group_ids: list("target_group_ids"),
        payload: row.get("payload"),
        sent_at: row.get("sent_at"),
        expires_at: row.get("expires_at"),
        created_at: row.get("created_at"),
    }
}

#[cfg(test)]
#[path = "wallpaper_sync_concurrency_tests.rs"]
mod concurrency_tests;
