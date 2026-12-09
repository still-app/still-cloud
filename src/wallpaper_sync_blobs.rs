use std::{
    collections::{BTreeMap, HashSet},
    fs::{self, File, OpenOptions},
    future::poll_fn,
    io::{BufWriter, Read, Write},
    path::{Path, PathBuf},
    pin::Pin,
};

use axum::{
    Json,
    body::{Body, Bytes, HttpBody},
    extract::{Extension, Path as RoutePath, Query, State},
    http::{
        HeaderMap, HeaderValue, StatusCode,
        header::{CACHE_CONTROL, CONTENT_LENGTH, CONTENT_TYPE},
    },
    response::Response,
};
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx_core::{
    ext::async_stream::TryAsyncStream, query::query, query_scalar::query_scalar, row::Row,
};
use sqlx_postgres::{PgPool, Postgres};
use tokio::sync::mpsc;
use tracing::warn;
use uuid::Uuid;

use crate::{
    ApiError, AppState, AuthUser,
    r2_storage::R2Storage,
    wallpaper_sync::{DeviceQuery, auth_device, touch_device},
};

pub(crate) const MAX_BLOB_BYTES: usize = 25 * 1024 * 1024;
const PRESIGN_TTL_SECONDS: u64 = 300;
const STREAM_CHUNK_BYTES: usize = 64 * 1024;
const STREAM_CHANNEL_CAPACITY: usize = 4;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct BlobResponse {
    sha256: String,
    mime_type: String,
    byte_size: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PresignUploadRequest {
    mime_type: String,
    byte_size: i64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PresignUploadResponse {
    already_exists: bool,
    sha256: String,
    mime_type: String,
    byte_size: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    upload_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    method: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    headers: Option<BTreeMap<String, String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    expires_in_seconds: Option<u64>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PresignDownloadResponse {
    sha256: String,
    download_url: String,
    mime_type: String,
    byte_size: i64,
    expires_in_seconds: u64,
}

/// RAII staging handle for an uploaded blob temporary file. Unlinks the temp
/// file on drop unless [`StagedBlob::commit`] atomically moved it into place.
struct StagedBlob {
    path: PathBuf,
    byte_size: i64,
    committed: bool,
}

impl StagedBlob {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            byte_size: 0,
            committed: false,
        }
    }

    async fn commit(mut self, destination: PathBuf) -> Result<(), ApiError> {
        let source = self.path.clone();
        tokio::task::spawn_blocking(move || fs::rename(&source, &destination))
            .await
            .map_err(|error| ApiError::Internal(error.to_string()))?
            .map_err(|error| ApiError::Internal(error.to_string()))?;
        self.committed = true;
        Ok(())
    }
}

impl Drop for StagedBlob {
    fn drop(&mut self) {
        if !self.committed {
            let _ = fs::remove_file(&self.path);
        }
    }
}

pub(crate) async fn blob_exists(
    State(state): State<AppState>,
    Extension(user): Extension<AuthUser>,
    headers: HeaderMap,
    Query(query_params): Query<DeviceQuery>,
    RoutePath(sha256): RoutePath<String>,
) -> Result<Response, ApiError> {
    auth_device(
        &state,
        &user.id,
        &headers,
        query_params.device_id.as_deref(),
        None,
    )
    .await?;
    let sha256 = validate_sha256(&sha256)?;

    let row = query(
        "SELECT mime_type, byte_size, storage_backend FROM wallpaper_sync_blobs \
         WHERE user_id = $1 AND sha256 = $2 \
           AND (expires_at IS NULL OR expires_at > now())",
    )
    .bind(&user.id)
    .bind(&sha256)
    .fetch_optional(&state.db)
    .await?
    .ok_or(ApiError::NotFound)?;

    let backend: String = row.get("storage_backend");
    if backend == "r2" {
        let r2 = state.r2.as_ref().ok_or(ApiError::NotFound)?;
        let key = R2Storage::object_key(&user.id, &sha256);
        let exists = r2
            .head_object(&key)
            .await
            .map_err(|error| ApiError::Internal(error.to_string()))?
            .is_some();
        if !exists {
            return Err(ApiError::NotFound);
        }
    } else {
        let path = blob_path(&state.blob_dir, &user.id, &sha256);
        if !file_exists(path).await? {
            return Err(ApiError::NotFound);
        }
    }

    let mime_type: String = row.get("mime_type");
    let byte_size: i64 = row.get("byte_size");
    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, mime_type)
        .header(CONTENT_LENGTH, byte_size.to_string())
        .body(Body::empty())
        .map_err(|error| ApiError::Internal(error.to_string()))
}

fn blob_expires_at(ttl_hours: i64) -> Option<DateTime<Utc>> {
    (ttl_hours > 0).then(|| Utc::now() + Duration::hours(ttl_hours))
}

pub(crate) async fn presign_upload_blob(
    State(state): State<AppState>,
    Extension(user): Extension<AuthUser>,
    headers: HeaderMap,
    Query(query_params): Query<DeviceQuery>,
    RoutePath(sha256): RoutePath<String>,
    Json(req): Json<PresignUploadRequest>,
) -> Result<Json<PresignUploadResponse>, ApiError> {
    let device_id = auth_device(
        &state,
        &user.id,
        &headers,
        query_params.device_id.as_deref(),
        None,
    )
    .await?;
    let r2 = state.r2.as_ref().ok_or(ApiError::NotFound)?;
    let sha256 = validate_sha256(&sha256)?;
    let mime_type = normalize_mime_type(&req.mime_type)?;
    if req.byte_size <= 0 || req.byte_size as usize > MAX_BLOB_BYTES {
        return Err(ApiError::PayloadTooLarge(format!(
            "blob exceeds {MAX_BLOB_BYTES} bytes"
        )));
    }
    if state.max_user_blob_quota_bytes <= 0 {
        return Err(ApiError::QuotaExceeded(
            "wallpaper image blob storage is disabled on this server".to_owned(),
        ));
    }
    if req.byte_size > state.max_user_blob_quota_bytes {
        return Err(ApiError::QuotaExceeded(format!(
            "user wallpaper sync blob quota of {} bytes exceeded",
            state.max_user_blob_quota_bytes
        )));
    }

    let object_key = R2Storage::object_key(&user.id, &sha256);
    let existing = query(
        "SELECT mime_type, byte_size, storage_backend FROM wallpaper_sync_blobs \
         WHERE user_id = $1 AND sha256 = $2 \
           AND (expires_at IS NULL OR expires_at > now())",
    )
    .bind(&user.id)
    .bind(&sha256)
    .fetch_optional(&state.db)
    .await?;

    if let Some(row) = existing
        && row.get::<String, _>("storage_backend") == "r2"
        && r2
            .head_object(&object_key)
            .await
            .map_err(|error| ApiError::Internal(error.to_string()))?
            .is_some()
    {
        let refreshed_expiry = blob_expires_at(state.blob_ttl_hours);
        let mut tx = state.db.begin().await?;
        query("UPDATE wallpaper_sync_blobs SET expires_at = $3 WHERE user_id = $1 AND sha256 = $2")
            .bind(&user.id)
            .bind(&sha256)
            .bind(refreshed_expiry)
            .execute(&mut *tx)
            .await?;
        touch_device(&mut tx, &user.id, &device_id).await?;
        tx.commit().await?;
        return Ok(Json(PresignUploadResponse {
            already_exists: true,
            sha256,
            mime_type: row.get("mime_type"),
            byte_size: row.get("byte_size"),
            upload_url: None,
            method: None,
            headers: None,
            expires_in_seconds: None,
        }));
    }

    let mut tx = state.db.begin().await?;
    query("SELECT id FROM cloud_users WHERE id = $1 FOR UPDATE")
        .bind(&user.id)
        .execute(&mut *tx)
        .await?;
    let evicted = evict_blobs_for_quota(
        &mut tx,
        &user.id,
        &sha256,
        req.byte_size,
        state.max_user_blob_quota_bytes,
    )
    .await?;
    tx.commit().await?;
    remove_evicted_blobs(&state.blob_dir, Some(r2), &user.id, &evicted).await;

    let presigned = r2.presign_put(
        &object_key,
        mime_type,
        req.byte_size as u64,
        PRESIGN_TTL_SECONDS,
        Utc::now(),
    );
    Ok(Json(PresignUploadResponse {
        already_exists: false,
        sha256,
        mime_type: mime_type.to_owned(),
        byte_size: req.byte_size,
        upload_url: Some(presigned.url),
        method: Some("PUT"),
        headers: Some(presigned.headers),
        expires_in_seconds: Some(presigned.expires_in_seconds),
    }))
}

pub(crate) async fn confirm_upload_blob(
    State(state): State<AppState>,
    Extension(user): Extension<AuthUser>,
    headers: HeaderMap,
    Query(query_params): Query<DeviceQuery>,
    RoutePath(sha256): RoutePath<String>,
    Json(req): Json<PresignUploadRequest>,
) -> Result<(StatusCode, Json<BlobResponse>), ApiError> {
    let device_id = auth_device(
        &state,
        &user.id,
        &headers,
        query_params.device_id.as_deref(),
        None,
    )
    .await?;
    let r2 = state.r2.as_ref().ok_or(ApiError::NotFound)?;
    let sha256 = validate_sha256(&sha256)?;
    let mime_type = normalize_mime_type(&req.mime_type)?;
    if req.byte_size <= 0 || req.byte_size as usize > MAX_BLOB_BYTES {
        return Err(ApiError::PayloadTooLarge(format!(
            "blob exceeds {MAX_BLOB_BYTES} bytes"
        )));
    }
    if state.max_user_blob_quota_bytes <= 0 || req.byte_size > state.max_user_blob_quota_bytes {
        return Err(ApiError::QuotaExceeded(format!(
            "user wallpaper sync blob quota of {} bytes exceeded",
            state.max_user_blob_quota_bytes
        )));
    }

    let object_key = R2Storage::object_key(&user.id, &sha256);
    let actual_size = r2
        .head_object(&object_key)
        .await
        .map_err(|error| ApiError::Internal(error.to_string()))?
        .ok_or_else(|| {
            ApiError::BadRequest("uploaded object not found in relay storage".to_owned())
        })?;
    if actual_size == 0
        || actual_size as usize > MAX_BLOB_BYTES
        || actual_size as i64 != req.byte_size
    {
        let _ = r2.delete_object(&object_key).await;
        return Err(ApiError::BadRequest(
            "uploaded object size does not match declared byteSize".to_owned(),
        ));
    }

    let expires_at = blob_expires_at(state.blob_ttl_hours);
    let mut tx = state.db.begin().await?;
    query("SELECT id FROM cloud_users WHERE id = $1 FOR UPDATE")
        .bind(&user.id)
        .execute(&mut *tx)
        .await?;
    let evicted = evict_blobs_for_quota(
        &mut tx,
        &user.id,
        &sha256,
        req.byte_size,
        state.max_user_blob_quota_bytes,
    )
    .await?;
    query(
        "INSERT INTO wallpaper_sync_blobs \
         (user_id, sha256, mime_type, byte_size, expires_at, storage_backend) \
         VALUES ($1, $2, $3, $4, $5, 'r2') \
         ON CONFLICT (user_id, sha256) DO UPDATE \
           SET mime_type = EXCLUDED.mime_type, \
               byte_size = EXCLUDED.byte_size, \
               expires_at = EXCLUDED.expires_at, \
               storage_backend = 'r2'",
    )
    .bind(&user.id)
    .bind(&sha256)
    .bind(mime_type)
    .bind(req.byte_size)
    .bind(expires_at)
    .execute(&mut *tx)
    .await?;
    touch_device(&mut tx, &user.id, &device_id).await?;
    tx.commit().await?;
    remove_evicted_blobs(&state.blob_dir, Some(r2), &user.id, &evicted).await;

    Ok((
        StatusCode::CREATED,
        Json(BlobResponse {
            sha256,
            mime_type: mime_type.to_owned(),
            byte_size: req.byte_size,
        }),
    ))
}

pub(crate) async fn presign_download_blob(
    State(state): State<AppState>,
    Extension(user): Extension<AuthUser>,
    headers: HeaderMap,
    Query(query_params): Query<DeviceQuery>,
    RoutePath(sha256): RoutePath<String>,
) -> Result<Json<PresignDownloadResponse>, ApiError> {
    auth_device(
        &state,
        &user.id,
        &headers,
        query_params.device_id.as_deref(),
        None,
    )
    .await?;
    let r2 = state.r2.as_ref().ok_or(ApiError::NotFound)?;
    let sha256 = validate_sha256(&sha256)?;
    let row = query(
        "SELECT mime_type, byte_size FROM wallpaper_sync_blobs \
         WHERE user_id = $1 AND sha256 = $2 AND storage_backend = 'r2' \
           AND (expires_at IS NULL OR expires_at > now())",
    )
    .bind(&user.id)
    .bind(&sha256)
    .fetch_optional(&state.db)
    .await?
    .ok_or(ApiError::NotFound)?;

    let object_key = R2Storage::object_key(&user.id, &sha256);
    let download_url = r2.presign_get(&object_key, PRESIGN_TTL_SECONDS, Utc::now());
    Ok(Json(PresignDownloadResponse {
        sha256,
        download_url,
        mime_type: row.get("mime_type"),
        byte_size: row.get("byte_size"),
        expires_in_seconds: PRESIGN_TTL_SECONDS,
    }))
}

pub(crate) fn extract_payload_blob_shas(payload: &serde_json::Value) -> HashSet<String> {
    let mut shas = HashSet::new();
    if let Some(items) = payload.get("items").and_then(|v| v.as_array()) {
        for item in items {
            if let Some(sha) = item.get("sha256").and_then(|v| v.as_str())
                && sha.len() == 64
            {
                shas.insert(sha.to_ascii_lowercase());
            }
            if let Some(csha) = item
                .get("e2ee")
                .and_then(|e| e.get("cipherSha256"))
                .and_then(|v| v.as_str())
                && csha.len() == 64
            {
                shas.insert(csha.to_ascii_lowercase());
            }
        }
    }
    shas
}

pub(crate) async fn evict_blobs_for_quota(
    tx: &mut sqlx_core::transaction::Transaction<'_, Postgres>,
    user_id: &str,
    incoming_sha: &str,
    incoming_bytes: i64,
    quota_bytes: i64,
) -> Result<Vec<(String, String)>, ApiError> {
    if incoming_bytes > quota_bytes {
        return Err(ApiError::QuotaExceeded(format!(
            "user wallpaper sync blob quota of {quota_bytes} bytes exceeded"
        )));
    }

    // First remove already-expired blobs for this user so they never count against quota.
    let expired_rows = query(
        "DELETE FROM wallpaper_sync_blobs \
         WHERE user_id = $1 AND sha256 <> $2 \
           AND expires_at IS NOT NULL AND expires_at <= now() \
         RETURNING sha256, storage_backend",
    )
    .bind(user_id)
    .bind(incoming_sha)
    .fetch_all(&mut **tx)
    .await?;
    let mut evicted: Vec<(String, String)> = expired_rows
        .into_iter()
        .map(|row| (row.get("sha256"), row.get("storage_backend")))
        .collect();

    let used_bytes = query_scalar::<Postgres, i64>(
        "SELECT COALESCE(SUM(byte_size), 0)::BIGINT \
         FROM wallpaper_sync_blobs WHERE user_id = $1 AND sha256 <> $2",
    )
    .bind(user_id)
    .bind(incoming_sha)
    .fetch_one(&mut **tx)
    .await?;

    if used_bytes.saturating_add(incoming_bytes) <= quota_bytes {
        return Ok(evicted);
    }

    // Rolling pool eviction: evict oldest unreferenced blobs first, and if
    // the rolling pool is still over quota (e.g. an offline peer left older
    // events un-acked), fall back to oldest blobs FIFO so sync never deadlocks.
    let candidates = query(
        "SELECT b.sha256, b.byte_size, b.storage_backend, \
                EXISTS ( \
                  SELECT 1 \
                  FROM wallpaper_sync_events e, \
                       jsonb_array_elements(COALESCE(e.payload->'items', '[]'::jsonb)) AS item \
                  WHERE e.user_id = $1 \
                    AND e.expires_at > now() \
                    AND (lower(item->>'sha256') = b.sha256 \
                         OR lower(item->'e2ee'->>'cipherSha256') = b.sha256) \
                ) AS is_referenced \
         FROM wallpaper_sync_blobs b \
         WHERE b.user_id = $1 AND b.sha256 <> $2 \
         ORDER BY is_referenced ASC, b.created_at ASC, b.sha256 ASC",
    )
    .bind(user_id)
    .bind(incoming_sha)
    .fetch_all(&mut **tx)
    .await?;
    let candidate_pairs: Vec<(String, i64)> = candidates
        .iter()
        .map(|row| {
            (
                row.get::<String, _>("sha256"),
                row.get::<i64, _>("byte_size"),
            )
        })
        .collect();
    let Some(victims) =
        select_eviction_victims(&candidate_pairs, used_bytes, incoming_bytes, quota_bytes)
    else {
        return Err(ApiError::QuotaExceeded(format!(
            "user wallpaper sync blob quota of {quota_bytes} bytes exceeded"
        )));
    };
    if !victims.is_empty() {
        let victim_set: HashSet<&str> = victims.iter().map(String::as_str).collect();
        for row in &candidates {
            let sha: String = row.get("sha256");
            if victim_set.contains(sha.as_str()) {
                evicted.push((sha, row.get("storage_backend")));
            }
        }
        query("DELETE FROM wallpaper_sync_blobs WHERE user_id = $1 AND sha256 = ANY($2)")
            .bind(user_id)
            .bind(&victims)
            .execute(&mut **tx)
            .await?;
    }
    Ok(evicted)
}

pub(crate) async fn remove_evicted_blobs(
    blob_dir: &Path,
    r2: Option<&R2Storage>,
    user_id: &str,
    evicted: &[(String, String)],
) {
    let mut local_shas = Vec::new();
    for (sha, backend) in evicted {
        if backend == "r2" {
            if let Some(storage) = r2 {
                let key = R2Storage::object_key(user_id, sha);
                if let Err(error) = storage.delete_object(&key).await {
                    warn!(%error, user_id, sha = %sha, "failed to delete evicted R2 relay blob");
                }
            }
        } else {
            local_shas.push(sha.clone());
        }
    }
    if !local_shas.is_empty() {
        remove_blob_files(blob_dir, user_id, &local_shas).await;
    }
}

pub(crate) async fn purge_expired_blobs(
    db: &PgPool,
    blob_dir: &Path,
    r2: Option<&R2Storage>,
) -> Result<u64, sqlx_core::error::Error> {
    let rows = query(
        "DELETE FROM wallpaper_sync_blobs \
         WHERE expires_at IS NOT NULL AND expires_at <= now() \
         RETURNING user_id, sha256, storage_backend",
    )
    .fetch_all(db)
    .await?;
    let count = rows.len() as u64;
    for row in rows {
        let user_id: String = row.get("user_id");
        let sha: String = row.get("sha256");
        let backend: String = row.get("storage_backend");
        if backend == "r2" {
            if let Some(storage) = r2 {
                let key = R2Storage::object_key(&user_id, &sha);
                if let Err(error) = storage.delete_object(&key).await {
                    warn!(%error, %user_id, %sha, "failed to delete expired R2 relay blob");
                }
            }
        } else {
            remove_blob_files(blob_dir, &user_id, &[sha]).await;
        }
    }
    Ok(count)
}

/// Immediately deletes ephemeral relay blobs once every active intended target
/// device has confirmed delivery for `event_id` and no other unexpired event
/// still references the same blob hash.
pub(crate) async fn burn_delivered_event_blobs(
    state: &AppState,
    user_id: &str,
    event_id: Uuid,
) -> Result<u64, ApiError> {
    let mut tx = state.db.begin().await?;
    query("SELECT id FROM cloud_users WHERE id = $1 FOR UPDATE")
        .bind(user_id)
        .execute(&mut *tx)
        .await?;

    let Some(event_row) = query(
        "SELECT origin_device_id, target_mode, target_device_ids, target_group_ids, payload \
         FROM wallpaper_sync_events \
         WHERE user_id = $1 AND event_id = $2",
    )
    .bind(user_id)
    .bind(event_id)
    .fetch_optional(&mut *tx)
    .await?
    else {
        tx.commit().await?;
        return Ok(0);
    };

    let origin_device_id: String = event_row.get("origin_device_id");
    let target_mode: String = event_row.get("target_mode");
    let target_device_ids: serde_json::Value = event_row.get("target_device_ids");
    let target_group_ids: serde_json::Value = event_row.get("target_group_ids");
    let payload: serde_json::Value = event_row.get("payload");

    let shas = extract_payload_blob_shas(&payload);
    if shas.is_empty() {
        tx.commit().await?;
        return Ok(0);
    }

    let pending_targets = query_scalar::<Postgres, i64>(
        "SELECT COUNT(*) FROM devices d \
         WHERE d.user_id = $1 \
           AND d.revoked_at IS NULL \
           AND d.device_id <> $2 \
           AND ( \
             $3 = 'all_authorized' \
             OR ($3 = 'selected_devices' AND $4::jsonb @> to_jsonb(ARRAY[d.device_id::text])) \
             OR ($3 = 'device_groups' AND EXISTS ( \
               SELECT 1 FROM wallpaper_sync_groups g \
               WHERE g.user_id = $1 \
                 AND g.device_ids @> to_jsonb(ARRAY[d.device_id::text]) \
                 AND $5::jsonb @> to_jsonb(ARRAY[g.group_id]) \
             )) \
           ) \
           AND NOT EXISTS ( \
             SELECT 1 FROM wallpaper_sync_acks a \
             WHERE a.user_id = $1 AND a.event_id = $6 AND a.device_id = d.device_id \
               AND a.transfer_state IN ('received_verified', 'reused_local') \
           )",
    )
    .bind(user_id)
    .bind(&origin_device_id)
    .bind(&target_mode)
    .bind(&target_device_ids)
    .bind(&target_group_ids)
    .bind(event_id)
    .fetch_one(&mut *tx)
    .await?;
    if pending_targets > 0 {
        tx.commit().await?;
        return Ok(0);
    }

    let sha_list: Vec<String> = shas.into_iter().collect();
    let deleted_rows = query(
        "DELETE FROM wallpaper_sync_blobs b \
         WHERE b.user_id = $1 \
           AND b.sha256 = ANY($2) \
           AND b.expires_at IS NOT NULL \
           AND NOT EXISTS ( \
             SELECT 1 \
             FROM wallpaper_sync_events e, \
                  jsonb_array_elements(COALESCE(e.payload->'items', '[]'::jsonb)) AS item \
             WHERE e.user_id = $1 \
               AND e.event_id <> $3 \
               AND e.expires_at > now() \
               AND (lower(item->>'sha256') = b.sha256 \
                    OR lower(item->'e2ee'->>'cipherSha256') = b.sha256) \
           ) \
         RETURNING b.sha256, b.storage_backend",
    )
    .bind(user_id)
    .bind(&sha_list)
    .bind(event_id)
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;

    let burned: Vec<(String, String)> = deleted_rows
        .into_iter()
        .map(|row| (row.get("sha256"), row.get("storage_backend")))
        .collect();
    let count = burned.len() as u64;
    if !burned.is_empty() {
        remove_evicted_blobs(&state.blob_dir, state.r2.as_deref(), user_id, &burned).await;
    }
    Ok(count)
}

pub(crate) async fn upload_blob(
    State(state): State<AppState>,
    Extension(user): Extension<AuthUser>,
    headers: HeaderMap,
    Query(query_params): Query<DeviceQuery>,
    RoutePath(sha256): RoutePath<String>,
    body: Body,
) -> Result<(StatusCode, Json<BlobResponse>), ApiError> {
    let device_id = auth_device(
        &state,
        &user.id,
        &headers,
        query_params.device_id.as_deref(),
        None,
    )
    .await?;
    let sha256 = validate_sha256(&sha256)?;
    let mime_type = validate_mime_type(&headers)?;

    if state.max_user_blob_quota_bytes <= 0 {
        return Err(ApiError::QuotaExceeded(
            "wallpaper image blob storage is disabled on this server (metadata-only sync)"
                .to_owned(),
        ));
    }
    if let Some(content_length) = headers
        .get(CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse::<i64>().ok())
        && content_length > state.max_user_blob_quota_bytes
    {
        // Drain bounded authenticated bodies up to MAX_BLOB_BYTES in memory so
        // HTTP/1.1 clients receive the 413 JSON response cleanly instead of a
        // mid-write TCP RST / Broken pipe while streaming the payload.
        if content_length <= MAX_BLOB_BYTES as i64 {
            drain_body(body, MAX_BLOB_BYTES).await;
        }
        return Err(ApiError::QuotaExceeded(format!(
            "user wallpaper sync blob quota of {} bytes exceeded",
            state.max_user_blob_quota_bytes
        )));
    }

    // Stream request body directly to a staged temp file while computing
    // SHA-256 incrementally, BEFORE acquiring any PostgreSQL row lock.
    let parent_dir = user_blob_dir(&state.blob_dir, &user.id);
    let staged = stage_upload_body(parent_dir, &sha256, body, MAX_BLOB_BYTES).await?;
    let byte_size = staged.byte_size;
    let path = blob_path(&state.blob_dir, &user.id, &sha256);

    let mut tx = state.db.begin().await?;
    query("SELECT id FROM cloud_users WHERE id = $1 FOR UPDATE")
        .bind(&user.id)
        .execute(&mut *tx)
        .await?;

    let existing = query(
        "SELECT mime_type, byte_size, storage_backend FROM wallpaper_sync_blobs \
         WHERE user_id = $1 AND sha256 = $2 \
           AND (expires_at IS NULL OR expires_at > now())",
    )
    .bind(&user.id)
    .bind(&sha256)
    .fetch_optional(&mut *tx)
    .await?;

    if let Some(row) = existing
        && row.get::<String, _>("storage_backend") == "local"
        && file_exists(path.clone()).await?
    {
        drop(staged);
        let refreshed_expiry = blob_expires_at(state.blob_ttl_hours);
        query("UPDATE wallpaper_sync_blobs SET expires_at = $3 WHERE user_id = $1 AND sha256 = $2")
            .bind(&user.id)
            .bind(&sha256)
            .bind(refreshed_expiry)
            .execute(&mut *tx)
            .await?;
        touch_device(&mut tx, &user.id, &device_id).await?;
        tx.commit().await?;
        return Ok((
            StatusCode::OK,
            Json(BlobResponse {
                sha256,
                mime_type: row.get("mime_type"),
                byte_size: row.get("byte_size"),
            }),
        ));
    }

    let evicted = evict_blobs_for_quota(
        &mut tx,
        &user.id,
        &sha256,
        byte_size,
        state.max_user_blob_quota_bytes,
    )
    .await?;

    let expires_at = blob_expires_at(state.blob_ttl_hours);
    staged.commit(path.clone()).await?;
    let db_result: Result<(), ApiError> = async {
        query(
            "INSERT INTO wallpaper_sync_blobs \
             (user_id, sha256, mime_type, byte_size, expires_at, storage_backend) \
             VALUES ($1, $2, $3, $4, $5, 'local') \
             ON CONFLICT (user_id, sha256) DO UPDATE \
               SET mime_type = EXCLUDED.mime_type, \
                   byte_size = EXCLUDED.byte_size, \
                   expires_at = EXCLUDED.expires_at, \
                   storage_backend = 'local'",
        )
        .bind(&user.id)
        .bind(&sha256)
        .bind(mime_type)
        .bind(byte_size)
        .bind(expires_at)
        .execute(&mut *tx)
        .await?;
        touch_device(&mut tx, &user.id, &device_id).await?;
        tx.commit().await?;
        Ok(())
    }
    .await;
    if let Err(err) = db_result {
        let _ = fs::remove_file(&path);
        return Err(err);
    }

    if !evicted.is_empty() {
        remove_evicted_blobs(&state.blob_dir, state.r2.as_deref(), &user.id, &evicted).await;
    }

    Ok((
        StatusCode::CREATED,
        Json(BlobResponse {
            sha256,
            mime_type: mime_type.to_owned(),
            byte_size,
        }),
    ))
}

pub(crate) async fn download_blob(
    State(state): State<AppState>,
    Extension(user): Extension<AuthUser>,
    headers: HeaderMap,
    Query(query_params): Query<DeviceQuery>,
    RoutePath(sha256): RoutePath<String>,
) -> Result<Response, ApiError> {
    auth_device(
        &state,
        &user.id,
        &headers,
        query_params.device_id.as_deref(),
        None,
    )
    .await?;
    let sha256 = validate_sha256(&sha256)?;

    let row = query(
        "SELECT mime_type FROM wallpaper_sync_blobs \
         WHERE user_id = $1 AND sha256 = $2 \
           AND (expires_at IS NULL OR expires_at > now())",
    )
    .bind(&user.id)
    .bind(&sha256)
    .fetch_optional(&state.db)
    .await?
    .ok_or(ApiError::NotFound)?;

    let (byte_size, body) = open_blob_stream(blob_path(&state.blob_dir, &user.id, &sha256))
        .await?
        .ok_or(ApiError::NotFound)?;
    let mime_type: String = row.get("mime_type");

    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, mime_type)
        .header(CONTENT_LENGTH, byte_size.to_string())
        .header(
            CACHE_CONTROL,
            HeaderValue::from_static("private, immutable, max-age=86400"),
        )
        .header(
            "x-content-type-options",
            HeaderValue::from_static("nosniff"),
        )
        .body(body)
        .map_err(|error| ApiError::Internal(error.to_string()))
}

pub(crate) async fn purge_user_blobs(
    blob_dir: &Path,
    r2: Option<&R2Storage>,
    user_id: &str,
    r2_shas: &[String],
) {
    if let Some(storage) = r2 {
        for sha in r2_shas {
            let key = R2Storage::object_key(user_id, sha);
            if let Err(error) = storage.delete_object(&key).await {
                warn!(%error, user_id, %sha, "failed to purge user R2 relay blob");
            }
        }
    }
    let dir = user_blob_dir(blob_dir, user_id);
    let result = tokio::task::spawn_blocking(move || fs::remove_dir_all(&dir)).await;
    match result {
        Ok(Ok(())) => {}
        Ok(Err(error)) if error.kind() == std::io::ErrorKind::NotFound => {}
        Ok(Err(error)) => warn!(%error, user_id, "failed to purge user wallpaper sync blobs"),
        Err(error) => warn!(%error, user_id, "wallpaper sync blob purge task failed"),
    }
}

pub(crate) fn validate_sha256(value: &str) -> Result<String, ApiError> {
    if value.len() != 64 || !value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(ApiError::BadRequest(
            "sha256 must be a 64-character hex string".to_owned(),
        ));
    }
    Ok(value.to_ascii_lowercase())
}

pub(crate) fn select_eviction_victims(
    oldest_unreferenced: &[(String, i64)],
    used_bytes: i64,
    incoming_bytes: i64,
    quota_bytes: i64,
) -> Option<Vec<String>> {
    if incoming_bytes > quota_bytes {
        return None;
    }
    if used_bytes.saturating_add(incoming_bytes) <= quota_bytes {
        return Some(Vec::new());
    }
    let needed = used_bytes
        .saturating_add(incoming_bytes)
        .saturating_sub(quota_bytes);
    let mut freed: i64 = 0;
    let mut victims = Vec::new();
    for (sha, size) in oldest_unreferenced {
        if *size <= 0 {
            continue;
        }
        victims.push(sha.clone());
        freed = freed.saturating_add(*size);
        if freed >= needed {
            return Some(victims);
        }
    }
    None
}

async fn remove_blob_files(blob_dir: &Path, user_id: &str, shas: &[String]) {
    let paths: Vec<PathBuf> = shas
        .iter()
        .map(|sha| blob_path(blob_dir, user_id, sha))
        .collect();
    let user_id_owned = user_id.to_owned();
    let result = tokio::task::spawn_blocking(move || {
        for path in paths {
            match fs::remove_file(&path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    warn!(%error, user_id = %user_id_owned, path = %path.display(), "failed to remove evicted wallpaper sync blob")
                }
            }
        }
    })
    .await;
    if let Err(error) = result {
        warn!(%error, user_id, "wallpaper sync blob eviction cleanup task failed");
    }
}

pub(crate) fn validate_mime_type(headers: &HeaderMap) -> Result<&'static str, ApiError> {
    let raw = headers
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| ApiError::BadRequest("Content-Type header is required".to_owned()))?;
    normalize_mime_type(raw)
}

pub(crate) fn normalize_mime_type(raw: &str) -> Result<&'static str, ApiError> {
    match raw
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase()
        .as_str()
    {
        "image/jpeg" => Ok("image/jpeg"),
        "image/png" => Ok("image/png"),
        "image/webp" => Ok("image/webp"),
        "image/bmp" => Ok("image/bmp"),
        "application/octet-stream" => Ok("application/octet-stream"),
        _ => Err(ApiError::BadRequest(
            "Content-Type must be image/jpeg, image/png, image/webp, image/bmp, or application/octet-stream"
                .to_owned(),
        )),
    }
}

pub(crate) fn user_blob_dir(blob_dir: &Path, user_id: &str) -> PathBuf {
    let is_safe = !user_id.is_empty()
        && user_id.len() <= 128
        && user_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'));
    if is_safe {
        blob_dir.join(user_id)
    } else {
        blob_dir.join(format!(
            "u_{}",
            hex::encode(Sha256::digest(user_id.as_bytes()))
        ))
    }
}

pub(crate) fn blob_path(blob_dir: &Path, user_id: &str, sha256: &str) -> PathBuf {
    user_blob_dir(blob_dir, user_id).join(sha256)
}

async fn file_exists(path: PathBuf) -> Result<bool, ApiError> {
    tokio::task::spawn_blocking(move || path.is_file())
        .await
        .map_err(|error| ApiError::Internal(error.to_string()))
}

async fn drain_body(mut body: Body, max_bytes: usize) {
    let mut total = 0usize;
    while let Some(Ok(frame)) = poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await {
        if let Some(chunk) = frame.data_ref() {
            total = total.saturating_add(chunk.len());
            if total > max_bytes {
                break;
            }
        }
    }
}

async fn stage_upload_body(
    parent_dir: PathBuf,
    expected_sha256: &str,
    mut body: Body,
    max_bytes: usize,
) -> Result<StagedBlob, ApiError> {
    if body.size_hint().lower() > max_bytes as u64 {
        return Err(ApiError::PayloadTooLarge(format!(
            "blob exceeds {max_bytes} bytes"
        )));
    }

    let tmp_path = parent_dir.join(format!(".{expected_sha256}.{}.tmp", Uuid::new_v4()));
    let (tx, mut rx) = mpsc::channel::<Bytes>(STREAM_CHANNEL_CAPACITY);
    let writer_handle =
        tokio::task::spawn_blocking(move || -> std::io::Result<(StagedBlob, String)> {
            let staged = StagedBlob::new(tmp_path.clone());
            let mut writer: Option<BufWriter<File>> = None;
            let mut hasher = Sha256::new();
            while let Some(chunk) = rx.blocking_recv() {
                let out = match writer.as_mut() {
                    Some(out) => out,
                    None => {
                        fs::create_dir_all(&parent_dir)?;
                        let file = OpenOptions::new()
                            .write(true)
                            .create_new(true)
                            .open(&tmp_path)?;
                        writer.insert(BufWriter::with_capacity(STREAM_CHUNK_BYTES, file))
                    }
                };
                out.write_all(&chunk)?;
                hasher.update(&chunk);
            }
            if let Some(mut out) = writer {
                out.flush()?;
                drop(out);
            }
            Ok((staged, hex::encode(hasher.finalize())))
        });

    let mut total_bytes: usize = 0;
    let mut stream_err: Option<ApiError> = None;
    loop {
        let next = poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await;
        match next {
            Some(Ok(frame)) => {
                let Ok(chunk) = frame.into_data() else {
                    continue;
                };
                if chunk.is_empty() {
                    continue;
                }
                total_bytes = total_bytes.saturating_add(chunk.len());
                if total_bytes > max_bytes {
                    stream_err = Some(ApiError::PayloadTooLarge(format!(
                        "blob exceeds {max_bytes} bytes"
                    )));
                    break;
                }
                if tx.send(chunk).await.is_err() {
                    break;
                }
            }
            Some(Err(error)) => {
                stream_err = Some(ApiError::BadRequest(format!(
                    "failed to read blob body: {error}"
                )));
                break;
            }
            None => break,
        }
    }
    drop(tx);

    let writer_result = writer_handle
        .await
        .map_err(|error| ApiError::Internal(error.to_string()))?;
    if let Some(error) = stream_err {
        drop(writer_result);
        return Err(error);
    }

    let (mut staged, actual_sha256) =
        writer_result.map_err(|error| ApiError::Internal(error.to_string()))?;
    if total_bytes == 0 {
        return Err(ApiError::BadRequest(
            "blob body must not be empty".to_owned(),
        ));
    }
    if actual_sha256 != expected_sha256 {
        return Err(ApiError::BadRequest(
            "blob SHA-256 does not match path parameter".to_owned(),
        ));
    }
    staged.byte_size = total_bytes as i64;
    Ok(staged)
}

async fn open_blob_stream(path: PathBuf) -> Result<Option<(u64, Body)>, ApiError> {
    let opened = tokio::task::spawn_blocking(move || match File::open(&path) {
        Ok(file) => {
            let len = file.metadata()?.len();
            Ok(Some((file, len)))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    })
    .await
    .map_err(|error| ApiError::Internal(error.to_string()))?
    .map_err(|error| ApiError::Internal(error.to_string()))?;

    let Some((mut file, byte_size)) = opened else {
        return Ok(None);
    };

    let (tx, mut rx) = mpsc::channel::<std::io::Result<Bytes>>(STREAM_CHANNEL_CAPACITY);
    tokio::task::spawn_blocking(move || {
        let mut buffer = vec![0_u8; STREAM_CHUNK_BYTES];
        loop {
            match file.read(&mut buffer) {
                Ok(0) => break,
                Ok(count) => {
                    if tx
                        .blocking_send(Ok(Bytes::copy_from_slice(&buffer[..count])))
                        .is_err()
                    {
                        break;
                    }
                }
                Err(error) => {
                    let _ = tx.blocking_send(Err(error));
                    break;
                }
            }
        }
    });

    let stream = TryAsyncStream::new(move |yielder| async move {
        while let Some(chunk) = rx.recv().await {
            match chunk {
                Ok(bytes) => yielder.r#yield(bytes).await,
                Err(error) => return Err(sqlx_core::Error::Io(error)),
            }
        }
        Ok(())
    });
    Ok(Some((byte_size, Body::from_stream(stream))))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn chunked_body(chunks: Vec<Bytes>) -> Body {
        let stream = TryAsyncStream::new(move |yielder| async move {
            for chunk in chunks {
                yielder.r#yield(chunk).await;
            }
            Ok(())
        });
        Body::from_stream(stream)
    }

    async fn collect_body(mut body: Body) -> (Vec<u8>, usize) {
        let mut out = Vec::new();
        let mut frames = 0usize;
        while let Some(next) = poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await {
            let frame = next.expect("stream frame ok");
            if let Ok(data) = frame.into_data() {
                frames += 1;
                out.extend_from_slice(&data);
            }
        }
        (out, frames)
    }

    fn count_entries(dir: &Path) -> usize {
        fs::read_dir(dir)
            .map(|entries| entries.count())
            .unwrap_or(0)
    }

    #[tokio::test]
    async fn streaming_upload_commit_and_chunked_download_roundtrip() {
        let root = std::env::temp_dir().join(format!("still-blob-stream-ok-{}", Uuid::new_v4()));
        let payload: Vec<u8> = (0..(STREAM_CHUNK_BYTES * 3 + 1234))
            .map(|i| (i % 251) as u8)
            .collect();
        let expected_sha = hex::encode(Sha256::digest(&payload));

        let chunks: Vec<Bytes> = payload
            .chunks(19 * 1024)
            .map(Bytes::copy_from_slice)
            .collect();
        let staged = stage_upload_body(
            root.clone(),
            &expected_sha,
            chunked_body(chunks),
            MAX_BLOB_BYTES,
        )
        .await
        .unwrap();
        assert_eq!(staged.byte_size as usize, payload.len());
        let final_path = root.join(&expected_sha);
        staged.commit(final_path.clone()).await.unwrap();
        assert_eq!(count_entries(&root), 1);

        let (byte_size, body) = open_blob_stream(final_path).await.unwrap().unwrap();
        assert_eq!(byte_size as usize, payload.len());
        let (downloaded, frames) = collect_body(body).await;
        assert_eq!(downloaded, payload);
        assert!(
            frames >= 4,
            "expected 64 KiB streaming chunks, got {frames}"
        );

        assert!(
            open_blob_stream(root.join("missing"))
                .await
                .unwrap()
                .is_none()
        );
        let _ = fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn streaming_upload_rejects_empty_body_sha_mismatch_and_oversize_without_leaking_temp_files()
     {
        let root = std::env::temp_dir().join(format!("still-blob-stream-err-{}", Uuid::new_v4()));
        let dummy_sha = "a".repeat(64);

        // 1. Empty body -> BadRequest, no temp file left behind.
        let empty_err = stage_upload_body(root.clone(), &dummy_sha, Body::empty(), MAX_BLOB_BYTES)
            .await
            .err()
            .expect("empty body rejected");
        assert!(matches!(empty_err, ApiError::BadRequest(_)));
        assert_eq!(count_entries(&root), 0);

        // 2. SHA-256 mismatch -> BadRequest, RAII drop removes staged temp file.
        let mismatch_err = stage_upload_body(
            root.clone(),
            &dummy_sha,
            chunked_body(vec![
                Bytes::from_static(b"hello"),
                Bytes::from_static(b" world"),
            ]),
            MAX_BLOB_BYTES,
        )
        .await
        .err()
        .expect("sha mismatch rejected");
        assert!(matches!(mismatch_err, ApiError::BadRequest(_)));
        assert_eq!(count_entries(&root), 0);

        // 3. Exceeds MAX_BLOB_BYTES (25 MiB) streamed in 64 KiB chunks -> PayloadTooLarge + cleanup.
        let chunk = Bytes::from(vec![0x5a_u8; STREAM_CHUNK_BYTES]);
        let chunks_over_limit = (MAX_BLOB_BYTES / STREAM_CHUNK_BYTES) + 2;
        let oversize_stream = TryAsyncStream::new(move |yielder| async move {
            for _ in 0..chunks_over_limit {
                yielder.r#yield(chunk.clone()).await;
            }
            Ok(())
        });
        let oversize_err = stage_upload_body(
            root.clone(),
            &dummy_sha,
            Body::from_stream(oversize_stream),
            MAX_BLOB_BYTES,
        )
        .await
        .err()
        .expect("oversize body rejected");
        assert!(matches!(oversize_err, ApiError::PayloadTooLarge(_)));
        assert_eq!(count_entries(&root), 0);

        // 4. Uncommitted StagedBlob drops and cleans up automatically.
        let sample = Bytes::from_static(b"uncommitted-blob");
        let sample_sha = hex::encode(Sha256::digest(&sample));
        let staged = stage_upload_body(
            root.clone(),
            &sample_sha,
            Body::from(sample),
            MAX_BLOB_BYTES,
        )
        .await
        .unwrap();
        assert_eq!(count_entries(&root), 1);
        drop(staged);
        assert_eq!(count_entries(&root), 0);

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn validate_mime_type_accepts_bmp_and_standard_image_types() {
        for expected in ["image/jpeg", "image/png", "image/webp", "image/bmp"] {
            let mut headers = HeaderMap::new();
            headers.insert(CONTENT_TYPE, HeaderValue::from_str(expected).unwrap());
            assert_eq!(validate_mime_type(&headers).unwrap(), expected);
        }
        let mut bad = HeaderMap::new();
        bad.insert(CONTENT_TYPE, HeaderValue::from_static("image/svg+xml"));
        assert!(validate_mime_type(&bad).is_err());
    }

    #[tokio::test]
    async fn lru_eviction_plans_oldest_unreferenced_blobs_and_cleans_disk() {
        let candidates = vec![
            ("1".repeat(64), 400),
            ("2".repeat(64), 350),
            ("3".repeat(64), 500),
        ];
        // Under quota -> no evictions.
        assert_eq!(
            select_eviction_victims(&candidates, 600, 300, 1000),
            Some(vec![])
        );
        // Needs 450 freed -> evicts oldest two (400 + 350 = 750 >= 450).
        assert_eq!(
            select_eviction_victims(&candidates, 1250, 200, 1000),
            Some(vec!["1".repeat(64), "2".repeat(64)])
        );
        // Not enough unreferenced bytes -> returns None (QuotaExceeded, no partial delete).
        assert_eq!(select_eviction_victims(&candidates, 2000, 500, 1000), None);
        // Single blob larger than quota -> returns None.
        assert_eq!(select_eviction_victims(&candidates, 0, 1001, 1000), None);

        // Disk removal only unlinks evicted blobs, preserving kept blobs.
        let root = std::env::temp_dir().join(format!("still-blob-evict-{}", Uuid::new_v4()));
        let dir = user_blob_dir(&root, "user-evict");
        fs::create_dir_all(&dir).unwrap();
        let victim = "1".repeat(64);
        let keeper = "3".repeat(64);
        fs::write(blob_path(&root, "user-evict", &victim), b"old").unwrap();
        fs::write(blob_path(&root, "user-evict", &keeper), b"keep").unwrap();

        remove_blob_files(&root, "user-evict", std::slice::from_ref(&victim)).await;
        assert!(!blob_path(&root, "user-evict", &victim).exists());
        assert!(blob_path(&root, "user-evict", &keeper).is_file());
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn extract_payload_blob_shas_collects_plain_and_encrypted_hashes() {
        let plain = "A".repeat(64);
        let cipher = "B".repeat(64);
        let payload = serde_json::json!({
            "items": [
                {
                    "sha256": plain,
                    "e2ee": { "cipherSha256": cipher }
                },
                {
                    "sha256": "too-short",
                    "e2ee": { "cipherSha256": "also-invalid" }
                }
            ]
        });
        let extracted = extract_payload_blob_shas(&payload);
        assert_eq!(extracted.len(), 2);
        assert!(extracted.contains(&plain.to_ascii_lowercase()));
        assert!(extracted.contains(&cipher.to_ascii_lowercase()));
    }
}
