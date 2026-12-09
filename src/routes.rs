use axum::{
    Json,
    extract::{Extension, Path, Query, State},
    http::{StatusCode, header::CACHE_CONTROL},
    response::{IntoResponse, Response},
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx_core::{query::query, query_scalar::query_scalar, row::Row};
use sqlx_postgres::{PgRow, Postgres};

use crate::{
    ApiError, AppState, AuthUser, billing,
    sync::{MAX_PUSH_CHANGES, SYNC_ENTITIES, ServerChange, read_change_page},
    wallpaper_sync,
};

pub(crate) async fn health() -> Json<Value> {
    Json(json!({"status": "ok", "service": "still-cloud"}))
}

pub(crate) async fn ready(State(state): State<AppState>) -> Result<Json<Value>, ApiError> {
    query_scalar::<Postgres, i32>("SELECT 1")
        .fetch_one(&state.db)
        .await?;
    Ok(Json(json!({"status": "ready"})))
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct OidcServerInfo {
    issuer: String,
    client_id: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ServerLimitsInfo {
    max_blob_bytes: usize,
    max_user_blob_quota_bytes: i64,
    max_push_changes: usize,
    blob_relay_mode: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    blob_ttl_hours: Option<i64>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ServerInfoResponse {
    service: &'static str,
    version: &'static str,
    mode: &'static str,
    auth_modes: Vec<&'static str>,
    registration_enabled: bool,
    invite_code_required: bool,
    billing_enabled: bool,
    oidc: Option<OidcServerInfo>,
    #[serde(default)]
    social_providers: Vec<String>,
    sync_entities: &'static [&'static str],
    limits: ServerLimitsInfo,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ReleasePlatformAsset {
    pub(crate) url: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) fallback_urls: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) package_type: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct LatestReleaseManifest {
    pub(crate) version: String,
    pub(crate) tag: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) published_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) notes_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) release_url: Option<String>,
    #[serde(default)]
    pub(crate) platforms: std::collections::BTreeMap<String, ReleasePlatformAsset>,
}

pub(crate) async fn latest_release(State(state): State<AppState>) -> Result<Response, ApiError> {
    let Some(path) = state.latest_release_file.as_ref() else {
        return Err(ApiError::NotFound);
    };
    let raw = match tokio::fs::read_to_string(path).await {
        Ok(raw) => raw,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Err(ApiError::NotFound);
        }
        Err(error) => {
            return Err(ApiError::Internal(format!(
                "failed to read latest release manifest: {error}"
            )));
        }
    };
    let manifest: LatestReleaseManifest = serde_json::from_str(&raw).map_err(|error| {
        ApiError::Internal(format!("invalid latest release manifest JSON: {error}"))
    })?;
    Ok(([(CACHE_CONTROL, "public, max-age=300")], Json(manifest)).into_response())
}

pub(crate) async fn server_info(State(state): State<AppState>) -> Json<ServerInfoResponse> {
    let local = state.auth.local();
    let oidc = state
        .auth
        .oidc_info()
        .map(|(issuer, client_id)| OidcServerInfo {
            issuer: issuer.to_owned(),
            client_id: client_id.to_owned(),
        });
    Json(ServerInfoResponse {
        service: "still-cloud",
        version: env!("CARGO_PKG_VERSION"),
        mode: state.mode.as_str(),
        auth_modes: state.auth.auth_modes(),
        registration_enabled: local.is_some_and(|auth| auth.allow_registration),
        invite_code_required: local.is_some_and(|auth| auth.invite_code_required()),
        billing_enabled: state.paddle.is_some() || state.creem.is_some(),
        oidc,
        social_providers: state.social_providers.clone(),
        sync_entities: SYNC_ENTITIES,
        limits: ServerLimitsInfo {
            max_blob_bytes: wallpaper_sync::MAX_BLOB_BYTES,
            max_user_blob_quota_bytes: state.max_user_blob_quota_bytes,
            max_push_changes: MAX_PUSH_CHANGES,
            blob_relay_mode: if state.max_user_blob_quota_bytes <= 0 {
                "disabled"
            } else if state.r2.is_some() {
                "r2_presigned"
            } else {
                "direct"
            },
            blob_ttl_hours: (state.blob_ttl_hours > 0).then_some(state.blob_ttl_hours),
        },
    })
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AccountResponse {
    id: String,
    email: Option<String>,
}

pub(crate) async fn account(Extension(user): Extension<AuthUser>) -> Json<AccountResponse> {
    Json(AccountResponse {
        id: user.id,
        email: user.email,
    })
}

#[derive(Deserialize)]
pub(crate) struct DeleteAccountQuery {
    confirm: Option<String>,
}

pub(crate) async fn delete_account(
    State(state): State<AppState>,
    Extension(user): Extension<AuthUser>,
    Query(parameters): Query<DeleteAccountQuery>,
) -> Result<StatusCode, ApiError> {
    if parameters.confirm.as_deref() != Some("DELETE") {
        return Err(ApiError::BadRequest(
            "confirm=DELETE is required to delete cloud data".to_owned(),
        ));
    }
    let mut tx = state.db.begin().await?;
    query("SELECT id FROM cloud_users WHERE id=$1 FOR UPDATE")
        .bind(&user.id)
        .execute(&mut *tx)
        .await?;
    billing::prepare_account_deletion(&state, &mut tx, &user.id).await?;
    let r2_shas: Vec<String> = if state.r2.is_some() {
        query_scalar::<Postgres, String>(
            "SELECT sha256 FROM wallpaper_sync_blobs WHERE user_id = $1 AND storage_backend = 'r2'",
        )
        .bind(&user.id)
        .fetch_all(&mut *tx)
        .await?
    } else {
        Vec::new()
    };
    query("DELETE FROM cloud_users WHERE id = $1")
        .bind(&user.id)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    wallpaper_sync::purge_user_blobs(&state.blob_dir, state.r2.as_deref(), &user.id, &r2_shas)
        .await;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AccountExportQuery {
    cursor: Option<i64>,
    through_cursor: Option<i64>,
    limit: Option<i64>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AccountExportResponse {
    format: &'static str,
    version: i32,
    exported_at: DateTime<Utc>,
    through_cursor: i64,
    cursor: i64,
    has_more: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    account: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    entitlement: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    devices: Option<Vec<DeviceResponse>>,
    changes: Vec<ServerChange>,
}

pub(crate) async fn export_account(
    State(state): State<AppState>,
    Extension(user): Extension<AuthUser>,
    Query(parameters): Query<AccountExportQuery>,
) -> Result<Json<AccountExportResponse>, ApiError> {
    let captured_through = match parameters.through_cursor {
        Some(value) => value.max(0),
        None => {
            query_scalar::<Postgres, i64>(
                "SELECT COALESCE(MAX(sequence), 0) FROM sync_changes WHERE user_id = $1",
            )
            .bind(&user.id)
            .fetch_one(&state.db)
            .await?
        }
    };
    let cursor = parameters.cursor.unwrap_or(0).clamp(0, captured_through);
    let limit = parameters.limit.unwrap_or(20).clamp(1, 100);
    let page = read_change_page(&state.db, &user.id, cursor, limit, captured_through).await?;
    let changes = page.changes;
    let next_cursor = page.cursor;
    let has_more = page.has_more;

    let (account, entitlement, devices) = if cursor == 0 {
        let entitlement_row = query(
            "SELECT plan, status, source, valid_until, features, updated_at \
             FROM entitlements WHERE user_id = $1",
        )
        .bind(&user.id)
        .fetch_optional(&state.db)
        .await?;
        let device_rows = query(
            "SELECT device_id, name, platform, client_version, created_at, last_seen_at, revoked_at, p2p_metadata \
             FROM devices WHERE user_id = $1 ORDER BY created_at ASC",
        )
        .bind(&user.id)
        .fetch_all(&state.db)
        .await?;
        (
            Some(json!({"id": user.id, "email": user.email})),
            entitlement_row.map(|row| {
                json!({
                    "plan": row.get::<String, _>("plan"),
                    "status": row.get::<String, _>("status"),
                    "source": row.get::<String, _>("source"),
                    "validUntil": row.get::<Option<DateTime<Utc>>, _>("valid_until"),
                    "features": row.get::<Value, _>("features"),
                    "updatedAt": row.get::<DateTime<Utc>, _>("updated_at"),
                })
            }),
            Some(device_rows.iter().map(device_from_row).collect()),
        )
    } else {
        (None, None, None)
    };

    Ok(Json(AccountExportResponse {
        format: "still-cloud-account-export-page",
        version: 1,
        exported_at: Utc::now(),
        through_cursor: captured_through,
        cursor: next_cursor,
        has_more,
        account,
        entitlement,
        devices,
        changes,
    }))
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct EntitlementResponse {
    plan: String,
    status: String,
    source: String,
    valid_until: Option<DateTime<Utc>>,
    features: Value,
    active: bool,
}

pub(crate) async fn entitlement(
    State(state): State<AppState>,
    Extension(user): Extension<AuthUser>,
) -> Result<Json<EntitlementResponse>, ApiError> {
    let row = query(
        "SELECT plan, status, source, valid_until, features FROM entitlements WHERE user_id = $1",
    )
    .bind(user.id)
    .fetch_one(&state.db)
    .await?;
    let status: String = row.get("status");
    let valid_until: Option<DateTime<Utc>> = row.get("valid_until");
    let active = matches!(status.as_str(), "active" | "trialing")
        && valid_until.is_none_or(|until| until > Utc::now());
    Ok(Json(EntitlementResponse {
        plan: row.get("plan"),
        status,
        source: row.get("source"),
        valid_until,
        features: row.get("features"),
        active,
    }))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DeviceInput {
    name: String,
    platform: String,
    client_version: String,
    #[serde(default)]
    p2p_metadata: Option<Value>,
    #[serde(default)]
    reactivate: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DeviceResponse {
    device_id: String,
    name: String,
    platform: String,
    client_version: String,
    created_at: DateTime<Utc>,
    last_seen_at: DateTime<Utc>,
    revoked_at: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    p2p_metadata: Option<Value>,
}

const MAX_ACTIVE_DEVICES_ENTITLED: i64 = 15;
const MAX_ACTIVE_DEVICES_FREE: i64 = 3;
const MAX_TOTAL_DEVICES_PER_USER: i64 = 64;

pub(crate) async fn upsert_device(
    State(state): State<AppState>,
    Extension(user): Extension<AuthUser>,
    Path(device_id): Path<String>,
    Json(input): Json<DeviceInput>,
) -> Result<Json<DeviceResponse>, ApiError> {
    validate_device(&device_id, &input)?;
    let mut tx = state.db.begin().await?;
    query("SELECT id FROM cloud_users WHERE id = $1 FOR UPDATE")
        .bind(&user.id)
        .execute(&mut *tx)
        .await?;

    let existing = query("SELECT revoked_at FROM devices WHERE user_id = $1 AND device_id = $2")
        .bind(&user.id)
        .bind(&device_id)
        .fetch_optional(&mut *tx)
        .await?;

    let entitled = query_scalar::<Postgres, bool>(
        "SELECT EXISTS(SELECT 1 FROM entitlements \
         WHERE user_id = $1 AND status IN ('active', 'trialing') \
           AND (valid_until IS NULL OR valid_until > now()) \
           AND COALESCE((features->>'sync')::boolean, false))",
    )
    .bind(&user.id)
    .fetch_one(&mut *tx)
    .await?;
    let active_limit = if entitled {
        MAX_ACTIVE_DEVICES_ENTITLED
    } else {
        MAX_ACTIVE_DEVICES_FREE
    };

    if let Some(row) = existing {
        let is_revoked = row.get::<Option<DateTime<Utc>>, _>("revoked_at").is_some();
        if is_revoked {
            if !input.reactivate {
                return Err(ApiError::Forbidden("device was revoked".to_owned()));
            }
            let active = query_scalar::<Postgres, i64>(
                "SELECT COUNT(*)::BIGINT FROM devices \
                 WHERE user_id = $1 AND revoked_at IS NULL",
            )
            .bind(&user.id)
            .fetch_one(&mut *tx)
            .await?;
            if active >= active_limit {
                return Err(ApiError::DeviceLimitReached(format!(
                    "device limit reached (max {active_limit} active devices); revoke an unused device first"
                )));
            }
            let updated = query(
                "UPDATE devices \
                 SET revoked_at = NULL, name = $3, platform = $4, client_version = $5, p2p_metadata = $6, last_seen_at = now() \
                 WHERE user_id = $1 AND device_id = $2 \
                 RETURNING device_id, name, platform, client_version, created_at, last_seen_at, revoked_at, p2p_metadata",
            )
            .bind(&user.id)
            .bind(&device_id)
            .bind(input.name.trim())
            .bind(input.platform.trim())
            .bind(input.client_version.trim())
            .bind(&input.p2p_metadata)
            .fetch_one(&mut *tx)
            .await?;
            tx.commit().await?;
            return Ok(Json(device_from_row(&updated)));
        }
        let updated = query(
            "UPDATE devices \
             SET name = $3, platform = $4, client_version = $5, p2p_metadata = COALESCE($6, p2p_metadata), last_seen_at = now() \
             WHERE user_id = $1 AND device_id = $2 AND revoked_at IS NULL \
             RETURNING device_id, name, platform, client_version, created_at, last_seen_at, revoked_at, p2p_metadata",
        )
        .bind(&user.id)
        .bind(&device_id)
        .bind(input.name.trim())
        .bind(input.platform.trim())
        .bind(input.client_version.trim())
        .bind(&input.p2p_metadata)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        return Ok(Json(device_from_row(&updated)));
    }
    let counts = query(
        "SELECT COUNT(*)::BIGINT AS total, \
                COUNT(*) FILTER (WHERE revoked_at IS NULL)::BIGINT AS active \
         FROM devices WHERE user_id = $1",
    )
    .bind(&user.id)
    .fetch_one(&mut *tx)
    .await?;
    let total: i64 = counts.get("total");
    let active: i64 = counts.get("active");
    if active >= active_limit || total >= MAX_TOTAL_DEVICES_PER_USER {
        return Err(ApiError::DeviceLimitReached(format!(
            "device limit reached (max {active_limit} active devices); revoke an unused device first"
        )));
    }

    let row = query(
        "INSERT INTO devices (user_id, device_id, name, platform, client_version, p2p_metadata) \
         VALUES ($1, $2, $3, $4, $5, $6) \
         RETURNING device_id, name, platform, client_version, created_at, last_seen_at, revoked_at, p2p_metadata",
    )
    .bind(&user.id)
    .bind(&device_id)
    .bind(input.name.trim())
    .bind(input.platform.trim())
    .bind(input.client_version.trim())
    .bind(&input.p2p_metadata)
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Json(device_from_row(&row)))
}

pub(crate) fn validate_device(device_id: &str, input: &DeviceInput) -> Result<(), ApiError> {
    validate_length("deviceId", device_id, 1, 128)?;
    validate_length("name", input.name.trim(), 1, 128)?;
    validate_length("platform", input.platform.trim(), 1, 32)?;
    validate_length("clientVersion", input.client_version.trim(), 1, 64)?;
    if let Some(meta) = &input.p2p_metadata {
        if !meta.is_object() {
            return Err(ApiError::BadRequest(
                "p2pMetadata must be a JSON object".to_owned(),
            ));
        }
        let encoded = serde_json::to_string(meta)
            .map_err(|_| ApiError::BadRequest("invalid p2pMetadata".to_owned()))?;
        if encoded.len() > 4096 {
            return Err(ApiError::BadRequest(
                "p2pMetadata exceeds 4096 bytes".to_owned(),
            ));
        }
    }
    Ok(())
}

pub(crate) async fn list_devices(
    State(state): State<AppState>,
    Extension(user): Extension<AuthUser>,
) -> Result<Json<Vec<DeviceResponse>>, ApiError> {
    let rows = query(
        "SELECT device_id, name, platform, client_version, created_at, last_seen_at, revoked_at, p2p_metadata \
         FROM devices WHERE user_id = $1 ORDER BY last_seen_at DESC",
    )
    .bind(user.id)
    .fetch_all(&state.db)
    .await?;
    Ok(Json(rows.iter().map(device_from_row).collect()))
}

fn device_from_row(row: &PgRow) -> DeviceResponse {
    DeviceResponse {
        device_id: row.get("device_id"),
        name: row.get("name"),
        platform: row.get("platform"),
        client_version: row.get("client_version"),
        created_at: row.get("created_at"),
        last_seen_at: row.get("last_seen_at"),
        revoked_at: row.get("revoked_at"),
        p2p_metadata: row.get("p2p_metadata"),
    }
}

pub(crate) async fn revoke_device(
    State(state): State<AppState>,
    Extension(user): Extension<AuthUser>,
    Path(device_id): Path<String>,
) -> Result<StatusCode, ApiError> {
    let result =
        query("UPDATE devices SET revoked_at = now() WHERE user_id = $1 AND device_id = $2")
            .bind(user.id)
            .bind(device_id)
            .execute(&state.db)
            .await?;
    if result.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) fn validate_length(
    field: &str,
    value: &str,
    minimum: usize,
    maximum: usize,
) -> Result<(), ApiError> {
    let length = value.chars().count();
    if (minimum..=maximum).contains(&length) {
        Ok(())
    } else {
        Err(ApiError::BadRequest(format!(
            "{field} must contain {minimum} to {maximum} characters"
        )))
    }
}
