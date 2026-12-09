use axum::{
    Json,
    extract::{Extension, Path as RoutePath, Query, State},
    http::{HeaderMap, StatusCode},
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx_core::{query::query, query_scalar::query_scalar, row::Row};
use sqlx_postgres::{PgRow, Postgres};

use crate::{
    ApiError, AppState, AuthUser,
    routes::validate_length,
    wallpaper_sync::{DeviceQuery, MAX_TARGET_DEVICES, auth_device, validate_id_list},
};

const MAX_GROUPS_PER_USER: i64 = 64;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct UpsertGroupRequest {
    name: String,
    #[serde(default)]
    device_ids: Vec<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SyncGroupResponse {
    group_id: String,
    name: String,
    device_ids: Vec<String>,
    updated_at: DateTime<Utc>,
}

pub(crate) async fn list_groups(
    State(state): State<AppState>,
    Extension(user): Extension<AuthUser>,
    headers: HeaderMap,
    Query(query_params): Query<DeviceQuery>,
) -> Result<Json<Vec<SyncGroupResponse>>, ApiError> {
    auth_device(
        &state,
        &user.id,
        &headers,
        query_params.device_id.as_deref(),
        None,
    )
    .await?;
    let rows = query(
        "SELECT group_id, name, device_ids, updated_at \
         FROM wallpaper_sync_groups WHERE user_id = $1 ORDER BY name ASC, group_id ASC",
    )
    .bind(&user.id)
    .fetch_all(&state.db)
    .await?;
    Ok(Json(rows.iter().map(sync_group_from_row).collect()))
}

pub(crate) async fn upsert_group(
    State(state): State<AppState>,
    Extension(user): Extension<AuthUser>,
    headers: HeaderMap,
    Query(query_params): Query<DeviceQuery>,
    RoutePath(group_id): RoutePath<String>,
    Json(request): Json<UpsertGroupRequest>,
) -> Result<Json<SyncGroupResponse>, ApiError> {
    auth_device(
        &state,
        &user.id,
        &headers,
        query_params.device_id.as_deref(),
        None,
    )
    .await?;
    validate_length("groupId", &group_id, 1, 128)?;
    let name = request.name.trim();
    validate_length("name", name, 1, 128)?;
    let device_ids = validate_id_list("deviceIds", &request.device_ids, MAX_TARGET_DEVICES)?;

    let mut tx = state.db.begin().await?;
    query("SELECT id FROM cloud_users WHERE id = $1 FOR UPDATE")
        .bind(&user.id)
        .execute(&mut *tx)
        .await?;
    let existing = query_scalar::<Postgres, bool>(
        "SELECT EXISTS(SELECT 1 FROM wallpaper_sync_groups WHERE user_id = $1 AND group_id = $2)",
    )
    .bind(&user.id)
    .bind(&group_id)
    .fetch_one(&mut *tx)
    .await?;
    if !existing {
        let count = query_scalar::<Postgres, i64>(
            "SELECT COUNT(*) FROM wallpaper_sync_groups WHERE user_id = $1",
        )
        .bind(&user.id)
        .fetch_one(&mut *tx)
        .await?;
        if count >= MAX_GROUPS_PER_USER {
            return Err(ApiError::BadRequest(format!(
                "at most {MAX_GROUPS_PER_USER} device groups are allowed"
            )));
        }
    }
    let row = query(
        "INSERT INTO wallpaper_sync_groups (user_id, group_id, name, device_ids) \
         VALUES ($1, $2, $3, $4) \
         ON CONFLICT (user_id, group_id) DO UPDATE SET \
           name = EXCLUDED.name, device_ids = EXCLUDED.device_ids, updated_at = now() \
         RETURNING group_id, name, device_ids, updated_at",
    )
    .bind(&user.id)
    .bind(&group_id)
    .bind(name)
    .bind(json!(device_ids))
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Json(sync_group_from_row(&row)))
}

pub(crate) async fn delete_group(
    State(state): State<AppState>,
    Extension(user): Extension<AuthUser>,
    headers: HeaderMap,
    Query(query_params): Query<DeviceQuery>,
    RoutePath(group_id): RoutePath<String>,
) -> Result<StatusCode, ApiError> {
    auth_device(
        &state,
        &user.id,
        &headers,
        query_params.device_id.as_deref(),
        None,
    )
    .await?;
    let result = query("DELETE FROM wallpaper_sync_groups WHERE user_id = $1 AND group_id = $2")
        .bind(&user.id)
        .bind(&group_id)
        .execute(&state.db)
        .await?;
    if result.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    Ok(StatusCode::NO_CONTENT)
}

fn sync_group_from_row(row: &PgRow) -> SyncGroupResponse {
    SyncGroupResponse {
        group_id: row.get("group_id"),
        name: row.get("name"),
        device_ids: serde_json::from_value(row.get::<Value, _>("device_ids")).unwrap_or_default(),
        updated_at: row.get("updated_at"),
    }
}
