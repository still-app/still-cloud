use anyhow::Result;
use sqlx_core::{query::query, query_scalar::query_scalar, raw_sql::raw_sql, row::Row};
use sqlx_postgres::{PgPool, Postgres};

use crate::{ApiError, auth::TokenClaims, config::SignupPolicy};

#[cfg(test)]
#[path = "signup_policy_tests.rs"]
mod signup_policy_tests;

pub(crate) async fn run_migrations(db: &PgPool) -> Result<()> {
    let mut tx = db.begin().await?;
    query("SELECT pg_advisory_xact_lock(1937009004)")
        .execute(&mut *tx)
        .await?;
    query(
        "CREATE TABLE IF NOT EXISTS still_cloud_schema (\
           version INTEGER PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT now()\
         )",
    )
    .execute(&mut *tx)
    .await?;
    for (version, migration) in [
        (1, include_str!("../migrations/001_initial.sql")),
        (2, include_str!("../migrations/002_billing.sql")),
        (3, include_str!("../migrations/003_wallpaper_sync.sql")),
        (
            4,
            include_str!("../migrations/004_self_hosted_and_sync_entities.sql"),
        ),
        (
            5,
            include_str!("../migrations/005_widget_sync_entities.sql"),
        ),
        (
            6,
            include_str!("../migrations/006_billing_checkout_lifecycle.sql"),
        ),
        (7, include_str!("../migrations/007_billing_adjustments.sql")),
        (8, include_str!("../migrations/008_web_sessions.sql")),
        (
            9,
            include_str!("../migrations/009_billing_one_time_purchases.sql"),
        ),
        (
            10,
            include_str!("../migrations/010_sync_entities_and_lifetime_recovery.sql"),
        ),
        (11, include_str!("../migrations/011_sync_efficiency.sql")),
        (
            12,
            include_str!("../migrations/012_ephemeral_blob_relay.sql"),
        ),
        (13, include_str!("../migrations/013_billing_creem.sql")),
        (
            14,
            include_str!("../migrations/014_device_p2p_endpoints.sql"),
        ),
    ] {
        let applied = query_scalar::<Postgres, bool>(
            "SELECT EXISTS(SELECT 1 FROM still_cloud_schema WHERE version = $1)",
        )
        .bind(version)
        .fetch_one(&mut *tx)
        .await?;
        if !applied {
            raw_sql(migration).execute(&mut *tx).await?;
            query("INSERT INTO still_cloud_schema (version) VALUES ($1)")
                .bind(version)
                .execute(&mut *tx)
                .await?;
        }
    }
    tx.commit().await?;
    Ok(())
}

pub(crate) async fn ensure_user(
    db: &PgPool,
    claims: &TokenClaims,
    policy: SignupPolicy,
) -> Result<(), ApiError> {
    // Hot-path optimization: avoid opening a write transaction on every
    // authenticated request when the user and entitlement already exist with
    // the same verified email.
    if let Some(existing) = query(
        "SELECT u.email, EXISTS(SELECT 1 FROM entitlements e WHERE e.user_id = u.id) AS has_ent \
         FROM cloud_users u WHERE u.id = $1",
    )
    .bind(&claims.sub)
    .fetch_optional(db)
    .await?
    {
        let stored_email: Option<String> = existing.get("email");
        let has_ent: bool = existing.get("has_ent");
        if has_ent && stored_email == claims.email {
            return Ok(());
        }
    }

    let mut tx = db.begin().await?;
    query(
        "INSERT INTO cloud_users (id, email) VALUES ($1, $2) \
         ON CONFLICT (id) DO UPDATE SET email = EXCLUDED.email, updated_at = now()",
    )
    .bind(&claims.sub)
    .bind(&claims.email)
    .execute(&mut *tx)
    .await?;
    let lifetime_provider = if matches!(
        policy,
        SignupPolicy::HostedFree | SignupPolicy::HostedPreview
    ) {
        query_scalar::<Postgres, String>(
            "SELECT provider FROM billing_lifetime_grants \
             WHERE user_id = $1 AND revoked_at IS NULL",
        )
        .bind(&claims.sub)
        .fetch_optional(&mut *tx)
        .await?
    } else {
        None
    };
    let (plan, status, source, preview_days, sync) = if let Some(provider) = lifetime_provider {
        ("lifetime", "active", provider, None, true)
    } else {
        match policy {
            SignupPolicy::SelfHosted => (
                "self_hosted",
                "active",
                "self_hosted".to_owned(),
                None,
                true,
            ),
            SignupPolicy::HostedPreview => (
                "preview",
                "trialing",
                "bootstrap".to_owned(),
                Some(90_i32),
                true,
            ),
            SignupPolicy::HostedFree => ("free", "expired", "hosted".to_owned(), None, false),
        }
    };
    query(
        "INSERT INTO entitlements (user_id, plan, status, source, valid_until, features) \
         VALUES ($1,$2,$3,$4,now() + $5::integer * interval '1 day',jsonb_build_object('sync',$6::boolean)) \
         ON CONFLICT (user_id) DO NOTHING",
    )
        .bind(&claims.sub)
        .bind(plan)
        .bind(status)
        .bind(source)
        .bind(preview_days)
        .bind(sync)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

pub(crate) async fn require_local_user(db: &PgPool, user_id: &str) -> Result<(), ApiError> {
    let exists = query_scalar::<Postgres, bool>(
        "SELECT EXISTS(SELECT 1 FROM local_auth_users WHERE user_id = $1)",
    )
    .bind(user_id)
    .fetch_one(db)
    .await?;
    if exists {
        Ok(())
    } else {
        Err(ApiError::Unauthorized)
    }
}

#[cfg(test)]
pub(crate) async fn require_sync_entitlement(db: &PgPool, user_id: &str) -> Result<(), ApiError> {
    let active = query_scalar::<Postgres, bool>(
        "SELECT EXISTS(SELECT 1 FROM entitlements \
         WHERE user_id = $1 AND status IN ('active', 'trialing') \
           AND (valid_until IS NULL OR valid_until > now()) \
           AND COALESCE((features->>'sync')::boolean, false))",
    )
    .bind(user_id)
    .fetch_one(db)
    .await?;
    if active {
        Ok(())
    } else {
        Err(ApiError::PaymentRequired)
    }
}

pub(crate) async fn check_entitled_active_device(
    db: &PgPool,
    user_id: &str,
    device_id: &str,
) -> Result<(bool, bool), ApiError> {
    let row = query(
        "SELECT \
           EXISTS(SELECT 1 FROM entitlements \
                  WHERE user_id = $1 AND status IN ('active', 'trialing') \
                    AND (valid_until IS NULL OR valid_until > now()) \
                    AND COALESCE((features->>'sync')::boolean, false)) AS entitled, \
           EXISTS(SELECT 1 FROM devices \
                  WHERE user_id = $1 AND device_id = $2 AND revoked_at IS NULL) AS active_device",
    )
    .bind(user_id)
    .bind(device_id)
    .fetch_one(db)
    .await?;
    Ok((row.get("entitled"), row.get("active_device")))
}

/// Verifies both active sync entitlement and registered non-revoked device in
/// one round-trip to keep hot-path sync/poll queries fast.
pub(crate) async fn require_entitled_active_device(
    db: &PgPool,
    user_id: &str,
    device_id: &str,
) -> Result<(), ApiError> {
    let (entitled, active_device) = check_entitled_active_device(db, user_id, device_id).await?;
    if !entitled {
        return Err(ApiError::PaymentRequired);
    }
    if !active_device {
        return Err(ApiError::Forbidden(
            "device is not registered or was revoked".to_owned(),
        ));
    }
    Ok(())
}
