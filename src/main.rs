use std::{net::SocketAddr, sync::Arc, time::Duration};

use anyhow::{Context, Result, ensure};
use axum::{
    Router,
    extract::{ConnectInfo, DefaultBodyLimit, Request, State},
    http::Method,
    middleware::{self, Next},
    response::Response,
    routing::{get, post, put},
};
use sqlx_postgres::PgPoolOptions;
use tokio::{net::TcpListener, signal};
use tower_http::{limit::RequestBodyLimitLayer, trace::TraceLayer};
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

mod auth;
mod billing;
mod billing_creem;
mod config;
mod error;
mod local_auth;
mod r2_storage;
mod routes;
mod state;
mod storage;
mod sync;
mod unsplash;
mod wallpaper_sync;
mod wallpaper_sync_blobs;
mod wallpaper_sync_groups;

#[cfg(test)]
mod tests;

pub(crate) use auth::AuthUser;
pub(crate) use error::ApiError;
pub(crate) use state::{AppState, SyncEventHub};

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("still_cloud=info,tower_http=info")),
        )
        .json()
        .init();

    let config = config::Config::from_env()?;
    let db = PgPoolOptions::new()
        .max_connections(20)
        .acquire_timeout(Duration::from_secs(10))
        .connect_with(config.database)
        .await
        .context("connect to PostgreSQL")?;
    storage::run_migrations(&db)
        .await
        .context("run database migrations")?;
    wallpaper_sync_blobs::ensure_bmp_mime_supported(&db)
        .await
        .context("update wallpaper_sync_blobs mime constraint")?;

    let local = config.jwt_secret.as_deref().map(|secret| {
        Arc::new(local_auth::LocalAuth::new(
            secret,
            config.allow_registration,
            config.registration_invite_code.clone(),
        ))
    });
    let auth = Arc::new(
        auth::Authenticator::new(config.oidc, local)
            .await
            .context("initialize authentication")?,
    );
    let paddle = if config.mode == config::CloudMode::Hosted {
        billing::Paddle::from_env().context("configure Paddle")?
    } else {
        None
    };
    let creem = if config.mode == config::CloudMode::Hosted {
        billing_creem::Creem::from_env().context("configure Creem")?
    } else {
        None
    };
    ensure!(
        (paddle.is_none() && creem.is_none())
            || config.signup_policy != config::SignupPolicy::HostedPreview,
        "Hosted preview grants must be disabled before enabling billing"
    );
    if let Some(paddle) = &paddle {
        paddle.start(db.clone());
    }
    let r2 = config
        .r2
        .map(r2_storage::R2Storage::new)
        .transpose()
        .context("initialize Cloudflare R2 storage")?
        .map(Arc::new);
    let unsplash = config
        .unsplash_access_key
        .map(unsplash::UnsplashRelay::new)
        .transpose()
        .context("initialize Unsplash relay")?
        .map(Arc::new);
    let maintenance_db = db.clone();
    let maintenance_blob_dir = config.blob_dir.clone();
    let maintenance_r2 = r2.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(3600));
        interval.tick().await;
        loop {
            interval.tick().await;
            match sync::run_maintenance(&maintenance_db).await {
                Ok((compacted, expired)) if compacted > 0 || expired > 0 => {
                    info!(compacted, expired, "Completed periodic sync maintenance");
                }
                Ok(_) => {}
                Err(error) => {
                    warn!(%error, "Periodic sync maintenance failed");
                }
            }
            match wallpaper_sync::purge_expired_blobs(
                &maintenance_db,
                &maintenance_blob_dir,
                maintenance_r2.as_deref(),
            )
            .await
            {
                Ok(purged) if purged > 0 => {
                    info!(purged, "Purged expired ephemeral wallpaper sync blobs");
                }
                Ok(_) => {}
                Err(error) => {
                    warn!(%error, "Expired wallpaper sync blob purge failed");
                }
            }
        }
    });
    let state = AppState {
        db,
        mode: config.mode,
        signup_policy: config.signup_policy,
        auth,
        paddle,
        creem,
        blob_dir: config.blob_dir,
        max_user_blob_quota_bytes: config.max_user_blob_quota_bytes,
        blob_ttl_hours: config.blob_ttl_hours,
        r2,
        unsplash,
        social_providers: config.social_providers,
        latest_release_file: config.latest_release_file,
        sync_events: Arc::new(SyncEventHub::default()),
        state_sync_events: Arc::new(SyncEventHub::default()),
        trust_proxy: config.trust_proxy,
        api_rate_limiter: Arc::new(state::ApiRateLimiter::default()),
    };
    let app = build_router(state);
    let listener = TcpListener::bind(config.bind)
        .await
        .with_context(|| format!("bind {}", config.bind))?;
    info!(
        address = %config.bind,
        mode = config.mode.as_str(),
        "Still Cloud listening"
    );
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown_signal())
    .await
    .context("serve HTTP")?;
    Ok(())
}

fn build_router(state: AppState) -> Router {
    let protected_json = Router::new()
        .route(
            "/v1/account",
            get(routes::account).delete(routes::delete_account),
        )
        .route("/v1/account/export", get(routes::export_account))
        .route("/v1/entitlement", get(routes::entitlement))
        .route("/v1/billing", get(billing::status))
        .route("/v1/billing/checkout", post(billing::checkout))
        .route("/v1/billing/portal", post(billing::portal))
        .route("/v1/devices", get(routes::list_devices))
        .route(
            "/v1/devices/{device_id}",
            put(routes::upsert_device).delete(routes::revoke_device),
        )
        .route("/v1/sync/push", post(sync::push_changes))
        .route("/v1/sync/pull", get(sync::pull_changes))
        .route(
            "/v1/wallpaper-sync/events",
            post(wallpaper_sync::publish_event).get(wallpaper_sync::poll_events),
        )
        .route(
            "/v1/wallpaper-sync/events/{event_id}/ack",
            post(wallpaper_sync::ack_event),
        )
        .route(
            "/v1/wallpaper-sync/blobs/{sha256}/presign-upload",
            post(wallpaper_sync::presign_upload_blob),
        )
        .route(
            "/v1/wallpaper-sync/blobs/{sha256}/confirm",
            post(wallpaper_sync::confirm_upload_blob),
        )
        .route(
            "/v1/wallpaper-sync/blobs/{sha256}/presign-download",
            get(wallpaper_sync::presign_download_blob),
        )
        .route(
            "/v1/wallpaper-sync/groups",
            get(wallpaper_sync::list_groups),
        )
        .route(
            "/v1/wallpaper-sync/groups/{group_id}",
            put(wallpaper_sync::upsert_group).delete(wallpaper_sync::delete_group),
        )
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            rate_limit_authenticated,
        ))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            auth::require_auth,
        ));

    let mut public_json = Router::new()
        .route("/healthz", get(routes::health))
        .route("/readyz", get(routes::ready))
        .route("/v1/server-info", get(routes::server_info))
        .route("/v1/public/releases/latest", get(routes::latest_release))
        .route("/v1/public/unsplash/photos", get(unsplash::list_photos))
        .route(
            "/v1/public/unsplash/photos/random",
            get(unsplash::random_photos),
        )
        .route(
            "/v1/public/unsplash/search/photos",
            get(unsplash::search_photos),
        )
        .route(
            "/v1/public/unsplash/topics/{slug}/photos",
            get(unsplash::topic_photos),
        )
        .route(
            "/v1/public/unsplash/users/{username}/photos",
            get(unsplash::user_photos),
        )
        .route(
            "/v1/public/unsplash/collections/{id}/photos",
            get(unsplash::collection_photos),
        )
        .route(
            "/v1/public/unsplash/download",
            get(unsplash::track_download),
        )
        .route("/webhooks/paddle", post(billing::webhook))
        .route("/webhooks/creem", post(billing_creem::webhook))
        .route("/billing/checkout", get(billing::checkout_page));

    if state.auth.local().is_some() {
        public_json = public_json
            .route("/v1/auth/register", post(local_auth::register))
            .route("/v1/auth/login", post(local_auth::login))
            .route("/v1/auth/refresh", post(local_auth::refresh))
            .route("/v1/auth/logout", post(local_auth::logout));
    }

    let json_routes = public_json
        .merge(protected_json)
        .layer(RequestBodyLimitLayer::new(1024 * 1024));

    let blob_routes = Router::new()
        .route(
            "/v1/wallpaper-sync/blobs/{sha256}",
            get(wallpaper_sync::download_blob)
                .head(wallpaper_sync::blob_exists)
                .put(wallpaper_sync::upload_blob),
        )
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            auth::require_auth,
        ))
        .layer(DefaultBodyLimit::disable())
        .layer(RequestBodyLimitLayer::new(wallpaper_sync::MAX_BLOB_BYTES));

    Router::new()
        .merge(json_routes)
        .merge(blob_routes)
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

async fn rate_limit_authenticated(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    let path = request.uri().path();
    let method = request.method();
    let sensitive = (path == "/v1/billing/checkout" && method == Method::POST)
        || (path == "/v1/billing/portal" && method == Method::POST)
        || (path == "/v1/account" && method == Method::DELETE)
        || (path.starts_with("/v1/devices/") && method == Method::PUT);
    let subject = request
        .extensions()
        .get::<AuthUser>()
        .map(|user| format!("u:{}", user.id))
        .unwrap_or_else(|| {
            let connect = request
                .extensions()
                .get::<ConnectInfo<SocketAddr>>()
                .copied()
                .map(axum::extract::Extension);
            format!(
                "ip:{}",
                local_auth::client_ip_key(request.headers(), connect, state.trust_proxy)
            )
        });
    let bucket_key = if sensitive {
        format!("sensitive:{subject}")
    } else {
        subject
    };
    if !state.api_rate_limiter.allow(&bucket_key, sensitive) {
        return Err(ApiError::TooManyRequests);
    }
    Ok(next.run(request).await)
}

async fn shutdown_signal() {
    let ctrl_c = async {
        signal::ctrl_c().await.expect("install Ctrl-C handler");
    };
    #[cfg(unix)]
    let terminate = async {
        signal::unix::signal(signal::unix::SignalKind::terminate())
            .expect("install terminate handler")
            .recv()
            .await;
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
    info!("shutdown signal received");
}
