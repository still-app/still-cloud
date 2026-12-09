use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::Mutex,
    time::{Duration, Instant},
};

use anyhow::Result;
use axum::{
    Json,
    extract::{ConnectInfo, Extension, State},
    http::{HeaderMap, StatusCode},
};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use hmac::{Hmac, Mac};
use jsonwebtoken::{Algorithm, DecodingKey, EncodingKey, Header, Validation, decode, encode};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx_core::{query::query, row::Row};
use tracing::warn;
use uuid::Uuid;

use crate::{ApiError, AppState, auth::TokenClaims, routes::validate_length};

pub(crate) const PBKDF2_ITERATIONS: u32 = 600_000;
const PBKDF2_SCHEME: &str = "pbkdf2_sha256";
const PBKDF2_SALT_BYTES: usize = 16;
const PBKDF2_DK_BYTES: usize = 32;
pub(crate) const LOCAL_JWT_ISSUER: &str = "still-cloud-local";
pub(crate) const LOCAL_JWT_AUDIENCE: &str = "still-api";
const ACCESS_TOKEN_TTL_SECS: i64 = 3600;
const REFRESH_TOKEN_TTL_DAYS: i64 = 30;
const AUTH_RATE_LIMIT_MAX_REQUESTS: usize = 15;
const AUTH_RATE_LIMIT_WINDOW: Duration = Duration::from_secs(60);
const DUMMY_PASSWORD_HASH: &str = "pbkdf2_sha256$600000$00000000000000000000000000000000$0000000000000000000000000000000000000000000000000000000000000000";

pub(crate) struct LocalAuth {
    encoding_key: EncodingKey,
    decoding_key: DecodingKey,
    pub(crate) allow_registration: bool,
    invite_code: Option<String>,
    rate_limiter: AuthRateLimiter,
}

impl LocalAuth {
    pub(crate) fn new(
        jwt_secret: &[u8],
        allow_registration: bool,
        invite_code: Option<String>,
    ) -> Self {
        Self {
            encoding_key: EncodingKey::from_secret(jwt_secret),
            decoding_key: DecodingKey::from_secret(jwt_secret),
            allow_registration,
            invite_code,
            rate_limiter: AuthRateLimiter::new(
                AUTH_RATE_LIMIT_MAX_REQUESTS,
                AUTH_RATE_LIMIT_WINDOW,
            ),
        }
    }

    pub(crate) fn invite_code_required(&self) -> bool {
        self.invite_code.is_some()
    }

    pub(crate) fn check_rate_limit(&self, key: &str) -> Result<(), ApiError> {
        if self.rate_limiter.allow(key, Instant::now()) {
            Ok(())
        } else {
            Err(ApiError::TooManyRequests)
        }
    }

    pub(crate) fn issue_access_token(&self, user_id: &str, email: &str) -> Result<(String, i64)> {
        let now = Utc::now().timestamp();
        let exp = usize::try_from(now + ACCESS_TOKEN_TTL_SECS).unwrap_or(usize::MAX);
        let claims = LocalJwtClaims {
            sub: user_id.to_owned(),
            email: email.to_owned(),
            email_verified: true,
            iss: LOCAL_JWT_ISSUER.to_owned(),
            aud: LOCAL_JWT_AUDIENCE.to_owned(),
            iat: usize::try_from(now.max(0)).unwrap_or(0),
            exp,
        };
        let token = encode(&Header::new(Algorithm::HS256), &claims, &self.encoding_key)?;
        Ok((token, ACCESS_TOKEN_TTL_SECS))
    }

    pub(crate) fn validate_access_token(&self, token: &str) -> Result<TokenClaims, ApiError> {
        let mut validation = Validation::new(Algorithm::HS256);
        validation.set_issuer(&[LOCAL_JWT_ISSUER]);
        validation.set_audience(&[LOCAL_JWT_AUDIENCE]);
        validation.set_required_spec_claims(&["exp", "iss", "sub", "aud"]);
        validation.leeway = 30;
        decode::<TokenClaims>(token, &self.decoding_key, &validation)
            .map(|data| data.claims)
            .map_err(|error| {
                warn!(%error, "local HS256 token rejected");
                ApiError::Unauthorized
            })
    }

    fn verify_invite_code(&self, supplied: Option<&str>) -> Result<(), ApiError> {
        let Some(expected) = &self.invite_code else {
            return Ok(());
        };
        let supplied = supplied.map(str::trim).unwrap_or("");
        if constant_time_eq(expected.as_bytes(), supplied.as_bytes()) {
            Ok(())
        } else {
            Err(ApiError::InvalidInviteCode)
        }
    }
}

#[derive(Serialize)]
struct LocalJwtClaims {
    sub: String,
    email: String,
    email_verified: bool,
    iss: String,
    aud: String,
    iat: usize,
    exp: usize,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RegisterRequest {
    email: String,
    password: String,
    invite_code: Option<String>,
    display_name: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct LoginRequest {
    email: String,
    password: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RefreshRequest {
    refresh_token: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct LogoutRequest {
    refresh_token: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AuthUserSummary {
    id: String,
    email: String,
    display_name: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AuthTokenResponse {
    access_token: String,
    refresh_token: String,
    token_type: &'static str,
    expires_in: i64,
    user: AuthUserSummary,
}

pub(crate) async fn register(
    State(state): State<AppState>,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
    headers: HeaderMap,
    Json(req): Json<RegisterRequest>,
) -> Result<(StatusCode, Json<AuthTokenResponse>), ApiError> {
    let local = state.auth.local().ok_or(ApiError::NotFound)?;
    local.check_rate_limit(&client_ip_key(&headers, connect_info, state.trust_proxy))?;
    if !local.allow_registration {
        return Err(ApiError::RegistrationDisabled);
    }
    local.verify_invite_code(req.invite_code.as_deref())?;

    let email = normalize_and_validate_email(&req.email)?;
    validate_password(&req.password)?;
    let display_name = req
        .display_name
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty());
    if let Some(name) = &display_name {
        validate_length("displayName", name, 1, 128)?;
    }

    let password = req.password;
    let password_hash = tokio::task::spawn_blocking(move || hash_password(&password))
        .await
        .map_err(|error| ApiError::Internal(error.to_string()))?;

    let user_id = format!("local:{}", Uuid::new_v4());
    let refresh_token = generate_random_hex_32();
    let refresh_hash = hash_token(&refresh_token);
    let family_id = Uuid::new_v4();
    let expires_at = Utc::now() + ChronoDuration::days(REFRESH_TOKEN_TTL_DAYS);

    let mut tx = state.db.begin().await?;
    query("INSERT INTO cloud_users (id, email) VALUES ($1, $2)")
        .bind(&user_id)
        .bind(&email)
        .execute(&mut *tx)
        .await?;
    query(
        "INSERT INTO entitlements (user_id, plan, status, source, valid_until, features) \
         VALUES ($1, 'self_hosted', 'active', 'self_hosted', NULL, '{\"sync\": true}'::jsonb)",
    )
    .bind(&user_id)
    .execute(&mut *tx)
    .await?;
    let insert_local = query(
        "INSERT INTO local_auth_users (user_id, email, password_hash, display_name) \
         VALUES ($1, $2, $3, $4)",
    )
    .bind(&user_id)
    .bind(&email)
    .bind(&password_hash)
    .bind(&display_name)
    .execute(&mut *tx)
    .await;
    if let Err(err) = insert_local {
        if is_unique_violation(&err) {
            return Err(ApiError::Conflict {
                code: "email_already_registered",
                message: "an account with this email already exists".to_owned(),
            });
        }
        return Err(ApiError::Database(err));
    }
    query(
        "INSERT INTO local_refresh_tokens (token_hash, user_id, family_id, expires_at) \
         VALUES ($1, $2, $3, $4)",
    )
    .bind(&refresh_hash)
    .bind(&user_id)
    .bind(family_id)
    .bind(expires_at)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;

    let (access_token, expires_in) = local
        .issue_access_token(&user_id, &email)
        .map_err(|error| ApiError::Internal(error.to_string()))?;

    Ok((
        StatusCode::CREATED,
        Json(AuthTokenResponse {
            access_token,
            refresh_token,
            token_type: "Bearer",
            expires_in,
            user: AuthUserSummary {
                id: user_id,
                email,
                display_name,
            },
        }),
    ))
}

pub(crate) async fn login(
    State(state): State<AppState>,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
    headers: HeaderMap,
    Json(req): Json<LoginRequest>,
) -> Result<Json<AuthTokenResponse>, ApiError> {
    let local = state.auth.local().ok_or(ApiError::NotFound)?;
    local.check_rate_limit(&client_ip_key(&headers, connect_info, state.trust_proxy))?;

    let email =
        normalize_and_validate_email(&req.email).map_err(|_| ApiError::InvalidCredentials)?;
    if !is_valid_login_password(&req.password) {
        return Err(ApiError::InvalidCredentials);
    }

    let row = query(
        "SELECT user_id, email, password_hash, display_name \
         FROM local_auth_users WHERE email = $1",
    )
    .bind(&email)
    .fetch_optional(&state.db)
    .await?;

    let supplied = req.password;
    let Some(row) = row else {
        let _ =
            tokio::task::spawn_blocking(move || verify_password(&supplied, DUMMY_PASSWORD_HASH))
                .await;
        return Err(ApiError::InvalidCredentials);
    };
    let user_id: String = row.get("user_id");
    let stored_email: String = row.get("email");
    let password_hash: String = row.get("password_hash");
    let display_name: Option<String> = row.get("display_name");

    let verified = tokio::task::spawn_blocking(move || verify_password(&supplied, &password_hash))
        .await
        .map_err(|error| ApiError::Internal(error.to_string()))?;
    if !verified {
        return Err(ApiError::InvalidCredentials);
    }

    let refresh_token = generate_random_hex_32();
    let refresh_hash = hash_token(&refresh_token);
    let family_id = Uuid::new_v4();
    let expires_at = Utc::now() + ChronoDuration::days(REFRESH_TOKEN_TTL_DAYS);

    let mut tx = state.db.begin().await?;
    query(
        "INSERT INTO entitlements (user_id, plan, status, source, valid_until, features) \
         VALUES ($1, 'self_hosted', 'active', 'self_hosted', NULL, '{\"sync\": true}'::jsonb) \
         ON CONFLICT (user_id) DO NOTHING",
    )
    .bind(&user_id)
    .execute(&mut *tx)
    .await?;
    query(
        "INSERT INTO local_refresh_tokens (token_hash, user_id, family_id, expires_at) \
         VALUES ($1, $2, $3, $4)",
    )
    .bind(&refresh_hash)
    .bind(&user_id)
    .bind(family_id)
    .bind(expires_at)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;

    let (access_token, expires_in) = local
        .issue_access_token(&user_id, &stored_email)
        .map_err(|error| ApiError::Internal(error.to_string()))?;

    Ok(Json(AuthTokenResponse {
        access_token,
        refresh_token,
        token_type: "Bearer",
        expires_in,
        user: AuthUserSummary {
            id: user_id,
            email: stored_email,
            display_name,
        },
    }))
}

pub(crate) async fn refresh(
    State(state): State<AppState>,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
    headers: HeaderMap,
    Json(req): Json<RefreshRequest>,
) -> Result<Json<AuthTokenResponse>, ApiError> {
    let local = state.auth.local().ok_or(ApiError::NotFound)?;
    local.check_rate_limit(&client_ip_key(&headers, connect_info, state.trust_proxy))?;
    let raw_token = req.refresh_token.trim();
    if raw_token.len() < 32 || raw_token.len() > 256 {
        return Err(ApiError::InvalidGrant);
    }
    let token_hash = hash_token(raw_token);

    let mut tx = state.db.begin().await?;
    let row = query(
        "SELECT user_id, family_id, expires_at, revoked_at \
         FROM local_refresh_tokens WHERE token_hash = $1 FOR UPDATE",
    )
    .bind(&token_hash)
    .fetch_optional(&mut *tx)
    .await?;

    let Some(row) = row else {
        return Err(ApiError::InvalidGrant);
    };
    let user_id: String = row.get("user_id");
    let family_id: Uuid = row.get("family_id");
    let expires_at: DateTime<Utc> = row.get("expires_at");
    let revoked_at: Option<DateTime<Utc>> = row.get("revoked_at");

    if revoked_at.is_some() {
        // Replay detected: revoke the entire token family to contain theft.
        query(
            "UPDATE local_refresh_tokens SET revoked_at = now() \
             WHERE family_id = $1 AND revoked_at IS NULL",
        )
        .bind(family_id)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        warn!(%family_id, "refresh token replay detected; revoked token family");
        return Err(ApiError::InvalidGrant);
    }

    if expires_at <= Utc::now() {
        query("UPDATE local_refresh_tokens SET revoked_at = now() WHERE token_hash = $1")
            .bind(&token_hash)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        return Err(ApiError::InvalidGrant);
    }

    let user_row = query("SELECT email, display_name FROM local_auth_users WHERE user_id = $1")
        .bind(&user_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(ApiError::InvalidGrant)?;
    let email: String = user_row.get("email");
    let display_name: Option<String> = user_row.get("display_name");

    query("UPDATE local_refresh_tokens SET revoked_at = now() WHERE token_hash = $1")
        .bind(&token_hash)
        .execute(&mut *tx)
        .await?;

    let new_refresh = generate_random_hex_32();
    let new_refresh_hash = hash_token(&new_refresh);
    let new_expires_at = Utc::now() + ChronoDuration::days(REFRESH_TOKEN_TTL_DAYS);
    query(
        "INSERT INTO local_refresh_tokens (token_hash, user_id, family_id, expires_at) \
         VALUES ($1, $2, $3, $4)",
    )
    .bind(&new_refresh_hash)
    .bind(&user_id)
    .bind(family_id)
    .bind(new_expires_at)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;

    let (access_token, expires_in) = local
        .issue_access_token(&user_id, &email)
        .map_err(|error| ApiError::Internal(error.to_string()))?;

    Ok(Json(AuthTokenResponse {
        access_token,
        refresh_token: new_refresh,
        token_type: "Bearer",
        expires_in,
        user: AuthUserSummary {
            id: user_id,
            email,
            display_name,
        },
    }))
}

pub(crate) async fn logout(
    State(state): State<AppState>,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
    headers: HeaderMap,
    Json(req): Json<LogoutRequest>,
) -> Result<StatusCode, ApiError> {
    let local = state.auth.local().ok_or(ApiError::NotFound)?;
    local.check_rate_limit(&client_ip_key(&headers, connect_info, state.trust_proxy))?;
    let raw_token = req.refresh_token.trim();
    if !raw_token.is_empty() && raw_token.len() <= 256 {
        let token_hash = hash_token(raw_token);
        query(
            "UPDATE local_refresh_tokens SET revoked_at = now() \
             WHERE family_id = (SELECT family_id FROM local_refresh_tokens WHERE token_hash = $1) \
               AND revoked_at IS NULL",
        )
        .bind(&token_hash)
        .execute(&state.db)
        .await?;
    }
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) fn hash_password(password: &str) -> String {
    hash_password_with_iterations(password, PBKDF2_ITERATIONS)
}

pub(crate) fn hash_password_with_iterations(password: &str, iterations: u32) -> String {
    let salt = random_salt_16();
    let mut dk = [0u8; PBKDF2_DK_BYTES];
    pbkdf2_hmac_sha256(password.as_bytes(), &salt, iterations, &mut dk);
    format!(
        "{PBKDF2_SCHEME}${iterations}${}${}",
        hex::encode(salt),
        hex::encode(dk)
    )
}

pub(crate) fn verify_password(password: &str, encoded: &str) -> bool {
    let mut parts = encoded.split('$');
    let Some(scheme) = parts.next() else {
        return false;
    };
    let Some(iterations_str) = parts.next() else {
        return false;
    };
    let Some(salt_hex) = parts.next() else {
        return false;
    };
    let Some(dk_hex) = parts.next() else {
        return false;
    };
    if parts.next().is_some() || scheme != PBKDF2_SCHEME {
        return false;
    }
    let Ok(iterations) = iterations_str.parse::<u32>() else {
        return false;
    };
    if iterations == 0 {
        return false;
    }
    let Ok(salt) = hex::decode(salt_hex) else {
        return false;
    };
    let Ok(expected_dk) = hex::decode(dk_hex) else {
        return false;
    };
    if salt.len() != PBKDF2_SALT_BYTES || expected_dk.len() != PBKDF2_DK_BYTES {
        return false;
    }
    let mut actual_dk = [0u8; PBKDF2_DK_BYTES];
    pbkdf2_hmac_sha256(password.as_bytes(), &salt, iterations, &mut actual_dk);
    constant_time_eq(&actual_dk, &expected_dk)
}

pub(crate) fn pbkdf2_hmac_sha256(password: &[u8], salt: &[u8], iterations: u32, out: &mut [u8]) {
    let base_mac = Hmac::<Sha256>::new_from_slice(password).expect("HMAC accepts any key length");
    for (block_index, chunk) in out.chunks_mut(32).enumerate() {
        let mut mac = base_mac.clone();
        mac.update(salt);
        mac.update(&((block_index as u32) + 1).to_be_bytes());
        let mut u = mac.finalize().into_bytes();
        let mut t = u;
        for _ in 1..iterations {
            let mut next = base_mac.clone();
            next.update(&u);
            u = next.finalize().into_bytes();
            for (dst, src) in t.iter_mut().zip(u.iter()) {
                *dst ^= *src;
            }
        }
        chunk.copy_from_slice(&t[..chunk.len()]);
    }
}

pub(crate) fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&a, &b) in left.iter().zip(right.iter()) {
        diff |= a ^ b;
    }
    diff == 0
}

fn random_salt_16() -> [u8; PBKDF2_SALT_BYTES] {
    let digest = random_bytes_32();
    let mut salt = [0u8; PBKDF2_SALT_BYTES];
    salt.copy_from_slice(&digest[..PBKDF2_SALT_BYTES]);
    salt
}

fn generate_random_hex_32() -> String {
    hex::encode(random_bytes_32())
}

fn random_bytes_32() -> [u8; 32] {
    // Two v4 UUIDs supply 244 bits of OS CSPRNG entropy; SHA-256 compresses
    // them into 256 uniformly distributed random bytes without extra crates.
    let mut hasher = Sha256::new();
    hasher.update(Uuid::new_v4().as_bytes());
    hasher.update(Uuid::new_v4().as_bytes());
    hasher.finalize().into()
}

fn hash_token(token: &str) -> String {
    hex::encode(Sha256::digest(token.as_bytes()))
}

fn normalize_and_validate_email(raw: &str) -> Result<String, ApiError> {
    let email = raw.trim().to_ascii_lowercase();
    validate_length("email", &email, 3, 254)?;
    let Some((local, domain)) = email.split_once('@') else {
        return Err(ApiError::BadRequest("email address is invalid".to_owned()));
    };
    if local.is_empty()
        || domain.is_empty()
        || domain.contains('@')
        || !domain.contains('.')
        || email.chars().any(char::is_whitespace)
    {
        return Err(ApiError::BadRequest("email address is invalid".to_owned()));
    }
    Ok(email)
}

fn is_valid_login_password(password: &str) -> bool {
    let chars = password.chars().count();
    (1..=128).contains(&chars)
}

fn validate_password(password: &str) -> Result<(), ApiError> {
    let length = password.chars().count();
    if !(8..=128).contains(&length) {
        return Err(ApiError::BadRequest(
            "password must contain 8 to 128 characters".to_owned(),
        ));
    }
    Ok(())
}

fn is_unique_violation(error: &sqlx_core::error::Error) -> bool {
    error
        .as_database_error()
        .is_some_and(|db_err| db_err.code().as_deref() == Some("23505"))
}

pub(crate) fn client_ip_key(
    headers: &HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
    trust_proxy: bool,
) -> String {
    if trust_proxy {
        for header in ["cf-connecting-ip", "x-real-ip", "x-forwarded-for"] {
            if let Some(value) = headers
                .get(header)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.split(',').next())
                .map(str::trim)
                .filter(|v| !v.is_empty() && v.len() <= 64)
            {
                return value.to_owned();
            }
        }
    }
    connect_info
        .map(|Extension(ConnectInfo(addr))| addr.ip().to_string())
        .unwrap_or_else(|| "unknown".to_owned())
}

pub(crate) struct AuthRateLimiter {
    max_requests: usize,
    window: Duration,
    buckets: Mutex<HashMap<String, Vec<Instant>>>,
}

impl AuthRateLimiter {
    pub(crate) fn new(max_requests: usize, window: Duration) -> Self {
        Self {
            max_requests,
            window,
            buckets: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) fn allow(&self, key: &str, now: Instant) -> bool {
        let mut buckets = self.buckets.lock().unwrap_or_else(|e| e.into_inner());
        let cutoff = now.checked_sub(self.window);
        if buckets.len() > 2048 {
            buckets.retain(|_, entries| {
                entries.retain(|ts| cutoff.is_none_or(|c| *ts > c));
                !entries.is_empty()
            });
        }
        let entries = buckets.entry(key.to_owned()).or_default();
        entries.retain(|ts| cutoff.is_none_or(|c| *ts > c));
        if entries.len() >= self.max_requests {
            return false;
        }
        entries.push(now);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn multibyte_passwords_match_character_limit_in_register_and_login() {
        let cjk_50 = "壁".repeat(50);
        assert!(cjk_50.len() > 128);
        assert_eq!(cjk_50.chars().count(), 50);
        assert!(validate_password(&cjk_50).is_ok());
        assert!(is_valid_login_password(&cjk_50));
    }
}
