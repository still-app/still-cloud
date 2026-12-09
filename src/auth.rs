use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::Result;
use axum::{
    body::Body,
    extract::State,
    http::{Request, header::AUTHORIZATION},
    middleware::Next,
    response::Response,
};
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode, decode_header, jwk::JwkSet};
use serde::Deserialize;
use tokio::sync::{Mutex, RwLock};
use tracing::warn;

use crate::{
    ApiError, AppState,
    config::OidcConfig,
    local_auth::LocalAuth,
    storage::{ensure_user, require_local_user},
};

#[cfg(test)]
#[path = "auth_lifecycle_tests.rs"]
mod lifecycle_tests;

enum TokenSource {
    Local,
    Oidc,
}

struct ValidatedToken {
    claims: TokenClaims,
    source: TokenSource,
}

const JWKS_REFRESH_COOLDOWN: Duration = Duration::from_secs(30);

struct OidcValidator {
    issuer: String,
    audience: String,
    jwks_url: String,
    client_id: String,
    client: reqwest::Client,
    keys: RwLock<HashMap<String, DecodingKey>>,
    refresh_gate: Mutex<Option<Instant>>,
}

impl OidcValidator {
    async fn new(config: OidcConfig) -> Result<Self> {
        let value = Self {
            issuer: config.issuer,
            audience: config.audience,
            jwks_url: config.jwks_url,
            client_id: config.client_id,
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .build()?,
            keys: RwLock::new(HashMap::new()),
            refresh_gate: Mutex::new(None),
        };
        value.refresh_keys().await?;
        Ok(value)
    }

    async fn validate(&self, token: &str, kid: &str) -> Result<TokenClaims, ApiError> {
        let key = self.key(kid).await?;
        let mut validation = Validation::new(Algorithm::RS256);
        validation.set_issuer(&[self.issuer.as_str()]);
        validation.set_audience(&[self.audience.as_str()]);
        validation.set_required_spec_claims(&["exp", "iss", "sub", "aud"]);
        validation.leeway = 30;
        decode::<TokenClaims>(token, &key, &validation)
            .map(|data| data.claims)
            .map_err(|error| {
                warn!(%error, "OIDC token rejected");
                ApiError::Unauthorized
            })
    }

    async fn key(&self, kid: &str) -> Result<DecodingKey, ApiError> {
        if let Some(key) = self.keys.read().await.get(kid).cloned() {
            return Ok(key);
        }
        {
            let mut last_refresh = self.refresh_gate.lock().await;
            if let Some(key) = self.keys.read().await.get(kid).cloned() {
                return Ok(key);
            }
            let now = Instant::now();
            if last_refresh
                .is_some_and(|at| now.saturating_duration_since(at) < JWKS_REFRESH_COOLDOWN)
            {
                return Err(ApiError::Unauthorized);
            }
            *last_refresh = Some(now);
            self.refresh_keys()
                .await
                .map_err(|_| ApiError::ServiceUnavailable)?;
        }
        self.keys
            .read()
            .await
            .get(kid)
            .cloned()
            .ok_or(ApiError::Unauthorized)
    }

    async fn refresh_keys(&self) -> Result<()> {
        let jwks = self
            .client
            .get(&self.jwks_url)
            .send()
            .await?
            .error_for_status()?
            .json::<JwkSet>()
            .await?;
        let mut keys = HashMap::new();
        for jwk in &jwks.keys {
            if let Some(kid) = &jwk.common.key_id
                && let Ok(key) = DecodingKey::from_jwk(jwk)
            {
                keys.insert(kid.clone(), key);
            }
        }
        anyhow::ensure!(!keys.is_empty(), "OIDC JWKS did not contain usable keys");
        *self.keys.write().await = keys;
        Ok(())
    }
}

pub(crate) struct Authenticator {
    oidc: Option<OidcValidator>,
    local: Option<Arc<LocalAuth>>,
}

impl Authenticator {
    pub(crate) async fn new(
        oidc_config: Option<OidcConfig>,
        local: Option<Arc<LocalAuth>>,
    ) -> Result<Self> {
        anyhow::ensure!(
            oidc_config.is_some() || local.is_some(),
            "at least one authentication mode (OIDC or local) must be enabled"
        );
        let oidc = match oidc_config {
            Some(cfg) => Some(OidcValidator::new(cfg).await?),
            None => None,
        };
        Ok(Self { oidc, local })
    }

    pub(crate) fn local(&self) -> Option<&Arc<LocalAuth>> {
        self.local.as_ref()
    }

    pub(crate) fn oidc_info(&self) -> Option<(&str, &str)> {
        self.oidc
            .as_ref()
            .map(|validator| (validator.issuer.as_str(), validator.client_id.as_str()))
    }

    pub(crate) fn auth_modes(&self) -> Vec<&'static str> {
        let mut modes = Vec::new();
        if self.local.is_some() {
            modes.push("password");
        }
        if self.oidc.is_some() {
            modes.push("oidc");
        }
        modes
    }

    async fn validate(&self, token: &str) -> Result<ValidatedToken, ApiError> {
        let header = decode_header(token).map_err(|_| ApiError::Unauthorized)?;
        match header.alg {
            Algorithm::HS256 => {
                let local = self.local.as_ref().ok_or(ApiError::Unauthorized)?;
                local
                    .validate_access_token(token)
                    .map(|claims| ValidatedToken {
                        claims,
                        source: TokenSource::Local,
                    })
            }
            Algorithm::RS256 => {
                let oidc = self.oidc.as_ref().ok_or(ApiError::Unauthorized)?;
                let kid = header.kid.ok_or(ApiError::Unauthorized)?;
                oidc.validate(token, &kid)
                    .await
                    .map(|claims| ValidatedToken {
                        claims,
                        source: TokenSource::Oidc,
                    })
            }
            _ => Err(ApiError::Unauthorized),
        }
    }
}

#[derive(Debug, Deserialize)]
pub(crate) struct TokenClaims {
    pub(crate) sub: String,
    pub(crate) email: Option<String>,
    #[serde(default)]
    pub(crate) email_verified: bool,
    #[allow(dead_code)]
    exp: usize,
    #[allow(dead_code)]
    iss: String,
    #[allow(dead_code)]
    aud: Audience,
}

impl TokenClaims {
    pub(crate) fn require_verified_email(&self) -> Result<(), ApiError> {
        if self.email_verified
            && self
                .email
                .as_ref()
                .is_some_and(|email| !email.trim().is_empty())
        {
            Ok(())
        } else {
            Err(ApiError::EmailVerificationRequired)
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
#[allow(dead_code)]
enum Audience {
    One(String),
    Many(Vec<String>),
}

#[derive(Clone)]
pub(crate) struct AuthUser {
    pub(crate) id: String,
    pub(crate) email: Option<String>,
}

pub(crate) async fn require_auth(
    State(state): State<AppState>,
    mut request: Request<Body>,
    next: Next,
) -> Result<Response, ApiError> {
    let authorization = request
        .headers()
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .ok_or(ApiError::Unauthorized)?;
    let token = authorization
        .strip_prefix("Bearer ")
        .ok_or(ApiError::Unauthorized)?;
    let ValidatedToken { claims, source } = state.auth.validate(token).await?;
    claims.require_verified_email()?;
    match source {
        // Local accounts are provisioned only by registration. A still-valid
        // JWT must never recreate an account removed by the owner.
        TokenSource::Local => require_local_user(&state.db, &claims.sub).await?,
        TokenSource::Oidc => ensure_user(&state.db, &claims, state.signup_policy).await?,
    }
    request.extensions_mut().insert(AuthUser {
        id: claims.sub,
        email: claims.email,
    });
    Ok(next.run(request).await)
}
