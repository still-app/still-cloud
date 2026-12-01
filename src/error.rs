use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde_json::json;
use sqlx_core::error::Error as SqlxError;
use tracing::warn;

#[derive(Debug)]
pub(crate) enum ApiError {
    BadRequest(String),
    Unauthorized,
    InvalidCredentials,
    InvalidGrant,
    EmailVerificationRequired,
    Forbidden(String),
    DeviceLimitReached(String),
    RegistrationDisabled,
    InvalidInviteCode,
    Conflict { code: &'static str, message: String },
    PaymentRequired,
    NotFound,
    PayloadTooLarge(String),
    QuotaExceeded(String),
    TooManyRequests,
    ServiceUnavailable,
    UpstreamUnavailable,
    BillingUnavailable,
    BillingAccountInUse,
    Database(SqlxError),
    Internal(String),
}

impl From<SqlxError> for ApiError {
    fn from(value: SqlxError) -> Self {
        Self::Database(value)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, code, message) = match self {
            Self::BadRequest(message) => (StatusCode::BAD_REQUEST, "bad_request", message),
            Self::Unauthorized => (
                StatusCode::UNAUTHORIZED,
                "unauthorized",
                "a valid bearer token is required".to_owned(),
            ),
            Self::InvalidCredentials => (
                StatusCode::UNAUTHORIZED,
                "invalid_credentials",
                "invalid email or password".to_owned(),
            ),
            Self::InvalidGrant => (
                StatusCode::UNAUTHORIZED,
                "invalid_grant",
                "refresh token is invalid, expired, or revoked".to_owned(),
            ),
            Self::EmailVerificationRequired => (
                StatusCode::FORBIDDEN,
                "email_verification_required",
                "verify your email address before using Still Cloud".to_owned(),
            ),
            Self::Forbidden(message) => (StatusCode::FORBIDDEN, "forbidden", message),
            Self::DeviceLimitReached(message) => {
                (StatusCode::FORBIDDEN, "device_limit_reached", message)
            }
            Self::RegistrationDisabled => (
                StatusCode::FORBIDDEN,
                "registration_disabled",
                "new account registration is disabled on this server".to_owned(),
            ),
            Self::InvalidInviteCode => (
                StatusCode::FORBIDDEN,
                "invalid_invite_code",
                "a valid invite code is required to register on this server".to_owned(),
            ),
            Self::Conflict { code, message } => (StatusCode::CONFLICT, code, message),
            Self::PaymentRequired => (
                StatusCode::PAYMENT_REQUIRED,
                "sync_entitlement_required",
                "an active Still Sync entitlement is required".to_owned(),
            ),
            Self::NotFound => (
                StatusCode::NOT_FOUND,
                "not_found",
                "resource not found".to_owned(),
            ),
            Self::PayloadTooLarge(message) => {
                (StatusCode::PAYLOAD_TOO_LARGE, "payload_too_large", message)
            }
            Self::QuotaExceeded(message) => (
                StatusCode::PAYLOAD_TOO_LARGE,
                "blob_quota_exceeded",
                message,
            ),
            Self::TooManyRequests => (
                StatusCode::TOO_MANY_REQUESTS,
                "rate_limited",
                "too many requests; try again shortly".to_owned(),
            ),
            Self::ServiceUnavailable => (
                StatusCode::SERVICE_UNAVAILABLE,
                "identity_unavailable",
                "identity validation is temporarily unavailable".to_owned(),
            ),
            Self::UpstreamUnavailable => (
                StatusCode::SERVICE_UNAVAILABLE,
                "upstream_unavailable",
                "upstream photography relay is not configured or temporarily unavailable"
                    .to_owned(),
            ),
            Self::BillingUnavailable => (
                StatusCode::SERVICE_UNAVAILABLE,
                "billing_unavailable",
                "billing is not configured or is temporarily unavailable".to_owned(),
            ),
            Self::BillingAccountInUse => (
                StatusCode::CONFLICT,
                "billing_account_in_use",
                "end your subscription in the customer portal before deleting cloud data"
                    .to_owned(),
            ),
            Self::Database(error) => {
                warn!(%error, "database request failed");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "internal_error",
                    "the request could not be completed".to_owned(),
                )
            }
            Self::Internal(error) => {
                warn!(%error, "internal request error");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "internal_error",
                    "the request could not be completed".to_owned(),
                )
            }
        };
        (
            status,
            Json(json!({"error": {"code": code, "message": message}})),
        )
            .into_response()
    }
}
