use std::{
    collections::HashMap,
    fs,
    time::{Duration, Instant},
};

use axum::http::{HeaderMap, HeaderValue, header::CONTENT_TYPE};
use chrono::Utc;
use serde_json::json;
use uuid::Uuid;

use crate::{
    auth::TokenClaims,
    config::{CloudMode, Config},
    local_auth::{
        AuthRateLimiter, LocalAuth, PBKDF2_ITERATIONS, constant_time_eq, hash_password,
        hash_password_with_iterations, pbkdf2_hmac_sha256, verify_password,
    },
    sync::{ClientChange, validate_change},
    wallpaper_sync::{extract_device_id, purge_user_blobs, validate_target_mode},
    wallpaper_sync_blobs::{blob_path, user_blob_dir, validate_mime_type, validate_sha256},
};

#[test]
fn cloud_access_requires_an_explicit_verified_email_claim() {
    let mut claims: TokenClaims = serde_json::from_value(json!({
        "sub": "test-user", "email": "user@example.invalid", "exp": 1,
        "iss": "https://id.example.invalid/realms/still", "aud": "still-api"
    }))
    .unwrap();
    assert!(claims.require_verified_email().is_err());
    claims.email_verified = true;
    assert!(claims.require_verified_email().is_ok());
    claims.email = None;
    assert!(claims.require_verified_email().is_err());
}

#[test]
fn rejects_unknown_sync_entities_and_accepts_metadata_override_and_taste_profile() {
    let unknown = ClientChange {
        client_change_id: Uuid::new_v4(),
        entity_type: "wallpaper_file".to_owned(),
        entity_id: "asset-1".to_owned(),
        operation: "upsert".to_owned(),
        payload: Some(json!({"remoteId": "abc"})),
        changed_at: Utc::now(),
    };
    assert!(validate_change(&unknown).is_err());

    for entity_type in [
        "metadata_override",
        "taste_profile",
        "widget_instance",
        "widget_plugin",
    ] {
        let upsert = ClientChange {
            client_change_id: Uuid::new_v4(),
            entity_type: entity_type.to_owned(),
            entity_id: "entity-1".to_owned(),
            operation: "upsert".to_owned(),
            payload: Some(json!({"title": "Alpine Ridge"})),
            changed_at: Utc::now(),
        };
        assert!(
            validate_change(&upsert).is_ok(),
            "{entity_type} upsert should pass"
        );

        let delete = ClientChange {
            client_change_id: Uuid::new_v4(),
            entity_type: entity_type.to_owned(),
            entity_id: "entity-1".to_owned(),
            operation: "delete".to_owned(),
            payload: None,
            changed_at: Utc::now(),
        };
        assert!(
            validate_change(&delete).is_ok(),
            "{entity_type} delete should pass"
        );
    }
}

#[test]
fn imported_widget_text_has_a_bounded_larger_budget_without_relaxing_other_entities() {
    let mut change = ClientChange {
        client_change_id: Uuid::new_v4(),
        entity_type: "widget_instance".into(),
        entity_id: "quote-one".into(),
        operation: "upsert".into(),
        payload: Some(
            json!({"text_sources": {"quote": [{"type": "imported", "entries": [{"text": "x".repeat(100 * 1024)}]}]}}),
        ),
        changed_at: Utc::now(),
    };
    assert!(validate_change(&change).is_ok());
    change.entity_type = "preference".into();
    assert!(validate_change(&change).is_err());
    change.entity_type = "widget_plugin".into();
    assert!(validate_change(&change).is_err());
    change.entity_type = "widget_instance".into();
    change.payload = Some(json!({"text": "x".repeat(512 * 1024)}));
    assert!(validate_change(&change).is_err());
}

#[test]
fn requires_payload_for_upserts_but_not_deletes() {
    let mut change = ClientChange {
        client_change_id: Uuid::new_v4(),
        entity_type: "favorite".to_owned(),
        entity_id: "asset-1".to_owned(),
        operation: "upsert".to_owned(),
        payload: None,
        changed_at: Utc::now(),
    };
    assert!(validate_change(&change).is_err());
    change.operation = "delete".to_owned();
    assert!(validate_change(&change).is_ok());
}

#[test]
fn pbkdf2_hmac_sha256_matches_test_vector_and_verifies_passwords() {
    // RFC 7914 / standard PBKDF2-HMAC-SHA256 vector: P="password", S="salt", c=1, dkLen=32
    let mut out = [0u8; 32];
    pbkdf2_hmac_sha256(b"password", b"salt", 1, &mut out);
    assert_eq!(
        hex::encode(out),
        "120fb6cffcf8b32c43e7225256c4f837a86548c92ccc35480805987cb70be17b"
    );

    // c=2 vector
    pbkdf2_hmac_sha256(b"password", b"salt", 2, &mut out);
    assert_eq!(
        hex::encode(out),
        "ae4d0c95af6b46d32d0adff928f06dd02a303f8ef3c251dfd6e2d85a95474c43"
    );

    // Fast iteration roundtrip + malformed inputs
    let fast_hash = hash_password_with_iterations("correct-horse-battery", 1_000);
    assert!(fast_hash.starts_with("pbkdf2_sha256$1000$"));
    assert!(verify_password("correct-horse-battery", &fast_hash));
    assert!(!verify_password("wrong-password", &fast_hash));
    assert!(!verify_password(
        "correct-horse-battery",
        "pbkdf2_sha256$0$aa$bb"
    ));
    assert!(!verify_password("correct-horse-battery", "bcrypt$10$aa$bb"));

    // Production OWASP 600,000 iteration roundtrip
    assert_eq!(PBKDF2_ITERATIONS, 600_000);
    let owasp_hash = hash_password("StillSelfHosted!2026");
    assert!(owasp_hash.starts_with("pbkdf2_sha256$600000$"));
    assert!(verify_password("StillSelfHosted!2026", &owasp_hash));
    assert!(!verify_password("StillSelfHosted!2025", &owasp_hash));

    assert!(constant_time_eq(b"secret", b"secret"));
    assert!(!constant_time_eq(b"secret", b"secrex"));
    assert!(!constant_time_eq(b"secret", b"short"));
}

#[test]
fn local_hs256_jwt_roundtrip_and_secret_isolation() {
    let secret = b"0123456789abcdef0123456789abcdef";
    let other_secret = b"fedcba9876543210fedcba9876543210";
    let local = LocalAuth::new(secret, true, None);
    let other = LocalAuth::new(other_secret, true, None);

    let (token, ttl) = local
        .issue_access_token("local:user-123", "owner@example.test")
        .unwrap();
    assert_eq!(ttl, 3600);

    let claims = local.validate_access_token(&token).unwrap();
    assert_eq!(claims.sub, "local:user-123");
    assert_eq!(claims.email.as_deref(), Some("owner@example.test"));
    assert!(claims.email_verified);
    assert!(claims.require_verified_email().is_ok());

    assert!(other.validate_access_token(&token).is_err());
    assert!(local.validate_access_token("not.a.jwt").is_err());
}

#[test]
fn auth_rate_limiter_enforces_window_per_ip() {
    let limiter = AuthRateLimiter::new(3, Duration::from_secs(60));
    let start = Instant::now();
    assert!(limiter.allow("10.0.0.1", start));
    assert!(limiter.allow("10.0.0.1", start + Duration::from_secs(1)));
    assert!(limiter.allow("10.0.0.1", start + Duration::from_secs(2)));
    assert!(!limiter.allow("10.0.0.1", start + Duration::from_secs(3)));
    // Independent IP is still allowed.
    assert!(limiter.allow("10.0.0.2", start + Duration::from_secs(3)));
    // Window expires after 60s.
    assert!(limiter.allow("10.0.0.1", start + Duration::from_secs(61)));
}

#[test]
fn config_parses_hosted_and_self_hosted_modes_and_persists_jwt_secret() {
    let temp_dir = std::env::temp_dir().join(format!("still-cloud-cfg-test-{}", Uuid::new_v4()));
    let blob_dir = temp_dir.join("blobs");

    // Hosted mode requires OIDC env vars.
    let hosted_missing_oidc = HashMap::from([("DATABASE_PASSWORD", "dbpass".to_owned())]);
    assert!(Config::from_lookup(|k| hosted_missing_oidc.get(k).cloned()).is_err());

    // Hosted mode with OIDC succeeds and uses 256 MB default blob quota.
    let hosted_valid = HashMap::from([
        ("DATABASE_PASSWORD", "dbpass".to_owned()),
        (
            "OIDC_ISSUER",
            "https://id.example.test/realms/still".to_owned(),
        ),
        ("OIDC_AUDIENCE", "still-api".to_owned()),
        (
            "OIDC_JWKS_URL",
            "https://id.example.test/realms/still/certs".to_owned(),
        ),
    ]);
    let hosted_cfg = Config::from_lookup(|k| hosted_valid.get(k).cloned()).unwrap();
    assert_eq!(hosted_cfg.mode, CloudMode::Hosted);
    assert!(hosted_cfg.oidc.is_some());
    assert!(hosted_cfg.jwt_secret.is_none());
    assert_eq!(hosted_cfg.max_user_blob_quota_bytes, 50 * 1024 * 1024);
    assert_eq!(hosted_cfg.blob_ttl_hours, 72);

    // Self-hosted mode works without OIDC, auto-generates & persists .jwt-secret, defaults to 4096 MB.
    let self_hosted_env = HashMap::from([
        ("STILL_CLOUD_MODE", "self_hosted".to_owned()),
        ("DATABASE_PASSWORD", "dbpass".to_owned()),
        (
            "STILL_CLOUD_BLOB_DIR",
            blob_dir.to_string_lossy().into_owned(),
        ),
        ("STILL_ALLOW_REGISTRATION", "false".to_owned()),
        ("STILL_REGISTRATION_INVITE_CODE", "my-invite".to_owned()),
    ]);
    let first = Config::from_lookup(|k| self_hosted_env.get(k).cloned()).unwrap();
    assert_eq!(first.mode, CloudMode::SelfHosted);
    assert!(first.oidc.is_none());
    assert!(!first.allow_registration);
    assert_eq!(first.registration_invite_code.as_deref(), Some("my-invite"));
    assert_eq!(first.max_user_blob_quota_bytes, 4096 * 1024 * 1024);
    let generated_secret = first.jwt_secret.clone().unwrap();
    assert!(generated_secret.len() >= 32);
    assert!(blob_dir.join(".jwt-secret").is_file());

    // Second boot reuses the exact persisted secret.
    let second = Config::from_lookup(|k| self_hosted_env.get(k).cloned()).unwrap();
    assert_eq!(second.jwt_secret.unwrap(), generated_secret);

    // Explicit short STILL_JWT_SECRET is rejected.
    let short_secret = HashMap::from([
        ("STILL_CLOUD_MODE", "self_hosted".to_owned()),
        ("DATABASE_PASSWORD", "dbpass".to_owned()),
        ("STILL_JWT_SECRET", "too-short".to_owned()),
    ]);
    assert!(Config::from_lookup(|k| short_secret.get(k).cloned()).is_err());

    let _ = fs::remove_dir_all(&temp_dir);
}

#[test]
fn wallpaper_sync_validates_sha256_mime_target_mode_and_device_id() {
    let valid_hash = "A".repeat(64);
    assert_eq!(validate_sha256(&valid_hash).unwrap(), "a".repeat(64));
    assert!(validate_sha256("short").is_err());
    assert!(validate_sha256(&"g".repeat(64)).is_err());

    let mut headers = HeaderMap::new();
    headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_static("image/png; charset=binary"),
    );
    assert_eq!(validate_mime_type(&headers).unwrap(), "image/png");
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("image/svg+xml"));
    assert!(validate_mime_type(&headers).is_err());

    assert!(validate_target_mode("all_authorized").is_ok());
    assert!(validate_target_mode("selected_devices").is_ok());
    assert!(validate_target_mode("device_groups").is_ok());
    assert!(validate_target_mode("public").is_err());

    headers.insert("x-still-device-id", HeaderValue::from_static("dev-1"));
    assert_eq!(
        extract_device_id(&headers, Some("dev-1"), None).unwrap(),
        "dev-1"
    );
    assert!(extract_device_id(&headers, Some("dev-2"), None).is_err());
    assert!(extract_device_id(&HeaderMap::new(), None, None).is_err());
}

#[tokio::test]
async fn purge_user_blobs_removes_only_target_user_and_blocks_traversal() {
    let root = std::env::temp_dir().join(format!("still-cloud-blob-test-{}", Uuid::new_v4()));
    let user_a = "user-a-123";
    let user_b = "../escape/user-b";
    let sha = "a".repeat(64);

    let dir_a = user_blob_dir(&root, user_a);
    let dir_b = user_blob_dir(&root, user_b);
    assert!(dir_b.starts_with(&root));
    assert_ne!(dir_a, dir_b);

    fs::create_dir_all(&dir_a).unwrap();
    fs::create_dir_all(&dir_b).unwrap();
    fs::write(blob_path(&root, user_a, &sha), b"aaa").unwrap();
    fs::write(blob_path(&root, user_b, &sha), b"bbb").unwrap();

    purge_user_blobs(&root, None, user_a, &[]).await;
    assert!(!dir_a.exists());
    assert!(blob_path(&root, user_b, &sha).is_file());

    purge_user_blobs(&root, None, user_b, &[]).await;
    assert!(!dir_b.exists());
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn config_parses_social_providers_and_latest_release_file() {
    let env = HashMap::from([
        ("STILL_CLOUD_MODE", "hosted".to_owned()),
        ("DATABASE_PASSWORD", "dbpass".to_owned()),
        (
            "OIDC_ISSUER",
            "https://id.numolen.com/realms/still".to_owned(),
        ),
        ("OIDC_AUDIENCE", "still-api".to_owned()),
        (
            "OIDC_JWKS_URL",
            "https://id.numolen.com/realms/still/protocol/openid-connect/certs".to_owned(),
        ),
        (
            "STILL_SOCIAL_PROVIDERS",
            " Google, apple, google , github , ".to_owned(),
        ),
        (
            "STILL_LATEST_RELEASE_FILE",
            "/etc/still/latest-release.json".to_owned(),
        ),
    ]);
    let config = Config::from_lookup(|k| env.get(k).cloned()).unwrap();
    assert_eq!(config.social_providers, vec!["google", "apple", "github"]);
    assert_eq!(
        config.latest_release_file.as_deref(),
        Some(std::path::Path::new("/etc/still/latest-release.json"))
    );

    let manifest_json = json!({
        "version": "0.1.0",
        "tag": "v0.1.0",
        "publishedAt": "2026-12-01T12:00:00Z",
        "notesUrl": "https://still.numolen.com/en/download/",
        "platforms": {
            "windows": {
                "url": "https://still.numolen.com/releases/Still-0.1.0-windows-x64-portable.zip",
                "sha256": "abc123",
                "packageType": "zip"
            }
        }
    });
    let parsed: crate::routes::LatestReleaseManifest =
        serde_json::from_value(manifest_json).unwrap();
    assert_eq!(parsed.version, "0.1.0");
    assert_eq!(
        parsed.platforms["windows"].package_type.as_deref(),
        Some("zip")
    );
    assert!(parsed.platforms["windows"].fallback_urls.is_empty());

    let with_fallback = json!({
        "version": "0.1.4",
        "tag": "v0.1.4",
        "platforms": {
            "windows": {
                "url": "https://releases.still.numolen.com/v0.1.4/still-v0.1.4-windows-x64-setup.exe",
                "fallbackUrls": ["https://github.com/still-app/still/releases/download/v0.1.4/still-v0.1.4-windows-x64-setup.exe"],
                "sha256": "abc123",
                "packageType": "installer-exe"
            }
        }
    });
    let parsed_fb: crate::routes::LatestReleaseManifest =
        serde_json::from_value(with_fallback).unwrap();
    assert_eq!(
        parsed_fb.platforms["windows"].fallback_urls,
        vec![
            "https://github.com/still-app/still/releases/download/v0.1.4/still-v0.1.4-windows-x64-setup.exe"
        ]
    );
    let roundtrip = serde_json::to_value(&parsed_fb).unwrap();
    assert_eq!(
        roundtrip["platforms"]["windows"]["fallbackUrls"][0],
        "https://github.com/still-app/still/releases/download/v0.1.4/still-v0.1.4-windows-x64-setup.exe"
    );
}

#[test]
fn device_p2p_metadata_validation_accepts_object_and_rejects_oversized_or_non_object() {
    let valid: crate::routes::DeviceInput = serde_json::from_value(json!({
        "name": "MacBook Pro",
        "platform": "macos",
        "clientVersion": "0.1.0",
        "p2pMetadata": {
            "lanPort": 49152,
            "hosts": ["192.168.1.42", "fd00::12"],
            "certSha256": "a".repeat(64)
        }
    }))
    .unwrap();
    assert!(crate::routes::validate_device("dev-mac-1", &valid).is_ok());

    let non_object: crate::routes::DeviceInput = serde_json::from_value(json!({
        "name": "MacBook Pro",
        "platform": "macos",
        "clientVersion": "0.1.0",
        "p2pMetadata": ["192.168.1.42"]
    }))
    .unwrap();
    assert!(crate::routes::validate_device("dev-mac-1", &non_object).is_err());

    let oversized: crate::routes::DeviceInput = serde_json::from_value(json!({
        "name": "MacBook Pro",
        "platform": "macos",
        "clientVersion": "0.1.0",
        "p2pMetadata": {
            "blob": "x".repeat(4200)
        }
    }))
    .unwrap();
    assert!(crate::routes::validate_device("dev-mac-1", &oversized).is_err());
}
