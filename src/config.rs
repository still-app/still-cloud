use std::{
    env, fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    str::FromStr,
};

use anyhow::{Context, Result, anyhow, ensure};
use sha2::{Digest, Sha256};
use sqlx_postgres::{PgConnectOptions, PgSslMode};
use uuid::Uuid;

const DEFAULT_HOSTED_BLOB_QUOTA_MB: u64 = 50;
const DEFAULT_SELF_HOSTED_BLOB_QUOTA_MB: u64 = 4096;
const DEFAULT_HOSTED_BLOB_TTL_HOURS: i64 = 72;
const MIN_JWT_SECRET_BYTES: usize = 32;
const JWT_SECRET_FILENAME: &str = ".jwt-secret";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CloudMode {
    Hosted,
    SelfHosted,
}

/// Access granted when creating an account, independent of a payment provider.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SignupPolicy {
    SelfHosted,
    HostedPreview,
    HostedFree,
}

impl CloudMode {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Hosted => "hosted",
            Self::SelfHosted => "self_hosted",
        }
    }

    pub(crate) fn parse(raw: &str) -> Result<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "" | "hosted" => Ok(Self::Hosted),
            "self_hosted" | "self-hosted" | "selfhosted" => Ok(Self::SelfHosted),
            other => Err(anyhow!(
                "STILL_CLOUD_MODE must be 'hosted' or 'self_hosted' (got '{other}')"
            )),
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct OidcConfig {
    pub(crate) issuer: String,
    pub(crate) audience: String,
    pub(crate) jwks_url: String,
    pub(crate) client_id: String,
}

pub(crate) struct Config {
    pub(crate) mode: CloudMode,
    pub(crate) signup_policy: SignupPolicy,
    pub(crate) bind: SocketAddr,
    pub(crate) database: PgConnectOptions,
    pub(crate) oidc: Option<OidcConfig>,
    pub(crate) jwt_secret: Option<Vec<u8>>,
    pub(crate) allow_registration: bool,
    pub(crate) registration_invite_code: Option<String>,
    pub(crate) max_user_blob_quota_bytes: i64,
    pub(crate) blob_ttl_hours: i64,
    pub(crate) blob_dir: PathBuf,
    pub(crate) r2: Option<crate::r2_storage::R2Config>,
    pub(crate) unsplash_access_key: Option<String>,
    pub(crate) social_providers: Vec<String>,
    pub(crate) latest_release_file: Option<PathBuf>,
    pub(crate) trust_proxy: bool,
}

impl Config {
    pub(crate) fn from_env() -> Result<Self> {
        Self::from_lookup(|name| env::var(name).ok())
    }

    pub(crate) fn from_lookup<F>(lookup: F) -> Result<Self>
    where
        F: Fn(&str) -> Option<String>,
    {
        let mode = match lookup("STILL_CLOUD_MODE") {
            Some(value) => CloudMode::parse(&value)?,
            None => CloudMode::Hosted,
        };
        let preview = match lookup("STILL_HOSTED_PREVIEW_ENABLED") {
            Some(raw) => parse_bool("STILL_HOSTED_PREVIEW_ENABLED", &raw)?,
            None => false,
        };
        let signup_policy = match mode {
            CloudMode::SelfHosted => SignupPolicy::SelfHosted,
            CloudMode::Hosted if preview => SignupPolicy::HostedPreview,
            CloudMode::Hosted => SignupPolicy::HostedFree,
        };
        let bind: SocketAddr = lookup("STILL_CLOUD_BIND")
            .unwrap_or_else(|| "0.0.0.0:8080".to_owned())
            .parse()
            .context("STILL_CLOUD_BIND must be a socket address")?;
        let blob_dir = lookup("STILL_CLOUD_BLOB_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("./still-cloud-blobs"));
        let database = database_options(&lookup)?;
        let oidc = oidc_config(mode, &lookup)?;
        let jwt_secret = match mode {
            CloudMode::Hosted => None,
            CloudMode::SelfHosted => Some(load_or_generate_jwt_secret(&lookup, &blob_dir)?),
        };
        let allow_registration = match lookup("STILL_ALLOW_REGISTRATION") {
            Some(raw) => parse_bool("STILL_ALLOW_REGISTRATION", &raw)?,
            None => true,
        };
        let registration_invite_code = lookup("STILL_REGISTRATION_INVITE_CODE")
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty());

        let default_quota_mb = match mode {
            CloudMode::Hosted => DEFAULT_HOSTED_BLOB_QUOTA_MB,
            CloudMode::SelfHosted => DEFAULT_SELF_HOSTED_BLOB_QUOTA_MB,
        };
        let quota_mb = match lookup("STILL_MAX_USER_BLOB_QUOTA_MB") {
            Some(raw) => raw
                .trim()
                .parse::<u64>()
                .context("STILL_MAX_USER_BLOB_QUOTA_MB must be a non-negative integer")?,
            None => default_quota_mb,
        };
        let max_user_blob_quota_bytes = i64::try_from(
            quota_mb
                .checked_mul(1024 * 1024)
                .context("STILL_MAX_USER_BLOB_QUOTA_MB overflow")?,
        )
        .context("STILL_MAX_USER_BLOB_QUOTA_MB exceeds supported range")?;

        let default_ttl_hours = match mode {
            CloudMode::Hosted => DEFAULT_HOSTED_BLOB_TTL_HOURS,
            CloudMode::SelfHosted => 0,
        };
        let blob_ttl_hours = match lookup("STILL_BLOB_TTL_HOURS") {
            Some(raw) => raw
                .trim()
                .parse::<i64>()
                .context("STILL_BLOB_TTL_HOURS must be a non-negative integer")?,
            None => default_ttl_hours,
        };
        ensure!(
            (0..=24 * 30).contains(&blob_ttl_hours),
            "STILL_BLOB_TTL_HOURS must be between 0 and 720"
        );

        let r2 = r2_config(&lookup)?;
        let unsplash_access_key = secret_or_file(
            &lookup,
            "STILL_UNSPLASH_ACCESS_KEY",
            "STILL_UNSPLASH_ACCESS_KEY_FILE",
        )?;
        let social_providers = parse_social_providers(lookup("STILL_SOCIAL_PROVIDERS").as_deref());
        let latest_release_file = non_empty(lookup("STILL_LATEST_RELEASE_FILE")).map(PathBuf::from);

        let trust_proxy = match lookup("STILL_TRUST_PROXY") {
            Some(raw) => parse_bool("STILL_TRUST_PROXY", &raw)?,
            None => false,
        };

        Ok(Self {
            mode,
            signup_policy,
            bind,
            database,
            oidc,
            jwt_secret,
            allow_registration,
            registration_invite_code,
            max_user_blob_quota_bytes,
            blob_ttl_hours,
            blob_dir,
            r2,
            unsplash_access_key,
            social_providers,
            latest_release_file,
            trust_proxy,
        })
    }
}

fn parse_social_providers(raw: Option<&str>) -> Vec<String> {
    let mut providers = Vec::new();
    let Some(raw) = raw else {
        return providers;
    };
    for part in raw.split(',') {
        let normalized = part.trim().to_ascii_lowercase();
        if !normalized.is_empty() && !providers.contains(&normalized) {
            providers.push(normalized);
        }
    }
    providers
}

fn oidc_config<F>(mode: CloudMode, lookup: &F) -> Result<Option<OidcConfig>>
where
    F: Fn(&str) -> Option<String>,
{
    let issuer = non_empty(lookup("OIDC_ISSUER"));
    let audience = non_empty(lookup("OIDC_AUDIENCE"));
    let jwks_url = non_empty(lookup("OIDC_JWKS_URL"));
    let client_id = non_empty(lookup("OIDC_CLIENT_ID")).unwrap_or_else(|| "still-desktop".into());

    match (issuer, audience, jwks_url) {
        (Some(issuer), Some(audience), Some(jwks_url)) => Ok(Some(OidcConfig {
            issuer,
            audience,
            jwks_url,
            client_id,
        })),
        (None, None, None) if mode == CloudMode::SelfHosted => Ok(None),
        (issuer, audience, jwks_url) => {
            let mut missing = Vec::new();
            if issuer.is_none() {
                missing.push("OIDC_ISSUER");
            }
            if audience.is_none() {
                missing.push("OIDC_AUDIENCE");
            }
            if jwks_url.is_none() {
                missing.push("OIDC_JWKS_URL");
            }
            Err(anyhow!("{} is required", missing.join(", ")))
        }
    }
}

fn load_or_generate_jwt_secret<F>(lookup: &F, blob_dir: &Path) -> Result<Vec<u8>>
where
    F: Fn(&str) -> Option<String>,
{
    let inline = non_empty(lookup("STILL_JWT_SECRET"));
    let file_path = non_empty(lookup("STILL_JWT_SECRET_FILE"));
    let secret = match (inline, file_path) {
        (Some(value), None) => value,
        (None, Some(path)) => fs::read_to_string(&path)
            .with_context(|| format!("read JWT secret from {path}"))?
            .trim()
            .to_owned(),
        (Some(_), Some(_)) => {
            return Err(anyhow!(
                "set either STILL_JWT_SECRET or STILL_JWT_SECRET_FILE, not both"
            ));
        }
        (None, None) => load_or_create_persisted_jwt_secret(blob_dir)?,
    };
    ensure!(
        secret.len() >= MIN_JWT_SECRET_BYTES,
        "STILL_JWT_SECRET must be at least {MIN_JWT_SECRET_BYTES} bytes"
    );
    Ok(secret.into_bytes())
}

fn load_or_create_persisted_jwt_secret(blob_dir: &Path) -> Result<String> {
    let secret_path = blob_dir.join(JWT_SECRET_FILENAME);
    if secret_path.is_file() {
        let existing = fs::read_to_string(&secret_path)
            .with_context(|| format!("read persisted JWT secret {}", secret_path.display()))?
            .trim()
            .to_owned();
        ensure!(
            existing.len() >= MIN_JWT_SECRET_BYTES,
            "persisted JWT secret at {} is shorter than {MIN_JWT_SECRET_BYTES} bytes",
            secret_path.display()
        );
        return Ok(existing);
    }

    fs::create_dir_all(blob_dir)
        .with_context(|| format!("create blob dir {}", blob_dir.display()))?;
    let mut hasher = Sha256::new();
    hasher.update(Uuid::new_v4().as_bytes());
    hasher.update(Uuid::new_v4().as_bytes());
    let generated = hex::encode(hasher.finalize());

    let tmp_path = blob_dir.join(format!("{JWT_SECRET_FILENAME}.{}.tmp", Uuid::new_v4()));
    write_secret_file(&tmp_path, &generated)?;
    if let Err(err) = fs::rename(&tmp_path, &secret_path) {
        let _ = fs::remove_file(&tmp_path);
        if secret_path.is_file() {
            return fs::read_to_string(&secret_path)
                .map(|value| value.trim().to_owned())
                .with_context(|| format!("read persisted JWT secret {}", secret_path.display()));
        }
        return Err(err)
            .with_context(|| format!("persist generated JWT secret to {}", secret_path.display()));
    }
    Ok(generated)
}

fn write_secret_file(path: &Path, secret: &str) -> Result<()> {
    #[cfg(unix)]
    {
        use std::{io::Write, os::unix::fs::OpenOptionsExt};
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
            .with_context(|| format!("create JWT secret file {}", path.display()))?;
        file.write_all(secret.as_bytes())
            .with_context(|| format!("write JWT secret file {}", path.display()))?;
        file.write_all(b"\n")
            .with_context(|| format!("write JWT secret newline {}", path.display()))?;
        file.sync_all()
            .with_context(|| format!("sync JWT secret file {}", path.display()))?;
        Ok(())
    }
    #[cfg(not(unix))]
    {
        fs::write(path, format!("{secret}\n"))
            .with_context(|| format!("write JWT secret file {}", path.display()))
    }
}

fn database_options<F>(lookup: &F) -> Result<PgConnectOptions>
where
    F: Fn(&str) -> Option<String>,
{
    if let Some(database_url) = non_empty(lookup("DATABASE_URL")) {
        return PgConnectOptions::from_str(&database_url).context("DATABASE_URL is invalid");
    }
    let password = if let Some(password_path) = non_empty(lookup("DATABASE_PASSWORD_FILE")) {
        fs::read_to_string(&password_path)
            .with_context(|| format!("read database password from {password_path}"))?
    } else if let Some(password) = non_empty(lookup("DATABASE_PASSWORD")) {
        password
    } else {
        return Err(anyhow!(
            "DATABASE_URL, DATABASE_PASSWORD_FILE, or DATABASE_PASSWORD is required"
        ));
    };
    let port = lookup("DATABASE_PORT")
        .unwrap_or_else(|| "5432".to_owned())
        .parse()
        .context("DATABASE_PORT must be an integer")?;
    Ok(PgConnectOptions::new()
        .host(&lookup("DATABASE_HOST").unwrap_or_else(|| "db".to_owned()))
        .port(port)
        .username(&lookup("DATABASE_USER").unwrap_or_else(|| "still".to_owned()))
        .password(password.trim())
        .database(&lookup("DATABASE_NAME").unwrap_or_else(|| "still".to_owned()))
        .ssl_mode(PgSslMode::Disable))
}

fn parse_bool(name: &str, raw: &str) -> Result<bool> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(true),
        "false" | "0" | "no" | "off" => Ok(false),
        other => Err(anyhow!("{name} must be a boolean (got '{other}')")),
    }
}

fn non_empty(value: Option<String>) -> Option<String> {
    value
        .map(|item| item.trim().to_owned())
        .filter(|item| !item.is_empty())
}

fn secret_or_file<F>(lookup: &F, direct_env: &str, file_env: &str) -> Result<Option<String>>
where
    F: Fn(&str) -> Option<String>,
{
    match (non_empty(lookup(direct_env)), non_empty(lookup(file_env))) {
        (Some(val), None) => Ok(Some(val)),
        (None, Some(path)) => Ok(Some(
            fs::read_to_string(&path)
                .with_context(|| format!("read {file_env} from {path}"))?
                .trim()
                .to_owned(),
        )),
        (Some(_), Some(_)) => Err(anyhow!("set either {direct_env} or {file_env}, not both")),
        (None, None) => Ok(None),
    }
}

fn r2_config<F>(lookup: &F) -> Result<Option<crate::r2_storage::R2Config>>
where
    F: Fn(&str) -> Option<String>,
{
    let Some(endpoint) = non_empty(lookup("STILL_R2_ENDPOINT")) else {
        return Ok(None);
    };
    let bucket = non_empty(lookup("STILL_R2_BUCKET"))
        .ok_or_else(|| anyhow!("STILL_R2_BUCKET is required when STILL_R2_ENDPOINT is set"))?;
    let region = non_empty(lookup("STILL_R2_REGION")).unwrap_or_else(|| "auto".to_owned());
    let access_key_id = secret_or_file(
        lookup,
        "STILL_R2_ACCESS_KEY_ID",
        "STILL_R2_ACCESS_KEY_ID_FILE",
    )?
    .ok_or_else(|| anyhow!("STILL_R2_ACCESS_KEY_ID or STILL_R2_ACCESS_KEY_ID_FILE is required"))?;
    let secret_access_key = secret_or_file(
        lookup,
        "STILL_R2_SECRET_ACCESS_KEY",
        "STILL_R2_SECRET_ACCESS_KEY_FILE",
    )?
    .ok_or_else(|| {
        anyhow!("STILL_R2_SECRET_ACCESS_KEY or STILL_R2_SECRET_ACCESS_KEY_FILE is required")
    })?;
    Ok(Some(crate::r2_storage::R2Config {
        endpoint,
        bucket,
        region,
        access_key_id,
        secret_access_key,
    }))
}
