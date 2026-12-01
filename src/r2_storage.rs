use std::{collections::BTreeMap, time::Duration};

use anyhow::{Context, Result, anyhow};
use chrono::{DateTime, Utc};
use hmac::{Hmac, Mac};
use reqwest::Client;
use sha2::{Digest, Sha256};

type HmacSha256 = Hmac<Sha256>;

const PRESIGN_SERVICE: &str = "s3";
const UNSIGNED_PAYLOAD: &str = "UNSIGNED-PAYLOAD";

#[derive(Clone, Debug)]
pub(crate) struct R2Config {
    pub(crate) endpoint: String,
    pub(crate) bucket: String,
    pub(crate) region: String,
    pub(crate) access_key_id: String,
    pub(crate) secret_access_key: String,
}

#[derive(Clone, Debug)]
pub(crate) struct PresignedUpload {
    pub(crate) url: String,
    pub(crate) headers: BTreeMap<String, String>,
    pub(crate) expires_in_seconds: u64,
}

#[derive(Clone)]
pub(crate) struct R2Storage {
    config: R2Config,
    host: String,
    base_url: String,
    http: Client,
}

impl R2Storage {
    pub(crate) fn new(config: R2Config) -> Result<Self> {
        let trimmed = config.endpoint.trim().trim_end_matches('/').to_owned();
        let parsed = reqwest::Url::parse(&trimmed).context("invalid STILL_R2_ENDPOINT URL")?;
        if parsed.scheme() != "https" && parsed.scheme() != "http" {
            return Err(anyhow!("STILL_R2_ENDPOINT must use http or https"));
        }
        let host = match (parsed.host_str(), parsed.port()) {
            (Some(h), Some(p)) => format!("{h}:{p}"),
            (Some(h), None) => h.to_owned(),
            _ => return Err(anyhow!("STILL_R2_ENDPOINT missing host")),
        };
        let bucket = config.bucket.trim();
        if bucket.is_empty()
            || !bucket
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'.')
        {
            return Err(anyhow!("invalid STILL_R2_BUCKET name"));
        }
        let http = Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(20))
            .build()
            .context("build R2 HTTP client")?;
        Ok(Self {
            config,
            host,
            base_url: trimmed,
            http,
        })
    }

    pub(crate) fn object_key(user_id: &str, sha256: &str) -> String {
        let user_hash = hex::encode(Sha256::digest(user_id.as_bytes()));
        format!("relay/{}/{}", &user_hash[..24], sha256.to_ascii_lowercase())
    }

    pub(crate) fn presign_put(
        &self,
        object_key: &str,
        content_type: &str,
        content_length: u64,
        expires_in_seconds: u64,
        now: DateTime<Utc>,
    ) -> PresignedUpload {
        let ttl = expires_in_seconds.clamp(60, 900);
        let mut headers = BTreeMap::new();
        headers.insert("content-type".to_owned(), content_type.to_owned());
        headers.insert("content-length".to_owned(), content_length.to_string());
        let url = self.presign_url("PUT", object_key, &headers, ttl, now);
        PresignedUpload {
            url,
            headers,
            expires_in_seconds: ttl,
        }
    }

    pub(crate) fn presign_get(
        &self,
        object_key: &str,
        expires_in_seconds: u64,
        now: DateTime<Utc>,
    ) -> String {
        let ttl = expires_in_seconds.clamp(60, 900);
        self.presign_url("GET", object_key, &BTreeMap::new(), ttl, now)
    }

    pub(crate) async fn head_object(&self, object_key: &str) -> Result<Option<u64>> {
        let now = Utc::now();
        let (url, auth_headers) = self.signed_request_headers("HEAD", object_key, now);
        let mut req = self.http.head(&url);
        for (k, v) in auth_headers {
            req = req.header(k, v);
        }
        let resp = req.send().await.context("R2 HEAD object request failed")?;
        if resp.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !resp.status().is_success() {
            return Err(anyhow!("R2 HEAD returned HTTP {}", resp.status()));
        }
        let len = resp
            .headers()
            .get(reqwest::header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0);
        Ok(Some(len))
    }

    pub(crate) async fn delete_object(&self, object_key: &str) -> Result<()> {
        let now = Utc::now();
        let (url, auth_headers) = self.signed_request_headers("DELETE", object_key, now);
        let mut req = self.http.delete(&url);
        for (k, v) in auth_headers {
            req = req.header(k, v);
        }
        let resp = req
            .send()
            .await
            .context("R2 DELETE object request failed")?;
        if resp.status().is_success() || resp.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(());
        }
        Err(anyhow!("R2 DELETE returned HTTP {}", resp.status()))
    }

    fn canonical_uri(&self, object_key: &str) -> String {
        let encoded_key = object_key
            .split('/')
            .map(aws_uri_encode)
            .collect::<Vec<_>>()
            .join("/");
        format!("/{}/{}", aws_uri_encode(&self.config.bucket), encoded_key)
    }

    fn presign_url(
        &self,
        method: &str,
        object_key: &str,
        extra_headers: &BTreeMap<String, String>,
        expires_in_seconds: u64,
        now: DateTime<Utc>,
    ) -> String {
        let date_stamp = now.format("%Y%m%d").to_string();
        let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
        let credential_scope = format!(
            "{}/{}/{}/aws4_request",
            date_stamp, self.config.region, PRESIGN_SERVICE
        );
        let credential = format!("{}/{}", self.config.access_key_id, credential_scope);

        let mut signed_map = BTreeMap::new();
        signed_map.insert("host".to_owned(), self.host.clone());
        for (k, v) in extra_headers {
            signed_map.insert(k.to_ascii_lowercase(), v.trim().to_owned());
        }
        let signed_headers = signed_map.keys().cloned().collect::<Vec<_>>().join(";");
        let canonical_headers = signed_map
            .iter()
            .map(|(k, v)| format!("{k}:{v}\n"))
            .collect::<String>();

        let mut query = BTreeMap::new();
        query.insert("X-Amz-Algorithm".to_owned(), "AWS4-HMAC-SHA256".to_owned());
        query.insert("X-Amz-Credential".to_owned(), credential);
        query.insert("X-Amz-Date".to_owned(), amz_date.clone());
        query.insert("X-Amz-Expires".to_owned(), expires_in_seconds.to_string());
        query.insert("X-Amz-SignedHeaders".to_owned(), signed_headers.clone());

        let canonical_query = query
            .iter()
            .map(|(k, v)| format!("{}={}", aws_uri_encode(k), aws_uri_encode(v)))
            .collect::<Vec<_>>()
            .join("&");

        let canonical_uri = self.canonical_uri(object_key);
        let canonical_request = format!(
            "{method}\n{canonical_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{UNSIGNED_PAYLOAD}"
        );
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{}",
            hex::encode(Sha256::digest(canonical_request.as_bytes()))
        );
        let signing_key = derive_signing_key(
            &self.config.secret_access_key,
            &date_stamp,
            &self.config.region,
            PRESIGN_SERVICE,
        );
        let signature = hex::encode(hmac_sha256(&signing_key, string_to_sign.as_bytes()));
        format!(
            "{}{}?{}&X-Amz-Signature={}",
            self.base_url, canonical_uri, canonical_query, signature
        )
    }

    fn signed_request_headers(
        &self,
        method: &str,
        object_key: &str,
        now: DateTime<Utc>,
    ) -> (String, BTreeMap<String, String>) {
        let date_stamp = now.format("%Y%m%d").to_string();
        let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
        let empty_hash = hex::encode(Sha256::digest(b""));
        let credential_scope = format!(
            "{}/{}/{}/aws4_request",
            date_stamp, self.config.region, PRESIGN_SERVICE
        );
        let canonical_uri = self.canonical_uri(object_key);
        let canonical_headers = format!(
            "host:{}\nx-amz-content-sha256:{}\nx-amz-date:{}\n",
            self.host, empty_hash, amz_date
        );
        let signed_headers = "host;x-amz-content-sha256;x-amz-date";
        let canonical_request = format!(
            "{method}\n{canonical_uri}\n\n{canonical_headers}\n{signed_headers}\n{empty_hash}"
        );
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{}",
            hex::encode(Sha256::digest(canonical_request.as_bytes()))
        );
        let signing_key = derive_signing_key(
            &self.config.secret_access_key,
            &date_stamp,
            &self.config.region,
            PRESIGN_SERVICE,
        );
        let signature = hex::encode(hmac_sha256(&signing_key, string_to_sign.as_bytes()));
        let authorization = format!(
            "AWS4-HMAC-SHA256 Credential={}/{}, SignedHeaders={}, Signature={}",
            self.config.access_key_id, credential_scope, signed_headers, signature
        );
        let mut headers = BTreeMap::new();
        headers.insert("x-amz-date".to_owned(), amz_date);
        headers.insert("x-amz-content-sha256".to_owned(), empty_hash);
        headers.insert("authorization".to_owned(), authorization);
        (format!("{}{}", self.base_url, canonical_uri), headers)
    }
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

fn derive_signing_key(secret: &str, date_stamp: &str, region: &str, service: &str) -> Vec<u8> {
    let k_date = hmac_sha256(format!("AWS4{secret}").as_bytes(), date_stamp.as_bytes());
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, service.as_bytes());
    hmac_sha256(&k_service, b"aws4_request")
}

fn aws_uri_encode(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    use super::*;

    #[test]
    fn presign_put_and_get_produce_valid_sigv4_urls() {
        let storage = R2Storage::new(R2Config {
            endpoint: "https://acct123.r2.cloudflarestorage.com".into(),
            bucket: "still-ephemeral-relay".into(),
            region: "auto".into(),
            access_key_id: "AKIAEXAMPLE".into(),
            secret_access_key: "secret-example-key".into(),
        })
        .unwrap();
        let now = Utc.with_ymd_and_hms(2026, 11, 30, 12, 0, 0).unwrap();
        let key = R2Storage::object_key("user-1", &"a".repeat(64));
        assert!(key.starts_with("relay/"));
        assert!(!key.contains("user-1"));

        let put = storage.presign_put(&key, "application/octet-stream", 4096, 300, now);
        assert!(
            put.url.starts_with(
                "https://acct123.r2.cloudflarestorage.com/still-ephemeral-relay/relay/"
            )
        );
        assert!(put.url.contains("X-Amz-Algorithm=AWS4-HMAC-SHA256"));
        assert!(put.url.contains("X-Amz-Expires=300"));
        assert!(
            put.url
                .contains("X-Amz-SignedHeaders=content-length%3Bcontent-type%3Bhost")
        );
        assert!(put.url.contains("&X-Amz-Signature="));
        assert_eq!(
            put.headers.get("content-type").unwrap(),
            "application/octet-stream"
        );
        assert_eq!(put.headers.get("content-length").unwrap(), "4096");

        let get_url = storage.presign_get(&key, 300, now);
        assert!(get_url.contains("X-Amz-SignedHeaders=host"));
        assert!(get_url.contains("&X-Amz-Signature="));
    }

    #[test]
    fn aws_sigv4_signing_key_matches_official_test_vector() {
        // Official AWS SigV4 test vector:
        // secret = wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY, date = 20150830, region = us-east-1, service = iam
        let key = derive_signing_key(
            "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
            "20150830",
            "us-east-1",
            "iam",
        );
        assert_eq!(
            hex::encode(key),
            "c4afb1cc5771d871763a393e44b703571b55cc28424d1a5e86da6ed3c154a4b9"
        );
    }
}
