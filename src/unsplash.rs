use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicI64, Ordering},
    },
    time::{Duration, Instant},
};

use axum::{
    body::Body,
    extract::{ConnectInfo, Extension, Path, Query, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::Response,
};
use serde::Deserialize;
use tracing::warn;

use crate::{ApiError, AppState, local_auth};

const UPSTREAM_BASE: &str = "https://api.unsplash.com";
const MAX_CACHE_ENTRIES: usize = 256;
const MAX_DOWNLOAD_DEDUP_ENTRIES: usize = 1024;
const TOPIC_AND_FEED_TTL: Duration = Duration::from_secs(30 * 60);
const SEARCH_AND_USER_TTL: Duration = Duration::from_secs(15 * 60);
const RANDOM_POOL_TTL: Duration = Duration::from_secs(20 * 60);
const STALE_FALLBACK_TTL: Duration = Duration::from_secs(4 * 3600);
const DOWNLOAD_DEDUP_TTL: Duration = Duration::from_secs(10 * 60);
const LOW_QUOTA_THRESHOLD: i64 = 5;
const QUOTA_WINDOW: Duration = Duration::from_secs(55 * 60);
const MAX_UPSTREAM_BYTES: usize = 4 * 1024 * 1024;

#[derive(Clone)]
struct CacheEntry {
    body: Arc<[u8]>,
    fetched_at: Instant,
    ttl: Duration,
}

pub(crate) struct UnsplashRelay {
    access_key: String,
    upstream_base: String,
    client: reqwest::Client,
    cache: Mutex<HashMap<String, CacheEntry>>,
    download_dedup: Mutex<HashMap<String, Instant>>,
    remaining_quota: AtomicI64,
    quota_observed_at: Mutex<Option<Instant>>,
}

impl UnsplashRelay {
    pub(crate) fn new(access_key: String) -> Result<Self, reqwest::Error> {
        Self::with_upstream_base(access_key, UPSTREAM_BASE.to_owned())
    }

    pub(crate) fn with_upstream_base(
        access_key: String,
        upstream_base: String,
    ) -> Result<Self, reqwest::Error> {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .user_agent("StillCloud/0.1 (+https://still.numolen.com)")
            .build()?;
        Ok(Self {
            access_key,
            upstream_base: upstream_base.trim_end_matches('/').to_owned(),
            client,
            cache: Mutex::new(HashMap::new()),
            download_dedup: Mutex::new(HashMap::new()),
            remaining_quota: AtomicI64::new(-1),
            quota_observed_at: Mutex::new(None),
        })
    }

    fn is_quota_low(&self, now: Instant) -> bool {
        let rem = self.remaining_quota.load(Ordering::Acquire);
        if rem < 0 || rem > LOW_QUOTA_THRESHOLD {
            return false;
        }
        let observed = self
            .quota_observed_at
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        observed.is_some_and(|at| now.saturating_duration_since(at) < QUOTA_WINDOW)
    }

    fn record_quota(&self, headers: &reqwest::header::HeaderMap, now: Instant) {
        if let Some(remaining) = headers
            .get("x-ratelimit-remaining")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<i64>().ok())
        {
            self.remaining_quota.store(remaining, Ordering::Release);
            let mut observed = self
                .quota_observed_at
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            *observed = Some(now);
        }
    }

    fn read_cache(&self, key: &str, now: Instant) -> (Option<Arc<[u8]>>, Option<Arc<[u8]>>) {
        let cache = self.cache.lock().unwrap_or_else(|p| p.into_inner());
        let Some(entry) = cache.get(key) else {
            return (None, None);
        };
        let age = now.saturating_duration_since(entry.fetched_at);
        if age < entry.ttl {
            (Some(Arc::clone(&entry.body)), None)
        } else if age < STALE_FALLBACK_TTL {
            (None, Some(Arc::clone(&entry.body)))
        } else {
            (None, None)
        }
    }

    fn write_cache(&self, key: String, body: Arc<[u8]>, ttl: Duration, now: Instant) {
        let mut cache = self.cache.lock().unwrap_or_else(|p| p.into_inner());
        if cache.len() >= MAX_CACHE_ENTRIES && !cache.contains_key(&key) {
            cache.retain(|_, entry| {
                now.saturating_duration_since(entry.fetched_at) < STALE_FALLBACK_TTL
            });
            if cache.len() >= MAX_CACHE_ENTRIES {
                if let Some(oldest_key) = cache
                    .iter()
                    .min_by_key(|(_, entry)| entry.fetched_at)
                    .map(|(k, _)| k.clone())
                {
                    cache.remove(&oldest_key);
                }
            }
        }
        cache.insert(
            key,
            CacheEntry {
                body,
                fetched_at: now,
                ttl,
            },
        );
    }

    fn should_report_download(&self, photo_id: &str, now: Instant) -> bool {
        let mut dedup = self
            .download_dedup
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if dedup
            .get(photo_id)
            .is_some_and(|at| now.saturating_duration_since(*at) < DOWNLOAD_DEDUP_TTL)
        {
            return false;
        }
        if dedup.len() >= MAX_DOWNLOAD_DEDUP_ENTRIES {
            dedup.retain(|_, at| now.saturating_duration_since(*at) < DOWNLOAD_DEDUP_TTL);
        }
        dedup.insert(photo_id.to_owned(), now);
        true
    }

    async fn fetch_cached(
        &self,
        upstream_path: &str,
        params: &[(String, String)],
        ttl: Duration,
    ) -> Result<(Arc<[u8]>, &'static str), ApiError> {
        let mut url = reqwest::Url::parse(&format!("{}{upstream_path}", self.upstream_base))
            .map_err(|e| ApiError::Internal(format!("invalid upstream url: {e}")))?;
        {
            let mut pairs = url.query_pairs_mut();
            for (k, v) in params {
                pairs.append_pair(k, v);
            }
        }
        let cache_key = url.as_str().to_owned();
        let now = Instant::now();
        let (fresh, stale) = self.read_cache(&cache_key, now);
        if let Some(body) = fresh {
            return Ok((body, "HIT"));
        }
        if self.is_quota_low(now) {
            if let Some(body) = stale {
                return Ok((body, "STALE"));
            }
            return Err(ApiError::TooManyRequests);
        }

        let response = match self
            .client
            .get(url)
            .header(header::ACCEPT, "application/json")
            .header("Accept-Version", "v1")
            .header(
                header::AUTHORIZATION,
                format!("Client-ID {}", self.access_key),
            )
            .send()
            .await
        {
            Ok(resp) => resp,
            Err(error) => {
                warn!(%error, "Unsplash upstream request failed");
                if let Some(body) = stale {
                    return Ok((body, "STALE"));
                }
                return Err(ApiError::UpstreamUnavailable);
            }
        };

        let status = response.status();
        self.record_quota(response.headers(), Instant::now());
        if status == StatusCode::TOO_MANY_REQUESTS || status == StatusCode::FORBIDDEN {
            if let Some(body) = stale {
                return Ok((body, "STALE"));
            }
            return Err(ApiError::TooManyRequests);
        }
        if status == StatusCode::NOT_FOUND {
            return Err(ApiError::NotFound);
        }
        if !status.is_success() {
            warn!(status = %status, "Unsplash upstream returned non-success");
            if let Some(body) = stale {
                return Ok((body, "STALE"));
            }
            return Err(ApiError::UpstreamUnavailable);
        }

        let bytes = match response.bytes().await {
            Ok(b) if b.len() <= MAX_UPSTREAM_BYTES => b,
            Ok(_) => return Err(ApiError::UpstreamUnavailable),
            Err(error) => {
                warn!(%error, "Unsplash upstream body read failed");
                if let Some(body) = stale {
                    return Ok((body, "STALE"));
                }
                return Err(ApiError::UpstreamUnavailable);
            }
        };

        let shared: Arc<[u8]> = Arc::from(bytes.as_ref());
        self.write_cache(cache_key, Arc::clone(&shared), ttl, Instant::now());
        Ok((shared, "MISS"))
    }

    async fn track_download(&self, photo_id: &str, ixid: Option<&str>) -> Result<(), ApiError> {
        let now = Instant::now();
        if !self.should_report_download(photo_id, now) || self.is_quota_low(now) {
            return Ok(());
        }
        let mut url = reqwest::Url::parse(&format!(
            "{}/photos/{photo_id}/download",
            self.upstream_base
        ))
        .map_err(|e| ApiError::Internal(format!("invalid download url: {e}")))?;
        if let Some(ixid) = ixid.filter(|v| !v.is_empty()) {
            url.query_pairs_mut().append_pair("ixid", ixid);
        }
        match self
            .client
            .get(url)
            .header(header::ACCEPT, "application/json")
            .header("Accept-Version", "v1")
            .header(
                header::AUTHORIZATION,
                format!("Client-ID {}", self.access_key),
            )
            .send()
            .await
        {
            Ok(resp) => {
                self.record_quota(resp.headers(), Instant::now());
            }
            Err(error) => {
                warn!(%error, photo_id, "Unsplash download tracking failed");
            }
        }
        Ok(())
    }
}

fn check_rate_limit(
    state: &AppState,
    headers: &HeaderMap,
    connect: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> Result<(), ApiError> {
    let ip = local_auth::client_ip_key(headers, connect, state.trust_proxy);
    if !state
        .api_rate_limiter
        .allow(&format!("unsplash:{ip}"), false)
    {
        return Err(ApiError::TooManyRequests);
    }
    Ok(())
}

fn relay(state: &AppState) -> Result<&UnsplashRelay, ApiError> {
    state
        .unsplash
        .as_deref()
        .ok_or(ApiError::UpstreamUnavailable)
}

fn json_response(body: Arc<[u8]>, cache_state: &'static str, max_age: u64) -> Response {
    let mut response = Response::new(Body::from(body.to_vec()));
    *response.status_mut() = StatusCode::OK;
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json; charset=utf-8"),
    );
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_str(&format!("public, max-age={max_age}"))
            .unwrap_or_else(|_| HeaderValue::from_static("public, max-age=600")),
    );
    headers.insert("x-still-cache", HeaderValue::from_static(cache_state));
    response
}

fn validate_identifier(field: &str, value: &str, max_len: usize) -> Result<String, ApiError> {
    let trimmed = value.trim();
    if trimmed.is_empty()
        || trimmed.len() > max_len
        || !trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        return Err(ApiError::BadRequest(format!("invalid {field}")));
    }
    Ok(trimmed.to_owned())
}

fn validate_ixid(value: &str) -> Result<String, ApiError> {
    let trimmed = value.trim();
    if trimmed.len() > 256
        || !trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'='))
    {
        return Err(ApiError::BadRequest("invalid ixid".to_owned()));
    }
    Ok(trimmed.to_owned())
}

fn clean_orientation(raw: Option<&str>) -> Option<&'static str> {
    match raw.map(str::trim) {
        Some("landscape") => Some("landscape"),
        Some("portrait") => Some("portrait"),
        Some("squarish") => Some("squarish"),
        _ => None,
    }
}

fn clean_content_filter(raw: Option<&str>) -> &'static str {
    match raw.map(str::trim) {
        Some("low") => "low",
        _ => "high",
    }
}

fn clean_order_by(raw: Option<&str>) -> &'static str {
    match raw.map(str::trim) {
        Some("popular") => "popular",
        Some("oldest") => "oldest",
        _ => "latest",
    }
}

#[derive(Deserialize)]
pub(crate) struct ListQuery {
    page: Option<u32>,
    per_page: Option<u32>,
    order_by: Option<String>,
    orientation: Option<String>,
}

#[derive(Deserialize)]
pub(crate) struct SearchQuery {
    query: Option<String>,
    page: Option<u32>,
    per_page: Option<u32>,
    orientation: Option<String>,
    content_filter: Option<String>,
}

#[derive(Deserialize)]
pub(crate) struct RandomQuery {
    count: Option<u32>,
    orientation: Option<String>,
    content_filter: Option<String>,
    query: Option<String>,
    username: Option<String>,
    collections: Option<String>,
    topics: Option<String>,
}

#[derive(Deserialize)]
pub(crate) struct DownloadTrackQuery {
    photo_id: Option<String>,
    ixid: Option<String>,
}

pub(crate) async fn list_photos(
    State(state): State<AppState>,
    headers: HeaderMap,
    connect: Option<Extension<ConnectInfo<SocketAddr>>>,
    Query(q): Query<ListQuery>,
) -> Result<Response, ApiError> {
    check_rate_limit(&state, &headers, connect)?;
    let page = q.page.unwrap_or(1).clamp(1, 50);
    let per_page = q.per_page.unwrap_or(30).clamp(1, 30);
    let order_by = clean_order_by(q.order_by.as_deref());
    let params = vec![
        ("page".into(), page.to_string()),
        ("per_page".into(), per_page.to_string()),
        ("order_by".into(), order_by.into()),
    ];
    let (body, cache) = relay(&state)?
        .fetch_cached("/photos", &params, TOPIC_AND_FEED_TTL)
        .await?;
    Ok(json_response(body, cache, 900))
}

pub(crate) async fn topic_photos(
    State(state): State<AppState>,
    headers: HeaderMap,
    connect: Option<Extension<ConnectInfo<SocketAddr>>>,
    Path(slug): Path<String>,
    Query(q): Query<ListQuery>,
) -> Result<Response, ApiError> {
    check_rate_limit(&state, &headers, connect)?;
    let slug = validate_identifier("topic slug", &slug, 64)?;
    let page = q.page.unwrap_or(1).clamp(1, 50);
    let per_page = q.per_page.unwrap_or(30).clamp(1, 30);
    let mut params = vec![
        ("page".into(), page.to_string()),
        ("per_page".into(), per_page.to_string()),
        (
            "order_by".into(),
            clean_order_by(q.order_by.as_deref()).into(),
        ),
    ];
    if let Some(orientation) = clean_orientation(q.orientation.as_deref()) {
        params.push(("orientation".into(), orientation.into()));
    }
    let (body, cache) = relay(&state)?
        .fetch_cached(
            &format!("/topics/{slug}/photos"),
            &params,
            TOPIC_AND_FEED_TTL,
        )
        .await?;
    Ok(json_response(body, cache, 900))
}

pub(crate) async fn search_photos(
    State(state): State<AppState>,
    headers: HeaderMap,
    connect: Option<Extension<ConnectInfo<SocketAddr>>>,
    Query(q): Query<SearchQuery>,
) -> Result<Response, ApiError> {
    check_rate_limit(&state, &headers, connect)?;
    let query = q.query.unwrap_or_default().trim().to_owned();
    if query.is_empty() || query.chars().count() > 100 {
        return Err(ApiError::BadRequest("invalid query".to_owned()));
    }
    let page = q.page.unwrap_or(1).clamp(1, 30);
    let per_page = q.per_page.unwrap_or(30).clamp(1, 30);
    let mut params = vec![
        ("query".into(), query),
        ("page".into(), page.to_string()),
        ("per_page".into(), per_page.to_string()),
        (
            "content_filter".into(),
            clean_content_filter(q.content_filter.as_deref()).into(),
        ),
    ];
    if let Some(orientation) = clean_orientation(q.orientation.as_deref()) {
        params.push(("orientation".into(), orientation.into()));
    }
    let (body, cache) = relay(&state)?
        .fetch_cached("/search/photos", &params, SEARCH_AND_USER_TTL)
        .await?;
    Ok(json_response(body, cache, 600))
}

pub(crate) async fn user_photos(
    State(state): State<AppState>,
    headers: HeaderMap,
    connect: Option<Extension<ConnectInfo<SocketAddr>>>,
    Path(username): Path<String>,
    Query(q): Query<ListQuery>,
) -> Result<Response, ApiError> {
    check_rate_limit(&state, &headers, connect)?;
    let username = validate_identifier("username", &username, 64)?;
    let page = q.page.unwrap_or(1).clamp(1, 30);
    let per_page = q.per_page.unwrap_or(30).clamp(1, 30);
    let mut params = vec![
        ("page".into(), page.to_string()),
        ("per_page".into(), per_page.to_string()),
    ];
    if let Some(orientation) = clean_orientation(q.orientation.as_deref()) {
        params.push(("orientation".into(), orientation.into()));
    }
    let (body, cache) = relay(&state)?
        .fetch_cached(
            &format!("/users/{username}/photos"),
            &params,
            SEARCH_AND_USER_TTL,
        )
        .await?;
    Ok(json_response(body, cache, 600))
}

pub(crate) async fn collection_photos(
    State(state): State<AppState>,
    headers: HeaderMap,
    connect: Option<Extension<ConnectInfo<SocketAddr>>>,
    Path(id): Path<String>,
    Query(q): Query<ListQuery>,
) -> Result<Response, ApiError> {
    check_rate_limit(&state, &headers, connect)?;
    let id = validate_identifier("collection id", &id, 64)?;
    let page = q.page.unwrap_or(1).clamp(1, 30);
    let per_page = q.per_page.unwrap_or(30).clamp(1, 30);
    let mut params = vec![
        ("page".into(), page.to_string()),
        ("per_page".into(), per_page.to_string()),
    ];
    if let Some(orientation) = clean_orientation(q.orientation.as_deref()) {
        params.push(("orientation".into(), orientation.into()));
    }
    let (body, cache) = relay(&state)?
        .fetch_cached(
            &format!("/collections/{id}/photos"),
            &params,
            SEARCH_AND_USER_TTL,
        )
        .await?;
    Ok(json_response(body, cache, 600))
}

pub(crate) async fn random_photos(
    State(state): State<AppState>,
    headers: HeaderMap,
    connect: Option<Extension<ConnectInfo<SocketAddr>>>,
    Query(q): Query<RandomQuery>,
) -> Result<Response, ApiError> {
    check_rate_limit(&state, &headers, connect)?;
    let count = q.count.unwrap_or(30).clamp(1, 30);
    let orientation = clean_orientation(q.orientation.as_deref()).unwrap_or("landscape");
    let content_filter = clean_content_filter(q.content_filter.as_deref());
    let mut params = vec![
        ("count".into(), count.to_string()),
        ("orientation".into(), orientation.into()),
        ("content_filter".into(), content_filter.into()),
    ];
    if let Some(query) = q.query.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        if query.chars().count() > 100 {
            return Err(ApiError::BadRequest("invalid query".to_owned()));
        }
        params.push(("query".into(), query.to_owned()));
    } else if let Some(user) = q.username.as_deref().filter(|s| !s.trim().is_empty()) {
        params.push((
            "username".into(),
            validate_identifier("username", user, 64)?,
        ));
    } else if let Some(col) = q.collections.as_deref().filter(|s| !s.trim().is_empty()) {
        params.push((
            "collections".into(),
            validate_identifier("collections", col, 64)?,
        ));
    } else if let Some(topic) = q.topics.as_deref().filter(|s| !s.trim().is_empty()) {
        params.push(("topics".into(), validate_identifier("topics", topic, 64)?));
    }
    let (body, cache) = relay(&state)?
        .fetch_cached("/photos/random", &params, RANDOM_POOL_TTL)
        .await?;
    Ok(json_response(body, cache, 600))
}

pub(crate) async fn track_download(
    State(state): State<AppState>,
    headers: HeaderMap,
    connect: Option<Extension<ConnectInfo<SocketAddr>>>,
    Query(q): Query<DownloadTrackQuery>,
) -> Result<StatusCode, ApiError> {
    check_rate_limit(&state, &headers, connect)?;
    let photo_id = validate_identifier("photo_id", q.photo_id.as_deref().unwrap_or(""), 64)?;
    let ixid = match q.ixid.as_deref() {
        Some(raw) if !raw.trim().is_empty() => Some(validate_ixid(raw)?),
        _ => None,
    };
    relay(&state)?
        .track_download(&photo_id, ixid.as_deref())
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identifier_and_ixid_validation_rejects_traversal_and_injection() {
        assert!(validate_identifier("slug", "wallpapers", 64).is_ok());
        assert!(validate_identifier("slug", "architecture-interior", 64).is_ok());
        assert!(validate_identifier("slug", "../photos", 64).is_err());
        assert!(validate_identifier("slug", "foo/bar", 64).is_err());
        assert!(validate_identifier("slug", "foo?bar=1", 64).is_err());
        assert!(validate_identifier("slug", "", 64).is_err());

        assert!(validate_ixid("M3wxMjA3fDB8MHxwaG90by1wYWdlfHx8fGVufDB8fHx8fA==").is_ok());
        assert!(validate_ixid("abc&redirect=evil").is_err());
    }

    #[test]
    fn cache_serves_fresh_and_deduplicates_downloads() {
        let relay =
            UnsplashRelay::with_upstream_base("test-key".into(), "http://127.0.0.1:9".into())
                .unwrap();
        let now = Instant::now();
        let body: Arc<[u8]> = Arc::from(b"[{\"id\":\"abc\"}]".as_slice());
        relay.write_cache(
            "https://api.unsplash.com/topics/wallpapers/photos".into(),
            Arc::clone(&body),
            TOPIC_AND_FEED_TTL,
            now,
        );
        let (fresh, stale) =
            relay.read_cache("https://api.unsplash.com/topics/wallpapers/photos", now);
        assert_eq!(fresh.as_deref(), Some(b"[{\"id\":\"abc\"}]".as_slice()));
        assert!(stale.is_none());

        assert!(relay.should_report_download("photo123", now));
        assert!(!relay.should_report_download("photo123", now + Duration::from_secs(60)));
        assert!(relay.should_report_download(
            "photo123",
            now + DOWNLOAD_DEDUP_TTL + Duration::from_secs(1)
        ));
    }
}
