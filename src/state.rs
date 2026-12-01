use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant as StdInstant},
};

use sqlx_postgres::PgPool;
use tokio::{sync::Notify, time::Instant};

use crate::{auth, billing, config, local_auth::AuthRateLimiter};

const MAX_LONG_POLL_WAITERS_PER_USER: usize = 15;
const API_GENERAL_RATE_LIMIT_MAX: usize = 180;
const API_SENSITIVE_RATE_LIMIT_MAX: usize = 20;
const API_RATE_LIMIT_WINDOW: Duration = Duration::from_secs(60);

#[derive(Clone)]
pub(crate) struct AppState {
    pub(crate) db: PgPool,
    pub(crate) mode: config::CloudMode,
    pub(crate) signup_policy: config::SignupPolicy,
    pub(crate) auth: Arc<auth::Authenticator>,
    pub(crate) paddle: Option<Arc<billing::Paddle>>,
    pub(crate) creem: Option<Arc<crate::billing_creem::Creem>>,
    pub(crate) blob_dir: PathBuf,
    pub(crate) max_user_blob_quota_bytes: i64,
    pub(crate) blob_ttl_hours: i64,
    pub(crate) r2: Option<Arc<crate::r2_storage::R2Storage>>,
    pub(crate) unsplash: Option<Arc<crate::unsplash::UnsplashRelay>>,
    pub(crate) social_providers: Vec<String>,
    pub(crate) latest_release_file: Option<PathBuf>,
    pub(crate) sync_events: Arc<SyncEventHub>,
    pub(crate) state_sync_events: Arc<SyncEventHub>,
    pub(crate) trust_proxy: bool,
    pub(crate) api_rate_limiter: Arc<ApiRateLimiter>,
}

pub(crate) struct ApiRateLimiter {
    general: AuthRateLimiter,
    sensitive: AuthRateLimiter,
}

impl Default for ApiRateLimiter {
    fn default() -> Self {
        Self {
            general: AuthRateLimiter::new(API_GENERAL_RATE_LIMIT_MAX, API_RATE_LIMIT_WINDOW),
            sensitive: AuthRateLimiter::new(API_SENSITIVE_RATE_LIMIT_MAX, API_RATE_LIMIT_WINDOW),
        }
    }
}

impl ApiRateLimiter {
    pub(crate) fn allow(&self, key: &str, sensitive: bool) -> bool {
        let now = StdInstant::now();
        if sensitive {
            self.sensitive.allow(key, now)
        } else {
            self.general.allow(key, now)
        }
    }
}

/// Lightweight per-user long-poll wakeup hub.
///
/// Subscribers keep a strong `Arc<UserSyncChannel>` only for the duration of an
/// active long-poll request; the map stores weak references and prunes dead
/// entries opportunistically so idle users retain zero memory.
#[derive(Default)]
pub(crate) struct SyncEventHub {
    channels: Mutex<HashMap<String, Weak<UserSyncChannel>>>,
}

pub(crate) struct UserSyncChannel {
    version: AtomicU64,
    active_waiters: AtomicUsize,
    notify: Notify,
}

pub(crate) struct SyncSubscription {
    channel: Arc<UserSyncChannel>,
}

impl SyncSubscription {
    pub(crate) fn version(&self) -> u64 {
        self.channel.version()
    }

    pub(crate) async fn wait_since(&self, seen: u64, timeout: Duration) -> bool {
        self.channel.wait_since(seen, timeout).await
    }
}

impl Drop for SyncSubscription {
    fn drop(&mut self) {
        self.channel.active_waiters.fetch_sub(1, Ordering::AcqRel);
    }
}

impl UserSyncChannel {
    fn new() -> Self {
        Self {
            version: AtomicU64::new(0),
            active_waiters: AtomicUsize::new(0),
            notify: Notify::new(),
        }
    }

    fn try_acquire(self: Arc<Self>) -> Option<SyncSubscription> {
        let mut current = self.active_waiters.load(Ordering::Acquire);
        loop {
            if current >= MAX_LONG_POLL_WAITERS_PER_USER {
                return None;
            }
            match self.active_waiters.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Some(SyncSubscription { channel: self }),
                Err(actual) => current = actual,
            }
        }
    }

    pub(crate) fn version(&self) -> u64 {
        self.version.load(Ordering::Acquire)
    }

    /// Waits until the channel version advances past `seen` or `timeout` elapses.
    /// Returns `true` if a new event notification arrived before the deadline.
    pub(crate) async fn wait_since(&self, seen: u64, timeout: Duration) -> bool {
        if self.version.load(Ordering::Acquire) != seen {
            return true;
        }
        if timeout.is_zero() {
            return false;
        }
        let deadline = Instant::now() + timeout;
        loop {
            let notified = self.notify.notified();
            if self.version.load(Ordering::Acquire) != seen {
                return true;
            }
            match tokio::time::timeout_at(deadline, notified).await {
                Ok(()) => {
                    if self.version.load(Ordering::Acquire) != seen {
                        return true;
                    }
                }
                Err(_) => return self.version.load(Ordering::Acquire) != seen,
            }
        }
    }
}

impl SyncEventHub {
    pub(crate) fn try_subscribe(&self, user_id: &str) -> Option<SyncSubscription> {
        let channel = {
            let mut map = self
                .channels
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(existing) = map.get(user_id).and_then(Weak::upgrade) {
                existing
            } else {
                if map.len() >= 1024 {
                    map.retain(|_, weak| weak.strong_count() > 0);
                }
                let channel = Arc::new(UserSyncChannel::new());
                map.insert(user_id.to_owned(), Arc::downgrade(&channel));
                channel
            }
        };
        channel.try_acquire()
    }

    pub(crate) fn notify(&self, user_id: &str) {
        let channel = {
            let mut map = self
                .channels
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            match map.get(user_id).and_then(Weak::upgrade) {
                Some(channel) => Some(channel),
                None => {
                    map.remove(user_id);
                    None
                }
            }
        };
        if let Some(channel) = channel {
            channel.version.fetch_add(1, Ordering::Release);
            channel.notify.notify_waiters();
        }
    }

    #[cfg(test)]
    fn active_user_count(&self) -> usize {
        let map = self
            .channels
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        map.values().filter(|weak| weak.strong_count() > 0).count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn sync_event_hub_wakes_waiter_sub_second_and_isolates_users() {
        let hub = Arc::new(SyncEventHub::default());
        let user_a = hub.try_subscribe("user-a").unwrap();
        let user_b = hub.try_subscribe("user-b").unwrap();
        let seen_a = user_a.version();
        let seen_b = user_b.version();

        let waiter_a = tokio::spawn(async move {
            let start = Instant::now();
            let woke = user_a.wait_since(seen_a, Duration::from_secs(5)).await;
            (woke, start.elapsed())
        });
        let waiter_b =
            tokio::spawn(async move { user_b.wait_since(seen_b, Duration::from_millis(80)).await });

        tokio::time::sleep(Duration::from_millis(20)).await;
        hub.notify("user-a");

        let (woke_a, elapsed_a) = waiter_a.await.unwrap();
        assert!(woke_a);
        assert!(
            elapsed_a < Duration::from_millis(500),
            "expected sub-second wakeup, got {elapsed_a:?}"
        );
        assert!(!waiter_b.await.unwrap(), "other user should not wake");
    }

    #[tokio::test]
    async fn sync_event_hub_never_loses_notify_before_wait_and_prunes_dropped_channels() {
        let hub = SyncEventHub::default();
        let channel = hub.try_subscribe("user-c").unwrap();
        let seen = channel.version();
        assert_eq!(hub.active_user_count(), 1);

        // Notify happens before wait_since is polled.
        hub.notify("user-c");
        assert!(channel.wait_since(seen, Duration::from_secs(2)).await);

        // Once the subscriber drops, a later notify removes the dead weak ref.
        drop(channel);
        assert_eq!(hub.active_user_count(), 0);
        hub.notify("user-c");
        assert!(hub.channels.lock().unwrap().is_empty());
    }

    #[test]
    fn sync_event_hub_caps_concurrent_waiters_per_user() {
        let hub = SyncEventHub::default();
        let mut guards = Vec::new();
        for _ in 0..MAX_LONG_POLL_WAITERS_PER_USER {
            guards.push(hub.try_subscribe("user-cap").expect("within limit"));
        }
        assert!(hub.try_subscribe("user-cap").is_none());
        guards.pop();
        assert!(hub.try_subscribe("user-cap").is_some());
    }
}
