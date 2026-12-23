pub mod api;
pub mod files;
pub mod ui;

use crate::config::ServeConfig;
use crate::error::AppError;
use crate::index::{FileIndex, IndexStats, LIST_READ_POOL_SIZE, POINT_READ_POOL_SIZE};
use crate::storage::{CasStorage, DataDirLock, FileMeta};
use axum::extract::{ConnectInfo, DefaultBodyLimit, Request, State};
use axum::http::header::{
    ACCEPT_RANGES, AUTHORIZATION, CONTENT_DISPOSITION, CONTENT_LENGTH, CONTENT_RANGE,
    CONTENT_TYPE, ETAG, HOST, IF_NONE_MATCH, RANGE,
};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method};
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::routing::{get, post, put};
use axum::Router;
use chrono::Utc;
use hyper::body::Incoming;
use hyper::server::conn::http1::Builder as Http1Builder;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use hyper_util::server::graceful::GracefulShutdown;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::future::Future;
use std::io::{ErrorKind, IoSlice};
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex as AsyncMutex, OwnedSemaphorePermit, Semaphore};
use tower::ServiceExt as _;
use tower_http::cors::CorsLayer;
use tower_http::trace::TraceLayer;
use tracing::{debug, info, warn};

const PERMIT_WAIT_TIMEOUT: Duration = Duration::from_secs(30);
const INDEX_READ_WAIT_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_MAX_CONCURRENT_MUTATIONS: usize = 16;
const AUTH_FAIL_WINDOW: Duration = Duration::from_secs(60);
const AUTH_FAIL_LIMIT: u32 = 30;
const AUTH_LIMITER_MAX_ENTRIES: usize = 4096;
pub const HTTP_HEADER_READ_TIMEOUT: Duration = Duration::from_secs(15);
pub const HTTP_WRITE_STALL_TIMEOUT: Duration = Duration::from_secs(60);
const TCP_KEEPALIVE_IDLE: Duration = Duration::from_secs(30);
const TCP_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);
const LOOPBACK_RESERVE_CONNS: usize = 4;
const MIN_WRITE_PROGRESS_BYTES: usize = 16 * 1024; // 16 KiB per write_timeout window (~273 B/s floor)
const AUTO_REINDEX_BACKOFF_BASE_SECS: u64 = 10;
const AUTO_REINDEX_BACKOFF_MAX_SECS: u64 = 300;

type ReindexMutationMap = HashMap<String, Option<FileMeta>>;

#[derive(Debug, Clone, Copy)]
struct AuthBucket {
    window_start: Instant,
    failures: u32,
}

#[derive(Debug, Default)]
struct AuthRateLimiter {
    buckets: HashMap<Option<IpAddr>, AuthBucket>,
}

impl AuthRateLimiter {
    fn evict_if_needed(&mut self, now: Instant) {
        if self.buckets.len() < AUTH_LIMITER_MAX_ENTRIES {
            return;
        }
        self.buckets
            .retain(|_, b| now.duration_since(b.window_start) < AUTH_FAIL_WINDOW);
        if self.buckets.len() >= AUTH_LIMITER_MAX_ENTRIES {
            // Drop oldest entry so memory stays strictly bounded even under spoofed/distributed floods.
            if let Some(oldest_key) = self
                .buckets
                .iter()
                .min_by_key(|(_, b)| b.window_start)
                .map(|(k, _)| *k)
            {
                self.buckets.remove(&oldest_key);
            }
        }
    }

    fn is_blocked(&mut self, ip: Option<IpAddr>, now: Instant) -> bool {
        if let Some(bucket) = self.buckets.get(&ip).copied() {
            if now.duration_since(bucket.window_start) >= AUTH_FAIL_WINDOW {
                self.buckets.remove(&ip);
                return false;
            }
            return bucket.failures >= AUTH_FAIL_LIMIT;
        }
        false
    }

    fn record_failure(&mut self, ip: Option<IpAddr>, now: Instant) -> bool {
        self.evict_if_needed(now);
        let entry = self.buckets.entry(ip).or_insert(AuthBucket {
            window_start: now,
            failures: 0,
        });
        if now.duration_since(entry.window_start) >= AUTH_FAIL_WINDOW {
            entry.window_start = now;
            entry.failures = 1;
        } else {
            entry.failures = entry.failures.saturating_add(1);
        }
        entry.failures >= AUTH_FAIL_LIMIT
    }
}

#[derive(Debug, Default)]
struct PerIpDownloadTracker {
    active: HashMap<IpAddr, usize>,
}

pub struct PerIpDownloadGuard {
    ip: IpAddr,
    tracker: Arc<Mutex<PerIpDownloadTracker>>,
}

impl Drop for PerIpDownloadGuard {
    fn drop(&mut self) {
        let mut guard = self.tracker.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(count) = guard.active.get_mut(&self.ip) {
            if *count <= 1 {
                guard.active.remove(&self.ip);
            } else {
                *count -= 1;
            }
        }
    }
}

pub struct DownloadPermit {
    _global: OwnedSemaphorePermit,
    _per_ip: Option<PerIpDownloadGuard>,
}

fn canonicalize_ip(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V4(v4) => IpAddr::V4(v4),
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => IpAddr::V4(v4),
            None => IpAddr::V6(v6),
        },
    }
}

/// Normalizes an IP for rate-limit and per-IP concurrency buckets:
/// - Canonicalizes IPv4-mapped IPv6 (`::ffff:a.b.c.d`) to IPv4.
/// - Masks non-loopback IPv6 addresses to their `/64` prefix so a single residential IPv6
///   subscriber cannot rotate `/128` suffixes to bypass rate limits or per-IP connection caps.
fn rate_limit_ip_key(ip: IpAddr) -> IpAddr {
    match canonicalize_ip(ip) {
        IpAddr::V4(v4) => IpAddr::V4(v4),
        IpAddr::V6(v6) if v6.is_loopback() => IpAddr::V6(v6),
        IpAddr::V6(v6) => {
            let s = v6.segments();
            IpAddr::V6(std::net::Ipv6Addr::new(s[0], s[1], s[2], s[3], 0, 0, 0, 0))
        }
    }
}

fn is_loopback_ip(ip: IpAddr) -> bool {
    canonicalize_ip(ip).is_loopback()
}

fn is_trusted_proxy_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            let octets = v4.octets();
            v4.is_loopback()
                || v4.is_private()
                || v4.is_link_local()
                || (octets[0] == 100 && (octets[1] & 0xC0) == 64) // CGNAT / Tailscale 100.64.0.0/10
        }
        IpAddr::V6(v6) => {
            if let Some(v4) = v6.to_ipv4_mapped() {
                return is_trusted_proxy_ip(IpAddr::V4(v4));
            }
            let seg0 = v6.segments()[0];
            v6.is_loopback()
                || (seg0 & 0xfe00) == 0xfc00 // ULA fc00::/7
                || (seg0 & 0xffc0) == 0xfe80 // link-local fe80::/10
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResolvedClientIp {
    pub ip: IpAddr,
    pub from_proxy_header: bool,
}

/// Resolves the logical client IP for rate limiting and per-IP download caps.
///
/// Only honors forwarded headers when `trust_proxy_headers` is explicitly enabled AND the
/// direct TCP peer is a loopback/private/trusted proxy address. Reads ALL `X-Forwarded-For`
/// headers from last to first and right-to-left, skipping only loopback hops (never skipping
/// RFC1918/Tailscale client IPs, so LAN and Tailscale clients behind Nginx/Caddy cannot spoof
/// a forged public IP ahead of their real IP).
pub fn extract_client_ip_info(
    trust_proxy_headers: bool,
    peer_ip: Option<IpAddr>,
    headers: &HeaderMap,
) -> Option<ResolvedClientIp> {
    if trust_proxy_headers && peer_ip.is_some_and(is_trusted_proxy_ip) {
        let xff_headers: Vec<&str> = headers
            .get_all("x-forwarded-for")
            .iter()
            .filter_map(|v| v.to_str().ok())
            .collect();
        if !xff_headers.is_empty() {
            let mut rightmost_valid: Option<IpAddr> = None;
            for header_val in xff_headers.iter().rev() {
                for part in header_val.rsplit(',') {
                    let Ok(ip) = part.trim().parse::<IpAddr>() else {
                        continue;
                    };
                    if rightmost_valid.is_none() {
                        rightmost_valid = Some(ip);
                    }
                    if !is_loopback_ip(ip) {
                        return Some(ResolvedClientIp {
                            ip: canonicalize_ip(ip),
                            from_proxy_header: true,
                        });
                    }
                }
            }
            if let Some(ip) = rightmost_valid {
                return Some(ResolvedClientIp {
                    ip: canonicalize_ip(ip),
                    from_proxy_header: true,
                });
            }
        }

        if let Some(ip) = headers
            .get("x-real-ip")
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .and_then(|s| s.parse::<IpAddr>().ok())
        {
            return Some(ResolvedClientIp {
                ip: canonicalize_ip(ip),
                from_proxy_header: true,
            });
        }
    }
    peer_ip.map(|ip| ResolvedClientIp {
        ip: canonicalize_ip(ip),
        from_proxy_header: false,
    })
}

pub fn extract_client_ip(
    trust_proxy_headers: bool,
    peer_ip: Option<IpAddr>,
    headers: &HeaderMap,
) -> Option<IpAddr> {
    extract_client_ip_info(trust_proxy_headers, peer_ip, headers).map(|r| r.ip)
}

#[derive(Debug, Clone, Default)]
pub struct ReindexInfo {
    pub last_indexed: Option<usize>,
    pub last_finished_at: Option<String>,
    pub last_error: Option<String>,
    pub consecutive_failures: u32,
    pub next_auto_retry_at: Option<Instant>,
}

pub struct AppState {
    pub storage: CasStorage,
    pub index: FileIndex,
    pub public_url: Option<String>,
    pub token: Option<String>,
    pub max_upload_bytes: Option<u64>,
    pub cors_origins: Vec<String>,
    pub trust_proxy_headers: bool,
    pub reindexing: AtomicBool,
    pub needs_initial_reindex: AtomicBool,
    pub reindex_info: Mutex<ReindexInfo>,
    pub reindex_mutations: Arc<AsyncMutex<Option<ReindexMutationMap>>>,
    pub active_commits: Arc<AtomicUsize>,
    max_connections: usize,
    max_per_ip_downloads: usize,
    upload_sem: Arc<Semaphore>,
    download_sem: Arc<Semaphore>,
    per_ip_downloads: Arc<Mutex<PerIpDownloadTracker>>,
    mutation_sem: Arc<Semaphore>,
    point_read_sem: Arc<Semaphore>,
    list_read_sem: Arc<Semaphore>,
    auth_limiter: Mutex<AuthRateLimiter>,
    _data_dir_lock: Option<DataDirLock>,
}

struct ReindexingResetGuard {
    reindexing: Arc<AppState>,
}

impl Drop for ReindexingResetGuard {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.reindexing.reindex_mutations.try_lock() {
            *guard = None;
            drop(guard);
            self.reindexing.reindexing.store(false, Ordering::SeqCst);
        } else {
            let state = Arc::clone(&self.reindexing);
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    let mut guard = state.reindex_mutations.lock().await;
                    *guard = None;
                    drop(guard);
                    state.reindexing.store(false, Ordering::SeqCst);
                });
            } else {
                self.reindexing.reindexing.store(false, Ordering::SeqCst);
            }
        }
    }
}

pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    let ha = Sha256::digest(a);
    let hb = Sha256::digest(b);
    let mut diff = 0u8;
    for (&x, &y) in ha.iter().zip(hb.iter()) {
        diff |= x ^ y;
    }
    std::hint::black_box(diff) == 0
}

fn is_valid_host_header(host: &str) -> bool {
    if host.is_empty() || host.len() > 255 {
        return false;
    }
    host.bytes().all(|b| {
        b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b':' | b'[' | b']')
    })
}

impl AppState {
    pub fn resolve_base_url(&self, headers: &HeaderMap) -> String {
        if let Some(url) = &self.public_url {
            let trimmed = url.trim().trim_end_matches('/');
            if !trimmed.is_empty() {
                return trimmed.to_string();
            }
        }
        let proto = headers
            .get("x-forwarded-proto")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.split(',').next())
            .map(str::trim)
            .map(|s| {
                if s.eq_ignore_ascii_case("https") {
                    "https"
                } else {
                    "http"
                }
            })
            .unwrap_or("http");
        let host = headers
            .get(HOST)
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|s| is_valid_host_header(s))
            .unwrap_or("localhost");
        format!("{proto}://{host}")
    }

    pub async fn acquire_upload_permit(&self) -> Result<OwnedSemaphorePermit, AppError> {
        tokio::time::timeout(
            PERMIT_WAIT_TIMEOUT,
            Arc::clone(&self.upload_sem).acquire_owned(),
        )
        .await
        .map_err(|_| AppError::TooManyRequests("upload concurrency limit reached".into()))?
        .map_err(|_| AppError::Internal("upload semaphore closed".into()))
    }

    pub async fn acquire_download_permit(
        &self,
        client: Option<ResolvedClientIp>,
    ) -> Result<DownloadPermit, AppError> {
        // Only exempt genuine direct loopback peers; forwarded headers claiming 127.0.0.1
        // remain capped to prevent proxy-header bypasses.
        let per_ip = match client {
            Some(c) if c.from_proxy_header || !is_loopback_ip(c.ip) => {
                let key = rate_limit_ip_key(c.ip);
                let mut tracker = self
                    .per_ip_downloads
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                let entry = tracker.active.entry(key).or_insert(0);
                if *entry >= self.max_per_ip_downloads {
                    return Err(AppError::TooManyRequests(
                        "per-IP concurrent download limit reached".into(),
                    ));
                }
                *entry += 1;
                Some(PerIpDownloadGuard {
                    ip: key,
                    tracker: Arc::clone(&self.per_ip_downloads),
                })
            }
            _ => None,
        };

        let global = tokio::time::timeout(
            PERMIT_WAIT_TIMEOUT,
            Arc::clone(&self.download_sem).acquire_owned(),
        )
        .await
        .map_err(|_| AppError::TooManyRequests("download concurrency limit reached".into()))?
        .map_err(|_| AppError::Internal("download semaphore closed".into()))?;

        Ok(DownloadPermit {
            _global: global,
            _per_ip: per_ip,
        })
    }

    pub async fn acquire_mutation_permit(&self) -> Result<OwnedSemaphorePermit, AppError> {
        tokio::time::timeout(
            PERMIT_WAIT_TIMEOUT,
            Arc::clone(&self.mutation_sem).acquire_owned(),
        )
        .await
        .map_err(|_| AppError::TooManyRequests("storage mutation concurrency limit reached".into()))?
        .map_err(|_| AppError::Internal("mutation semaphore closed".into()))
    }

    pub async fn index_get(&self, hash: String) -> Result<Option<FileMeta>, AppError> {
        let _permit = tokio::time::timeout(
            INDEX_READ_WAIT_TIMEOUT,
            Arc::clone(&self.point_read_sem).acquire_owned(),
        )
        .await
        .map_err(|_| AppError::TooManyRequests("index point-read queue busy".into()))?
        .map_err(|_| AppError::Internal("point_read semaphore closed".into()))?;

        let index = self.index.clone();
        tokio::task::spawn_blocking(move || index.get(&hash))
            .await
            .map_err(|e| AppError::Internal(e.to_string()))?
    }

    pub async fn index_upsert(&self, meta: FileMeta) -> Result<(), AppError> {
        let index = self.index.clone();
        tokio::task::spawn_blocking(move || index.upsert(&meta))
            .await
            .map_err(|e| AppError::Internal(e.to_string()))?
    }

    pub async fn index_delete(&self, hash: String) -> Result<bool, AppError> {
        let index = self.index.clone();
        tokio::task::spawn_blocking(move || index.delete(&hash))
            .await
            .map_err(|e| AppError::Internal(e.to_string()))?
    }

    pub async fn index_list(
        &self,
        query: Option<String>,
        limit: u32,
        offset: u32,
    ) -> Result<(Vec<FileMeta>, u64), AppError> {
        // Gate before `spawn_blocking` so concurrent search bursts wait asynchronously
        // instead of parking OS threads in Tokio's shared blocking pool.
        let _permit = tokio::time::timeout(
            INDEX_READ_WAIT_TIMEOUT,
            Arc::clone(&self.list_read_sem).acquire_owned(),
        )
        .await
        .map_err(|_| AppError::TooManyRequests("index search queue busy".into()))?
        .map_err(|_| AppError::Internal("list_read semaphore closed".into()))?;

        let index = self.index.clone();
        tokio::task::spawn_blocking(move || index.list(query.as_deref(), limit, offset))
            .await
            .map_err(|e| AppError::Internal(e.to_string()))?
    }

    pub async fn index_stats(&self) -> Result<IndexStats, AppError> {
        Ok(self.index.stats_fast())
    }

    pub async fn record_reindex_mutation(&self, hash: String, meta: Option<FileMeta>) {
        let mut guard = self.reindex_mutations.lock().await;
        if let Some(map) = guard.as_mut() {
            map.insert(hash, meta);
        }
    }

    /// Triggers an initial/recovery background reindex if the server booted with an empty
    /// or recovered corrupt SQLite index and no reindex has succeeded yet, respecting
    /// exponential backoff after failed attempts so `/healthz`, `/api/status`, and the mount
    /// watcher never cause back-to-back FUSE reindex storms.
    pub fn maybe_trigger_post_mount_reindex(self: &Arc<Self>) {
        if !self.needs_initial_reindex.load(Ordering::Acquire) {
            return;
        }
        if self.reindexing.load(Ordering::Acquire) {
            return;
        }
        {
            let info = self
                .reindex_info
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(next_retry) = info.next_auto_retry_at {
                if Instant::now() < next_retry {
                    return;
                }
            }
        }
        if self.spawn_reindex() {
            info!("mount ready with pending initial/recovery reindex; triggered background reindex");
        }
    }

    /// Returns how long the background mount watcher should sleep before checking again.
    pub fn next_auto_reindex_delay(&self, default_interval: Duration) -> Duration {
        let info = self
            .reindex_info
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        match info.next_auto_retry_at {
            Some(when) => when
                .saturating_duration_since(Instant::now())
                .max(default_interval),
            None => default_interval,
        }
    }

    pub fn spawn_reindex(self: &Arc<Self>) -> bool {
        if self
            .reindexing
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return false;
        }
        let state = Arc::clone(self);
        tokio::spawn(async move {
            let _reset_guard = ReindexingResetGuard {
                reindexing: Arc::clone(&state),
            };
            {
                let mut guard = state.reindex_mutations.lock().await;
                *guard = Some(HashMap::new());
            }
            let res = async {
                let items = state.storage.scan_all().await?;
                // Acquire async mutex before entering spawn_blocking so concurrent uploads/deletes
                // yield asynchronously instead of blocking Tokio worker threads.
                let mut mut_guard = Arc::clone(&state.reindex_mutations).lock_owned().await;
                let index = state.index.clone();
                let count = tokio::task::spawn_blocking(move || {
                    let mutations_vec: Vec<(String, Option<FileMeta>)> = mut_guard
                        .take()
                        .unwrap_or_default()
                        .into_iter()
                        .collect();
                    let final_count = index.apply_reindex_snapshot(&items, &mutations_vec)?;
                    drop(mut_guard);
                    index.checkpoint_passive();
                    Ok::<usize, AppError>(final_count)
                })
                .await
                .map_err(|e| AppError::Internal(e.to_string()))??;
                Ok::<usize, AppError>(count)
            }
            .await;

            let mut guard = state
                .reindex_info
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            match res {
                Ok(count) => {
                    info!(indexed = count, "background reindex completed");
                    guard.last_indexed = Some(count);
                    guard.last_finished_at = Some(Utc::now().to_rfc3339());
                    guard.last_error = None;
                    guard.consecutive_failures = 0;
                    guard.next_auto_retry_at = None;
                    state.needs_initial_reindex.store(false, Ordering::Release);
                }
                Err(err) => {
                    guard.consecutive_failures = guard.consecutive_failures.saturating_add(1);
                    let backoff_secs = AUTO_REINDEX_BACKOFF_BASE_SECS
                        .saturating_mul(
                            1u64 << guard.consecutive_failures.saturating_sub(1).min(5),
                        )
                        .min(AUTO_REINDEX_BACKOFF_MAX_SECS);
                    guard.next_auto_retry_at =
                        Some(Instant::now() + Duration::from_secs(backoff_secs));
                    warn!(
                        error = %err,
                        consecutive_failures = guard.consecutive_failures,
                        next_retry_secs = backoff_secs,
                        "background reindex failed"
                    );
                    guard.last_error = Some(err.public_message());
                }
            }
            drop(guard);
        });
        true
    }

    pub async fn shutdown_cleanup(&self) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(12);
        while (self.reindexing.load(Ordering::SeqCst)
            || self.active_commits.load(Ordering::Acquire) > 0)
            && tokio::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let index = self.index.clone();
        if tokio::time::timeout(
            Duration::from_secs(4),
            tokio::task::spawn_blocking(move || index.checkpoint_truncate()),
        )
        .await
        .is_err()
        {
            warn!("SQLite WAL checkpoint timed out during shutdown");
        }
    }
}

async fn require_token(
    State(state): State<Arc<AppState>>,
    req: Request,
    next: Next,
) -> Result<Response, AppError> {
    if let Some(expected) = &state.token {
        let now = Instant::now();
        let peer_ip = req
            .extensions()
            .get::<ConnectInfo<SocketAddr>>()
            .map(|ci| ci.0.ip());
        let client_ip =
            extract_client_ip(state.trust_proxy_headers, peer_ip, req.headers()).map(rate_limit_ip_key);

        // Check per-IP rate limit BEFORE comparing the token so blocked attackers cannot
        // distinguish valid from invalid tokens during the cooldown window.
        let already_blocked = {
            let mut limiter = state
                .auth_limiter
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            limiter.is_blocked(client_ip, now)
        };
        if already_blocked {
            return Err(AppError::TooManyRequests(
                "too many failed authentication attempts; please retry later".into(),
            ));
        }

        let provided = req
            .headers()
            .get(AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|h| h.split_once(' '))
            .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
            .map(|(_, token)| token);
        match provided {
            Some(token) if constant_time_eq(token.as_bytes(), expected.as_bytes()) => {}
            _ => {
                let mut limiter = state
                    .auth_limiter
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                limiter.record_failure(client_ip, now);
                return Err(AppError::Unauthorized);
            }
        }
    }
    Ok(next.run(req).await)
}

fn build_cors_layer(origins: &[String], has_token: bool) -> Option<CorsLayer> {
    let cleaned: Vec<&str> = origins
        .iter()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .collect();
    if cleaned.is_empty() {
        return None;
    }

    let base = CorsLayer::new()
        .allow_methods([
            Method::GET,
            Method::POST,
            Method::PUT,
            Method::DELETE,
            Method::HEAD,
            Method::OPTIONS,
        ])
        // Always list `Authorization` explicitly (WHATWG Fetch excludes `Authorization` from `*`).
        .allow_headers([
            AUTHORIZATION,
            CONTENT_TYPE,
            HeaderName::from_static("x-filename"),
            RANGE,
            IF_NONE_MATCH,
        ])
        .expose_headers([
            CONTENT_DISPOSITION,
            CONTENT_LENGTH,
            CONTENT_RANGE,
            ACCEPT_RANGES,
            ETAG,
        ]);

    if cleaned.contains(&"*") {
        if !has_token {
            warn!("CORS wildcard '*' enabled without --token; any browser origin can manage files");
        }
        return Some(base.allow_origin(tower_http::cors::Any));
    }
    let parsed: Vec<HeaderValue> = cleaned
        .into_iter()
        .filter_map(|o| match HeaderValue::from_str(o) {
            Ok(v) => Some(v),
            Err(err) => {
                warn!(origin = o, error = %err, "ignoring invalid CORS origin");
                None
            }
        })
        .collect();
    if parsed.is_empty() {
        return None;
    }
    Some(base.allow_origin(parsed))
}

pub fn build_router(state: Arc<AppState>) -> Router {
    let cors_layer = build_cors_layer(&state.cors_origins, state.token.is_some());
    let request_limit_sem = Arc::new(Semaphore::new(state.max_connections.max(16)));

    let api_routes = Router::new()
        .route("/files", post(api::upload_multipart).get(api::list_files))
        .route("/files/raw", put(api::upload_raw))
        .route("/files/:hash", get(api::get_file_meta).delete(api::delete_file))
        .route("/reindex", post(api::trigger_reindex))
        .route("/status", get(api::get_status))
        .layer(middleware::from_fn_with_state(
            Arc::clone(&state),
            require_token,
        ));

    // Keep `/healthz` outside `limit_inflight_requests` so Docker/orchestrator probes
    // can never be starved into 429 during public download bursts.
    let limited_routes = Router::new()
        .route("/", get(ui::index_html))
        .route(
            "/f/:hash",
            get(files::get_file_short).head(files::head_file_short),
        )
        .route(
            "/f/:hash/:name",
            get(files::get_file_named).head(files::head_file_named),
        )
        .nest("/api", api_routes)
        .layer(middleware::from_fn_with_state(
            request_limit_sem,
            limit_inflight_requests,
        ));

    let mut router = Router::new()
        .route("/healthz", get(api::healthz))
        .merge(limited_routes)
        .layer(DefaultBodyLimit::disable())
        .layer(TraceLayer::new_for_http());

    if let Some(cors) = cors_layer {
        router = router.layer(cors);
    }

    router.with_state(state)
}

async fn limit_inflight_requests(
    State(sem): State<Arc<Semaphore>>,
    req: Request,
    next: Next,
) -> Result<Response, AppError> {
    let Ok(_permit) = sem.try_acquire_owned() else {
        return Err(AppError::TooManyRequests(
            "server in-flight request limit reached".into(),
        ));
    };
    Ok(next.run(req).await)
}

/// Socket wrapper enforcing a real Tokio timer for stalled and slow-trickle writes
/// (defeating both TCP zero-window stalls and 1-byte-per-window trickle download attacks).
struct WriteTimeoutIo<T> {
    inner: T,
    write_timeout: Duration,
    write_deadline: Option<Pin<Box<tokio::time::Sleep>>>,
    bytes_since_reset: usize,
}

impl<T> WriteTimeoutIo<T> {
    fn new(inner: T, write_timeout: Duration) -> Self {
        Self {
            inner,
            write_timeout,
            write_deadline: None,
            bytes_since_reset: 0,
        }
    }

    fn reset_write_window(&mut self) {
        self.write_deadline = None;
        self.bytes_since_reset = 0;
    }

    fn on_write_ready(
        &mut self,
        cx: &mut Context<'_>,
        res: std::io::Result<usize>,
    ) -> Poll<std::io::Result<usize>> {
        match res {
            Ok(n) => {
                // Only accumulate progress while a stall deadline is active so unstalled bytes
                // cannot pre-credit a future stall window and `poll_flush` chunk boundaries never
                // prematurely reset the trickle timeout.
                if let Some(timer) = self.write_deadline.as_mut() {
                    self.bytes_since_reset = self.bytes_since_reset.saturating_add(n);
                    if self.bytes_since_reset >= MIN_WRITE_PROGRESS_BYTES {
                        self.reset_write_window();
                    } else if timer.as_mut().poll(cx).is_ready() {
                        self.reset_write_window();
                        return Poll::Ready(Err(std::io::Error::new(
                            ErrorKind::TimedOut,
                            "connection write rate too slow waiting for client",
                        )));
                    }
                }
                Poll::Ready(Ok(n))
            }
            Err(e) => {
                self.reset_write_window();
                Poll::Ready(Err(e))
            }
        }
    }

    fn poll_write_stall(&mut self, cx: &mut Context<'_>) -> Option<std::io::Error> {
        let timer = self.write_deadline.get_or_insert_with(|| {
            self.bytes_since_reset = 0;
            Box::pin(tokio::time::sleep(self.write_timeout))
        });
        if timer.as_mut().poll(cx).is_ready() {
            self.reset_write_window();
            return Some(std::io::Error::new(
                ErrorKind::TimedOut,
                "connection write stalled waiting for slow client",
            ));
        }
        None
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for WriteTimeoutIo<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let before = buf.filled().len();
        let res = Pin::new(&mut self.inner).poll_read(cx, buf);
        if matches!(res, Poll::Ready(Ok(()))) && buf.filled().len() > before {
            // New inbound data (e.g. next HTTP/1.1 keep-alive request) starts a clean write window.
            self.reset_write_window();
        }
        res
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for WriteTimeoutIo<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match Pin::new(&mut self.inner).poll_write(cx, buf) {
            Poll::Ready(res) => self.on_write_ready(cx, res),
            Poll::Pending => {
                if let Some(err) = self.poll_write_stall(cx) {
                    Poll::Ready(Err(err))
                } else {
                    Poll::Pending
                }
            }
        }
    }

    fn poll_flush(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        // Do NOT reset `write_deadline` on `TcpStream::poll_flush` (which is an immediate no-op
        // called by Hyper between every body chunk) so slow-trickle streams stay bounded.
        match Pin::new(&mut self.inner).poll_flush(cx) {
            Poll::Ready(Ok(())) => Poll::Ready(Ok(())),
            Poll::Ready(Err(e)) => {
                self.reset_write_window();
                Poll::Ready(Err(e))
            }
            Poll::Pending => {
                if let Some(err) = self.poll_write_stall(cx) {
                    Poll::Ready(Err(err))
                } else {
                    Poll::Pending
                }
            }
        }
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        match Pin::new(&mut self.inner).poll_shutdown(cx) {
            Poll::Ready(res) => {
                self.reset_write_window();
                Poll::Ready(res)
            }
            Poll::Pending => {
                if let Some(err) = self.poll_write_stall(cx) {
                    Poll::Ready(Err(err))
                } else {
                    Poll::Pending
                }
            }
        }
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        match Pin::new(&mut self.inner).poll_write_vectored(cx, bufs) {
            Poll::Ready(res) => self.on_write_ready(cx, res),
            Poll::Pending => {
                if let Some(err) = self.poll_write_stall(cx) {
                    Poll::Ready(Err(err))
                } else {
                    Poll::Pending
                }
            }
        }
    }
}

fn configure_accepted_socket(stream: &TcpStream) {
    let _ = stream.set_nodelay(true);
    let sock_ref = socket2::SockRef::from(stream);
    let keepalive = socket2::TcpKeepalive::new()
        .with_time(TCP_KEEPALIVE_IDLE)
        .with_interval(TCP_KEEPALIVE_INTERVAL);
    let _ = sock_ref.set_tcp_keepalive(&keepalive);
}

struct PerIpConnGuard {
    ip: IpAddr,
    active: Arc<Mutex<HashMap<IpAddr, usize>>>,
}

impl Drop for PerIpConnGuard {
    fn drop(&mut self) {
        let mut guard = self.active.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(count) = guard.get_mut(&self.ip) {
            if *count <= 1 {
                guard.remove(&self.ip);
            } else {
                *count -= 1;
            }
        }
    }
}

/// Serves an Axum `Router` with real TCP-level connection bounding, per-IP connection capping,
/// HTTP/1 Slowloris header read timeout, per-socket write-stall timeout (defeating zero-window
/// slow download attacks), TCP keepalive, `ConnectInfo<SocketAddr>` injection, and graceful
/// shutdown draining (aborting lingering tasks if the caller drops this future on drain timeout).
pub async fn serve_with_limits<F>(
    listener: TcpListener,
    router: Router,
    max_connections: usize,
    header_read_timeout: Duration,
    write_stall_timeout: Duration,
    shutdown: F,
) -> Result<(), std::io::Error>
where
    F: Future<Output = ()> + Send,
{
    serve_with_limits_and_proxy(
        listener,
        router,
        max_connections,
        false,
        header_read_timeout,
        write_stall_timeout,
        shutdown,
    )
    .await
}

pub async fn serve_with_limits_and_proxy<F>(
    listener: TcpListener,
    router: Router,
    max_connections: usize,
    trust_proxy_headers: bool,
    header_read_timeout: Duration,
    write_stall_timeout: Duration,
    shutdown: F,
) -> Result<(), std::io::Error>
where
    F: Future<Output = ()> + Send,
{
    let max_conns = max_connections.max(1);
    let max_per_ip_conns = (max_conns / 4).clamp(16, 128).min(max_conns);
    let conn_sem = Arc::new(Semaphore::new(max_conns));
    let loopback_sem = Arc::new(Semaphore::new(LOOPBACK_RESERVE_CONNS));
    let per_ip_conns: Arc<Mutex<HashMap<IpAddr, usize>>> = Arc::new(Mutex::new(HashMap::new()));
    let graceful = GracefulShutdown::new();
    let mut conn_tasks: tokio::task::JoinSet<()> = tokio::task::JoinSet::new();
    let mut builder = Http1Builder::new();
    builder
        .timer(hyper_util::rt::TokioTimer::new())
        .header_read_timeout(header_read_timeout)
        .keep_alive(true);
    let builder = Arc::new(builder);

    tokio::pin!(shutdown);

    loop {
        while conn_tasks.try_join_next().is_some() {}

        let accepted = tokio::select! {
            biased;
            _ = &mut shutdown => break,
            res = listener.accept() => res,
        };

        let (stream, peer_addr) = match accepted {
            Ok(pair) => pair,
            Err(err) => {
                warn!(error = %err, "TCP accept error; backing off briefly");
                tokio::select! {
                    _ = &mut shutdown => break,
                    _ = tokio::time::sleep(Duration::from_millis(50)) => {}
                }
                continue;
            }
        };

        // Cap per-IP concurrent TCP connections for direct external clients so one remote host
        // cannot exhaust all `max_connections` via keep-alive `/healthz` floods. Exempt loopback
        // probes and (when `trust_proxy_headers` is enabled) trusted reverse-proxy peers.
        let peer_ip = canonicalize_ip(peer_addr.ip());
        let exempt_per_ip =
            is_loopback_ip(peer_ip) || (trust_proxy_headers && is_trusted_proxy_ip(peer_ip));
        let per_ip_guard = if exempt_per_ip {
            None
        } else {
            let key = rate_limit_ip_key(peer_ip);
            let mut active = per_ip_conns.lock().unwrap_or_else(|e| e.into_inner());
            let entry = active.entry(key).or_insert(0);
            if *entry >= max_per_ip_conns {
                debug!(%peer_addr, "dropping connection: per-IP TCP connection limit reached");
                drop(active);
                drop(stream);
                continue;
            }
            *entry += 1;
            Some(PerIpConnGuard {
                ip: key,
                active: Arc::clone(&per_ip_conns),
            })
        };

        // Acquire a connection-lifetime permit immediately. Loopback peers (e.g. local Docker
        // HEALTHCHECK) can use a small reserve pool if external traffic saturates `conn_sem`.
        let conn_permit = match Arc::clone(&conn_sem).try_acquire_owned() {
            Ok(p) => p,
            Err(_) if is_loopback_ip(peer_ip) => {
                match Arc::clone(&loopback_sem).try_acquire_owned() {
                    Ok(p) => p,
                    Err(_) => {
                        debug!(%peer_addr, "dropping connection: max connections reached");
                        drop(stream);
                        continue;
                    }
                }
            }
            Err(_) => {
                debug!(%peer_addr, "dropping connection: max connections reached");
                drop(stream);
                continue;
            }
        };

        configure_accepted_socket(&stream);
        let io = TokioIo::new(WriteTimeoutIo::new(stream, write_stall_timeout));
        let svc_router = router.clone();
        let hyper_svc = service_fn(move |mut req: hyper::Request<Incoming>| {
            req.extensions_mut().insert(ConnectInfo(peer_addr));
            let router = svc_router.clone();
            async move {
                let axum_req = req.map(axum::body::Body::new);
                router.oneshot(axum_req).await
            }
        });

        let conn = builder.serve_connection(io, hyper_svc);
        let watched = graceful.watch(conn);
        conn_tasks.spawn(async move {
            let _permit = conn_permit;
            let _per_ip = per_ip_guard;
            if let Err(err) = watched.await {
                debug!(%peer_addr, error = %err, "HTTP connection closed with error");
            }
        });
    }

    // Close the listening socket immediately on shutdown so new clients get ECONNREFUSED
    // rather than hanging in the kernel accept backlog during the 20s connection drain.
    drop(listener);
    graceful.shutdown().await;
    while conn_tasks.join_next().await.is_some() {}
    Ok(())
}

pub async fn init_app_state(cfg: &ServeConfig) -> Result<Arc<AppState>, AppError> {
    let data_dir_for_lock = cfg.data_dir.clone();
    let data_dir_lock = tokio::task::spawn_blocking(move || DataDirLock::acquire(&data_dir_for_lock))
        .await
        .map_err(|e| AppError::Internal(e.to_string()))??;

    let staging_dir = cfg.data_dir.join("staging");
    let fuse_timeout = Duration::from_secs(cfg.fuse_timeout_secs.max(1));
    let storage = CasStorage::try_with_all_options(
        cfg.storage_dir.clone(),
        staging_dir,
        cfg.max_staging_bytes,
        cfg.min_free_disk_bytes,
        !cfg.allow_root_device,
        fuse_timeout,
        cfg.fuse_workers,
    )?;
    storage.prepare_staging_dir().await?;

    if cfg.init {
        storage
            .init_storage_with_options(cfg.allow_root_device)
            .await?;
        info!(dir = %cfg.storage_dir.display(), "storage marker initialized");
    } else if !storage.is_mount_ready().await {
        warn!(
            marker = %storage.marker_path().display(),
            "mount marker missing at startup; serving 503 on writes and /healthz until CloudDrive2 mount appears"
        );
    }

    let db_path = cfg.data_dir.join("index.db");
    let (index, recovered_corrupt_db) =
        tokio::task::spawn_blocking(move || FileIndex::open_or_recover(&db_path))
            .await
            .map_err(|e| AppError::Internal(e.to_string()))??;

    let public_url = match cfg
        .public_url
        .as_deref()
        .map(|u| u.trim().trim_end_matches('/').to_string())
        .filter(|u| !u.is_empty())
    {
        Some(url) => {
            let parsed = reqwest::Url::parse(&url).map_err(|e| {
                AppError::BadRequest(format!("invalid --public-url '{url}': {e}"))
            })?;
            if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
                return Err(AppError::BadRequest(format!(
                    "invalid --public-url '{url}': must use http:// or https:// with a valid host"
                )));
            }
            Some(url)
        }
        None => None,
    };
    let token = cfg
        .token
        .as_deref()
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .map(str::to_string);

    if token.is_none() {
        warn!("--token / BDSTORE_TOKEN is not set; /api/* management endpoints are unauthenticated");
    }

    let upload_limit = cfg.max_concurrent_uploads.max(1);
    let download_limit = cfg.max_concurrent_downloads.max(1);
    let max_per_ip_downloads = if download_limit < 4 {
        download_limit
    } else {
        (download_limit / 4).clamp(4, 16)
    };

    let needs_initial_reindex = recovered_corrupt_db || index.stats_fast().total_files == 0;

    let state = Arc::new(AppState {
        storage,
        index,
        public_url,
        token,
        max_upload_bytes: cfg.max_upload_bytes,
        cors_origins: cfg.cors_origins.clone(),
        trust_proxy_headers: cfg.trust_proxy_headers,
        reindexing: AtomicBool::new(false),
        needs_initial_reindex: AtomicBool::new(needs_initial_reindex),
        reindex_info: Mutex::new(ReindexInfo::default()),
        reindex_mutations: Arc::new(AsyncMutex::new(None)),
        active_commits: Arc::new(AtomicUsize::new(0)),
        max_connections: cfg.max_connections.max(16),
        max_per_ip_downloads,
        upload_sem: Arc::new(Semaphore::new(upload_limit)),
        download_sem: Arc::new(Semaphore::new(download_limit)),
        per_ip_downloads: Arc::new(Mutex::new(PerIpDownloadTracker::default())),
        mutation_sem: Arc::new(Semaphore::new(DEFAULT_MAX_CONCURRENT_MUTATIONS)),
        point_read_sem: Arc::new(Semaphore::new(POINT_READ_POOL_SIZE)),
        list_read_sem: Arc::new(Semaphore::new(LIST_READ_POOL_SIZE)),
        auth_limiter: Mutex::new(AuthRateLimiter::default()),
        _data_dir_lock: Some(data_dir_lock),
    });

    if needs_initial_reindex && state.storage.is_mount_ready().await {
        info!("local index is empty or recovered on mounted storage; triggering background reindex");
        state.spawn_reindex();
    }

    Ok(state)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::header::{
        ACCEPT_RANGES, ACCESS_CONTROL_ALLOW_ORIGIN, CACHE_CONTROL, CONTENT_DISPOSITION,
        CONTENT_LENGTH, CONTENT_RANGE, CONTENT_SECURITY_POLICY, CONTENT_TYPE, ETAG, IF_NONE_MATCH,
        ORIGIN, RANGE, REFERRER_POLICY, X_CONTENT_TYPE_OPTIONS,
    };
    use axum::http::{HeaderValue, Method, StatusCode};
    use http_body_util::BodyExt;
    use tempfile::TempDir;
    use tower::ServiceExt;

    fn dummy_state(public_url: Option<&str>) -> (TempDir, AppState) {
        let dir = TempDir::new().unwrap();
        let storage = CasStorage::new(dir.path().join("storage"), dir.path().join("staging"));
        let index = FileIndex::open(&dir.path().join("index.db")).unwrap();
        let state = AppState {
            storage,
            index,
            public_url: public_url.map(str::to_string),
            token: None,
            max_upload_bytes: None,
            cors_origins: Vec::new(),
            trust_proxy_headers: false,
            reindexing: AtomicBool::new(false),
            needs_initial_reindex: AtomicBool::new(false),
            reindex_info: Mutex::new(ReindexInfo::default()),
            reindex_mutations: Arc::new(AsyncMutex::new(None)),
            active_commits: Arc::new(AtomicUsize::new(0)),
            max_connections: 512,
            max_per_ip_downloads: 16,
            upload_sem: Arc::new(Semaphore::new(8)),
            download_sem: Arc::new(Semaphore::new(64)),
            per_ip_downloads: Arc::new(Mutex::new(PerIpDownloadTracker::default())),
            mutation_sem: Arc::new(Semaphore::new(DEFAULT_MAX_CONCURRENT_MUTATIONS)),
            point_read_sem: Arc::new(Semaphore::new(POINT_READ_POOL_SIZE)),
            list_read_sem: Arc::new(Semaphore::new(LIST_READ_POOL_SIZE)),
            auth_limiter: Mutex::new(AuthRateLimiter::default()),
            _data_dir_lock: None,
        };
        (dir, state)
    }

    #[test]
    fn resolves_base_url_from_public_url_or_headers() {
        let (_dir1, with_public) = dummy_state(Some("https://files.example.com///"));
        let mut headers = HeaderMap::new();
        headers.insert(HOST, HeaderValue::from_static("internal:8080"));
        headers.insert("x-forwarded-proto", HeaderValue::from_static("http"));
        assert_eq!(
            with_public.resolve_base_url(&headers),
            "https://files.example.com"
        );

        let (_dir2, without_public) = dummy_state(None);
        assert_eq!(
            without_public.resolve_base_url(&headers),
            "http://internal:8080"
        );

        headers.insert("x-forwarded-proto", HeaderValue::from_static("https, http"));
        assert_eq!(
            without_public.resolve_base_url(&headers),
            "https://internal:8080"
        );

        // Normalizes uppercase HTTPS -> https
        headers.insert("x-forwarded-proto", HeaderValue::from_static("HTTPS"));
        assert_eq!(
            without_public.resolve_base_url(&headers),
            "https://internal:8080"
        );

        // Rejects malicious or non-http(s) schemes by falling back to http
        headers.insert("x-forwarded-proto", HeaderValue::from_static("javascript"));
        assert_eq!(
            without_public.resolve_base_url(&headers),
            "http://internal:8080"
        );

        headers.insert(
            "x-forwarded-proto",
            HeaderValue::from_static("javascript, https"),
        );
        assert_eq!(
            without_public.resolve_base_url(&headers),
            "http://internal:8080"
        );

        // Rejects injected Host header characters
        let mut bad_host = HeaderMap::new();
        bad_host.insert(HOST, HeaderValue::from_static("evil.com/path@victim"));
        assert_eq!(
            without_public.resolve_base_url(&bad_host),
            "http://localhost"
        );

        // Accepts IPv6 literal Host header
        let mut ipv6_host = HeaderMap::new();
        ipv6_host.insert(HOST, HeaderValue::from_static("[::1]:8080"));
        assert_eq!(
            without_public.resolve_base_url(&ipv6_host),
            "http://[::1]:8080"
        );

        let empty_headers = HeaderMap::new();
        assert_eq!(
            without_public.resolve_base_url(&empty_headers),
            "http://localhost"
        );
    }

    #[test]
    fn constant_time_eq_compares_bytes_accurately() {
        assert!(constant_time_eq(b"secret-token", b"secret-token"));
        assert!(constant_time_eq(b"", b""));
        assert!(!constant_time_eq(b"secret-token", b"secret-tokeN"));
        assert!(!constant_time_eq(b"secret-token", b"secret"));
        assert!(!constant_time_eq(b"", b"a"));
    }

    #[tokio::test]
    async fn init_app_state_rejects_invalid_public_url() {
        let dir = TempDir::new().unwrap();
        let mut cfg = ServeConfig::default_for_paths(
            dir.path().join("storage"),
            dir.path().join("data"),
        );
        cfg.init = true;
        cfg.public_url = Some("files.example.com".into()); // missing scheme
        let err = init_app_state(&cfg).await.err().unwrap();
        assert!(
            matches!(err, AppError::BadRequest(ref m) if m.contains("--public-url")),
            "expected BadRequest for invalid --public-url, got: {err:?}"
        );

        cfg.public_url = Some("ftp://files.example.com".into());
        let err2 = init_app_state(&cfg).await.err().unwrap();
        assert!(matches!(err2, AppError::BadRequest(_)));
    }

    #[tokio::test]
    async fn multipart_rejects_unbounded_preamble_and_accepts_large_single_chunk_file() {
        let dir = TempDir::new().unwrap();
        let mut cfg = ServeConfig::default_for_paths(
            dir.path().join("storage"),
            dir.path().join("data"),
        );
        cfg.init = true;
        let state = init_app_state(&cfg).await.unwrap();
        let app = build_router(state);

        // 1) Malicious 512 KiB preamble without boundary -> rejected promptly with 400 Bad Request
        let bad_preamble = vec![b'X'; 512 * 1024];
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/files")
                    .header(CONTENT_TYPE, "multipart/form-data; boundary=BOUND")
                    .body(Body::from(bad_preamble))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);

        // 2) Malicious 512 KiB part header without \r\n\r\n -> rejected promptly with 400 Bad Request
        let mut bad_hdr = b"--BOUND\r\nContent-Disposition: form-data; name=\"file\"; filename=\"a.bin\"\r\nX-Pad: ".to_vec();
        bad_hdr.extend(std::iter::repeat_n(b'A', 512 * 1024));
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/files")
                    .header(CONTENT_TYPE, "multipart/form-data; boundary=BOUND")
                    .body(Body::from(bad_hdr))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);

        // 3) Legitimate 3 MiB file (> Axum's default 2 MiB limit) delivered as a single large Body chunk still succeeds
        let mut valid_body =
            b"--BOUND\r\nContent-Disposition: form-data; name=\"file\"; filename=\"ok.bin\"\r\n\r\n"
                .to_vec();
        valid_body.extend(std::iter::repeat_n(0x42u8, 3 * 1024 * 1024));
        valid_body.extend_from_slice(b"\r\n--BOUND--\r\n");
        let res = app
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/files")
                    .header(CONTENT_TYPE, "multipart/form-data; boundary=BOUND")
                    .body(Body::from(valid_body))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = res.status();
        let body_bytes = res.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(
            status,
            StatusCode::CREATED,
            "unexpected status with body: {}",
            String::from_utf8_lossy(&body_bytes)
        );
        let uploaded: api::FileResponse = serde_json::from_slice(&body_bytes).unwrap();
        assert_eq!(uploaded.size, 3 * 1024 * 1024);
        assert_eq!(uploaded.filename, "ok.bin");
    }

    #[tokio::test]
    async fn auth_middleware_protects_api_and_leaves_public_routes_open() {
        let dir = TempDir::new().unwrap();
        let mut cfg = ServeConfig::default_for_paths(
            dir.path().join("storage"),
            dir.path().join("data"),
        );
        cfg.public_url = Some("https://cdn.example.com".into());
        cfg.token = Some("top-secret".into());
        cfg.init = true;
        cfg.max_upload_bytes = Some(1024);

        let state = init_app_state(&cfg).await.unwrap();
        let app = build_router(state);

        // Public healthz succeeds without token and does NOT emit wildcard CORS by default
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/healthz")
                    .header(ORIGIN, "https://evil.example")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert!(res.headers().get(ACCESS_CONTROL_ALLOW_ORIGIN).is_none());

        // Protected /api/status fails without token or with wrong token or wrong scheme
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/status")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);

        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/status")
                    .header(AUTHORIZATION, "Bearer wrong")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);

        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/status")
                    .header(AUTHORIZATION, "Basic top-secret")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);

        // Protected /api/status succeeds with valid Bearer token (case-insensitive scheme)
        for header_val in ["Bearer top-secret", "bearer top-secret", "BEARER top-secret"] {
            let res = app
                .clone()
                .oneshot(
                    Request::builder()
                        .uri("/api/status")
                        .header(AUTHORIZATION, header_val)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                res.status(),
                StatusCode::OK,
                "failed for header: {header_val}"
            );
        }

        // Brute-force invalid auth attempts from one IP are blocked BEFORE token check (429 even
        // if the next guess is valid), while a different client IP is unaffected.
        let attacker_addr: SocketAddr = "198.51.100.10:12345".parse().unwrap();
        let legit_addr: SocketAddr = "203.0.113.20:54321".parse().unwrap();
        let mut saw_429 = false;
        for _ in 0..35 {
            let mut req = Request::builder()
                .uri("/api/status")
                .header(AUTHORIZATION, "Bearer brute-attempt")
                .body(Body::empty())
                .unwrap();
            req.extensions_mut().insert(ConnectInfo(attacker_addr));
            let res = app.clone().oneshot(req).await.unwrap();
            if res.status() == StatusCode::TOO_MANY_REQUESTS {
                saw_429 = true;
                break;
            }
            assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
        }
        assert!(saw_429, "expected per-IP auth rate limiter to return 429");

        // Blocked attacker IP cannot probe valid tokens during cooldown
        let mut blocked_valid_req = Request::builder()
            .uri("/api/status")
            .header(AUTHORIZATION, "Bearer top-secret")
            .body(Body::empty())
            .unwrap();
        blocked_valid_req
            .extensions_mut()
            .insert(ConnectInfo(attacker_addr));
        let blocked_valid = app.clone().oneshot(blocked_valid_req).await.unwrap();
        assert_eq!(blocked_valid.status(), StatusCode::TOO_MANY_REQUESTS);

        // Separate legitimate client IP still succeeds with valid token
        let mut legit_req = Request::builder()
            .uri("/api/status")
            .header(AUTHORIZATION, "Bearer top-secret")
            .body(Body::empty())
            .unwrap();
        legit_req.extensions_mut().insert(ConnectInfo(legit_addr));
        let legit_resp = app.clone().oneshot(legit_req).await.unwrap();
        assert_eq!(legit_resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn serve_with_limits_enforces_header_and_write_stall_timeouts() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let dir = TempDir::new().unwrap();
        let mut cfg = ServeConfig::default_for_paths(
            dir.path().join("storage"),
            dir.path().join("data"),
        );
        cfg.init = true;
        cfg.max_concurrent_downloads = 1;
        let state = init_app_state(&cfg).await.unwrap();

        // Seed an 8 MiB file (larger than OS TCP send/recv buffers so a non-reading peer stalls writes)
        let mut w = state.storage.begin_staging(None).await.unwrap();
        let chunk = vec![0x5Au8; 1024 * 1024];
        for _ in 0..8 {
            w.write_chunk(&chunk).await.unwrap();
        }
        let staged = w.finish().await.unwrap();
        let stored = state
            .storage
            .commit_staged(staged, "large.bin")
            .await
            .unwrap();
        state.index_upsert(stored.meta.clone()).await.unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let router = build_router(Arc::clone(&state));
        let srv = tokio::spawn(async move {
            let _ = serve_with_limits(
                listener,
                router,
                16,
                Duration::from_millis(250),
                Duration::from_millis(250),
                async move {
                    let _ = shutdown_rx.await;
                },
            )
            .await;
        });

        // 1) Slowloris client sends partial header and stalls -> server closes connection promptly
        let mut slow_hdr = TcpStream::connect(addr).await.unwrap();
        slow_hdr.write_all(b"GET /healthz HTTP/1.1\r\n").await.unwrap();
        let mut drain_buf = [0u8; 256];
        let closed = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                match slow_hdr.read(&mut drain_buf).await {
                    Ok(0) | Err(_) => return true,
                    Ok(_) => continue,
                }
            }
        })
        .await;
        assert!(closed.is_ok(), "Slowloris connection should be closed by header_read_timeout");

        // 2) Zero-window stalled downloader stops reading -> WriteTimeoutIo breaks stall and frees download_sem
        let mut stalled_dl = TcpStream::connect(addr).await.unwrap();
        let req = format!(
            "GET /f/{} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
            stored.meta.hash
        );
        stalled_dl.write_all(req.as_bytes()).await.unwrap();
        // Do NOT read from `stalled_dl`; wait for WriteTimeoutIo to drop the connection and release download_sem.
        let freed = tokio::time::timeout(Duration::from_secs(3), async {
            // Give server a moment to accept and acquire the single download permit
            tokio::time::sleep(Duration::from_millis(80)).await;
            loop {
                if state.download_sem.available_permits() == 1 {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await;
        assert!(
            freed.is_ok(),
            "stalled zero-window download must be terminated and release download_sem"
        );
        drop(stalled_dl);

        let _ = shutdown_tx.send(());
        let _ = tokio::time::timeout(Duration::from_secs(2), srv).await;
    }

    #[tokio::test]
    async fn raw_upload_range_etag_head_and_unmounted_503() {
        let dir = TempDir::new().unwrap();
        let mut cfg = ServeConfig::default_for_paths(
            dir.path().join("storage"),
            dir.path().join("data"),
        );
        cfg.public_url = Some("https://cdn.example.com".into());
        cfg.init = true;

        let state = init_app_state(&cfg).await.unwrap();
        let app = build_router(Arc::clone(&state));

        // Upload via PUT /api/files/raw
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::PUT)
                    .uri("/api/files/raw")
                    .header("x-filename", "architecture.png")
                    .body(Body::from("0123456789abcdef"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::CREATED);
        let body = res.into_body().collect().await.unwrap().to_bytes();
        let uploaded: api::FileResponse = serde_json::from_slice(&body).unwrap();
        assert_eq!(uploaded.deduplicated, Some(false));
        assert!(uploaded.url.ends_with("/architecture.png"));

        // Upload a PDF and verify direct links default to attachment download with sandbox CSP
        let pdf_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::PUT)
                    .uri("/api/files/raw")
                    .header("x-filename", "manual.pdf")
                    .body(Body::from("%PDF-1.4 fake"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(pdf_res.status(), StatusCode::CREATED);
        let pdf_uploaded: api::FileResponse =
            serde_json::from_slice(&pdf_res.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        let pdf_get = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/f/{}", pdf_uploaded.hash))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(pdf_get.status(), StatusCode::OK);
        assert_eq!(pdf_get.headers().get(CONTENT_TYPE).unwrap(), "application/pdf");
        assert_eq!(pdf_get.headers().get(CONTENT_SECURITY_POLICY).unwrap(), "sandbox");
        assert!(pdf_get
            .headers()
            .get(CONTENT_DISPOSITION)
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("attachment; "));

        // Full GET /f/:hash returns 200 with nosniff, referrer-policy, and sandbox CSP headers
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/f/{}", uploaded.hash))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(res.headers().get(X_CONTENT_TYPE_OPTIONS).unwrap(), "nosniff");
        assert_eq!(res.headers().get(REFERRER_POLICY).unwrap(), "no-referrer");
        assert_eq!(res.headers().get(CONTENT_SECURITY_POLICY).unwrap(), "sandbox");
        let full = res.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(&full[..], b"0123456789abcdef");

        // Partial Range request returns 206 with exact slice and security headers
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/f/{}/architecture.png", uploaded.hash))
                    .header(RANGE, "bytes=4-9")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(res.headers().get(CONTENT_RANGE).unwrap(), "bytes 4-9/16");
        assert_eq!(res.headers().get(CONTENT_LENGTH).unwrap(), "6");
        assert_eq!(res.headers().get(ACCEPT_RANGES).unwrap(), "bytes");
        assert_eq!(res.headers().get(CONTENT_TYPE).unwrap(), "image/png");
        assert_eq!(res.headers().get(X_CONTENT_TYPE_OPTIONS).unwrap(), "nosniff");
        assert_eq!(res.headers().get(CONTENT_SECURITY_POLICY).unwrap(), "sandbox");
        let slice = res.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(&slice[..], b"456789");

        // Orphan blob (no index row and no .meta.json) ignores caller URL extension for MIME
        state.index_delete(uploaded.hash.clone()).await.unwrap();
        let meta_path = state.storage.meta_path(&uploaded.hash).unwrap();
        std::fs::remove_file(&meta_path).unwrap();
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/f/{}/evil.html", uploaded.hash))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(
            res.headers().get(CONTENT_TYPE).unwrap(),
            "application/octet-stream"
        );
        assert_eq!(res.headers().get(CACHE_CONTROL).unwrap(), "no-store");
        assert_eq!(res.headers().get(X_CONTENT_TYPE_OPTIONS).unwrap(), "nosniff");
        assert_eq!(res.headers().get(CONTENT_SECURITY_POLICY).unwrap(), "sandbox");

        // If-None-Match returns 304 Not Modified
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/f/{}", uploaded.hash))
                    .header(IF_NONE_MATCH, format!("W/\"{}\"", uploaded.hash))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_MODIFIED);
        assert_eq!(
            res.headers().get(ETAG).unwrap(),
            &format!("\"{}\"", uploaded.hash)
        );
        assert_eq!(
            res.headers().get(CACHE_CONTROL).unwrap(),
            "public, max-age=31536000, immutable"
        );

        // HEAD with ?download=1 returns empty body and attachment disposition
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::HEAD)
                    .uri(format!("/f/{}?download=1", uploaded.hash))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert!(res
            .headers()
            .get(CONTENT_DISPOSITION)
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("attachment; "));
        assert!(res
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .is_empty());

        // Simulate unmounted storage: GET /api/files/:missing_hash returns 503 without leaking path
        std::fs::remove_file(state.storage.marker_path()).unwrap();
        let missing = "0000000000000000000000000000000000000000000000000000000000000000";
        let res = app
            .oneshot(
                Request::builder()
                    .uri(format!("/api/files/{missing}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body_bytes = res.into_body().collect().await.unwrap().to_bytes();
        let body_str = std::str::from_utf8(&body_bytes).unwrap();
        assert!(!body_str.contains(".bdstore-format"));
    }

    #[tokio::test]
    async fn trust_proxy_headers_and_per_ip_download_caps_work() {
        let proxy_ip: IpAddr = "127.0.0.1".parse().unwrap();
        let public_peer: IpAddr = "198.51.100.99".parse().unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-forwarded-for",
            HeaderValue::from_static("1.2.3.4, 203.0.113.55, 127.0.0.1"),
        );

        // Disabled -> ignores proxy headers
        assert_eq!(
            extract_client_ip(false, Some(proxy_ip), &headers),
            Some(proxy_ip)
        );
        // Enabled but direct peer is public -> refuses spoofed proxy headers
        assert_eq!(
            extract_client_ip(true, Some(public_peer), &headers),
            Some(public_peer)
        );
        // Enabled with trusted proxy peer -> skips only loopback and picks proxy-appended IP (blocks 1.2.3.4 spoof)
        assert_eq!(
            extract_client_ip(true, Some(proxy_ip), &headers),
            Some("203.0.113.55".parse().unwrap())
        );

        // Tailscale / LAN client behind local reverse proxy MUST NOT be skipped when forging a public IP
        let mut tailscale_spoof = HeaderMap::new();
        tailscale_spoof.insert(
            "x-forwarded-for",
            HeaderValue::from_static("203.0.113.1, 100.64.1.50"),
        );
        assert_eq!(
            extract_client_ip(true, Some(proxy_ip), &tailscale_spoof),
            Some("100.64.1.50".parse().unwrap())
        );
        let mut lan_spoof = HeaderMap::new();
        lan_spoof.insert(
            "x-forwarded-for",
            HeaderValue::from_static("1.2.3.4, 192.168.1.50"),
        );
        assert_eq!(
            extract_client_ip(true, Some(proxy_ip), &lan_spoof),
            Some("192.168.1.50".parse().unwrap())
        );

        // IPv4-mapped IPv6 loopback (::ffff:127.0.0.1) is recognized as loopback on dual-stack sockets
        let mapped_lb: IpAddr = "::ffff:127.0.0.1".parse().unwrap();
        assert!(is_loopback_ip(mapped_lb));
        let mut mapped_xff = HeaderMap::new();
        mapped_xff.insert(
            "x-forwarded-for",
            HeaderValue::from_static("1.2.3.4, 203.0.113.77, ::ffff:127.0.0.1"),
        );
        assert_eq!(
            extract_client_ip(true, Some(mapped_lb), &mapped_xff),
            Some("203.0.113.77".parse().unwrap())
        );

        // IPv6 /64 rate-limit bucketing groups different host suffixes in the same /64
        let v6_a: IpAddr = "2001:db8:abcd:1234::1".parse().unwrap();
        let v6_b: IpAddr = "2001:db8:abcd:1234:ffff:eeee:dddd:cccc".parse().unwrap();
        assert_eq!(rate_limit_ip_key(v6_a), rate_limit_ip_key(v6_b));
        assert_eq!(
            rate_limit_ip_key("::ffff:198.51.100.5".parse().unwrap()),
            "198.51.100.5".parse::<IpAddr>().unwrap()
        );

        // Spoofed X-Real-IP MUST NOT override X-Forwarded-For (Caddy/Cloudflare/Traefik safety)
        headers.insert("x-real-ip", HeaderValue::from_static("127.0.0.1"));
        let resolved = extract_client_ip_info(true, Some(proxy_ip), &headers).unwrap();
        assert_eq!(resolved.ip, "203.0.113.55".parse::<IpAddr>().unwrap());
        assert!(resolved.from_proxy_header);

        // Multiple X-Forwarded-For headers -> rightmost header appended by proxy wins over spoofed first header
        let mut multi_xff = HeaderMap::new();
        multi_xff.append("x-forwarded-for", HeaderValue::from_static("1.2.3.4"));
        multi_xff.append(
            "x-forwarded-for",
            HeaderValue::from_static("198.51.100.42"),
        );
        assert_eq!(
            extract_client_ip(true, Some(proxy_ip), &multi_xff),
            Some("198.51.100.42".parse().unwrap())
        );

        // End-to-end: behind reverse proxy, one attacker IP getting rate-limited does NOT block
        // another legitimate client IP arriving through the same proxy socket.
        let dir = TempDir::new().unwrap();
        let mut cfg = ServeConfig::default_for_paths(
            dir.path().join("storage"),
            dir.path().join("data"),
        );
        cfg.init = true;
        cfg.token = Some("proxy-secret".into());
        cfg.trust_proxy_headers = true;
        cfg.max_concurrent_downloads = 16; // max_per_ip_downloads = 4
        let state = init_app_state(&cfg).await.unwrap();
        let app = build_router(Arc::clone(&state));

        let proxy_addr: SocketAddr = "127.0.0.1:45678".parse().unwrap();
        let mut saw_429 = false;
        for _ in 0..35 {
            let mut req = Request::builder()
                .uri("/api/status")
                .header(AUTHORIZATION, "Bearer bad-guess")
                .header("x-forwarded-for", "198.51.100.77")
                .body(Body::empty())
                .unwrap();
            req.extensions_mut().insert(ConnectInfo(proxy_addr));
            let res = app.clone().oneshot(req).await.unwrap();
            if res.status() == StatusCode::TOO_MANY_REQUESTS {
                saw_429 = true;
                break;
            }
        }
        assert!(saw_429, "attacker behind proxy should be rate-limited");

        let mut legit_req = Request::builder()
            .uri("/api/status")
            .header(AUTHORIZATION, "Bearer proxy-secret")
            .header("x-forwarded-for", "203.0.113.88")
            .body(Body::empty())
            .unwrap();
        legit_req.extensions_mut().insert(ConnectInfo(proxy_addr));
        let legit_res = app.clone().oneshot(legit_req).await.unwrap();
        assert_eq!(
            legit_res.status(),
            StatusCode::OK,
            "legitimate client behind same proxy must not be locked out"
        );

        // Per-IP download limiter caps one external IP at 4 permits without blocking another IP
        let ip_a = ResolvedClientIp {
            ip: "198.51.100.1".parse().unwrap(),
            from_proxy_header: false,
        };
        let ip_b = ResolvedClientIp {
            ip: "203.0.113.2".parse().unwrap(),
            from_proxy_header: false,
        };
        let mut held = Vec::new();
        for _ in 0..4 {
            held.push(state.acquire_download_permit(Some(ip_a)).await.unwrap());
        }
        assert!(matches!(
            state.acquire_download_permit(Some(ip_a)).await,
            Err(AppError::TooManyRequests(_))
        ));
        // Another client IP still succeeds
        let _other = state.acquire_download_permit(Some(ip_b)).await.unwrap();
        // Dropping one permit frees capacity for ip_a
        held.pop();
        let _recovered = state.acquire_download_permit(Some(ip_a)).await.unwrap();

        // Forwarded loopback (`from_proxy_header: true`) is NOT exempted from per-IP download cap
        let spoofed_loopback = ResolvedClientIp {
            ip: "127.0.0.1".parse().unwrap(),
            from_proxy_header: true,
        };
        let mut lb_held = Vec::new();
        for _ in 0..4 {
            lb_held.push(
                state
                    .acquire_download_permit(Some(spoofed_loopback))
                    .await
                    .unwrap(),
            );
        }
        assert!(matches!(
            state.acquire_download_permit(Some(spoofed_loopback)).await,
            Err(AppError::TooManyRequests(_))
        ));

        // Wait for startup's initial reindex to finish, then verify backoff blocks premature retries
        for _ in 0..100 {
            if !state.reindexing.load(Ordering::Acquire) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(!state.reindexing.load(Ordering::Acquire));

        state.needs_initial_reindex.store(true, Ordering::Release);
        {
            let mut info = state.reindex_info.lock().unwrap();
            info.consecutive_failures = 2;
            info.next_auto_retry_at = Some(Instant::now() + Duration::from_secs(60));
        }
        state.maybe_trigger_post_mount_reindex();
        assert!(
            !state.reindexing.load(Ordering::Acquire),
            "maybe_trigger_post_mount_reindex must honor exponential backoff window"
        );
        assert!(
            state.next_auto_reindex_delay(Duration::from_secs(10)) >= Duration::from_secs(50)
        );

        // Wildcard CORS with --token MUST explicitly list `authorization` in Access-Control-Allow-Headers
        let cors_dir = TempDir::new().unwrap();
        let mut cors_cfg = ServeConfig::default_for_paths(
            cors_dir.path().join("storage"),
            cors_dir.path().join("data"),
        );
        cors_cfg.init = true;
        cors_cfg.token = Some("tok".into());
        cors_cfg.cors_origins = vec!["*".into()];
        let cors_state = init_app_state(&cors_cfg).await.unwrap();
        let cors_app = build_router(cors_state);
        let preflight = cors_app
            .oneshot(
                Request::builder()
                    .method(Method::OPTIONS)
                    .uri("/api/status")
                    .header(ORIGIN, "https://app.example.com")
                    .header("access-control-request-method", "GET")
                    .header("access-control-request-headers", "authorization")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(preflight.status(), StatusCode::OK);
        let allow_hdrs = preflight
            .headers()
            .get("access-control-allow-headers")
            .unwrap()
            .to_str()
            .unwrap()
            .to_ascii_lowercase();
        assert!(
            allow_hdrs.contains("authorization"),
            "wildcard CORS preflight must explicitly include authorization, got: {allow_hdrs}"
        );
    }
}
