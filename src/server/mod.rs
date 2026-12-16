pub mod api;
pub mod files;
pub mod ui;

use crate::config::ServeConfig;
use crate::error::AppError;
use crate::index::{FileIndex, IndexStats};
use crate::storage::{CasStorage, FileMeta};
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::header::{AUTHORIZATION, HOST};
use axum::http::HeaderMap;
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::routing::{get, post, put};
use axum::Router;
use chrono::Utc;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tower_http::cors::CorsLayer;
use tower_http::trace::TraceLayer;
use tracing::{info, warn};

#[derive(Debug, Clone, Default)]
pub struct ReindexInfo {
    pub last_indexed: Option<usize>,
    pub last_finished_at: Option<String>,
    pub last_error: Option<String>,
}

pub struct AppState {
    pub storage: CasStorage,
    pub index: FileIndex,
    pub public_url: Option<String>,
    pub token: Option<String>,
    pub max_upload_bytes: Option<u64>,
    pub reindexing: AtomicBool,
    pub reindex_info: Mutex<ReindexInfo>,
    pub reindex_mutations: Mutex<Option<HashMap<String, Option<FileMeta>>>>,
}

struct ReindexingResetGuard<'a> {
    reindexing: &'a AtomicBool,
    reindex_mutations: &'a Mutex<Option<HashMap<String, Option<FileMeta>>>>,
}

impl Drop for ReindexingResetGuard<'_> {
    fn drop(&mut self) {
        let mut guard = self
            .reindex_mutations
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *guard = None;
        drop(guard);
        self.reindexing.store(false, Ordering::SeqCst);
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
            .filter(|s| !s.is_empty())
            .unwrap_or("localhost");
        format!("{proto}://{host}")
    }

    pub async fn index_get(&self, hash: String) -> Result<Option<FileMeta>, AppError> {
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
        let index = self.index.clone();
        tokio::task::spawn_blocking(move || index.list(query.as_deref(), limit, offset))
            .await
            .map_err(|e| AppError::Internal(e.to_string()))?
    }

    pub async fn index_stats(&self) -> Result<IndexStats, AppError> {
        let index = self.index.clone();
        tokio::task::spawn_blocking(move || index.stats())
            .await
            .map_err(|e| AppError::Internal(e.to_string()))?
    }

    pub fn record_reindex_mutation(&self, hash: String, meta: Option<FileMeta>) {
        let mut guard = self
            .reindex_mutations
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(map) = guard.as_mut() {
            map.insert(hash, meta);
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
        {
            let mut guard = self
                .reindex_mutations
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            *guard = Some(HashMap::new());
        }
        let state = Arc::clone(self);
        tokio::spawn(async move {
            let _reset_guard = ReindexingResetGuard {
                reindexing: &state.reindexing,
                reindex_mutations: &state.reindex_mutations,
            };
            let res = async {
                let items = state.storage.scan_all().await?;
                let state_for_blocking = Arc::clone(&state);
                let count = tokio::task::spawn_blocking(move || {
                    let base_count = state_for_blocking.index.replace_all(&items)?;
                    let mut guard = state_for_blocking
                        .reindex_mutations
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    let mutations = guard.take().unwrap_or_default();
                    if mutations.is_empty() {
                        return Ok::<usize, AppError>(base_count);
                    }
                    for (hash, opt_meta) in mutations {
                        match opt_meta {
                            Some(meta) => state_for_blocking.index.upsert(&meta)?,
                            None => {
                                let _ = state_for_blocking.index.delete(&hash)?;
                            }
                        }
                    }
                    drop(guard);
                    let stats = state_for_blocking.index.stats()?;
                    Ok::<usize, AppError>(stats.total_files as usize)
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
                }
                Err(err) => {
                    warn!(error = %err, "background reindex failed");
                    guard.last_error = Some(err.to_string());
                }
            }
            drop(guard);
        });
        true
    }
}

async fn require_token(
    State(state): State<Arc<AppState>>,
    req: Request,
    next: Next,
) -> Result<Response, AppError> {
    if let Some(expected) = &state.token {
        let provided = req
            .headers()
            .get(AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|h| h.split_once(' '))
            .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
            .map(|(_, token)| token);
        match provided {
            Some(token) if constant_time_eq(token.as_bytes(), expected.as_bytes()) => {}
            _ => return Err(AppError::Unauthorized),
        }
    }
    Ok(next.run(req).await)
}

pub fn build_router(state: Arc<AppState>) -> Router {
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

    Router::new()
        .route("/", get(ui::index_html))
        .route("/healthz", get(api::healthz))
        .route(
            "/f/:hash",
            get(files::get_file_short).head(files::head_file_short),
        )
        .route(
            "/f/:hash/:name",
            get(files::get_file_named).head(files::head_file_named),
        )
        .nest("/api", api_routes)
        .layer(DefaultBodyLimit::disable())
        .layer(CorsLayer::permissive())
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

pub async fn init_app_state(cfg: &ServeConfig) -> Result<Arc<AppState>, AppError> {
    let staging_dir = cfg.data_dir.join("staging");
    let storage = CasStorage::new(cfg.storage_dir.clone(), staging_dir);
    storage.prepare_staging_dir().await?;

    if cfg.init {
        storage.init_storage().await?;
        info!(dir = %cfg.storage_dir.display(), "storage marker initialized");
    } else if !storage.is_mount_ready().await {
        warn!(
            marker = %storage.marker_path().display(),
            "mount marker missing at startup; serving 503 on writes and /healthz until CloudDrive2 mount appears"
        );
    }

    let db_path = cfg.data_dir.join("index.db");
    let index = tokio::task::spawn_blocking(move || FileIndex::open(&db_path))
        .await
        .map_err(|e| AppError::Internal(e.to_string()))??;
    let public_url = cfg
        .public_url
        .as_deref()
        .map(|u| u.trim().trim_end_matches('/').to_string())
        .filter(|u| !u.is_empty());
    let token = cfg
        .token
        .as_deref()
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .map(str::to_string);

    let state = Arc::new(AppState {
        storage,
        index,
        public_url,
        token,
        max_upload_bytes: cfg.max_upload_bytes,
        reindexing: AtomicBool::new(false),
        reindex_info: Mutex::new(ReindexInfo::default()),
        reindex_mutations: Mutex::new(None),
    });

    if state.storage.is_mount_ready().await && state.index_stats().await?.total_files == 0 {
        info!("local index is empty on mounted storage; triggering background reindex");
        state.spawn_reindex();
    }

    Ok(state)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::header::{
        ACCEPT_RANGES, CACHE_CONTROL, CONTENT_DISPOSITION, CONTENT_LENGTH, CONTENT_RANGE,
        CONTENT_SECURITY_POLICY, CONTENT_TYPE, ETAG, IF_NONE_MATCH, RANGE, X_CONTENT_TYPE_OPTIONS,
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
            reindexing: AtomicBool::new(false),
            reindex_info: Mutex::new(ReindexInfo::default()),
            reindex_mutations: Mutex::new(None),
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
    async fn auth_middleware_protects_api_and_leaves_public_routes_open() {
        let dir = TempDir::new().unwrap();
        let cfg = ServeConfig {
            listen: "127.0.0.1:0".into(),
            storage_dir: dir.path().join("storage"),
            data_dir: dir.path().join("data"),
            public_url: Some("https://cdn.example.com".into()),
            token: Some("top-secret".into()),
            init: true,
            max_upload_bytes: Some(1024),
        };
        let state = init_app_state(&cfg).await.unwrap();
        let app = build_router(state);

        // Public healthz succeeds without token
        let res = app
            .clone()
            .oneshot(Request::builder().uri("/healthz").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);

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
            assert_eq!(res.status(), StatusCode::OK, "failed for header: {header_val}");
        }
    }

    #[tokio::test]
    async fn raw_upload_range_etag_head_and_unmounted_503() {
        let dir = TempDir::new().unwrap();
        let cfg = ServeConfig {
            listen: "127.0.0.1:0".into(),
            storage_dir: dir.path().join("storage"),
            data_dir: dir.path().join("data"),
            public_url: Some("https://cdn.example.com".into()),
            token: None,
            init: true,
            max_upload_bytes: None,
        };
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

        // Full GET /f/:hash returns 200 with nosniff and sandbox CSP headers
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

        // Simulate unmounted storage: GET /api/files/:missing_hash returns 503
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
    }
}
