use crate::error::AppError;
use crate::server::files::encode_url_filename;
use crate::server::AppState;
use crate::storage::{validate_hash, FileMeta, StagedFile};
use axum::body::Body;
use axum::extract::{FromRequest, Multipart, Path, Query, Request, State};
use axum::http::header::CONTENT_LENGTH;
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use percent_encoding::percent_decode;
use serde::{Deserialize, Serialize};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::sync::OwnedSemaphorePermit;

const UPLOAD_IDLE_TIMEOUT: Duration = Duration::from_secs(60);
const MIN_UPLOAD_PROGRESS_BYTES: u64 = 16 * 1024; // 16 KiB per UPLOAD_IDLE_TIMEOUT window (~273 B/s floor)
const MULTIPART_OVERHEAD_MARGIN: u64 = 64 * 1024;
const MAX_NON_FILE_MULTIPART_BYTES: usize = 64 * 1024;
const MAX_NON_FILE_MULTIPART_FIELDS: usize = 64;
const MAX_MULTIPART_CONTROL_BYTES: usize = 256 * 1024;
const MULTIPART_CONTROL_SLICE_BYTES: usize = 16 * 1024;

/// Enforces a minimum inbound upload throughput per `UPLOAD_IDLE_TIMEOUT` window so slow-trickle
/// clients sending 1 byte every ~55s cannot pin `upload_sem` permits indefinitely.
struct UploadProgressTracker {
    window_start: Instant,
    window_bytes: u64,
}

impl UploadProgressTracker {
    fn new() -> Self {
        Self {
            window_start: Instant::now(),
            window_bytes: 0,
        }
    }

    fn record_bytes(&mut self, len: usize) -> Result<(), AppError> {
        self.window_bytes = self.window_bytes.saturating_add(len as u64);
        if self.window_bytes >= MIN_UPLOAD_PROGRESS_BYTES {
            self.window_start = Instant::now();
            self.window_bytes = 0;
        } else if self.window_start.elapsed() >= UPLOAD_IDLE_TIMEOUT {
            return Err(AppError::BadRequest(
                "upload transfer rate too slow".into(),
            ));
        }
        Ok(())
    }

    fn remaining_window(&self) -> Duration {
        UPLOAD_IDLE_TIMEOUT.saturating_sub(self.window_start.elapsed())
    }
}

/// Bounds RAM buffering inside `multer::Multipart` while locating boundaries and parsing part
/// headers (defeating chunked multipart preamble/header OOM DoS when `DefaultBodyLimit` is disabled).
struct GuardedMultipartStream<S> {
    inner: Pin<Box<S>>,
    pending: Option<Bytes>,
    /// Forces a single `Poll::Pending` yield after each control-phase slice so `multer`'s greedy
    /// `StreamBuffer::poll_stream` drains at most one 16 KiB slice before parsing boundaries/headers.
    yield_after_control_slice: bool,
    in_file_field: Arc<AtomicBool>,
    control_bytes: usize,
    total_bytes: u64,
    max_upload_limit: Option<u64>,
    staging_quota_limit: Option<u64>,
    limit_err: Arc<StdMutex<Option<AppError>>>,
}

impl<S> GuardedMultipartStream<S> {
    fn check_and_account(&mut self, len: usize, in_file: bool) -> Result<(), std::io::Error> {
        if !in_file {
            self.control_bytes = self.control_bytes.saturating_add(len);
            if self.control_bytes > MAX_MULTIPART_CONTROL_BYTES {
                let mut slot = self.limit_err.lock().unwrap_or_else(|e| e.into_inner());
                *slot = Some(AppError::BadRequest(
                    "multipart preamble or headers exceed maximum allowed size".into(),
                ));
                return Err(std::io::Error::other("multipart control size limit exceeded"));
            }
        }
        self.total_bytes = self.total_bytes.saturating_add(len as u64);
        let overhead = MULTIPART_OVERHEAD_MARGIN + MAX_MULTIPART_CONTROL_BYTES as u64;
        if let Some(limit) = self.max_upload_limit {
            if self.total_bytes > limit.saturating_add(overhead) {
                let mut slot = self.limit_err.lock().unwrap_or_else(|e| e.into_inner());
                *slot = Some(AppError::PayloadTooLarge(limit));
                return Err(std::io::Error::other("multipart upload exceeds max_upload_bytes"));
            }
        }
        if let Some(quota) = self.staging_quota_limit {
            if self.total_bytes > quota.saturating_add(overhead) {
                let mut slot = self.limit_err.lock().unwrap_or_else(|e| e.into_inner());
                *slot = Some(AppError::InsufficientStorage(format!(
                    "multipart stream exceeds local staging quota ({quota} bytes)"
                )));
                return Err(std::io::Error::other("multipart upload exceeds staging quota"));
            }
        }
        Ok(())
    }
}

impl<S, E> Stream for GuardedMultipartStream<S>
where
    S: Stream<Item = Result<Bytes, E>>,
    E: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let in_file = self.in_file_field.load(Ordering::Acquire);
        if !in_file && self.yield_after_control_slice {
            self.yield_after_control_slice = false;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        if let Some(mut buf) = self.pending.take() {
            let chunk = if !in_file && buf.len() > MULTIPART_CONTROL_SLICE_BYTES {
                let slice = buf.split_to(MULTIPART_CONTROL_SLICE_BYTES);
                self.pending = Some(buf);
                slice
            } else {
                buf
            };
            if let Err(err) = self.check_and_account(chunk.len(), in_file) {
                return Poll::Ready(Some(Err(err)));
            }
            if !in_file {
                self.yield_after_control_slice = true;
            }
            return Poll::Ready(Some(Ok(chunk)));
        }

        match self.inner.as_mut().poll_next(cx) {
            Poll::Ready(Some(Ok(mut buf))) => {
                if buf.is_empty() {
                    return Poll::Ready(Some(Ok(buf)));
                }
                let chunk = if !in_file && buf.len() > MULTIPART_CONTROL_SLICE_BYTES {
                    let slice = buf.split_to(MULTIPART_CONTROL_SLICE_BYTES);
                    self.pending = Some(buf);
                    slice
                } else {
                    buf
                };
                if let Err(err) = self.check_and_account(chunk.len(), in_file) {
                    return Poll::Ready(Some(Err(err)));
                }
                if !in_file {
                    self.yield_after_control_slice = true;
                }
                Poll::Ready(Some(Ok(chunk)))
            }
            Poll::Ready(Some(Err(err))) => Poll::Ready(Some(Err(std::io::Error::other(err.into())))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

struct CommitCounterGuard(Arc<AtomicUsize>);

impl CommitCounterGuard {
    fn new(counter: Arc<AtomicUsize>) -> Self {
        counter.fetch_add(1, Ordering::AcqRel);
        Self(counter)
    }
}

impl Drop for CommitCounterGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct FileResponse {
    pub hash: String,
    pub filename: String,
    pub size: u64,
    pub mime: String,
    pub created_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deduplicated: Option<bool>,
    pub url: String,
    pub short_url: String,
}

impl FileResponse {
    pub fn from_meta(meta: FileMeta, base_url: &str, deduplicated: Option<bool>) -> Self {
        let encoded_name = encode_url_filename(&meta.filename);
        let short_url = format!("{base_url}/f/{}", meta.hash);
        let url = format!("{base_url}/f/{}/{encoded_name}", meta.hash);
        Self {
            hash: meta.hash,
            filename: meta.filename,
            size: meta.size,
            mime: meta.mime,
            created_at: meta.created_at,
            deduplicated,
            url,
            short_url,
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct ListQuery {
    pub q: Option<String>,
    pub limit: Option<u32>,
    pub offset: Option<u32>,
}

#[derive(Debug, Deserialize, Default)]
pub struct MetaQuery {
    pub verify: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ListResponse {
    pub items: Vec<FileResponse>,
    pub total: u64,
    pub limit: u32,
    pub offset: u32,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct HealthResponse {
    pub status: String,
    pub mount_ok: bool,
    pub reindexing: bool,
    pub indexed_files: u64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct StatusResponse {
    pub mount_ok: bool,
    pub reindexing: bool,
    pub indexed_files: u64,
    pub total_bytes: u64,
    pub last_reindex_count: Option<usize>,
    pub last_reindex_at: Option<String>,
    pub last_reindex_error: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct DeleteResponse {
    pub deleted: bool,
    pub hash: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ReindexResponse {
    pub started: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

fn check_declared_content_length(
    state: &AppState,
    headers: &HeaderMap,
    overhead_margin: u64,
) -> Result<(), AppError> {
    let Some(cl) = headers
        .get(CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
    else {
        return Ok(());
    };
    if let Some(limit) = state.max_upload_bytes {
        if cl > limit.saturating_add(overhead_margin) {
            return Err(AppError::PayloadTooLarge(limit));
        }
    }
    if let Some(quota) = state.storage.staging_quota_bytes() {
        if cl > quota.saturating_add(overhead_margin) {
            return Err(AppError::InsufficientStorage(format!(
                "declared Content-Length ({cl} bytes) exceeds local staging quota ({quota} bytes)"
            )));
        }
    }
    Ok(())
}

pub async fn healthz(
    State(state): State<Arc<AppState>>,
) -> (StatusCode, Json<HealthResponse>) {
    let mount_ok = state.storage.is_mount_ready().await;
    if mount_ok {
        state.maybe_trigger_post_mount_reindex();
    }
    let stats = state.index.stats_fast();
    let reindexing = state.reindexing.load(Ordering::SeqCst);
    let status = if mount_ok {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (
        status,
        Json(HealthResponse {
            status: if mount_ok {
                "ok".into()
            } else {
                "mount_unavailable".into()
            },
            mount_ok,
            reindexing,
            indexed_files: stats.total_files,
        }),
    )
}

pub async fn get_status(
    State(state): State<Arc<AppState>>,
) -> Result<Json<StatusResponse>, AppError> {
    let mount_ok = state.storage.is_mount_ready().await;
    if mount_ok {
        state.maybe_trigger_post_mount_reindex();
    }
    let stats = state.index.stats_fast();
    let reindexing = state.reindexing.load(Ordering::SeqCst);
    let info = state
        .reindex_info
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    Ok(Json(StatusResponse {
        mount_ok,
        reindexing,
        indexed_files: stats.total_files,
        total_bytes: stats.total_bytes,
        last_reindex_count: info.last_indexed,
        last_reindex_at: info.last_finished_at,
        last_reindex_error: info.last_error,
    }))
}

async fn finalize_upload(
    state: Arc<AppState>,
    headers: &HeaderMap,
    staged: StagedFile,
    raw_name: String,
    upload_permit: OwnedSemaphorePermit,
) -> Result<(StatusCode, Json<FileResponse>), AppError> {
    let base_url = state.resolve_base_url(headers);

    // Run storage commit + metadata write + SQLite upsert inside a detached task so a client
    // or reverse-proxy timeout mid-commit NEVER leaves an orphan `.blob` without `.meta.json`
    // or SQLite row.
    let commit_state = Arc::clone(&state);
    let commit_guard = CommitCounterGuard::new(Arc::clone(&commit_state.active_commits));
    let commit_task = tokio::spawn(async move {
        let _commit_guard = commit_guard;
        let _upload_permit = upload_permit;
        let hash = staged.hash.clone();
        let res: Result<_, AppError> = async {
            let mut hash_guard = commit_state.storage.lock_hash(&staged.hash).await?;
            let outcome = commit_state
                .storage
                .commit_staged_locked(staged, &raw_name, &mut hash_guard)
                .await?;
            commit_state
                .record_reindex_mutation(outcome.meta.hash.clone(), Some(outcome.meta.clone()))
                .await;
            commit_state.index_upsert(outcome.meta.clone()).await?;
            drop(hash_guard);
            Ok(outcome)
        }
        .await;
        if let Err(ref err) = res {
            tracing::warn!(hash = %hash, error = %err, "upload commit task failed");
        }
        res
    });

    let outcome = commit_task
        .await
        .map_err(|e| AppError::Internal(format!("commit task panicked: {e}")))??;
    state.maybe_trigger_post_mount_reindex();

    let status = if outcome.deduplicated {
        StatusCode::OK
    } else {
        StatusCode::CREATED
    };
    Ok((
        status,
        Json(FileResponse::from_meta(
            outcome.meta,
            &base_url,
            Some(outcome.deduplicated),
        )),
    ))
}

fn take_multipart_limit_error(limit_err: &StdMutex<Option<AppError>>) -> Option<AppError> {
    limit_err.lock().unwrap_or_else(|e| e.into_inner()).take()
}

pub async fn upload_multipart(
    State(state): State<Arc<AppState>>,
    req: Request,
) -> Result<(StatusCode, Json<FileResponse>), AppError> {
    let (parts, body) = req.into_parts();
    let headers = parts.headers.clone();

    state.storage.ensure_mount_ready().await?;
    check_declared_content_length(&state, &headers, MULTIPART_OVERHEAD_MARGIN)?;
    let upload_permit = state.acquire_upload_permit().await?;

    let in_file_field = Arc::new(AtomicBool::new(false));
    let limit_err: Arc<StdMutex<Option<AppError>>> = Arc::new(StdMutex::new(None));
    let guarded = GuardedMultipartStream {
        inner: Box::pin(body.into_data_stream()),
        pending: None,
        yield_after_control_slice: false,
        in_file_field: Arc::clone(&in_file_field),
        control_bytes: 0,
        total_bytes: 0,
        max_upload_limit: state.max_upload_bytes,
        staging_quota_limit: state.storage.staging_quota_bytes(),
        limit_err: Arc::clone(&limit_err),
    };

    // Preserve original request parts (including Method, Content-Type, and DefaultBodyLimit::disable()).
    let mp_req = Request::from_parts(parts, Body::from_stream(guarded));
    let mut multipart = Multipart::from_request(mp_req, &state)
        .await
        .map_err(|e| AppError::BadRequest(format!("invalid multipart request: {e}")))?;

    let mut non_file_bytes: usize = 0;
    let mut non_file_fields: usize = 0;
    let mut progress = UploadProgressTracker::new();

    loop {
        in_file_field.store(false, Ordering::Release);
        let wait_limit = progress.remaining_window();
        if wait_limit.is_zero() {
            return Err(AppError::BadRequest("upload transfer rate too slow".into()));
        }
        let next_field = tokio::time::timeout(wait_limit, multipart.next_field())
            .await
            .map_err(|_| AppError::BadRequest("upload timed out waiting for multipart field".into()))?
            .map_err(|e| {
                take_multipart_limit_error(&limit_err)
                    .unwrap_or_else(|| AppError::BadRequest(format!("invalid multipart form: {e}")))
            })?;

        let Some(mut field) = next_field else {
            break;
        };

        if field.name() != Some("file") {
            non_file_fields += 1;
            if non_file_fields > MAX_NON_FILE_MULTIPART_FIELDS {
                return Err(AppError::BadRequest(
                    "too many non-file multipart fields".into(),
                ));
            }
            while let Some(chunk) = {
                let wait_limit = progress.remaining_window();
                if wait_limit.is_zero() {
                    return Err(AppError::BadRequest("upload transfer rate too slow".into()));
                }
                tokio::time::timeout(wait_limit, field.chunk())
                    .await
                    .map_err(|_| {
                        AppError::BadRequest("upload timed out reading multipart field".into())
                    })?
                    .map_err(|e| {
                        take_multipart_limit_error(&limit_err).unwrap_or_else(|| {
                            AppError::BadRequest(format!("read multipart chunk failed: {e}"))
                        })
                    })?
            } {
                non_file_bytes = non_file_bytes.saturating_add(chunk.len());
                if non_file_bytes > MAX_NON_FILE_MULTIPART_BYTES {
                    return Err(AppError::BadRequest(
                        "non-file multipart fields exceed maximum allowed size".into(),
                    ));
                }
                progress.record_bytes(chunk.len())?;
            }
            continue;
        }

        let raw_name = field
            .file_name()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or("unnamed.bin")
            .to_string();

        in_file_field.store(true, Ordering::Release);
        let mut writer = state.storage.begin_staging(state.max_upload_bytes).await?;
        loop {
            let wait_limit = progress.remaining_window();
            if wait_limit.is_zero() {
                return Err(AppError::BadRequest("upload transfer rate too slow".into()));
            }
            let chunk = tokio::time::timeout(wait_limit, field.chunk())
                .await
                .map_err(|_| AppError::BadRequest("upload timed out waiting for data".into()))?
                .map_err(|e| {
                    take_multipart_limit_error(&limit_err).unwrap_or_else(|| {
                        AppError::BadRequest(format!("read multipart chunk failed: {e}"))
                    })
                })?;
            let Some(chunk) = chunk else {
                break;
            };
            progress.record_bytes(chunk.len())?;
            writer.write_chunk(&chunk).await?;
        }
        let staged = writer.finish().await?;
        drop(field);
        // Best-effort bounded drain of the closing multipart boundary so Hyper can reuse
        // HTTP/1.1 keep-alive connections without being exposed to trailing-field DoS.
        in_file_field.store(false, Ordering::Release);
        let _ = tokio::time::timeout(Duration::from_secs(2), async {
            while let Ok(Some(mut extra)) = multipart.next_field().await {
                non_file_fields += 1;
                if non_file_fields > MAX_NON_FILE_MULTIPART_FIELDS {
                    break;
                }
                while let Ok(Some(chunk)) = extra.chunk().await {
                    non_file_bytes = non_file_bytes.saturating_add(chunk.len());
                    if non_file_bytes > MAX_NON_FILE_MULTIPART_BYTES {
                        return;
                    }
                }
            }
        })
        .await;
        return finalize_upload(state, &headers, staged, raw_name, upload_permit).await;
    }

    Err(AppError::BadRequest(
        "multipart form must include a `file` field".into(),
    ))
}

pub async fn upload_raw(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Body,
) -> Result<(StatusCode, Json<FileResponse>), AppError> {
    state.storage.ensure_mount_ready().await?;
    check_declared_content_length(&state, &headers, 0)?;

    let upload_permit = state.acquire_upload_permit().await?;

    let raw_name = headers
        .get("x-filename")
        .map(|v| percent_decode(v.as_bytes()).decode_utf8_lossy().into_owned())
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "unnamed.bin".to_string());

    let mut writer = state.storage.begin_staging(state.max_upload_bytes).await?;
    let mut stream = body.into_data_stream();
    let mut progress = UploadProgressTracker::new();
    loop {
        let wait_limit = progress.remaining_window();
        if wait_limit.is_zero() {
            return Err(AppError::BadRequest("upload transfer rate too slow".into()));
        }
        let next = tokio::time::timeout(wait_limit, stream.next())
            .await
            .map_err(|_| AppError::BadRequest("upload timed out waiting for data".into()))?;
        let Some(chunk) = next else {
            break;
        };
        let data = chunk.map_err(|e| AppError::BadRequest(format!("body stream error: {e}")))?;
        progress.record_bytes(data.len())?;
        writer.write_chunk(&data).await?;
    }

    let staged = writer.finish().await?;
    finalize_upload(state, &headers, staged, raw_name, upload_permit).await
}

pub async fn list_files(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(query): Query<ListQuery>,
) -> Result<Json<ListResponse>, AppError> {
    let limit = query.limit.unwrap_or(50).clamp(1, 200);
    let offset = query.offset.unwrap_or(0);
    let (metas, total) = state.index_list(query.q, limit, offset).await?;
    let base_url = state.resolve_base_url(&headers);
    let items = metas
        .into_iter()
        .map(|m| FileResponse::from_meta(m, &base_url, None))
        .collect();
    Ok(Json(ListResponse {
        items,
        total,
        limit,
        offset,
    }))
}

pub async fn get_file_meta(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(hash): Path<String>,
    Query(query): Query<MetaQuery>,
) -> Result<Json<FileResponse>, AppError> {
    validate_hash(&hash)?;
    let verify = matches!(query.verify.as_deref(), Some("1" | "true" | "yes"));
    if verify {
        let _verify_permit = state.acquire_mutation_permit().await?;
        let indexed = state.index_get(hash.clone()).await?;
        let Some(disk_meta) = state.storage.read_meta_for_verify(&hash).await? else {
            state.storage.ensure_mount_ready().await?;
            return Err(AppError::NotFound(hash));
        };
        let actual_len = state.storage.blob_len(&hash).await?;
        if actual_len != disk_meta.size {
            return Err(AppError::NotFound(hash));
        }

        let meta = if indexed.as_ref() == Some(&disk_meta) {
            disk_meta
        } else {
            // Re-verify inside `hash_guard` before upserting SQLite so concurrent deletes or
            // re-uploads can never cause stale metadata or resurrection in SQLite.
            let hash_guard = state.storage.lock_hash(&hash).await?;
            let Some(fresh_meta) = state.storage.read_meta_for_verify(&hash).await? else {
                state.storage.ensure_mount_ready().await?;
                return Err(AppError::NotFound(hash));
            };
            let fresh_len = state.storage.blob_len(&hash).await?;
            if fresh_len != fresh_meta.size {
                return Err(AppError::NotFound(hash));
            }
            if state.index_get(hash.clone()).await?.as_ref() != Some(&fresh_meta) {
                state
                    .record_reindex_mutation(fresh_meta.hash.clone(), Some(fresh_meta.clone()))
                    .await;
                state.index_upsert(fresh_meta.clone()).await?;
            }
            drop(hash_guard);
            fresh_meta
        };

        let base_url = state.resolve_base_url(&headers);
        return Ok(Json(FileResponse::from_meta(meta, &base_url, None)));
    }

    let meta = match state.index_get(hash.clone()).await? {
        Some(m) => m,
        None => match state.storage.read_meta_public(&hash).await {
            Ok(m) => m,
            Err(AppError::NotFound(missing)) => {
                state.storage.ensure_mount_ready().await?;
                return Err(AppError::NotFound(missing));
            }
            Err(err) => return Err(err),
        },
    };

    let base_url = state.resolve_base_url(&headers);
    Ok(Json(FileResponse::from_meta(meta, &base_url, None)))
}

pub async fn delete_file(
    State(state): State<Arc<AppState>>,
    Path(hash): Path<String>,
) -> Result<Json<DeleteResponse>, AppError> {
    validate_hash(&hash)?;
    let mutation_permit = state.acquire_mutation_permit().await?;

    let hash_for_task = hash.clone();
    let commit_guard = CommitCounterGuard::new(Arc::clone(&state.active_commits));
    // Detach delete + index removal so client disconnect mid-delete never leaves storage
    // and SQLite out of sync.
    let delete_task = tokio::spawn(async move {
        let _commit_guard = commit_guard;
        let _mutation_permit = mutation_permit;
        let res: Result<(bool, bool), AppError> = async {
            let mut hash_guard = state.storage.lock_hash(&hash_for_task).await?;
            let removed_storage = state
                .storage
                .delete_locked(&hash_for_task, &mut hash_guard)
                .await?;
            state
                .record_reindex_mutation(hash_for_task.clone(), None)
                .await;
            let removed_index = state.index_delete(hash_for_task.clone()).await?;
            drop(hash_guard);
            Ok((removed_storage, removed_index))
        }
        .await;
        if let Err(ref err) = res {
            tracing::warn!(hash = %hash_for_task, error = %err, "delete task failed");
        }
        res
    });

    let (removed_storage, removed_index) = delete_task
        .await
        .map_err(|e| AppError::Internal(format!("delete task panicked: {e}")))??;

    if !removed_storage && !removed_index {
        return Err(AppError::NotFound(hash));
    }
    Ok(Json(DeleteResponse {
        deleted: true,
        hash,
    }))
}

pub async fn trigger_reindex(
    State(state): State<Arc<AppState>>,
) -> Result<(StatusCode, Json<ReindexResponse>), AppError> {
    state.storage.ensure_mount_ready().await?;
    if state.spawn_reindex() {
        Ok((
            StatusCode::ACCEPTED,
            Json(ReindexResponse {
                started: true,
                reason: None,
            }),
        ))
    } else {
        Ok((
            StatusCode::OK,
            Json(ReindexResponse {
                started: false,
                reason: Some("already_running".into()),
            }),
        ))
    }
}
