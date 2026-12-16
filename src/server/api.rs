use crate::error::AppError;
use crate::server::files::encode_url_filename;
use crate::server::AppState;
use crate::storage::{validate_hash, FileMeta, StagedFile};
use axum::body::Body;
use axum::extract::{Multipart, Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use futures_util::StreamExt;
use percent_encoding::percent_decode_str;
use serde::{Deserialize, Serialize};
use std::sync::atomic::Ordering;
use std::sync::Arc;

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

pub async fn healthz(
    State(state): State<Arc<AppState>>,
) -> (StatusCode, Json<HealthResponse>) {
    let mount_ok = state.storage.is_mount_ready().await;
    let indexed_files = state
        .index_stats()
        .await
        .map(|s| s.total_files)
        .unwrap_or(0);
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
            indexed_files,
        }),
    )
}

pub async fn get_status(
    State(state): State<Arc<AppState>>,
) -> Result<Json<StatusResponse>, AppError> {
    let mount_ok = state.storage.is_mount_ready().await;
    let stats = state.index_stats().await?;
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
    state: &AppState,
    headers: &HeaderMap,
    staged: StagedFile,
    raw_name: &str,
) -> Result<(StatusCode, Json<FileResponse>), AppError> {
    let outcome = state.storage.commit_staged(staged, raw_name).await?;
    state.record_reindex_mutation(outcome.meta.hash.clone(), Some(outcome.meta.clone()));
    state.index_upsert(outcome.meta.clone()).await?;

    let base_url = state.resolve_base_url(headers);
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

pub async fn upload_multipart(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    mut multipart: Multipart,
) -> Result<(StatusCode, Json<FileResponse>), AppError> {
    state.storage.ensure_mount_ready().await?;

    while let Some(mut field) = multipart
        .next_field()
        .await
        .map_err(|e| AppError::BadRequest(format!("invalid multipart form: {e}")))?
    {
        if field.name() != Some("file") {
            continue;
        }
        let raw_name = field
            .file_name()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or("unnamed.bin")
            .to_string();

        let mut writer = state.storage.begin_staging(state.max_upload_bytes).await?;
        while let Some(chunk) = field
            .chunk()
            .await
            .map_err(|e| AppError::BadRequest(format!("read multipart chunk failed: {e}")))?
        {
            writer.write_chunk(&chunk).await?;
        }
        let staged = writer.finish().await?;
        return finalize_upload(&state, &headers, staged, &raw_name).await;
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

    let raw_name = headers
        .get("x-filename")
        .and_then(|v| v.to_str().ok())
        .map(|s| percent_decode_str(s).decode_utf8_lossy().into_owned())
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "unnamed.bin".to_string());

    let mut writer = state.storage.begin_staging(state.max_upload_bytes).await?;
    let mut stream = body.into_data_stream();
    while let Some(chunk) = stream.next().await {
        let data = chunk.map_err(|e| AppError::BadRequest(format!("body stream error: {e}")))?;
        writer.write_chunk(&data).await?;
    }

    let staged = writer.finish().await?;
    finalize_upload(&state, &headers, staged, &raw_name).await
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
) -> Result<Json<FileResponse>, AppError> {
    validate_hash(&hash)?;
    let meta = match state.index_get(hash.clone()).await? {
        Some(m) => m,
        None => match state.storage.read_meta(&hash).await {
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
    let removed_storage = state.storage.delete(&hash).await?;
    state.record_reindex_mutation(hash.clone(), None);
    let removed_index = state.index_delete(hash.clone()).await?;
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
