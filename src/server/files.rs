use crate::error::AppError;
use crate::server::{extract_client_ip_info, AppState, DownloadPermit};
use crate::storage::{sanitize_filename, validate_hash};
use axum::body::Body;
use axum::extract::{ConnectInfo, Path, Query, State};
use axum::http::header::{
    ACCEPT_RANGES, CACHE_CONTROL, CONTENT_DISPOSITION, CONTENT_LENGTH, CONTENT_RANGE,
    CONTENT_SECURITY_POLICY, CONTENT_TYPE, ETAG, IF_NONE_MATCH, RANGE, REFERRER_POLICY,
    X_CONTENT_TYPE_OPTIONS,
};
use axum::http::{Extensions, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use futures_util::Stream;
use percent_encoding::{utf8_percent_encode, AsciiSet, NON_ALPHANUMERIC};
use serde::Deserialize;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

/// RFC 3986 unreserved characters (`ALPHA / DIGIT / "-" / "." / "_" / "~"`).
const URL_FILENAME_SET: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

const IMMUTABLE_CACHE_CONTROL: &str = "public, max-age=31536000, immutable";
const FALLBACK_CACHE_CONTROL: &str = "no-store";
const STREAM_BUFFER_CAPACITY: usize = 256 * 1024;

struct PermitStream<S> {
    inner: Pin<Box<S>>,
    _permit: DownloadPermit,
}

impl<S: Stream> Stream for PermitStream<S> {
    type Item = S::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }
}

#[derive(Debug, Deserialize, Default)]
pub struct FileQuery {
    pub download: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ByteRangeOutcome {
    Full,
    Partial { start: u64, end: u64 },
}

pub fn parse_byte_range(header: &str, total: u64) -> Result<ByteRangeOutcome, AppError> {
    let header = header.trim();
    let Some(spec) = header.strip_prefix("bytes=") else {
        return Ok(ByteRangeOutcome::Full);
    };
    // Multi-range falls back to 200 full response.
    if spec.contains(',') {
        return Ok(ByteRangeOutcome::Full);
    }
    if total == 0 {
        return Err(AppError::RangeNotSatisfiable { total: 0 });
    }
    let Some((start_s, end_s)) = spec.split_once('-') else {
        return Err(AppError::RangeNotSatisfiable { total });
    };
    let start_s = start_s.trim();
    let end_s = end_s.trim();

    let (start, end) = if start_s.is_empty() {
        // Suffix range: bytes=-N
        let suffix: u64 = end_s
            .parse()
            .map_err(|_| AppError::RangeNotSatisfiable { total })?;
        if suffix == 0 {
            return Err(AppError::RangeNotSatisfiable { total });
        }
        let start = total.saturating_sub(suffix);
        (start, total - 1)
    } else {
        let start: u64 = start_s
            .parse()
            .map_err(|_| AppError::RangeNotSatisfiable { total })?;
        if start >= total {
            return Err(AppError::RangeNotSatisfiable { total });
        }
        let end = if end_s.is_empty() {
            total - 1
        } else {
            let parsed: u64 = end_s
                .parse()
                .map_err(|_| AppError::RangeNotSatisfiable { total })?;
            parsed.min(total - 1)
        };
        if end < start {
            return Err(AppError::RangeNotSatisfiable { total });
        }
        (start, end)
    };

    Ok(ByteRangeOutcome::Partial { start, end })
}

pub fn etag_matches(if_none_match: &str, hash: &str) -> bool {
    let target = format!("\"{hash}\"");
    if_none_match.split(',').any(|raw| {
        let token = raw.trim();
        let token = token.strip_prefix("W/").unwrap_or(token).trim();
        token == "*" || token == target
    })
}

pub fn encode_url_filename(filename: &str) -> String {
    utf8_percent_encode(filename, URL_FILENAME_SET).to_string()
}

/// Returns whether `mime` is a safe browser-renderable media type (raster images and audio/video)
/// that may default to `Content-Disposition: inline`.
///
/// All other types — including PDF, plain text (`.txt`, `.md`, `.log`), shell/code scripts
/// (`.sh`, `.js`, `.py`), JSON/XML/HTML/SVG, documents, and binaries — default to
/// `Content-Disposition: attachment` so opening their direct link triggers a download.
pub fn is_inline_media_mime(mime: &str) -> bool {
    let lower = mime.trim().to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "image/png"
            | "image/jpeg"
            | "image/jpg"
            | "image/gif"
            | "image/webp"
            | "image/avif"
            | "image/bmp"
            | "image/apng"
            | "image/x-icon"
            | "image/vnd.microsoft.icon"
    ) || lower.starts_with("video/")
        || lower.starts_with("audio/")
}

pub fn content_disposition_header(filename: &str, force_download: bool) -> String {
    let disp = if force_download {
        "attachment"
    } else {
        "inline"
    };
    let ascii: String = filename
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_') {
                c
            } else {
                '_'
            }
        })
        .collect();
    let ascii = if ascii.is_empty() {
        "file".to_string()
    } else {
        ascii
    };
    let encoded = encode_url_filename(filename);
    format!("{disp}; filename=\"{ascii}\"; filename*=UTF-8''{encoded}")
}

pub async fn get_file_short(
    State(state): State<Arc<AppState>>,
    Path(hash): Path<String>,
    Query(query): Query<FileQuery>,
    headers: HeaderMap,
    extensions: Extensions,
) -> Result<Response, AppError> {
    serve_file(state, hash, None, query, headers, extensions, false).await
}

pub async fn get_file_named(
    State(state): State<Arc<AppState>>,
    Path((hash, name)): Path<(String, String)>,
    Query(query): Query<FileQuery>,
    headers: HeaderMap,
    extensions: Extensions,
) -> Result<Response, AppError> {
    serve_file(state, hash, Some(name), query, headers, extensions, false).await
}

pub async fn head_file_short(
    State(state): State<Arc<AppState>>,
    Path(hash): Path<String>,
    Query(query): Query<FileQuery>,
    headers: HeaderMap,
    extensions: Extensions,
) -> Result<Response, AppError> {
    serve_file(state, hash, None, query, headers, extensions, true).await
}

pub async fn head_file_named(
    State(state): State<Arc<AppState>>,
    Path((hash, name)): Path<(String, String)>,
    Query(query): Query<FileQuery>,
    headers: HeaderMap,
    extensions: Extensions,
) -> Result<Response, AppError> {
    serve_file(state, hash, Some(name), query, headers, extensions, true).await
}

async fn serve_file(
    state: Arc<AppState>,
    hash: String,
    url_filename: Option<String>,
    query: FileQuery,
    headers: HeaderMap,
    extensions: Extensions,
    head_only: bool,
) -> Result<Response, AppError> {
    validate_hash(&hash)?;
    let peer_ip = extensions.get::<ConnectInfo<SocketAddr>>().map(|ci| ci.0.ip());
    let client = extract_client_ip_info(state.trust_proxy_headers, peer_ip, &headers);
    // Bound all public FUSE operations (including HEAD and If-None-Match stat probes)
    // globally and per-IP so unauthenticated floods/trickle attacks cannot starve downloads.
    let download_permit = state.acquire_download_permit(client).await?;

    let etag_header = HeaderValue::from_str(&format!("\"{hash}\""))
        .map_err(|e| AppError::Internal(e.to_string()))?;

    // Fast path for conditional 304 Not Modified: stat-only on public read pool.
    if let Some(inm) = headers.get(IF_NONE_MATCH).and_then(|v| v.to_str().ok()) {
        if etag_matches(inm, &hash) {
            let _ = state.storage.blob_len_public(&hash).await?;
            let mut resp = StatusCode::NOT_MODIFIED.into_response();
            resp.headers_mut().insert(ETAG, etag_header);
            resp.headers_mut().insert(
                CACHE_CONTROL,
                HeaderValue::from_static(IMMUTABLE_CACHE_CONTROL),
            );
            resp.headers_mut()
                .insert(REFERRER_POLICY, HeaderValue::from_static("no-referrer"));
            return Ok(resp);
        }
    }

    // Validate Range immediately alongside blob stat/open on the isolated read pool:
    // - HEAD uses stat-only and rejects invalid Range before querying SQLite.
    // - GET opens, validates Range, pre-seeks on Partial, and closes inline on 416 or 0-byte full
    //   responses so invalid Range bursts never touch SQLite or spill onto `FuseCloser`.
    let range_header = headers
        .get(RANGE)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let (file_opt, total_len, range_outcome) = if head_only {
        let len = state.storage.blob_len_public(&hash).await?;
        let outcome = match range_header.as_deref() {
            Some(r) => parse_byte_range(r, len)?,
            None => ByteRangeOutcome::Full,
        };
        (None, len, outcome)
    } else {
        state
            .storage
            .open_blob_for_range(&hash, range_header)
            .await?
    };

    // Metadata fallback chain: SQLite -> netdisk .meta.json (on public read pool) -> fallback defaults.
    // Propagate transient FUSE/mount/throttle errors instead of serving wrong MIME/filename with
    // `immutable` 1-year caching.
    let (meta, cacheable_immutable) = match state.index_get(hash.clone()).await {
        Ok(Some(m)) => (Some(m), true),
        Ok(None) => match state.storage.read_meta_public(&hash).await {
            Ok(m) => (Some(m), true),
            Err(AppError::NotFound(_)) => (None, false),
            Err(err @ (AppError::MountUnavailable(_)
                | AppError::StorageTimeout(_)
                | AppError::TooManyRequests(_))) => return Err(err),
            Err(err) => {
                tracing::warn!(hash = %hash, error = %err, "serving blob with fallback metadata (non-cacheable)");
                (None, false)
            }
        },
        Err(index_err) => {
            tracing::warn!(hash = %hash, error = %index_err, "SQLite index lookup failed; falling back to storage metadata");
            match state.storage.read_meta_public(&hash).await {
                Ok(m) => (Some(m), true),
                Err(AppError::NotFound(_)) => (None, false),
                Err(err @ (AppError::MountUnavailable(_)
                    | AppError::StorageTimeout(_)
                    | AppError::TooManyRequests(_))) => return Err(err),
                Err(err) => {
                    tracing::warn!(hash = %hash, error = %err, "storage metadata fallback also failed; serving non-cacheable fallback");
                    (None, false)
                }
            }
        }
    };

    let (filename, mime) = match meta {
        Some(m) => (m.filename, m.mime),
        None => {
            let name = match url_filename {
                Some(raw) => sanitize_filename(&raw, &hash),
                None => hash.clone(),
            };
            (name, "application/octet-stream".to_string())
        }
    };
    let content_type = HeaderValue::from_str(&mime)
        .unwrap_or_else(|_| HeaderValue::from_static("application/octet-stream"));
    let csp = "sandbox";
    let cache_control = if cacheable_immutable {
        IMMUTABLE_CACHE_CONTROL
    } else {
        FALLBACK_CACHE_CONTROL
    };

    let force_download = !is_inline_media_mime(&mime)
        || matches!(query.download.as_deref(), Some("1" | "true" | "yes"));
    let disposition = content_disposition_header(&filename, force_download);

    let mut builder = Response::builder()
        .header(CONTENT_TYPE, content_type)
        .header(CONTENT_DISPOSITION, disposition)
        .header(ETAG, etag_header)
        .header(CACHE_CONTROL, cache_control)
        .header(ACCEPT_RANGES, "bytes")
        .header(X_CONTENT_TYPE_OPTIONS, "nosniff")
        .header(REFERRER_POLICY, "no-referrer")
        .header(CONTENT_SECURITY_POLICY, csp);

    let response = match range_outcome {
        ByteRangeOutcome::Full => {
            builder = builder
                .status(StatusCode::OK)
                .header(CONTENT_LENGTH, total_len);
            match file_opt {
                Some(reader) => {
                    // Bound read buffer to `total_len` (avoiding 256 KiB over-allocation on
                    // small files) and close the FUSE handle inline on the final chunk.
                    let stream = PermitStream {
                        inner: Box::pin(reader.into_stream(Some(total_len), STREAM_BUFFER_CAPACITY)),
                        _permit: download_permit,
                    };
                    builder.body(Body::from_stream(stream))
                }
                None => builder.body(Body::empty()),
            }
        }
        ByteRangeOutcome::Partial { start, end } => {
            let slice_len = end - start + 1;
            builder = builder
                .status(StatusCode::PARTIAL_CONTENT)
                .header(CONTENT_LENGTH, slice_len)
                .header(CONTENT_RANGE, format!("bytes {start}-{end}/{total_len}"));
            match file_opt {
                Some(reader) => {
                    let stream = PermitStream {
                        inner: Box::pin(
                            reader.into_stream(Some(slice_len), STREAM_BUFFER_CAPACITY),
                        ),
                        _permit: download_permit,
                    };
                    builder.body(Body::from_stream(stream))
                }
                None => builder.body(Body::empty()),
            }
        }
    }
    .map_err(|e| AppError::Internal(e.to_string()))?;

    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_standard_ranges_and_rejects_invalid() {
        assert_eq!(
            parse_byte_range("bytes=0-9", 100).unwrap(),
            ByteRangeOutcome::Partial { start: 0, end: 9 }
        );
        assert_eq!(
            parse_byte_range("bytes=50-", 100).unwrap(),
            ByteRangeOutcome::Partial { start: 50, end: 99 }
        );
        assert_eq!(
            parse_byte_range("bytes=-10", 100).unwrap(),
            ByteRangeOutcome::Partial { start: 90, end: 99 }
        );
        assert_eq!(
            parse_byte_range("bytes=-500", 100).unwrap(),
            ByteRangeOutcome::Partial { start: 0, end: 99 }
        );
        assert_eq!(
            parse_byte_range("bytes=0-999", 100).unwrap(),
            ByteRangeOutcome::Partial { start: 0, end: 99 }
        );
        assert_eq!(
            parse_byte_range("bytes=0-1, 5-6", 100).unwrap(),
            ByteRangeOutcome::Full
        );
        assert_eq!(
            parse_byte_range("items=0-5", 100).unwrap(),
            ByteRangeOutcome::Full
        );
        assert!(matches!(
            parse_byte_range("bytes=100-110", 100),
            Err(AppError::RangeNotSatisfiable { total: 100 })
        ));
        assert!(matches!(
            parse_byte_range("bytes=20-10", 100),
            Err(AppError::RangeNotSatisfiable { total: 100 })
        ));
        assert!(matches!(
            parse_byte_range("bytes=-0", 100),
            Err(AppError::RangeNotSatisfiable { total: 100 })
        ));
        assert!(matches!(
            parse_byte_range("bytes=0-0", 0),
            Err(AppError::RangeNotSatisfiable { total: 0 })
        ));
        assert!(matches!(
            parse_byte_range("bytes=-1", 0),
            Err(AppError::RangeNotSatisfiable { total: 0 })
        ));
    }

    #[test]
    fn matches_strong_weak_and_wildcard_etags() {
        let h = "abcd";
        assert!(etag_matches("\"abcd\"", h));
        assert!(etag_matches("W/\"abcd\"", h));
        assert!(etag_matches("\"other\", \"abcd\"", h));
        assert!(etag_matches("\"other\", W/\"abcd\"", h));
        assert!(etag_matches("*", h));
        assert!(!etag_matches("\"other\"", h));
        assert!(!etag_matches("abcd", h));
    }

    #[test]
    fn only_safe_media_mimes_default_to_inline() {
        for inline_mime in [
            "image/png",
            "image/jpeg",
            "image/gif",
            "image/webp",
            "image/avif",
            "image/bmp",
            "image/x-icon",
            "video/mp4",
            "video/webm",
            "audio/mpeg",
            "audio/ogg",
        ] {
            assert!(
                is_inline_media_mime(inline_mime),
                "expected {inline_mime} to allow inline"
            );
        }

        for download_mime in [
            "application/pdf",
            "text/plain",
            "text/x-sh",
            "application/x-sh",
            "text/html",
            "image/svg+xml",
            "application/json",
            "application/xml",
            "text/xml",
            "text/markdown",
            "text/javascript",
            "application/javascript",
            "text/css",
            "application/octet-stream",
        ] {
            assert!(
                !is_inline_media_mime(download_mime),
                "expected {download_mime} to force attachment download"
            );
        }
    }

    #[test]
    fn builds_utf8_content_disposition() {
        let inline = content_disposition_header("架构图.png", false);
        assert!(inline.starts_with("inline; filename=\"___.png\"; "));
        assert!(inline.contains("filename*=UTF-8''%E6%9E%B6%E6%9E%84%E5%9B%BE.png"));

        let att = content_disposition_header("a.pdf", true);
        assert_eq!(
            att,
            "attachment; filename=\"a.pdf\"; filename*=UTF-8''a.pdf"
        );

        let empty = content_disposition_header("", false);
        assert_eq!(empty, "inline; filename=\"file\"; filename*=UTF-8''");
    }

    #[test]
    fn encodes_url_filename_preserving_extensions() {
        assert_eq!(encode_url_filename("architecture.png"), "architecture.png");
        assert_eq!(
            encode_url_filename("my-report_v2~final.tar.gz"),
            "my-report_v2~final.tar.gz"
        );
        assert_eq!(
            encode_url_filename("架构图 2026.png"),
            "%E6%9E%B6%E6%9E%84%E5%9B%BE%202026.png"
        );
        assert_eq!(
            encode_url_filename("a/b?c#d%e.txt"),
            "a%2Fb%3Fc%23d%25e.txt"
        );
    }
}
