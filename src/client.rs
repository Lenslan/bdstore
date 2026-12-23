use crate::config::ResolvedClientConfig;
use crate::error::AppError;
use crate::server::api::{DeleteResponse, FileResponse, ListResponse, ReindexResponse};
use crate::server::files::encode_url_filename;
use crate::storage::{
    is_valid_hash, sanitize_filename, truncate_filename_preserving_ext, truncate_utf8_bytes,
    TempFileGuard,
};
use bytes::Bytes;
use futures_util::StreamExt;
use indicatif::{ProgressBar, ProgressDrawTarget, ProgressStyle};
use percent_encoding::percent_decode_str;
use reqwest::header::{CONTENT_DISPOSITION, CONTENT_LENGTH};
use reqwest::StatusCode;
use sha2::{Digest, Sha256};
use std::io::{Read as _, Seek as _, SeekFrom};
use std::net::IpAddr;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::fs::{File, OpenOptions};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufWriter};
use uuid::Uuid;

const STREAM_CHUNK_SIZE: usize = 64 * 1024;
const HASH_BUFFER_SIZE: usize = 512 * 1024;
const MAX_ERROR_BODY_BYTES: usize = 4096;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
const METADATA_REQUEST_TIMEOUT: Duration = Duration::from_secs(60);
const DOWNLOAD_IDLE_TIMEOUT: Duration = Duration::from_secs(60);
const UPLOAD_STALL_TIMEOUT: Duration = Duration::from_secs(120);
const UPLOAD_COMMIT_TIMEOUT_MIN: Duration = Duration::from_secs(180);
const UPLOAD_COMMIT_TIMEOUT_MAX: Duration = Duration::from_secs(7200);
const ERROR_BODY_TIMEOUT: Duration = Duration::from_secs(15);
const TCP_KEEPALIVE: Duration = Duration::from_secs(30);
const HASH_PROGRESS_THRESHOLD_BYTES: u64 = 16 * 1024 * 1024;
const MAX_LOCAL_FILENAME_BYTES: usize = 180;
const MAX_TEMP_STEM_BYTES: usize = 64;

fn compute_upload_commit_timeout(len: u64) -> Duration {
    // Allow ~2s per MiB (down to ~512 KiB/s CloudDrive2 flush), bounded to [180s, 7200s]
    // so small files don't hang on half-open connections while slow netdisk links can commit.
    let extra_secs = (len / (1024 * 1024)).saturating_mul(2);
    UPLOAD_COMMIT_TIMEOUT_MIN
        .saturating_add(Duration::from_secs(extra_secs))
        .min(UPLOAD_COMMIT_TIMEOUT_MAX)
}

async fn rename_local_with_windows_retry(from: &Path, to: &Path) -> std::io::Result<()> {
    #[cfg(windows)]
    {
        let mut last_err = None;
        for delay_ms in [0u64, 15, 60, 200] {
            if delay_ms > 0 {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            }
            match tokio::fs::rename(from, to).await {
                Ok(()) => return Ok(()),
                Err(e)
                    if e.kind() == std::io::ErrorKind::PermissionDenied
                        || matches!(e.raw_os_error(), Some(5 | 32 | 33)) =>
                {
                    last_err = Some(e);
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
        Err(last_err.unwrap_or_else(|| std::io::Error::other("rename failed")))
    }
    #[cfg(not(windows))]
    {
        tokio::fs::rename(from, to).await
    }
}

fn fallback_filename(hash: &str) -> String {
    let short: String = hash.chars().take(12).collect();
    format!("{short}.bin")
}

fn is_windows_reserved_name(stem: &str) -> bool {
    let upper = stem.trim_end().to_ascii_uppercase();
    matches!(
        upper.as_str(),
        "CON"
            | "PRN"
            | "AUX"
            | "NUL"
            | "COM1"
            | "COM2"
            | "COM3"
            | "COM4"
            | "COM5"
            | "COM6"
            | "COM7"
            | "COM8"
            | "COM9"
            | "LPT1"
            | "LPT2"
            | "LPT3"
            | "LPT4"
            | "LPT5"
            | "LPT6"
            | "LPT7"
            | "LPT8"
            | "LPT9"
    )
}

/// Sanitize a server-supplied filename so it is safe as a single local filename on Windows and Unix.
pub fn sanitize_local_filename(raw: &str, hash: &str) -> String {
    let base = sanitize_filename(raw, hash);
    let replaced: String = base
        .chars()
        .map(|c| match c {
            '<' | '>' | ':' | '"' | '|' | '?' | '*' => '_',
            other => other,
        })
        .collect();
    let trimmed = replaced.trim_matches(|c: char| c.is_whitespace() || c == '.');
    let mut name = truncate_filename_preserving_ext(trimmed, MAX_LOCAL_FILENAME_BYTES);

    if name.is_empty() {
        return fallback_filename(hash);
    }

    let stem = name.split('.').next().unwrap_or("");
    if is_windows_reserved_name(stem) {
        name.insert(0, '_');
    }

    let mut components = Path::new(&name).components();
    let is_single_normal =
        matches!(components.next(), Some(Component::Normal(_))) && components.next().is_none();
    if !is_single_normal {
        return fallback_filename(hash);
    }

    name
}

/// Extract a 64-char lowercase SHA-256 hash from either a raw hash or a `/f/<hash>` URL.
pub fn extract_hash(input: &str) -> Result<String, AppError> {
    let trimmed = input.trim();
    if is_valid_hash(trimmed) {
        return Ok(trimmed.to_string());
    }

    let without_frag = trimmed.split('#').next().unwrap_or(trimmed);
    let without_query = without_frag.split('?').next().unwrap_or(without_frag);

    let mut rest = without_query;
    while let Some(idx) = rest.find("/f/") {
        let after = &rest[idx + 3..];
        let candidate = after.split('/').next().unwrap_or("");
        if is_valid_hash(candidate) {
            return Ok(candidate.to_string());
        }
        rest = after;
    }

    Err(AppError::InvalidHash(input.to_string()))
}

fn split_cd_params(cd: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut start = 0;
    let mut in_quotes = false;
    let mut escaped = false;

    for (i, ch) in cd.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        match ch {
            '\\' if in_quotes => escaped = true,
            '"' => in_quotes = !in_quotes,
            ';' if !in_quotes => {
                parts.push(&cd[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    if start <= cd.len() {
        parts.push(&cd[start..]);
    }
    parts
}

fn unquote_cd_value(val: &str) -> String {
    let trimmed = val.trim();
    if let Some(inner) = trimmed.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
        let mut out = String::with_capacity(inner.len());
        let mut chars = inner.chars();
        while let Some(c) = chars.next() {
            if c == '\\' {
                if let Some(next) = chars.next() {
                    out.push(next);
                }
            } else {
                out.push(c);
            }
        }
        out
    } else {
        trimmed.to_string()
    }
}

/// Extract filename from a `Content-Disposition` header, preferring RFC 5987 `filename*=UTF-8''...`.
pub fn parse_filename_from_cd(cd: &str) -> Option<String> {
    let mut ext_name: Option<String> = None;
    let mut ascii_name: Option<String> = None;

    for part in split_cd_params(cd) {
        let Some((raw_key, raw_val)) = part.split_once('=') else {
            continue;
        };
        let key = raw_key.trim();
        let val = raw_val.trim();

        if key.eq_ignore_ascii_case("filename*") {
            let unquoted = val
                .strip_prefix('"')
                .and_then(|s| s.strip_suffix('"'))
                .unwrap_or(val);
            if let Some((charset, rest)) = unquoted.split_once('\'') {
                if let Some((_lang, encoded)) = rest.split_once('\'') {
                    if charset.eq_ignore_ascii_case("utf-8") || charset.eq_ignore_ascii_case("utf8")
                    {
                        let decoded = percent_decode_str(encoded)
                            .decode_utf8_lossy()
                            .into_owned();
                        if !decoded.is_empty() {
                            ext_name = Some(decoded);
                        }
                    }
                }
            }
        } else if key.eq_ignore_ascii_case("filename") {
            let unquoted = unquote_cd_value(val);
            if !unquoted.is_empty() {
                ascii_name = Some(unquoted);
            }
        }
    }

    ext_name.or(ascii_name)
}

fn make_progress_bar(total: Option<u64>, prefix: &str) -> ProgressBar {
    let pb = match total {
        Some(len) => ProgressBar::with_draw_target(Some(len), ProgressDrawTarget::stderr()),
        None => ProgressBar::with_draw_target(None, ProgressDrawTarget::stderr()),
    };
    let style = match total {
        Some(_) => ProgressStyle::with_template(
            "{prefix} [{elapsed_precise}] [{bar:32.cyan/blue}] {bytes}/{total_bytes} ({bytes_per_sec}, {eta})",
        )
        .unwrap_or_else(|_| ProgressStyle::default_bar())
        .progress_chars("=> "),
        None => ProgressStyle::with_template(
            "{prefix} [{elapsed_precise}] {bytes} ({bytes_per_sec})",
        )
        .unwrap_or_else(|_| ProgressStyle::default_spinner()),
    };
    pb.set_style(style);
    pb.set_prefix(prefix.to_string());
    pb
}

fn is_loopback_url(url: &reqwest::Url) -> bool {
    let Some(host) = url.host_str() else {
        return false;
    };
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    let ip_str = host
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host);
    ip_str.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

fn resolve_download_path(
    output: Option<PathBuf>,
    default_dir: Option<&Path>,
    content_disposition: Option<&str>,
    hash: &str,
) -> PathBuf {
    match output {
        Some(path) => path,
        None => {
            let raw_name = content_disposition
                .and_then(parse_filename_from_cd)
                .unwrap_or_else(|| fallback_filename(hash));
            let safe_name = sanitize_local_filename(&raw_name, hash);
            match default_dir {
                Some(dir) => dir.join(safe_name),
                None => PathBuf::from(safe_name),
            }
        }
    }
}

fn is_hard_link_unsupported(err: &std::io::Error) -> bool {
    if matches!(
        err.kind(),
        std::io::ErrorKind::Unsupported | std::io::ErrorKind::PermissionDenied
    ) {
        return true;
    }
    if let Some(code) = err.raw_os_error() {
        #[cfg(unix)]
        if matches!(
            code,
            libc::EPERM
                | libc::EXDEV
                | libc::EMLINK
                | libc::ENOSYS
                | libc::EOPNOTSUPP
                | libc::ENOTSUP
        ) {
            return true;
        }
        #[cfg(windows)]
        if matches!(code, 1 | 5 | 50 | 1142) {
            // ERROR_INVALID_FUNCTION(1), ERROR_ACCESS_DENIED(5), ERROR_NOT_SUPPORTED(50), ERROR_TOO_MANY_LINKS(1142)
            return true;
        }
    }
    false
}

/// Computes SHA-256 of `file` inside a single `spawn_blocking` call with a 512 KiB buffer
/// (avoiding tens of thousands of per-chunk blocking dispatches on multi-GB files), verifies
/// the file neither shrank nor grew while hashing, and rewinds the descriptor to offset 0.
async fn hash_file_streaming(file: File, max_len: u64) -> Result<(File, String, u64), AppError> {
    let mut std_file = file.into_std().await;
    let pb = if max_len >= HASH_PROGRESS_THRESHOLD_BYTES {
        Some(make_progress_bar(Some(max_len), "Hashing"))
    } else {
        None
    };

    let (std_file, hash, total_read) = tokio::task::spawn_blocking(move || {
        let mut hasher = Sha256::new();
        let mut buf = vec![0u8; HASH_BUFFER_SIZE];
        let mut total_read = 0u64;
        while total_read < max_len {
            let to_read = (max_len - total_read).min(buf.len() as u64) as usize;
            let n = loop {
                match std_file.read(&mut buf[..to_read]) {
                    Ok(n) => break n,
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(e) => {
                        if let Some(bar) = pb {
                            bar.finish_and_clear();
                        }
                        return Err(AppError::from(e));
                    }
                }
            };
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
            total_read = total_read.saturating_add(n as u64);
            if let Some(ref bar) = pb {
                bar.inc(n as u64);
            }
        }
        if let Some(bar) = pb {
            bar.finish_and_clear();
        }
        if total_read < max_len {
            return Err(AppError::Conflict(format!(
                "source file shrank while hashing (expected {max_len} bytes, read {total_read} bytes); please retry once the file is stable"
            )));
        }
        let mut extra = [0u8; 1];
        let extra_n = loop {
            match std_file.read(&mut extra) {
                Ok(n) => break n,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(AppError::from(e)),
            }
        };
        if extra_n > 0 {
            return Err(AppError::Conflict(format!(
                "source file grew while hashing (expected {max_len} bytes); please retry once the file is stable"
            )));
        }
        std_file.seek(SeekFrom::Start(0))?;
        Ok((std_file, hex::encode(hasher.finalize()), total_read))
    })
    .await
    .map_err(|e| AppError::Internal(format!("hashing task failed: {e}")))??;

    Ok((File::from_std(std_file), hash, total_read))
}

fn sibling_temp_path(dest: &Path) -> PathBuf {
    let parent = dest
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let raw_stem = dest
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("download");
    let short_stem = truncate_utf8_bytes(raw_stem, MAX_TEMP_STEM_BYTES)
        .trim_end_matches(|c: char| c.is_whitespace() || c == '.');
    let safe_stem = if short_stem.is_empty() {
        "download"
    } else {
        short_stem
    };
    parent.join(format!(".{safe_stem}.{}.bdstore.part", Uuid::new_v4()))
}

pub struct BdStoreClient {
    http: reqwest::Client,
    server: String,
    token: Option<String>,
}

impl BdStoreClient {
    pub fn new(cfg: ResolvedClientConfig) -> Result<Self, AppError> {
        let server = cfg.server.trim().trim_end_matches('/').to_string();
        if server.is_empty() {
            return Err(AppError::BadRequest("server URL must not be empty".into()));
        }
        let parsed = reqwest::Url::parse(&server)
            .map_err(|e| AppError::BadRequest(format!("invalid server URL '{server}': {e}")))?;
        if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
            return Err(AppError::BadRequest(format!(
                "server URL '{server}' must use http or https with a valid host"
            )));
        }

        let mut builder = reqwest::Client::builder()
            .user_agent(concat!("bdstore/", env!("CARGO_PKG_VERSION")))
            .connect_timeout(CONNECT_TIMEOUT)
            .tcp_keepalive(TCP_KEEPALIVE);
        if is_loopback_url(&parsed) {
            builder = builder.no_proxy();
        } else if parsed.scheme() == "http" && cfg.token.is_some() {
            eprintln!(
                "warning: sending Bearer token over plaintext HTTP to {server}; use HTTPS or a secure tunnel (e.g. Tailscale)"
            );
        }
        if let Some(ca_path) = &cfg.ca_cert {
            let pem = std::fs::read(ca_path).map_err(|e| {
                AppError::BadRequest(format!(
                    "failed to read CA certificate '{}': {e}",
                    ca_path.display()
                ))
            })?;
            let certs = reqwest::Certificate::from_pem_bundle(&pem).map_err(|e| {
                AppError::BadRequest(format!(
                    "invalid PEM CA certificate bundle '{}': {e}",
                    ca_path.display()
                ))
            })?;
            if certs.is_empty() {
                return Err(AppError::BadRequest(format!(
                    "no PEM certificates found in '{}'",
                    ca_path.display()
                )));
            }
            for cert in certs {
                builder = builder.add_root_certificate(cert);
            }
        }
        let http = builder
            .build()
            .map_err(|e| AppError::Internal(format!("failed to build HTTP client: {e}")))?;

        Ok(Self {
            http,
            server,
            token: cfg.token,
        })
    }

    fn apply_auth(&self, req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        match &self.token {
            Some(tok) => req.bearer_auth(tok),
            None => req,
        }
    }

    async fn check_response(resp: reqwest::Response) -> Result<reqwest::Response, AppError> {
        if resp.status().is_success() {
            return Ok(resp);
        }
        let status = resp.status();
        let mut buf = Vec::new();
        let mut truncated = false;
        let mut stream = resp.bytes_stream();
        let _ = tokio::time::timeout(ERROR_BODY_TIMEOUT, async {
            while let Some(chunk) = stream.next().await {
                let Ok(bytes) = chunk else {
                    break;
                };
                if bytes.is_empty() {
                    continue;
                }
                let remaining = MAX_ERROR_BODY_BYTES.saturating_sub(buf.len());
                if bytes.len() > remaining {
                    buf.extend_from_slice(&bytes[..remaining]);
                    truncated = true;
                    break;
                }
                buf.extend_from_slice(&bytes);
                if buf.len() == MAX_ERROR_BODY_BYTES {
                    while let Some(next_chunk) = stream.next().await {
                        match next_chunk {
                            Ok(more) if !more.is_empty() => {
                                truncated = true;
                                break;
                            }
                            Ok(_) => continue,
                            Err(_) => break,
                        }
                    }
                    break;
                }
            }
        })
        .await;
        let body = String::from_utf8_lossy(&buf);
        let trimmed = body.trim();
        let detail = if trimmed.is_empty() {
            format!("HTTP {status}")
        } else if truncated {
            format!("HTTP {status}: {trimmed}... (truncated)")
        } else {
            format!("HTTP {status}: {trimmed}")
        };
        Err(AppError::Internal(detail))
    }

    async fn try_precheck_dedup(
        &self,
        hash: &str,
        expected_len: u64,
    ) -> Result<Option<FileResponse>, AppError> {
        let url = format!("{}/api/files/{hash}?verify=1", self.server);
        let req = self.http.get(&url).timeout(METADATA_REQUEST_TIMEOUT);
        let resp = self
            .apply_auth(req)
            .send()
            .await
            .map_err(|e| AppError::Internal(format!("dedup pre-check request failed: {e}")))?;
        match resp.status() {
            StatusCode::OK => {
                let mut info = resp
                    .json::<FileResponse>()
                    .await
                    .map_err(|e| AppError::Internal(format!("invalid metadata response: {e}")))?;
                if info.hash != hash {
                    return Err(AppError::Conflict(format!(
                        "dedup pre-check hash mismatch: expected {hash}, server returned {}",
                        info.hash
                    )));
                }
                if info.size != expected_len {
                    // Stored size disagrees with verified local length; fall through to upload
                    // so the server can repair a corrupted blob/metadata pair.
                    return Ok(None);
                }
                info.deduplicated = Some(true);
                Ok(Some(info))
            }
            StatusCode::NOT_FOUND => Ok(None),
            StatusCode::UNAUTHORIZED
            | StatusCode::FORBIDDEN
            | StatusCode::TOO_MANY_REQUESTS
            | StatusCode::INTERNAL_SERVER_ERROR
            | StatusCode::BAD_GATEWAY
            | StatusCode::SERVICE_UNAVAILABLE
            | StatusCode::GATEWAY_TIMEOUT => {
                let _ = Self::check_response(resp).await?;
                Ok(None)
            }
            _ => Ok(None),
        }
    }

    pub async fn put(
        &self,
        path: &Path,
        override_name: Option<&str>,
    ) -> Result<FileResponse, AppError> {
        let path_meta = tokio::fs::metadata(path).await.map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                AppError::NotFound(path.display().to_string())
            } else {
                AppError::from(e)
            }
        })?;
        if !path_meta.is_file() {
            return Err(AppError::BadRequest(format!(
                "{} is not a regular file",
                path.display()
            )));
        }

        // Open once so hashing and streaming read the exact same file descriptor.
        let file = File::open(path).await.map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                AppError::NotFound(path.display().to_string())
            } else {
                AppError::from(e)
            }
        })?;
        let meta = file.metadata().await?;
        if !meta.is_file() {
            return Err(AppError::BadRequest(format!(
                "{} is not a regular file",
                path.display()
            )));
        }
        let initial_len = meta.len();

        // Pre-compute local SHA-256 to enable true zero-bandwidth deduplication.
        let (file, local_hash, hashed_len) = hash_file_streaming(file, initial_len).await?;
        if let Some(existing) = self.try_precheck_dedup(&local_hash, hashed_len).await? {
            return Ok(existing);
        }

        let len = hashed_len;

        let raw_name = override_name
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| path.file_name().and_then(|s| s.to_str()))
            .unwrap_or("unnamed.bin");
        let encoded_name = encode_url_filename(raw_name);

        let pb = make_progress_bar(Some(len), "Uploading");
        let pb_stream = pb.clone();
        let bytes_sent = Arc::new(AtomicU64::new(0));
        let body_done = Arc::new(AtomicBool::new(len == 0));
        let sent_for_stream = Arc::clone(&bytes_sent);
        let done_for_stream = Arc::clone(&body_done);

        // Stream exactly `len` bytes and detect both unexpected truncation and unexpected growth
        // BEFORE delivering the final chunk so the server never commits a partial snapshot.
        let progress_stream = futures_util::stream::unfold(
            (file, 0u64, false),
            move |(mut file, mut sent, ended)| {
                let pb_stream = pb_stream.clone();
                let sent_for_stream = Arc::clone(&sent_for_stream);
                let done_for_stream = Arc::clone(&done_for_stream);
                async move {
                    if ended {
                        return None;
                    }
                    if sent >= len {
                        // Zero-byte file case: verify it is still empty before ending body.
                        if len == 0 {
                            let mut extra = [0u8; 1];
                            match file.read(&mut extra).await {
                                Ok(0) => {
                                    done_for_stream.store(true, Ordering::Release);
                                    return None;
                                }
                                Ok(_) => {
                                    let err = std::io::Error::other(
                                        "source file grew during upload (expected 0 bytes); please retry once the file is stable",
                                    );
                                    return Some((Err(err), (file, sent, true)));
                                }
                                Err(err) => return Some((Err(err), (file, sent, true))),
                            }
                        }
                        done_for_stream.store(true, Ordering::Release);
                        return None;
                    }

                    let to_read = (len - sent).min(STREAM_CHUNK_SIZE as u64) as usize;
                    let mut buf = vec![0u8; to_read];
                    match file.read(&mut buf).await {
                        Ok(0) => {
                            let err = std::io::Error::new(
                                std::io::ErrorKind::UnexpectedEof,
                                format!(
                                    "source file shrank during upload (expected {len} bytes, read {sent} bytes)"
                                ),
                            );
                            Some((Err(err), (file, sent, true)))
                        }
                        Ok(n) => {
                            buf.truncate(n);
                            sent = sent.saturating_add(n as u64);
                            if sent == len {
                                // Probe 1 byte past `len` BEFORE emitting the final chunk so Hyper
                                // does not complete the Content-Length body if the file grew.
                                let mut extra = [0u8; 1];
                                match file.read(&mut extra).await {
                                    Ok(0) => {
                                        done_for_stream.store(true, Ordering::Release);
                                    }
                                    Ok(_) => {
                                        let err = std::io::Error::other(format!(
                                            "source file grew during upload (expected {len} bytes); please retry once the file is stable"
                                        ));
                                        return Some((Err(err), (file, sent, true)));
                                    }
                                    Err(err) => return Some((Err(err), (file, sent, true))),
                                }
                            }
                            pb_stream.inc(n as u64);
                            sent_for_stream.store(sent, Ordering::Release);
                            Some((Ok(Bytes::from(buf)), (file, sent, sent >= len)))
                        }
                        Err(err) => Some((Err(err), (file, sent, true))),
                    }
                }
            },
        );
        let body = reqwest::Body::wrap_stream(progress_stream);

        let url = format!("{}/api/files/raw", self.server);
        let req = self
            .http
            .put(&url)
            .header("x-filename", encoded_name)
            .header(CONTENT_LENGTH, len)
            .body(body);

        let send_fut = self.apply_auth(req).send();
        tokio::pin!(send_fut);

        let commit_timeout = compute_upload_commit_timeout(len);
        let watchdog = async {
            let mut last_bytes = 0u64;
            let mut idle_since = tokio::time::Instant::now();
            let mut commit_started: Option<tokio::time::Instant> = None;
            loop {
                tokio::time::sleep(Duration::from_secs(5)).await;
                if body_done.load(Ordering::Acquire) {
                    let start = *commit_started.get_or_insert_with(tokio::time::Instant::now);
                    if start.elapsed() >= commit_timeout {
                        return "upload timed out waiting for server storage commit";
                    }
                } else {
                    let cur = bytes_sent.load(Ordering::Acquire);
                    if cur != last_bytes {
                        last_bytes = cur;
                        idle_since = tokio::time::Instant::now();
                    } else if idle_since.elapsed() >= UPLOAD_STALL_TIMEOUT {
                        return "upload stalled with no transfer progress";
                    }
                }
            }
        };

        let send_res = tokio::select! {
            res = &mut send_fut => res.map_err(|e| AppError::Internal(format!("upload request failed: {e}"))),
            msg = watchdog => Err(AppError::Internal(msg.to_string())),
        };
        pb.finish_and_clear();

        let resp = send_res?;
        let resp = Self::check_response(resp).await?;
        let uploaded = tokio::time::timeout(METADATA_REQUEST_TIMEOUT, resp.json::<FileResponse>())
            .await
            .map_err(|_| AppError::Internal("timed out reading upload response body".into()))?
            .map_err(|e| AppError::Internal(format!("invalid upload response: {e}")))?;
        if uploaded.hash != local_hash {
            return Err(AppError::Conflict(format!(
                "upload integrity mismatch: expected sha256 {local_hash}, but server stored {} (source file may have changed in-place during upload or been corrupted in transit)",
                uploaded.hash
            )));
        }
        Ok(uploaded)
    }

    pub async fn get(
        &self,
        hash_or_url: &str,
        output: Option<PathBuf>,
    ) -> Result<PathBuf, AppError> {
        self.get_inner(hash_or_url, output, None, false).await
    }

    pub async fn get_with_options(
        &self,
        hash_or_url: &str,
        output: Option<PathBuf>,
        force: bool,
    ) -> Result<PathBuf, AppError> {
        self.get_inner(hash_or_url, output, None, force).await
    }

    async fn get_inner(
        &self,
        hash_or_url: &str,
        output: Option<PathBuf>,
        default_dir: Option<&Path>,
        force: bool,
    ) -> Result<PathBuf, AppError> {
        let hash = extract_hash(hash_or_url)?;

        // Reject directory/root destinations and existing-file conflicts early before
        // opening a download stream on the server.
        if let Some(ref explicit_dest) = output {
            if explicit_dest.file_name().is_none()
                || tokio::fs::metadata(explicit_dest)
                    .await
                    .is_ok_and(|m| m.is_dir())
            {
                return Err(AppError::BadRequest(format!(
                    "destination '{}' is a directory; specify a file path",
                    explicit_dest.display()
                )));
            }
            if !force && tokio::fs::try_exists(explicit_dest).await? {
                return Err(AppError::Conflict(format!(
                    "destination '{}' already exists; pass --force to overwrite or -o to specify another path",
                    explicit_dest.display()
                )));
            }
        }

        let url = format!("{}/f/{hash}?download=1", self.server);
        let resp = tokio::time::timeout(DOWNLOAD_IDLE_TIMEOUT, self.http.get(&url).send())
            .await
            .map_err(|_| AppError::Internal("download request timed out waiting for headers".into()))?
            .map_err(|e| AppError::Internal(format!("download request failed: {e}")))?;
        let resp = Self::check_response(resp).await?;

        let cd = resp
            .headers()
            .get(CONTENT_DISPOSITION)
            .and_then(|v| v.to_str().ok());
        let dest = resolve_download_path(output, default_dir, cd, &hash);

        if dest.file_name().is_none() || tokio::fs::metadata(&dest).await.is_ok_and(|m| m.is_dir()) {
            return Err(AppError::BadRequest(format!(
                "destination '{}' is a directory; specify a file path",
                dest.display()
            )));
        }

        if !force && tokio::fs::try_exists(&dest).await? {
            return Err(AppError::Conflict(format!(
                "destination '{}' already exists; pass --force to overwrite or -o to specify another path",
                dest.display()
            )));
        }

        if let Some(parent) = dest.parent() {
            if !parent.as_os_str().is_empty() {
                tokio::fs::create_dir_all(parent).await?;
            }
        }

        let total = resp.content_length();
        let tmp_path = sibling_temp_path(&dest);
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp_path)
            .await?;
        let mut tmp_guard = TempFileGuard::new(tmp_path.clone());
        let mut writer = BufWriter::with_capacity(STREAM_CHUNK_SIZE, file);
        let pb = make_progress_bar(total, "Downloading");
        let mut stream = resp.bytes_stream();
        let mut hasher = Sha256::new();
        let mut written = 0u64;

        let write_res: Result<(), AppError> = async {
            loop {
                let next = tokio::time::timeout(DOWNLOAD_IDLE_TIMEOUT, stream.next())
                    .await
                    .map_err(|_| AppError::Internal("download timed out waiting for data".into()))?;
                let Some(chunk) = next else {
                    break;
                };
                let bytes = chunk
                    .map_err(|e| AppError::Internal(format!("download stream failed: {e}")))?;
                writer.write_all(&bytes).await?;
                hasher.update(&bytes);
                written = written.saturating_add(bytes.len() as u64);
                pb.inc(bytes.len() as u64);
            }
            writer.flush().await?;
            Ok(())
        }
        .await;
        pb.finish_and_clear();

        // Always close the file handle before rename/remove (required on Windows).
        drop(writer);

        let finalize_res: Result<bool, AppError> = async {
            write_res?;

            if let Some(expected_len) = total {
                if written != expected_len {
                    return Err(AppError::Internal(format!(
                        "download truncated: expected {expected_len} bytes, received {written} bytes"
                    )));
                }
            }

            let actual_hash = hex::encode(hasher.finalize());
            if actual_hash != hash {
                return Err(AppError::Internal(format!(
                    "integrity check failed: expected sha256 {hash}, got {actual_hash}"
                )));
            }

            if force {
                rename_local_with_windows_retry(&tmp_path, &dest).await?;
                Ok(false) // renamed; tmp_path is now dest
            } else {
                // Use atomic hard_link + unlink when `!force` to eliminate the TOCTOU window
                // where another process creates `dest` between `try_exists` and `rename`.
                match tokio::fs::hard_link(&tmp_path, &dest).await {
                    Ok(()) => Ok(true), // dest linked; remove leftover tmp_path with retry
                    Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                        Err(AppError::Conflict(format!(
                            "destination '{}' already exists; pass --force to overwrite",
                            dest.display()
                        )))
                    }
                    Err(e) if is_hard_link_unsupported(&e) => {
                        if tokio::fs::try_exists(&dest).await? {
                            return Err(AppError::Conflict(format!(
                                "destination '{}' already exists; pass --force to overwrite",
                                dest.display()
                            )));
                        }
                        rename_local_with_windows_retry(&tmp_path, &dest).await?;
                        Ok(false)
                    }
                    Err(e) => Err(e.into()),
                }
            }
        }
        .await;

        match finalize_res {
            Ok(remove_tmp) => {
                if remove_tmp {
                    tmp_guard.remove().await;
                } else {
                    tmp_guard.disarm();
                }
                Ok(dest)
            }
            Err(err) => {
                // Explicitly await async retry cleanup before returning so Windows never loses
                // a detached drop-cleanup task on immediate CLI exit.
                tmp_guard.remove().await;
                Err(err)
            }
        }
    }

    pub async fn list(
        &self,
        query: Option<&str>,
        limit: u32,
        offset: u32,
    ) -> Result<ListResponse, AppError> {
        let url = format!("{}/api/files", self.server);
        let mut params = vec![
            ("limit", limit.to_string()),
            ("offset", offset.to_string()),
        ];
        if let Some(q) = query.map(str::trim).filter(|s| !s.is_empty()) {
            params.push(("q", q.to_string()));
        }
        let req = self
            .http
            .get(&url)
            .timeout(METADATA_REQUEST_TIMEOUT)
            .query(&params);
        let resp = self
            .apply_auth(req)
            .send()
            .await
            .map_err(|e| AppError::Internal(format!("list request failed: {e}")))?;
        let resp = Self::check_response(resp).await?;
        resp.json::<ListResponse>()
            .await
            .map_err(|e| AppError::Internal(format!("invalid list response: {e}")))
    }

    pub async fn delete(&self, hash_or_url: &str) -> Result<DeleteResponse, AppError> {
        let hash = extract_hash(hash_or_url)?;
        let url = format!("{}/api/files/{hash}", self.server);
        let req = self.http.delete(&url).timeout(METADATA_REQUEST_TIMEOUT);
        let resp = self
            .apply_auth(req)
            .send()
            .await
            .map_err(|e| AppError::Internal(format!("delete request failed: {e}")))?;
        let resp = Self::check_response(resp).await?;
        resp.json::<DeleteResponse>()
            .await
            .map_err(|e| AppError::Internal(format!("invalid delete response: {e}")))
    }

    pub async fn reindex(&self) -> Result<ReindexResponse, AppError> {
        let url = format!("{}/api/reindex", self.server);
        let req = self.http.post(&url).timeout(METADATA_REQUEST_TIMEOUT);
        let resp = self
            .apply_auth(req)
            .send()
            .await
            .map_err(|e| AppError::Internal(format!("reindex request failed: {e}")))?;
        let resp = Self::check_response(resp).await?;
        resp.json::<ReindexResponse>()
            .await
            .map_err(|e| AppError::Internal(format!("invalid reindex response: {e}")))
    }
}

#[cfg(feature = "clipboard")]
pub fn copy_to_clipboard(text: &str) -> Result<(), AppError> {
    let mut clipboard = arboard::Clipboard::new()
        .map_err(|e| AppError::Internal(format!("clipboard unavailable: {e}")))?;
    clipboard
        .set_text(text.to_string())
        .map_err(|e| AppError::Internal(format!("failed to copy to clipboard: {e}")))?;
    Ok(())
}

#[cfg(not(feature = "clipboard"))]
pub fn copy_to_clipboard(_text: &str) -> Result<(), AppError> {
    Err(AppError::BadRequest(
        "this binary was built without clipboard support".into(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE_HASH: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    #[test]
    fn extracts_hash_from_raw_and_urls() {
        assert_eq!(extract_hash(SAMPLE_HASH).unwrap(), SAMPLE_HASH);
        assert_eq!(
            extract_hash(&format!("  {SAMPLE_HASH}  ")).unwrap(),
            SAMPLE_HASH
        );
        assert_eq!(
            extract_hash(&format!("https://files.example.com/f/{SAMPLE_HASH}")).unwrap(),
            SAMPLE_HASH
        );
        assert_eq!(
            extract_hash(&format!(
                "https://files.example.com/f/{SAMPLE_HASH}/report.pdf"
            ))
            .unwrap(),
            SAMPLE_HASH
        );
        assert_eq!(
            extract_hash(&format!(
                "https://files.example.com/f/{SAMPLE_HASH}/report.pdf?download=1#page=2"
            ))
            .unwrap(),
            SAMPLE_HASH
        );
        assert_eq!(
            extract_hash(&format!(
                "http://127.0.0.1:8080/f/{SAMPLE_HASH}?download=1"
            ))
            .unwrap(),
            SAMPLE_HASH
        );
        assert_eq!(
            extract_hash(&format!("/f/{SAMPLE_HASH}/image.png")).unwrap(),
            SAMPLE_HASH
        );

        assert!(matches!(
            extract_hash("not-a-hash"),
            Err(AppError::InvalidHash(_))
        ));
        assert!(matches!(
            extract_hash("https://files.example.com/f/deadbeef"),
            Err(AppError::InvalidHash(_))
        ));
        assert!(matches!(
            extract_hash(&SAMPLE_HASH.to_uppercase()),
            Err(AppError::InvalidHash(_))
        ));
    }

    #[test]
    fn parses_utf8_and_ascii_content_disposition() {
        let utf8_cd =
            "attachment; filename=\"___.png\"; filename*=UTF-8''%E6%9E%B6%E6%9E%84%E5%9B%BE.png";
        assert_eq!(
            parse_filename_from_cd(utf8_cd).as_deref(),
            Some("架构图.png")
        );

        let utf8_lower =
            "inline; filename=\"fallback.txt\"; FILENAME*=utf-8'en'hello%20world.txt";
        assert_eq!(
            parse_filename_from_cd(utf8_lower).as_deref(),
            Some("hello world.txt")
        );

        let ascii_cd = "attachment; filename=\"report-2026.pdf\"";
        assert_eq!(
            parse_filename_from_cd(ascii_cd).as_deref(),
            Some("report-2026.pdf")
        );

        let unquoted = "attachment; filename=notes.md";
        assert_eq!(parse_filename_from_cd(unquoted).as_deref(), Some("notes.md"));

        let quoted_semi = "attachment; filename=\"a;b.txt\"";
        assert_eq!(
            parse_filename_from_cd(quoted_semi).as_deref(),
            Some("a;b.txt")
        );

        assert_eq!(parse_filename_from_cd("inline"), None);
    }

    #[test]
    fn sanitizes_local_filenames_for_windows_and_unix() {
        assert_eq!(sanitize_local_filename("C:evil.exe", SAMPLE_HASH), "C_evil.exe");
        assert_eq!(
            sanitize_local_filename("backup-2026-12-17T10:30:00.tar.gz", SAMPLE_HASH),
            "backup-2026-12-17T10_30_00.tar.gz"
        );
        assert_eq!(
            sanitize_local_filename("a<b>c|d?e*f\"g", SAMPLE_HASH),
            "a_b_c_d_e_f_g"
        );

        assert_eq!(sanitize_local_filename("CON", SAMPLE_HASH), "_CON");
        assert_eq!(sanitize_local_filename("con.txt", SAMPLE_HASH), "_con.txt");
        assert_eq!(sanitize_local_filename("NUL", SAMPLE_HASH), "_NUL");
        assert_eq!(sanitize_local_filename("LPT1.log", SAMPLE_HASH), "_LPT1.log");
        assert_eq!(sanitize_local_filename("PRN", SAMPLE_HASH), "_PRN");
        assert_eq!(sanitize_local_filename("AUX.bin", SAMPLE_HASH), "_AUX.bin");
        assert_eq!(
            sanitize_local_filename("com9.tar.gz", SAMPLE_HASH),
            "_com9.tar.gz"
        );

        // Truncation at MAX_LOCAL_FILENAME_BYTES (180 UTF-8 bytes) preserves short extensions
        // while trimming trailing dots/spaces from the truncated stem
        let trailing_dots = format!("{}.....txt", "a".repeat(178));
        let sanitized_long = sanitize_local_filename(&trailing_dots, SAMPLE_HASH);
        assert_eq!(sanitized_long, format!("{}.txt", "a".repeat(176)));
        assert!(sanitized_long.ends_with(".txt"));
        assert!(sanitized_long.len() <= MAX_LOCAL_FILENAME_BYTES);

        let trailing_spaces = format!("{}     .txt", "b".repeat(178));
        let sanitized_spaces = sanitize_local_filename(&trailing_spaces, SAMPLE_HASH);
        assert_eq!(sanitized_spaces, format!("{}.txt", "b".repeat(176)));

        let no_ext_trailing = format!("{}.....", "c".repeat(178));
        let sanitized_no_ext = sanitize_local_filename(&no_ext_trailing, SAMPLE_HASH);
        assert_eq!(sanitized_no_ext, "c".repeat(178));
        assert!(!sanitized_no_ext.ends_with('.'));

        // Long CJK filenames preserve extensions and stay strictly below NAME_MAX (255 bytes)
        let long_cjk = format!("{}.png", "架".repeat(100)); // 304 UTF-8 bytes
        let sanitized_cjk = sanitize_local_filename(&long_cjk, SAMPLE_HASH);
        assert!(sanitized_cjk.len() <= MAX_LOCAL_FILENAME_BYTES);
        assert!(sanitized_cjk.ends_with(".png"));
        let long_cjk_pdf = format!("{}.pdf", "手".repeat(60)); // 184 UTF-8 bytes
        let sanitized_cjk_pdf = sanitize_local_filename(&long_cjk_pdf, SAMPLE_HASH);
        assert!(sanitized_cjk_pdf.len() <= MAX_LOCAL_FILENAME_BYTES);
        assert!(sanitized_cjk_pdf.ends_with(".pdf"));
        let tmp = sibling_temp_path(Path::new(&format!("{}.bin", "a".repeat(240))));
        assert!(tmp.file_name().unwrap().to_str().unwrap().len() <= 200);

        // Normal UTF-8 and ASCII filenames
        assert_eq!(sanitize_local_filename("架构图.png", SAMPLE_HASH), "架构图.png");
        assert_eq!(
            sanitize_local_filename("report-2026.pdf", SAMPLE_HASH),
            "report-2026.pdf"
        );

        // Fallback and traversal
        assert_eq!(sanitize_local_filename("...", SAMPLE_HASH), "0123456789ab.bin");
        assert_eq!(sanitize_local_filename("", SAMPLE_HASH), "0123456789ab.bin");
        assert_eq!(
            sanitize_local_filename("../../etc/passwd", SAMPLE_HASH),
            "passwd"
        );

        // FAT32/exFAT/FUSE hard_link fallback classifies EPERM/PermissionDenied as unsupported
        assert!(is_hard_link_unsupported(&std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "EPERM on vfat"
        )));
        assert!(is_hard_link_unsupported(&std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "unsupported"
        )));
        assert!(!is_hard_link_unsupported(&std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "exists"
        )));
    }

    #[test]
    fn validates_server_url_and_loopback_detection() {
        for invalid in ["alpine:8080", "file:///tmp", "", "   ", "http://"] {
            let err = BdStoreClient::new(ResolvedClientConfig {
                server: invalid.into(),
                token: None,
                ca_cert: None,
            })
            .err()
            .unwrap_or_else(|| panic!("expected error for '{invalid}'"));
            assert!(
                matches!(err, AppError::BadRequest(_)),
                "expected BadRequest for '{invalid}', got {err:?}"
            );
        }

        assert!(BdStoreClient::new(ResolvedClientConfig {
            server: "http://127.0.0.1:8080".into(),
            token: None,
            ca_cert: None,
        })
        .is_ok());
        assert!(BdStoreClient::new(ResolvedClientConfig {
            server: "https://files.example.com/".into(),
            token: None,
            ca_cert: None,
        })
        .is_ok());

        for loopback in [
            "http://127.0.0.1:8080",
            "http://127.0.0.2:8080",
            "http://[::1]:8080",
            "http://localhost:8080",
            "https://LOCALHOST:8443",
        ] {
            let url = reqwest::Url::parse(loopback).unwrap();
            assert!(is_loopback_url(&url), "expected loopback for {loopback}");
        }
        for remote in ["https://files.example.com", "http://10.0.0.1:8080"] {
            let url = reqwest::Url::parse(remote).unwrap();
            assert!(!is_loopback_url(&url), "expected non-loopback for {remote}");
        }
    }

    #[test]
    fn resolves_download_paths_safely() {
        assert_eq!(
            resolve_download_path(
                None,
                None,
                Some("attachment; filename*=UTF-8''%E6%9E%B6%E6%9E%84%E5%9B%BE.png"),
                SAMPLE_HASH,
            ),
            PathBuf::from("架构图.png")
        );
        assert_eq!(
            resolve_download_path(
                None,
                None,
                Some("attachment; filename=\"CON.txt\""),
                SAMPLE_HASH,
            ),
            PathBuf::from("_CON.txt")
        );
        assert_eq!(
            resolve_download_path(None, None, None, SAMPLE_HASH),
            PathBuf::from("0123456789ab.bin")
        );
        assert_eq!(
            resolve_download_path(
                Some(PathBuf::from("explicit.bin")),
                Some(Path::new("ignored-dir")),
                Some("attachment; filename=\"ignored.txt\""),
                SAMPLE_HASH,
            ),
            PathBuf::from("explicit.bin")
        );
    }

    #[tokio::test]
    async fn client_put_repairs_corrupt_or_missing_metadata_via_verify_fallthrough() {
        use crate::config::ServeConfig;
        use crate::server::{build_router, init_app_state};
        use tempfile::TempDir;
        use tokio::net::TcpListener;

        let dir = TempDir::new().unwrap();
        let mut cfg = ServeConfig::default_for_paths(
            dir.path().join("storage"),
            dir.path().join("data"),
        );
        cfg.init = true;

        let state = init_app_state(&cfg).await.unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let router = build_router(Arc::clone(&state));
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

        let client = BdStoreClient::new(ResolvedClientConfig {
            server: format!("http://{addr}"),
            token: None,
            ca_cert: None,
        })
        .unwrap();

        let src_path = dir.path().join("manual.pdf");
        let payload = b"%PDF-1.7 repair-test";
        std::fs::write(&src_path, payload).unwrap();

        let uploaded = client.put(&src_path, Some("manual.pdf")).await.unwrap();
        let meta_path = state.storage.meta_path(&uploaded.hash).unwrap();

        // Scenario A: corrupt .meta.json AND SQLite row missing -> ?verify=1 must return 404 (not 500)
        // so `client.put` falls through and repairs .meta.json.
        state.index_delete(uploaded.hash.clone()).await.unwrap();
        std::fs::write(&meta_path, b"{corrupt json").unwrap();
        let repaired_a = client.put(&src_path, Some("repaired-a.pdf")).await.unwrap();
        assert_eq!(repaired_a.hash, uploaded.hash);
        assert_eq!(repaired_a.filename, "repaired-a.pdf");
        assert_eq!(
            state.storage.read_meta(&uploaded.hash).await.unwrap().filename,
            "repaired-a.pdf"
        );

        // Scenario B: .meta.json deleted while SQLite still holds placeholder/stale row ->
        // ?verify=1 must still detect missing .meta.json and let `client.put` repair it.
        std::fs::remove_file(&meta_path).unwrap();
        let repaired_b = client.put(&src_path, Some("repaired-b.pdf")).await.unwrap();
        assert_eq!(repaired_b.hash, uploaded.hash);
        assert_eq!(repaired_b.filename, "repaired-b.pdf");
        assert_eq!(
            state.storage.read_meta(&uploaded.hash).await.unwrap().filename,
            "repaired-b.pdf"
        );

        // Scenario C: .meta.json has wrong `size` while .blob has real size ->
        // ?verify=1 returns 404, `client.put` repairs `size` in .meta.json, and next put deduplicates cleanly.
        let mut wrong_size_meta = state.storage.read_meta(&uploaded.hash).await.unwrap();
        wrong_size_meta.size = 999_999;
        std::fs::write(&meta_path, serde_json::to_vec(&wrong_size_meta).unwrap()).unwrap();
        let repaired_c = client.put(&src_path, Some("ignored.pdf")).await.unwrap();
        assert_eq!(repaired_c.size, payload.len() as u64);
        assert_eq!(repaired_c.filename, "repaired-b.pdf");
        assert_eq!(
            state.storage.read_meta(&uploaded.hash).await.unwrap().size,
            payload.len() as u64
        );
        let dedup_after_c = client.put(&src_path, Some("again.pdf")).await.unwrap();
        assert_eq!(dedup_after_c.deduplicated, Some(true));
        assert_eq!(dedup_after_c.size, payload.len() as u64);

        server_task.abort();
    }

    #[tokio::test]
    async fn client_roundtrip_put_get_list_reindex_delete() {
        use crate::config::ServeConfig;
        use crate::server::{build_router, init_app_state};
        use tempfile::TempDir;
        use tokio::net::TcpListener;

        let dir = TempDir::new().unwrap();
        let mut cfg = ServeConfig::default_for_paths(
            dir.path().join("storage"),
            dir.path().join("data"),
        );
        cfg.token = Some("client-test-token".into());
        cfg.init = true;

        let state = init_app_state(&cfg).await.unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, build_router(state)).await;
        });

        let client = BdStoreClient::new(ResolvedClientConfig {
            server: format!("http://{addr}"),
            token: Some("client-test-token".into()),
            ca_cert: None,
        })
        .unwrap();

        // Put rejects directory and missing file cleanly
        let dir_err = client.put(dir.path(), None).await.unwrap_err();
        assert!(
            matches!(dir_err, AppError::BadRequest(ref m) if m.contains("is not a regular file")),
            "unexpected error for directory: {dir_err:?}"
        );
        let missing_err = client
            .put(&dir.path().join("does-not-exist.bin"), None)
            .await
            .unwrap_err();
        assert!(
            matches!(missing_err, AppError::NotFound(_)),
            "unexpected error for missing file: {missing_err:?}"
        );

        // Put a file with UTF-8 override name
        let src_path = dir.path().join("sample.txt");
        let payload = b"hello bdstore client streaming roundtrip";
        std::fs::write(&src_path, payload).unwrap();

        let uploaded = client.put(&src_path, Some("架构图.txt")).await.unwrap();
        assert_eq!(uploaded.filename, "架构图.txt");
        assert_eq!(uploaded.size, payload.len() as u64);
        assert_eq!(uploaded.deduplicated, Some(false));

        // Second upload deduplicates via zero-bandwidth precheck
        let deduped = client.put(&src_path, Some("duplicate.txt")).await.unwrap();
        assert_eq!(deduped.hash, uploaded.hash);
        assert_eq!(deduped.deduplicated, Some(true));

        // List files
        let listed = client.list(Some("架构图"), 10, 0).await.unwrap();
        assert_eq!(listed.total, 1);
        assert_eq!(listed.items[0].hash, uploaded.hash);

        // Get by full URL to explicit output path
        let dest_path = dir.path().join("downloaded.txt");
        let saved = client
            .get(&uploaded.url, Some(dest_path.clone()))
            .await
            .unwrap();
        assert_eq!(saved, dest_path);
        assert_eq!(std::fs::read(&dest_path).unwrap(), payload);

        // Refuses to silently overwrite existing local file unless force=true
        let conflict_err = client
            .get(&uploaded.url, Some(dest_path.clone()))
            .await
            .unwrap_err();
        assert!(matches!(conflict_err, AppError::Conflict(_)));
        let overwritten = client
            .get_with_options(&uploaded.url, Some(dest_path.clone()), true)
            .await
            .unwrap();
        assert_eq!(overwritten, dest_path);

        // Get with output = None derives sanitized filename from Content-Disposition
        let download_dir = dir.path().join("auto-dl");
        std::fs::create_dir_all(&download_dir).unwrap();
        let auto_saved = client
            .get_inner(&uploaded.url, None, Some(&download_dir), false)
            .await
            .unwrap();
        assert_eq!(auto_saved, download_dir.join("架构图.txt"));
        assert_eq!(std::fs::read(&auto_saved).unwrap(), payload);

        // Put a file with a Windows-unsafe filename (colon) and verify header-derived download sanitizes it
        let ts_src = dir.path().join("ts.txt");
        let ts_payload = b"timestamped backup content";
        std::fs::write(&ts_src, ts_payload).unwrap();
        let ts_uploaded = client
            .put(&ts_src, Some("backup-2026-12-17T10:30:00.tar.gz"))
            .await
            .unwrap();
        let ts_saved = client
            .get_inner(&ts_uploaded.url, None, Some(&download_dir), false)
            .await
            .unwrap();
        assert_eq!(
            ts_saved,
            download_dir.join("backup-2026-12-17T10_30_00.tar.gz")
        );
        assert_eq!(std::fs::read(&ts_saved).unwrap(), ts_payload);

        // Reindex
        let reindex = client.reindex().await.unwrap();
        assert!(reindex.started || reindex.reason.as_deref() == Some("already_running"));

        // Delete by short URL
        let deleted = client.delete(&uploaded.short_url).await.unwrap();
        assert!(deleted.deleted);
        assert_eq!(deleted.hash, uploaded.hash);

        // Unauthorized client fails with status code in error
        let bad_client = BdStoreClient::new(ResolvedClientConfig {
            server: format!("http://{addr}"),
            token: Some("wrong-token".into()),
            ca_cert: None,
        })
        .unwrap();
        let err = bad_client.list(None, 10, 0).await.unwrap_err();
        assert!(err.to_string().contains("401"));

        server_task.abort();
    }

    #[tokio::test]
    async fn client_get_detects_corrupt_payload_without_clobbering_existing_file() {
        use axum::routing::get;
        use axum::Router;
        use tempfile::TempDir;
        use tokio::net::TcpListener;

        let dir = TempDir::new().unwrap();
        let app = Router::new().route(
            "/f/:hash",
            get(|| async { "corrupted-bytes-not-matching-sha256" }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let client = BdStoreClient::new(ResolvedClientConfig {
            server: format!("http://{addr}"),
            token: None,
            ca_cert: None,
        })
        .unwrap();

        let existing = dir.path().join("important.bin");
        std::fs::write(&existing, b"keep-me-intact").unwrap();

        // Even with force=true, a corrupt download must NOT overwrite or delete the existing file
        let err = client
            .get_with_options(SAMPLE_HASH, Some(existing.clone()), true)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("integrity check failed"));
        assert_eq!(std::fs::read(&existing).unwrap(), b"keep-me-intact");

        // No leftover .part files
        let entries: Vec<_> = std::fs::read_dir(dir.path()).unwrap().collect();
        assert_eq!(entries.len(), 1);

        server_task.abort();
    }

    #[tokio::test]
    async fn client_put_rejects_server_hash_mismatch() {
        use axum::routing::{get, put};
        use axum::{Json, Router};
        use tempfile::TempDir;
        use tokio::net::TcpListener;

        let dir = TempDir::new().unwrap();
        let app = Router::new()
            .route(
                "/api/files/:hash",
                get(|| async { axum::http::StatusCode::NOT_FOUND }),
            )
            .route(
                "/api/files/raw",
                put(|_body: Bytes| async {
                    (
                        axum::http::StatusCode::CREATED,
                        Json(FileResponse {
                            hash: SAMPLE_HASH.to_string(),
                            filename: "a.txt".into(),
                            size: 5,
                            mime: "text/plain".into(),
                            created_at: "2026-01-01T00:00:00Z".into(),
                            deduplicated: Some(false),
                            url: format!("http://localhost/f/{SAMPLE_HASH}/a.txt"),
                            short_url: format!("http://localhost/f/{SAMPLE_HASH}"),
                        }),
                    )
                }),
            );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let client = BdStoreClient::new(ResolvedClientConfig {
            server: format!("http://{addr}"),
            token: None,
            ca_cert: None,
        })
        .unwrap();

        let src = dir.path().join("a.txt");
        std::fs::write(&src, b"hello").unwrap();
        let err = client.put(&src, None).await.unwrap_err();
        assert!(
            matches!(err, AppError::Conflict(ref m) if m.contains("integrity mismatch")),
            "expected Conflict on upload hash mismatch, got: {err:?}"
        );

        server_task.abort();
    }

    #[tokio::test]
    async fn check_response_bounds_oversized_error_bodies() {
        use axum::http::StatusCode;
        use axum::routing::get;
        use axum::Router;
        use tokio::net::TcpListener;

        let app = Router::new()
            .route(
                "/huge-error",
                get(|| async { (StatusCode::INTERNAL_SERVER_ERROR, "x".repeat(10_000)) }),
            )
            .route(
                "/short-error",
                get(|| async { (StatusCode::BAD_REQUEST, "short error") }),
            );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let http = reqwest::Client::builder().no_proxy().build().unwrap();

        let huge_resp = http
            .get(format!("http://{addr}/huge-error"))
            .send()
            .await
            .unwrap();
        let huge_err = BdStoreClient::check_response(huge_resp).await.unwrap_err();
        let huge_msg = huge_err.to_string();
        assert!(huge_msg.contains("500"));
        assert!(huge_msg.ends_with("... (truncated)"));
        assert!(huge_msg.len() <= MAX_ERROR_BODY_BYTES + 128);

        let short_resp = http
            .get(format!("http://{addr}/short-error"))
            .send()
            .await
            .unwrap();
        let short_err = BdStoreClient::check_response(short_resp).await.unwrap_err();
        let short_msg = short_err.to_string();
        assert!(short_msg.contains("400"));
        assert!(short_msg.contains("short error"));
        assert!(!short_msg.contains("truncated"));

        server_task.abort();
    }
}
