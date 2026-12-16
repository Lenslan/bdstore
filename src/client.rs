use crate::config::ResolvedClientConfig;
use crate::error::AppError;
use crate::server::api::{DeleteResponse, FileResponse, ListResponse, ReindexResponse};
use crate::server::files::encode_url_filename;
use crate::storage::{is_valid_hash, sanitize_filename};
use futures_util::StreamExt;
use indicatif::{ProgressBar, ProgressDrawTarget, ProgressStyle};
use percent_encoding::percent_decode_str;
use reqwest::header::{CONTENT_DISPOSITION, CONTENT_LENGTH};
use std::net::IpAddr;
use std::path::{Component, Path, PathBuf};
use std::time::Duration;
use tokio::fs::File;
use tokio::io::{AsyncWriteExt, BufWriter};
use tokio_util::io::ReaderStream;

const STREAM_CHUNK_SIZE: usize = 64 * 1024;
const MAX_ERROR_BODY_BYTES: usize = 4096;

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
    let capped: String = trimmed.chars().take(200).collect();
    let mut name = capped
        .trim_end_matches(|c: char| c.is_whitespace() || c == '.')
        .to_string();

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
            .connect_timeout(Duration::from_secs(30));
        if is_loopback_url(&parsed) {
            builder = builder.no_proxy();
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
        let len = meta.len();

        let raw_name = override_name
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| path.file_name().and_then(|s| s.to_str()))
            .unwrap_or("unnamed.bin");
        let encoded_name = encode_url_filename(raw_name);

        let pb = make_progress_bar(Some(len), "Uploading");
        let pb_stream = pb.clone();
        let reader_stream = ReaderStream::with_capacity(file, STREAM_CHUNK_SIZE);
        let progress_stream = reader_stream.map(move |item| {
            if let Ok(ref chunk) = item {
                pb_stream.inc(chunk.len() as u64);
            }
            item
        });
        let body = reqwest::Body::wrap_stream(progress_stream);

        let url = format!("{}/api/files/raw", self.server);
        let req = self
            .http
            .put(&url)
            .header("x-filename", encoded_name)
            .header(CONTENT_LENGTH, len)
            .body(body);
        let send_res = self.apply_auth(req).send().await;
        pb.finish_and_clear();

        let resp =
            send_res.map_err(|e| AppError::Internal(format!("upload request failed: {e}")))?;
        let resp = Self::check_response(resp).await?;
        resp.json::<FileResponse>()
            .await
            .map_err(|e| AppError::Internal(format!("invalid upload response: {e}")))
    }

    pub async fn get(
        &self,
        hash_or_url: &str,
        output: Option<PathBuf>,
    ) -> Result<PathBuf, AppError> {
        self.get_inner(hash_or_url, output, None).await
    }

    async fn get_inner(
        &self,
        hash_or_url: &str,
        output: Option<PathBuf>,
        default_dir: Option<&Path>,
    ) -> Result<PathBuf, AppError> {
        let hash = extract_hash(hash_or_url)?;
        let url = format!("{}/f/{hash}?download=1", self.server);
        let resp = self
            .http
            .get(&url)
            .send()
            .await
            .map_err(|e| AppError::Internal(format!("download request failed: {e}")))?;
        let resp = Self::check_response(resp).await?;

        let cd = resp
            .headers()
            .get(CONTENT_DISPOSITION)
            .and_then(|v| v.to_str().ok());
        let dest = resolve_download_path(output, default_dir, cd, &hash);

        let total = resp.content_length();
        let file = File::create(&dest).await?;
        let mut writer = BufWriter::with_capacity(STREAM_CHUNK_SIZE, file);
        let pb = make_progress_bar(total, "Downloading");
        let mut stream = resp.bytes_stream();

        let write_res: Result<(), AppError> = async {
            while let Some(chunk) = stream.next().await {
                let bytes = chunk
                    .map_err(|e| AppError::Internal(format!("download stream failed: {e}")))?;
                writer.write_all(&bytes).await?;
                pb.inc(bytes.len() as u64);
            }
            writer.flush().await?;
            Ok(())
        }
        .await;
        pb.finish_and_clear();

        if let Err(err) = write_res {
            drop(writer);
            let _ = tokio::fs::remove_file(&dest).await;
            return Err(err);
        }

        Ok(dest)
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
        let req = self.http.get(&url).query(&params);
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
        let req = self.http.delete(&url);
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
        let req = self.http.post(&url);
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

        // Truncation at 200 chars must not leave trailing dots or spaces
        let trailing_dots = format!("{}.....txt", "a".repeat(198));
        let sanitized_long = sanitize_local_filename(&trailing_dots, SAMPLE_HASH);
        assert_eq!(sanitized_long, "a".repeat(198));
        assert!(!sanitized_long.ends_with('.'));
        assert!(sanitized_long.chars().count() <= 200);

        let trailing_spaces = format!("{}     .txt", "b".repeat(198));
        let sanitized_spaces = sanitize_local_filename(&trailing_spaces, SAMPLE_HASH);
        assert_eq!(sanitized_spaces, "b".repeat(198));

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
    }

    #[test]
    fn validates_server_url_and_loopback_detection() {
        for invalid in ["alpine:8080", "file:///tmp", "", "   ", "http://"] {
            let err = BdStoreClient::new(ResolvedClientConfig {
                server: invalid.into(),
                token: None,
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
        })
        .is_ok());
        assert!(BdStoreClient::new(ResolvedClientConfig {
            server: "https://files.example.com/".into(),
            token: None,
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
    async fn client_roundtrip_put_get_list_reindex_delete() {
        use crate::config::ServeConfig;
        use crate::server::{build_router, init_app_state};
        use tempfile::TempDir;
        use tokio::net::TcpListener;

        let dir = TempDir::new().unwrap();
        let cfg = ServeConfig {
            listen: "127.0.0.1:0".into(),
            storage_dir: dir.path().join("storage"),
            data_dir: dir.path().join("data"),
            public_url: None,
            token: Some("client-test-token".into()),
            init: true,
            max_upload_bytes: None,
        };
        let state = init_app_state(&cfg).await.unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, build_router(state)).await;
        });

        let client = BdStoreClient::new(ResolvedClientConfig {
            server: format!("http://{addr}"),
            token: Some("client-test-token".into()),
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

        // Second upload deduplicates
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

        // Get with output = None derives sanitized filename from Content-Disposition
        let download_dir = dir.path().join("auto-dl");
        std::fs::create_dir_all(&download_dir).unwrap();
        let auto_saved = client
            .get_inner(&uploaded.url, None, Some(&download_dir))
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
            .get_inner(&ts_uploaded.url, None, Some(&download_dir))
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
        })
        .unwrap();
        let err = bad_client.list(None, 10, 0).await.unwrap_err();
        assert!(err.to_string().contains("401"));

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
