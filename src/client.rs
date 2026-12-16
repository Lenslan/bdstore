use crate::config::ResolvedClientConfig;
use crate::error::AppError;
use crate::server::api::{DeleteResponse, FileResponse, ListResponse, ReindexResponse};
use crate::server::files::encode_url_filename;
use crate::storage::{is_valid_hash, sanitize_filename};
use futures_util::StreamExt;
use indicatif::{ProgressBar, ProgressDrawTarget, ProgressStyle};
use percent_encoding::percent_decode_str;
use reqwest::header::{CONTENT_DISPOSITION, CONTENT_LENGTH};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::fs::File;
use tokio::io::{AsyncWriteExt, BufWriter};
use tokio_util::io::ReaderStream;

const STREAM_CHUNK_SIZE: usize = 64 * 1024;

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

fn is_loopback_server(server: &str) -> bool {
    reqwest::Url::parse(server)
        .ok()
        .and_then(|u| u.host_str().map(str::to_ascii_lowercase))
        .is_some_and(|h| matches!(h.as_str(), "localhost" | "127.0.0.1" | "::1" | "[::1]"))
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

        let mut builder = reqwest::Client::builder()
            .user_agent(concat!("bdstore/", env!("CARGO_PKG_VERSION")))
            .connect_timeout(Duration::from_secs(30));
        if is_loopback_server(&server) {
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
        let body = resp.text().await.unwrap_or_default();
        let trimmed = body.trim();
        let detail = if trimmed.is_empty() {
            format!("HTTP {status}")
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
        let hash = extract_hash(hash_or_url)?;
        let url = format!("{}/f/{hash}?download=1", self.server);
        let resp = self
            .http
            .get(&url)
            .send()
            .await
            .map_err(|e| AppError::Internal(format!("download request failed: {e}")))?;
        let resp = Self::check_response(resp).await?;

        let dest = match output {
            Some(path) => path,
            None => {
                let raw_name = resp
                    .headers()
                    .get(CONTENT_DISPOSITION)
                    .and_then(|v| v.to_str().ok())
                    .and_then(parse_filename_from_cd)
                    .unwrap_or_else(|| format!("{}.bin", &hash[..12]));
                PathBuf::from(sanitize_filename(&raw_name, &hash))
            }
        };

        let pb = make_progress_bar(resp.content_length(), "Downloading");
        let file = File::create(&dest).await?;
        let mut writer = BufWriter::with_capacity(STREAM_CHUNK_SIZE, file);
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

        // Put a file with UTF-8 override name
        let src_path = dir.path().join("sample.txt");
        let payload = b"hello bdstore client streaming roundtrip";
        std::fs::write(&src_path, payload).unwrap();

        let uploaded = client.put(&src_path, Some("架构图.txt")).await.unwrap();
        assert_eq!(uploaded.filename, "架构图.txt");
        assert_eq!(uploaded.size, payload.len() as u64);
        assert_eq!(uploaded.deduplicated, Some(false));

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
}
