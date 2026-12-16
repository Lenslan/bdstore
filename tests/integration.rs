use bdstore::client::parse_filename_from_cd;
use bdstore::config::ServeConfig;
use bdstore::server::api::{
    DeleteResponse, FileResponse, HealthResponse, ListResponse, StatusResponse,
};
use bdstore::server::{build_router, init_app_state};
use bdstore::storage::FORMAT_MARKER;
use reqwest::header::{
    ACCEPT_RANGES, AUTHORIZATION, CACHE_CONTROL, CONTENT_DISPOSITION, CONTENT_LENGTH,
    CONTENT_RANGE, CONTENT_SECURITY_POLICY, ETAG, IF_NONE_MATCH, RANGE, X_CONTENT_TYPE_OPTIONS,
};
use reqwest::multipart::{Form, Part};
use reqwest::StatusCode;
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

struct TestServer {
    base_url: String,
    shutdown_tx: Option<oneshot::Sender<()>>,
    handle: Option<JoinHandle<()>>,
}

impl TestServer {
    async fn start(
        storage_dir: PathBuf,
        data_dir: PathBuf,
        init: bool,
        token: Option<String>,
        max_upload_bytes: Option<u64>,
    ) -> Self {
        let cfg = ServeConfig {
            listen: "127.0.0.1:0".into(),
            storage_dir,
            data_dir,
            public_url: None,
            token,
            init,
            max_upload_bytes,
        };
        let state = init_app_state(&cfg)
            .await
            .expect("failed to initialize app state");
        let app = build_router(state);

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("failed to bind ephemeral loopback port");
        let addr = listener.local_addr().expect("failed to read local addr");
        let (tx, rx) = oneshot::channel::<()>();

        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    let _ = rx.await;
                })
                .await;
        });

        Self {
            base_url: format!("http://{addr}"),
            shutdown_tx: Some(tx),
            handle: Some(handle),
        }
    }

    fn url(&self, path: &str) -> String {
        format!("{}{}", self.base_url, path)
    }

    async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.handle.take() {
            let _ = handle.await;
        }
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}

fn http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .build()
        .expect("failed to build reqwest client")
}

fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn count_files_recursive(dir: &Path) -> usize {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    let mut count = 0;
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            count += count_files_recursive(&path);
        } else if path.is_file() {
            count += 1;
        }
    }
    count
}

async fn wait_for_reindex_idle(
    client: &reqwest::Client,
    server: &TestServer,
    expected_files: Option<u64>,
) -> StatusResponse {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let status: StatusResponse = client
            .get(server.url("/api/status"))
            .send()
            .await
            .expect("GET /api/status failed")
            .error_for_status()
            .expect("GET /api/status returned error status")
            .json()
            .await
            .expect("invalid StatusResponse JSON");

        let count_ok = expected_files.is_none_or(|n| status.indexed_files == n);
        if !status.reindexing && count_ok {
            return status;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for reindex idle (expected={expected_files:?}): last status={status:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test]
async fn test_upload_dedup_download_range_etag_and_delete() {
    let storage_dir = TempDir::new().unwrap();
    let data_dir = TempDir::new().unwrap();
    let server = TestServer::start(
        storage_dir.path().to_path_buf(),
        data_dir.path().to_path_buf(),
        true,
        None,
        None,
    )
    .await;
    let client = http_client();

    let payload = b"0123456789abcdef";
    let expected_hash = sha256_hex(payload);

    // 1. Multipart upload with UTF-8 filename -> 201 Created
    let form = Form::new().part(
        "file",
        Part::bytes(payload.to_vec()).file_name("架构图.txt"),
    );
    let upload_resp = client
        .post(server.url("/api/files"))
        .multipart(form)
        .send()
        .await
        .unwrap();
    assert_eq!(upload_resp.status(), StatusCode::CREATED);
    let uploaded: FileResponse = upload_resp.json().await.unwrap();
    assert_eq!(uploaded.deduplicated, Some(false));
    assert_eq!(uploaded.hash, expected_hash);
    assert_eq!(uploaded.filename, "架构图.txt");
    assert_eq!(uploaded.size, payload.len() as u64);
    assert_eq!(
        uploaded.short_url,
        server.url(&format!("/f/{expected_hash}"))
    );
    assert_eq!(
        uploaded.url,
        server.url(&format!(
            "/f/{expected_hash}/%E6%9E%B6%E6%9E%84%E5%9B%BE.txt"
        ))
    );

    // Verify actual .blob and .meta.json on disk under objects/<h[0..2]>/<h[2..4]>/
    let shard_dir = storage_dir
        .path()
        .join("objects")
        .join(&expected_hash[0..2])
        .join(&expected_hash[2..4]);
    let blob_path = shard_dir.join(format!("{expected_hash}.blob"));
    let meta_path = shard_dir.join(format!("{expected_hash}.meta.json"));
    assert!(blob_path.is_file(), "expected blob at {}", blob_path.display());
    assert!(meta_path.is_file(), "expected meta at {}", meta_path.display());
    assert_eq!(std::fs::read(&blob_path).unwrap(), payload);

    // 2. Raw upload with identical bytes and different X-Filename -> 200 OK deduplicated
    let dedup_resp = client
        .put(server.url("/api/files/raw"))
        .header("X-Filename", "different-name.txt")
        .body(payload.to_vec())
        .send()
        .await
        .unwrap();
    assert_eq!(dedup_resp.status(), StatusCode::OK);
    let deduped: FileResponse = dedup_resp.json().await.unwrap();
    assert_eq!(deduped.deduplicated, Some(true));
    assert_eq!(deduped.hash, expected_hash);
    assert_eq!(deduped.filename, "架构图.txt");

    // 3. Direct downloads via /f/{hash} and /f/{hash}/any-alias.txt
    let expected_etag = format!("\"{expected_hash}\"");
    for path in [
        format!("/f/{expected_hash}"),
        format!("/f/{expected_hash}/any-alias.txt"),
    ] {
        let resp = client.get(server.url(&path)).send().await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "GET {path} failed");
        assert_eq!(resp.headers().get(ETAG).unwrap(), expected_etag.as_str());
        assert_eq!(
            resp.headers().get(CACHE_CONTROL).unwrap(),
            "public, max-age=31536000, immutable"
        );
        assert_eq!(resp.headers().get(ACCEPT_RANGES).unwrap(), "bytes");
        assert_eq!(
            resp.headers().get(X_CONTENT_TYPE_OPTIONS).unwrap(),
            "nosniff"
        );
        assert_eq!(
            resp.headers().get(CONTENT_SECURITY_POLICY).unwrap(),
            "sandbox"
        );
        assert_eq!(resp.bytes().await.unwrap().as_ref(), payload);
    }

    // 4. ?download=1 forces attachment Content-Disposition
    let dl_resp = client
        .get(server.url(&format!("/f/{expected_hash}?download=1")))
        .send()
        .await
        .unwrap();
    assert_eq!(dl_resp.status(), StatusCode::OK);
    let cd = dl_resp
        .headers()
        .get(CONTENT_DISPOSITION)
        .unwrap()
        .to_str()
        .unwrap();
    assert!(
        cd.starts_with("attachment"),
        "expected attachment Content-Disposition, got {cd}"
    );
    assert_eq!(parse_filename_from_cd(cd).as_deref(), Some("架构图.txt"));
    assert_eq!(dl_resp.bytes().await.unwrap().as_ref(), payload);

    // 5. HEAD /f/{hash} -> 200 OK, empty body, matching Content-Length
    let head_resp = client
        .head(server.url(&format!("/f/{expected_hash}")))
        .send()
        .await
        .unwrap();
    assert_eq!(head_resp.status(), StatusCode::OK);
    assert_eq!(
        head_resp.headers().get(CONTENT_LENGTH).unwrap(),
        &payload.len().to_string()
    );
    assert!(head_resp.bytes().await.unwrap().is_empty());

    // 6. Range: bytes=2-5 -> 206 Partial Content
    let range_resp = client
        .get(server.url(&format!("/f/{expected_hash}")))
        .header(RANGE, "bytes=2-5")
        .send()
        .await
        .unwrap();
    assert_eq!(range_resp.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        range_resp.headers().get(CONTENT_RANGE).unwrap(),
        &format!("bytes 2-5/{}", payload.len())
    );
    assert_eq!(range_resp.headers().get(CONTENT_LENGTH).unwrap(), "4");
    assert_eq!(range_resp.bytes().await.unwrap().as_ref(), &payload[2..=5]);

    // 7. Range: bytes=999-1000 -> 416 Range Not Satisfiable
    let oob_resp = client
        .get(server.url(&format!("/f/{expected_hash}")))
        .header(RANGE, "bytes=999-1000")
        .send()
        .await
        .unwrap();
    assert_eq!(oob_resp.status(), StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(
        oob_resp.headers().get(CONTENT_RANGE).unwrap(),
        &format!("bytes */{}", payload.len())
    );

    // 8. If-None-Match: "<hash>" -> 304 Not Modified
    let not_mod = client
        .get(server.url(&format!("/f/{expected_hash}")))
        .header(IF_NONE_MATCH, expected_etag.as_str())
        .send()
        .await
        .unwrap();
    assert_eq!(not_mod.status(), StatusCode::NOT_MODIFIED);
    assert!(not_mod.bytes().await.unwrap().is_empty());

    // 9. List with search query and get file metadata
    let list_resp = client
        .get(server.url("/api/files"))
        .query(&[("q", "架构图")])
        .send()
        .await
        .unwrap();
    assert_eq!(list_resp.status(), StatusCode::OK);
    let listed: ListResponse = list_resp.json().await.unwrap();
    assert_eq!(listed.total, 1);
    assert_eq!(listed.items.len(), 1);
    assert_eq!(listed.items[0].hash, expected_hash);
    assert_eq!(listed.items[0].filename, "架构图.txt");

    let meta_resp = client
        .get(server.url(&format!("/api/files/{expected_hash}")))
        .send()
        .await
        .unwrap();
    assert_eq!(meta_resp.status(), StatusCode::OK);
    let meta: FileResponse = meta_resp.json().await.unwrap();
    assert_eq!(meta.hash, expected_hash);
    assert_eq!(meta.filename, "架构图.txt");
    assert_eq!(meta.size, payload.len() as u64);

    // 10. Delete -> 200 OK; second delete -> 404; GET /f/{hash} -> 404; list -> total 0
    let del_resp = client
        .delete(server.url(&format!("/api/files/{expected_hash}")))
        .send()
        .await
        .unwrap();
    assert_eq!(del_resp.status(), StatusCode::OK);
    let deleted: DeleteResponse = del_resp.json().await.unwrap();
    assert!(deleted.deleted);
    assert_eq!(deleted.hash, expected_hash);

    let del_again = client
        .delete(server.url(&format!("/api/files/{expected_hash}")))
        .send()
        .await
        .unwrap();
    assert_eq!(del_again.status(), StatusCode::NOT_FOUND);

    let missing_file = client
        .get(server.url(&format!("/f/{expected_hash}")))
        .send()
        .await
        .unwrap();
    assert_eq!(missing_file.status(), StatusCode::NOT_FOUND);

    let empty_list: ListResponse = client
        .get(server.url("/api/files"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(empty_list.total, 0);
    assert!(empty_list.items.is_empty());

    server.shutdown().await;
}

#[tokio::test]
async fn test_token_auth_protects_api_but_allows_direct_links() {
    let storage_dir = TempDir::new().unwrap();
    let data_dir = TempDir::new().unwrap();
    let server = TestServer::start(
        storage_dir.path().to_path_buf(),
        data_dir.path().to_path_buf(),
        true,
        Some("topsecret".into()),
        None,
    )
    .await;
    let client = http_client();

    // Missing token -> 401 on all protected API endpoints
    assert_eq!(
        client
            .get(server.url("/api/files"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        client
            .get(server.url("/api/status"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        client
            .put(server.url("/api/files/raw"))
            .body("unauth")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        client
            .post(server.url("/api/reindex"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );

    // Wrong token -> 401 on all protected API endpoints
    assert_eq!(
        client
            .get(server.url("/api/files"))
            .header(AUTHORIZATION, "Bearer wrongsecret")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        client
            .get(server.url("/api/status"))
            .header(AUTHORIZATION, "Bearer wrongsecret")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        client
            .put(server.url("/api/files/raw"))
            .header(AUTHORIZATION, "Bearer wrongsecret")
            .body("wrong-token")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        client
            .post(server.url("/api/reindex"))
            .header(AUTHORIZATION, "Bearer wrongsecret")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );

    // Valid token -> 201 Created
    let payload = b"public-direct-link-payload";
    let upload_resp = client
        .put(server.url("/api/files/raw"))
        .header(AUTHORIZATION, "Bearer topsecret")
        .header("X-Filename", "shared.txt")
        .body(payload.to_vec())
        .send()
        .await
        .unwrap();
    assert_eq!(upload_resp.status(), StatusCode::CREATED);
    let uploaded: FileResponse = upload_resp.json().await.unwrap();

    // Direct link, /healthz, and / require NO Authorization header
    let direct_resp = client
        .get(server.url(&format!("/f/{}", uploaded.hash)))
        .send()
        .await
        .unwrap();
    assert_eq!(direct_resp.status(), StatusCode::OK);
    assert_eq!(direct_resp.bytes().await.unwrap().as_ref(), payload);

    let health_resp = client.get(server.url("/healthz")).send().await.unwrap();
    assert_eq!(health_resp.status(), StatusCode::OK);

    let ui_resp = client.get(server.url("/")).send().await.unwrap();
    assert_eq!(ui_resp.status(), StatusCode::OK);
    assert!(ui_resp.text().await.unwrap().contains("bdstore"));

    server.shutdown().await;
}

#[tokio::test]
async fn test_disaster_recovery_after_deleting_local_sqlite() {
    let storage_dir = TempDir::new().unwrap();
    let data_dir_1 = TempDir::new().unwrap();
    let client = http_client();

    // Boot server #1 and upload 2 distinct files
    let server1 = TestServer::start(
        storage_dir.path().to_path_buf(),
        data_dir_1.path().to_path_buf(),
        true,
        None,
        None,
    )
    .await;

    let bytes1 = b"disaster-recovery-file-one";
    let form1 = Form::new().part(
        "file",
        Part::bytes(bytes1.to_vec()).file_name("report-alpha.txt"),
    );
    let file1: FileResponse = client
        .post(server1.url("/api/files"))
        .multipart(form1)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let bytes2 = b"disaster-recovery-file-two-binary-data";
    let form2 = Form::new().part(
        "file",
        Part::bytes(bytes2.to_vec()).file_name("备份-beta.bin"),
    );
    let file2: FileResponse = client
        .post(server1.url("/api/files"))
        .multipart(form2)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    // Ensure startup background reindex has completed before shutting down server #1
    wait_for_reindex_idle(&client, &server1, Some(2)).await;
    server1.shutdown().await;

    // Delete <data_dir_1>/index.db (and -wal/-shm if present) completely
    for name in ["index.db", "index.db-wal", "index.db-shm"] {
        let p = data_dir_1.path().join(name);
        if p.exists() {
            std::fs::remove_file(&p)
                .unwrap_or_else(|e| panic!("failed to remove {}: {e}", p.display()));
        }
    }
    assert!(!data_dir_1.path().join("index.db").exists());

    // Boot server #2 against the SAME storage_dir and a fresh data_dir (init: false)
    let data_dir_2 = TempDir::new().unwrap();
    let server2 = TestServer::start(
        storage_dir.path().to_path_buf(),
        data_dir_2.path().to_path_buf(),
        false,
        None,
        None,
    )
    .await;

    // IMMEDIATELY download both files via /f/{hash} and verify exact bytes & original filenames
    for (hash, expected_bytes, expected_name) in [
        (&file1.hash, bytes1.as_slice(), "report-alpha.txt"),
        (&file2.hash, bytes2.as_slice(), "备份-beta.bin"),
    ] {
        let resp = client
            .get(server2.url(&format!("/f/{hash}")))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let cd = resp
            .headers()
            .get(CONTENT_DISPOSITION)
            .unwrap()
            .to_str()
            .unwrap();
        assert_eq!(parse_filename_from_cd(cd).as_deref(), Some(expected_name));
        assert_eq!(resp.bytes().await.unwrap().as_ref(), expected_bytes);
    }

    // Poll /api/status until background reindex finishes with both files indexed
    let status = wait_for_reindex_idle(&client, &server2, Some(2)).await;
    assert!(!status.reindexing);
    assert_eq!(status.indexed_files, 2);

    // Verify GET /api/files returns both files accurately
    let listed: ListResponse = client
        .get(server2.url("/api/files"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(listed.total, 2);
    assert_eq!(listed.items.len(), 2);
    let found1 = listed
        .items
        .iter()
        .find(|item| item.hash == file1.hash)
        .expect("file1 missing from rebuilt index");
    assert_eq!(found1.filename, "report-alpha.txt");
    assert_eq!(found1.size, bytes1.len() as u64);

    let found2 = listed
        .items
        .iter()
        .find(|item| item.hash == file2.hash)
        .expect("file2 missing from rebuilt index");
    assert_eq!(found2.filename, "备份-beta.bin");
    assert_eq!(found2.size, bytes2.len() as u64);

    server2.shutdown().await;
}

#[tokio::test]
async fn test_unmount_protection_blocks_writes_with_503() {
    let storage_dir = TempDir::new().unwrap();
    let data_dir = TempDir::new().unwrap();
    let server = TestServer::start(
        storage_dir.path().to_path_buf(),
        data_dir.path().to_path_buf(),
        true,
        None,
        None,
    )
    .await;
    let client = http_client();

    wait_for_reindex_idle(&client, &server, Some(0)).await;

    // Healthy mount -> /healthz returns 200 OK with mount_ok: true
    let health_ok = client.get(server.url("/healthz")).send().await.unwrap();
    assert_eq!(health_ok.status(), StatusCode::OK);
    let body_ok: HealthResponse = health_ok.json().await.unwrap();
    assert!(body_ok.mount_ok);
    assert_eq!(body_ok.status, "ok");

    // Remove .bdstore-format to simulate CloudDrive2 FUSE mount drop
    let marker_path = storage_dir.path().join(FORMAT_MARKER);
    std::fs::remove_file(&marker_path).unwrap();

    // /healthz -> 503 with mount_ok: false
    let health_down = client.get(server.url("/healthz")).send().await.unwrap();
    assert_eq!(health_down.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body_down: HealthResponse = health_down.json().await.unwrap();
    assert!(!body_down.mount_ok);

    // PUT /api/files/raw -> 503 with error == "mount_unavailable"
    let raw_resp = client
        .put(server.url("/api/files/raw"))
        .header("X-Filename", "blocked-raw.txt")
        .body("should not be written")
        .send()
        .await
        .unwrap();
    assert_eq!(raw_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    let raw_err: serde_json::Value = raw_resp.json().await.unwrap();
    assert_eq!(raw_err["error"], "mount_unavailable");

    // POST /api/files -> 503 with error == "mount_unavailable"
    let form = Form::new().part(
        "file",
        Part::bytes(b"should not be written".to_vec()).file_name("blocked-mp.txt"),
    );
    let mp_resp = client
        .post(server.url("/api/files"))
        .multipart(form)
        .send()
        .await
        .unwrap();
    assert_eq!(mp_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    let mp_err: serde_json::Value = mp_resp.json().await.unwrap();
    assert_eq!(mp_err["error"], "mount_unavailable");

    // Verify NO files were written into objects/
    assert_eq!(count_files_recursive(&storage_dir.path().join("objects")), 0);

    // POST /api/reindex -> 503 with error == "mount_unavailable"
    let reindex_resp = client.post(server.url("/api/reindex")).send().await.unwrap();
    assert_eq!(reindex_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    let reindex_err: serde_json::Value = reindex_resp.json().await.unwrap();
    assert_eq!(reindex_err["error"], "mount_unavailable");

    // Re-create .bdstore-format to simulate mount recovery without server restart
    std::fs::write(
        &marker_path,
        r#"{"version":1,"created_at":"2026-12-17T00:00:00Z"}"#,
    )
    .unwrap();

    // /healthz returns 200 OK and uploads succeed immediately
    let health_recovered = client.get(server.url("/healthz")).send().await.unwrap();
    assert_eq!(health_recovered.status(), StatusCode::OK);
    let body_recovered: HealthResponse = health_recovered.json().await.unwrap();
    assert!(body_recovered.mount_ok);

    let payload = b"recovered-upload-bytes";
    let upload_after = client
        .put(server.url("/api/files/raw"))
        .header("X-Filename", "recovered.txt")
        .body(payload.to_vec())
        .send()
        .await
        .unwrap();
    assert_eq!(upload_after.status(), StatusCode::CREATED);
    let uploaded: FileResponse = upload_after.json().await.unwrap();

    let fetched = client
        .get(server.url(&format!("/f/{}", uploaded.hash)))
        .send()
        .await
        .unwrap();
    assert_eq!(fetched.status(), StatusCode::OK);
    assert_eq!(fetched.bytes().await.unwrap().as_ref(), payload);

    server.shutdown().await;
}

#[tokio::test]
async fn test_max_upload_bytes_and_invalid_inputs() {
    let storage_dir = TempDir::new().unwrap();
    let data_dir = TempDir::new().unwrap();
    let server = TestServer::start(
        storage_dir.path().to_path_buf(),
        data_dir.path().to_path_buf(),
        true,
        None,
        Some(16),
    )
    .await;
    let client = http_client();
    let staging_dir = data_dir.path().join("staging");

    // Exactly 16 bytes -> 201 Created
    let ok_resp = client
        .put(server.url("/api/files/raw"))
        .header("X-Filename", "exact16.bin")
        .body(vec![b'a'; 16])
        .send()
        .await
        .unwrap();
    assert_eq!(ok_resp.status(), StatusCode::CREATED);
    let ok_file: FileResponse = ok_resp.json().await.unwrap();
    assert_eq!(ok_file.size, 16);

    // 17 bytes via raw -> 413 Payload Too Large and 0 leftover staging files
    let raw_over = client
        .put(server.url("/api/files/raw"))
        .header("X-Filename", "over17.bin")
        .body(vec![b'b'; 17])
        .send()
        .await
        .unwrap();
    assert_eq!(raw_over.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let raw_over_err: serde_json::Value = raw_over.json().await.unwrap();
    assert_eq!(raw_over_err["error"], "payload_too_large");
    assert_eq!(count_files_recursive(&staging_dir), 0);

    // 17 bytes via multipart -> 413 Payload Too Large and 0 leftover staging files
    let form_over = Form::new().part(
        "file",
        Part::bytes(vec![b'c'; 17]).file_name("over17-mp.bin"),
    );
    let mp_over = client
        .post(server.url("/api/files"))
        .multipart(form_over)
        .send()
        .await
        .unwrap();
    assert_eq!(mp_over.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let mp_over_err: serde_json::Value = mp_over.json().await.unwrap();
    assert_eq!(mp_over_err["error"], "payload_too_large");
    assert_eq!(count_files_recursive(&staging_dir), 0);

    // Invalid hash -> 400 Bad Request
    let bad_hash = client
        .get(server.url("/f/not-a-valid-hash"))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_hash.status(), StatusCode::BAD_REQUEST);
    let bad_hash_err: serde_json::Value = bad_hash.json().await.unwrap();
    assert_eq!(bad_hash_err["error"], "invalid_hash");

    // Multipart without `file` field -> 400 Bad Request
    let bad_form = Form::new().text("other", "no file here");
    let no_file = client
        .post(server.url("/api/files"))
        .multipart(bad_form)
        .send()
        .await
        .unwrap();
    assert_eq!(no_file.status(), StatusCode::BAD_REQUEST);
    let no_file_err: serde_json::Value = no_file.json().await.unwrap();
    assert_eq!(no_file_err["error"], "bad_request");

    server.shutdown().await;
}
