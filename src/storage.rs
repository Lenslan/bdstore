use crate::error::AppError;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex as StdMutex, Weak};
use tokio::fs::{self, File};
use tokio::io::{AsyncWriteExt, BufWriter};
use tokio::sync::Mutex as AsyncMutex;
use uuid::Uuid;

pub const FORMAT_MARKER: &str = ".bdstore-format";
pub const FORMAT_VERSION: u32 = 1;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FileMeta {
    pub hash: String,
    pub filename: String,
    pub size: u64,
    pub mime: String,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct FormatMarker {
    version: u32,
    created_at: String,
}

#[derive(Debug, Clone)]
pub struct StoreOutcome {
    pub meta: FileMeta,
    pub deduplicated: bool,
}

pub fn is_valid_hash(hash: &str) -> bool {
    hash.len() == 64 && hash.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

pub fn validate_hash(hash: &str) -> Result<(), AppError> {
    if is_valid_hash(hash) {
        Ok(())
    } else {
        Err(AppError::InvalidHash(hash.to_string()))
    }
}

pub fn sanitize_filename(raw: &str, hash: &str) -> String {
    let base = raw
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or("")
        .chars()
        .filter(|c| !c.is_control() && *c != '\0')
        .collect::<String>();
    let trimmed = base.trim_matches(|c: char| c.is_whitespace() || c == '.');
    if trimmed.is_empty() {
        let short: String = hash.chars().take(12).collect();
        format!("{short}.bin")
    } else {
        trimmed.chars().take(200).collect()
    }
}

pub fn detect_mime(filename: &str) -> String {
    mime_guess::from_path(filename)
        .first_or_octet_stream()
        .essence_str()
        .to_string()
}

/// Drops the temp file on disk if not explicitly cleaned up.
pub struct TempFileGuard {
    path: Option<PathBuf>,
}

impl TempFileGuard {
    pub fn new(path: PathBuf) -> Self {
        Self { path: Some(path) }
    }

    pub fn path(&self) -> &Path {
        self.path.as_deref().expect("temp path already cleared")
    }

    pub async fn remove(mut self) {
        if let Some(p) = self.path.take() {
            let _ = fs::remove_file(p).await;
        }
    }
}

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        if let Some(p) = self.path.take() {
            let _ = std::fs::remove_file(p);
        }
    }
}

pub struct StagingWriter {
    // Keep `writer` before `guard` so the OS file handle closes before
    // `TempFileGuard::drop` removes the file (required on Windows).
    writer: BufWriter<File>,
    guard: TempFileGuard,
    hasher: Sha256,
    written: u64,
    max_bytes: Option<u64>,
}

pub struct StagedFile {
    pub guard: TempFileGuard,
    pub hash: String,
    pub size: u64,
}

impl StagingWriter {
    pub async fn write_chunk(&mut self, data: &[u8]) -> Result<(), AppError> {
        let next = self.written.saturating_add(data.len() as u64);
        if let Some(limit) = self.max_bytes {
            if next > limit {
                return Err(AppError::PayloadTooLarge(limit));
            }
        }
        self.writer.write_all(data).await?;
        self.hasher.update(data);
        self.written = next;
        Ok(())
    }

    pub async fn finish(mut self) -> Result<StagedFile, AppError> {
        self.writer.flush().await?;
        let file = self.writer.into_inner();
        file.sync_all().await?;
        drop(file);
        let hash = hex::encode(self.hasher.finalize());
        Ok(StagedFile {
            guard: self.guard,
            hash,
            size: self.written,
        })
    }
}

pub struct CasStorage {
    storage_dir: PathBuf,
    staging_dir: PathBuf,
    locks: StdMutex<HashMap<String, Weak<AsyncMutex<()>>>>,
}

impl CasStorage {
    pub fn new(storage_dir: PathBuf, staging_dir: PathBuf) -> Self {
        Self {
            storage_dir,
            staging_dir,
            locks: StdMutex::new(HashMap::new()),
        }
    }

    pub fn storage_dir(&self) -> &Path {
        &self.storage_dir
    }

    pub fn marker_path(&self) -> PathBuf {
        self.storage_dir.join(FORMAT_MARKER)
    }

    pub fn objects_dir(&self) -> PathBuf {
        self.storage_dir.join("objects")
    }

    pub fn shard_dir(&self, hash: &str) -> Result<PathBuf, AppError> {
        validate_hash(hash)?;
        Ok(self.objects_dir().join(&hash[0..2]).join(&hash[2..4]))
    }

    pub fn blob_path(&self, hash: &str) -> Result<PathBuf, AppError> {
        Ok(self.shard_dir(hash)?.join(format!("{hash}.blob")))
    }

    pub fn meta_path(&self, hash: &str) -> Result<PathBuf, AppError> {
        Ok(self.shard_dir(hash)?.join(format!("{hash}.meta.json")))
    }

    pub async fn init_storage(&self) -> Result<(), AppError> {
        fs::create_dir_all(self.objects_dir()).await?;
        let marker = self.marker_path();
        if !fs::try_exists(&marker).await? {
            let content = serde_json::to_vec_pretty(&FormatMarker {
                version: FORMAT_VERSION,
                created_at: Utc::now().to_rfc3339(),
            })
            .map_err(|e| AppError::Internal(e.to_string()))?;
            let tmp = self
                .storage_dir
                .join(format!("{FORMAT_MARKER}.part-{}", Uuid::new_v4()));
            write_atomic_file(&tmp, &marker, &content).await?;
        }
        Ok(())
    }

    pub fn is_mount_ready(&self) -> bool {
        self.marker_path().is_file()
    }

    pub fn ensure_mount_ready(&self) -> Result<(), AppError> {
        if self.is_mount_ready() {
            Ok(())
        } else {
            Err(AppError::MountUnavailable(format!(
                "mount marker {} not found",
                self.marker_path().display()
            )))
        }
    }

    pub async fn prepare_staging_dir(&self) -> Result<(), AppError> {
        fs::create_dir_all(&self.staging_dir).await?;
        let mut entries = fs::read_dir(&self.staging_dir).await?;
        while let Some(entry) = entries.next_entry().await? {
            if entry.file_type().await?.is_file() {
                let _ = fs::remove_file(entry.path()).await;
            }
        }
        Ok(())
    }

    pub async fn begin_staging(&self, max_bytes: Option<u64>) -> Result<StagingWriter, AppError> {
        fs::create_dir_all(&self.staging_dir).await?;
        let path = self.staging_dir.join(format!("{}.tmp", Uuid::new_v4()));
        let file = File::create(&path).await?;
        Ok(StagingWriter {
            writer: BufWriter::with_capacity(64 * 1024, file),
            guard: TempFileGuard::new(path),
            hasher: Sha256::new(),
            written: 0,
            max_bytes,
        })
    }

    fn hash_lock(&self, hash: &str) -> Arc<AsyncMutex<()>> {
        let mut map = self.locks.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = map.get(hash).and_then(Weak::upgrade) {
            return existing;
        }
        if map.len() > 256 {
            map.retain(|_, v| v.strong_count() > 0);
        }
        let lock = Arc::new(AsyncMutex::new(()));
        map.insert(hash.to_string(), Arc::downgrade(&lock));
        lock
    }

    pub async fn commit_staged(
        &self,
        staged: StagedFile,
        raw_filename: &str,
    ) -> Result<StoreOutcome, AppError> {
        self.ensure_mount_ready()?;
        let hash = staged.hash.clone();
        let lock = self.hash_lock(&hash);
        let _permit = lock.lock().await;

        self.ensure_mount_ready()?;
        let shard = self.shard_dir(&hash)?;
        let blob_path = self.blob_path(&hash)?;
        let meta_path = self.meta_path(&hash)?;

        let filename = sanitize_filename(raw_filename, &hash);
        let mime = detect_mime(&filename);

        let blob_present = fs::metadata(&blob_path)
            .await
            .map(|m| m.is_file())
            .unwrap_or(false);

        if blob_present {
            let meta = match self.read_meta(&hash).await {
                Ok(existing) => existing,
                Err(_) => {
                    let recovered = FileMeta {
                        hash: hash.clone(),
                        filename,
                        size: staged.size,
                        mime,
                        created_at: Utc::now().to_rfc3339(),
                    };
                    self.write_meta_atomic(&meta_path, &recovered).await?;
                    recovered
                }
            };
            staged.guard.remove().await;
            return Ok(StoreOutcome {
                meta,
                deduplicated: true,
            });
        }

        fs::create_dir_all(&shard).await?;

        // Copy sequentially into the same FUSE shard dir, sync, then rename.
        let part_blob = shard.join(format!("{hash}.blob.part-{}", Uuid::new_v4()));
        let copy_res: Result<(), AppError> = async {
            let mut src = File::open(staged.guard.path()).await?;
            let mut dst = File::create(&part_blob).await?;
            tokio::io::copy(&mut src, &mut dst).await?;
            dst.sync_all().await?;
            drop(dst);
            fs::rename(&part_blob, &blob_path).await?;
            Ok(())
        }
        .await;

        if let Err(err) = copy_res {
            let _ = fs::remove_file(&part_blob).await;
            return Err(err);
        }

        let meta = FileMeta {
            hash: hash.clone(),
            filename,
            size: staged.size,
            mime,
            created_at: Utc::now().to_rfc3339(),
        };
        self.write_meta_atomic(&meta_path, &meta).await?;
        staged.guard.remove().await;

        Ok(StoreOutcome {
            meta,
            deduplicated: false,
        })
    }

    async fn write_meta_atomic(&self, meta_path: &Path, meta: &FileMeta) -> Result<(), AppError> {
        let bytes = serde_json::to_vec_pretty(meta)
            .map_err(|e| AppError::Internal(format!("serialize meta failed: {e}")))?;
        let parent = meta_path
            .parent()
            .ok_or_else(|| AppError::Internal("meta path has no parent".into()))?;
        let tmp = parent.join(format!("{}.meta.part-{}", meta.hash, Uuid::new_v4()));
        write_atomic_file(&tmp, meta_path, &bytes).await
    }

    pub async fn read_meta(&self, hash: &str) -> Result<FileMeta, AppError> {
        let path = self.meta_path(hash)?;
        let data = fs::read(&path).await.map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                AppError::NotFound(hash.to_string())
            } else {
                AppError::from(e)
            }
        })?;
        serde_json::from_slice(&data)
            .map_err(|e| AppError::Internal(format!("corrupt meta for {hash}: {e}")))
    }

    pub async fn open_blob(&self, hash: &str) -> Result<(File, u64), AppError> {
        let path = self.blob_path(hash)?;
        let file = File::open(&path).await.map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                AppError::NotFound(hash.to_string())
            } else {
                AppError::from(e)
            }
        })?;
        let len = file.metadata().await?.len();
        Ok((file, len))
    }

    pub async fn blob_exists(&self, hash: &str) -> Result<bool, AppError> {
        let path = self.blob_path(hash)?;
        Ok(fs::try_exists(path).await?)
    }

    pub async fn delete(&self, hash: &str) -> Result<bool, AppError> {
        validate_hash(hash)?;
        self.ensure_mount_ready()?;
        let lock = self.hash_lock(hash);
        let _permit = lock.lock().await;
        self.ensure_mount_ready()?;

        let blob = self.blob_path(hash)?;
        let meta = self.meta_path(hash)?;

        let mut existed = false;
        if fs::try_exists(&blob).await? {
            fs::remove_file(&blob).await?;
            existed = true;
        }
        if fs::try_exists(&meta).await? {
            fs::remove_file(&meta).await?;
            existed = true;
        }
        Ok(existed)
    }

    /// Scans `objects/<l1>/<l2>/` for all `.blob` files and loads their `.meta.json`
    /// (or synthesizes metadata from file size and mtime for orphan `.blob` files).
    pub async fn scan_all(&self) -> Result<Vec<FileMeta>, AppError> {
        self.ensure_mount_ready()?;
        let objects = self.objects_dir();
        if !fs::try_exists(&objects).await? {
            return Ok(Vec::new());
        }

        let mut results = Vec::new();
        let mut l1 = fs::read_dir(&objects).await?;
        while let Some(d1) = l1.next_entry().await? {
            if !d1.file_type().await?.is_dir() {
                continue;
            }
            let mut l2 = fs::read_dir(d1.path()).await?;
            while let Some(d2) = l2.next_entry().await? {
                if !d2.file_type().await?.is_dir() {
                    continue;
                }
                let mut files = fs::read_dir(d2.path()).await?;
                while let Some(entry) = files.next_entry().await? {
                    if !entry.file_type().await?.is_file() {
                        continue;
                    }
                    let name = entry.file_name();
                    let Some(name_str) = name.to_str() else {
                        continue;
                    };
                    let Some(hash) = name_str.strip_suffix(".blob") else {
                        continue;
                    };
                    if !is_valid_hash(hash) {
                        continue;
                    }
                    match self.read_meta(hash).await {
                        Ok(meta) => results.push(meta),
                        Err(_) => {
                            let md = entry.metadata().await?;
                            let created_at = md
                                .modified()
                                .ok()
                                .map(DateTime::<Utc>::from)
                                .unwrap_or_else(Utc::now)
                                .to_rfc3339();
                            let filename = format!("{}.bin", &hash[..12]);
                            results.push(FileMeta {
                                hash: hash.to_string(),
                                filename,
                                size: md.len(),
                                mime: "application/octet-stream".to_string(),
                                created_at,
                            });
                        }
                    }
                }
            }
        }
        Ok(results)
    }
}

async fn write_atomic_file(tmp: &Path, dst: &Path, bytes: &[u8]) -> Result<(), AppError> {
    let write_res: Result<(), AppError> = async {
        let mut f = File::create(tmp).await?;
        f.write_all(bytes).await?;
        f.sync_all().await?;
        drop(f);
        fs::rename(tmp, dst).await?;
        Ok(())
    }
    .await;
    if let Err(err) = write_res {
        let _ = fs::remove_file(tmp).await;
        return Err(err);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;
    use tokio::io::AsyncReadExt;

    #[test]
    fn hash_validation_blocks_traversal_and_uppercase() {
        let valid = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08";
        assert!(is_valid_hash(valid));
        assert!(validate_hash(valid).is_ok());

        assert!(!is_valid_hash(&valid.to_uppercase()));
        assert!(matches!(
            validate_hash(&valid.to_uppercase()),
            Err(AppError::InvalidHash(_))
        ));
        assert!(!is_valid_hash("../etc/passwd"));
        assert!(!is_valid_hash("abc"));
        assert!(!is_valid_hash(&format!("{valid}a")));
        assert!(!is_valid_hash(
            "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a0g"
        ));
    }

    #[test]
    fn filename_sanitization_strips_paths_and_handles_empty() {
        let h = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08";
        assert_eq!(sanitize_filename("../../evil/report.pdf", h), "report.pdf");
        assert_eq!(sanitize_filename(r"C:\Users\me\照片.png", h), "照片.png");
        assert_eq!(sanitize_filename("   ...  ", h), "9f86d081884c.bin");
        assert_eq!(sanitize_filename("foo\0bar\nbaz.txt", h), "foobarbaz.txt");
        assert_eq!(sanitize_filename("trailing/slash/", h), "9f86d081884c.bin");

        let long_name = "a".repeat(250);
        assert_eq!(sanitize_filename(&long_name, h).chars().count(), 200);
    }

    #[tokio::test]
    async fn stage_commit_dedup_read_delete_and_mount_guard() {
        let netdisk = TempDir::new().unwrap();
        let local = TempDir::new().unwrap();
        let staging_dir = local.path().join("staging");
        let store = CasStorage::new(netdisk.path().to_path_buf(), staging_dir.clone());

        // Without marker, mount check fails
        assert!(!store.is_mount_ready());
        assert!(matches!(
            store.ensure_mount_ready(),
            Err(AppError::MountUnavailable(_))
        ));

        // prepare_staging_dir creates dir and removes leftover files
        std::fs::create_dir_all(&staging_dir).unwrap();
        std::fs::write(staging_dir.join("stale.tmp"), b"leftover").unwrap();
        store.prepare_staging_dir().await.unwrap();
        assert_eq!(std::fs::read_dir(&staging_dir).unwrap().count(), 0);

        // Commit before init must fail with MountUnavailable and clean staging file
        let mut w_uninit = store.begin_staging(None).await.unwrap();
        w_uninit.write_chunk(b"blocked").await.unwrap();
        let staged_uninit = w_uninit.finish().await.unwrap();
        assert!(matches!(
            store.commit_staged(staged_uninit, "blocked.txt").await,
            Err(AppError::MountUnavailable(_))
        ));
        assert_eq!(std::fs::read_dir(&staging_dir).unwrap().count(), 0);

        // Initialize storage creates objects/ and .bdstore-format marker
        store.init_storage().await.unwrap();
        assert!(store.is_mount_ready());
        let marker_json: serde_json::Value =
            serde_json::from_slice(&std::fs::read(store.marker_path()).unwrap()).unwrap();
        assert_eq!(marker_json["version"], FORMAT_VERSION);
        assert!(marker_json["created_at"].is_string());

        // Upload "hello baidu"
        let mut w = store.begin_staging(None).await.unwrap();
        w.write_chunk(b"hello ").await.unwrap();
        w.write_chunk(b"baidu").await.unwrap();
        let staged = w.finish().await.unwrap();
        let out1 = store.commit_staged(staged, "notes/hello.txt").await.unwrap();
        assert!(!out1.deduplicated);
        assert_eq!(out1.meta.filename, "hello.txt");
        assert_eq!(out1.meta.mime, "text/plain");
        assert_eq!(out1.meta.size, 11);

        // Duplicate upload deduplicates and preserves original filename
        let mut w2 = store.begin_staging(None).await.unwrap();
        w2.write_chunk(b"hello baidu").await.unwrap();
        let staged2 = w2.finish().await.unwrap();
        let out2 = store.commit_staged(staged2, "other.txt").await.unwrap();
        assert!(out2.deduplicated);
        assert_eq!(out2.meta.hash, out1.meta.hash);
        assert_eq!(out2.meta.filename, "hello.txt");

        // Read back blob bytes and meta
        let meta = store.read_meta(&out1.meta.hash).await.unwrap();
        assert_eq!(meta, out1.meta);
        let (mut f, len) = store.open_blob(&out1.meta.hash).await.unwrap();
        assert_eq!(len, 11);
        let mut buf = Vec::new();
        f.read_to_end(&mut buf).await.unwrap();
        assert_eq!(buf, b"hello baidu");
        drop(f);

        // Scan finds the uploaded file
        let scanned = store.scan_all().await.unwrap();
        assert_eq!(scanned.len(), 1);
        assert_eq!(scanned[0], out1.meta);

        // Orphan .blob without .meta.json is synthesized during scan_all
        let orphan_hash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
        let orphan_shard = store.shard_dir(orphan_hash).unwrap();
        std::fs::create_dir_all(&orphan_shard).unwrap();
        std::fs::write(store.blob_path(orphan_hash).unwrap(), b"orphan-data").unwrap();

        let scanned_with_orphan = store.scan_all().await.unwrap();
        assert_eq!(scanned_with_orphan.len(), 2);
        let orphan_meta = scanned_with_orphan
            .iter()
            .find(|m| m.hash == orphan_hash)
            .expect("orphan blob should be returned by scan_all");
        assert_eq!(orphan_meta.filename, "e3b0c44298fc.bin");
        assert_eq!(orphan_meta.size, 11);
        assert_eq!(orphan_meta.mime, "application/octet-stream");
        assert!(DateTime::parse_from_rfc3339(&orphan_meta.created_at).is_ok());

        // Max upload limit enforced and staging temp cleaned up on drop
        let mut w3 = store.begin_staging(Some(4)).await.unwrap();
        let err = w3.write_chunk(b"12345").await.unwrap_err();
        assert!(matches!(err, AppError::PayloadTooLarge(4)));
        drop(w3);
        let remaining: Vec<_> = std::fs::read_dir(&staging_dir).unwrap().collect();
        assert!(remaining.is_empty());

        // Dedup recovers missing .meta.json atomically
        std::fs::remove_file(store.meta_path(&out1.meta.hash).unwrap()).unwrap();
        let mut w_rec = store.begin_staging(None).await.unwrap();
        w_rec.write_chunk(b"hello baidu").await.unwrap();
        let staged_rec = w_rec.finish().await.unwrap();
        let out_rec = store
            .commit_staged(staged_rec, "recovered.txt")
            .await
            .unwrap();
        assert!(out_rec.deduplicated);
        assert_eq!(out_rec.meta.filename, "recovered.txt");
        assert_eq!(store.read_meta(&out1.meta.hash).await.unwrap(), out_rec.meta);

        // Delete removes blob and meta; second delete returns false; NotFound on read
        assert!(store.delete(&out1.meta.hash).await.unwrap());
        assert!(!store.delete(&out1.meta.hash).await.unwrap());
        assert!(!store.blob_exists(&out1.meta.hash).await.unwrap());
        assert!(matches!(
            store.read_meta(&out1.meta.hash).await,
            Err(AppError::NotFound(_))
        ));
        assert!(matches!(
            store.open_blob(&out1.meta.hash).await,
            Err(AppError::NotFound(_))
        ));
    }
}
