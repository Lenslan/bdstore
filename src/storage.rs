use crate::config::{DEFAULT_FUSE_TIMEOUT_SECS, DEFAULT_FUSE_WORKERS};
use crate::error::AppError;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures_util::{stream, Stream, StreamExt};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex as StdMutex, Weak};
use std::time::{Duration, Instant, SystemTime};
use tokio::fs::{self, File};
use tokio::io::{AsyncWriteExt, BufWriter};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard, Semaphore};
use uuid::Uuid;

pub const FORMAT_MARKER: &str = ".bdstore-format";
pub const FORMAT_VERSION: u32 = 1;

const FUSE_QUEUE_CAPACITY: usize = 128;
const FUSE_PROBE_THREADS: usize = 2;
const FUSE_PROBE_QUEUE_CAPACITY: usize = 16;
const FUSE_PROBE_MAX_TIMEOUT: Duration = Duration::from_secs(3);
const FUSE_CLOSE_THREADS: usize = 8;
const FUSE_CLOSE_WARN_THRESHOLD: usize = 64;
const FUSE_CLOSE_MAX_PENDING: usize = 256;
const FUSE_TEMP_REMOVE_TIMEOUT: Duration = Duration::from_secs(3);
const SCAN_WORKER_THREADS: usize = 6;
const SCAN_QUEUE_CAPACITY: usize = 32;
const SCAN_SHARD_CONCURRENCY: usize = 6;
const SCAN_META_BATCH_SIZE: usize = 8;
const SCAN_RETRY_ATTEMPTS: usize = 5;
const STALE_PART_AGE: Duration = Duration::from_secs(3600);
const COPY_CHUNK_SIZE: usize = 256 * 1024;
const COMMIT_BATCH_BYTES: usize = 4 * 1024 * 1024;
const SYNC_PART_TIMEOUT_MIN: Duration = Duration::from_secs(180);
const SYNC_PART_TIMEOUT_MAX: Duration = Duration::from_secs(7200);
const DISK_FREE_CHECK_INTERVAL_BYTES: u64 = 4 * 1024 * 1024;
const FUSE_RETRY_ATTEMPTS: usize = 3;

fn compute_sync_part_timeout(base_timeout: Duration, size: u64) -> Duration {
    // Allow ~2s per MiB (~512 KiB/s) for CloudDrive2 FUSE deferred flush on fsync/close,
    // floored at max(base_timeout, 180s) and capped at 7200s.
    let scaled = SYNC_PART_TIMEOUT_MIN
        .saturating_add(Duration::from_secs(size / (512 * 1024)))
        .min(SYNC_PART_TIMEOUT_MAX);
    base_timeout.max(scaled)
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FileMeta {
    pub hash: String,
    pub filename: String,
    pub size: u64,
    pub mime: String,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize)]
struct FormatMarker {
    version: u32,
    created_at: String,
}

enum MetaReadOutcome {
    Found(FileMeta),
    Missing,
    Corrupt(String),
}

#[derive(Debug, Clone)]
pub struct StoreOutcome {
    pub meta: FileMeta,
    pub deduplicated: bool,
}

/// Exclusive process lock guarding `--data-dir` against accidental multi-instance corruption.
pub struct DataDirLock {
    _file: std::fs::File,
}

impl DataDirLock {
    pub fn acquire(data_dir: &Path) -> Result<Self, AppError> {
        std::fs::create_dir_all(data_dir)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(data_dir, std::fs::Permissions::from_mode(0o700));
        }
        let lock_path = data_dir.join(".bdstore.lock");
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)?;
        match file.try_lock() {
            Ok(()) => Ok(Self { _file: file }),
            Err(std::fs::TryLockError::WouldBlock) => Err(AppError::Conflict(format!(
                "another bdstore instance is already using data directory {}",
                data_dir.display()
            ))),
            Err(std::fs::TryLockError::Error(err)) => Err(AppError::from(err)),
        }
    }
}

/// Per-hash async mutex guard used to serialize storage and index mutations for the same hash.
///
/// Mutating FUSE operations temporarily move `permit` into the FUSE worker closure so that if an
/// operation times out while still executing on an OS thread, no subsequent request for the same
/// hash can acquire the lock until the in-flight syscall finishes.
pub struct HashLockGuard {
    hash: String,
    permit: Option<OwnedMutexGuard<()>>,
}

impl HashLockGuard {
    pub fn hash(&self) -> &str {
        &self.hash
    }

    fn take_permit(&mut self) -> Result<OwnedMutexGuard<()>, AppError> {
        self.permit.take().ok_or_else(|| {
            AppError::Internal("hash lock permit already consumed by timed-out operation".into())
        })
    }

    fn restore_permit(&mut self, permit: OwnedMutexGuard<()>) {
        self.permit = Some(permit);
    }
}

type FuseJob = Box<dyn FnOnce() + Send + 'static>;

/// Dedicated non-blocking OS thread pool for closing FUSE file descriptors and removing
/// abandoned `.part-*` files. Uses an unbounded channel so enqueuing from `Drop` on a Tokio
/// worker thread NEVER fails with `Full`, NEVER blocks, and NEVER drops a FUSE `File` inline.
pub struct FuseCloser {
    tx: StdMutex<Option<mpsc::Sender<FuseJob>>>,
    pending: Arc<AtomicUsize>,
}

impl FuseCloser {
    fn try_new(workers: usize) -> Result<Arc<Self>, AppError> {
        let (tx, rx) = mpsc::channel::<FuseJob>();
        let rx = Arc::new(StdMutex::new(rx));
        let pending = Arc::new(AtomicUsize::new(0));
        let mut spawned = 0usize;
        let mut last_err = None;

        for idx in 0..workers.max(1) {
            let rx = Arc::clone(&rx);
            let pending_c = Arc::clone(&pending);
            match std::thread::Builder::new()
                .name(format!("bdstore-close-{idx}"))
                .spawn(move || loop {
                    let job = {
                        let guard = rx.lock().unwrap_or_else(|e| e.into_inner());
                        guard.recv()
                    };
                    match job {
                        Ok(f) => {
                            if std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)).is_err() {
                                tracing::error!(
                                    worker = idx,
                                    "FUSE closer job panicked; worker thread preserved"
                                );
                            }
                            pending_c.fetch_sub(1, Ordering::AcqRel);
                        }
                        Err(_) => break,
                    }
                }) {
                Ok(_) => spawned += 1,
                Err(err) => {
                    tracing::error!(worker = idx, error = %err, "failed to spawn FUSE closer thread");
                    last_err = Some(err);
                }
            }
        }
        if spawned == 0 {
            let detail = last_err
                .map(|e| e.to_string())
                .unwrap_or_else(|| "unknown error".into());
            return Err(AppError::Internal(format!(
                "failed to spawn any bdstore-close worker thread: {detail}"
            )));
        }

        Ok(Arc::new(Self {
            tx: StdMutex::new(Some(tx)),
            pending,
        }))
    }

    fn is_overloaded(&self) -> bool {
        self.pending.load(Ordering::Acquire) >= FUSE_CLOSE_MAX_PENDING
    }

    fn pending_count(&self) -> usize {
        self.pending.load(Ordering::Acquire)
    }

    fn enqueue(&self, f: impl FnOnce() + Send + 'static) {
        let sender = {
            let guard = self.tx.lock().unwrap_or_else(|e| e.into_inner());
            guard.clone()
        };
        // Drop mutex BEFORE sending/dropping any job if disconnected.
        if let Some(tx) = sender {
            let queued = self.pending.fetch_add(1, Ordering::AcqRel) + 1;
            if queued == FUSE_CLOSE_WARN_THRESHOLD || queued % 256 == 0 {
                tracing::warn!(
                    pending_closes = queued,
                    "FUSE close/cleanup queue is backing up; storage mount may be stalled"
                );
            }
            if tx.send(Box::new(f)).is_err() {
                self.pending.fetch_sub(1, Ordering::AcqRel);
            }
        }
    }

    async fn run_bounded(&self, max_wait: Duration, f: impl FnOnce() + Send + 'static) {
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        self.enqueue(move || {
            f();
            let _ = tx.send(());
        });
        let _ = tokio::time::timeout(max_wait, rx).await;
    }
}

impl Drop for FuseCloser {
    fn drop(&mut self) {
        let mut guard = self.tx.lock().unwrap_or_else(|e| e.into_inner());
        let _ = guard.take();
    }
}

/// Dedicated bounded OS thread pool for all FUSE storage syscalls.
///
/// Isolates potentially blocking or hung CloudDrive2 FUSE syscalls away from Tokio's shared
/// `spawn_blocking` pool (used by SQLite and local staging I/O) and guarantees that timed-out
/// FUSE operations cannot spawn unbounded OS threads, execute stale queued mutations, or
/// block Tokio runtime shutdown.
pub struct FuseExecutor {
    tx: StdMutex<Option<mpsc::SyncSender<FuseJob>>>,
    queue_sem: Arc<Semaphore>,
    timeout: Duration,
}

impl FuseExecutor {
    fn try_new(
        name_prefix: &'static str,
        workers: usize,
        queue_cap: usize,
        timeout: Duration,
    ) -> Result<Arc<Self>, AppError> {
        let queue_cap = queue_cap.max(1);
        let (tx, rx) = mpsc::sync_channel::<FuseJob>(queue_cap);
        let rx = Arc::new(StdMutex::new(rx));
        let mut spawned = 0usize;
        let mut last_err = None;

        for idx in 0..workers.max(1) {
            let rx = Arc::clone(&rx);
            match std::thread::Builder::new()
                .name(format!("{name_prefix}-{idx}"))
                .spawn(move || loop {
                    let job = {
                        let guard = rx.lock().unwrap_or_else(|e| e.into_inner());
                        guard.recv()
                    };
                    match job {
                        Ok(f) => {
                            if std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)).is_err() {
                                tracing::error!(
                                    pool = name_prefix,
                                    worker = idx,
                                    "FUSE worker job panicked; worker thread preserved"
                                );
                            }
                        }
                        Err(_) => break,
                    }
                }) {
                Ok(_) => spawned += 1,
                Err(err) => {
                    tracing::error!(
                        pool = name_prefix,
                        worker = idx,
                        error = %err,
                        "failed to spawn FUSE worker thread"
                    );
                    last_err = Some(err);
                }
            }
        }
        if spawned == 0 {
            let detail = last_err
                .map(|e| e.to_string())
                .unwrap_or_else(|| "unknown error".into());
            return Err(AppError::Internal(format!(
                "failed to spawn any {name_prefix} worker thread: {detail}"
            )));
        }

        Ok(Arc::new(Self {
            tx: StdMutex::new(Some(tx)),
            queue_sem: Arc::new(Semaphore::new(queue_cap)),
            timeout: timeout.max(Duration::from_secs(1)),
        }))
    }

    async fn run<T, F>(&self, op_name: &'static str, f: F) -> Result<T, AppError>
    where
        T: Send + 'static,
        F: FnOnce() -> Result<T, AppError> + Send + 'static,
    {
        self.run_with_timeout(op_name, self.timeout, f).await
    }

    async fn run_with_timeout<T, F>(
        &self,
        op_name: &'static str,
        timeout: Duration,
        f: F,
    ) -> Result<T, AppError>
    where
        T: Send + 'static,
        F: FnOnce() -> Result<T, AppError> + Send + 'static,
    {
        let timeout = timeout.max(Duration::from_secs(1));
        let deadline = Instant::now() + timeout;
        let queue_permit = tokio::time::timeout(
            timeout,
            Arc::clone(&self.queue_sem).acquire_owned(),
        )
        .await
        .map_err(|_| AppError::StorageTimeout(format!("{op_name}: FUSE worker pool saturated")))?
        .map_err(|_| AppError::Internal(format!("{op_name}: FUSE queue semaphore closed")))?;

        let (res_tx, res_rx) = tokio::sync::oneshot::channel();
        let mut job: FuseJob = Box::new(move || {
            // Channel slot is freed as soon as a worker pops this job.
            drop(queue_permit);
            // Skip stale queued jobs if the caller already timed out or cancelled and
            // released higher-level locks (e.g. `hash_guard`).
            if res_tx.is_closed() {
                return;
            }
            let _ = res_tx.send(f());
        });

        let sender = {
            let guard = self.tx.lock().unwrap_or_else(|e| e.into_inner());
            guard.clone()
        }
        .ok_or_else(|| AppError::Internal(format!("{op_name}: FUSE executor shut down")))?;

        // `queue_sem` guarantees capacity in the bounded channel; keep a short fallback loop
        // defensively in case a worker just popped and dropped the permit slightly ahead of send.
        loop {
            match sender.try_send(job) {
                Ok(()) => break,
                Err(mpsc::TrySendError::Disconnected(_)) => {
                    return Err(AppError::Internal(format!(
                        "{op_name}: FUSE worker pool disconnected"
                    )));
                }
                Err(mpsc::TrySendError::Full(returned_job)) => {
                    job = returned_job;
                    if Instant::now() >= deadline {
                        return Err(AppError::StorageTimeout(format!(
                            "{op_name}: FUSE worker pool saturated"
                        )));
                    }
                    tokio::task::yield_now().await;
                }
            }
        }

        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(AppError::StorageTimeout(format!("{op_name}: timed out")));
        }

        match tokio::time::timeout(remaining, res_rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => Err(AppError::Internal(format!(
                "{op_name}: FUSE worker panicked or dropped result"
            ))),
            Err(_) => Err(AppError::StorageTimeout(format!("{op_name}: timed out"))),
        }
    }

    /// Submits a fire-and-forget job (used by singleflight probes so the OS worker owns the
    /// completion signal until the syscall actually finishes, preventing repeated probe leaks).
    fn try_submit(&self, f: impl FnOnce() + Send + 'static) -> bool {
        let Ok(queue_permit) = Arc::clone(&self.queue_sem).try_acquire_owned() else {
            return false;
        };
        let sender = {
            let guard = self.tx.lock().unwrap_or_else(|e| e.into_inner());
            guard.clone()
        };
        let Some(sender) = sender else {
            return false;
        };
        let job: FuseJob = Box::new(move || {
            drop(queue_permit);
            f();
        });
        sender.try_send(job).is_ok()
    }

    async fn run_locked<T, F>(
        &self,
        op_name: &'static str,
        guard: &mut HashLockGuard,
        f: F,
    ) -> Result<T, AppError>
    where
        T: Send + 'static,
        F: FnOnce() -> Result<T, AppError> + Send + 'static,
    {
        self.run_locked_with_timeout(op_name, guard, self.timeout, f)
            .await
    }

    async fn run_locked_with_timeout<T, F>(
        &self,
        op_name: &'static str,
        guard: &mut HashLockGuard,
        timeout: Duration,
        f: F,
    ) -> Result<T, AppError>
    where
        T: Send + 'static,
        F: FnOnce() -> Result<T, AppError> + Send + 'static,
    {
        let permit = guard.take_permit()?;
        let (res, permit) = self
            .run_with_timeout(op_name, timeout, move || {
                let res = f();
                Ok((res, permit))
            })
            .await?;
        guard.restore_permit(permit);
        res
    }

    async fn run_maybe_locked<T, F>(
        &self,
        op_name: &'static str,
        guard: Option<&mut HashLockGuard>,
        f: F,
    ) -> Result<T, AppError>
    where
        T: Send + 'static,
        F: FnOnce() -> Result<T, AppError> + Send + 'static,
    {
        match guard {
            Some(g) => self.run_locked(op_name, g, f).await,
            None => self.run(op_name, f).await,
        }
    }
}

impl Drop for FuseExecutor {
    fn drop(&mut self) {
        let mut guard = self.tx.lock().unwrap_or_else(|e| e.into_inner());
        let _ = guard.take();
    }
}

/// Explicitly closes a `std::fs::File` and surfaces `close(2)` errors on Unix.
///
/// On Linux FUSE (such as CloudDrive2) and network filesystems, deferred flush/upload errors
/// (`EIO`, `ENOSPC`, quota rejections) are often reported only as the return value of `close(2)`,
/// which `std::fs::File::drop` silently ignores.
#[cfg(unix)]
fn close_std_file_checked(file: std::fs::File) -> std::io::Result<()> {
    use std::os::unix::io::IntoRawFd;
    extern "C" {
        fn close(fd: std::ffi::c_int) -> std::ffi::c_int;
    }
    let fd = file.into_raw_fd();
    // SAFETY: `into_raw_fd` transferred sole ownership of `fd` to us.
    let rc = unsafe { close(fd) };
    if rc == 0 {
        Ok(())
    } else {
        let err = std::io::Error::last_os_error();
        // On Linux/POSIX, EINTR from close(2) leaves the descriptor closed; never retry close(fd).
        if err.kind() == ErrorKind::Interrupted {
            Ok(())
        } else {
            Err(err)
        }
    }
}

#[cfg(not(unix))]
fn close_std_file_checked(file: std::fs::File) -> std::io::Result<()> {
    drop(file);
    Ok(())
}

/// RAII wrapper ensuring FUSE `std::fs::File` handles are ALWAYS closed on the dedicated
/// non-blocking `FuseCloser` pool rather than synchronously on a Tokio async worker thread.
struct FuseFile {
    file: Option<std::fs::File>,
    closer: Arc<FuseCloser>,
}

impl FuseFile {
    fn new(file: std::fs::File, closer: Arc<FuseCloser>) -> Self {
        Self {
            file: Some(file),
            closer,
        }
    }

    fn as_mut_file(&mut self) -> Result<&mut std::fs::File, AppError> {
        self.file
            .as_mut()
            .ok_or_else(|| AppError::Internal("FUSE file handle missing".into()))
    }

    /// Consumes the raw handle so a FUSE worker thread can drop/close it inline.
    fn close_on_fuse_thread(mut self) {
        drop(self.file.take());
    }
}

impl Drop for FuseFile {
    fn drop(&mut self) {
        if let Some(file) = self.file.take() {
            self.closer.enqueue(move || drop(file));
        }
    }
}

/// Async streamable reader over a FUSE `std::fs::File` whose `seek`, `read`, and `close`
/// syscalls execute exclusively on dedicated FUSE worker pools with per-chunk stall timeouts
/// and transient FUSE error retries.
pub struct FuseBlobReader {
    file: Option<FuseFile>,
    offset: u64,
    executor: Arc<FuseExecutor>,
}

impl FuseBlobReader {
    pub async fn seek(&mut self, offset: u64) -> Result<(), AppError> {
        let mut fuse_file = self
            .file
            .take()
            .ok_or_else(|| AppError::Internal("blob reader already consumed".into()))?;
        let executor = Arc::clone(&self.executor);
        let sought = executor
            .run("seek_blob", move || {
                fuse_file
                    .as_mut_file()?
                    .seek(SeekFrom::Start(offset))
                    .map_err(|e| classify_fuse_io_error(e, "seek blob"))?;
                Ok(fuse_file)
            })
            .await?;
        self.file = Some(sought);
        self.offset = offset;
        Ok(())
    }

    pub fn into_stream(
        mut self,
        max_bytes: Option<u64>,
        chunk_size: usize,
    ) -> impl Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static {
        let file = self.file.take();
        let start_offset = self.offset;
        let executor = Arc::clone(&self.executor);
        let chunk_size = chunk_size.max(4096);

        stream::try_unfold(
            (file, start_offset, executor, max_bytes),
            move |(file_opt, offset, executor, remaining)| async move {
                let mut fuse_file = match file_opt {
                    Some(f) => f,
                    None => return Ok(None),
                };
                let to_read = match remaining {
                    Some(0) => {
                        drop(fuse_file);
                        return Ok(None);
                    }
                    Some(rem) => rem.min(chunk_size as u64) as usize,
                    None => chunk_size,
                };

                let exec_clone = Arc::clone(&executor);
                // Move `FuseFile` (not a bare `std::fs::File`) into the job so even if the
                // caller cancels or times out before the worker runs, `close(2)` is offloaded
                // to `FuseCloser` and never runs on a Tokio worker thread.
                let read_res = executor
                    .run("read_blob_chunk", move || {
                        let mut buf = vec![0u8; to_read];
                        let mut last_err = None;
                        let mut n = 0usize;
                        let mut succeeded = false;
                        for attempt in 0..FUSE_RETRY_ATTEMPTS {
                            if attempt > 0 {
                                std::thread::sleep(Duration::from_millis(
                                    80 * (1u64 << (attempt - 1)),
                                ));
                                let f = fuse_file.as_mut_file()?;
                                if let Err(se) = f.seek(SeekFrom::Start(offset)) {
                                    last_err = Some(se);
                                    continue;
                                }
                            }
                            let f = fuse_file.as_mut_file()?;
                            match f.read(&mut buf) {
                                Ok(read_n) => {
                                    n = read_n;
                                    succeeded = true;
                                    break;
                                }
                                Err(e) if e.kind() == ErrorKind::Interrupted => {
                                    // Retry EINTR without consuming transient backoff budget.
                                    match f.read(&mut buf) {
                                        Ok(read_n) => {
                                            n = read_n;
                                            succeeded = true;
                                            break;
                                        }
                                        Err(e2) if is_transient_fuse_error(&e2) => {
                                            last_err = Some(e2);
                                            continue;
                                        }
                                        Err(e2) => {
                                            return Err(classify_fuse_io_error(
                                                e2,
                                                "read blob chunk",
                                            ));
                                        }
                                    }
                                }
                                Err(e) if is_transient_fuse_error(&e) => {
                                    tracing::debug!(
                                        attempt = attempt + 1,
                                        offset,
                                        error = %e,
                                        "retrying transient FUSE blob read"
                                    );
                                    last_err = Some(e);
                                    continue;
                                }
                                Err(e) => {
                                    return Err(classify_fuse_io_error(e, "read blob chunk"));
                                }
                            }
                        }
                        if !succeeded {
                            let err = last_err
                                .unwrap_or_else(|| std::io::Error::other("read blob chunk failed"));
                            return Err(classify_fuse_io_error(err, "read blob chunk"));
                        }
                        if n == 0 {
                            fuse_file.close_on_fuse_thread();
                            return Ok((Bytes::new(), None));
                        }
                        buf.truncate(n);
                        // Close inline on the `fuse_read` thread when this chunk satisfies the
                        // entire requested byte range so Range bursts never pile onto `FuseCloser`.
                        let next_file = if remaining == Some(n as u64) {
                            fuse_file.close_on_fuse_thread();
                            None
                        } else {
                            Some(fuse_file)
                        };
                        // Zero-copy conversion from Vec<u8> into Bytes (no secondary memcpy).
                        Ok((Bytes::from(buf), next_file))
                    })
                    .await;

                match read_res {
                    Ok((chunk, _)) if chunk.is_empty() => Ok(None),
                    Ok((chunk, next_file)) => {
                        let read_len = chunk.len() as u64;
                        let next_offset = offset.saturating_add(read_len);
                        let next_rem = remaining.map(|r| r.saturating_sub(read_len));
                        Ok(Some((chunk, (next_file, next_offset, exec_clone, next_rem))))
                    }
                    Err(AppError::StorageTimeout(msg)) => {
                        Err(std::io::Error::new(ErrorKind::TimedOut, msg))
                    }
                    Err(err) => Err(std::io::Error::other(err.to_string())),
                }
            },
        )
    }

    pub async fn read_to_end(self) -> Result<Vec<u8>, AppError> {
        let mut s = Box::pin(self.into_stream(None, 64 * 1024));
        let mut out = Vec::new();
        while let Some(chunk) = s.next().await {
            let bytes = chunk.map_err(|e| AppError::Internal(e.to_string()))?;
            out.extend_from_slice(&bytes);
        }
        Ok(out)
    }
}

/// Fallibly converts an OS `SystemTime` (potentially corrupt/out-of-range on FUSE mounts)
/// into an RFC 3339 UTC timestamp without ever panicking.
fn system_time_to_rfc3339(st: SystemTime) -> String {
    let dt = match st.duration_since(SystemTime::UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_secs())
            .ok()
            .and_then(|secs| DateTime::<Utc>::from_timestamp(secs, d.subsec_nanos())),
        Err(err) => {
            let d = err.duration();
            let subsec = d.subsec_nanos();
            i64::try_from(d.as_secs()).ok().and_then(|secs| {
                if subsec == 0 {
                    DateTime::<Utc>::from_timestamp(secs.checked_neg()?, 0)
                } else {
                    DateTime::<Utc>::from_timestamp(
                        secs.checked_neg()?.checked_sub(1)?,
                        1_000_000_000 - subsec,
                    )
                }
            })
        }
    };
    dt.unwrap_or_else(Utc::now).to_rfc3339()
}

pub fn is_valid_hash(hash: &str) -> bool {
    hash.len() == 64 && hash.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn is_hex_pair(s: &str) -> bool {
    s.len() == 2 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

pub fn validate_hash(hash: &str) -> Result<(), AppError> {
    if is_valid_hash(hash) {
        Ok(())
    } else {
        Err(AppError::InvalidHash(hash.to_string()))
    }
}

/// Truncates `s` on a UTF-8 character boundary so its byte length is at most `max_bytes`.
pub fn truncate_utf8_bytes(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

/// Truncates a filename to at most `max_bytes` UTF-8 bytes while preserving a short trailing
/// extension (`.ext`, 1..=16 non-whitespace bytes) whenever possible so MIME detection,
/// PDF attachment rules, and local OS file associations stay intact on long CJK/UTF-8 names.
pub fn truncate_filename_preserving_ext(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s
            .trim_end_matches(|c: char| c.is_whitespace() || c == '.')
            .to_string();
    }
    if let Some(dot_idx) = s.rfind('.') {
        let stem = &s[..dot_idx];
        let dot_ext = &s[dot_idx..]; // includes leading '.'
        let ext = &dot_ext[1..];
        let ext_valid = !stem.is_empty()
            && (1..=16).contains(&ext.len())
            && !ext.chars().any(char::is_whitespace);
        if ext_valid && max_bytes > dot_ext.len() {
            let max_stem = max_bytes - dot_ext.len();
            let trunc_stem = truncate_utf8_bytes(stem, max_stem)
                .trim_end_matches(|c: char| c.is_whitespace() || c == '.');
            if !trunc_stem.is_empty() {
                return format!("{trunc_stem}{dot_ext}");
            }
        }
    }
    truncate_utf8_bytes(s, max_bytes)
        .trim_end_matches(|c: char| c.is_whitespace() || c == '.')
        .to_string()
}

pub fn sanitize_filename(raw: &str, hash: &str) -> String {
    let base = raw
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or("")
        .chars()
        .filter(|c| !c.is_control())
        .collect::<String>();
    let trimmed = base.trim_matches(|c: char| c.is_whitespace() || c == '.');
    if trimmed.is_empty() {
        let short: String = hash.chars().take(12).collect();
        format!("{short}.bin")
    } else {
        let final_name = truncate_filename_preserving_ext(trimmed, 200);
        if final_name.is_empty() {
            let short: String = hash.chars().take(12).collect();
            format!("{short}.bin")
        } else {
            final_name
        }
    }
}

pub fn detect_mime(filename: &str) -> String {
    mime_guess::from_path(filename)
        .first_or_octet_stream()
        .essence_str()
        .to_string()
}

pub fn is_mount_io_error(err: &std::io::Error) -> bool {
    if let Some(code) = err.raw_os_error() {
        #[cfg(target_os = "linux")]
        {
            if matches!(
                code,
                libc::EIO
                    | libc::ENXIO
                    | libc::ENODEV
                    | libc::ECONNABORTED
                    | libc::ECONNRESET
                    | libc::ENOTCONN
                    | libc::ESHUTDOWN
                    | libc::EHOSTDOWN
                    | libc::EHOSTUNREACH
                    | libc::ESTALE
            ) {
                return true;
            }
        }
        #[cfg(target_os = "macos")]
        {
            if matches!(
                code,
                libc::EIO
                    | libc::ENXIO
                    | libc::ENODEV
                    | libc::ENOTCONN
                    | libc::EHOSTDOWN
                    | libc::EHOSTUNREACH
                    | libc::ESTALE
            ) {
                return true;
            }
        }
        #[cfg(all(unix, not(target_os = "linux"), not(target_os = "macos")))]
        {
            if matches!(code, libc::EIO | libc::ENXIO | libc::ENODEV) {
                return true;
            }
        }
        #[cfg(windows)]
        {
            // ERROR_NOT_READY(21), ERROR_GEN_FAILURE(31), ERROR_BAD_NETPATH(53), ERROR_DEV_NOT_EXIST(55), ERROR_NO_SUCH_DEVICE(433)
            if matches!(code, 21 | 31 | 53 | 55 | 433) {
                return true;
            }
        }
    }
    false
}

fn is_transient_fuse_error(err: &std::io::Error) -> bool {
    if matches!(
        err.kind(),
        ErrorKind::Interrupted | ErrorKind::WouldBlock | ErrorKind::TimedOut
    ) {
        return true;
    }
    #[cfg(unix)]
    if err.raw_os_error() == Some(libc::EIO) {
        // EIO can be transient under CloudDrive2 rate limiting
        return true;
    }
    #[cfg(windows)]
    if matches!(err.raw_os_error(), Some(32 | 33 | 54 | 170)) {
        // ERROR_SHARING_VIOLATION(32), ERROR_LOCK_VIOLATION(33), ERROR_NETWORK_BUSY(54), ERROR_BUSY(170)
        return true;
    }
    false
}

fn is_disk_full_error(err: &std::io::Error) -> bool {
    if err.kind() == ErrorKind::StorageFull {
        return true;
    }
    if let Some(code) = err.raw_os_error() {
        #[cfg(unix)]
        if matches!(code, libc::ENOSPC | libc::EDQUOT) {
            return true;
        }
        #[cfg(windows)]
        if matches!(code, 39 | 112) {
            // ERROR_HANDLE_DISK_FULL(39), ERROR_DISK_FULL(112)
            return true;
        }
    }
    false
}

/// Returns available bytes for unprivileged callers on the filesystem containing `path`
/// (or its nearest existing ancestor). Returns `None` if querying the OS fails.
pub fn available_disk_bytes(path: &Path) -> Option<u64> {
    let target = path
        .ancestors()
        .map(|p| if p.as_os_str().is_empty() { Path::new(".") } else { p })
        .find(|p| p.exists())
        .unwrap_or_else(|| Path::new("."));
    #[cfg(unix)]
    {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        let c_path = CString::new(target.as_os_str().as_bytes()).ok()?;
        let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
        // SAFETY: `c_path` is a valid NUL-terminated path and `stat` is writable memory.
        let rc = unsafe { libc::statvfs(c_path.as_ptr(), &mut stat) };
        if rc == 0 {
            let block_size = if stat.f_frsize > 0 {
                stat.f_frsize as u64
            } else {
                stat.f_bsize as u64
            };
            Some((stat.f_bavail as u64).saturating_mul(block_size))
        } else {
            None
        }
    }
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        extern "system" {
            fn GetDiskFreeSpaceExW(
                lp_directory_name: *const u16,
                lp_free_bytes_available_to_caller: *mut u64,
                lp_total_number_of_bytes: *mut u64,
                lp_total_number_of_free_bytes: *mut u64,
            ) -> i32;
        }
        let wide: Vec<u16> = target
            .as_os_str()
            .encode_wide()
            .chain(std::iter::once(0))
            .collect();
        let mut free_avail: u64 = 0;
        let mut total_bytes: u64 = 0;
        let mut total_free: u64 = 0;
        // SAFETY: `wide` is NUL-terminated UTF-16 and output pointers are valid stack locals.
        let ok = unsafe {
            GetDiskFreeSpaceExW(
                wide.as_ptr(),
                &mut free_avail,
                &mut total_bytes,
                &mut total_free,
            )
        };
        if ok != 0 {
            Some(free_avail)
        } else {
            None
        }
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = target;
        None
    }
}

fn is_unsupported_sync_error(err: &std::io::Error) -> bool {
    if matches!(err.kind(), ErrorKind::Unsupported | ErrorKind::InvalidInput) {
        return true;
    }
    #[cfg(unix)]
    if matches!(
        err.raw_os_error(),
        Some(libc::EINVAL | libc::ENOSYS | libc::EOPNOTSUPP | libc::ENOTSUP)
    ) {
        return true;
    }
    #[cfg(windows)]
    if matches!(err.raw_os_error(), Some(1 | 50)) {
        // ERROR_INVALID_FUNCTION(1), ERROR_NOT_SUPPORTED(50)
        return true;
    }
    false
}

fn classify_fuse_io_error(err: std::io::Error, context: &str) -> AppError {
    if is_disk_full_error(&err) {
        AppError::InsufficientStorage(format!("{context}: {err}"))
    } else if is_mount_io_error(&err) {
        AppError::MountUnavailable(format!("{context}: {err}"))
    } else {
        AppError::Internal(format!("{context}: {err}"))
    }
}

fn classify_staging_io_error(err: std::io::Error) -> AppError {
    if is_disk_full_error(&err) {
        AppError::InsufficientStorage(format!("local staging disk full: {err}"))
    } else {
        AppError::from(err)
    }
}

/// Drops a local staging temp file on drop and releases any staging quota reservation.
pub struct TempFileGuard {
    path: Option<PathBuf>,
    reserved_bytes: u64,
    staging_used: Option<Arc<AtomicU64>>,
}

impl TempFileGuard {
    pub fn new(path: PathBuf) -> Self {
        Self {
            path: Some(path),
            reserved_bytes: 0,
            staging_used: None,
        }
    }

    fn new_tracked(path: PathBuf, staging_used: Arc<AtomicU64>) -> Self {
        Self {
            path: Some(path),
            reserved_bytes: 0,
            staging_used: Some(staging_used),
        }
    }

    fn add_reserved(&mut self, bytes: u64) {
        self.reserved_bytes = self.reserved_bytes.saturating_add(bytes);
    }

    fn release_quota(&mut self) {
        let bytes = std::mem::take(&mut self.reserved_bytes);
        if bytes > 0 {
            if let Some(counter) = &self.staging_used {
                let _ = counter.fetch_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                    Some(cur.saturating_sub(bytes))
                });
            }
        }
    }

    pub fn path(&self) -> &Path {
        self.path.as_deref().expect("temp path already cleared")
    }

    pub fn disarm(&mut self) {
        self.release_quota();
        self.path = None;
    }

    pub async fn remove(mut self) {
        if let Some(p) = self.path.take() {
            remove_file_with_windows_retry(p).await;
        }
        self.release_quota();
    }
}

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        if let Some(p) = self.path.take() {
            match std::fs::remove_file(&p) {
                Ok(()) => self.release_quota(),
                Err(err) if err.kind() == ErrorKind::NotFound => self.release_quota(),
                Err(_) => {
                    if let Ok(handle) = tokio::runtime::Handle::try_current() {
                        let bytes = std::mem::take(&mut self.reserved_bytes);
                        let staging_used = self.staging_used.clone();
                        handle.spawn(async move {
                            remove_file_with_windows_retry(p).await;
                            if bytes > 0 {
                                if let Some(counter) = staging_used {
                                    let _ = counter.fetch_update(
                                        Ordering::AcqRel,
                                        Ordering::Acquire,
                                        |cur| Some(cur.saturating_sub(bytes)),
                                    );
                                }
                            }
                        });
                    } else {
                        self.release_quota();
                    }
                }
            }
        } else {
            self.release_quota();
        }
    }
}

async fn remove_file_with_windows_retry(path: PathBuf) {
    for delay_ms in [0u64, 15, 60, 200, 500, 1000] {
        if delay_ms > 0 {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        }
        match fs::remove_file(&path).await {
            Ok(()) => return,
            Err(e) if e.kind() == ErrorKind::NotFound => return,
            Err(_) => continue,
        }
    }
    tracing::warn!(
        path = %path.display(),
        "failed to remove temporary staging file after retries; will be cleaned on next restart"
    );
}

fn remove_fuse_temp_sync(path: &Path) {
    #[cfg(windows)]
    {
        for delay_ms in [0u64, 15, 45, 120] {
            if delay_ms > 0 {
                std::thread::sleep(Duration::from_millis(delay_ms));
            }
            match std::fs::remove_file(path) {
                Ok(()) => return,
                Err(e) if e.kind() == ErrorKind::NotFound => return,
                Err(_) => continue,
            }
        }
    }
    #[cfg(not(windows))]
    {
        let _ = std::fs::remove_file(path);
    }
}

type ActivePartSet = Arc<StdMutex<HashSet<PathBuf>>>;

/// RAII registration keeping a temporary `.part-bak-*` rollback backup protected from
/// concurrent `scan_l2_shard` orphan cleanup while `rename_fuse_with_retry` is in progress.
struct ActivePartRegistration {
    path: PathBuf,
    active_parts: ActivePartSet,
}

impl ActivePartRegistration {
    fn register(path: PathBuf, active_parts: ActivePartSet) -> Self {
        {
            let mut set = active_parts.lock().unwrap_or_else(|e| e.into_inner());
            set.insert(path.clone());
        }
        Self { path, active_parts }
    }
}

impl Drop for ActivePartRegistration {
    fn drop(&mut self) {
        FuseTempGuard::unregister(&self.active_parts, &self.path);
    }
}

/// Cancellation-safe cleanup guard for FUSE `.part-*` files.
/// Tracks the path in `active_parts` so concurrent `scan_all()` never deletes an active upload,
/// and submits removal to the non-blocking `FuseCloser` pool so worker threads never block on FUSE I/O.
struct FuseTempGuard {
    path: Option<PathBuf>,
    closer: Arc<FuseCloser>,
    active_parts: ActivePartSet,
}

impl FuseTempGuard {
    #[cfg(test)]
    fn new(path: PathBuf, closer: Arc<FuseCloser>, active_parts: ActivePartSet) -> Self {
        {
            let mut set = active_parts.lock().unwrap_or_else(|e| e.into_inner());
            set.insert(path.clone());
        }
        Self {
            path: Some(path),
            closer,
            active_parts,
        }
    }

    fn unregister(active_parts: &ActivePartSet, path: &Path) {
        let mut set = active_parts.lock().unwrap_or_else(|e| e.into_inner());
        set.remove(path);
    }

    fn disarm(&mut self) {
        if let Some(p) = self.path.take() {
            Self::unregister(&self.active_parts, &p);
        }
    }

    /// Removes the temp file, waiting briefly only when storage is expected to be healthy;
    /// on timeout or mount errors, falls back to non-blocking background cleanup.
    async fn remove_for_error(mut self, err: &AppError) {
        let Some(p) = self.path.take() else {
            return;
        };
        let active = Arc::clone(&self.active_parts);
        let cleanup = move || {
            remove_fuse_temp_sync(&p);
            Self::unregister(&active, &p);
        };
        if matches!(err, AppError::StorageTimeout(_) | AppError::MountUnavailable(_)) {
            self.closer.enqueue(cleanup);
        } else {
            self.closer
                .run_bounded(FUSE_TEMP_REMOVE_TIMEOUT, cleanup)
                .await;
        }
    }
}

impl Drop for FuseTempGuard {
    fn drop(&mut self) {
        if let Some(p) = self.path.take() {
            let active = Arc::clone(&self.active_parts);
            self.closer.enqueue(move || {
                remove_fuse_temp_sync(&p);
                Self::unregister(&active, &p);
            });
        }
    }
}

/// Couples an open FUSE `.part-*` file handle with its path cleanup so that even on
/// `StorageTimeout` or task cancellation, `close(2)` ALWAYS finishes BEFORE `unlink(2)` on the
/// exact same worker thread (preventing `.fuse_hidden*` files on Linux and sharing-violation
/// `.part-*` leaks on Windows).
struct OwnedFusePartFile {
    file: Option<std::fs::File>,
    path: Option<PathBuf>,
    closer: Arc<FuseCloser>,
    active_parts: ActivePartSet,
}

impl OwnedFusePartFile {
    fn create(
        path: PathBuf,
        closer: Arc<FuseCloser>,
        active_parts: ActivePartSet,
    ) -> Result<Self, AppError> {
        {
            let mut set = active_parts.lock().unwrap_or_else(|e| e.into_inner());
            set.insert(path.clone());
        }
        let mut last_err = None;
        for attempt in 0..FUSE_RETRY_ATTEMPTS {
            if attempt > 0 {
                std::thread::sleep(Duration::from_millis(100 * (1u64 << (attempt - 1))));
            }
            match std::fs::File::create(&path) {
                Ok(file) => {
                    return Ok(Self {
                        file: Some(file),
                        path: Some(path),
                        closer,
                        active_parts,
                    });
                }
                Err(e) if is_transient_fuse_error(&e) => {
                    tracing::warn!(
                        attempt = attempt + 1,
                        error = %e,
                        "retrying transient create_part_blob"
                    );
                    last_err = Some(e);
                    continue;
                }
                Err(e) => {
                    FuseTempGuard::unregister(&active_parts, &path);
                    return Err(classify_fuse_io_error(e, "create part blob"));
                }
            }
        }
        FuseTempGuard::unregister(&active_parts, &path);
        let err = last_err.unwrap_or_else(|| std::io::Error::other("create part blob failed"));
        Err(classify_fuse_io_error(err, "create part blob"))
    }

    fn as_mut_file(&mut self) -> Result<&mut std::fs::File, AppError> {
        self.file
            .as_mut()
            .ok_or_else(|| AppError::Internal("part blob handle missing".into()))
    }

    /// Syncs and closes the handle inline on the FUSE worker thread, returning a `FuseTempGuard`
    /// that keeps the path registered in `active_parts` until `rename` succeeds or cleans it up.
    fn sync_and_close_for_rename(self) -> Result<FuseTempGuard, AppError> {
        match self.sync_and_close_for_rename_io()? {
            Ok(guard) => Ok(guard),
            Err((err, context)) => Err(classify_fuse_io_error(err, context)),
        }
    }

    /// Variant returning raw `(io::Error, context)` on sync/close failures so small atomic writes
    /// (`.meta.json`, `.bdstore-format`) can retry transient `EIO` from CloudDrive2 deferred flush.
    fn sync_and_close_for_rename_io(
        mut self,
    ) -> Result<Result<FuseTempGuard, (std::io::Error, &'static str)>, AppError> {
        let f = self
            .file
            .take()
            .ok_or_else(|| AppError::Internal("part blob handle missing".into()))?;
        match f.sync_all() {
            Ok(()) => {}
            Err(e) if is_unsupported_sync_error(&e) => {
                tracing::debug!(error = %e, "storage mount does not support fsync; continuing");
            }
            Err(e) => {
                drop(f);
                if let Some(p) = self.path.take() {
                    remove_fuse_temp_sync(&p);
                    FuseTempGuard::unregister(&self.active_parts, &p);
                }
                return Ok(Err((e, "sync part file")));
            }
        }
        if let Err(e) = close_std_file_checked(f) {
            if let Some(p) = self.path.take() {
                remove_fuse_temp_sync(&p);
                FuseTempGuard::unregister(&self.active_parts, &p);
            }
            return Ok(Err((e, "close part file")));
        }
        let path = self.path.take();
        Ok(Ok(FuseTempGuard {
            path,
            closer: Arc::clone(&self.closer),
            active_parts: Arc::clone(&self.active_parts),
        }))
    }

    /// Closes the handle and removes the temp file inline on the current FUSE worker thread.
    fn close_and_remove_inline(mut self) {
        drop(self.file.take());
        if let Some(p) = self.path.take() {
            remove_fuse_temp_sync(&p);
            FuseTempGuard::unregister(&self.active_parts, &p);
        }
    }
}

impl Drop for OwnedFusePartFile {
    fn drop(&mut self) {
        let file = self.file.take();
        let path = self.path.take();
        if file.is_some() || path.is_some() {
            let active = Arc::clone(&self.active_parts);
            self.closer.enqueue(move || {
                // Close BEFORE unlink on the same worker thread.
                drop(file);
                if let Some(p) = path {
                    remove_fuse_temp_sync(&p);
                    FuseTempGuard::unregister(&active, &p);
                }
            });
        }
    }
}

/// Couples an open local staging `std::fs::File` with its `TempFileGuard` so that even if
/// `write_blob_batch` times out on a hung FUSE thread, the local file handle ALWAYS closes
/// before `TempFileGuard::drop` unlinks the file and releases staging quota.
struct OwnedStagingSource {
    // Field drop order is critical: `file` MUST be declared before `guard`.
    file: Option<std::fs::File>,
    guard: TempFileGuard,
}

impl OwnedStagingSource {
    fn new(file: std::fs::File, guard: TempFileGuard) -> Self {
        Self {
            file: Some(file),
            guard,
        }
    }

    fn as_mut_file(&mut self) -> Result<&mut std::fs::File, AppError> {
        self.file
            .as_mut()
            .ok_or_else(|| AppError::Internal("staging source handle missing".into()))
    }

    async fn close_and_remove(mut self) {
        drop(self.file.take());
        self.guard.remove().await;
    }
}

pub struct StagingWriter {
    // Keep `writer` before `guard` so the OS file handle closes before
    // `TempFileGuard::drop` removes the file (required on Windows).
    writer: BufWriter<File>,
    guard: TempFileGuard,
    staging_dir: PathBuf,
    hasher: Sha256,
    written: u64,
    bytes_since_disk_check: u64,
    max_bytes: Option<u64>,
    staging_quota: Option<u64>,
    min_free_disk_bytes: u64,
    staging_used: Arc<AtomicU64>,
}

pub struct StagedFile {
    pub guard: TempFileGuard,
    pub hash: String,
    pub size: u64,
}

impl StagingWriter {
    async fn check_free_disk_space(&self, incoming: u64) -> Result<(), AppError> {
        if self.min_free_disk_bytes == 0 {
            return Ok(());
        }
        let dir = self.staging_dir.clone();
        let avail = tokio::task::spawn_blocking(move || available_disk_bytes(&dir))
            .await
            .ok()
            .flatten();
        if let Some(avail) = avail {
            if avail.saturating_sub(incoming) < self.min_free_disk_bytes {
                return Err(AppError::InsufficientStorage(format!(
                    "local staging disk free space ({avail} bytes) below safety reserve ({} bytes)",
                    self.min_free_disk_bytes
                )));
            }
        }
        Ok(())
    }

    fn reserve_staging_bytes(&mut self, delta: u64) -> Result<(), AppError> {
        if delta == 0 {
            return Ok(());
        }
        if let Some(quota) = self.staging_quota {
            let res = self.staging_used.fetch_update(
                Ordering::AcqRel,
                Ordering::Acquire,
                |cur| {
                    let next = cur.checked_add(delta)?;
                    if next > quota {
                        None
                    } else {
                        Some(next)
                    }
                },
            );
            if res.is_err() {
                return Err(AppError::InsufficientStorage(format!(
                    "local staging quota ({quota} bytes) exceeded"
                )));
            }
        } else {
            self.staging_used.fetch_add(delta, Ordering::AcqRel);
        }
        self.guard.add_reserved(delta);
        Ok(())
    }

    pub async fn write_chunk(&mut self, data: &[u8]) -> Result<(), AppError> {
        let chunk_len = data.len() as u64;
        let next = self.written.saturating_add(chunk_len);
        if let Some(limit) = self.max_bytes {
            if next > limit {
                return Err(AppError::PayloadTooLarge(limit));
            }
        }
        if self.min_free_disk_bytes > 0 {
            self.bytes_since_disk_check = self.bytes_since_disk_check.saturating_add(chunk_len);
            if self.bytes_since_disk_check >= DISK_FREE_CHECK_INTERVAL_BYTES {
                self.bytes_since_disk_check = 0;
                self.check_free_disk_space(chunk_len).await?;
            }
        }
        self.reserve_staging_bytes(chunk_len)?;
        self.writer
            .write_all(data)
            .await
            .map_err(classify_staging_io_error)?;
        self.hasher.update(data);
        self.written = next;
        Ok(())
    }

    pub async fn finish(mut self) -> Result<StagedFile, AppError> {
        self.writer.flush().await.map_err(classify_staging_io_error)?;
        let file = self.writer.into_inner();
        drop(file);
        let hash = hex::encode(self.hasher.finalize());
        Ok(StagedFile {
            guard: self.guard,
            hash,
            size: self.written,
        })
    }
}

type ProbeOutcome = Result<(), String>;
type ProbeInflight =
    Arc<StdMutex<Option<(Instant, tokio::sync::watch::Receiver<Option<ProbeOutcome>>)>>>;

struct ProbeSlotClearGuard {
    inflight: ProbeInflight,
    tx: Option<tokio::sync::watch::Sender<Option<ProbeOutcome>>>,
}

impl ProbeSlotClearGuard {
    fn complete(mut self, outcome: ProbeOutcome) {
        {
            let mut s = self.inflight.lock().unwrap_or_else(|e| e.into_inner());
            *s = None;
        }
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Some(outcome));
        }
    }
}

impl Drop for ProbeSlotClearGuard {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.take() {
            {
                let mut s = self.inflight.lock().unwrap_or_else(|e| e.into_inner());
                *s = None;
            }
            let _ = tx.send(Some(Err("mount probe worker exited unexpectedly".into())));
        }
    }
}

pub struct CasStorage {
    storage_dir: PathBuf,
    staging_dir: PathBuf,
    staging_quota_bytes: Option<u64>,
    min_free_disk_bytes: u64,
    require_remote_fs: bool,
    staging_used_bytes: Arc<AtomicU64>,
    fuse_read: Arc<FuseExecutor>,
    fuse_write: Arc<FuseExecutor>,
    flush_sem: Arc<Semaphore>,
    scan: Arc<FuseExecutor>,
    probe: Arc<FuseExecutor>,
    probe_inflight: ProbeInflight,
    closer: Arc<FuseCloser>,
    active_parts: ActivePartSet,
    locks: StdMutex<HashMap<String, Weak<AsyncMutex<()>>>>,
}

/// Unescapes octal sequences (`\040`, `\011`, `\012`, `\134`, etc.) used in Linux `/proc/self/mountinfo`.
fn unescape_mountinfo_path(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\' && i + 3 < bytes.len() {
            let d0 = bytes[i + 1];
            let d1 = bytes[i + 2];
            let d2 = bytes[i + 3];
            if (b'0'..=b'3').contains(&d0)
                && (b'0'..=b'7').contains(&d1)
                && (b'0'..=b'7').contains(&d2)
            {
                let val = ((d0 - b'0') << 6) | ((d1 - b'0') << 3) | (d2 - b'0');
                out.push(val);
                i += 4;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Returns whether a Linux filesystem type name from `/proc/self/mountinfo` represents a FUSE or
/// network mount (as opposed to a local block/overlay/tmpfs filesystem).
#[allow(dead_code)]
fn is_remote_or_fuse_fstype(fstype: &str) -> bool {
    fstype == "fuse"
        || fstype.starts_with("fuse.")
        || matches!(
            fstype,
            "nfs" | "nfs4" | "cifs" | "smb3" | "9p" | "virtiofs" | "glusterfs" | "ceph"
        )
}

/// Finds the filesystem type of the deepest mount point covering `target` from Linux
/// `/proc/self/mountinfo` text.
#[allow(dead_code)]
fn parse_mountinfo_fstype(mountinfo: &str, target: &Path) -> Option<String> {
    let target_str = target.to_str()?;
    let mut best_len = 0usize;
    let mut best_fstype: Option<String> = None;

    for line in mountinfo.lines() {
        // Format: id parent major:minor root mount_point options [optional...] - fstype source super_opts
        let Some((left, right)) = line.split_once(" - ") else {
            continue;
        };
        let mut left_fields = left.split(' ');
        let (Some(_id), Some(_parent), Some(_dev), Some(_root), Some(raw_mount_point)) = (
            left_fields.next(),
            left_fields.next(),
            left_fields.next(),
            left_fields.next(),
            left_fields.next(),
        ) else {
            continue;
        };
        let Some(fstype) = right.split(' ').next() else {
            continue;
        };

        let mount_point = unescape_mountinfo_path(raw_mount_point);
        let matches_target = if mount_point == "/" {
            target_str.starts_with('/')
        } else {
            target_str == mount_point
                || (target_str.starts_with(&mount_point)
                    && target_str.as_bytes().get(mount_point.len()) == Some(&b'/'))
        };
        if matches_target && mount_point.len() >= best_len {
            best_len = mount_point.len();
            best_fstype = Some(fstype.to_string());
        }
    }

    best_fstype
}

#[cfg(target_os = "linux")]
fn detect_linux_storage_fstype(storage_dir: &Path) -> Option<String> {
    let abs_dir = if storage_dir.is_absolute() {
        storage_dir.to_path_buf()
    } else {
        std::env::current_dir().ok()?.join(storage_dir)
    };
    let existing_ancestor = abs_dir
        .ancestors()
        .find(|p| std::fs::metadata(p).is_ok())
        .map(|p| std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf()))?;
    let mountinfo = std::fs::read_to_string("/proc/self/mountinfo").ok()?;
    parse_mountinfo_fstype(&mountinfo, &existing_ancestor)
}

/// Synchronous mount readiness check used on probe/FUSE worker threads:
/// verifies `.bdstore-format` exists as a regular file and, on Linux when `require_remote_fs`
/// is enabled, confirms `--storage-dir` is backed by a FUSE/remote mount rather than a stale
/// marker file left on the local root/host filesystem (falling back to root device-ID check
/// when `/proc/self/mountinfo` is unavailable).
fn check_mount_status_sync(
    storage_dir: &Path,
    marker: &Path,
    require_remote_fs: bool,
) -> ProbeOutcome {
    if !std::fs::metadata(marker)
        .map(|m| m.is_file())
        .unwrap_or(false)
    {
        return Err(format!("mount marker {} not found", marker.display()));
    }
    #[cfg(target_os = "linux")]
    if require_remote_fs {
        use std::os::unix::fs::MetadataExt;
        if let Some(fstype) = detect_linux_storage_fstype(storage_dir) {
            if !is_remote_or_fuse_fstype(&fstype) {
                return Err(format!(
                    "storage directory {} is on local filesystem '{fstype}' (pass --allow-local-fs / BDSTORE_ALLOW_LOCAL_FS=true if intentional)",
                    storage_dir.display()
                ));
            }
        } else if let Ok(root_md) = std::fs::metadata("/") {
            let abs_dir = if storage_dir.is_absolute() {
                storage_dir.to_path_buf()
            } else {
                std::env::current_dir()
                    .map(|cwd| cwd.join(storage_dir))
                    .unwrap_or_else(|_| storage_dir.to_path_buf())
            };
            if let Some(dir_md) = abs_dir.ancestors().find_map(|p| std::fs::metadata(p).ok()) {
                if root_md.dev() == dir_md.dev() {
                    return Err(format!(
                        "storage directory {} is on the root device (pass --allow-local-fs / BDSTORE_ALLOW_LOCAL_FS=true if intentional)",
                        storage_dir.display()
                    ));
                }
            }
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = (storage_dir, require_remote_fs);
    Ok(())
}

fn is_marker_ready_sync(storage_dir: &Path, marker: &Path, require_remote_fs: bool) -> bool {
    check_mount_status_sync(storage_dir, marker, require_remote_fs).is_ok()
}

impl CasStorage {
    pub fn new(storage_dir: PathBuf, staging_dir: PathBuf) -> Self {
        Self::with_full_options(
            storage_dir,
            staging_dir,
            None,
            Duration::from_secs(DEFAULT_FUSE_TIMEOUT_SECS),
            DEFAULT_FUSE_WORKERS,
        )
    }

    pub fn with_options(
        storage_dir: PathBuf,
        staging_dir: PathBuf,
        staging_quota_bytes: Option<u64>,
        fuse_timeout: Duration,
    ) -> Self {
        Self::with_full_options(
            storage_dir,
            staging_dir,
            staging_quota_bytes,
            fuse_timeout,
            DEFAULT_FUSE_WORKERS,
        )
    }

    pub fn with_full_options(
        storage_dir: PathBuf,
        staging_dir: PathBuf,
        staging_quota_bytes: Option<u64>,
        fuse_timeout: Duration,
        fuse_workers: usize,
    ) -> Self {
        Self::try_with_all_options(
            storage_dir,
            staging_dir,
            staging_quota_bytes,
            0,
            false,
            fuse_timeout,
            fuse_workers,
        )
        .expect("failed to initialize CasStorage worker pools")
    }

    pub fn try_with_all_options(
        storage_dir: PathBuf,
        staging_dir: PathBuf,
        staging_quota_bytes: Option<u64>,
        min_free_disk_bytes: u64,
        require_remote_fs: bool,
        fuse_timeout: Duration,
        fuse_workers: usize,
    ) -> Result<Self, AppError> {
        let probe_timeout = fuse_timeout
            .min(FUSE_PROBE_MAX_TIMEOUT)
            .max(Duration::from_secs(1));
        let total_workers = fuse_workers.clamp(4, 256);
        let write_workers = (total_workers / 3).clamp(2, 64);
        let read_workers = (total_workers - write_workers).clamp(2, 192);
        // Reserve at least half of `fuse_write` threads for fast mutations/deletes/metadata
        // so concurrent multi-GB `sync_part_blob` flushes can never starve DELETE or ?verify=1.
        let flush_concurrency = (write_workers / 2).max(1);
        Ok(Self {
            storage_dir,
            staging_dir,
            staging_quota_bytes: staging_quota_bytes.filter(|&v| v > 0),
            min_free_disk_bytes,
            require_remote_fs,
            staging_used_bytes: Arc::new(AtomicU64::new(0)),
            fuse_read: FuseExecutor::try_new(
                "bdstore-fuse-r",
                read_workers,
                FUSE_QUEUE_CAPACITY,
                fuse_timeout,
            )?,
            fuse_write: FuseExecutor::try_new(
                "bdstore-fuse-w",
                write_workers,
                FUSE_QUEUE_CAPACITY,
                fuse_timeout,
            )?,
            flush_sem: Arc::new(Semaphore::new(flush_concurrency)),
            scan: FuseExecutor::try_new(
                "bdstore-scan",
                SCAN_WORKER_THREADS,
                SCAN_QUEUE_CAPACITY,
                fuse_timeout,
            )?,
            probe: FuseExecutor::try_new(
                "bdstore-probe",
                FUSE_PROBE_THREADS,
                FUSE_PROBE_QUEUE_CAPACITY,
                probe_timeout,
            )?,
            probe_inflight: Arc::new(StdMutex::new(None)),
            closer: FuseCloser::try_new(FUSE_CLOSE_THREADS)?,
            active_parts: Arc::new(StdMutex::new(HashSet::new())),
            locks: StdMutex::new(HashMap::new()),
        })
    }

    pub fn storage_dir(&self) -> &Path {
        &self.storage_dir
    }

    pub fn staging_quota_bytes(&self) -> Option<u64> {
        self.staging_quota_bytes
    }

    pub fn staging_used_bytes(&self) -> u64 {
        self.staging_used_bytes.load(Ordering::Acquire)
    }

    pub fn pending_fuse_closes(&self) -> usize {
        self.closer.pending_count()
    }

    pub fn fuse_timeout(&self) -> Duration {
        self.fuse_write.timeout
    }

    fn ensure_closer_healthy(&self) -> Result<(), AppError> {
        if self.closer.is_overloaded() {
            return Err(AppError::MountUnavailable(format!(
                "FUSE closer queue overloaded ({} pending closes); storage mount appears hung",
                self.closer.pending_count()
            )));
        }
        Ok(())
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
        self.init_storage_with_options(true).await
    }

    pub async fn init_storage_with_options(&self, allow_local_fs: bool) -> Result<(), AppError> {
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::fs::MetadataExt;
            let storage_dir = self.storage_dir.clone();
            let check_res = self
                .fuse_write
                .run("check_storage_mount", move || {
                    let abs_dir = if storage_dir.is_absolute() {
                        storage_dir
                    } else {
                        std::env::current_dir()
                            .map(|cwd| cwd.join(&storage_dir))
                            .unwrap_or(storage_dir)
                    };
                    if let Some(fstype) = detect_linux_storage_fstype(&abs_dir) {
                        return Ok(Some((is_remote_or_fuse_fstype(&fstype), fstype)));
                    }
                    // Fallback when /proc/self/mountinfo is unavailable: compare device id against '/'
                    if let Ok(root_md) = std::fs::metadata("/") {
                        let target_md = abs_dir
                            .ancestors()
                            .find_map(|p| std::fs::metadata(p).ok());
                        if let Some(dir_md) = target_md {
                            if root_md.dev() == dir_md.dev() {
                                return Ok(Some((false, "root-device".to_string())));
                            }
                        }
                    }
                    Ok(None)
                })
                .await?;
            if let Some((is_remote, fstype)) = check_res {
                if !is_remote {
                    if !allow_local_fs {
                        return Err(AppError::MountUnavailable(format!(
                            "refusing to initialize --storage-dir ({}) on local filesystem '{fstype}'; ensure CloudDrive2 FUSE is mounted first or pass --allow-local-fs / --allow-root-device if intentional",
                            self.storage_dir.display()
                        )));
                    }
                    tracing::warn!(
                        dir = %self.storage_dir.display(),
                        fstype = %fstype,
                        "initializing --storage-dir on local filesystem (--allow-local-fs enabled)"
                    );
                }
            }
        }
        #[cfg(not(target_os = "linux"))]
        if !allow_local_fs {
            tracing::warn!(
                dir = %self.storage_dir.display(),
                "automatic FUSE filesystem detection is only supported on Linux; ensure your remote/CloudDrive2 mount is active before running --init"
            );
        }

        let objects = self.objects_dir();
        self.create_dir_all_fuse(&objects).await?;

        let marker = self.marker_path();
        let marker_clone = marker.clone();
        let marker_exists = self
            .fuse_write
            .run("check_marker", move || {
                marker_clone
                    .try_exists()
                    .map_err(|e| classify_fuse_io_error(e, "check marker"))
            })
            .await?;

        if !marker_exists {
            let content = serde_json::to_vec_pretty(&FormatMarker {
                version: FORMAT_VERSION,
                created_at: Utc::now().to_rfc3339(),
            })
            .map_err(|e| AppError::Internal(e.to_string()))?;
            let tmp = self
                .storage_dir
                .join(format!("{FORMAT_MARKER}.part-{}", Uuid::new_v4()));
            self.write_atomic_file_fuse(&tmp, &marker, &content, None, true)
                .await?;
        }
        Ok(())
    }

    /// Singleflight mount readiness probe returning `Ok(())` or a concrete diagnostic reason.
    async fn probe_mount_status(&self) -> ProbeOutcome {
        if self.closer.is_overloaded() {
            return Err(format!(
                "FUSE closer queue overloaded ({} pending closes); storage mount appears stalled",
                self.closer.pending_count()
            ));
        }
        let (started_at, mut rx) = {
            let mut slot = self.probe_inflight.lock().unwrap_or_else(|e| e.into_inner());
            if let Some((started, existing)) = slot.as_ref() {
                (*started, existing.clone())
            } else {
                let (tx, rx) = tokio::sync::watch::channel(None);
                let storage_dir = self.storage_dir.clone();
                let marker = self.marker_path();
                let require_remote_fs = self.require_remote_fs;
                let inflight = Arc::clone(&self.probe_inflight);
                let submitted = self.probe.try_submit(move || {
                    let guard = ProbeSlotClearGuard {
                        inflight,
                        tx: Some(tx),
                    };
                    let outcome = check_mount_status_sync(&storage_dir, &marker, require_remote_fs);
                    guard.complete(outcome);
                });
                if !submitted {
                    return Err("FUSE probe pool saturated".into());
                }
                let started = Instant::now();
                *slot = Some((started, rx.clone()));
                (started, rx)
            }
        };
        let remaining = self.probe.timeout.saturating_sub(started_at.elapsed());
        if remaining.is_zero() {
            return rx
                .borrow()
                .clone()
                .unwrap_or_else(|| Err("mount readiness probe timed out".into()));
        }
        let outcome = match tokio::time::timeout(remaining, rx.wait_for(|v| v.is_some())).await {
            Ok(Ok(v)) => v
                .clone()
                .unwrap_or_else(|| Err("mount readiness probe returned no status".into())),
            _ => Err("mount readiness probe timed out".into()),
        };
        outcome
    }

    /// Singleflight mount readiness probe: coalesces concurrent callers into one in-flight
    /// `stat` syscall on `self.probe` so unauthenticated `/healthz` bursts can never saturate
    /// the probe pool or starve authenticated writes/reindexes. The singleflight slot stays
    /// occupied until the underlying OS syscall completes, so a hung FUSE daemon can never
    /// wedge more than one probe worker thread.
    pub async fn is_mount_ready(&self) -> bool {
        self.probe_mount_status().await.is_ok()
    }

    pub async fn ensure_mount_ready(&self) -> Result<(), AppError> {
        self.probe_mount_status()
            .await
            .map_err(AppError::MountUnavailable)
    }

    pub async fn prepare_staging_dir(&self) -> Result<(), AppError> {
        fs::create_dir_all(&self.staging_dir).await?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(&self.staging_dir, std::fs::Permissions::from_mode(0o700))
                .await;
        }
        let mut entries = fs::read_dir(&self.staging_dir).await?;
        while let Some(entry) = entries.next_entry().await? {
            if entry.file_type().await?.is_file() {
                let _ = fs::remove_file(entry.path()).await;
            }
        }
        Ok(())
    }

    pub async fn begin_staging(&self, max_bytes: Option<u64>) -> Result<StagingWriter, AppError> {
        fs::create_dir_all(&self.staging_dir)
            .await
            .map_err(classify_staging_io_error)?;
        if self.min_free_disk_bytes > 0 {
            let dir = self.staging_dir.clone();
            let avail = tokio::task::spawn_blocking(move || available_disk_bytes(&dir))
                .await
                .ok()
                .flatten();
            if let Some(avail) = avail {
                if avail < self.min_free_disk_bytes {
                    return Err(AppError::InsufficientStorage(format!(
                        "local staging disk free space ({avail} bytes) below safety reserve ({} bytes)",
                        self.min_free_disk_bytes
                    )));
                }
            }
        }
        let path = self.staging_dir.join(format!("{}.tmp", Uuid::new_v4()));
        #[cfg(unix)]
        let file = {
            let mut opts = fs::OpenOptions::new();
            opts.write(true).create_new(true).mode(0o600);
            opts.open(&path).await.map_err(classify_staging_io_error)?
        };
        #[cfg(not(unix))]
        let file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .await
            .map_err(classify_staging_io_error)?;
        Ok(StagingWriter {
            writer: BufWriter::with_capacity(64 * 1024, file),
            guard: TempFileGuard::new_tracked(path, Arc::clone(&self.staging_used_bytes)),
            staging_dir: self.staging_dir.clone(),
            hasher: Sha256::new(),
            written: 0,
            bytes_since_disk_check: 0,
            max_bytes,
            staging_quota: self.staging_quota_bytes,
            min_free_disk_bytes: self.min_free_disk_bytes,
            staging_used: Arc::clone(&self.staging_used_bytes),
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

    pub async fn lock_hash(&self, hash: &str) -> Result<HashLockGuard, AppError> {
        validate_hash(hash)?;
        let lock = self.hash_lock(hash);
        let permit = tokio::time::timeout(self.fuse_write.timeout, lock.lock_owned())
            .await
            .map_err(|_| {
                AppError::StorageTimeout(format!(
                    "timed out waiting for in-flight operation on hash {hash}"
                ))
            })?;
        Ok(HashLockGuard {
            hash: hash.to_string(),
            permit: Some(permit),
        })
    }

    pub async fn commit_staged(
        &self,
        staged: StagedFile,
        raw_filename: &str,
    ) -> Result<StoreOutcome, AppError> {
        let hash = staged.hash.clone();
        let mut guard = self.lock_hash(&hash).await?;
        self.commit_staged_locked(staged, raw_filename, &mut guard)
            .await
    }

    pub async fn commit_staged_locked(
        &self,
        staged: StagedFile,
        raw_filename: &str,
        guard: &mut HashLockGuard,
    ) -> Result<StoreOutcome, AppError> {
        let hash = staged.hash.clone();
        validate_hash(&hash)?;
        if guard.hash() != hash {
            return Err(AppError::Internal(
                "hash lock mismatch during commit_staged_locked".into(),
            ));
        }

        self.ensure_mount_ready().await?;
        let shard = self.shard_dir(&hash)?;
        let blob_path = self.blob_path(&hash)?;
        let meta_path = self.meta_path(&hash)?;

        let filename = sanitize_filename(raw_filename, &hash);
        let mime = detect_mime(&filename);

        let existing_blob_len = self.stat_blob_optional(&hash).await?;

        if let Some(existing_len) = existing_blob_len {
            if existing_len == staged.size {
                let meta = match self.read_meta_outcome(&hash).await? {
                    MetaReadOutcome::Found(existing) if existing.size == staged.size => existing,
                    MetaReadOutcome::Found(mut existing) => {
                        tracing::warn!(
                            hash = %hash,
                            meta_size = existing.size,
                            blob_size = staged.size,
                            "repairing metadata size mismatch during deduplicated commit"
                        );
                        existing.size = staged.size;
                        self.write_meta_atomic(&meta_path, &existing, guard)
                            .await?;
                        existing
                    }
                    outcome @ (MetaReadOutcome::Missing | MetaReadOutcome::Corrupt(_)) => {
                        if let MetaReadOutcome::Corrupt(err) = outcome {
                            tracing::warn!(
                                hash = %hash,
                                error = %err,
                                "recovering corrupt metadata during deduplicated commit"
                            );
                        }
                        let recovered = FileMeta {
                            hash: hash.clone(),
                            filename,
                            size: staged.size,
                            mime,
                            created_at: Utc::now().to_rfc3339(),
                        };
                        self.write_meta_atomic(&meta_path, &recovered, guard)
                            .await?;
                        recovered
                    }
                };
                staged.guard.remove().await;
                return Ok(StoreOutcome {
                    meta,
                    deduplicated: true,
                });
            }
            tracing::warn!(
                hash = %hash,
                existing_len,
                expected_len = staged.size,
                "existing blob size mismatch; repairing blob from verified upload"
            );
        }

        // Create shard directories non-recursively so a mid-upload unmount can NEVER create
        // directories on the local root filesystem under the mount point.
        self.ensure_closer_healthy()?;
        self.create_shard_dir_safe(&hash, guard).await?;

        let part_blob = shard.join(format!("{hash}.blob.part-{}", Uuid::new_v4()));
        let replacing_existing_blob = existing_blob_len.is_some();

        let src_file = File::open(staged.guard.path())
            .await
            .map_err(classify_staging_io_error)?
            .into_std()
            .await;
        let mut staging_src = OwnedStagingSource::new(src_file, staged.guard);

        let part_create = part_blob.clone();
        let closer_for_create = Arc::clone(&self.closer);
        let active_for_create = Arc::clone(&self.active_parts);
        let mut dst = self
            .fuse_write
            .run_locked("create_part_blob", guard, move || {
                OwnedFusePartFile::create(part_create, closer_for_create, active_for_create)
            })
            .await?;

        let mut buf = vec![0u8; COPY_CHUNK_SIZE];
        let mut file_offset: u64 = 0;
        loop {
            let batch_res = self
                .fuse_write
                .run_locked("write_blob_batch", guard, move || {
                    let mut batch_written: usize = 0;
                    let mut eof = false;
                    while batch_written < COMMIT_BATCH_BYTES {
                        let n = loop {
                            let src_f = staging_src.as_mut_file()?;
                            match src_f.read(&mut buf) {
                                Ok(n) => break n,
                                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                                Err(e) => {
                                    dst.close_and_remove_inline();
                                    return Err(AppError::from(e));
                                }
                            }
                        };
                        if n == 0 {
                            eof = true;
                            break;
                        }
                        let mut written_ok = false;
                        let mut last_err = None;
                        for attempt in 0..FUSE_RETRY_ATTEMPTS {
                            if attempt > 0 {
                                std::thread::sleep(Duration::from_millis(
                                    100 * (1u64 << (attempt - 1)),
                                ));
                                let f = dst.as_mut_file()?;
                                if let Err(se) = f.seek(SeekFrom::Start(file_offset)) {
                                    last_err = Some(se);
                                    continue;
                                }
                            }
                            let f = dst.as_mut_file()?;
                            match f.write_all(&buf[..n]) {
                                Ok(()) => {
                                    written_ok = true;
                                    break;
                                }
                                Err(e) if is_transient_fuse_error(&e) => {
                                    tracing::warn!(
                                        attempt = attempt + 1,
                                        offset = file_offset,
                                        error = %e,
                                        "retrying transient FUSE blob chunk write"
                                    );
                                    last_err = Some(e);
                                    continue;
                                }
                                Err(e) => {
                                    dst.close_and_remove_inline();
                                    return Err(classify_fuse_io_error(e, "write blob chunk"));
                                }
                            }
                        }
                        if !written_ok {
                            dst.close_and_remove_inline();
                            let err = last_err.unwrap_or_else(|| {
                                std::io::Error::other("write blob chunk failed")
                            });
                            return Err(classify_fuse_io_error(err, "write blob chunk"));
                        }
                        file_offset = file_offset.saturating_add(n as u64);
                        batch_written = batch_written.saturating_add(n);
                    }
                    Ok((staging_src, dst, buf, file_offset, eof))
                })
                .await?;
            staging_src = batch_res.0;
            dst = batch_res.1;
            buf = batch_res.2;
            file_offset = batch_res.3;
            if batch_res.4 {
                break;
            }
        }
        // Release local staging file & quota immediately once all bytes are copied into the FUSE
        // `.part-*` file so multi-minute CloudDrive2 flushes never pin double local disk space.
        staging_src.close_and_remove().await;

        let sync_timeout = compute_sync_part_timeout(self.fuse_write.timeout, staged.size);
        // Gate long-running `fsync`/`close(2)` flushes asynchronously and move `flush_permit`
        // INTO the FUSE worker closure so even on `StorageTimeout`, a hung OS flush thread
        // keeps its permit until the syscall returns—preventing subsequent uploads from wedging
        // the remaining `bdstore-fuse-w` threads reserved for DELETE and `?verify=1`.
        let flush_permit = tokio::time::timeout(
            sync_timeout,
            Arc::clone(&self.flush_sem).acquire_owned(),
        )
        .await
        .map_err(|_| AppError::StorageTimeout("sync_part_blob: FUSE flush queue saturated".into()))?
        .map_err(|_| AppError::Internal("FUSE flush semaphore closed".into()))?;
        let part_guard = self
            .fuse_write
            .run_locked_with_timeout("sync_part_blob", guard, sync_timeout, move || {
                let _flush_permit = flush_permit;
                dst.sync_and_close_for_rename()
            })
            .await?;

        if let Err(err) = self.ensure_mount_ready().await {
            part_guard.remove_for_error(&err).await;
            return Err(err);
        }
        self.rename_fuse_with_retry(
            &part_blob,
            &blob_path,
            Some(guard),
            part_guard,
            replacing_existing_blob,
        )
        .await?;

        let meta = FileMeta {
            hash: hash.clone(),
            filename,
            size: staged.size,
            mime,
            created_at: Utc::now().to_rfc3339(),
        };
        self.write_meta_atomic(&meta_path, &meta, guard).await?;

        Ok(StoreOutcome {
            meta,
            deduplicated: false,
        })
    }

    async fn create_dir_all_fuse(&self, dir: &Path) -> Result<(), AppError> {
        let mut last_err = None;
        for attempt in 0..FUSE_RETRY_ATTEMPTS {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(100 * (1 << (attempt - 1)))).await;
            }
            let dir_owned = dir.to_path_buf();
            let res = self
                .fuse_write
                .run("create_dir_all", move || match std::fs::create_dir_all(&dir_owned) {
                    Ok(()) => Ok(Ok(())),
                    Err(e) if is_transient_fuse_error(&e) => Ok(Err(e)),
                    Err(e) => Err(classify_fuse_io_error(e, "create directory")),
                })
                .await;
            match res {
                Ok(Ok(())) => return Ok(()),
                Ok(Err(e)) if attempt + 1 < FUSE_RETRY_ATTEMPTS => {
                    tracing::warn!(attempt = attempt + 1, error = %e, "retrying transient create_dir_all");
                    last_err = Some(classify_fuse_io_error(e, "create directory"));
                }
                Ok(Err(e)) => return Err(classify_fuse_io_error(e, "create directory")),
                Err(err) => return Err(err),
            }
        }
        Err(last_err.unwrap_or_else(|| AppError::Internal("create_dir_all failed".into())))
    }

    /// Creates `objects/<l1>/<l2>` using non-recursive `create_dir` after verifying that
    /// `.bdstore-format` and `objects/` already exist. If the FUSE mount drops in between,
    /// non-recursive `mkdir` fails with `ENOENT` instead of creating directories on `/`.
    async fn create_shard_dir_safe(
        &self,
        hash: &str,
        guard: &mut HashLockGuard,
    ) -> Result<(), AppError> {
        let storage_dir = self.storage_dir.clone();
        let marker = self.marker_path();
        let require_remote_fs = self.require_remote_fs;
        let objects = self.objects_dir();
        let l1 = objects.join(&hash[0..2]);
        let l2 = l1.join(&hash[2..4]);

        let mut last_err = None;
        for attempt in 0..FUSE_RETRY_ATTEMPTS {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(100 * (1 << (attempt - 1)))).await;
            }
            let storage_dir_c = storage_dir.clone();
            let marker_c = marker.clone();
            let objects_c = objects.clone();
            let l1_c = l1.clone();
            let l2_c = l2.clone();
            let res = self
                .fuse_write
                .run_locked("create_shard_dir", guard, move || {
                    if !is_marker_ready_sync(&storage_dir_c, &marker_c, require_remote_fs) {
                        return Err(AppError::MountUnavailable(format!(
                            "mount marker {} not found or not on remote mount",
                            marker_c.display()
                        )));
                    }
                    if !std::fs::metadata(&objects_c)
                        .map(|m| m.is_dir())
                        .unwrap_or(false)
                    {
                        return Err(AppError::MountUnavailable(format!(
                            "objects directory {} missing",
                            objects_c.display()
                        )));
                    }
                    for dir in [&l1_c, &l2_c] {
                        match std::fs::create_dir(dir) {
                            Ok(()) => {}
                            Err(e) if e.kind() == ErrorKind::AlreadyExists => {}
                            Err(e) if e.kind() == ErrorKind::NotFound => {
                                // Parent vanished mid-operation -> mount dropped.
                                return Err(AppError::MountUnavailable(format!(
                                    "shard parent vanished while creating {}: {e}",
                                    dir.display()
                                )));
                            }
                            Err(e) if is_transient_fuse_error(&e) => return Ok(Err(e)),
                            Err(e) => return Err(classify_fuse_io_error(e, "create shard dir")),
                        }
                    }
                    Ok(Ok(()))
                })
                .await;

            match res {
                Ok(Ok(())) => return Ok(()),
                Ok(Err(e)) if attempt + 1 < FUSE_RETRY_ATTEMPTS => {
                    tracing::warn!(attempt = attempt + 1, error = %e, "retrying transient shard mkdir");
                    last_err = Some(classify_fuse_io_error(e, "create shard dir"));
                }
                Ok(Err(e)) => return Err(classify_fuse_io_error(e, "create shard dir")),
                Err(err) => return Err(err),
            }
        }
        Err(last_err.unwrap_or_else(|| AppError::Internal("create shard dir failed".into())))
    }

    /// Renames a FUSE temp file into place while transferring ownership of `part_guard` into
    /// each FUSE worker turn so that on `StorageTimeout`, `unlink(from)` NEVER races with an
    /// in-flight `rename(from, to)` syscall.
    async fn rename_fuse_with_retry(
        &self,
        from: &Path,
        to: &Path,
        mut guard: Option<&mut HashLockGuard>,
        part_guard: FuseTempGuard,
        allow_overwrite: bool,
    ) -> Result<(), AppError> {
        let mut part_guard_opt = Some(part_guard);
        let mut last_err = None;
        for attempt in 0..FUSE_RETRY_ATTEMPTS {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(100 * (1 << (attempt - 1)))).await;
            }
            let from_c = from.to_path_buf();
            let to_c = to.to_path_buf();
            let active_parts_c = Arc::clone(&self.active_parts);
            let is_retry = attempt > 0;
            let mut pg = part_guard_opt
                .take()
                .ok_or_else(|| AppError::Internal("part guard missing during rename".into()))?;
            let res = self
                .fuse_write
                .run_maybe_locked("rename_fuse", guard.as_deref_mut(), move || {
                    match std::fs::rename(&from_c, &to_c) {
                        Ok(()) => {
                            pg.disarm();
                            Ok(Ok(()))
                        }
                        Err(e)
                            if allow_overwrite
                                && (e.kind() == ErrorKind::AlreadyExists
                                    || e.kind() == ErrorKind::PermissionDenied) =>
                        {
                            // Some FUSE backends (and Windows under sharing constraints) do not
                            // support atomic overwrite via rename(2). Move destination aside to a
                            // `.part-bak-*` backup first (registered in `active_parts` so
                            // concurrent `scan_all()` can never delete it despite preserving the
                            // original file's old mtime) and restore it if the new rename fails.
                            let backup_path = {
                                let mut os = to_c.as_os_str().to_os_string();
                                os.push(format!(".part-bak-{}", Uuid::new_v4()));
                                PathBuf::from(os)
                            };
                            let _bak_reg = ActivePartRegistration::register(
                                backup_path.clone(),
                                active_parts_c,
                            );
                            let backed_up = match std::fs::rename(&to_c, &backup_path) {
                                Ok(()) => true,
                                Err(bk_err) if bk_err.kind() == ErrorKind::NotFound => false,
                                Err(bk_err) if is_transient_fuse_error(&bk_err) => {
                                    return Ok(Err((bk_err, pg)));
                                }
                                Err(bk_err) => {
                                    return Err(classify_fuse_io_error(
                                        bk_err,
                                        "backup existing file before rename",
                                    ));
                                }
                            };
                            match std::fs::rename(&from_c, &to_c) {
                                Ok(()) => {
                                    if backed_up {
                                        remove_fuse_temp_sync(&backup_path);
                                    }
                                    pg.disarm();
                                    Ok(Ok(()))
                                }
                                Err(re) => {
                                    if backed_up {
                                        let mut restored = false;
                                        let mut last_restore_err = None;
                                        for rb_attempt in 0..FUSE_RETRY_ATTEMPTS {
                                            if rb_attempt > 0 {
                                                std::thread::sleep(Duration::from_millis(
                                                    100 * (1u64 << (rb_attempt - 1)),
                                                ));
                                            }
                                            match std::fs::rename(&backup_path, &to_c) {
                                                Ok(()) => {
                                                    restored = true;
                                                    break;
                                                }
                                                Err(rb_err) if is_transient_fuse_error(&rb_err) => {
                                                    last_restore_err = Some(rb_err);
                                                    continue;
                                                }
                                                Err(rb_err) => {
                                                    last_restore_err = Some(rb_err);
                                                    break;
                                                }
                                            }
                                        }
                                        if !restored {
                                            tracing::error!(
                                                backup = %backup_path.display(),
                                                target = %to_c.display(),
                                                error = ?last_restore_err,
                                                "failed to restore backup file after failed overwrite rename"
                                            );
                                        }
                                    }
                                    if is_transient_fuse_error(&re) {
                                        Ok(Err((re, pg)))
                                    } else {
                                        Err(classify_fuse_io_error(re, "rename file"))
                                    }
                                }
                            }
                        }
                        Err(e) if is_retry && e.kind() == ErrorKind::NotFound => {
                            let dst_present =
                                std::fs::metadata(&to_c).map(|m| m.is_file()).unwrap_or(false);
                            let src_gone = matches!(from_c.try_exists(), Ok(false));
                            if dst_present && src_gone {
                                pg.disarm();
                                Ok(Ok(()))
                            } else {
                                Err(classify_fuse_io_error(e, "rename file"))
                            }
                        }
                        Err(e) if is_transient_fuse_error(&e) => Ok(Err((e, pg))),
                        Err(e) => Err(classify_fuse_io_error(e, "rename file")),
                    }
                })
                .await;

            match res {
                Ok(Ok(())) => return Ok(()),
                Ok(Err((e, returned_pg))) if attempt + 1 < FUSE_RETRY_ATTEMPTS => {
                    tracing::warn!(
                        attempt = attempt + 1,
                        error = %e,
                        "transient error renaming file on storage; retrying"
                    );
                    part_guard_opt = Some(returned_pg);
                    last_err = Some(classify_fuse_io_error(e, "rename file"));
                }
                Ok(Err((e, returned_pg))) => {
                    let err = classify_fuse_io_error(e, "rename file");
                    returned_pg.remove_for_error(&err).await;
                    return Err(err);
                }
                Err(err) => return Err(err),
            }
        }
        let err = last_err.unwrap_or_else(|| AppError::Internal("rename failed".into()));
        if let Some(pg) = part_guard_opt {
            pg.remove_for_error(&err).await;
        }
        Err(err)
    }

    async fn write_meta_atomic(
        &self,
        meta_path: &Path,
        meta: &FileMeta,
        guard: &mut HashLockGuard,
    ) -> Result<(), AppError> {
        let bytes = serde_json::to_vec_pretty(meta)
            .map_err(|e| AppError::Internal(format!("serialize meta failed: {e}")))?;
        let parent = meta_path
            .parent()
            .ok_or_else(|| AppError::Internal("meta path has no parent".into()))?;
        let tmp = parent.join(format!("{}.meta.part-{}", meta.hash, Uuid::new_v4()));
        self.write_atomic_file_fuse(&tmp, meta_path, &bytes, Some(guard), true)
            .await
    }

    async fn write_atomic_file_fuse(
        &self,
        tmp: &Path,
        dst: &Path,
        bytes: &[u8],
        mut hash_guard: Option<&mut HashLockGuard>,
        allow_overwrite: bool,
    ) -> Result<(), AppError> {
        self.ensure_closer_healthy()?;
        let mut last_err = None;
        let mut temp_guard_opt: Option<FuseTempGuard> = None;
        for attempt in 0..FUSE_RETRY_ATTEMPTS {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(100 * (1 << (attempt - 1)))).await;
            }
            let tmp_c = tmp.to_path_buf();
            let data = bytes.to_vec();
            let closer_c = Arc::clone(&self.closer);
            let active_c = Arc::clone(&self.active_parts);
            // Use `OwnedFusePartFile` inside the worker closure so even on `StorageTimeout` or
            // task cancellation, `close(2)` ALWAYS runs strictly before `unlink(2)` on the same thread.
            let res = self
                .fuse_write
                .run_maybe_locked("write_atomic_tmp", hash_guard.as_deref_mut(), move || {
                    let mut part = OwnedFusePartFile::create(tmp_c, closer_c, active_c)?;
                    if let Err(e) = part.as_mut_file()?.write_all(&data) {
                        part.close_and_remove_inline();
                        return if is_transient_fuse_error(&e) {
                            Ok(Err((e, "write temp file")))
                        } else {
                            Err(classify_fuse_io_error(e, "write temp file"))
                        };
                    }
                    match part.sync_and_close_for_rename_io()? {
                        Ok(guard) => Ok(Ok(guard)),
                        Err((e, ctx)) if is_transient_fuse_error(&e) => Ok(Err((e, ctx))),
                        Err((e, ctx)) => Err(classify_fuse_io_error(e, ctx)),
                    }
                })
                .await?;
            match res {
                Ok(guard) => {
                    temp_guard_opt = Some(guard);
                    break;
                }
                Err((e, ctx)) if attempt + 1 < FUSE_RETRY_ATTEMPTS => {
                    tracing::warn!(
                        attempt = attempt + 1,
                        context = ctx,
                        error = %e,
                        "transient error writing temp file on storage; retrying"
                    );
                    last_err = Some(classify_fuse_io_error(e, ctx));
                }
                Err((e, ctx)) => return Err(classify_fuse_io_error(e, ctx)),
            }
        }
        let temp_guard = match temp_guard_opt {
            Some(g) => g,
            None => {
                return Err(last_err
                    .unwrap_or_else(|| AppError::Internal("write temp file failed".into())));
            }
        };

        self.rename_fuse_with_retry(tmp, dst, hash_guard, temp_guard, allow_overwrite)
            .await
    }

    async fn read_meta_outcome(&self, hash: &str) -> Result<MetaReadOutcome, AppError> {
        self.read_meta_outcome_on(&self.fuse_write, hash).await
    }

    async fn read_meta_outcome_on(
        &self,
        executor: &FuseExecutor,
        hash: &str,
    ) -> Result<MetaReadOutcome, AppError> {
        let path = self.meta_path(hash)?;
        let mut data_opt = None;
        for attempt in 0..FUSE_RETRY_ATTEMPTS {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(80 * (1 << (attempt - 1)))).await;
            }
            let path_c = path.clone();
            let res = executor
                .run("read_meta", move || match std::fs::read(&path_c) {
                    Ok(data) => Ok(Ok(Some(data))),
                    Err(e) if e.kind() == ErrorKind::NotFound => Ok(Ok(None)),
                    Err(e) if is_transient_fuse_error(&e) => Ok(Err(e)),
                    Err(e) => Err(classify_fuse_io_error(e, "read metadata")),
                })
                .await?;
            match res {
                Ok(found) => {
                    data_opt = found;
                    break;
                }
                Err(e) if attempt + 1 < FUSE_RETRY_ATTEMPTS => {
                    tracing::debug!(hash, attempt = attempt + 1, error = %e, "retrying transient meta read");
                    continue;
                }
                Err(e) => return Err(classify_fuse_io_error(e, "read metadata")),
            }
        }

        let Some(data) = data_opt else {
            return Ok(MetaReadOutcome::Missing);
        };
        match serde_json::from_slice::<FileMeta>(&data) {
            Ok(meta) => {
                if meta.hash != hash || !is_valid_hash(&meta.hash) {
                    Ok(MetaReadOutcome::Corrupt(format!(
                        "metadata hash mismatch (expected {hash}, found {})",
                        meta.hash
                    )))
                } else if i64::try_from(meta.size).is_err() {
                    Ok(MetaReadOutcome::Corrupt(format!(
                        "metadata size {} exceeds i64::MAX",
                        meta.size
                    )))
                } else {
                    Ok(MetaReadOutcome::Found(meta))
                }
            }
            Err(e) => Ok(MetaReadOutcome::Corrupt(e.to_string())),
        }
    }

    pub async fn read_meta(&self, hash: &str) -> Result<FileMeta, AppError> {
        match self.read_meta_outcome(hash).await? {
            MetaReadOutcome::Found(meta) => Ok(meta),
            MetaReadOutcome::Missing => Err(AppError::NotFound(hash.to_string())),
            MetaReadOutcome::Corrupt(e) => {
                Err(AppError::Internal(format!("corrupt meta for {hash}: {e}")))
            }
        }
    }

    /// Reads `.meta.json` for dedup verification (`?verify=1`), treating both missing and corrupt
    /// metadata as `Ok(None)` so callers fall through to upload and repair the metadata file.
    pub async fn read_meta_for_verify(&self, hash: &str) -> Result<Option<FileMeta>, AppError> {
        match self.read_meta_outcome(hash).await? {
            MetaReadOutcome::Found(meta) => Ok(Some(meta)),
            MetaReadOutcome::Missing => Ok(None),
            MetaReadOutcome::Corrupt(err) => {
                tracing::warn!(
                    hash,
                    error = %err,
                    "corrupt metadata detected during ?verify=1; forcing re-upload repair"
                );
                Ok(None)
            }
        }
    }

    async fn stat_blob_optional(&self, hash: &str) -> Result<Option<u64>, AppError> {
        self.stat_blob_optional_on(&self.fuse_write, hash).await
    }

    async fn stat_blob_optional_on(
        &self,
        executor: &FuseExecutor,
        hash: &str,
    ) -> Result<Option<u64>, AppError> {
        let path = self.blob_path(hash)?;
        for attempt in 0..FUSE_RETRY_ATTEMPTS {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(80 * (1 << (attempt - 1)))).await;
            }
            let path_c = path.clone();
            let res = executor
                .run("stat_blob_len", move || match std::fs::metadata(&path_c) {
                    Ok(m) if m.is_file() => Ok(Ok(Some(m.len()))),
                    Ok(_) => Ok(Ok(None)),
                    Err(e) if e.kind() == ErrorKind::NotFound => Ok(Ok(None)),
                    Err(e) if is_transient_fuse_error(&e) => Ok(Err(e)),
                    Err(e) => Err(classify_fuse_io_error(e, "stat blob")),
                })
                .await?;
            match res {
                Ok(found) => return Ok(found),
                Err(e) if attempt + 1 < FUSE_RETRY_ATTEMPTS => {
                    tracing::debug!(hash, attempt = attempt + 1, error = %e, "retrying transient blob stat");
                    continue;
                }
                Err(e) => return Err(classify_fuse_io_error(e, "stat blob")),
            }
        }
        Err(AppError::Internal("stat blob failed".into()))
    }

    /// Stat-only blob length lookup on the write/meta FUSE pool (used by authenticated `?verify=1`).
    pub async fn blob_len(&self, hash: &str) -> Result<u64, AppError> {
        match self.stat_blob_optional_on(&self.fuse_write, hash).await? {
            Some(len) => Ok(len),
            None => {
                self.ensure_mount_ready().await?;
                Err(AppError::NotFound(hash.to_string()))
            }
        }
    }

    /// Stat-only blob length lookup on the isolated public read FUSE pool (HEAD / 304).
    pub async fn blob_len_public(&self, hash: &str) -> Result<u64, AppError> {
        match self.stat_blob_optional_on(&self.fuse_read, hash).await? {
            Some(len) => Ok(len),
            None => {
                self.ensure_mount_ready().await?;
                Err(AppError::NotFound(hash.to_string()))
            }
        }
    }

    /// Read metadata on the isolated public read FUSE pool (fallback for `/f/:hash` cache misses).
    pub async fn read_meta_public(&self, hash: &str) -> Result<FileMeta, AppError> {
        match self.read_meta_outcome_on(&self.fuse_read, hash).await? {
            MetaReadOutcome::Found(meta) => Ok(meta),
            MetaReadOutcome::Missing => Err(AppError::NotFound(hash.to_string())),
            MetaReadOutcome::Corrupt(e) => {
                Err(AppError::Internal(format!("corrupt meta for {hash}: {e}")))
            }
        }
    }

    pub async fn open_blob(&self, hash: &str) -> Result<(FuseBlobReader, u64), AppError> {
        let (reader, len, _) = self.open_blob_maybe_seek(hash, None).await?;
        Ok((reader, len))
    }

    /// Opens a blob on the isolated read FUSE pool, validates an optional HTTP `Range` header
    /// directly against `fstat` length, seeks inline on `Partial`, and closes the FUSE fd inline
    /// on either `416 RangeNotSatisfiable` or `0`-byte full responses (preventing 416 floods and
    /// empty-file GETs from spilling onto `FuseCloser` or hitting SQLite unnecessarily).
    pub async fn open_blob_for_range(
        &self,
        hash: &str,
        range_header: Option<String>,
    ) -> Result<(Option<FuseBlobReader>, u64, crate::server::files::ByteRangeOutcome), AppError> {
        use crate::server::files::{parse_byte_range, ByteRangeOutcome};

        self.ensure_closer_healthy()?;
        let path = self.blob_path(hash)?;
        let mut opened = None;
        for attempt in 0..FUSE_RETRY_ATTEMPTS {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(80 * (1 << (attempt - 1)))).await;
            }
            let path_c = path.clone();
            let range_c = range_header.clone();
            let closer = Arc::clone(&self.closer);
            let res = self
                .fuse_read
                .run("open_blob", move || match std::fs::File::open(&path_c) {
                    Ok(mut f) => match f.metadata() {
                        Ok(m) if !m.is_file() => Ok(Ok(None)),
                        Ok(m) => {
                            let len = m.len();
                            let outcome = match range_c.as_deref() {
                                Some(raw) => match parse_byte_range(raw, len) {
                                    Ok(o) => o,
                                    Err(err) => {
                                        // Close inline on the FUSE thread before returning 416.
                                        drop(f);
                                        return Err(err);
                                    }
                                },
                                None => ByteRangeOutcome::Full,
                            };
                            match outcome {
                                ByteRangeOutcome::Full if len == 0 => {
                                    drop(f);
                                    Ok(Ok(Some((None, 0, outcome, 0))))
                                }
                                ByteRangeOutcome::Full => {
                                    Ok(Ok(Some((Some(FuseFile::new(f, closer)), len, outcome, 0))))
                                }
                                ByteRangeOutcome::Partial { start, .. } => {
                                    if start > 0 {
                                        match f.seek(SeekFrom::Start(start)) {
                                            Ok(_) => {}
                                            Err(e) if is_transient_fuse_error(&e) => {
                                                return Ok(Err(e));
                                            }
                                            Err(e) => {
                                                return Err(classify_fuse_io_error(e, "seek blob"));
                                            }
                                        }
                                    }
                                    Ok(Ok(Some((
                                        Some(FuseFile::new(f, closer)),
                                        len,
                                        outcome,
                                        start,
                                    ))))
                                }
                            }
                        }
                        Err(e) if is_transient_fuse_error(&e) => Ok(Err(e)),
                        Err(e) => Err(classify_fuse_io_error(e, "blob metadata")),
                    },
                    Err(e) if e.kind() == ErrorKind::NotFound => Ok(Ok(None)),
                    Err(e) if is_transient_fuse_error(&e) => Ok(Err(e)),
                    Err(e) => Err(classify_fuse_io_error(e, "open blob")),
                })
                .await?;
            match res {
                Ok(found) => {
                    opened = found;
                    break;
                }
                Err(e) if attempt + 1 < FUSE_RETRY_ATTEMPTS => {
                    tracing::debug!(hash, attempt = attempt + 1, error = %e, "retrying transient open_blob");
                    continue;
                }
                Err(e) => return Err(classify_fuse_io_error(e, "open blob")),
            }
        }
        match opened {
            Some((fuse_file_opt, len, outcome, offset)) => Ok((
                fuse_file_opt.map(|fuse_file| FuseBlobReader {
                    file: Some(fuse_file),
                    offset,
                    executor: Arc::clone(&self.fuse_read),
                }),
                len,
                outcome,
            )),
            None => {
                self.ensure_mount_ready().await?;
                Err(AppError::NotFound(hash.to_string()))
            }
        }
    }

    /// Opens a blob on the isolated read FUSE pool and optionally seeks to `seek_hint` inside
    /// the same FUSE worker job (saving a full queue round-trip for HTTP `Range` requests).
    /// Returns `(reader, total_len, applied_seek_offset)`.
    pub async fn open_blob_maybe_seek(
        &self,
        hash: &str,
        seek_hint: Option<u64>,
    ) -> Result<(FuseBlobReader, u64, Option<u64>), AppError> {
        self.ensure_closer_healthy()?;
        let path = self.blob_path(hash)?;
        let mut opened = None;
        for attempt in 0..FUSE_RETRY_ATTEMPTS {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(80 * (1 << (attempt - 1)))).await;
            }
            let path_c = path.clone();
            let closer = Arc::clone(&self.closer);
            let res = self
                .fuse_read
                .run("open_blob", move || match std::fs::File::open(&path_c) {
                    Ok(mut f) => match f.metadata() {
                        Ok(m) if !m.is_file() => Ok(Ok(None)),
                        Ok(m) => {
                            let len = m.len();
                            let applied_seek = match seek_hint {
                                Some(off) if off > 0 && off < len => {
                                    match f.seek(SeekFrom::Start(off)) {
                                        Ok(_) => Some(off),
                                        Err(e) if is_transient_fuse_error(&e) => {
                                            return Ok(Err(e));
                                        }
                                        Err(e) => {
                                            return Err(classify_fuse_io_error(e, "seek blob"));
                                        }
                                    }
                                }
                                _ => None,
                            };
                            // Wrap inside the FUSE closure so cancellation/timeout while in-flight
                            // never drops a bare `std::fs::File` on a Tokio async worker thread.
                            Ok(Ok(Some((FuseFile::new(f, closer), len, applied_seek))))
                        }
                        Err(e) if is_transient_fuse_error(&e) => Ok(Err(e)),
                        Err(e) => Err(classify_fuse_io_error(e, "blob metadata")),
                    },
                    Err(e) if e.kind() == ErrorKind::NotFound => Ok(Ok(None)),
                    Err(e) if is_transient_fuse_error(&e) => Ok(Err(e)),
                    Err(e) => Err(classify_fuse_io_error(e, "open blob")),
                })
                .await?;
            match res {
                Ok(found) => {
                    opened = found;
                    break;
                }
                Err(e) if attempt + 1 < FUSE_RETRY_ATTEMPTS => {
                    tracing::debug!(hash, attempt = attempt + 1, error = %e, "retrying transient open_blob");
                    continue;
                }
                Err(e) => return Err(classify_fuse_io_error(e, "open blob")),
            }
        }
        match opened {
            Some((fuse_file, len, applied_seek)) => Ok((
                FuseBlobReader {
                    file: Some(fuse_file),
                    offset: applied_seek.unwrap_or(0),
                    executor: Arc::clone(&self.fuse_read),
                },
                len,
                applied_seek,
            )),
            None => {
                self.ensure_mount_ready().await?;
                Err(AppError::NotFound(hash.to_string()))
            }
        }
    }

    pub async fn blob_exists(&self, hash: &str) -> Result<bool, AppError> {
        let path = self.blob_path(hash)?;
        self.fuse_write
            .run("blob_exists", move || {
                path.try_exists()
                    .map_err(|e| classify_fuse_io_error(e, "check blob existence"))
            })
            .await
    }

    async fn remove_file_fuse_with_retry(
        &self,
        path: &Path,
        context: &'static str,
        guard: &mut HashLockGuard,
    ) -> Result<bool, AppError> {
        let storage_dir = self.storage_dir.clone();
        let marker = self.marker_path();
        let require_remote_fs = self.require_remote_fs;
        let mut last_err = None;
        for attempt in 0..FUSE_RETRY_ATTEMPTS {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(100 * (1 << (attempt - 1)))).await;
            }
            let path_c = path.to_path_buf();
            let storage_dir_c = storage_dir.clone();
            let marker_c = marker.clone();
            let res = self
                .fuse_write
                .run_locked("remove_fuse_file", guard, move || {
                    match std::fs::remove_file(&path_c) {
                        Ok(()) => Ok(Ok(true)),
                        Err(e) if e.kind() == ErrorKind::NotFound => {
                            // Distinguish a genuinely absent file from a FUSE mount drop
                            // occurring between the pre-check and `remove_file`.
                            if is_marker_ready_sync(&storage_dir_c, &marker_c, require_remote_fs) {
                                Ok(Ok(false))
                            } else {
                                Err(AppError::MountUnavailable(format!(
                                    "mount marker {} missing during {context}",
                                    marker_c.display()
                                )))
                            }
                        }
                        Err(e) if is_transient_fuse_error(&e) => Ok(Err(e)),
                        Err(e) => Err(classify_fuse_io_error(e, context)),
                    }
                })
                .await;
            match res {
                Ok(Ok(existed)) => return Ok(existed),
                Ok(Err(e)) if attempt + 1 < FUSE_RETRY_ATTEMPTS => {
                    tracing::warn!(attempt = attempt + 1, error = %e, context, "retrying transient remove_file");
                    last_err = Some(classify_fuse_io_error(e, context));
                }
                Ok(Err(e)) => return Err(classify_fuse_io_error(e, context)),
                Err(err) => return Err(err),
            }
        }
        Err(last_err.unwrap_or_else(|| AppError::Internal(format!("{context} failed"))))
    }

    pub async fn delete(&self, hash: &str) -> Result<bool, AppError> {
        let mut guard = self.lock_hash(hash).await?;
        self.delete_locked(hash, &mut guard).await
    }

    pub async fn delete_locked(
        &self,
        hash: &str,
        guard: &mut HashLockGuard,
    ) -> Result<bool, AppError> {
        validate_hash(hash)?;
        if guard.hash() != hash {
            return Err(AppError::Internal(
                "hash lock mismatch during delete_locked".into(),
            ));
        }
        self.ensure_mount_ready().await?;

        let meta = self.meta_path(hash)?;
        let blob = self.blob_path(hash)?;

        // Remove `.meta.json` FIRST and `.blob` SECOND (both with transient retry) so a
        // partial failure never deletes the blob while leaving a ghost metadata/SQLite entry.
        let removed_meta = self
            .remove_file_fuse_with_retry(&meta, "remove metadata", guard)
            .await?;
        let removed_blob = self
            .remove_file_fuse_with_retry(&blob, "remove blob", guard)
            .await?;
        Ok(removed_meta || removed_blob)
    }

    async fn list_l2_shards_for_l1(
        &self,
        d1_name: String,
        d1_path: PathBuf,
    ) -> Result<Vec<(String, String, PathBuf)>, AppError> {
        for attempt in 0..SCAN_RETRY_ATTEMPTS {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(200 * (1 << (attempt - 1)))).await;
            }
            let d1_name_c = d1_name.clone();
            let d1_path_c = d1_path.clone();
            let res = self
                .scan
                .run("scan_l1_dir", move || {
                    let rd = match std::fs::read_dir(&d1_path_c) {
                        Ok(rd) => rd,
                        // bdstore never removes shard directories; a previously enumerated L1 dir
                        // vanishing mid-scan indicates a transient unmount/remount, so abort scan.
                        Err(e) if e.kind() == ErrorKind::NotFound => {
                            return Err(AppError::MountUnavailable(format!(
                                "l1 shard directory {} disappeared during scan",
                                d1_path_c.display()
                            )));
                        }
                        Err(e) if is_transient_fuse_error(&e) => return Ok(Err(e)),
                        Err(e) => return Err(classify_fuse_io_error(e, "read l1 directory")),
                    };
                    let mut shards = Vec::new();
                    for entry_res in rd {
                        let entry = match entry_res {
                            Ok(e) => e,
                            Err(e) if e.kind() == ErrorKind::NotFound => continue,
                            Err(e) if is_transient_fuse_error(&e) => return Ok(Err(e)),
                            Err(e) => {
                                return Err(classify_fuse_io_error(e, "iterate l1 directory"))
                            }
                        };
                        let ft = match entry.file_type() {
                            Ok(ft) => ft,
                            Err(e) if e.kind() == ErrorKind::NotFound => continue,
                            Err(e) if is_transient_fuse_error(&e) => return Ok(Err(e)),
                            Err(e) => return Err(classify_fuse_io_error(e, "read l2 dir type")),
                        };
                        if !ft.is_dir() {
                            continue;
                        }
                        let d2_os = entry.file_name();
                        let Some(d2_name) = d2_os.to_str() else {
                            continue;
                        };
                        if !is_hex_pair(d2_name) {
                            continue;
                        }
                        shards.push((d1_name_c.clone(), d2_name.to_string(), entry.path()));
                    }
                    Ok(Ok(shards))
                })
                .await?;
            match res {
                Ok(shards) => return Ok(shards),
                Err(e) if attempt + 1 < SCAN_RETRY_ATTEMPTS => {
                    tracing::warn!(
                        d1 = %d1_name,
                        attempt = attempt + 1,
                        error = %e,
                        "retrying transient l1 shard scan"
                    );
                }
                Err(e) => return Err(classify_fuse_io_error(e, "read l1 directory")),
            }
        }
        Err(AppError::Internal("scan_l1_dir failed".into()))
    }

    async fn scan_l2_shard(
        &self,
        d1_name: String,
        d2_name: String,
        d2_path: PathBuf,
    ) -> Result<Vec<FileMeta>, AppError> {
        // List shard entries and clean stale `.part-*` files on the isolated scan pool so
        // background reindexing never starves active user uploads/downloads.
        let mut blob_entries = Vec::new();
        for attempt in 0..SCAN_RETRY_ATTEMPTS {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(200 * (1 << (attempt - 1)))).await;
            }
            let active_parts = Arc::clone(&self.active_parts);
            let d1_c = d1_name.clone();
            let d2_c = d2_name.clone();
            let d2_path_c = d2_path.clone();
            let res = self
                .scan
                .run("scan_l2_shard", move || {
                    let rd = match std::fs::read_dir(&d2_path_c) {
                        Ok(rd) => rd,
                        // bdstore never removes shard directories; a previously enumerated L2 dir
                        // vanishing mid-scan indicates a transient unmount/remount, so abort scan.
                        Err(e) if e.kind() == ErrorKind::NotFound => {
                            return Err(AppError::MountUnavailable(format!(
                                "l2 shard directory {} disappeared during scan",
                                d2_path_c.display()
                            )));
                        }
                        Err(e) if is_transient_fuse_error(&e) => return Ok(Err(e)),
                        Err(e) => return Err(classify_fuse_io_error(e, "read shard directory")),
                    };
                    let now = SystemTime::now();
                    let mut blobs = Vec::new();
                    for entry_res in rd {
                        let entry = match entry_res {
                            Ok(e) => e,
                            Err(e) if e.kind() == ErrorKind::NotFound => continue,
                            Err(e) if is_transient_fuse_error(&e) => return Ok(Err(e)),
                            Err(e) => {
                                return Err(classify_fuse_io_error(e, "iterate shard directory"))
                            }
                        };
                        let ft = match entry.file_type() {
                            Ok(ft) => ft,
                            Err(e) if e.kind() == ErrorKind::NotFound => continue,
                            Err(e) if is_transient_fuse_error(&e) => return Ok(Err(e)),
                            Err(e) => return Err(classify_fuse_io_error(e, "read entry file type")),
                        };
                        if !ft.is_file() {
                            continue;
                        }
                        let name = entry.file_name();
                        let Some(name_str) = name.to_str() else {
                            continue;
                        };
                        if name_str.contains(".part-") {
                            let path = entry.path();
                            let is_active = {
                                let set = active_parts.lock().unwrap_or_else(|e| e.into_inner());
                                set.contains(&path)
                            };
                            if !is_active {
                                if let Ok(md) = entry.metadata() {
                                    if let Ok(modified) = md.modified() {
                                        if now.duration_since(modified).unwrap_or_default()
                                            > STALE_PART_AGE
                                        {
                                            tracing::info!(
                                                file = %path.display(),
                                                "removing stale orphan .part-* file"
                                            );
                                            let _ = std::fs::remove_file(&path);
                                        }
                                    }
                                }
                            }
                            continue;
                        }
                        let Some(hash) = name_str.strip_suffix(".blob") else {
                            continue;
                        };
                        if !is_valid_hash(hash) {
                            continue;
                        }
                        if hash[0..2] != d1_c || hash[2..4] != d2_c {
                            continue;
                        }
                        blobs.push((hash.to_string(), entry.path()));
                    }
                    Ok(Ok(blobs))
                })
                .await?;
            match res {
                Ok(blobs) => {
                    blob_entries = blobs;
                    break;
                }
                Err(e) if attempt + 1 < SCAN_RETRY_ATTEMPTS => {
                    tracing::warn!(
                        shard = %format!("{d1_name}/{d2_name}"),
                        attempt = attempt + 1,
                        error = %e,
                        "retrying transient l2 shard scan"
                    );
                }
                Err(e) => return Err(classify_fuse_io_error(e, "read shard directory")),
            }
        }

        let mut shard_results = Vec::with_capacity(blob_entries.len());
        let storage_dir = self.storage_dir.clone();
        let marker_path = self.marker_path();
        let require_remote_fs = self.require_remote_fs;

        // Read metadata and fallback-stat orphan blobs in bounded batches inside `self.scan`
        // worker turns (avoiding per-file channel round-trips while keeping per-batch timeouts).
        for chunk in blob_entries.chunks(SCAN_META_BATCH_SIZE) {
            let batch: Vec<(String, PathBuf, PathBuf)> = chunk
                .iter()
                .map(|(hash, blob_path)| {
                    let meta_path = d2_path.join(format!("{hash}.meta.json"));
                    (hash.clone(), blob_path.clone(), meta_path)
                })
                .collect();
            let storage_dir_c = storage_dir.clone();
            let marker_c = marker_path.clone();

            let batch_timeout = self
                .scan
                .timeout
                .saturating_mul((batch.len() as u32).clamp(2, 8));
            let batch_items = self
                .scan
                .run_with_timeout("scan_shard_meta_batch", batch_timeout, move || {
                    let mut out = Vec::with_capacity(batch.len());
                    for (hash, blob_path, meta_path) in batch {
                        let mut data_opt = None;
                        let mut meta_read_ok = false;
                        let mut last_meta_err = None;
                        for attempt in 0..SCAN_RETRY_ATTEMPTS {
                            if attempt > 0 {
                                std::thread::sleep(Duration::from_millis(
                                    200 * (1u64 << (attempt - 1)),
                                ));
                            }
                            match std::fs::read(&meta_path) {
                                Ok(data) => {
                                    data_opt = Some(data);
                                    meta_read_ok = true;
                                    break;
                                }
                                Err(e) if e.kind() == ErrorKind::NotFound => {
                                    data_opt = None;
                                    meta_read_ok = true;
                                    break;
                                }
                                Err(e) if is_transient_fuse_error(&e) => {
                                    last_meta_err = Some(e);
                                    continue;
                                }
                                Err(e) => {
                                    return Err(classify_fuse_io_error(e, "read metadata"));
                                }
                            }
                        }
                        if !meta_read_ok {
                            let err = last_meta_err
                                .unwrap_or_else(|| std::io::Error::other("read metadata failed"));
                            return Err(classify_fuse_io_error(err, "read metadata"));
                        }

                        let outcome = match data_opt {
                            None => MetaReadOutcome::Missing,
                            Some(data) => match serde_json::from_slice::<FileMeta>(&data) {
                                Ok(meta)
                                    if meta.hash == hash
                                        && is_valid_hash(&meta.hash)
                                        && i64::try_from(meta.size).is_ok() =>
                                {
                                    MetaReadOutcome::Found(meta)
                                }
                                Ok(meta) if i64::try_from(meta.size).is_err() => {
                                    MetaReadOutcome::Corrupt(format!(
                                        "metadata size {} exceeds i64::MAX",
                                        meta.size
                                    ))
                                }
                                Ok(meta) => MetaReadOutcome::Corrupt(format!(
                                    "metadata hash mismatch (expected {hash}, found {})",
                                    meta.hash
                                )),
                                Err(e) => MetaReadOutcome::Corrupt(e.to_string()),
                            },
                        };

                        match outcome {
                            MetaReadOutcome::Found(meta) => out.push(meta),
                            outcome @ (MetaReadOutcome::Missing | MetaReadOutcome::Corrupt(_)) => {
                                if let MetaReadOutcome::Corrupt(err) = outcome {
                                    tracing::warn!(
                                        hash = %hash,
                                        error = %err,
                                        "synthesizing fallback metadata for corrupt meta file during scan"
                                    );
                                }
                                let mut md_opt = None;
                                let mut stat_ok = false;
                                let mut last_stat_err = None;
                                for attempt in 0..SCAN_RETRY_ATTEMPTS {
                                    if attempt > 0 {
                                        std::thread::sleep(Duration::from_millis(
                                            200 * (1u64 << (attempt - 1)),
                                        ));
                                    }
                                    match std::fs::metadata(&blob_path) {
                                        Ok(md) => {
                                            md_opt = Some(md);
                                            stat_ok = true;
                                            break;
                                        }
                                        Err(e) if e.kind() == ErrorKind::NotFound => {
                                            if is_marker_ready_sync(
                                                &storage_dir_c,
                                                &marker_c,
                                                require_remote_fs,
                                            ) {
                                                md_opt = None;
                                                stat_ok = true;
                                                break;
                                            }
                                            return Err(AppError::MountUnavailable(format!(
                                                "mount marker {} missing during scan",
                                                marker_c.display()
                                            )));
                                        }
                                        Err(e) if is_transient_fuse_error(&e) => {
                                            last_stat_err = Some(e);
                                            continue;
                                        }
                                        Err(e) => {
                                            return Err(classify_fuse_io_error(
                                                e,
                                                "stat orphan blob",
                                            ));
                                        }
                                    }
                                }
                                if !stat_ok {
                                    let err = last_stat_err.unwrap_or_else(|| {
                                        std::io::Error::other("stat orphan blob failed")
                                    });
                                    return Err(classify_fuse_io_error(err, "stat orphan blob"));
                                }
                                let Some(md) = md_opt else {
                                    continue;
                                };
                                let created_at = md
                                    .modified()
                                    .ok()
                                    .map(system_time_to_rfc3339)
                                    .unwrap_or_else(|| Utc::now().to_rfc3339());
                                let filename = format!("{}.bin", &hash[..12]);
                                out.push(FileMeta {
                                    hash,
                                    filename,
                                    size: md.len(),
                                    mime: "application/octet-stream".to_string(),
                                    created_at,
                                });
                            }
                        }
                    }
                    Ok(out)
                })
                .await?;
            shard_results.extend(batch_items);
        }

        Ok(shard_results)
    }

    /// Scans `objects/<l1>/<l2>/` concurrently (bounded on both L1 and L2) on the isolated scan
    /// worker pool for all `.blob` files and loads their `.meta.json` (or synthesizes metadata
    /// from file size and mtime for orphan/corrupt `.blob` files). Verifies mount marker both
    /// before and after scanning so a mid-scan unmount never returns an empty/partial snapshot
    /// that could wipe the SQLite index.
    pub async fn scan_all(&self) -> Result<Vec<FileMeta>, AppError> {
        self.ensure_mount_ready().await?;
        let objects = self.objects_dir();

        let mut l1_dirs_opt: Option<Vec<(String, PathBuf)>> = None;
        for attempt in 0..SCAN_RETRY_ATTEMPTS {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(200 * (1 << (attempt - 1)))).await;
            }
            let objects_c = objects.clone();
            let res = self
                .scan
                .run("scan_objects_dir", move || {
                    let rd = match std::fs::read_dir(&objects_c) {
                        Ok(rd) => rd,
                        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Ok(None)),
                        Err(e) if is_transient_fuse_error(&e) => return Ok(Err(e)),
                        Err(e) => return Err(classify_fuse_io_error(e, "read objects directory")),
                    };
                    let mut dirs = Vec::new();
                    for entry_res in rd {
                        let entry = match entry_res {
                            Ok(e) => e,
                            Err(e) if e.kind() == ErrorKind::NotFound => continue,
                            Err(e) if is_transient_fuse_error(&e) => return Ok(Err(e)),
                            Err(e) => {
                                return Err(classify_fuse_io_error(e, "iterate objects directory"))
                            }
                        };
                        let ft = match entry.file_type() {
                            Ok(ft) => ft,
                            Err(e) if e.kind() == ErrorKind::NotFound => continue,
                            Err(e) if is_transient_fuse_error(&e) => return Ok(Err(e)),
                            Err(e) => return Err(classify_fuse_io_error(e, "read l1 dir type")),
                        };
                        if !ft.is_dir() {
                            continue;
                        }
                        let d1_os = entry.file_name();
                        let Some(d1_name) = d1_os.to_str() else {
                            continue;
                        };
                        if !is_hex_pair(d1_name) {
                            continue;
                        }
                        dirs.push((d1_name.to_string(), entry.path()));
                    }
                    Ok(Ok(Some(dirs)))
                })
                .await?;
            match res {
                Ok(found) => {
                    l1_dirs_opt = found;
                    break;
                }
                Err(e) if attempt + 1 < SCAN_RETRY_ATTEMPTS => {
                    tracing::warn!(attempt = attempt + 1, error = %e, "retrying transient objects dir scan");
                }
                Err(e) => return Err(classify_fuse_io_error(e, "read objects directory")),
            }
        }

        let Some(l1_dirs) = l1_dirs_opt else {
            self.ensure_mount_ready().await?;
            return Ok(Vec::new());
        };

        // Enumerate L2 shards across all L1 directories with bounded concurrency.
        let mut l2_shards = Vec::new();
        let mut l1_stream = stream::iter(l1_dirs)
            .map(|(d1, path)| self.list_l2_shards_for_l1(d1, path))
            .buffer_unordered(SCAN_SHARD_CONCURRENCY);
        while let Some(res) = l1_stream.next().await {
            let mut shards = res?;
            l2_shards.append(&mut shards);
        }

        // Scan L2 shards concurrently (bounded).
        let mut results = Vec::new();
        let mut shard_stream = stream::iter(l2_shards)
            .map(|(d1, d2, path)| self.scan_l2_shard(d1, d2, path))
            .buffer_unordered(SCAN_SHARD_CONCURRENCY);
        while let Some(shard_res) = shard_stream.next().await {
            let mut items = shard_res?;
            results.append(&mut items);
        }

        // Critical post-scan mount verification: if FUSE dropped mid-scan, fail instead of wiping index.
        self.ensure_mount_ready().await?;
        Ok(results)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn parses_linux_mountinfo_for_docker_and_fuse_mounts() {
        let mountinfo = "\
101 1 0:42 / / rw,relatime - overlay overlay rw,lowerdir=/a,upperdir=/b
102 101 8:1 /mnt/baidu /mnt/baidu rw,relatime master:7 - ext4 /dev/sda1 rw
103 102 0:55 / /mnt/baidu/cloud\\040drive rw,nosuid,nodev shared:12 - fuse.clouddrive CloudDrive rw
104 102 0:56 / /mnt/baidu2 rw,nosuid,nodev - fuse /dev/fuse rw
";
        // Docker container with unmounted bind-dir: /mnt/baidu is host ext4 (local), NOT FUSE!
        let unmounted = parse_mountinfo_fstype(mountinfo, Path::new("/mnt/baidu/bdstore")).unwrap();
        assert_eq!(unmounted, "ext4");
        assert!(!is_remote_or_fuse_fstype(&unmounted));

        // CloudDrive2 mounted under path with space (\040)
        let mounted_space =
            parse_mountinfo_fstype(mountinfo, Path::new("/mnt/baidu/cloud drive/bdstore")).unwrap();
        assert_eq!(mounted_space, "fuse.clouddrive");
        assert!(is_remote_or_fuse_fstype(&mounted_space));

        // Plain fuse mount; boundary check ensures /mnt/baidu doesn't false-match /mnt/baidu2
        let mounted_fuse = parse_mountinfo_fstype(mountinfo, Path::new("/mnt/baidu2/sub")).unwrap();
        assert_eq!(mounted_fuse, "fuse");
        assert!(is_remote_or_fuse_fstype(&mounted_fuse));

        // Root overlayfs is local
        let root_fs = parse_mountinfo_fstype(mountinfo, Path::new("/var/lib/bdstore")).unwrap();
        assert_eq!(root_fs, "overlay");
        assert!(!is_remote_or_fuse_fstype(&root_fs));

        // Malformed lines earlier in mountinfo must be skipped rather than aborting parsing
        let with_malformed = format!("malformed - ext4 /dev/sda1 rw\n{mountinfo}");
        let after_bad = parse_mountinfo_fstype(
            &with_malformed,
            Path::new("/mnt/baidu/cloud drive/bdstore"),
        )
        .unwrap();
        assert_eq!(after_bad, "fuse.clouddrive");
    }

    #[test]
    fn unsupported_sync_error_never_swallows_permission_denied() {
        assert!(!is_unsupported_sync_error(&std::io::Error::new(
            ErrorKind::PermissionDenied,
            "EACCES"
        )));
        assert!(is_unsupported_sync_error(&std::io::Error::new(
            ErrorKind::Unsupported,
            "unsupported"
        )));
        assert!(is_unsupported_sync_error(&std::io::Error::new(
            ErrorKind::InvalidInput,
            "EINVAL"
        )));

        // Sync/close timeout scales with file size for CloudDrive2 deferred flush
        let base = Duration::from_secs(60);
        assert_eq!(compute_sync_part_timeout(base, 0), Duration::from_secs(180));
        assert_eq!(
            compute_sync_part_timeout(base, 2 * 1024 * 1024 * 1024),
            Duration::from_secs(180 + 4096)
        );
        assert_eq!(
            compute_sync_part_timeout(base, 100 * 1024 * 1024 * 1024),
            Duration::from_secs(7200)
        );
    }

    #[tokio::test]
    async fn min_free_disk_reserve_and_combined_open_seek_work() {
        let netdisk = TempDir::new().unwrap();
        let local = TempDir::new().unwrap();
        let staging_dir = local.path().join("staging");

        let avail = available_disk_bytes(local.path()).expect("OS should report free disk bytes");
        assert!(avail > 0);
        // Relative non-existent single-component path falls back to "." instead of returning None
        assert!(available_disk_bytes(Path::new("nonexistent-rel-staging-dir")).is_some());
        // Fallible SystemTime conversion never panics on epoch/normal timestamps
        assert!(DateTime::parse_from_rfc3339(&system_time_to_rfc3339(SystemTime::UNIX_EPOCH)).is_ok());

        // Unsatisfiable free-disk reserve immediately rejects staging with InsufficientStorage (507)
        let strict_store = CasStorage::try_with_all_options(
            netdisk.path().to_path_buf(),
            staging_dir.clone(),
            None,
            u64::MAX,
            false,
            Duration::from_secs(10),
            8,
        )
        .unwrap();
        let err = strict_store.begin_staging(None).await.err().unwrap();
        assert!(matches!(err, AppError::InsufficientStorage(_)));

        // Combined open_blob_maybe_seek reads exact slice in a single FUSE turn
        let store = CasStorage::new(netdisk.path().to_path_buf(), staging_dir);
        store.init_storage().await.unwrap();
        let mut w = store.begin_staging(None).await.unwrap();
        w.write_chunk(b"0123456789abcdef").await.unwrap();
        let staged = w.finish().await.unwrap();
        let out = store.commit_staged(staged, "seek.bin").await.unwrap();

        let (reader, total, applied) = store
            .open_blob_maybe_seek(&out.meta.hash, Some(6))
            .await
            .unwrap();
        assert_eq!(total, 16);
        assert_eq!(applied, Some(6));
        let mut partial = Box::pin(reader.into_stream(Some(4), 64 * 1024));
        let mut partial_bytes = Vec::new();
        while let Some(chunk) = partial.next().await {
            partial_bytes.extend_from_slice(&chunk.unwrap());
        }
        assert_eq!(partial_bytes, b"6789");
        assert_eq!(
            store.pending_fuse_closes(),
            0,
            "completed Range reads should close inline without queuing onto FuseCloser"
        );

        // Invalid Range (416) via open_blob_for_range closes fd inline without hitting FuseCloser
        let range_err = store
            .open_blob_for_range(&out.meta.hash, Some("bytes=999-1000".into()))
            .await
            .err()
            .unwrap();
        assert!(matches!(
            range_err,
            AppError::RangeNotSatisfiable { total: 16 }
        ));
        assert_eq!(store.pending_fuse_closes(), 0);

        // Corrupt metadata with size > i64::MAX must be treated as corrupt (never poisoning reindex)
        let overflow_meta = FileMeta {
            hash: out.meta.hash.clone(),
            filename: "overflow.bin".into(),
            size: u64::MAX,
            mime: "application/octet-stream".into(),
            created_at: Utc::now().to_rfc3339(),
        };
        std::fs::write(
            store.meta_path(&out.meta.hash).unwrap(),
            serde_json::to_vec(&overflow_meta).unwrap(),
        )
        .unwrap();
        assert!(matches!(
            store.read_meta(&out.meta.hash).await,
            Err(AppError::Internal(_))
        ));
        let scanned = store.scan_all().await.unwrap();
        assert_eq!(scanned.len(), 1);
        assert_eq!(scanned[0].size, 16);
    }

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
        assert_eq!(sanitize_filename(&long_name, h).len(), 200);

        let long_cjk = "测".repeat(100); // 300 UTF-8 bytes
        assert!(sanitize_filename(&long_cjk, h).len() <= 200);

        let long_cjk_pdf = format!("{}.pdf", "测".repeat(80)); // 244 UTF-8 bytes
        let sanitized_pdf = sanitize_filename(&long_cjk_pdf, h);
        assert!(sanitized_pdf.len() <= 200);
        assert!(sanitized_pdf.ends_with(".pdf"));
        assert_eq!(detect_mime(&sanitized_pdf), "application/pdf");
    }

    #[test]
    fn data_dir_lock_prevents_concurrent_instances() {
        let dir = TempDir::new().unwrap();
        let lock1 = DataDirLock::acquire(dir.path()).unwrap();
        let err = DataDirLock::acquire(dir.path()).err().unwrap();
        assert!(matches!(err, AppError::Conflict(_)));
        drop(lock1);
        let _lock2 = DataDirLock::acquire(dir.path()).unwrap();
    }

    #[tokio::test]
    async fn stage_commit_dedup_read_delete_and_mount_guard() {
        let netdisk = TempDir::new().unwrap();
        let local = TempDir::new().unwrap();
        let staging_dir = local.path().join("staging");
        let store = CasStorage::new(netdisk.path().to_path_buf(), staging_dir.clone());

        // Without marker, mount check fails
        assert!(!store.is_mount_ready().await);
        assert!(matches!(
            store.ensure_mount_ready().await,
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
        assert_eq!(store.staging_used_bytes(), 0);

        // Initialize storage creates objects/ and .bdstore-format marker
        store.init_storage().await.unwrap();
        assert!(store.is_mount_ready().await);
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
        assert_eq!(store.staging_used_bytes(), 0);

        // Duplicate upload deduplicates and preserves original filename
        let mut w2 = store.begin_staging(None).await.unwrap();
        w2.write_chunk(b"hello baidu").await.unwrap();
        let staged2 = w2.finish().await.unwrap();
        let out2 = store.commit_staged(staged2, "other.txt").await.unwrap();
        assert!(out2.deduplicated);
        assert_eq!(out2.meta.hash, out1.meta.hash);
        assert_eq!(out2.meta.filename, "hello.txt");

        // Truncated/corrupt blob on disk is repaired on re-upload instead of blind dedup
        std::fs::write(store.blob_path(&out1.meta.hash).unwrap(), b"short").unwrap();
        let mut w_fix = store.begin_staging(None).await.unwrap();
        w_fix.write_chunk(b"hello baidu").await.unwrap();
        let staged_fix = w_fix.finish().await.unwrap();
        let out_fix = store
            .commit_staged(staged_fix, "hello.txt")
            .await
            .unwrap();
        assert!(!out_fix.deduplicated);
        assert_eq!(
            std::fs::read(store.blob_path(&out1.meta.hash).unwrap()).unwrap(),
            b"hello baidu"
        );

        // Read back blob bytes, blob_len, and meta
        let meta = store.read_meta(&out1.meta.hash).await.unwrap();
        assert_eq!(meta, out_fix.meta);
        assert_eq!(store.blob_len(&out1.meta.hash).await.unwrap(), 11);
        let (f, len) = store.open_blob(&out1.meta.hash).await.unwrap();
        assert_eq!(len, 11);
        let buf = f.read_to_end().await.unwrap();
        assert_eq!(buf, b"hello baidu");

        // Scan finds the uploaded file
        let scanned = store.scan_all().await.unwrap();
        assert_eq!(scanned.len(), 1);
        assert_eq!(scanned[0], out_fix.meta);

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

        // Mismatched hash inside .meta.json is treated as corrupt (never indexed under wrong key)
        let bogus_meta = FileMeta {
            hash: "0000000000000000000000000000000000000000000000000000000000000000".into(),
            filename: "spoofed.txt".into(),
            size: 11,
            mime: "text/plain".into(),
            created_at: Utc::now().to_rfc3339(),
        };
        std::fs::write(
            store.meta_path(orphan_hash).unwrap(),
            serde_json::to_vec(&bogus_meta).unwrap(),
        )
        .unwrap();
        assert!(matches!(
            store.read_meta(orphan_hash).await,
            Err(AppError::Internal(_))
        ));

        // Max upload limit enforced and staging temp cleaned up on drop
        let mut w3 = store.begin_staging(Some(4)).await.unwrap();
        let err = w3.write_chunk(b"12345").await.unwrap_err();
        assert!(matches!(err, AppError::PayloadTooLarge(4)));
        drop(w3);
        let remaining: Vec<_> = std::fs::read_dir(&staging_dir).unwrap().collect();
        assert!(remaining.is_empty());
        assert_eq!(store.staging_used_bytes(), 0);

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

    #[tokio::test]
    async fn staging_quota_enforced_and_released_on_drop() {
        let netdisk = TempDir::new().unwrap();
        let local = TempDir::new().unwrap();
        let staging_dir = local.path().join("staging");
        let store = CasStorage::with_options(
            netdisk.path().to_path_buf(),
            staging_dir.clone(),
            Some(10),
            Duration::from_secs(10),
        );
        store.init_storage().await.unwrap();

        let mut w1 = store.begin_staging(None).await.unwrap();
        w1.write_chunk(b"123456").await.unwrap();
        assert_eq!(store.staging_used_bytes(), 6);

        let mut w2 = store.begin_staging(None).await.unwrap();
        let err = w2.write_chunk(b"abcde").await.unwrap_err();
        assert!(matches!(err, AppError::InsufficientStorage(_)));
        assert_eq!(store.staging_used_bytes(), 6);

        // Dropping w1 frees the quota for w2
        drop(w1);
        assert_eq!(store.staging_used_bytes(), 0);
        w2.write_chunk(b"abcde").await.unwrap();
        assert_eq!(store.staging_used_bytes(), 5);
        drop(w2);
        assert_eq!(store.staging_used_bytes(), 0);
    }

    #[tokio::test]
    async fn concurrent_commit_deduplicates_without_leaking_part_files() {
        let netdisk = TempDir::new().unwrap();
        let local = TempDir::new().unwrap();
        let staging_dir = local.path().join("staging");
        let store = Arc::new(CasStorage::new(
            netdisk.path().to_path_buf(),
            staging_dir.clone(),
        ));
        store.init_storage().await.unwrap();

        let payload = vec![0xABu8; 300 * 1024]; // > 256 KiB copy buffer
        let mut handles = Vec::new();
        for i in 0..8 {
            let store = Arc::clone(&store);
            let data = payload.clone();
            handles.push(tokio::spawn(async move {
                let mut w = store.begin_staging(None).await.unwrap();
                w.write_chunk(&data).await.unwrap();
                let staged = w.finish().await.unwrap();
                store
                    .commit_staged(staged, &format!("parallel-{i}.bin"))
                    .await
                    .unwrap()
            }));
        }

        let mut outcomes = Vec::new();
        for h in handles {
            outcomes.push(h.await.unwrap());
        }

        let hash = outcomes[0].meta.hash.clone();
        assert!(outcomes.iter().all(|o| o.meta.hash == hash));
        let fresh_count = outcomes.iter().filter(|o| !o.deduplicated).count();
        let dedup_count = outcomes.iter().filter(|o| o.deduplicated).count();
        assert_eq!(fresh_count, 1);
        assert_eq!(dedup_count, 7);

        let shard = store.shard_dir(&hash).unwrap();
        let part_files: Vec<_> = std::fs::read_dir(&shard)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().contains(".part-"))
            .collect();
        assert!(part_files.is_empty(), "no .part-* files should remain");
        assert_eq!(std::fs::read_dir(&staging_dir).unwrap().count(), 0);
        assert_eq!(store.staging_used_bytes(), 0);
    }

    #[tokio::test]
    async fn post_init_mount_drop_blocks_operations_and_cleans_temp_files() {
        let netdisk = TempDir::new().unwrap();
        let local = TempDir::new().unwrap();
        let staging_dir = local.path().join("staging");
        let store = CasStorage::new(netdisk.path().to_path_buf(), staging_dir.clone());
        store.init_storage().await.unwrap();

        let mut w = store.begin_staging(None).await.unwrap();
        w.write_chunk(b"initial payload").await.unwrap();
        let staged = w.finish().await.unwrap();
        let existing = store.commit_staged(staged, "init.txt").await.unwrap();

        // Simulate FUSE mount disappearing after init
        std::fs::remove_file(store.marker_path()).unwrap();
        assert!(!store.is_mount_ready().await);

        let mut w2 = store.begin_staging(None).await.unwrap();
        w2.write_chunk(b"after drop").await.unwrap();
        let staged2 = w2.finish().await.unwrap();
        assert!(matches!(
            store.commit_staged(staged2, "after.txt").await,
            Err(AppError::MountUnavailable(_))
        ));
        assert_eq!(std::fs::read_dir(&staging_dir).unwrap().count(), 0);

        assert!(matches!(
            store.delete(&existing.meta.hash).await,
            Err(AppError::MountUnavailable(_))
        ));
        assert!(matches!(
            store.scan_all().await,
            Err(AppError::MountUnavailable(_))
        ));

        let missing_hash = "0000000000000000000000000000000000000000000000000000000000000000";
        assert!(matches!(
            store.open_blob(missing_hash).await,
            Err(AppError::MountUnavailable(_))
        ));

        // Verify no .part-* files exist under objects/
        fn has_part_files(dir: &Path) -> bool {
            let Ok(entries) = std::fs::read_dir(dir) else {
                return false;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    if has_part_files(&path) {
                        return true;
                    }
                } else if entry.file_name().to_string_lossy().contains(".part-") {
                    return true;
                }
            }
            false
        }
        assert!(!has_part_files(&store.objects_dir()));
    }

    #[tokio::test]
    async fn scan_all_preserves_active_part_files_even_if_old() {
        let netdisk = TempDir::new().unwrap();
        let local = TempDir::new().unwrap();
        let staging_dir = local.path().join("staging");
        let store = CasStorage::new(netdisk.path().to_path_buf(), staging_dir);
        store.init_storage().await.unwrap();

        let h = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08";
        let shard = store.shard_dir(h).unwrap();
        std::fs::create_dir_all(&shard).unwrap();
        let active_part = shard.join(format!("{h}.blob.part-active"));
        std::fs::write(&active_part, b"in-progress").unwrap();
        // Register as active upload
        let mut guard = FuseTempGuard::new(
            active_part.clone(),
            Arc::clone(&store.closer),
            Arc::clone(&store.active_parts),
        );

        let scanned = store.scan_all().await.unwrap();
        assert!(scanned.is_empty());
        assert!(active_part.exists(), "active .part-* file must not be deleted by scan_all");
        guard.disarm();
        let _ = std::fs::remove_file(&active_part);
    }

    #[tokio::test]
    async fn upload_limit_boundary_zero_byte_and_corrupt_meta_recovery() {
        let netdisk = TempDir::new().unwrap();
        let local = TempDir::new().unwrap();
        let staging_dir = local.path().join("staging");
        let store = CasStorage::new(netdisk.path().to_path_buf(), staging_dir.clone());
        store.init_storage().await.unwrap();

        // Exact max_upload_bytes boundary: written == limit succeeds
        let mut w_exact = store.begin_staging(Some(5)).await.unwrap();
        w_exact.write_chunk(b"12345").await.unwrap();
        let staged_exact = w_exact.finish().await.unwrap();
        assert_eq!(staged_exact.size, 5);
        let exact_out = store
            .commit_staged(staged_exact, "exact.txt")
            .await
            .unwrap();
        assert_eq!(exact_out.meta.size, 5);

        // written == limit + 1 fails and cleans up staging file
        let mut w_over = store.begin_staging(Some(5)).await.unwrap();
        w_over.write_chunk(b"12345").await.unwrap();
        let err = w_over.write_chunk(b"6").await.unwrap_err();
        assert!(matches!(err, AppError::PayloadTooLarge(5)));
        drop(w_over);
        assert_eq!(std::fs::read_dir(&staging_dir).unwrap().count(), 0);

        // Zero-byte file upload
        let w_empty = store.begin_staging(Some(0)).await.unwrap();
        let staged_empty = w_empty.finish().await.unwrap();
        assert_eq!(staged_empty.size, 0);
        assert_eq!(
            staged_empty.hash,
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        let empty_out = store
            .commit_staged(staged_empty, "empty.txt")
            .await
            .unwrap();
        assert!(!empty_out.deduplicated);
        assert_eq!(empty_out.meta.size, 0);
        let (_f, len) = store.open_blob(&empty_out.meta.hash).await.unwrap();
        assert_eq!(len, 0);

        // Corrupt .meta.json: read_meta fails, scan_all synthesizes fallback, commit_staged repairs
        let meta_path = store.meta_path(&exact_out.meta.hash).unwrap();
        std::fs::write(&meta_path, b"{not valid json").unwrap();
        assert!(matches!(
            store.read_meta(&exact_out.meta.hash).await,
            Err(AppError::Internal(_))
        ));

        // Also plant stray directories & misplaced blobs that scan_all must ignore
        let stray_non_hex = store.objects_dir().join("zz").join("00");
        std::fs::create_dir_all(&stray_non_hex).unwrap();
        std::fs::write(
            stray_non_hex.join(format!("{}.blob", exact_out.meta.hash)),
            b"stray",
        )
        .unwrap();
        let wrong_shard = store.objects_dir().join("aa").join("bb");
        std::fs::create_dir_all(&wrong_shard).unwrap();
        std::fs::write(
            wrong_shard.join(format!("{}.blob", exact_out.meta.hash)),
            b"misplaced",
        )
        .unwrap();

        let scanned = store.scan_all().await.unwrap();
        assert_eq!(scanned.len(), 2);
        let corrupt_fallback = scanned
            .iter()
            .find(|m| m.hash == exact_out.meta.hash)
            .expect("corrupt meta blob should be synthesized during scan_all");
        assert_eq!(
            corrupt_fallback.filename,
            format!("{}.bin", &exact_out.meta.hash[..12])
        );
        assert_eq!(corrupt_fallback.size, 5);
        assert_eq!(corrupt_fallback.mime, "application/octet-stream");

        // Re-uploading identical content repairs the corrupt .meta.json
        let mut w_repair = store.begin_staging(None).await.unwrap();
        w_repair.write_chunk(b"12345").await.unwrap();
        let staged_repair = w_repair.finish().await.unwrap();
        let repaired = store
            .commit_staged(staged_repair, "repaired.txt")
            .await
            .unwrap();
        assert!(repaired.deduplicated);
        assert_eq!(repaired.meta.filename, "repaired.txt");
        assert_eq!(
            store.read_meta(&exact_out.meta.hash).await.unwrap(),
            repaired.meta
        );
    }
}
