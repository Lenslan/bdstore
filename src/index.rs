use crate::error::AppError;
use crate::storage::FileMeta;
use rusqlite::{params, Connection, ErrorCode, OpenFlags, OptionalExtension, Row};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

const MIN_LIST_LIMIT: u32 = 1;
const MAX_LIST_LIMIT: u32 = 200;
pub const MAX_SEARCH_QUERY_BYTES: usize = 256;
pub const POINT_READ_POOL_SIZE: usize = 4;
pub const LIST_READ_POOL_SIZE: usize = 4;
const READ_POOL_CHECKOUT_TIMEOUT: Duration = Duration::from_secs(10);

const DROP_FTS_TRIGGERS_SQL: &str = "
DROP TRIGGER IF EXISTS files_ai;
DROP TRIGGER IF EXISTS files_ad;
DROP TRIGGER IF EXISTS files_au;
";

const CREATE_FTS_TRIGGERS_SQL: &str = "
CREATE TRIGGER files_ai AFTER INSERT ON files BEGIN
    INSERT INTO files_fts(rowid, filename)
    VALUES (new.rowid, new.filename);
END;
CREATE TRIGGER files_ad AFTER DELETE ON files BEGIN
    INSERT INTO files_fts(files_fts, rowid, filename)
    VALUES('delete', old.rowid, old.filename);
END;
CREATE TRIGGER files_au AFTER UPDATE ON files BEGIN
    INSERT INTO files_fts(files_fts, rowid, filename)
    VALUES('delete', old.rowid, old.filename);
    INSERT INTO files_fts(rowid, filename)
    VALUES (new.rowid, new.filename);
END;
";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexStats {
    pub total_files: u64,
    pub total_bytes: u64,
}

struct ReadPool {
    conns: Mutex<Vec<Connection>>,
    available: Condvar,
}

impl ReadPool {
    fn open(path: &Path, size: usize) -> Result<Self, rusqlite::Error> {
        let mut conns = Vec::with_capacity(size);
        let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        for _ in 0..size {
            let conn = Connection::open_with_flags(path, flags)?;
            conn.execute_batch(
                "
                PRAGMA busy_timeout = 5000;
                PRAGMA query_only = ON;
                ",
            )?;
            conns.push(conn);
        }
        Ok(Self {
            conns: Mutex::new(conns),
            available: Condvar::new(),
        })
    }

    fn checkout(&self) -> Result<ReadConnGuard<'_>, AppError> {
        let deadline = Instant::now() + READ_POOL_CHECKOUT_TIMEOUT;
        let mut guard = self.conns.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if let Some(conn) = guard.pop() {
                return Ok(ReadConnGuard {
                    pool: self,
                    conn: Some(conn),
                });
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(AppError::TooManyRequests(
                    "SQLite read pool busy; please retry".into(),
                ));
            }
            let (next_guard, wait_res) = self
                .available
                .wait_timeout(guard, remaining)
                .unwrap_or_else(|e| e.into_inner());
            guard = next_guard;
            if wait_res.timed_out() && guard.is_empty() {
                return Err(AppError::TooManyRequests(
                    "SQLite read pool busy; please retry".into(),
                ));
            }
        }
    }
}

struct ReadConnGuard<'a> {
    pool: &'a ReadPool,
    conn: Option<Connection>,
}

impl std::ops::Deref for ReadConnGuard<'_> {
    type Target = Connection;

    fn deref(&self) -> &Self::Target {
        self.conn.as_ref().expect("reader connection already taken")
    }
}

impl Drop for ReadConnGuard<'_> {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            let mut guard = self.pool.conns.lock().unwrap_or_else(|e| e.into_inner());
            guard.push(conn);
            self.pool.available.notify_one();
        }
    }
}

#[derive(Clone)]
pub struct FileIndex {
    writer: Arc<Mutex<Connection>>,
    point_readers: Arc<ReadPool>,
    list_readers: Arc<ReadPool>,
    fts_enabled: bool,
    cached_total_files: Arc<AtomicU64>,
    cached_total_bytes: Arc<AtomicU64>,
}

fn is_corrupt_error(err: &rusqlite::Error) -> bool {
    matches!(
        err.sqlite_error_code(),
        Some(ErrorCode::DatabaseCorrupt | ErrorCode::NotADatabase)
    )
}

fn remove_sqlite_files(path: &Path) {
    let base = path.as_os_str().to_os_string();
    let _ = std::fs::remove_file(path);
    for suffix in ["-wal", "-shm", "-journal"] {
        let mut p = base.clone();
        p.push(suffix);
        let _ = std::fs::remove_file(Path::new(&p));
    }
}

fn verify_integrity(conn: &Connection) -> Result<(), rusqlite::Error> {
    let result: String = conn.query_row("PRAGMA quick_check(1)", [], |row| row.get(0))?;
    if result.eq_ignore_ascii_case("ok") {
        Ok(())
    } else {
        Err(rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error {
                code: ErrorCode::DatabaseCorrupt,
                extended_code: rusqlite::ffi::SQLITE_CORRUPT,
            },
            Some(format!("quick_check failed: {result}")),
        ))
    }
}

impl FileIndex {
    pub fn open(path: &Path) -> Result<Self, AppError> {
        Self::open_inner(path).map_err(AppError::from)
    }

    /// Opens the local SQLite index; if the database file is corrupted, removes it
    /// and recreates an empty index so the server can recover via background reindex.
    /// Returns `(index, recovered)`.
    pub fn open_or_recover(path: &Path) -> Result<(Self, bool), AppError> {
        match Self::open_inner(path) {
            Ok(idx) => Ok((idx, false)),
            Err(err) if is_corrupt_error(&err) => {
                tracing::warn!(
                    path = %path.display(),
                    error = %err,
                    "local SQLite index is corrupt; recreating fresh index for rebuild"
                );
                remove_sqlite_files(path);
                let idx = Self::open_inner(path)?;
                Ok((idx, true))
            }
            Err(err) => Err(AppError::from(err)),
        }
    }

    fn open_inner(path: &Path) -> Result<Self, rusqlite::Error> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                if let Err(io_err) = std::fs::create_dir_all(parent) {
                    return Err(rusqlite::Error::ToSqlConversionFailure(Box::new(io_err)));
                }
            }
        }

        let mut conn = Connection::open(path)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
        }
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        verify_integrity(&conn)?;

        let _ = conn.execute_batch("PRAGMA auto_vacuum = INCREMENTAL;");

        let wal_enabled = match conn.query_row("PRAGMA journal_mode = WAL;", [], |row| {
            row.get::<_, String>(0)
        }) {
            Ok(mode) if mode.eq_ignore_ascii_case("wal") => true,
            Ok(mode) => {
                tracing::warn!(
                    path = %path.display(),
                    actual_mode = %mode,
                    "SQLite did not enter WAL mode; enforcing DELETE journal with synchronous=FULL"
                );
                let _ = conn.execute_batch("PRAGMA journal_mode = DELETE;");
                false
            }
            Err(wal_err) => {
                tracing::warn!(
                    path = %path.display(),
                    error = %wal_err,
                    "failed to enable SQLite WAL mode; falling back to DELETE journal with synchronous=FULL"
                );
                let _ = conn.execute_batch("PRAGMA journal_mode = DELETE;");
                false
            }
        };

        let sync_pragma = if wal_enabled {
            "PRAGMA synchronous = NORMAL;"
        } else {
            "PRAGMA synchronous = FULL;"
        };
        conn.execute_batch(sync_pragma)?;

        conn.execute_batch(
            "
            PRAGMA busy_timeout = 5000;
            CREATE TABLE IF NOT EXISTS files (
                hash       TEXT PRIMARY KEY,
                filename   TEXT NOT NULL,
                size       INTEGER NOT NULL,
                mime       TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
            DROP INDEX IF EXISTS idx_files_created_at;
            DROP INDEX IF EXISTS idx_files_filename;
            CREATE INDEX IF NOT EXISTS idx_files_created_at_hash
                ON files(created_at DESC, hash ASC);
            ",
        )?;

        let existing_fts_sql: Option<String> = conn
            .query_row(
                "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'files_fts'",
                [],
                |row| row.get(0),
            )
            .optional()?;
        let trigger_count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'trigger' AND name IN ('files_ai', 'files_ad', 'files_au')",
            [],
            |row| row.get(0),
        )?;

        // Index only `filename` in FTS5 (SHA-256 `hash` prefix search uses the PRIMARY KEY B-tree
        // directly, cutting FTS5 size and rebuild cost by ~70%). Run creation, trigger installation,
        // and initial `'rebuild'` inside a single ACID transaction so crash/ENOSPC can never leave
        // `files_fts` out of sync.
        let needs_fts_init = match existing_fts_sql.as_deref() {
            None => true,
            Some(sql) => sql.contains("hash") || trigger_count != 3,
        };

        let fts_enabled = if needs_fts_init {
            let init_res: rusqlite::Result<()> = (|| {
                let tx = conn.transaction()?;
                tx.execute_batch(DROP_FTS_TRIGGERS_SQL)?;
                tx.execute_batch(
                    "
                    DROP TABLE IF EXISTS files_fts;
                    CREATE VIRTUAL TABLE files_fts USING fts5(
                        filename,
                        content='files',
                        content_rowid='rowid',
                        tokenize='trigram'
                    );
                    ",
                )?;
                tx.execute_batch(CREATE_FTS_TRIGGERS_SQL)?;
                tx.execute_batch("INSERT INTO files_fts(files_fts) VALUES('rebuild');")?;
                tx.commit()?;
                Ok(())
            })();
            match init_res {
                Ok(()) => true,
                Err(err) => {
                    tracing::warn!(error = %err, "SQLite FTS5 trigram initialization failed; falling back to LIKE search");
                    false
                }
            }
        } else {
            true
        };

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let base = path.as_os_str().to_os_string();
            for suffix in ["-wal", "-shm"] {
                let mut p = base.clone();
                p.push(suffix);
                let sidecar = Path::new(&p);
                if sidecar.exists() {
                    let _ = std::fs::set_permissions(sidecar, std::fs::Permissions::from_mode(0o600));
                }
            }
        }

        let (total_files_i64, total_bytes_i64): (i64, i64) = conn.query_row(
            "SELECT COUNT(*), COALESCE(SUM(size), 0) FROM files",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let total_files = u64::try_from(total_files_i64).unwrap_or(0);
        let total_bytes = u64::try_from(total_bytes_i64).unwrap_or(0);

        let point_readers = ReadPool::open(path, POINT_READ_POOL_SIZE)?;
        let list_readers = ReadPool::open(path, LIST_READ_POOL_SIZE)?;

        Ok(Self {
            writer: Arc::new(Mutex::new(conn)),
            point_readers: Arc::new(point_readers),
            list_readers: Arc::new(list_readers),
            fts_enabled,
            cached_total_files: Arc::new(AtomicU64::new(total_files)),
            cached_total_bytes: Arc::new(AtomicU64::new(total_bytes)),
        })
    }

    fn lock_writer(&self) -> MutexGuard<'_, Connection> {
        self.writer.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn stats_fast(&self) -> IndexStats {
        IndexStats {
            total_files: self.cached_total_files.load(Ordering::Acquire),
            total_bytes: self.cached_total_bytes.load(Ordering::Acquire),
        }
    }

    pub fn upsert(&self, meta: &FileMeta) -> Result<(), AppError> {
        let size = size_to_i64(meta.size)?;
        let mut conn = self.lock_writer();
        let tx = conn.transaction()?;
        let prev_size: Option<i64> = tx
            .query_row(
                "SELECT size FROM files WHERE hash = ?1",
                params![meta.hash],
                |row| row.get(0),
            )
            .optional()?;
        tx.execute(
            "INSERT INTO files (hash, filename, size, mime, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(hash) DO UPDATE SET
                 filename   = excluded.filename,
                 size       = excluded.size,
                 mime       = excluded.mime,
                 created_at = excluded.created_at",
            params![meta.hash, meta.filename, size, meta.mime, meta.created_at],
        )?;
        tx.commit()?;

        match prev_size.and_then(|s| u64::try_from(s).ok()) {
            Some(old) => {
                let cur = self.cached_total_bytes.load(Ordering::Acquire);
                let next = cur.saturating_sub(old).saturating_add(meta.size);
                self.cached_total_bytes.store(next, Ordering::Release);
            }
            None => {
                self.cached_total_files.fetch_add(1, Ordering::AcqRel);
                let cur = self.cached_total_bytes.load(Ordering::Acquire);
                self.cached_total_bytes
                    .store(cur.saturating_add(meta.size), Ordering::Release);
            }
        }
        Ok(())
    }

    pub fn get(&self, hash: &str) -> Result<Option<FileMeta>, AppError> {
        let conn = self.point_readers.checkout()?;
        let mut stmt = conn.prepare_cached(
            "SELECT hash, filename, size, mime, created_at
             FROM files
             WHERE hash = ?1",
        )?;
        let meta = stmt.query_row(params![hash], row_to_meta).optional()?;
        Ok(meta)
    }

    pub fn delete(&self, hash: &str) -> Result<bool, AppError> {
        let mut conn = self.lock_writer();
        let tx = conn.transaction()?;
        let prev_size: Option<i64> = tx
            .query_row(
                "SELECT size FROM files WHERE hash = ?1",
                params![hash],
                |row| row.get(0),
            )
            .optional()?;
        let affected = tx.execute("DELETE FROM files WHERE hash = ?1", params![hash])?;
        tx.commit()?;

        if affected > 0 {
            let cur_files = self.cached_total_files.load(Ordering::Acquire);
            self.cached_total_files
                .store(cur_files.saturating_sub(1), Ordering::Release);
            if let Some(old) = prev_size.and_then(|s| u64::try_from(s).ok()) {
                let cur_bytes = self.cached_total_bytes.load(Ordering::Acquire);
                self.cached_total_bytes
                    .store(cur_bytes.saturating_sub(old), Ordering::Release);
            }
        }
        Ok(affected > 0)
    }

    pub fn list(
        &self,
        query: Option<&str>,
        limit: u32,
        offset: u32,
    ) -> Result<(Vec<FileMeta>, u64), AppError> {
        let limit = i64::from(limit.clamp(MIN_LIST_LIMIT, MAX_LIST_LIMIT));
        let offset = i64::from(offset);
        let trimmed = query.map(str::trim).filter(|s| !s.is_empty());

        if let Some(q) = trimmed {
            if q.len() > MAX_SEARCH_QUERY_BYTES {
                return Err(AppError::BadRequest(format!(
                    "search query exceeds maximum length of {MAX_SEARCH_QUERY_BYTES} bytes"
                )));
            }
            let conn = self.list_readers.checkout()?;
            let pattern = build_like_pattern(q);
            let use_fts = self.fts_enabled && can_use_trigram_fts(q);

            if use_fts {
                let fts_query = build_fts5_trigram_query(q);
                if let Some((hex_low, hex_high)) = hex_prefix_bounds(q) {
                    // Hex query: combine filename FTS5 trigram index with O(log N) PRIMARY KEY
                    // B-tree range scan for hash prefix matches.
                    let mut stmt = conn.prepare_cached(
                        "SELECT f.hash, f.filename, f.size, f.mime, f.created_at, COUNT(*) OVER()
                         FROM files f
                         WHERE (
                             f.rowid IN (SELECT rowid FROM files_fts WHERE files_fts MATCH ?1)
                             OR (f.hash >= ?3 AND f.hash < ?4)
                         )
                           AND (f.filename LIKE ?2 ESCAPE '\\' OR (f.hash >= ?3 AND f.hash < ?4))
                         ORDER BY f.created_at DESC, f.hash ASC
                         LIMIT ?5 OFFSET ?6",
                    )?;
                    let rows = stmt.query_map(
                        params![&fts_query, &pattern, &hex_low, &hex_high, limit, offset],
                        |row| {
                            let meta = row_to_meta(row)?;
                            let total: i64 = row.get(5)?;
                            Ok((meta, total))
                        },
                    )?;
                    let (items, total_opt) = collect_window_rows(rows)?;

                    let total = match total_opt {
                        Some(t) => i64_to_u64(t)?,
                        None if offset == 0 => 0,
                        None => {
                            let mut count_stmt = conn.prepare_cached(
                                "SELECT COUNT(*) FROM files f
                                 WHERE (
                                     f.rowid IN (SELECT rowid FROM files_fts WHERE files_fts MATCH ?1)
                                     OR (f.hash >= ?3 AND f.hash < ?4)
                                 )
                                   AND (f.filename LIKE ?2 ESCAPE '\\' OR (f.hash >= ?3 AND f.hash < ?4))",
                            )?;
                            let t: i64 = count_stmt.query_row(
                                params![&fts_query, &pattern, &hex_low, &hex_high],
                                |row| row.get(0),
                            )?;
                            i64_to_u64(t)?
                        }
                    };
                    return Ok((items, total));
                }

                // Non-hex query cannot match SHA-256 hashes; query filename FTS5 trigram directly
                // and verify with LIKE so semantics match SQLite LIKE exactly.
                let mut stmt = conn.prepare_cached(
                    "SELECT f.hash, f.filename, f.size, f.mime, f.created_at, COUNT(*) OVER()
                     FROM files f
                     WHERE f.rowid IN (SELECT rowid FROM files_fts WHERE files_fts MATCH ?1)
                       AND f.filename LIKE ?2 ESCAPE '\\'
                     ORDER BY f.created_at DESC, f.hash ASC
                     LIMIT ?3 OFFSET ?4",
                )?;
                let rows = stmt.query_map(params![&fts_query, &pattern, limit, offset], |row| {
                    let meta = row_to_meta(row)?;
                    let total: i64 = row.get(5)?;
                    Ok((meta, total))
                })?;
                let (items, total_opt) = collect_window_rows(rows)?;

                let total = match total_opt {
                    Some(t) => i64_to_u64(t)?,
                    None if offset == 0 => 0,
                    None => {
                        let mut count_stmt = conn.prepare_cached(
                            "SELECT COUNT(*) FROM files f
                             WHERE f.rowid IN (SELECT rowid FROM files_fts WHERE files_fts MATCH ?1)
                               AND f.filename LIKE ?2 ESCAPE '\\'",
                        )?;
                        let t: i64 =
                            count_stmt.query_row(params![&fts_query, &pattern], |row| row.get(0))?;
                        i64_to_u64(t)?
                    }
                };
                return Ok((items, total));
            }

            // Short queries (<3 chars) or non-FTS fallback: single-pass LIKE + window count.
            let mut stmt = conn.prepare_cached(
                "SELECT hash, filename, size, mime, created_at, COUNT(*) OVER()
                 FROM files
                 WHERE filename LIKE ?1 ESCAPE '\\' OR hash LIKE ?1 ESCAPE '\\'
                 ORDER BY created_at DESC, hash ASC
                 LIMIT ?2 OFFSET ?3",
            )?;
            let rows = stmt.query_map(params![&pattern, limit, offset], |row| {
                let meta = row_to_meta(row)?;
                let total: i64 = row.get(5)?;
                Ok((meta, total))
            })?;
            let (items, total_opt) = collect_window_rows(rows)?;

            let total = match total_opt {
                Some(t) => i64_to_u64(t)?,
                None if offset == 0 => 0,
                None => {
                    let mut count_stmt = conn.prepare_cached(
                        "SELECT COUNT(*) FROM files
                         WHERE filename LIKE ?1 ESCAPE '\\' OR hash LIKE ?1 ESCAPE '\\'",
                    )?;
                    let t: i64 = count_stmt.query_row(params![&pattern], |row| row.get(0))?;
                    i64_to_u64(t)?
                }
            };
            Ok((items, total))
        } else {
            let conn = self.list_readers.checkout()?;
            let total = self.cached_total_files.load(Ordering::Acquire);

            let mut stmt = conn.prepare_cached(
                "SELECT hash, filename, size, mime, created_at
                 FROM files
                 ORDER BY created_at DESC, hash ASC
                 LIMIT ?1 OFFSET ?2",
            )?;
            let rows = stmt.query_map(params![limit, offset], row_to_meta)?;
            let mut items = Vec::new();
            for row in rows {
                items.push(row?);
            }
            Ok((items, total))
        }
    }

    pub fn stats(&self) -> Result<IndexStats, AppError> {
        Ok(self.stats_fast())
    }

    pub fn replace_all(&self, items: &[FileMeta]) -> Result<usize, AppError> {
        self.apply_reindex_snapshot(items, &[])
    }

    /// Replaces the entire index with `items` and replays concurrent `mutations`
    /// inside a single atomic SQLite transaction so readers never observe a stale window.
    pub fn apply_reindex_snapshot(
        &self,
        items: &[FileMeta],
        mutations: &[(String, Option<FileMeta>)],
    ) -> Result<usize, AppError> {
        let mut conn = self.lock_writer();
        let tx = conn.transaction()?;
        if self.fts_enabled {
            // Suppress per-row FTS5 trigram triggers during bulk rewrite and perform a single
            // bulk `'rebuild'` before committing, cutting 100k-row reindex lock time drastically.
            tx.execute_batch(DROP_FTS_TRIGGERS_SQL)?;
        }
        tx.execute("DELETE FROM files", [])?;
        {
            let mut upsert_stmt = tx.prepare(
                "INSERT INTO files (hash, filename, size, mime, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(hash) DO UPDATE SET
                     filename   = excluded.filename,
                     size       = excluded.size,
                     mime       = excluded.mime,
                     created_at = excluded.created_at",
            )?;
            for meta in items {
                let size = size_to_i64(meta.size)?;
                upsert_stmt.execute(params![
                    meta.hash,
                    meta.filename,
                    size,
                    meta.mime,
                    meta.created_at
                ])?;
            }

            let mut delete_stmt = tx.prepare("DELETE FROM files WHERE hash = ?1")?;
            for (hash, opt_meta) in mutations {
                match opt_meta {
                    Some(meta) => {
                        let size = size_to_i64(meta.size)?;
                        upsert_stmt.execute(params![
                            meta.hash,
                            meta.filename,
                            size,
                            meta.mime,
                            meta.created_at
                        ])?;
                    }
                    None => {
                        delete_stmt.execute(params![hash])?;
                    }
                }
            }
        }
        if self.fts_enabled {
            tx.execute_batch("INSERT INTO files_fts(files_fts) VALUES('rebuild');")?;
            tx.execute_batch(CREATE_FTS_TRIGGERS_SQL)?;
        }
        let (count_i64, bytes_i64): (i64, i64) = tx.query_row(
            "SELECT COUNT(*), COALESCE(SUM(size), 0) FROM files",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        tx.commit()?;
        let _ = conn.execute_batch("PRAGMA incremental_vacuum(256);");

        let count_u64 = i64_to_u64(count_i64)?;
        let bytes_u64 = i64_to_u64(bytes_i64)?;
        self.cached_total_files.store(count_u64, Ordering::Release);
        self.cached_total_bytes.store(bytes_u64, Ordering::Release);

        usize::try_from(count_u64)
            .map_err(|e| AppError::Internal(format!("row count overflow: {e}")))
    }

    pub fn checkpoint_passive(&self) {
        let conn = self.lock_writer();
        let _ = conn.execute_batch("PRAGMA wal_checkpoint(PASSIVE);");
    }

    pub fn checkpoint_truncate(&self) {
        let conn = self.lock_writer();
        if let Err(err) = conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);") {
            tracing::warn!(error = %err, "SQLite WAL checkpoint on shutdown failed");
        }
    }
}

fn collect_window_rows<I>(rows: I) -> Result<(Vec<FileMeta>, Option<i64>), AppError>
where
    I: Iterator<Item = rusqlite::Result<(FileMeta, i64)>>,
{
    let mut items = Vec::new();
    let mut total_opt: Option<i64> = None;
    for row in rows {
        let (meta, total) = row?;
        if total_opt.is_none() {
            total_opt = Some(total);
        }
        items.push(meta);
    }
    Ok((items, total_opt))
}

fn can_use_trigram_fts(input: &str) -> bool {
    input.chars().count() >= 3 && !input.contains('\0')
}

/// If `input` is a 1..=64 char ASCII hex string, returns tight B-tree range bounds `(low, high)`
/// matching all lowercase SHA-256 hashes starting with `input` (`hash >= low AND hash < high`).
fn hex_prefix_bounds(input: &str) -> Option<(String, String)> {
    if input.is_empty() || input.len() > 64 || !input.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let low = input.to_ascii_lowercase();
    let mut high_bytes = low.as_bytes().to_vec();
    // In ASCII, '9'+1 == ':' (strictly between '9' and 'a') and 'f'+1 == 'g' (strictly > 'f'),
    // so incrementing the final byte always produces an exact tight upper bound without carry.
    *high_bytes.last_mut()? += 1;
    let high = String::from_utf8(high_bytes).ok()?;
    Some((low, high))
}

fn build_fts5_trigram_query(input: &str) -> String {
    let mut out = String::with_capacity(input.len() + 2);
    out.push('"');
    for ch in input.chars() {
        if ch == '"' {
            out.push_str("\"\"");
        } else {
            out.push(ch);
        }
    }
    out.push('"');
    out
}

fn build_like_pattern(input: &str) -> String {
    let mut pattern = String::with_capacity(input.len() + 2);
    pattern.push('%');
    for ch in input.chars() {
        match ch {
            '\\' | '%' | '_' => {
                pattern.push('\\');
                pattern.push(ch);
            }
            _ => pattern.push(ch),
        }
    }
    pattern.push('%');
    pattern
}

fn size_to_i64(size: u64) -> Result<i64, AppError> {
    i64::try_from(size)
        .map_err(|_| AppError::Internal(format!("file size exceeds sqlite i64 max: {size}")))
}

fn i64_to_u64(val: i64) -> Result<u64, AppError> {
    u64::try_from(val)
        .map_err(|_| AppError::Internal(format!("unexpected negative sqlite integer: {val}")))
}

fn row_to_meta(row: &Row<'_>) -> rusqlite::Result<FileMeta> {
    let size_i64: i64 = row.get(2)?;
    let size = u64::try_from(size_i64).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(2, rusqlite::types::Type::Integer, Box::new(e))
    })?;
    Ok(FileMeta {
        hash: row.get(0)?,
        filename: row.get(1)?,
        size,
        mime: row.get(3)?,
        created_at: row.get(4)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn make_meta(hash: &str, filename: &str, size: u64, created_at: &str) -> FileMeta {
        FileMeta {
            hash: hash.to_string(),
            filename: filename.to_string(),
            size,
            mime: "application/octet-stream".to_string(),
            created_at: created_at.to_string(),
        }
    }

    #[test]
    fn crud_search_pagination_and_replace_all() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("nested").join("index.db");
        let index = FileIndex::open(&db_path).unwrap();

        // Empty index state
        assert_eq!(
            index.stats().unwrap(),
            IndexStats {
                total_files: 0,
                total_bytes: 0,
            }
        );
        assert_eq!(index.list(None, 50, 0).unwrap(), (Vec::new(), 0));
        assert_eq!(index.get("missing").unwrap(), None);

        let h1 = "1111111111111111111111111111111111111111111111111111111111111111";
        let h2 = "2222222222222222222222222222222222222222222222222222222222222222";
        let h3 = "3333333333333333333333333333333333333333333333333333333333333333";
        let h4 = "4444444444444444444444444444444444444444444444444444444444444444";

        let m1 = make_meta(h1, "oldest.txt", 100, "2026-01-01T00:00:00Z");
        let m2 = make_meta(h2, "100%_report.pdf", 250, "2026-01-02T00:00:00Z");
        let m3 = make_meta(h3, "under_score\\file.bin", 300, "2026-01-03T00:00:00Z");
        // Same timestamp as m3 to verify hash ASC tie-breaker (h3 < h4)
        let m4 = make_meta(h4, "alpha.png", 450, "2026-01-03T00:00:00Z");

        for m in [&m1, &m2, &m3, &m4] {
            index.upsert(m).unwrap();
        }

        // Get existing
        assert_eq!(index.get(h2).unwrap(), Some(m2.clone()));

        // Upsert updates existing row in-place
        let m1_updated = FileMeta {
            hash: h1.to_string(),
            filename: "oldest-renamed.txt".to_string(),
            size: 150,
            mime: "text/plain".to_string(),
            created_at: "2026-01-01T00:00:00Z".to_string(),
        };
        index.upsert(&m1_updated).unwrap();
        assert_eq!(index.get(h1).unwrap(), Some(m1_updated.clone()));

        // Stats reflect updated size
        assert_eq!(
            index.stats().unwrap(),
            IndexStats {
                total_files: 4,
                total_bytes: 150 + 250 + 300 + 450,
            }
        );

        // Ordering: newest first, then hash ASC for ties
        let (all, total) = index.list(None, 50, 0).unwrap();
        assert_eq!(total, 4);
        assert_eq!(
            all.iter().map(|m| m.hash.as_str()).collect::<Vec<_>>(),
            vec![h3, h4, h2, h1]
        );

        // Whitespace-only query acts as no filter
        let (ws_all, ws_total) = index.list(Some("   \t "), 50, 0).unwrap();
        assert_eq!(ws_total, 4);
        assert_eq!(ws_all, all);

        // Pagination and limit clamping (limit 0 -> 1)
        let (page0, total_p0) = index.list(None, 0, 0).unwrap();
        assert_eq!(total_p0, 4);
        assert_eq!(page0.len(), 1);
        assert_eq!(page0[0].hash, h3);

        let (page1, total_p1) = index.list(None, 2, 0).unwrap();
        assert_eq!(total_p1, 4);
        assert_eq!(
            page1.iter().map(|m| m.hash.as_str()).collect::<Vec<_>>(),
            vec![h3, h4]
        );

        let (page2, total_p2) = index.list(None, 2, 2).unwrap();
        assert_eq!(total_p2, 4);
        assert_eq!(
            page2.iter().map(|m| m.hash.as_str()).collect::<Vec<_>>(),
            vec![h2, h1]
        );

        // Search by filename substring (with surrounding whitespace)
        let (found_name, count_name) = index.list(Some("  renamed  "), 50, 0).unwrap();
        assert_eq!(count_name, 1);
        assert_eq!(found_name[0].hash, h1);

        // Filtered search with offset beyond total still returns accurate total
        let (past_end, count_past_end) = index.list(Some("_"), 50, 10).unwrap();
        assert!(past_end.is_empty());
        assert_eq!(count_past_end, 2);

        // Exact 64-char hash search still matches both hash and filename
        let (exact_hash, count_exact) = index.list(Some(h4), 50, 0).unwrap();
        assert_eq!(count_exact, 1);
        assert_eq!(exact_hash[0].hash, h4);

        let h_named = "7777777777777777777777777777777777777777777777777777777777777777";
        let other_hex_name = "8888888888888888888888888888888888888888888888888888888888888888";
        let m_named = make_meta(h_named, other_hex_name, 10, "2026-01-04T00:00:00Z");
        index.upsert(&m_named).unwrap();
        let (by_hex_filename, count_hex_filename) =
            index.list(Some(other_hex_name), 50, 0).unwrap();
        assert_eq!(count_hex_filename, 1);
        assert_eq!(by_hex_filename[0].hash, h_named);
        assert!(index.delete(h_named).unwrap());

        // Search by hash prefix
        let (found_hash, count_hash) = index.list(Some("44444444"), 50, 0).unwrap();
        assert_eq!(count_hash, 1);
        assert_eq!(found_hash[0].hash, h4);

        // LIKE wildcard escaping: '%' matches literally only "100%_report.pdf"
        let (found_pct, count_pct) = index.list(Some("%"), 50, 0).unwrap();
        assert_eq!(count_pct, 1);
        assert_eq!(found_pct[0].hash, h2);

        // LIKE wildcard escaping: '_' matches literally only filenames containing '_'
        let (found_us, count_us) = index.list(Some("_"), 50, 0).unwrap();
        assert_eq!(count_us, 2);
        assert_eq!(
            found_us.iter().map(|m| m.hash.as_str()).collect::<Vec<_>>(),
            vec![h3, h2]
        );

        // LIKE wildcard escaping: '\' matches literally only "under_score\file.bin"
        let (found_bs, count_bs) = index.list(Some("\\"), 50, 0).unwrap();
        assert_eq!(count_bs, 1);
        assert_eq!(found_bs[0].hash, h3);

        // replace_all drops stale rows and replaces with new set atomically
        let h5 = "5555555555555555555555555555555555555555555555555555555555555555";
        let m5 = make_meta(h5, "fresh.txt", 999, "2026-02-01T00:00:00Z");
        let replaced = index.replace_all(&[m5.clone(), m2.clone()]).unwrap();
        assert_eq!(replaced, 2);
        assert_eq!(index.get(h1).unwrap(), None);
        assert_eq!(index.get(h3).unwrap(), None);
        assert_eq!(index.get(h4).unwrap(), None);
        assert_eq!(index.get(h5).unwrap(), Some(m5));
        assert_eq!(
            index.stats().unwrap(),
            IndexStats {
                total_files: 2,
                total_bytes: 999 + 250,
            }
        );

        // apply_reindex_snapshot atomically applies snapshot + concurrent upsert/delete mutations
        let h6 = "6666666666666666666666666666666666666666666666666666666666666666";
        let m6 = make_meta(h6, "concurrent.txt", 500, "2026-03-01T00:00:00Z");
        let snap_count = index
            .apply_reindex_snapshot(
                &[m1.clone(), m2.clone()],
                &[(h1.to_string(), None), (h6.to_string(), Some(m6.clone()))],
            )
            .unwrap();
        assert_eq!(snap_count, 2);
        assert_eq!(index.get(h1).unwrap(), None);
        assert_eq!(index.get(h2).unwrap(), Some(m2));
        assert_eq!(index.get(h6).unwrap(), Some(m6));
        assert_eq!(
            index.stats().unwrap(),
            IndexStats {
                total_files: 2,
                total_bytes: 250 + 500,
            }
        );

        // Delete removes existing row and returns false when absent
        assert!(index.delete(h6).unwrap());
        assert!(!index.delete(h6).unwrap());
        assert_eq!(index.get(h6).unwrap(), None);
        assert_eq!(
            index.stats().unwrap(),
            IndexStats {
                total_files: 1,
                total_bytes: 250,
            }
        );
    }

    #[test]
    fn open_or_recover_recreates_corrupt_database() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("index.db");
        std::fs::write(&db_path, b"this is not a valid sqlite database file").unwrap();

        let (index, recovered) = FileIndex::open_or_recover(&db_path).unwrap();
        assert!(recovered);
        assert_eq!(
            index.stats().unwrap(),
            IndexStats {
                total_files: 0,
                total_bytes: 0,
            }
        );

        let h1 = "1111111111111111111111111111111111111111111111111111111111111111";
        index
            .upsert(&make_meta(h1, "ok.txt", 42, "2026-01-01T00:00:00Z"))
            .unwrap();
        assert_eq!(index.stats().unwrap().total_files, 1);

        // Subsequent open succeeds without recovery
        let (index2, recovered2) = FileIndex::open_or_recover(&db_path).unwrap();
        assert!(!recovered2);
        assert_eq!(index2.stats().unwrap().total_files, 1);
    }

    #[test]
    fn fts5_trigram_search_handles_cjk_quotes_and_legacy_db_upgrade() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("legacy.db");

        // Create a pre-FTS5 legacy SQLite index with existing rows
        let h_cjk = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let h_quote = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute_batch(
                "
                CREATE TABLE files (
                    hash       TEXT PRIMARY KEY,
                    filename   TEXT NOT NULL,
                    size       INTEGER NOT NULL,
                    mime       TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                ",
            )
            .unwrap();
            conn.execute(
                "INSERT INTO files (hash, filename, size, mime, created_at) VALUES (?1, ?2, ?3, ?4, ?5)",
                params![h_cjk, "系统架构图-2026.png", 123, "image/png", "2026-01-01T00:00:00Z"],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO files (hash, filename, size, mime, created_at) VALUES (?1, ?2, ?3, ?4, ?5)",
                params![h_quote, "quote\"100%_test.txt", 456, "text/plain", "2026-01-02T00:00:00Z"],
            )
            .unwrap();
        }

        // Opening upgrades the legacy DB and backfills FTS5 trigram index automatically
        let index = FileIndex::open(&db_path).unwrap();
        assert!(index.fts_enabled, "bundled SQLite should enable FTS5 trigram");

        // CJK 3-char substring via FTS5
        let (cjk_hits, cjk_total) = index.list(Some("架构图"), 50, 0).unwrap();
        assert_eq!(cjk_total, 1);
        assert_eq!(cjk_hits[0].hash, h_cjk);

        // Embedded double quote + LIKE wildcard escaping + case-insensitivity via FTS5
        let (q_hits, q_total) = index.list(Some("QUOTE\"100%_"), 50, 0).unwrap();
        assert_eq!(q_total, 1);
        assert_eq!(q_hits[0].hash, h_quote);

        // Updating filename refreshes FTS5 via AFTER UPDATE trigger
        index
            .upsert(&make_meta(h_cjk, "全新网络拓扑图.png", 200, "2026-01-03T00:00:00Z"))
            .unwrap();
        assert_eq!(index.list(Some("架构图"), 50, 0).unwrap().1, 0);
        assert_eq!(index.list(Some("拓扑图"), 50, 0).unwrap().1, 1);

        // Deleting row removes it from FTS5 via AFTER DELETE trigger
        assert!(index.delete(h_quote).unwrap());
        assert_eq!(index.list(Some("100%_test"), 50, 0).unwrap().1, 0);

        // Bulk reindex rebuilds FTS5 and restores triggers so subsequent mutations stay indexed
        let h_re = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
        index
            .replace_all(&[make_meta(h_re, "快照重建测试.pdf", 333, "2026-01-04T00:00:00Z")])
            .unwrap();
        assert_eq!(index.list(Some("拓扑图"), 50, 0).unwrap().1, 0);
        assert_eq!(index.list(Some("重建测"), 50, 0).unwrap().1, 1);
        assert_eq!(index.list(Some("cccccc"), 50, 0).unwrap().1, 1);

        // Verify tight hex prefix bounds
        assert_eq!(hex_prefix_bounds("19"), Some(("19".into(), "1:".into())));
        assert_eq!(hex_prefix_bounds("ABf"), Some(("abf".into(), "abg".into())));
        assert_eq!(hex_prefix_bounds("xyz"), None);

        // Overly long search queries return BadRequest instead of SQLite LIKE-too-complex 500
        let huge_q = "%".repeat(MAX_SEARCH_QUERY_BYTES + 1);
        assert!(matches!(
            index.list(Some(&huge_q), 50, 0),
            Err(AppError::BadRequest(_))
        ));
    }
}
