use crate::error::AppError;
use crate::storage::FileMeta;
use rusqlite::{params, Connection, OptionalExtension, Row};
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};

const MIN_LIST_LIMIT: u32 = 1;
const MAX_LIST_LIMIT: u32 = 200;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexStats {
    pub total_files: u64,
    pub total_bytes: u64,
}

#[derive(Clone)]
pub struct FileIndex {
    conn: Arc<Mutex<Connection>>,
}

impl FileIndex {
    pub fn open(path: &Path) -> Result<Self, AppError> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }

        let conn = Connection::open(path)?;
        conn.execute_batch(
            "
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = NORMAL;
            PRAGMA busy_timeout = 5000;
            CREATE TABLE IF NOT EXISTS files (
                hash       TEXT PRIMARY KEY,
                filename   TEXT NOT NULL,
                size       INTEGER NOT NULL,
                mime       TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_files_created_at ON files(created_at DESC);
            CREATE INDEX IF NOT EXISTS idx_files_filename   ON files(filename);
            ",
        )?;

        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    fn lock(&self) -> MutexGuard<'_, Connection> {
        self.conn.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn upsert(&self, meta: &FileMeta) -> Result<(), AppError> {
        let size = size_to_i64(meta.size)?;
        let conn = self.lock();
        conn.execute(
            "INSERT INTO files (hash, filename, size, mime, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(hash) DO UPDATE SET
                 filename   = excluded.filename,
                 size       = excluded.size,
                 mime       = excluded.mime,
                 created_at = excluded.created_at",
            params![meta.hash, meta.filename, size, meta.mime, meta.created_at],
        )?;
        Ok(())
    }

    pub fn get(&self, hash: &str) -> Result<Option<FileMeta>, AppError> {
        let conn = self.lock();
        let meta = conn
            .query_row(
                "SELECT hash, filename, size, mime, created_at
                 FROM files
                 WHERE hash = ?1",
                params![hash],
                row_to_meta,
            )
            .optional()?;
        Ok(meta)
    }

    pub fn delete(&self, hash: &str) -> Result<bool, AppError> {
        let conn = self.lock();
        let affected = conn.execute("DELETE FROM files WHERE hash = ?1", params![hash])?;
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

        let conn = self.lock();
        if let Some(q) = trimmed {
            let pattern = build_like_pattern(q);
            let total: i64 = conn.query_row(
                "SELECT COUNT(*) FROM files
                 WHERE filename LIKE ?1 ESCAPE '\\' OR hash LIKE ?1 ESCAPE '\\'",
                params![&pattern],
                |row| row.get(0),
            )?;

            let mut stmt = conn.prepare(
                "SELECT hash, filename, size, mime, created_at
                 FROM files
                 WHERE filename LIKE ?1 ESCAPE '\\' OR hash LIKE ?1 ESCAPE '\\'
                 ORDER BY created_at DESC, hash ASC
                 LIMIT ?2 OFFSET ?3",
            )?;
            let rows = stmt.query_map(params![&pattern, limit, offset], row_to_meta)?;
            let mut items = Vec::new();
            for row in rows {
                items.push(row?);
            }
            Ok((items, i64_to_u64(total)?))
        } else {
            let total: i64 = conn.query_row("SELECT COUNT(*) FROM files", [], |row| row.get(0))?;

            let mut stmt = conn.prepare(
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
            Ok((items, i64_to_u64(total)?))
        }
    }

    pub fn stats(&self) -> Result<IndexStats, AppError> {
        let conn = self.lock();
        let (total_files, total_bytes): (i64, i64) = conn.query_row(
            "SELECT COUNT(*), COALESCE(SUM(size), 0) FROM files",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        Ok(IndexStats {
            total_files: i64_to_u64(total_files)?,
            total_bytes: i64_to_u64(total_bytes)?,
        })
    }

    pub fn replace_all(&self, items: &[FileMeta]) -> Result<usize, AppError> {
        let mut conn = self.lock();
        let tx = conn.transaction()?;
        tx.execute("DELETE FROM files", [])?;
        {
            let mut stmt = tx.prepare(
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
                stmt.execute(params![
                    meta.hash,
                    meta.filename,
                    size,
                    meta.mime,
                    meta.created_at
                ])?;
            }
        }
        let count: i64 = tx.query_row("SELECT COUNT(*) FROM files", [], |row| row.get(0))?;
        tx.commit()?;
        usize::try_from(count).map_err(|e| AppError::Internal(format!("row count overflow: {e}")))
    }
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

        // Delete removes existing row and returns false when absent
        assert!(index.delete(h5).unwrap());
        assert!(!index.delete(h5).unwrap());
        assert_eq!(index.get(h5).unwrap(), None);
        assert_eq!(
            index.stats().unwrap(),
            IndexStats {
                total_files: 1,
                total_bytes: 250,
            }
        );
    }
}
