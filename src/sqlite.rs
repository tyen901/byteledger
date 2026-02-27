use crate::{
    Error, FileEntry, FileWithSegments, FolderStamp, InventoryId, InventoryMetrics,
    InventorySnapshot, Result, RootId, SegmentEntry, SegmentLocation, SignedSegmentEntry,
    SignedSegmentRecord,
};
use futures_util::TryStreamExt;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::{Pool, Row, Sqlite, Transaction};
use std::path::{Path, PathBuf};
use std::time::Instant;
use tracing::{debug, instrument};

const SCHEMA_VERSION_LATEST: i64 = 3;

#[derive(Clone)]
pub struct SqliteStore {
    db_path: PathBuf,
    pool: Pool<Sqlite>,
}

impl SqliteStore {
    #[instrument(level = "debug", skip(path))]
    pub async fn open(path: impl AsRef<Path>) -> Result<Self> {
        let db_path = path.as_ref().to_path_buf();
        let opts = SqliteConnectOptions::new()
            .filename(&db_path)
            .create_if_missing(true)
            .foreign_keys(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Normal);

        let pool = SqlitePoolOptions::new()
            .max_connections(4)
            .after_connect(|conn, _meta| {
                Box::pin(async move {
                    sqlx::query("PRAGMA temp_store = MEMORY")
                        .execute(&mut *conn)
                        .await?;
                    sqlx::query("PRAGMA busy_timeout = 5000")
                        .execute(&mut *conn)
                        .await?;
                    sqlx::query("PRAGMA wal_autocheckpoint = 1000")
                        .execute(&mut *conn)
                        .await?;
                    sqlx::query("PRAGMA cache_size = -20000")
                        .execute(&mut *conn)
                        .await?;
                    sqlx::query("PRAGMA mmap_size = 268435456")
                        .execute(&mut *conn)
                        .await?;
                    Ok(())
                })
            })
            .connect_with(opts)
            .await?;

        Ok(Self { db_path, pool })
    }

    #[instrument(level = "debug", skip(self))]
    pub async fn init(&self) -> Result<()> {
        let start = Instant::now();
        sqlx::migrate!("./migrations").run(&self.pool).await?;

        sqlx::query(
            "INSERT INTO schema_meta(key, value) VALUES ('schema_version', ?1)
             ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        )
        .bind(SCHEMA_VERSION_LATEST.to_string())
        .execute(&self.pool)
        .await?;

        debug!(
            db_path = %self.db_path.display(),
            schema_version = SCHEMA_VERSION_LATEST,
            elapsed_ms = start.elapsed().as_millis(),
            "sqlite schema initialized"
        );
        Ok(())
    }

    #[instrument(level = "debug", skip(self))]
    pub async fn get_or_create_inventory(&self, name: &str) -> Result<InventoryId> {
        let start = Instant::now();
        sqlx::query(
            "INSERT INTO inventories(name) VALUES (?1)
             ON CONFLICT(name) DO NOTHING",
        )
        .bind(name)
        .execute(&self.pool)
        .await?;

        let id: i64 = sqlx::query_scalar("SELECT id FROM inventories WHERE name=?1")
            .bind(name)
            .fetch_one(&self.pool)
            .await?;

        debug!(
            inventory_id = id,
            elapsed_ms = start.elapsed().as_millis(),
            "get_or_create_inventory done"
        );
        Ok(InventoryId(id))
    }

    #[instrument(level = "debug", skip(self))]
    pub async fn get_or_create_root(
        &self,
        inventory_id: InventoryId,
        root_path: &str,
    ) -> Result<RootId> {
        let start = Instant::now();
        sqlx::query(
            "INSERT INTO roots(inventory_id, root_path) VALUES (?1, ?2)
             ON CONFLICT(inventory_id, root_path) DO NOTHING",
        )
        .bind(inventory_id.0)
        .bind(root_path)
        .execute(&self.pool)
        .await?;

        let id: i64 =
            sqlx::query_scalar("SELECT id FROM roots WHERE inventory_id=?1 AND root_path=?2")
                .bind(inventory_id.0)
                .bind(root_path)
                .fetch_one(&self.pool)
                .await?;

        debug!(
            root_id = id,
            elapsed_ms = start.elapsed().as_millis(),
            "get_or_create_root done"
        );
        Ok(RootId(id))
    }

    #[instrument(level = "debug", skip(self))]
    pub async fn get_last_stamp(&self, root_id: RootId) -> Result<Option<FolderStamp>> {
        let start = Instant::now();
        let row = sqlx::query(
            "SELECT algo, hash64, file_count, total_bytes
             FROM folder_stamps WHERE root_id=?1",
        )
        .bind(root_id.0)
        .fetch_optional(&self.pool)
        .await?;

        let stamp = row.map(|r| FolderStamp {
            algo: r.get::<String, _>(0),
            hash64: r.get::<i64, _>(1) as u64,
            file_count: r.get::<i64, _>(2) as u64,
            total_bytes: r.get::<i64, _>(3) as u64,
        });

        debug!(
            root_id = root_id.0,
            elapsed_ms = start.elapsed().as_millis(),
            hit = stamp.is_some(),
            "get_last_stamp done"
        );
        Ok(stamp)
    }

    #[instrument(level = "debug", skip(self))]
    pub async fn export_file_index(&self, root_id: RootId) -> Result<Vec<FileEntry>> {
        let start = Instant::now();
        let rows = sqlx::query(
            "SELECT rel_path, length, checksum
             FROM files WHERE root_id=?1
             ORDER BY rel_path ASC",
        )
        .bind(root_id.0)
        .fetch_all(&self.pool)
        .await?;

        let out = rows
            .into_iter()
            .map(|r| FileEntry {
                rel_path: r.get::<String, _>(0),
                length: r.get::<i64, _>(1) as u64,
                checksum: r.get::<Option<String>, _>(2),
            })
            .collect::<Vec<_>>();

        debug!(
            root_id = root_id.0,
            count = out.len(),
            elapsed_ms = start.elapsed().as_millis(),
            "export_file_index done"
        );
        Ok(out)
    }

    #[instrument(level = "debug", skip(self, cb))]
    pub async fn stream_file_index(
        &self,
        root_id: RootId,
        cb: &mut dyn FnMut(FileEntry) -> Result<()>,
    ) -> Result<()> {
        let start = Instant::now();
        let mut rows = sqlx::query(
            "SELECT rel_path, length, checksum
             FROM files WHERE root_id=?1
             ORDER BY rel_path ASC",
        )
        .bind(root_id.0)
        .fetch(&self.pool);

        let mut count = 0usize;
        while let Some(r) = rows.try_next().await? {
            cb(FileEntry {
                rel_path: r.get::<String, _>(0),
                length: r.get::<i64, _>(1) as u64,
                checksum: r.get::<Option<String>, _>(2),
            })?;
            count += 1;
        }

        debug!(
            root_id = root_id.0,
            count,
            elapsed_ms = start.elapsed().as_millis(),
            "stream_file_index done"
        );
        Ok(())
    }

    #[instrument(level = "debug", skip(self))]
    pub(crate) async fn begin_update(&self, root_id: RootId) -> Result<SqliteUpdateSession> {
        let start = Instant::now();
        let tx = self.pool.begin().await?;
        debug!(
            root_id = root_id.0,
            elapsed_ms = start.elapsed().as_millis(),
            "begin_update started"
        );
        Ok(SqliteUpdateSession {
            tx: Some(tx),
            root_id,
            stamp: None,
            active: true,
            seen_active: false,
        })
    }

    #[instrument(level = "debug", skip(self))]
    pub async fn export_snapshot(&self, root_id: RootId) -> Result<InventorySnapshot> {
        let start = Instant::now();
        let root_path: String = sqlx::query_scalar("SELECT root_path FROM roots WHERE id=?1")
            .bind(root_id.0)
            .fetch_one(&self.pool)
            .await?;

        let rows = sqlx::query(
            "SELECT
                f.rel_path, f.length, f.checksum,
                s.idx, s.name, s.start, s.length, s.checksum
             FROM files f
             LEFT JOIN segments s
               ON s.root_id = f.root_id AND s.rel_path = f.rel_path
             WHERE f.root_id = ?1
             ORDER BY f.rel_path ASC, s.idx ASC",
        )
        .bind(root_id.0)
        .fetch_all(&self.pool)
        .await?;

        let mut out: Vec<FileWithSegments> = Vec::new();
        let mut current_path: Option<String> = None;
        let mut current: Option<FileWithSegments> = None;

        for row in rows {
            let rel_path: String = row.get(0);
            let length: i64 = row.get(1);
            let checksum: Option<String> = row.get(2);

            if current_path.as_deref() != Some(&rel_path) {
                if let Some(c) = current.take() {
                    out.push(c);
                }
                current_path = Some(rel_path.clone());
                current = Some(FileWithSegments {
                    file: FileEntry {
                        rel_path: rel_path.clone(),
                        length: length as u64,
                        checksum,
                    },
                    segments: Vec::new(),
                });
            }

            let idx: Option<i64> = row.get(3);
            if let (Some(idx), Some(mut c)) = (idx, current.take()) {
                let name: String = row.get(4);
                let start: i64 = row.get(5);
                let seg_len: i64 = row.get(6);
                let seg_checksum: String = row.get(7);
                c.segments.push(SegmentEntry {
                    idx: idx as u32,
                    name,
                    start: start as u64,
                    length: seg_len as u64,
                    checksum: seg_checksum,
                });
                current = Some(c);
            }
        }

        if let Some(c) = current.take() {
            out.push(c);
        }

        let snapshot = InventorySnapshot {
            root_id,
            root_path,
            files: out,
        };
        debug!(
            root_id = root_id.0,
            file_count = snapshot.files.len(),
            elapsed_ms = start.elapsed().as_millis(),
            "export_snapshot done"
        );
        Ok(snapshot)
    }

    #[instrument(level = "debug", skip(self))]
    pub async fn metrics(&self, root_id: RootId) -> Result<InventoryMetrics> {
        let start = Instant::now();

        let root_path: String = sqlx::query_scalar("SELECT root_path FROM roots WHERE id=?1")
            .bind(root_id.0)
            .fetch_optional(&self.pool)
            .await?
            .ok_or_else(|| Error::Store(format!("unknown root_id {}", root_id.0)))?;

        let row =
            sqlx::query("SELECT COUNT(*), COALESCE(SUM(length), 0) FROM files WHERE root_id=?1")
                .bind(root_id.0)
                .fetch_one(&self.pool)
                .await?;
        let files_count: i64 = row.get(0);
        let files_bytes: i64 = row.get(1);

        let last_stamp = self.get_last_stamp(root_id).await?;

        let metrics = InventoryMetrics {
            root_id,
            root_path,
            files_count: files_count.max(0) as u64,
            files_bytes: files_bytes.max(0) as u64,
            last_stamp,
        };
        debug!(
            root_id = root_id.0,
            files_count = metrics.files_count,
            elapsed_ms = start.elapsed().as_millis(),
            "metrics done"
        );
        Ok(metrics)
    }

    #[instrument(level = "debug", skip(self), fields(root_id = root_id.0))]
    pub async fn get_file_length(&self, root_id: RootId, rel_path: &str) -> Result<Option<u64>> {
        let length: Option<i64> =
            sqlx::query_scalar("SELECT length FROM files WHERE root_id=?1 AND rel_path=?2")
                .bind(root_id.0)
                .bind(rel_path)
                .fetch_optional(&self.pool)
                .await?;
        Ok(length.map(|v| v.max(0) as u64))
    }

    #[instrument(level = "debug", skip(self), fields(root_id = root_id.0))]
    pub async fn get_segment_locations_by_signature(
        &self,
        root_id: RootId,
        sig_scheme: &str,
        sig_value_hex: &str,
        sig_size_bytes: u64,
    ) -> Result<Vec<SegmentLocation>> {
        let sig_size_bytes = u64_to_i64(sig_size_bytes, "sig_size_bytes")?;
        let rows = sqlx::query(
            "SELECT rel_path, start, length
             FROM segments
             WHERE root_id=?1
               AND sig_scheme=?2
               AND sig_value_hex=?3
               AND sig_size_bytes=?4",
        )
        .bind(root_id.0)
        .bind(sig_scheme)
        .bind(sig_value_hex)
        .bind(sig_size_bytes)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows
            .into_iter()
            .map(|row| SegmentLocation {
                rel_path: row.get::<String, _>(0),
                start: row.get::<i64, _>(1).max(0) as u64,
                length: row.get::<i64, _>(2).max(0) as u64,
            })
            .collect())
    }

    #[instrument(level = "debug", skip(self), fields(root_id = root_id.0))]
    pub async fn has_segment_location(
        &self,
        root_id: RootId,
        rel_path: &str,
        sig_scheme: &str,
        sig_value_hex: &str,
        sig_size_bytes: u64,
        start: u64,
        length: u64,
    ) -> Result<bool> {
        let sig_size_bytes = u64_to_i64(sig_size_bytes, "sig_size_bytes")?;
        let start = u64_to_i64(start, "start")?;
        let length = u64_to_i64(length, "length")?;
        let hit: Option<i64> = sqlx::query_scalar(
            "SELECT 1 FROM segments
             WHERE root_id=?1
               AND rel_path=?2
               AND sig_scheme=?3
               AND sig_value_hex=?4
               AND sig_size_bytes=?5
               AND start=?6
               AND length=?7
             LIMIT 1",
        )
        .bind(root_id.0)
        .bind(rel_path)
        .bind(sig_scheme)
        .bind(sig_value_hex)
        .bind(sig_size_bytes)
        .bind(start)
        .bind(length)
        .fetch_optional(&self.pool)
        .await?;
        Ok(hit.is_some())
    }

    #[instrument(level = "debug", skip(self), fields(root_id = root_id.0))]
    pub async fn get_signed_segments_for_file(
        &self,
        root_id: RootId,
        rel_path: &str,
    ) -> Result<Vec<SignedSegmentRecord>> {
        let rows = sqlx::query(
            "SELECT sig_scheme, sig_value_hex, sig_size_bytes, length
             FROM segments
             WHERE root_id=?1 AND rel_path=?2
             ORDER BY idx ASC",
        )
        .bind(root_id.0)
        .bind(rel_path)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows
            .into_iter()
            .map(|row| SignedSegmentRecord {
                sig_scheme: row.get::<String, _>(0),
                sig_value_hex: row.get::<String, _>(1),
                sig_size_bytes: row.get::<i64, _>(2).max(0) as u64,
                length: row.get::<i64, _>(3).max(0) as u64,
            })
            .collect())
    }

    #[instrument(level = "debug", skip(self, segments), fields(root_id = root_id.0, segments = segments.len()))]
    pub async fn upsert_file_and_replace_segments_signed(
        &self,
        root_id: RootId,
        rel_path: &str,
        size_bytes: u64,
        segments: &[SignedSegmentEntry],
    ) -> Result<()> {
        let size_bytes = u64_to_i64(size_bytes, "size_bytes")?;
        let mut tx = self.pool.begin().await?;

        sqlx::query(
            "INSERT INTO files(root_id, rel_path, length, checksum)
             VALUES (?1, ?2, ?3, NULL)
             ON CONFLICT(root_id, rel_path) DO UPDATE SET length=excluded.length",
        )
        .bind(root_id.0)
        .bind(rel_path)
        .bind(size_bytes)
        .execute(&mut *tx)
        .await?;

        sqlx::query("DELETE FROM segments WHERE root_id=?1 AND rel_path=?2")
            .bind(root_id.0)
            .bind(rel_path)
            .execute(&mut *tx)
            .await?;

        for s in segments {
            let start_i64 = u64_to_i64(s.start, "segment start")?;
            let len_i64 = u64_to_i64(s.length, "segment length")?;
            let sig_size_i64 = u64_to_i64(s.sig_size_bytes, "sig_size_bytes")?;

            sqlx::query(
                "INSERT INTO segments(
                    root_id, rel_path, idx, name, start, length, checksum,
                    sig_scheme, sig_value_hex, sig_size_bytes
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            )
            .bind(root_id.0)
            .bind(rel_path)
            .bind(s.idx as i64)
            .bind(&s.name)
            .bind(start_i64)
            .bind(len_i64)
            .bind(&s.checksum)
            .bind(&s.sig_scheme)
            .bind(&s.sig_value_hex)
            .bind(sig_size_i64)
            .execute(&mut *tx)
            .await?;
        }

        tx.commit().await?;
        Ok(())
    }
}

pub(crate) struct SqliteUpdateSession {
    tx: Option<Transaction<'static, Sqlite>>,
    root_id: RootId,
    stamp: Option<FolderStamp>,
    active: bool,
    seen_active: bool,
}

impl SqliteUpdateSession {
    fn tx(&mut self) -> Result<&mut Transaction<'static, Sqlite>> {
        self.tx
            .as_mut()
            .ok_or_else(|| Error::Store("session closed".to_string()))
    }

    fn ensure_active(&self) -> Result<()> {
        if !self.active {
            return Err(Error::Store("session not active".to_string()));
        }
        Ok(())
    }

    async fn ensure_seen_set(&mut self) -> Result<()> {
        if self.seen_active {
            return Ok(());
        }
        let tx = self.tx()?;
        sqlx::query("DROP TABLE IF EXISTS temp_seen")
            .execute(&mut **tx)
            .await?;
        sqlx::query("CREATE TEMP TABLE temp_seen(rel_path TEXT PRIMARY KEY)")
            .execute(&mut **tx)
            .await?;
        self.seen_active = true;
        Ok(())
    }

    async fn drop_seen_set(&mut self) -> Result<()> {
        if !self.seen_active {
            return Ok(());
        }
        let tx = self.tx()?;
        sqlx::query("DROP TABLE IF EXISTS temp_seen")
            .execute(&mut **tx)
            .await?;
        self.seen_active = false;
        Ok(())
    }

    #[instrument(level = "debug", skip(self, stamp), fields(root_id = self.root_id.0))]
    pub(crate) async fn set_stamp(&mut self, stamp: FolderStamp) -> Result<()> {
        self.ensure_active()?;
        self.stamp = Some(stamp);
        Ok(())
    }

    #[instrument(level = "debug", skip(self, file), fields(root_id = self.root_id.0))]
    pub(crate) async fn upsert_file(&mut self, file: &FileEntry) -> Result<()> {
        self.ensure_active()?;
        let root_id = self.root_id.0;
        let len_i64 = u64_to_i64(file.length, "file length")?;
        let tx = self.tx()?;

        sqlx::query(
            "INSERT INTO files(root_id, rel_path, length, checksum)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(root_id, rel_path) DO UPDATE SET
               length=excluded.length,
               checksum=excluded.checksum",
        )
        .bind(root_id)
        .bind(&file.rel_path)
        .bind(len_i64)
        .bind(&file.checksum)
        .execute(&mut **tx)
        .await?;
        Ok(())
    }

    #[instrument(level = "debug", skip(self, files), fields(root_id = self.root_id.0, count = files.len()))]
    pub(crate) async fn upsert_files_batch(&mut self, files: &[FileEntry]) -> Result<()> {
        self.ensure_active()?;
        if files.is_empty() {
            return Ok(());
        }

        let root_id = self.root_id.0;
        let tx = self.tx()?;
        for file in files {
            let len_i64 = u64_to_i64(file.length, "file length")?;
            sqlx::query(
                "INSERT INTO files(root_id, rel_path, length, checksum)
                 VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT(root_id, rel_path) DO UPDATE SET
                   length=excluded.length,
                   checksum=excluded.checksum",
            )
            .bind(root_id)
            .bind(&file.rel_path)
            .bind(len_i64)
            .bind(&file.checksum)
            .execute(&mut **tx)
            .await?;
        }
        Ok(())
    }

    #[instrument(level = "debug", skip(self, segments), fields(root_id = self.root_id.0, segments = segments.len()))]
    pub(crate) async fn replace_segments(
        &mut self,
        rel_path: &str,
        segments: &[SegmentEntry],
    ) -> Result<()> {
        let signed = segments
            .iter()
            .map(|s| SignedSegmentEntry {
                idx: s.idx,
                name: s.name.clone(),
                start: s.start,
                length: s.length,
                checksum: s.checksum.clone(),
                sig_scheme: "md5".to_string(),
                sig_value_hex: s.checksum.clone(),
                sig_size_bytes: s.length,
            })
            .collect::<Vec<_>>();
        self.replace_segments_signed(rel_path, &signed).await
    }

    #[instrument(level = "debug", skip(self, segments), fields(root_id = self.root_id.0, segments = segments.len()))]
    pub(crate) async fn replace_segments_signed(
        &mut self,
        rel_path: &str,
        segments: &[SignedSegmentEntry],
    ) -> Result<()> {
        self.ensure_active()?;
        let root_id = self.root_id.0;
        let tx = self.tx()?;

        sqlx::query("DELETE FROM segments WHERE root_id=?1 AND rel_path=?2")
            .bind(root_id)
            .bind(rel_path)
            .execute(&mut **tx)
            .await?;

        for s in segments {
            let start_i64 = u64_to_i64(s.start, "segment start")?;
            let len_i64 = u64_to_i64(s.length, "segment length")?;
            let sig_size_i64 = u64_to_i64(s.sig_size_bytes, "sig_size_bytes")?;

            sqlx::query(
                "INSERT INTO segments(
                    root_id, rel_path, idx, name, start, length, checksum,
                    sig_scheme, sig_value_hex, sig_size_bytes
                 )
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            )
            .bind(root_id)
            .bind(rel_path)
            .bind(s.idx as i64)
            .bind(&s.name)
            .bind(start_i64)
            .bind(len_i64)
            .bind(&s.checksum)
            .bind(&s.sig_scheme)
            .bind(&s.sig_value_hex)
            .bind(sig_size_i64)
            .execute(&mut **tx)
            .await?;
        }
        Ok(())
    }

    #[instrument(level = "debug", skip(self), fields(root_id = self.root_id.0))]
    pub(crate) async fn begin_seen_set(&mut self) -> Result<()> {
        self.ensure_active()?;
        self.ensure_seen_set().await
    }

    #[instrument(level = "debug", skip(self), fields(root_id = self.root_id.0))]
    pub(crate) async fn mark_seen(&mut self, rel_path: &str) -> Result<()> {
        self.ensure_active()?;
        self.ensure_seen_set().await?;
        let tx = self.tx()?;
        sqlx::query("INSERT OR IGNORE INTO temp_seen(rel_path) VALUES (?1)")
            .bind(rel_path)
            .execute(&mut **tx)
            .await?;
        Ok(())
    }

    #[instrument(level = "debug", skip(self), fields(root_id = self.root_id.0))]
    pub(crate) async fn prune_unseen(&mut self) -> Result<()> {
        self.ensure_active()?;
        self.ensure_seen_set().await?;

        let root_id = self.root_id.0;
        let tx = self.tx()?;

        sqlx::query(
            "DELETE FROM files AS f
             WHERE f.root_id=?1
               AND NOT EXISTS (SELECT 1 FROM temp_seen s WHERE s.rel_path = f.rel_path)",
        )
        .bind(root_id)
        .execute(&mut **tx)
        .await?;

        self.drop_seen_set().await?;
        Ok(())
    }

    #[instrument(level = "debug", skip(self), fields(root_id = self.root_id.0))]
    pub(crate) async fn delete_file(&mut self, rel_path: &str) -> Result<()> {
        self.ensure_active()?;
        let root_id = self.root_id.0;
        let tx = self.tx()?;
        sqlx::query("DELETE FROM files WHERE root_id=?1 AND rel_path=?2")
            .bind(root_id)
            .bind(rel_path)
            .execute(&mut **tx)
            .await?;
        Ok(())
    }

    #[instrument(level = "debug", skip(self), fields(root_id = self.root_id.0))]
    pub(crate) async fn commit(mut self) -> Result<()> {
        self.ensure_active()?;

        if self.seen_active {
            let _ = self.drop_seen_set().await;
        }

        let root_id = self.root_id.0;
        let stamp = self
            .stamp
            .take()
            .ok_or_else(|| Error::Store("session missing stamp".to_string()))?;

        let tx = self
            .tx
            .as_mut()
            .ok_or_else(|| Error::Store("session closed".to_string()))?;

        sqlx::query(
            "INSERT INTO folder_stamps(root_id, algo, hash64, file_count, total_bytes)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(root_id) DO UPDATE SET
               algo=excluded.algo,
               hash64=excluded.hash64,
               file_count=excluded.file_count,
               total_bytes=excluded.total_bytes",
        )
        .bind(root_id)
        .bind(stamp.algo)
        .bind(stamp.hash64 as i64)
        .bind(stamp.file_count as i64)
        .bind(stamp.total_bytes as i64)
        .execute(&mut **tx)
        .await?;

        let tx = self
            .tx
            .take()
            .ok_or_else(|| Error::Store("session closed".to_string()))?;
        tx.commit().await?;
        Ok(())
    }

    #[instrument(level = "debug", skip(self), fields(root_id = self.root_id.0))]
    pub(crate) async fn rollback(mut self) -> Result<()> {
        if self.active {
            if let Some(tx) = self.tx.take() {
                tx.rollback().await?;
            }
        }
        Ok(())
    }
}

fn u64_to_i64(value: u64, label: &str) -> Result<i64> {
    i64::try_from(value).map_err(|_| Error::InvalidInput(format!("{label} exceeds i64")))
}
