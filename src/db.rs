use crate::{
    sqlite::SqliteUpdateSession, Error, FileEntry, FolderStamp, InventoryId, InventoryMetrics,
    InventorySnapshot, Result, RootId, SegmentEntry, SegmentLocation, SignedSegmentEntry,
    SignedSegmentRecord, SqliteStore,
};

/// Low-level DB facade for inventory storage operations.
#[derive(Clone)]
pub struct InventoryDb {
    store: SqliteStore,
}

impl InventoryDb {
    pub fn new(store: SqliteStore) -> Self {
        Self { store }
    }

    pub fn store(&self) -> &SqliteStore {
        &self.store
    }

    pub async fn init(&self) -> Result<()> {
        self.store.init().await
    }

    pub async fn get_or_create_inventory(&self, name: &str) -> Result<InventoryId> {
        require_non_empty("inventory name", name)?;
        self.store.get_or_create_inventory(name).await
    }

    pub async fn get_or_create_root(
        &self,
        inventory_id: InventoryId,
        root_path: &str,
    ) -> Result<RootId> {
        require_non_empty("root path", root_path)?;
        self.store.get_or_create_root(inventory_id, root_path).await
    }

    pub async fn get_last_stamp(&self, root_id: RootId) -> Result<Option<FolderStamp>> {
        self.store.get_last_stamp(root_id).await
    }

    pub async fn is_dirty(&self, root_id: RootId, current: &FolderStamp) -> Result<bool> {
        let last = self.store.get_last_stamp(root_id).await?;
        Ok(match last {
            None => true,
            Some(prev) => {
                prev.algo != current.algo
                    || prev.hash64 != current.hash64
                    || prev.file_count != current.file_count
                    || prev.total_bytes != current.total_bytes
            }
        })
    }

    pub async fn export_file_index(&self, root_id: RootId) -> Result<Vec<FileEntry>> {
        self.store.export_file_index(root_id).await
    }

    pub async fn stream_file_index(
        &self,
        root_id: RootId,
        mut cb: impl FnMut(FileEntry) -> Result<()>,
    ) -> Result<()> {
        self.store.stream_file_index(root_id, &mut cb).await
    }

    pub async fn begin_update(&self, root_id: RootId) -> Result<UpdateSession> {
        Ok(UpdateSession {
            inner: self.store.begin_update(root_id).await?,
        })
    }

    pub async fn export_snapshot(&self, root_id: RootId) -> Result<InventorySnapshot> {
        self.store.export_snapshot(root_id).await
    }

    pub async fn metrics(&self, root_id: RootId) -> Result<InventoryMetrics> {
        self.store.metrics(root_id).await
    }

    pub async fn get_file_length(&self, root_id: RootId, rel_path: &str) -> Result<Option<u64>> {
        self.store.get_file_length(root_id, rel_path).await
    }

    pub async fn get_segment_locations_by_signature(
        &self,
        root_id: RootId,
        sig_scheme: &str,
        sig_value_hex: &str,
        sig_size_bytes: u64,
    ) -> Result<Vec<SegmentLocation>> {
        self.store
            .get_segment_locations_by_signature(root_id, sig_scheme, sig_value_hex, sig_size_bytes)
            .await
    }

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
        self.store
            .has_segment_location(
                root_id,
                rel_path,
                sig_scheme,
                sig_value_hex,
                sig_size_bytes,
                start,
                length,
            )
            .await
    }

    pub async fn get_signed_segments_for_file(
        &self,
        root_id: RootId,
        rel_path: &str,
    ) -> Result<Vec<SignedSegmentRecord>> {
        self.store.get_signed_segments_for_file(root_id, rel_path).await
    }

    pub async fn upsert_file_and_replace_segments_signed(
        &self,
        root_id: RootId,
        rel_path: &str,
        size_bytes: u64,
        segments: &[SignedSegmentEntry],
    ) -> Result<()> {
        require_non_empty("file rel_path", rel_path)?;
        self.store
            .upsert_file_and_replace_segments_signed(root_id, rel_path, size_bytes, segments)
            .await
    }
}

pub struct UpdateSession {
    inner: SqliteUpdateSession,
}

impl UpdateSession {
    pub async fn set_stamp(&mut self, stamp: FolderStamp) -> Result<()> {
        if stamp.algo.trim().is_empty() {
            return Err(Error::InvalidInput(
                "stamp algo must not be empty".to_string(),
            ));
        }
        self.inner.set_stamp(stamp).await
    }

    pub async fn upsert_file(&mut self, file: &FileEntry) -> Result<()> {
        require_non_empty("file rel_path", &file.rel_path)?;
        self.inner.upsert_file(file).await
    }

    pub async fn upsert_files_batch(&mut self, files: &[FileEntry]) -> Result<()> {
        for f in files {
            require_non_empty("file rel_path", &f.rel_path)?;
        }
        self.inner.upsert_files_batch(files).await
    }

    pub async fn replace_segments(
        &mut self,
        rel_path: &str,
        segments: &[SegmentEntry],
    ) -> Result<()> {
        require_non_empty("file rel_path", rel_path)?;
        self.inner.replace_segments(rel_path, segments).await
    }

    pub async fn replace_segments_signed(
        &mut self,
        rel_path: &str,
        segments: &[SignedSegmentEntry],
    ) -> Result<()> {
        require_non_empty("file rel_path", rel_path)?;
        self.inner.replace_segments_signed(rel_path, segments).await
    }

    pub async fn begin_seen_set(&mut self) -> Result<()> {
        self.inner.begin_seen_set().await
    }

    pub async fn mark_seen(&mut self, rel_path: &str) -> Result<()> {
        require_non_empty("file rel_path", rel_path)?;
        self.inner.mark_seen(rel_path).await
    }

    pub async fn prune_unseen(&mut self) -> Result<()> {
        self.inner.prune_unseen().await
    }

    pub async fn delete_file(&mut self, rel_path: &str) -> Result<()> {
        require_non_empty("file rel_path", rel_path)?;
        self.inner.delete_file(rel_path).await
    }

    pub async fn commit(self) -> Result<()> {
        self.inner.commit().await
    }

    pub async fn rollback(self) -> Result<()> {
        self.inner.rollback().await
    }
}

fn require_non_empty(label: &str, s: &str) -> Result<()> {
    if s.trim().is_empty() {
        return Err(Error::InvalidInput(format!("{label} must not be empty")));
    }
    Ok(())
}
