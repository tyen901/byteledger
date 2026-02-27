use crate::{Error, InventoryDb, InventoryMetrics, InventorySnapshot, Result, RootId, SqliteStore};
use std::path::{Path, PathBuf};

/// High-level facade for consumers (pipeline/sync/UI) to inspect and manage inventory storage.
///
/// This wraps:
/// - SQLite store + DB operations (InventoryDb)
#[derive(Clone)]
pub struct Inventory {
    db: InventoryDb,
}

impl Inventory {
    pub async fn open_sqlite(db_path: impl AsRef<Path>) -> Result<Self> {
        let store = SqliteStore::open(db_path).await?;
        let db = InventoryDb::new(store);
        db.init().await?;
        Ok(Self { db })
    }

    pub async fn from_store(store: SqliteStore) -> Result<Self> {
        let db = InventoryDb::new(store);
        db.init().await?;
        Ok(Self { db })
    }

    pub fn db(&self) -> &InventoryDb {
        &self.db
    }

    /// Bind to a logical inventory name + on-disk root path.
    pub async fn open_root(
        &self,
        inventory_name: impl AsRef<str>,
        root_path: impl AsRef<Path>,
    ) -> Result<RootInventory> {
        let inventory_name = inventory_name.as_ref().to_string();
        if inventory_name.trim().is_empty() {
            return Err(Error::InvalidInput(
                "inventory_name must not be empty".into(),
            ));
        }

        let root_path = root_path.as_ref().to_path_buf();
        let inv_id = self.db.get_or_create_inventory(&inventory_name).await?;
        let root_id = self
            .db
            .get_or_create_root(inv_id, &root_path.to_string_lossy())
            .await?;

        Ok(RootInventory {
            db: self.db.clone(),
            inventory_name,
            root_id,
            root_path,
        })
    }
}

/// A handle bound to one root.
///
/// This is what most callers should use.
#[derive(Clone)]
pub struct RootInventory {
    db: InventoryDb,
    inventory_name: String,
    root_id: RootId,
    root_path: PathBuf,
}

impl RootInventory {
    pub fn db(&self) -> &InventoryDb {
        &self.db
    }

    pub fn inventory_name(&self) -> &str {
        &self.inventory_name
    }

    pub fn root_id(&self) -> RootId {
        self.root_id
    }

    pub fn root_path(&self) -> &Path {
        &self.root_path
    }

    pub async fn metrics(&self) -> Result<InventoryMetrics> {
        self.db.metrics(self.root_id).await
    }

    pub async fn snapshot(&self) -> Result<InventorySnapshot> {
        self.db.export_snapshot(self.root_id).await
    }
}
