#![forbid(unsafe_code)]

mod api;
mod db;
mod error;
mod model;
mod sqlite;
mod sqlite_conn;

pub use api::{Inventory, RootInventory};
pub use db::{InventoryDb, UpdateSession};
pub use error::{Error, Result};
pub use model::{
    DirtyFile, DirtyKind, FileEntry, FileWithSegments, FolderStamp, InventoryId,
    InventoryMetrics, InventorySnapshot, RootId, SegmentEntry,
};
pub use sqlite::SqliteStore;
