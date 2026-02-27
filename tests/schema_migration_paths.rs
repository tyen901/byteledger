use byteledger::{InventoryDb, SqliteStore};
use rusqlite::{params, Connection};

fn has_index(conn: &Connection, table: &str, index_name: &str) -> bool {
    let mut stmt = conn
        .prepare(&format!("PRAGMA index_list({table})"))
        .expect("prepare index_list");
    let rows = stmt
        .query_map([], |r| r.get::<_, String>(1))
        .expect("query index_list");
    let names: Vec<String> = rows.filter_map(|r| r.ok()).collect();
    names.iter().any(|name| name == index_name)
}

fn schema_version(conn: &Connection) -> String {
    conn.query_row(
        "SELECT value FROM schema_meta WHERE key='schema_version'",
        [],
        |r| r.get(0),
    )
    .expect("schema version")
}

#[test]
fn init_sets_latest_schema_version_and_indexes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("fresh.db");

    let store = SqliteStore::open(&db_path).expect("open store");
    let db = InventoryDb::new(store);
    db.init().expect("init");

    let conn = Connection::open(&db_path).expect("open db");
    assert_eq!(schema_version(&conn), "3");
    assert!(has_index(&conn, "files", "idx_files_root"));
    assert!(has_index(&conn, "files", "idx_files_root_checksum"));
    assert!(has_index(&conn, "segments", "idx_segments_sig"));
}

#[test]
fn init_recovers_from_missing_or_invalid_schema_meta() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("invalid_meta.db");

    {
        let conn = Connection::open(&db_path).expect("open legacy db");
        conn.execute_batch(
            r#"
            CREATE TABLE inventories (
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              name TEXT NOT NULL UNIQUE
            );
            CREATE TABLE roots (
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              inventory_id INTEGER NOT NULL,
              root_path TEXT NOT NULL,
              UNIQUE(inventory_id, root_path)
            );
            CREATE TABLE files (
              root_id INTEGER NOT NULL,
              rel_path TEXT NOT NULL,
              length INTEGER NOT NULL,
              checksum TEXT,
              PRIMARY KEY(root_id, rel_path)
            );
            CREATE TABLE schema_meta (
              key TEXT PRIMARY KEY,
              value TEXT NOT NULL
            );
            INSERT INTO schema_meta(key, value) VALUES ('schema_version', 'not-a-number');
            "#,
        )
        .expect("seed invalid schema");
    }

    let store = SqliteStore::open(&db_path).expect("open store");
    let db = InventoryDb::new(store);
    db.init().expect("init");

    let conn = Connection::open(&db_path).expect("open db");
    assert_eq!(schema_version(&conn), "3");
    assert!(has_index(&conn, "files", "idx_files_root_checksum"));
}

#[test]
fn init_is_idempotent_after_migration() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("idempotent.db");

    {
        let conn = Connection::open(&db_path).expect("open legacy db");
        conn.execute_batch(
            r#"
            CREATE TABLE inventories (
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              name TEXT NOT NULL UNIQUE
            );
            CREATE TABLE roots (
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              inventory_id INTEGER NOT NULL,
              root_path TEXT NOT NULL,
              UNIQUE(inventory_id, root_path)
            );
            CREATE TABLE files (
              root_id INTEGER NOT NULL,
              rel_path TEXT NOT NULL,
              length INTEGER NOT NULL,
              checksum TEXT,
              file_type TEXT,
              PRIMARY KEY(root_id, rel_path)
            );
            CREATE TABLE segments (
              root_id INTEGER NOT NULL,
              rel_path TEXT NOT NULL,
              idx INTEGER NOT NULL,
              name TEXT NOT NULL,
              start INTEGER NOT NULL,
              length INTEGER NOT NULL,
              checksum TEXT NOT NULL,
              PRIMARY KEY(root_id, rel_path, idx)
            );
            INSERT INTO inventories(id, name) VALUES (1, 'legacy');
            INSERT INTO roots(id, inventory_id, root_path) VALUES (1, 1, '/legacy');
            INSERT INTO files(root_id, rel_path, length, checksum, file_type)
              VALUES (1, 'a/file.pbo', 42, 'ABCDEF', 'file');
            "#,
        )
        .expect("seed legacy schema");
    }

    let store = SqliteStore::open(&db_path).expect("open store");
    let db = InventoryDb::new(store.clone());
    db.init().expect("first init");
    db.init().expect("second init");

    let conn = Connection::open(&db_path).expect("open db");
    let row_count: i64 = conn
        .query_row("SELECT COUNT(*) FROM files", [], |r| r.get(0))
        .expect("count files");
    assert_eq!(row_count, 1);

    let checksum: String = conn
        .query_row(
            "SELECT checksum FROM files WHERE root_id=?1 AND rel_path=?2",
            params![1_i64, "a/file.pbo"],
            |r| r.get(0),
        )
        .expect("select migrated row");
    assert_eq!(checksum, "ABCDEF");
    assert_eq!(schema_version(&conn), "3");
}
