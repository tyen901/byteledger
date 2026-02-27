use byteledger::{InventoryDb, SqliteStore};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{Connection, Row};

async fn open_conn(path: &std::path::Path) -> sqlx::SqliteConnection {
    sqlx::SqliteConnection::connect_with(
        &SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true),
    )
    .await
    .expect("open sqlite connection")
}

async fn has_column(conn: &mut sqlx::SqliteConnection, table: &str, column: &str) -> bool {
    let rows = sqlx::query(&format!("PRAGMA table_info({table})"))
        .fetch_all(&mut *conn)
        .await
        .expect("query table_info");
    rows.iter()
        .any(|r| r.get::<String, _>(1).eq_ignore_ascii_case(column))
}

#[tokio::test]
async fn init_migrates_files_table_and_preserves_rows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("legacy_file_type.db");

    {
        let mut conn = open_conn(&db_path).await;
        sqlx::query("PRAGMA foreign_keys = ON")
            .execute(&mut conn)
            .await
            .expect("pragma");

        sqlx::query(
            r#"
            CREATE TABLE inventories (
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              name TEXT NOT NULL UNIQUE
            )
            "#,
        )
        .execute(&mut conn)
        .await
        .expect("create inventories");

        sqlx::query(
            r#"
            CREATE TABLE roots (
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              inventory_id INTEGER NOT NULL,
              root_path TEXT NOT NULL,
              UNIQUE(inventory_id, root_path),
              FOREIGN KEY(inventory_id) REFERENCES inventories(id) ON DELETE CASCADE
            )
            "#,
        )
        .execute(&mut conn)
        .await
        .expect("create roots");

        sqlx::query(
            r#"
            CREATE TABLE folder_stamps (
              root_id INTEGER PRIMARY KEY,
              algo TEXT NOT NULL,
              hash64 INTEGER NOT NULL,
              file_count INTEGER NOT NULL,
              total_bytes INTEGER NOT NULL,
              FOREIGN KEY(root_id) REFERENCES roots(id) ON DELETE CASCADE
            )
            "#,
        )
        .execute(&mut conn)
        .await
        .expect("create folder_stamps");

        sqlx::query(
            r#"
            CREATE TABLE files (
              root_id INTEGER NOT NULL,
              rel_path TEXT NOT NULL,
              length INTEGER NOT NULL,
              checksum TEXT,
              file_type TEXT,
              PRIMARY KEY(root_id, rel_path),
              FOREIGN KEY(root_id) REFERENCES roots(id) ON DELETE CASCADE
            )
            "#,
        )
        .execute(&mut conn)
        .await
        .expect("create files");

        sqlx::query(
            r#"
            CREATE TABLE segments (
              root_id INTEGER NOT NULL,
              rel_path TEXT NOT NULL,
              idx INTEGER NOT NULL,
              name TEXT NOT NULL,
              start INTEGER NOT NULL,
              length INTEGER NOT NULL,
              checksum TEXT NOT NULL,
              sig_scheme TEXT,
              sig_value_hex TEXT,
              sig_size_bytes INTEGER,
              PRIMARY KEY(root_id, rel_path, idx),
              FOREIGN KEY(root_id, rel_path) REFERENCES files(root_id, rel_path) ON DELETE CASCADE
            )
            "#,
        )
        .execute(&mut conn)
        .await
        .expect("create segments");

        sqlx::query("CREATE INDEX IF NOT EXISTS idx_files_root ON files(root_id)")
            .execute(&mut conn)
            .await
            .expect("idx files root");
        sqlx::query("CREATE INDEX IF NOT EXISTS idx_segments_root ON segments(root_id)")
            .execute(&mut conn)
            .await
            .expect("idx segments root");
        sqlx::query("CREATE INDEX IF NOT EXISTS idx_segments_file ON segments(root_id, rel_path)")
            .execute(&mut conn)
            .await
            .expect("idx segments file");

        sqlx::query("INSERT INTO inventories(id, name) VALUES (1, 'legacy')")
            .execute(&mut conn)
            .await
            .expect("insert inventory");
        sqlx::query("INSERT INTO roots(id, inventory_id, root_path) VALUES (10, 1, '/tmp/root')")
            .execute(&mut conn)
            .await
            .expect("insert root");
        sqlx::query(
            "INSERT INTO files(root_id, rel_path, length, checksum, file_type)
             VALUES (10, 'mods/@ace/addon.pbo', 123, 'ABC', 'PBO')",
        )
        .execute(&mut conn)
        .await
        .expect("insert file");
        sqlx::query(
            "INSERT INTO segments(
                root_id, rel_path, idx, name, start, length, checksum,
                sig_scheme, sig_value_hex, sig_size_bytes
             ) VALUES (10, 'mods/@ace/addon.pbo', 0, 'md5', 0, 123, 'ABC', 'md5', 'ABC', 123)",
        )
        .execute(&mut conn)
        .await
        .expect("insert segment");
    }

    let store = SqliteStore::open(&db_path).await.expect("open store");
    let db = InventoryDb::new(store);
    db.init().await.expect("init should migrate file_type");

    let mut conn = open_conn(&db_path).await;
    assert!(
        !has_column(&mut conn, "files", "file_type").await,
        "files.file_type must be removed"
    );

    let file_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM files")
        .fetch_one(&mut conn)
        .await
        .expect("count files");
    assert_eq!(file_count, 1, "legacy files rows must be preserved");

    let segment_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM segments")
        .fetch_one(&mut conn)
        .await
        .expect("count segments");
    assert_eq!(segment_count, 1, "segments rows must be preserved");
}
