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

async fn has_index(conn: &mut sqlx::SqliteConnection, table: &str, index_name: &str) -> bool {
    let rows = sqlx::query(&format!("PRAGMA index_list({table})"))
        .fetch_all(&mut *conn)
        .await
        .expect("query index_list");
    rows.iter()
        .any(|r| r.get::<String, _>(1).as_str() == index_name)
}

async fn schema_version(conn: &mut sqlx::SqliteConnection) -> String {
    sqlx::query_scalar("SELECT value FROM schema_meta WHERE key='schema_version'")
        .fetch_one(&mut *conn)
        .await
        .expect("schema version")
}

#[tokio::test]
async fn init_sets_latest_schema_version_and_indexes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("fresh.db");

    let store = SqliteStore::open(&db_path).await.expect("open store");
    let db = InventoryDb::new(store);
    db.init().await.expect("init");

    let mut conn = open_conn(&db_path).await;
    assert_eq!(schema_version(&mut conn).await, "3");
    assert!(has_index(&mut conn, "files", "idx_files_root").await);
    assert!(has_index(&mut conn, "files", "idx_files_root_checksum").await);
    assert!(has_index(&mut conn, "segments", "idx_segments_sig").await);
}

#[tokio::test]
async fn init_recovers_from_missing_or_invalid_schema_meta() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("invalid_meta.db");

    {
        let mut conn = open_conn(&db_path).await;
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
              UNIQUE(inventory_id, root_path)
            )
            "#,
        )
        .execute(&mut conn)
        .await
        .expect("create roots");
        sqlx::query(
            r#"
            CREATE TABLE files (
              root_id INTEGER NOT NULL,
              rel_path TEXT NOT NULL,
              length INTEGER NOT NULL,
              checksum TEXT,
              PRIMARY KEY(root_id, rel_path)
            )
            "#,
        )
        .execute(&mut conn)
        .await
        .expect("create files");
        sqlx::query(
            r#"
            CREATE TABLE schema_meta (
              key TEXT PRIMARY KEY,
              value TEXT NOT NULL
            )
            "#,
        )
        .execute(&mut conn)
        .await
        .expect("create schema_meta");
        sqlx::query(
            "INSERT INTO schema_meta(key, value) VALUES ('schema_version', 'not-a-number')",
        )
        .execute(&mut conn)
        .await
        .expect("seed invalid schema");
    }

    let store = SqliteStore::open(&db_path).await.expect("open store");
    let db = InventoryDb::new(store);
    db.init().await.expect("init");

    let mut conn = open_conn(&db_path).await;
    assert_eq!(schema_version(&mut conn).await, "3");
    assert!(has_index(&mut conn, "files", "idx_files_root_checksum").await);
}

#[tokio::test]
async fn init_is_idempotent_after_migration() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("idempotent.db");

    {
        let mut conn = open_conn(&db_path).await;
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
              UNIQUE(inventory_id, root_path)
            )
            "#,
        )
        .execute(&mut conn)
        .await
        .expect("create roots");
        sqlx::query(
            r#"
            CREATE TABLE files (
              root_id INTEGER NOT NULL,
              rel_path TEXT NOT NULL,
              length INTEGER NOT NULL,
              checksum TEXT,
              file_type TEXT,
              PRIMARY KEY(root_id, rel_path)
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
              PRIMARY KEY(root_id, rel_path, idx)
            )
            "#,
        )
        .execute(&mut conn)
        .await
        .expect("create segments");
        sqlx::query("INSERT INTO inventories(id, name) VALUES (1, 'legacy')")
            .execute(&mut conn)
            .await
            .expect("insert inventory");
        sqlx::query("INSERT INTO roots(id, inventory_id, root_path) VALUES (1, 1, '/legacy')")
            .execute(&mut conn)
            .await
            .expect("insert root");
        sqlx::query(
            "INSERT INTO files(root_id, rel_path, length, checksum, file_type)
             VALUES (1, 'a/file.pbo', 42, 'ABCDEF', 'file')",
        )
        .execute(&mut conn)
        .await
        .expect("seed legacy schema");
    }

    let store = SqliteStore::open(&db_path).await.expect("open store");
    let db = InventoryDb::new(store.clone());
    db.init().await.expect("first init");
    db.init().await.expect("second init");

    let mut conn = open_conn(&db_path).await;
    let row_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM files")
        .fetch_one(&mut conn)
        .await
        .expect("count files");
    assert_eq!(row_count, 1);

    let checksum: String =
        sqlx::query_scalar("SELECT checksum FROM files WHERE root_id=?1 AND rel_path=?2")
            .bind(1_i64)
            .bind("a/file.pbo")
            .fetch_one(&mut conn)
            .await
            .expect("select migrated row");
    assert_eq!(checksum, "ABCDEF");
    assert_eq!(schema_version(&mut conn).await, "3");
}
