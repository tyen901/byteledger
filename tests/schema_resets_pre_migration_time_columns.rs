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
async fn init_resets_pre_migration_schema_with_time_columns() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("pre_migration.db");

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
              name TEXT NOT NULL UNIQUE,
              created_at INTEGER NOT NULL DEFAULT (unixepoch()),
              updated_at INTEGER NOT NULL DEFAULT (unixepoch())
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
              created_at INTEGER NOT NULL DEFAULT (unixepoch()),
              updated_at INTEGER NOT NULL DEFAULT (unixepoch()),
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
              computed_at INTEGER NOT NULL DEFAULT (unixepoch()),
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
              updated_at INTEGER NOT NULL DEFAULT (unixepoch()),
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
              PRIMARY KEY(root_id, rel_path, idx),
              FOREIGN KEY(root_id, rel_path) REFERENCES files(root_id, rel_path) ON DELETE CASCADE
            )
            "#,
        )
        .execute(&mut conn)
        .await
        .expect("create segments");

        sqlx::query("INSERT INTO inventories(name) VALUES ('pre-migration')")
            .execute(&mut conn)
            .await
            .expect("insert inventory");
    }

    let store = SqliteStore::open(&db_path).await.expect("open store");
    let db = InventoryDb::new(store);
    db.init()
        .await
        .expect("init should reset pre-migration schema");

    let mut conn = open_conn(&db_path).await;
    assert!(
        !has_column(&mut conn, "inventories", "created_at").await,
        "inventories.created_at must be removed"
    );
    assert!(
        !has_column(&mut conn, "inventories", "updated_at").await,
        "inventories.updated_at must be removed"
    );
    assert!(
        !has_column(&mut conn, "roots", "created_at").await,
        "roots.created_at must be removed"
    );
    assert!(
        !has_column(&mut conn, "roots", "updated_at").await,
        "roots.updated_at must be removed"
    );
    assert!(
        !has_column(&mut conn, "folder_stamps", "computed_at").await,
        "folder_stamps.computed_at must be removed"
    );
    assert!(
        !has_column(&mut conn, "files", "updated_at").await,
        "files.updated_at must be removed"
    );

    let inventories_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM inventories")
        .fetch_one(&mut conn)
        .await
        .expect("count inventories");
    assert_eq!(inventories_count, 0, "pre-migration rows should be dropped");
}
