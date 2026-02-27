# Database migrations

`ByteLedger` uses `sqlx::migrate!` and SQL files in this folder.

- `0001_init_schema.sql`: canonical schema bootstrap for fresh/existing DBs.
- `0002_add_segments_signature_index.sql`: adds signature lookup index.
- `0003_add_files_checksum_index.sql`: adds files checksum index.

New migrations should:

1. Add a new numbered SQL file in this directory.
2. Update `schema.sql` to match the newest schema snapshot.
3. Add or extend integration tests that validate current-schema migration behavior.
