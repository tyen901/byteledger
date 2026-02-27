# Database migrations

`ByteLedger` uses a versioned migration flow driven by `schema_meta.schema_version`.

- `v1 -> v2`: drop legacy `files.file_type` while preserving file rows.
- `v2 -> v3`: add `idx_files_root_checksum` for retrieval speed.

New migrations should:

1. Increment the latest schema version constant in `src/sqlite.rs`.
2. Add migration SQL/logic in `run_migrations`.
3. Update `schema.sql` to represent the latest schema for fresh databases.
4. Add/extend integration tests in `tests/schema_migration_paths.rs`.
