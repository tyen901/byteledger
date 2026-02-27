# Changelog

All notable changes to this project will be documented in this file.

## [0.2.0] - 2026-02-27

- Migrated storage layer from `rusqlite` to async `sqlx` with pooled connections.
- Replaced custom connection plumbing with `sqlx` pool/transaction primitives.
- Converted public DB and API methods to async.
- Introduced SQL-file migrations driven by `sqlx::migrate!`.
- Reworked migration integration tests and benchmarks to async paths.

## [0.1.0] - 2026-02-27

- Initial extraction from Fleet inventory subsystem.
- Provides standalone `ByteLedger` crate API for storage, scanning, and Flux inventory access.
- Added versioned schema migration path with robust legacy detection.
- Added CI quality gates for fmt, clippy (`-D warnings`), tests, and line coverage threshold.
- Added Criterion retrieval benchmarks for synthetic and realistic dataset sizes.
