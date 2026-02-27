# ByteLedger

`ByteLedger` is a standalone Rust crate for maintaining a local inventory database of files and exposing a stable storage API for inventory consumers.

## Features

- SQLite-backed inventory storage
- Root/inventory lifecycle APIs
- Snapshot and metrics export

## Install

```toml
[dependencies]
byteledger = "0.1"
```

## Release tags

Releases are tagged as `vX.Y.Z`.

Example:

```bash
git tag v0.1.0
git push origin v0.1.0
```

## Quality gates

```bash
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-targets
```

## Benchmarks

Criterion benchmark suite:

```bash
cargo bench --bench inventory_retrieval
```

This includes:

- Synthetic retrieval benchmark (`10,000` files)
- Realistic retrieval benchmark (`120,000` files with nested mod-style paths)

## Schema migrations

Runtime migrations are versioned through `schema_meta.schema_version`.
Migration notes live under `migrations/`.
