# Releasing ByteLedger

1. Ensure tests pass: `cargo test`.
2. Run quality gates:
   - `cargo fmt --all -- --check`
   - `cargo clippy --all-targets --all-features -- -D warnings`
   - `cargo test --all-targets`
3. Update `CHANGELOG.md` and crate version in `Cargo.toml`.
4. Commit release changes.
5. Tag release as `v<version>` (example: `v0.1.0`).
6. Push commit + tag.
7. Tag push triggers release workflow and `cargo publish`.
