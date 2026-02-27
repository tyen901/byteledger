use byteledger::{FileEntry, FolderStamp, InventoryDb, RootId, SqliteStore};
use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion};
use std::hint::black_box;
use tempfile::TempDir;
use tokio::runtime::Runtime;

struct Fixture {
    _dir: TempDir,
    store: SqliteStore,
    root_id: RootId,
}

fn build_fixture(file_count: usize, realistic_layout: bool) -> Fixture {
    let runtime = Runtime::new().expect("runtime");
    runtime.block_on(async move {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("bench_inventory.db");

        let store = SqliteStore::open(&db_path).await.expect("open store");
        let db = InventoryDb::new(store.clone());
        db.init().await.expect("init schema");

        let inventory_id = db
            .get_or_create_inventory("bench")
            .await
            .expect("create inventory");
        let root_id = db
            .get_or_create_root(inventory_id, "/bench/root")
            .await
            .expect("create root");

        let mut session = db.begin_update(root_id).await.expect("begin update");

        let chunk_size = 2_000usize;
        let mut offset = 0usize;
        while offset < file_count {
            let end = (offset + chunk_size).min(file_count);
            let mut chunk = Vec::with_capacity(end - offset);

            for i in offset..end {
                let rel_path = if realistic_layout {
                    format!(
                        "mods/mod_{:03}/addons/chunk_{:03}/asset_{:06}.pbo",
                        i % 100,
                        i % 250,
                        i
                    )
                } else {
                    format!("synthetic/file_{i:06}.bin")
                };

                let entry = FileEntry {
                    rel_path,
                    length: ((i % 1_024) + 1_024) as u64,
                    checksum: Some(format!("{:032X}", i as u128)),
                };
                chunk.push(entry);
            }

            session
                .upsert_files_batch(&chunk)
                .await
                .expect("upsert files batch");
            offset = end;
        }

        session
            .set_stamp(FolderStamp {
                algo: "byteledger-bench-v1".to_string(),
                hash64: 0xA5A5_5A5A_A5A5_5A5A,
                file_count: file_count as u64,
                total_bytes: (file_count as u64) * 1_536,
            })
            .await
            .expect("set stamp");
        session.commit().await.expect("commit");

        Fixture {
            _dir: dir,
            store,
            root_id,
        }
    })
}

fn bench_export_file_index(c: &mut Criterion) {
    let mut group = c.benchmark_group("export_file_index");

    let synthetic_count = 10_000usize;
    let synthetic = build_fixture(synthetic_count, false);
    group.bench_with_input(
        BenchmarkId::new("synthetic", synthetic_count),
        &synthetic,
        |b, fixture| {
            let runtime = Runtime::new().expect("runtime");
            b.iter(|| {
                let files = runtime
                    .block_on(fixture.store.export_file_index(fixture.root_id))
                    .expect("export_file_index");
                black_box(files.len());
            });
        },
    );

    let realistic_count = 120_000usize;
    let realistic = build_fixture(realistic_count, true);
    group.bench_with_input(
        BenchmarkId::new("realistic", realistic_count),
        &realistic,
        |b, fixture| {
            let runtime = Runtime::new().expect("runtime");
            b.iter(|| {
                let files = runtime
                    .block_on(fixture.store.export_file_index(fixture.root_id))
                    .expect("export_file_index");
                black_box(files.len());
            });
        },
    );

    group.finish();
}

fn bench_stream_file_index(c: &mut Criterion) {
    let mut group = c.benchmark_group("stream_file_index");
    let realistic_count = 120_000usize;
    let fixture = build_fixture(realistic_count, true);

    group.bench_with_input(
        BenchmarkId::new("realistic", realistic_count),
        &fixture,
        |b, fixture| {
            let runtime = Runtime::new().expect("runtime");
            b.iter(|| {
                let mut seen = 0usize;
                runtime
                    .block_on(
                        fixture
                            .store
                            .stream_file_index(fixture.root_id, &mut |entry| {
                                seen += entry.rel_path.len();
                                Ok(())
                            }),
                    )
                    .expect("stream_file_index");
                black_box(seen);
            });
        },
    );

    group.finish();
}

criterion_group!(benches, bench_export_file_index, bench_stream_file_index);
criterion_main!(benches);
