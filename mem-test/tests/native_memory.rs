//! Rust heap budgets for snapshot retention and serialized metadata scan planning.
//! Run with `cargo test --workspace --all-features --test native_memory --
//! --nocapture`.

use std::io::Write;

use delta_kernel::engine::sync::SyncEngine;
use delta_kernel::{Engine, Operation, Snapshot};
use peak_alloc::PeakAlloc;
use serde_json::json;
use url::Url;

#[global_allocator]
static ALLOC: PeakAlloc = PeakAlloc;

fn write_log(
    engine: &SyncEngine,
    root: &Url,
    columns: usize,
    commits: u64,
    files_per_commit: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let fields: Vec<_> = (0..columns)
        .map(|i| json!({"name": format!("c{i}"), "type": "long", "nullable": true, "metadata": {}}))
        .collect();
    let metadata = json!({"metaData": {
        "id": "b40d2469-1050-47d3-a2eb-a627bdefe0a8",
        "format": {"provider": "parquet", "options": {}},
        "schemaString": json!({"type": "struct", "fields": fields}).to_string(),
        "partitionColumns": [],
        "configuration": {}
    }});
    for version in 0..commits {
        let mut file = Vec::new();
        if version == 0 {
            let protocol = json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}});
            writeln!(file, "{protocol}\n{metadata}")?;
        }
        for i in 0..files_per_commit {
            let add = json!({"add": {
                "path": format!("{version}-{i}.parquet"), "partitionValues": {},
                "size": 1024, "modificationTime": 0, "dataChange": true
            }});
            writeln!(file, "{add}")?;
        }
        let path = root.join(&format!("_delta_log/{version:020}.json"))?;
        engine
            .storage_handler()
            .put(&path, file.into(), false /* overwrite */)?;
    }
    Ok(())
}

// Keep one test in this binary because the allocator counters are process-wide.
#[test]
fn native_memory() -> Result<(), Box<dyn std::error::Error>> {
    let url = Url::parse("memory:///table/")?;
    // Rounded KiB ceilings with roughly 25% headroom over workspace --all-features. The first
    // plan includes lazy initialization. Investigate growth before raising either limit.
    for (name, columns, commits, files, retained_kib, peak_kib) in [
        ("small", 1, 1, 1, 5, 212),
        ("wide", 1000, 1, 1, 400, 1792),
        ("many files", 1, 1, 1000, 5, 108),
        ("long history", 1, 1000, 1, 368, 992),
    ] {
        // GIVEN: a JSON log with fixed paths and no background I/O during measurement.
        let engine = SyncEngine::in_memory();
        write_log(&engine, &url, columns, commits, files)?;
        let load = || Snapshot::builder_for(url.clone()).build(&engine);
        let snapshot = load()?;
        assert_eq!(snapshot.version(), commits - 1);
        assert_eq!(snapshot.schema().num_fields(), columns);

        // WHEN: dropping the snapshot releases its private allocations.
        let live = ALLOC.current_usage();
        drop(snapshot);
        let retained = live - ALLOC.current_usage();

        // WHEN: build and encode the metadata scan plan on a fresh, already loaded snapshot.
        let snapshot = load()?;
        let baseline = ALLOC.current_usage();
        ALLOC.reset_peak_usage();
        {
            let scan = snapshot.scan_builder().build()?;
            let plan = scan.declarative_metadata_scan_plan(&engine)?.unwrap();
            let bytes = Operation::QueryPlan(plan).to_proto_bytes();
            assert!(!bytes.is_empty());
        }
        let peak = ALLOC.peak_usage() - baseline;

        // THEN: retained snapshot bytes and incremental planning peak stay within budget.
        println!("{name}: {retained} retained bytes, {peak} peak planning bytes");
        assert!(
            retained > 0 && retained <= retained_kib * 1024,
            "{name}: retained {retained} bytes, budget {retained_kib} KiB"
        );
        assert!(
            peak > 0 && peak <= peak_kib * 1024,
            "{name}: peak planning allocation {peak} bytes, budget {peak_kib} KiB"
        );
    }
    Ok(())
}
