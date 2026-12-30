//! Rust heap budgets for snapshot retention and serialized metadata scan planning.
//! Run with `cargo test --workspace --all-features --test native_memory --
//! --nocapture`.

use std::io::Write;

use delta_kernel::checkpoint::{CheckpointSpec, V2CheckpointConfig};
use delta_kernel::engine::sync::SyncEngine;
use delta_kernel::plans::ir::nodes::Operator;
use delta_kernel::schema::{ArrayType, DataType, MapType, StructField, StructType, schema};
use delta_kernel::{Engine, Operation, Snapshot};
use peak_alloc::PeakAlloc;
use serde_json::json;
use url::Url;

use self::Layout::{Classic, Json, V2};

#[global_allocator]
static ALLOC: PeakAlloc = PeakAlloc;

#[derive(Clone, Copy, PartialEq)]
enum Crc {
    None,
    Metadata,
    AllFiles,
}

#[derive(Clone, Copy, PartialEq)]
enum Layout {
    Json { commits: u64, files: usize },
    Classic(u64),
    V2,
}

// Keep one test in this binary because the allocator counters are process-wide.
#[test]
fn native_memory() -> Result<(), Box<dyn std::error::Error>> {
    // Keep the root path at 211 characters. Each listed commit retains its URL.
    let url = Url::parse(&format!("memory:///{}/", "x".repeat(209)))?;
    let single = Json {
        commits: 1,
        files: 1,
    };
    let many_files = Json {
        commits: 1,
        files: 1000,
    };
    let history = Json {
        commits: 1000,
        files: 1,
    };
    // Agents: never raise baselines or limits automatically on failure. Report the scenario,
    // measured bytes and limit to the author for investigation and human sign-off.
    //
    // Baselines are bytes from Linux x86_64 with workspace --all-features. The small
    // case deliberately includes cold initialization. Repeat it warm as a CRC control.
    for (name, columns, layout, crc, retained_base, peak_base) in [
        ("small", 1, single, Crc::None, 4_872, 174_052),
        ("wide", 700, single, Crc::None, 420_980, 1_903_875),
        ("many files", 1, many_files, Crc::None, 4_872, 87_209),
        ("long history", 1, history, Crc::None, 704_871, 1_317_853),
        ("checkpoint", 1, Classic(0), Crc::None, 5_093, 192_699),
        (
            "wide checkpoint",
            700,
            Classic(0),
            Crc::None,
            421_201,
            1_903_875,
        ),
        (
            "checkpoint + 36",
            1,
            Classic(36),
            Crc::None,
            34_409,
            198_129,
        ),
        (
            "checkpoint + 200",
            1,
            Classic(200),
            Crc::None,
            153_645,
            400_090,
        ),
        (
            "wide checkpoint + 200",
            700,
            Classic(200),
            Crc::None,
            569_753,
            1_903_875,
        ),
        ("no crc", 1, single, Crc::None, 4_872, 87_208),
        ("metadata crc", 1, single, Crc::Metadata, 6_096, 87_208),
        ("all files crc", 1, single, Crc::AllFiles, 7_351, 74_755),
        // These snapshots retain the sidecar and non-file actions embedded in _last_checkpoint.
        ("v2 no crc", 1, V2, Crc::None, 11_050, 156_316),
        ("v2 metadata crc", 1, V2, Crc::Metadata, 12_702, 156_316),
        ("v2 all files crc", 1, V2, Crc::AllFiles, 13_957, 68_977),
    ] {
        // GIVEN: a fixed log and no background I/O during measurement.
        let engine = SyncEngine::in_memory();
        write_log(&engine, &url, columns, layout, crc)?;
        let load = || Snapshot::builder_for(url.clone()).build(&engine);
        let snapshot = load()?;
        let (version, json_files) = match layout {
            Json { commits, .. } => (commits - 1, commits),
            Classic(tail) => (tail, tail),
            V2 => (0, 0),
        };
        assert_eq!(snapshot.version(), version);
        assert_eq!(snapshot.log_segment_stats()?.num_commit_files, json_files);
        assert_eq!(snapshot.crc_at_version().is_some(), crc != Crc::None);
        assert_eq!(
            snapshot
                .crc_at_version()
                .and_then(|c| c.all_files())
                .map(|files| files.len()),
            (crc == Crc::AllFiles).then_some(1)
        );
        assert_eq!(snapshot.schema().num_fields(), columns);

        // WHEN: dropping the snapshot releases its private allocations.
        // This measures a freshly loaded snapshot, before planning populates lazy caches.
        // Allocations that outlive the snapshot are excluded.
        let live = ALLOC.current_usage();
        drop(snapshot);
        let retained = live
            .checked_sub(ALLOC.current_usage())
            .unwrap_or_else(|| panic!("{name}: usage grew while dropping the snapshot"));

        // WHEN: build and encode the metadata scan plan on a fresh, already loaded snapshot.
        let snapshot = load()?;
        // Wide schemas can dominate the combined peak. The narrow checkpoint cases
        // expose the cost of planning longer commit tails.
        let baseline = ALLOC.current_usage();
        ALLOC.reset_peak_usage();
        {
            let scan = snapshot.scan_builder().build()?;
            let plan = scan.declarative_metadata_scan_plan(&engine)?.unwrap();
            // A current allFiles CRC supplies the only row without reading the log.
            // Falling back to JSON replay can still fit under the memory ceiling.
            if crc == Crc::AllFiles {
                let mut sources = plan
                    .nodes
                    .iter()
                    .filter(|node| node.inputs.is_empty())
                    .map(|node| &node.op);
                assert!(
                    matches!(sources.next(), Some(Operator::Values(v)) if v.rows.len() == 1)
                        && sources.next().is_none(),
                    "{name}: expected one inline file from the CRC"
                );
            }
            let bytes = Operation::QueryPlan(plan).to_proto_bytes();
            assert!(!bytes.is_empty());
        }
        let peak = ALLOC
            .peak_usage()
            .checked_sub(baseline)
            .unwrap_or_else(|| panic!("{name}: planning peak below baseline"));

        // THEN: retained snapshot bytes and incremental planning peak stay within budget.
        println!("{name}: {retained} retained bytes, {peak} peak planning bytes");
        check_budget(name, "retained snapshot", retained, retained_base);
        check_budget(name, "peak planning", peak, peak_base);
    }
    Ok(())
}

fn schema(columns: usize) -> StructType {
    if columns == 1 {
        return schema! { nullable "id": LONG };
    }
    assert_eq!(columns, 700);
    let nested = DataType::try_struct_type(
        (0..5).map(|i| StructField::nullable(format!("child_{i}"), DataType::STRING)),
    )
    .unwrap();
    let groups = [
        ("flat_long", 500, DataType::LONG),
        ("nested_struct", 100, nested),
        (
            "array_col",
            50,
            ArrayType::new(DataType::INTEGER, true /* contains_null */).into(),
        ),
        (
            "map_col",
            50,
            MapType::new(
                DataType::STRING,
                DataType::DOUBLE,
                true, /* value_contains_null */
            )
            .into(),
        ),
    ];
    StructType::try_new(groups.into_iter().flat_map(|(prefix, count, ty)| {
        (0..count).map(move |i| StructField::nullable(format!("{prefix}_{i}"), ty.clone()))
    }))
    .unwrap()
}

fn write_log(
    engine: &SyncEngine,
    root: &Url,
    columns: usize,
    layout: Layout,
    crc: Crc,
) -> Result<(), Box<dyn std::error::Error>> {
    const TIMESTAMP: i64 = 1_712_091_435_473;
    let (protocol, configuration) = if layout == V2 {
        (
            json!({
                "minReaderVersion": 3, "minWriterVersion": 7,
                "readerFeatures": ["v2Checkpoint"], "writerFeatures": ["v2Checkpoint"]
            }),
            json!({"delta.checkpointPolicy": "v2"}),
        )
    } else {
        (
            json!({"minReaderVersion": 1, "minWriterVersion": 2}),
            json!({}),
        )
    };
    let metadata = json!({
        "id": "00000000-0000-0000-0000-000000000001",
        "format": {"provider": "parquet", "options": {}},
        "schemaString": serde_json::to_string(&schema(columns))?,
        "partitionColumns": [], "createdTime": TIMESTAMP,
        "configuration": configuration
    });
    let add = |version: u64, i: usize| {
        json!({
            "path": format!("part-{version:020}-{i:05}.parquet"), "partitionValues": {},
            "size": 1024, "modificationTime": TIMESTAMP, "dataChange": true
        })
    };
    let storage = engine.storage_handler();
    let commit = |version, count| -> Result<(), Box<dyn std::error::Error>> {
        let mut file = Vec::new();
        writeln!(
            file,
            "{}",
            json!({"commitInfo": {"timestamp": TIMESTAMP, "operation": "WRITE"}})
        )?;
        if version == 0 {
            writeln!(file, "{}", json!({"metaData": metadata}))?;
            writeln!(file, "{}", json!({"protocol": protocol}))?;
        }
        for i in 0..count {
            writeln!(file, "{}", json!({"add": add(version, i)}))?;
        }
        let path = root.join(&format!("_delta_log/{version:020}.json"))?;
        storage.put(&path, file.into(), false /* overwrite */)?;
        Ok(())
    };
    match layout {
        Json { commits, files } => {
            for version in 0..commits {
                commit(version, files)?;
            }
        }
        Classic(tail) => {
            commit(0, 1000 /* files */)?;
            Snapshot::builder_for(root.clone())
                .build(engine)?
                .checkpoint(engine, Some(&CheckpointSpec::V1))?;
            for version in 1..=tail {
                commit(version, 1 /* file */)?;
            }
        }
        V2 => {
            commit(0, 1 /* file */)?;
            let spec = CheckpointSpec::V2(V2CheckpointConfig::WithSidecar {
                file_actions_per_sidecar_hint: None,
            });
            Snapshot::builder_for(root.clone())
                .build(engine)?
                .checkpoint(engine, Some(&spec))?;
            let sidecars = root.join("_delta_log/_sidecars/")?;
            let sidecar = storage
                .list_from(&sidecars, /* end */ None)?
                .next()
                .expect("missing V2 sidecar")?;
            assert!(sidecar.size > 0);
        }
    }
    if crc != Crc::None {
        let mut checksum = json!({
            "tableSizeBytes": 1024, "numFiles": 1, "numMetadata": 1, "numProtocol": 1,
            "metadata": metadata, "protocol": protocol
        });
        if crc == Crc::AllFiles {
            checksum["allFiles"] = json!([add(0, 0)]);
        }
        let path = root.join("_delta_log/00000000000000000000.crc")?;
        storage.put(
            &path,
            checksum.to_string().into(),
            false, /* overwrite */
        )?;
    }
    Ok(())
}

fn check_budget(name: &str, metric: &str, actual: usize, baseline: usize) {
    let limit = baseline + baseline / 10;
    assert!(
        actual > 0 && actual <= limit,
        "{name}: {metric} used {actual} bytes, limit {limit} bytes (baseline {baseline}). \
         Alert the author. A human must investigate and sign off before raising the limit."
    );
}
