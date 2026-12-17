//! Integration tests for [`Snapshot`] build semantics.

use std::collections::HashMap;
use std::sync::Arc;

use delta_kernel::arrow::array::{ArrayRef, Int32Array};
use delta_kernel::arrow::util::pretty::pretty_format_batches;
use delta_kernel::commit_range::{CommitRange, DeltaAction};
use delta_kernel::committer::{Committer, FileSystemCommitter};
#[cfg(feature = "declarative-cdf-in-dev")]
use delta_kernel::engine::DelegatingEngine;
#[cfg(feature = "declarative-cdf-in-dev")]
use delta_kernel::engine::sync::plan::SyncPlanExecutor;
use delta_kernel::object_store::ObjectStoreExt;
use delta_kernel::object_store::path::Path;
use delta_kernel::schema::{DataType, schema, schema_ref};
use delta_kernel::snapshot::{
    CheckpointWriteResult, ChecksumWriteResult, CrcProvenance, IncrementalReplay, SnapshotBuilder,
    SnapshotCrcProvenance,
};
use delta_kernel::table_changes::TableChanges;
use delta_kernel::table_properties::ParseIntervalError;
use delta_kernel::transaction::create_table::create_table;
use delta_kernel::{
    Engine, Error, KernelError, KernelResult, Result as DeltaResult, Snapshot, Version,
};
use rstest::rstest;
use serde_json::{json, to_string};
use test_utils::delta_kernel_default_engine::DefaultEngine;
use test_utils::delta_kernel_default_engine::executor::TaskExecutor;
use test_utils::table_builder::{LogState, TestTableBuilder};
use test_utils::{
    TestCatalogCommitter, add_commit, assert_result_error_with_message, engine_store_setup,
    insert_data_with, read_scan, test_table_setup_mt,
};

/// The newest version of the table built by [`setup_multi_version_table`].
const LATEST_VERSION: Version = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TableKind {
    FileSystem,
    CatalogManaged,
}

impl TableKind {
    fn committer(self) -> Box<dyn Committer> {
        match self {
            TableKind::FileSystem => Box::new(FileSystemCommitter::new()),
            TableKind::CatalogManaged => Box::new(TestCatalogCommitter),
        }
    }
}

fn maybe_attach_max_catalog_version<Mode>(
    builder: SnapshotBuilder<Mode>,
    max_catalog_version: Version,
    kind: TableKind,
) -> SnapshotBuilder<Mode> {
    match kind {
        TableKind::FileSystem => builder,
        TableKind::CatalogManaged => builder.with_max_catalog_version(max_catalog_version),
    }
}

async fn append_row<E: TaskExecutor>(
    snapshot: Arc<Snapshot>,
    engine: &Arc<DefaultEngine<E>>,
    kind: TableKind,
    value: i32,
) -> delta_kernel::Result<Arc<Snapshot>> {
    let column: ArrayRef = Arc::new(Int32Array::from(vec![value]));
    Ok(insert_data_with(
        snapshot,
        engine,
        vec![column],
        kind.committer(),
        "WRITE",
        true,  /* data_change */
        false, /* is_blind_append */
    )
    .await?
    .unwrap_post_commit_snapshot())
}

/// Builds a table of the given kind at versions 0..=3 (create-table + three appends) and persists
/// a version-0 CRC so a later build with [`IncrementalReplay::Unlimited`] can resolve an in-memory
/// CRC and exercise `write_checksum`. The latest version is 3.
async fn setup_multi_version_table<E: TaskExecutor>(
    engine: &Arc<DefaultEngine<E>>,
    table_path: &str,
    kind: TableKind,
) -> delta_kernel::Result<()> {
    let schema = schema_ref! { nullable "id": INTEGER };
    let builder = create_table(table_path, schema, "test_engine", true);
    let builder = match kind {
        TableKind::FileSystem => builder,
        TableKind::CatalogManaged => builder.with_table_properties([
            ("delta.feature.catalogManaged", "supported"),
            ("io.unitycatalog.tableId", "snapshot-build-test"),
        ]),
    };
    let create_snapshot = builder
        .build(engine.as_ref())?
        .commit(engine.as_ref(), kind.committer().as_ref())?
        .unwrap_post_commit_snapshot();

    // The create-table snapshot is built as latest (version 0 is necessarily the latest).
    assert!(create_snapshot.is_built_as_latest());
    create_snapshot.write_checksum(engine.as_ref())?;

    let mut snap = maybe_attach_max_catalog_version(Snapshot::builder_for(table_path), 0, kind)
        .build(engine.as_ref())?;
    for value in 1..=LATEST_VERSION as i32 {
        snap = append_row(snap, engine, kind, value).await?;
    }
    Ok(())
}

#[rstest]
#[case::formerly_rejected(42, false)]
#[case::supported(331, false)]
#[case::exceeded(332, true)]
#[tokio::test]
async fn snapshot_schema_nesting_boundary(
    #[case] depth: usize,
    #[case] exceeds_limit: bool,
) -> KernelResult<()> {
    let deeply_nested_schema = (0..depth).fold(
        schema! { nullable "leaf": INTEGER },
        |nested, depth| schema! { nullable (format!("level_{depth}")): (nested) },
    );
    let (store, engine, table_url) = engine_store_setup("deeply_nested_schema", None);
    let commit = [
        json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}),
        json!({
            "metaData": {
                "id": "deeply-nested-schema",
                "format": {"provider": "parquet", "options": {}},
                "schemaString": serde_json::to_string(&deeply_nested_schema)?,
                "partitionColumns": [],
                "configuration": {},
                "createdTime": 0
            }
        }),
    ]
    .map(|action| action.to_string())
    .join("\n");
    add_commit(table_url.as_str(), store.as_ref(), 0, commit).await?;

    let result = Snapshot::builder_for(table_url).build(&engine);
    if !exceeds_limit {
        assert_eq!(result.unwrap().schema().as_ref(), &deeply_nested_schema);
        return Ok(());
    }
    assert_result_error_with_message(
        result.as_ref(),
        concat!(
            "Schema error: Table schema is too deeply nested: decoding ",
            "metaData.schemaString reached the JSON recursion limit of 1000"
        ),
    );
    let delta_kernel::Error::Kernel(error) = result.unwrap_err() else {
        panic!("expected a kernel error");
    };
    let error = match error {
        KernelError::Backtraced { source, .. } => *source,
        error => error,
    };
    assert!(matches!(error, KernelError::Schema(_)));
    Ok(())
}

/// Persisted schemas use the field omission defaults while still requiring column-mapping
/// annotations.
#[rstest]
#[case::no_mapping(None, None)]
#[case::name_mapping(Some("name"), Some("delta.columnMapping.physicalName"))]
#[case::id_mapping(Some("id"), Some("delta.columnMapping.physicalName"))]
#[tokio::test]
async fn snapshot_schema_without_field_metadata(
    #[case] mapping_mode: Option<&str>,
    #[case] expected_error: Option<&str>,
    #[values(None, Some(false), Some(true))] nullable: Option<bool>,
) -> delta_kernel::Result<()> {
    let (store, engine, table_url) = engine_store_setup("schema_without_field_metadata", None);
    let mut field = json!({"name": "value", "type": "long"});
    if let Some(nullable) = nullable {
        field["nullable"] = nullable.into();
    }
    let schema = json!({"type": "struct", "fields": [field]});
    let configuration: HashMap<_, _> = mapping_mode
        .map(|mode| ("delta.columnMapping.mode", mode))
        .into_iter()
        .collect();
    let commit = [
        json!({"protocol": {"minReaderVersion": 2, "minWriterVersion": 5}}),
        json!({"metaData": {
            "id": "schema-without-field-metadata",
            "format": {"provider": "parquet", "options": {}},
            "schemaString": schema.to_string(),
            "partitionColumns": [],
            "configuration": configuration,
            "createdTime": 0
        }}),
    ]
    .map(|action| action.to_string())
    .join("\n");
    add_commit(table_url.as_str(), store.as_ref(), 0, commit).await?;

    let result = Snapshot::builder_for(table_url).build(&engine);
    if let Some(expected_error) = expected_error {
        assert_result_error_with_message(result, expected_error);
    } else {
        let snapshot = result?;
        assert_eq!(snapshot.version(), 0);
        let schema = snapshot.schema();
        let field = schema.field("value").unwrap();
        assert_eq!(field.data_type(), &DataType::LONG);
        assert_eq!(field.is_nullable(), nullable.unwrap_or(true));
        assert!(field.metadata().is_empty());
    }
    Ok(())
}

#[rstest]
#[case::supported(SnapshotLoadProtocolCase {
    min_reader_version: 3,
    reader_features: &["deletionVectors"],
    writer_features: &["deletionVectors"],
    expected_error: None,
})]
#[case::unknown_reader(SnapshotLoadProtocolCase {
    min_reader_version: 3,
    reader_features: &["futureFeature"],
    writer_features: &["futureFeature"],
    expected_error: Some("Feature 'futureFeature' is not supported"),
})]
#[case::mixed_reader(SnapshotLoadProtocolCase {
    min_reader_version: 3,
    reader_features: &["deletionVectors", "futureFeature"],
    writer_features: &["deletionVectors", "futureFeature"],
    expected_error: Some("Feature 'futureFeature' is not supported"),
})]
#[case::unknown_writer_only(SnapshotLoadProtocolCase {
    min_reader_version: 3,
    reader_features: &["deletionVectors"],
    writer_features: &["deletionVectors", "futureFeature"],
    expected_error: None,
})]
#[case::unsupported_writer_only(SnapshotLoadProtocolCase {
    min_reader_version: 3,
    reader_features: &["deletionVectors"],
    writer_features: &["deletionVectors", "identityColumns"],
    expected_error: None,
})]
#[case::iceberg_native_v4_writer_only(SnapshotLoadProtocolCase {
    min_reader_version: 3,
    reader_features: &["deletionVectors"],
    writer_features: &["deletionVectors", "icebergNativeV4"],
    expected_error: None,
})]
#[case::iceberg_native_v4_dev_writer_only(SnapshotLoadProtocolCase {
    min_reader_version: 3,
    reader_features: &["deletionVectors"],
    writer_features: &["deletionVectors", "icebergNativeV4-dev"],
    expected_error: None,
})]
#[case::future_reader_version(SnapshotLoadProtocolCase {
    min_reader_version: 4,
    reader_features: &[],
    writer_features: &[],
    expected_error: Some("Unsupported minimum reader version 4"),
})]
// Adaptive metadata tables load, so a bare declaration fails the feature's requirements instead.
#[case::adaptive_metadata(SnapshotLoadProtocolCase {
    min_reader_version: 3,
    reader_features: &["adaptiveMetadata"],
    writer_features: &["adaptiveMetadata"],
    expected_error: Some("Feature 'adaptiveMetadata' requires 'columnMapping' to be enabled"),
})]
#[tokio::test]
async fn snapshot_load_validates_reader_protocol(
    #[case] case: SnapshotLoadProtocolCase,
    #[values(false, true)] incremental: bool,
    #[values(false, true)] time_travel: bool,
) -> delta_kernel::Result<()> {
    let (store, engine, table_url) = engine_store_setup("snapshot_feature_validation", None);
    create_table(
        table_url.as_str(),
        schema_ref! { nullable "id": INTEGER },
        "test_engine",
        true,
    )
    .build(&engine)?
    .commit(&engine, &FileSystemCommitter)?
    .unwrap_committed();
    let base = Snapshot::builder_for(table_url.as_str()).build(&engine)?;
    assert_eq!(base.version(), 0);

    // Unsupported protocols cannot be introduced through Kernel's write APIs.
    let mut commit = json!({
        "protocol": {
            "minReaderVersion": case.min_reader_version,
            "minWriterVersion": 7,
            "writerFeatures": case.writer_features,
        }
    });
    if case.min_reader_version == 3 {
        commit["protocol"]["readerFeatures"] = json!(case.reader_features);
    }
    add_commit(table_url.as_str(), store.as_ref(), 1, commit.to_string()).await?;

    let result = match (incremental, time_travel) {
        (false, false) => Snapshot::builder_for(table_url.as_str()).build(&engine),
        (false, true) => Snapshot::builder_for(table_url.as_str())
            .at_version(1)
            .build(&engine),
        (true, false) => Snapshot::builder_from(base).build(&engine),
        (true, true) => Snapshot::builder_from(base).at_version(1).build(&engine),
    };
    if let Some(expected_error) = case.expected_error {
        assert_result_error_with_message(result, expected_error);
    } else {
        assert_eq!(result?.version(), 1);
    }

    let original = Snapshot::builder_for(table_url.as_str())
        .at_version(0)
        .build(&engine)?;
    assert_eq!(original.version(), 0);
    Ok(())
}

/// Builds a snapshot at v1 that advanced the complete CRC written at v0 across a protocol-only
/// commit listing `writer_features`. `create_table` cannot enable writer-only load-only
/// features, so the raw v1 commit adds them.
async fn snapshot_with_advanced_crc(
    writer_features: &[&str],
) -> delta_kernel::Result<(Arc<dyn Engine>, Arc<Snapshot>)> {
    let (store, engine, table_url) = engine_store_setup("advanced_crc_snapshot", None);
    let created = create_table(
        table_url.as_str(),
        schema_ref! { nullable "id": INTEGER },
        "test_engine",
        true,
    )
    .build(&engine)?
    .commit(&engine, &FileSystemCommitter)?
    .unwrap_post_commit_snapshot();
    created.write_checksum(&engine)?;
    let commit = json!({
        "protocol": {
            "minReaderVersion": 3,
            "minWriterVersion": 7,
            "readerFeatures": ["deletionVectors"],
            "writerFeatures": writer_features,
        }
    });
    add_commit(table_url.as_str(), store.as_ref(), 1, commit.to_string()).await?;
    let snapshot = Snapshot::builder_for(table_url.as_str())
        .with_incremental_crc_replay(IncrementalReplay::Unlimited)
        .build(&engine)?;
    Ok((Arc::new(engine), snapshot))
}

#[tokio::test]
async fn advanced_crc_without_load_only_feature_keeps_file_stats() -> delta_kernel::Result<()> {
    let (_engine, snapshot) = snapshot_with_advanced_crc(&["deletionVectors"]).await?;

    assert!(snapshot.get_file_stats_if_present().is_some());
    assert!(snapshot.to_snapshot_hint()?.crc().is_some());
    Ok(())
}

#[rstest]
#[case::iceberg_native_v4("icebergNativeV4")]
#[case::iceberg_native_v4_dev("icebergNativeV4-dev")]
#[tokio::test]
async fn load_only_snapshot_rejects_metadata_reads_and_log_maintenance(
    #[case] feature: &str,
) -> delta_kernel::Result<()> {
    // GIVEN: a table whose v0 CRC advances across a v1 commit that adds the load-only feature.
    // WHEN: the snapshot is built with incremental CRC replay.
    let (engine, snapshot) = snapshot_with_advanced_crc(&["deletionVectors", feature]).await?;

    // THEN: file stats and hints drop that CRC, and the getters and log maintenance reject the
    // table. A writer-only load-only feature still allows scans. `checkpoint` and
    // `write_checksum` go through the write checks, so they report "for writes".
    assert_eq!(snapshot.crc_provenance(), SnapshotCrcProvenance::Absent);
    assert!(snapshot.get_file_stats_if_present().is_none());
    assert!(snapshot.to_snapshot_hint()?.crc().is_none());
    let rows = snapshot
        .clone()
        .scan_builder()
        .build()?
        .execute(engine.clone())?
        .count();
    assert_eq!(rows, 0);
    let unsupported = format!("Feature '{feature}' is not supported");
    let reader = snapshot.reader();
    assert_result_error_with_message(
        reader.get_domain_metadata("app.domain", engine.as_ref()),
        &unsupported,
    );
    assert_result_error_with_message(
        reader.get_app_id_version("app", engine.as_ref()),
        &unsupported,
    );
    assert_result_error_with_message(reader.get_timestamp(engine.as_ref()), &unsupported);
    assert_result_error_with_message(
        snapshot.publish(engine.as_ref(), &FileSystemCommitter::new()),
        &unsupported,
    );
    assert_result_error_with_message(snapshot.clone().log_compaction_writer(0, 1), &unsupported);
    assert_result_error_with_message(
        snapshot.checkpoint(engine.as_ref(), None),
        &format!("{unsupported} for writes"),
    );
    assert_result_error_with_message(
        snapshot.write_checksum(engine.as_ref()),
        &format!("{unsupported} for writes"),
    );
    Ok(())
}

#[rstest]
#[case(None, None, false)]
#[case(None, Some(false), false)]
#[case(None, Some(true), false)]
#[case(Some(false), None, false)]
#[case(Some(false), Some(false), false)]
#[case(Some(false), Some(true), false)]
#[case(Some(true), None, false)]
#[case(Some(true), Some(false), false)]
#[case(Some(true), Some(true), true)]
#[tokio::test]
async fn row_tracking_configuration_rejects_only_enabled_and_suspended(
    #[case] enabled: Option<bool>,
    #[case] suspended: Option<bool>,
    #[case] expect_error: bool,
    #[values(false, true)] incremental: bool,
) -> delta_kernel::Result<()> {
    let configuration: HashMap<_, _> = [
        ("delta.enableRowTracking", enabled),
        ("delta.rowTrackingSuspended", suspended),
    ]
    .into_iter()
    .filter_map(|(key, value)| value.map(|value| (key, value.to_string())))
    .collect();

    // === Create version 0 with row-tracking support ===
    let schema = schema_ref! { nullable "value": INTEGER };
    let (store, engine, table_url) = engine_store_setup("row_tracking_configuration", None);
    create_table(&table_url, schema, "test_engine", true)
        .with_table_properties([("delta.feature.rowTracking", "supported")])
        .build(&engine)?
        .commit(&engine, &FileSystemCommitter)?
        .unwrap_committed();

    let base = Snapshot::builder_for(&table_url).build(&engine)?;

    // === Commit the case's enabled and suspended properties at version 1 ===
    let mut metadata = json!({"metaData": base.table_configuration().metadata()});
    metadata["metaData"]["configuration"] = json!(configuration);
    add_commit(table_url.as_str(), store.as_ref(), 1, metadata.to_string()).await?;

    // === Version 1 loads successfully unless row tracking is both enabled and suspended ===
    let result = if incremental {
        Snapshot::builder_from(base).build(&engine)
    } else {
        Snapshot::builder_for(table_url).build(&engine)
    };
    if expect_error {
        assert_result_error_with_message(
            result,
            "Row tracking cannot be enabled and suspended at the same time",
        );
    } else {
        assert_eq!(result.unwrap().version(), 1);
    }
    Ok(())
}

/// The version-preserving derivations `checkpoint`, `write_checksum`, and `publish` inherit the
/// source snapshot's `built_as_latest`, while a post-commit advance is always latest.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn built_as_latest_is_inherited_by_derived_snapshots(
    #[values(true, false)] base_snap_time_travel_to_latest: bool,
    #[values(TableKind::FileSystem, TableKind::CatalogManaged)] kind: TableKind,
    #[values(IncrementalReplay::Disabled, IncrementalReplay::Unlimited)] replay: IncrementalReplay,
) -> delta_kernel::Result<()> {
    let (_temp_dir, table_path, engine) = test_table_setup_mt()?;
    setup_multi_version_table(&engine, &table_path, kind).await?;

    let mut builder =
        maybe_attach_max_catalog_version(Snapshot::builder_for(&table_path), LATEST_VERSION, kind)
            .with_incremental_crc_replay(replay);
    if base_snap_time_travel_to_latest {
        builder = builder.at_version(LATEST_VERSION);
    }
    let base = builder.build(engine.as_ref())?;
    assert_eq!(base.version(), LATEST_VERSION);
    // A build with no time-travel version is latest; time-travel to the catalog's latest ratified
    // version is also considered built as latest.
    let base_is_latest = !base_snap_time_travel_to_latest || kind == TableKind::CatalogManaged;
    assert_eq!(base.is_built_as_latest(), base_is_latest);
    let expected_provenance = if replay == IncrementalReplay::Unlimited {
        SnapshotCrcProvenance::Current(CrcProvenance::File {
            crc_version: LATEST_VERSION,
            on_disk_version: 0,
        })
    } else {
        SnapshotCrcProvenance::Stale(CrcProvenance::File {
            crc_version: 0,
            on_disk_version: 0,
        })
    };
    assert_eq!(base.crc_provenance(), expected_provenance);

    // checkpoint and write_checksum inherit the base's flag.
    let (ckpt_result, after_checkpoint) = base.checkpoint(engine.as_ref(), None)?;
    assert_eq!(ckpt_result, CheckpointWriteResult::Written);
    assert_eq!(after_checkpoint.is_built_as_latest(), base_is_latest);
    // A new checkpoint discards a CRC older than its version, including its disk observation.
    let expected_checkpoint_provenance = if replay == IncrementalReplay::Unlimited {
        expected_provenance
    } else {
        SnapshotCrcProvenance::Absent
    };
    assert_eq!(
        after_checkpoint.crc_provenance(),
        expected_checkpoint_provenance
    );

    let (crc_result, after_checksum) = after_checkpoint.write_checksum(engine.as_ref())?;
    assert_eq!(crc_result, ChecksumWriteResult::Written);
    assert_eq!(after_checksum.is_built_as_latest(), base_is_latest);
    assert_eq!(
        after_checksum.crc_provenance(),
        SnapshotCrcProvenance::Current(if replay == IncrementalReplay::Unlimited {
            CrcProvenance::File {
                crc_version: LATEST_VERSION,
                on_disk_version: LATEST_VERSION,
            }
        } else {
            CrcProvenance::Checkpoint {
                crc_version: LATEST_VERSION,
                on_disk_version: Some(LATEST_VERSION),
            }
        })
    );

    // publish() (catalog-managed only) also inherits the base's flag.
    if kind == TableKind::CatalogManaged {
        let published = base.publish(engine.as_ref(), &TestCatalogCommitter)?;
        assert_eq!(published.is_built_as_latest(), base_is_latest);
        assert_eq!(published.crc_provenance(), expected_provenance);
    }

    // A post-commit snapshot is latest.
    let post_commit = append_row(base, &engine, kind, 4).await?;
    assert_eq!(post_commit.version(), 4);
    assert!(post_commit.is_built_as_latest());
    assert_eq!(
        post_commit.crc_provenance(),
        if replay == IncrementalReplay::Unlimited {
            SnapshotCrcProvenance::Current(CrcProvenance::File {
                crc_version: 4,
                on_disk_version: 0,
            })
        } else {
            SnapshotCrcProvenance::Stale(CrcProvenance::File {
                crc_version: 0,
                on_disk_version: 0,
            })
        },
    );

    Ok(())
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn built_as_latest_on_fresh_and_incremental_build(
    #[values(None, Some(1), Some(3))] time_travel_version: Option<Version>,
    #[values(TableKind::FileSystem, TableKind::CatalogManaged)] kind: TableKind,
) -> delta_kernel::Result<()> {
    let (_temp_dir, table_path, engine) = test_table_setup_mt()?;
    setup_multi_version_table(&engine, &table_path, kind).await?;

    let pins_catalog_latest =
        kind == TableKind::CatalogManaged && time_travel_version == Some(LATEST_VERSION);

    let mut builder =
        maybe_attach_max_catalog_version(Snapshot::builder_for(&table_path), LATEST_VERSION, kind);
    if let Some(v) = time_travel_version {
        builder = builder.at_version(v);
    }
    let base = builder.build(engine.as_ref())?;
    assert_eq!(
        base.version(),
        time_travel_version.unwrap_or(LATEST_VERSION)
    );
    // Time travel to the catalog's latest version is also considered built as latest.
    let base_is_latest = time_travel_version.is_none() || pins_catalog_latest;
    assert_eq!(base.is_built_as_latest(), base_is_latest);

    // Incremental build without an explicit version is latest.
    let refreshed = maybe_attach_max_catalog_version(
        Snapshot::builder_from(base.clone()),
        LATEST_VERSION,
        kind,
    )
    .build(engine.as_ref())?;
    assert_eq!(refreshed.version(), LATEST_VERSION);
    assert!(refreshed.is_built_as_latest());

    // Incremental build time-travelling to LATEST_VERSION. `pinned` is built as latest iff either:
    // - the base was already built as latest(and we are traveling to the same version), or
    // - the time-travel version is the catalog's latest ratified version.
    let pinned =
        maybe_attach_max_catalog_version(Snapshot::builder_from(base), LATEST_VERSION, kind)
            .at_version(LATEST_VERSION)
            .build(engine.as_ref())?;
    assert_eq!(pinned.version(), LATEST_VERSION);
    assert_eq!(
        pinned.is_built_as_latest(),
        base_is_latest || kind == TableKind::CatalogManaged
    );

    Ok(())
}

struct SnapshotLoadProtocolCase {
    min_reader_version: i32,
    reader_features: &'static [&'static str],
    writer_features: &'static [&'static str],
    expected_error: Option<&'static str>,
}

/// Losing the hinted checkpoint preserves the pinned version and scan rows when replay is complete.
#[rstest]
#[case::older_checkpoint(Some(1))]
#[case::all_commits(None)]
#[tokio::test(flavor = "multi_thread")]
async fn recover_pinned_snapshot_after_hinted_checkpoint_disappears(
    #[case] older_checkpoint: Option<Version>,
) -> Result<(), Box<dyn std::error::Error>> {
    let table = TestTableBuilder::new()
        .with_log_state(
            LogState::with_latest_version(5)
                .with_checkpoint_at([3])
                .maybe_with_checkpoint_at(older_checkpoint),
        )
        .with_schema(schema_ref! { nullable "id": INTEGER })
        .with_data(1, 2)
        .build()?;
    let engine = Arc::new(table.engine());
    let pinned = || Snapshot::builder_for(table.table_root()).at_version(4);
    let before = pinned().build(engine.as_ref())?;
    let expected = pretty_format_batches(&read_scan(
        &before.clone().scan_builder().build()?,
        engine.clone(),
    )?)?
    .to_string();
    let mut expected: Vec<_> = expected.lines().collect();
    sort_lines!(expected);
    table
        .store()
        .delete(&test_utils::delta_path_for_version(3, "checkpoint.parquet"))
        .await?;
    if older_checkpoint.is_some() {
        // Recovery must use the surviving checkpoint when retention has removed commit zero.
        table
            .store()
            .delete(&test_utils::delta_path_for_version(0, "json"))
            .await?;
    }
    let recovered = pinned().build(engine.as_ref())?;
    assert_eq!(recovered.version(), before.version());
    assert_batches_sorted_eq!(
        expected,
        &read_scan(&recovered.scan_builder().build()?, engine)?
    );
    Ok(())
}

/// Without a checkpoint, a fresh build needs every commit and a refresh needs every new commit.
#[rstest]
#[case::missing_origin(0)]
#[case::missing_within_cached_history(2)]
#[case::missing_first_new_commit(5)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_free_snapshot_requires_all_commits_after_its_base(
    #[case] missing: Version,
    #[values(false, true)] pinned: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(6))
        .build()?;
    let engine = table.engine();
    let base = Snapshot::builder_for(table.table_root())
        .at_version(4)
        .build(&engine)?;
    table
        .store()
        .delete(&test_utils::delta_path_for_version(missing, "json"))
        .await?;

    let assert_missing = |error: delta_kernel::Error| {
        let source = match &error {
            delta_kernel::Error::Kernel(kernel) => Some(kernel),
            delta_kernel::Error::Delta(delta) => std::error::Error::source(delta)
                .and_then(|cause| cause.downcast_ref::<KernelError>()),
            _ => None,
        };
        assert!(
            matches!(source.map(KernelError::without_backtrace), Some(KernelError::MissingVersion(v)) if *v == missing),
            "{error:?}"
        );
    };
    let build_fresh = || {
        let builder = Snapshot::builder_for(table.table_root());
        if pinned {
            builder.at_version(6)
        } else {
            builder
        }
        .build(&engine)
    };
    assert_missing(build_fresh().unwrap_err());
    table
        .store()
        .put(
            &Path::from("_delta_log/_last_checkpoint"),
            json!({"version": 4, "size": 1}).to_string().into(),
        )
        .await?;
    assert_missing(build_fresh().unwrap_err());

    let refresh = Snapshot::builder_from(base);
    let updated = if pinned {
        refresh.at_version(6)
    } else {
        refresh
    }
    .build(&engine);
    if missing <= 4 {
        assert_eq!(updated?.version(), 6);
    } else {
        assert_missing(updated.unwrap_err());
    }
    Ok(())
}

#[rstest]
#[case::trailing_garbage(
    "interval 30 days foo", Some(ParseIntervalError::ParseIntError("foo".into()))
)]
#[case::invalid_number(
    "interval two days",
    Some(ParseIntervalError::ParseIntError("two".into()))
)]
#[case::unsupported_unit(
    "interval 1 fortnight",
    Some(ParseIntervalError::UnknownUnit("fortnight".into()))
)]
#[case::empty("", Some(ParseIntervalError::NotAnInterval("".into())))]
#[case::negative(
    "interval -1 day",
    Some(ParseIntervalError::NegativeInterval("interval -1 day".into()))
)]
#[case::calendar_months(
    "interval 1 month", Some(ParseIntervalError::UnsupportedInterval("interval 1 month".into()))
)]
#[case::unicode_separator(
    "interval 1\u{a0}day", Some(ParseIntervalError::ParseIntError("1\u{a0}day".into()))
)]
#[case::day_component_overflow(
    "interval 2147483648 days",
    Some(ParseIntervalError::UnsupportedInterval("interval 2147483648 days".into()))
)]
#[case::fractional_microseconds(
    "interval 0.1 microseconds",
    Some(ParseIntervalError::UnsupportedInterval("interval 0.1 microseconds".into()))
)]
#[case::nanoseconds_with_trailing_garbage(
    "interval 1 day 1 nanosecond foo", Some(ParseIntervalError::ParseIntError("foo".into()))
)]
#[case::valid_control("interval 7 days", None)]
#[case::valid_compound_nanoseconds("interval 1 day 1 nanosecond", None)]
#[case::valid_signed_nanoseconds("1 microsecond -999 nanoseconds", None)]
#[case::valid_fractional_seconds("interval 0.0000011 seconds", None)]
#[case::valid_large_weeks("interval 100000000 weeks", None)]
#[tokio::test]
async fn snapshot_and_history_validate_retention_properties(
    #[values(
        "delta.deletedFileRetentionDuration",
        "delta.logRetentionDuration",
        "delta.setTransactionRetentionDuration"
    )]
    key: &str,
    #[case] value: &str,
    #[case] reason: Option<ParseIntervalError>,
) -> DeltaResult<()> {
    // GIVEN: valid CDF-enabled metadata at v0, followed by a replacement retention value at v1
    let (store, engine, table_url) = engine_store_setup("invalid_retention", None);
    let engine = Arc::new(engine);
    let protocol = json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 4}});
    let schema_string =
        to_string(&schema_ref! { nullable "id": INTEGER }).map_err(KernelError::from)?;
    let mut metadata = json!({
        "metaData": {
            "id": "invalid-retention",
            "format": {"provider": "parquet", "options": {}},
            "schemaString": schema_string,
            "partitionColumns": [],
            "configuration": {"delta.enableChangeDataFeed": "true"},
        }
    });
    metadata["metaData"]["configuration"][key] = json!("interval 30 days");
    add_commit(
        table_url.as_str(),
        store.as_ref(),
        0,
        format!("{protocol}\n{metadata}"),
    )
    .await?;
    metadata["metaData"]["configuration"][key] = json!(value);
    add_commit(table_url.as_str(), store.as_ref(), 1, metadata.to_string()).await?;

    // WHEN: callers open v1 as latest, time travel to it, or refresh a valid cached snapshot
    let base = Snapshot::builder_for(table_url.as_str())
        .at_version(0)
        .build(engine.as_ref())?;
    let latest = Snapshot::builder_for(table_url.as_str()).build(engine.as_ref());
    let explicit = Snapshot::builder_for(table_url.as_str())
        .at_version(1)
        .build(engine.as_ref());
    let refreshed = Snapshot::builder_from(base.clone()).build(engine.as_ref());

    // THEN: every invalid load preserves its typed parser diagnostic. Valid controls open.
    let expected = reason.map(|reason| ParseIntervalError::InvalidProperty {
        key: key.into(),
        value: value.into(),
        source: Box::new(reason),
    });
    for result in [latest, explicit, refreshed] {
        if let Some(expected) = &expected {
            let error = result.expect_err("snapshot accepted an invalid retention interval");
            let Error::Kernel(kernel_error) = &error else {
                panic!("unexpected snapshot error: {error}");
            };
            let KernelError::ParseIntervalError(parse_error) = kernel_error.without_backtrace()
            else {
                panic!("unexpected snapshot error: {error}");
            };
            assert_eq!(parse_error, expected);
        } else {
            assert_eq!(result?.metadata_configuration()[key], value);
        }
    }

    // WHEN: a newer metadata commit repairs the property
    metadata["metaData"]["configuration"][key] = json!("interval 30 days");
    add_commit(table_url.as_str(), store.as_ref(), 2, metadata.to_string()).await?;

    // THEN: latest and refreshed snapshots open the repair while retaining the malformed history
    for result in [
        Snapshot::builder_for(table_url.as_str()).build(engine.as_ref()),
        Snapshot::builder_from(base).build(engine.as_ref()),
    ] {
        let snapshot = result?;
        assert_eq!(snapshot.version(), 2);
        assert_eq!(snapshot.metadata_configuration()[key], "interval 30 days");
    }
    let scan = TableChanges::try_new(table_url.as_str(), engine.as_ref(), 0, Some(2))?
        .into_scan_builder()
        .build()?;
    let range = CommitRange::builder_for(table_url.as_str(), 0)
        .with_end_version(2)
        .build(engine.as_ref())?;

    #[cfg(feature = "declarative-cdf-in-dev")]
    let summary_engine = DelegatingEngine::new(engine.clone())
        .with_plan_executor(Arc::new(SyncPlanExecutor::new(Some(store.clone()))));

    // WHEN: each historical API consumes v0..v2, including the intermediate metadata
    let results = [
        (
            "CDF",
            scan.execute(engine.clone())
                .and_then(|mut batches| batches.try_for_each(|batch| batch.map(|_| ()))),
        ),
        (
            "commit actions",
            range
                .commits(engine.clone(), None, &[DeltaAction::Metadata])
                .and_then(|mut commits| commits.try_for_each(|commit| commit.map(|_| ()))),
        ),
        #[cfg(feature = "declarative-cdf-in-dev")]
        (
            "commit summaries",
            range.commit_summaries(&summary_engine, None).map(|_| ()),
        ),
    ];

    // THEN: malformed v1 fails history processing. Fully valid histories succeed.
    for (operation, result) in results {
        if let Some(expected) = &expected {
            let error = result.expect_err("history accepted a malformed retention property");
            let Error::Kernel(kernel_error) = &error else {
                panic!("unexpected {operation} error: {error}");
            };
            let KernelError::ParseIntervalError(parse_error) = kernel_error.without_backtrace()
            else {
                panic!("unexpected {operation} error: {error}");
            };
            assert_eq!(parse_error, expected, "{operation}");
        } else {
            result?;
        }
    }
    Ok(())
}
