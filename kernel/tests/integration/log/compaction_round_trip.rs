use std::num::NonZero;
use std::sync::Arc;

use delta_kernel::actions::Protocol;
use delta_kernel::arrow::util::pretty::pretty_format_batches;
use delta_kernel::commit_range::{CommitRange, DeltaAction};
use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::engine::DelegatingEngine;
#[cfg(feature = "declarative-plans")]
use delta_kernel::engine::sync::plan::SyncPlanExecutor;
use delta_kernel::expressions::{Predicate, PredicateRef, expr};
#[cfg(feature = "declarative-plans")]
use delta_kernel::metrics::{MetricEvent, ReplayBase, ScanPlanOutcome};
use delta_kernel::object_store::local::LocalFileSystem;
use delta_kernel::object_store::path::Path;
use delta_kernel::object_store::{DynObjectStore, ObjectStoreExt};
#[cfg(feature = "declarative-plans")]
use delta_kernel::plans::ir::nodes::Operator;
#[cfg(feature = "declarative-plans")]
use delta_kernel::plans::{Operation, Plan, PlanExecutor};
use delta_kernel::scan::{AfterSequentialScanMetadata, ParallelScanMetadata};
use delta_kernel::schema::{DataType, MetadataColumnSpec, StructField, schema_ref};
use delta_kernel::snapshot::IncrementalReplay;
use delta_kernel::table_changes::TableChanges;
use delta_kernel::table_features::TableFeature;
use delta_kernel::transaction::UpdateTableOperation;
use delta_kernel::{Engine, KernelResult, Snapshot};
use futures::TryStreamExt;
use rstest::rstest;
use serde_json::json;
use test_utils::delta_kernel_default_engine::DefaultEngineBuilder;
use test_utils::delta_kernel_default_engine::executor::tokio::TokioMultiThreadExecutor;
use test_utils::log_compaction::write_compaction_from_commits;
use test_utils::rstest_reuse::apply;
use test_utils::table_builder::{FeatureSet, LogState, TestTableBuilder, all_features_cm_name};
use test_utils::transaction::prelude::*;
#[cfg(feature = "declarative-plans")]
use test_utils::{CapturingReporter, install_thread_local_metrics_reporter};
use test_utils::{
    JsonReadCapture, add_commit, assert_result_error_with_message, commit_modes,
    compacted_log_path_for_versions, into_record_batch, load_test_data, read_scan,
};
use url::Url;

#[cfg(feature = "declarative-plans")]
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn snapshot_replay_and_non_amt_scans_use_compactions(
    #[values(false, true)] use_plan: bool,
    #[values(false, true)] checkpoint: bool,
    #[values(false, true)] crc: bool,
    #[values(IncrementalReplay::Disabled, IncrementalReplay::Unlimited)] replay: IncrementalReplay,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut state = LogState::with_latest_version(4)
        .maybe_with_checkpoint_at(checkpoint.then_some(1))
        .with_compaction_ranges([(2, 3)]);
    if crc {
        state = state.with_crc_at([1]);
    }
    let table = TestTableBuilder::new()
        .with_log_state(state)
        .with_schema(schema_ref! { nullable "id": INTEGER })
        .with_data(1, 2)
        .build()?;
    let (engine, reads) = test_engine_with_plan(table.store().clone(), 1, use_plan);
    let prefix = Snapshot::builder_for(table.table_root())
        .at_version(1)
        .build(engine.as_ref())?;
    for version in [3, 4] {
        reads.clear();
        let fresh = Snapshot::builder_for(table.table_root())
            .at_version(version)
            .with_incremental_crc_replay(replay)
            .build(engine.as_ref())?;
        // P&M replay reads the compaction unless a CRC advanced to v4 answers P&M without it.
        let pm_replayed = !(crc && replay == IncrementalReplay::Unlimited);
        if version == 4 && !use_plan && pm_replayed {
            assert!(
                reads
                    .requested_paths()
                    .iter()
                    .any(|path| path.path().ends_with(".compacted.json")),
                "fresh P&M replay at v4 should read the (2, 3) compaction"
            );
        }
        let updated = Snapshot::builder_from(prefix.clone())
            .at_version(version)
            .with_incremental_crc_replay(replay)
            .build(engine.as_ref())?;
        let rebuilt = Snapshot::builder_for(table.table_root())
            .with_snapshot_hint(fresh.to_snapshot_hint()?)
            .build(engine.as_ref())?;
        assert_eq!(updated.schema(), fresh.schema());
        assert_eq!(rebuilt.version(), version);
        for snapshot in [fresh, updated, rebuilt] {
            reads.clear();
            let scan = snapshot.scan_builder().build()?;
            let mut files = Vec::new();
            for batch in scan.scan_metadata(engine.as_ref())? {
                files = batch?.visit_scan_files(files, |files: &mut Vec<String>, file| {
                    files.push(file.path)
                })?;
            }
            assert_eq!(files.len(), version as usize);
            assert!(
                reads
                    .requested_paths()
                    .iter()
                    .any(|path| path.path().ends_with(".compacted.json"))
            );
            if use_plan {
                let reporter = Arc::new(CapturingReporter::default());
                let guard = install_thread_local_metrics_reporter(reporter.clone());
                let plan = scan
                    .declarative_metadata_scan_plan(engine.as_ref())?
                    .unwrap();
                drop(guard);
                let events: Vec<_> = reporter
                    .events()
                    .into_iter()
                    .filter(|event| matches!(event, MetricEvent::ScanPlanGenerationCompleted(_)))
                    .collect();
                let [MetricEvent::ScanPlanGenerationCompleted(event)] = events.as_slice() else {
                    panic!("expected one scan-plan completion: {events:?}");
                };
                assert_eq!(event.outcome, ScanPlanOutcome::Plan);
                let report = &event.metadata_planning;
                // Kernel-written CRCs omit allFiles, so they cannot replace the replay base.
                assert_eq!(
                    report.replay_base,
                    Some(if checkpoint {
                        ReplayBase::Checkpoint
                    } else {
                        ReplayBase::Empty
                    })
                );
                assert_eq!(report.base_version, checkpoint.then_some(1));
                assert_eq!(
                    report.commit_start_version,
                    Some(if checkpoint { 2 } else { 0 })
                );
                assert_eq!(report.commit_end_version, Some(version));
                assert_eq!(report.compaction_file_count, 1);
                assert_eq!(event.checkpoint.is_some(), checkpoint);
                if let Some(checkpoint) = &event.checkpoint {
                    assert!(checkpoint.duration_ns <= event.duration_ns);
                    assert_eq!(checkpoint.version, 1);
                    let info = checkpoint.info.as_ref().unwrap();
                    assert_eq!(info.last_checkpoint().version(), checkpoint.version);
                }
                assert!(plan_uses_compaction(&plan));
                let batches = SyncPlanExecutor::new(Some(table.store().clone()))
                    .execute_op(Operation::QueryPlan(plan))?
                    .into_data()?;
                let mut rows = 0;
                for batch in batches {
                    rows += batch?.len();
                }
                assert_eq!(rows, files.len());
            }
        }
    }
    Ok(())
}

#[apply(commit_modes)]
#[tokio::test(flavor = "multi_thread")]
async fn partial_compaction_preserves_suppression(
    txn_mode: CommitMode<impl TransactionTestHelper>,
    #[values(false, true)] checkpoint_prefix: bool,
    #[values(None, Some(1))] deletion_timestamp: Option<i64>,
) -> Result<(), Box<dyn std::error::Error>> {
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(1))
        .with_features(
            FeatureSet::new()
                .domain_metadata()
                .with_property("delta.setTransactionRetentionDuration", "interval 1 day"),
        )
        .build()?;
    let txn_mode = txn_mode.for_store(table.store().clone());
    let (engine, reads) = test_engine(table.store().clone(), 1);
    let files = table.store().list(None).try_collect::<Vec<_>>().await?;
    let data_path = &files
        .iter()
        .find(|f| f.location.as_ref().ends_with(".parquet"))
        .unwrap()
        .location;
    let prefix = Snapshot::builder_for(table.table_root())
        .build(engine.as_ref())?
        .update_table(UpdateTableOperation::Write, "test", true)
        .with_domain_metadata("test", "old")
        .with_transaction_id("app", 1)
        .build_in(
            &txn_mode,
            engine.as_ref(),
            Box::new(FileSystemCommitter::new()),
        )?
        .commit_and_load(&txn_mode, engine.as_ref())?;
    if checkpoint_prefix {
        prefix.checkpoint(engine.as_ref(), None)?;
    }
    // The builder cannot express historical or missing deletion/transaction timestamps.
    let mut remove = json!({"path": data_path.as_ref(), "dataChange": true});
    if let Some(timestamp) = deletion_timestamp {
        remove["deletionTimestamp"] = json!(timestamp);
    }
    add_commit(
        table.table_root(),
        table.store().as_ref(),
        3,
        [
            json!({"remove": remove}),
            json!({"domainMetadata": {"domain": "test", "configuration": "", "removed": true}}),
            json!({"txn": {"appId": "app", "version": 2, "lastUpdated": 1}}),
        ]
        .map(|action| action.to_string())
        .join("\n"),
    )
    .await?;
    add_commit(
        table.table_root(),
        table.store().as_ref(),
        4,
        json!({"domainMetadata": {"domain": "keep", "configuration": "value", "removed": false}})
            .to_string(),
    )
    .await?;
    let baseline = Snapshot::builder_for(table.table_root()).build(engine.as_ref())?;
    assert_eq!(
        baseline
            .reader()
            .get_domain_metadata("test", engine.as_ref())?,
        None
    );
    assert_eq!(
        baseline
            .reader()
            .get_app_id_version("app", engine.as_ref())?,
        None
    );
    assert!(read_scan(&baseline.clone().scan_builder().build()?, engine.clone())?.is_empty());

    let path =
        write_compaction_from_commits(table.table_root(), table.store().as_ref(), 3, 4).await?;
    let compacted = Snapshot::builder_for(table.table_root()).build(engine.as_ref())?;
    assert_eq!(
        compacted
            .reader()
            .get_domain_metadata("test", engine.as_ref())?,
        None
    );
    assert_eq!(
        compacted
            .reader()
            .get_app_id_version("app", engine.as_ref())?,
        None
    );
    reads.clear();
    assert!(read_scan(&compacted.scan_builder().build()?, engine.clone())?.is_empty());
    assert!(reads.successful_paths().contains(&path));
    Ok(())
}

#[rstest]
#[case::prefix(vec![(0, 4)], false)]
#[case::interior(vec![(2, 4)], false)]
#[case::adjacent(vec![(0, 2), (3, 4), (5, 6)], false)]
#[case::adjacent_after_checkpoint(vec![(0, 2), (3, 4), (5, 6)], true)]
#[case::overlapping(vec![(0, 3), (0, 4), (2, 5), (5, 6)], false)]
#[case::overlapping_after_checkpoint(vec![(0, 3), (0, 4), (2, 5), (5, 6)], true)]
#[tokio::test(flavor = "multi_thread")]
async fn compaction_reads_match_commits(
    #[case] ranges: Vec<(u64, u64)>,
    #[case] checkpoint: bool,
    #[values(None, Some(2), Some(6))] crc: Option<u64>,
    #[values(false, true)] mapped_partitioned: bool,
    #[values(1, 1024)] batch_size: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut state =
        LogState::with_latest_version(6).maybe_with_checkpoint_at(checkpoint.then_some(2));
    if let Some(v) = crc {
        state = state.with_crc_at([v]);
    }
    let mut builder = TestTableBuilder::new()
        .with_log_state(state)
        .with_schema(schema_ref! { nullable "id": INTEGER, nullable "part": STRING })
        .with_data(1, 3);
    if mapped_partitioned {
        builder = builder
            .with_features(all_features_cm_name())
            .with_partition_columns(["part"]);
    }
    let table = builder.build()?;
    let (engine, reads) = test_engine(table.store().clone(), batch_size);
    let mut baselines = vec![];
    for version in [1, 3, 4, 6] {
        let snapshot = Snapshot::builder_for(table.table_root())
            .at_version(version)
            .build(engine.as_ref())?;
        baselines.push((snapshot.clone(), scan_results(snapshot, engine.clone())?));
    }
    let (_, expected) = baselines.last().unwrap();
    let all_files = expected[0].files.len();
    assert!(!expected[1].files.is_empty());
    assert!(expected[1].files.len() < all_files);
    if mapped_partitioned {
        assert!(!expected[2].files.is_empty());
        assert!(expected[2].files.len() < all_files);
    }
    let mut paths = vec![];
    for &(start, end) in &ranges {
        paths.push(
            write_compaction_from_commits(table.table_root(), table.store().as_ref(), start, end)
                .await?,
        );
    }
    for (baseline, expected) in &baselines {
        let fresh = Snapshot::builder_for(table.table_root())
            .at_version(baseline.version())
            .with_incremental_crc_replay(IncrementalReplay::Unlimited)
            .build(engine.as_ref())?;
        assert_eq!(fresh.schema(), baseline.schema());
        assert_eq!(
            fresh.table_configuration().protocol(),
            baseline.table_configuration().protocol()
        );
        assert_eq!(fresh.table_properties(), baseline.table_properties());
        reads.clear();
        assert_eq!(scan_results(fresh.clone(), engine.clone())?, *expected);
        let eligible = ranges.iter().any(|&(start, end)| {
            end <= baseline.version() && (!checkpoint || baseline.version() < 2 || start > 2)
        });
        let successful_reads = reads.successful_paths();
        let requested_reads = reads.requested_paths();
        assert_eq!(paths.iter().any(|p| successful_reads.contains(p)), eligible,);
        for (path, &(start, end)) in paths.iter().zip(&ranges) {
            if end > baseline.version() || (checkpoint && baseline.version() >= 2 && start <= 2) {
                assert!(
                    !requested_reads.contains(path),
                    "out-of-range compaction was consumed: {path}"
                );
            }
        }
        let updated = Snapshot::builder_from(baselines[0].0.clone())
            .at_version(baseline.version())
            .build(engine.as_ref())?;
        assert_eq!(scan_results(updated, engine.clone())?, *expected);
    }
    Ok(())
}

#[rstest]
#[case::prefix(0)]
#[case::interior(2)]
#[tokio::test(flavor = "multi_thread")]
async fn compaction_crossing_checkpoint_uses_original_commits(
    #[case] start: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(6).with_checkpoint_at([2]))
        .with_schema(schema_ref! { nullable "id": INTEGER })
        .build()?;
    let (engine, reads) = test_engine(table.store().clone(), 1);
    let baseline = Snapshot::builder_for(table.table_root()).build(engine.as_ref())?;
    let expected = scan_results(baseline.clone(), engine.clone())?;
    let old = Snapshot::builder_for(table.table_root())
        .at_version(1)
        .build(engine.as_ref())?;
    let path =
        write_compaction_from_commits(table.table_root(), table.store().as_ref(), start, 4).await?;
    reads.clear();
    let fresh = Snapshot::builder_for(table.table_root()).build(engine.as_ref())?;
    assert_eq!(fresh.version(), baseline.version());
    assert_eq!(scan_results(fresh, engine.clone())?, expected);
    assert!(!reads.requested_paths().contains(&path));
    reads.clear();
    let incremental = Snapshot::builder_from(old).build(engine.as_ref())?;
    assert_eq!(incremental.version(), baseline.version());
    assert_eq!(scan_results(incremental, engine.clone())?, expected);
    assert!(!reads.requested_paths().contains(&path));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn checkpoint_from_compacted_log_preserves_rows() -> Result<(), Box<dyn std::error::Error>> {
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(3).with_compaction_ranges([(1, 3)]))
        .with_schema(schema_ref! { nullable "id": INTEGER })
        .build()?;
    let (engine, reads) = test_engine(table.store().clone(), 1);
    let compacted = Snapshot::builder_for(table.table_root()).build(engine.as_ref())?;
    let expected = scan_results(compacted.clone(), engine.clone())?;
    compacted.checkpoint(engine.as_ref(), None)?;
    assert!(
        reads
            .successful_paths()
            .iter()
            .any(|p| p.path().ends_with(".compacted.json"))
    );
    let reloaded = Snapshot::builder_for(table.table_root()).build(engine.as_ref())?;
    assert_eq!(scan_results(reloaded, engine.clone())?, expected);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn malformed_compaction_fails_snapshot_load() -> Result<(), Box<dyn std::error::Error>> {
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(3))
        .build()?;
    let (engine, reads) = test_engine(table.store().clone(), 1);
    table
        .store()
        .put(
            &compacted_log_path_for_versions(0, 2, "json"),
            String::from("{").into(),
        )
        .await?;
    assert!(
        Snapshot::builder_for(table.table_root())
            .build(engine.as_ref())
            .is_err()
    );
    assert!(
        reads
            .requested_paths()
            .iter()
            .any(|path| path.path().ends_with(".compacted.json"))
    );
    Ok(())
}

#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn snapshot_requires_original_commit_versions(
    #[values(false, true)] existing_compaction: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(3))
        .build()?;
    let (engine, _) = test_engine(table.store().clone(), 1);
    if existing_compaction {
        write_compaction_from_commits(table.table_root(), table.store().as_ref(), 1, 3).await?;
    }
    table
        .store()
        .delete(&Path::from("_delta_log/00000000000000000002.json"))
        .await?;
    assert!(
        Snapshot::builder_for(table.table_root())
            .build(engine.as_ref())
            .is_err()
    );
    Ok(())
}

#[rstest]
#[case::missing(None, false)]
#[case::behind(Some(1), false)]
#[case::missing_newer_checkpoint_rejected(Some(9), true)]
#[tokio::test(flavor = "multi_thread")]
async fn checkpoint_hint_behavior_with_compaction(
    #[case] hint_version: Option<u64>,
    #[case] fails: bool,
    #[values(false, true)] compact: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(5).with_checkpoint_at([1, 3]))
        .with_schema(schema_ref! { nullable "id": INTEGER })
        .build()?;
    let (engine, reads) = test_engine(table.store().clone(), 1);
    let baseline = Snapshot::builder_for(table.table_root()).build(engine.as_ref())?;
    let expected = scan_results(baseline.clone(), engine.clone())?;
    let compaction = if compact {
        Some(write_compaction_from_commits(table.table_root(), table.store().as_ref(), 4, 5).await?)
    } else {
        None
    };
    let hint = Path::from("_delta_log/_last_checkpoint");
    if let Some(version) = hint_version {
        table
            .store()
            .put(
                &hint,
                json!({"version": version, "size": 1}).to_string().into(),
            )
            .await?;
    } else {
        table.store().delete(&hint).await?;
    }
    reads.clear();
    let result = Snapshot::builder_for(table.table_root()).build(engine.as_ref());
    if fails {
        assert_result_error_with_message(
            result,
            "Had a _last_checkpoint hint but didn't find any checkpoints",
        );
    } else {
        let snapshot = result?;
        assert_eq!(snapshot.version(), baseline.version());
        assert_eq!(scan_results(snapshot, engine.clone())?, expected);
        if let Some(path) = compaction {
            assert!(reads.successful_paths().contains(&path));
        }
    }
    Ok(())
}

#[apply(commit_modes)]
#[tokio::test(flavor = "multi_thread")]
async fn compaction_cannot_advance_latest_version(
    txn_mode: CommitMode<impl TransactionTestHelper>,
) -> Result<(), Box<dyn std::error::Error>> {
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(3))
        .with_schema(schema_ref! { nullable "id": INTEGER })
        .build()?;
    let txn_mode = txn_mode.for_store(table.store().clone());
    let (engine, reads) = test_engine(table.store().clone(), 1);
    let baseline = Snapshot::builder_for(table.table_root()).build(engine.as_ref())?;
    let expected = scan_results(baseline.clone(), engine.clone())?;
    let path =
        write_compaction_from_commits(table.table_root(), table.store().as_ref(), 1, 3).await?;
    let source = Path::from_url_path(path.path())?;
    let future = Path::from("_delta_log/00000000000000000001.00000000000000000004.compacted.json");
    let contents = table.store().get(&source).await?.bytes().await?;
    table.store().put(&future, contents.into()).await?;
    table.store().delete(&source).await?;
    reads.clear();
    let snapshot = Snapshot::builder_for(table.table_root()).build(engine.as_ref())?;
    assert_eq!(snapshot.version(), 3);
    assert_eq!(scan_results(snapshot.clone(), engine.clone())?, expected);
    assert!(
        !reads
            .requested_paths()
            .iter()
            .any(|p| p.path().ends_with(".compacted.json"))
    );
    let committed = txn_mode
        .begin_transaction(snapshot, engine.as_ref())?
        .commit_in(&txn_mode, engine.as_ref())?
        .unwrap_committed();
    assert_eq!(committed.commit_version(), 4);
    assert_eq!(
        committed.post_commit_stats().commits_since_log_compaction,
        4
    );
    let snapshot = if txn_mode.uses_relations() {
        assert!(committed.post_commit_snapshot().is_none());
        Snapshot::builder_for(table.table_root())
            .at_version(committed.commit_version())
            .build(engine.as_ref())?
    } else {
        committed.post_commit_snapshot().unwrap().clone()
    };
    assert_eq!(scan_results(snapshot, engine)?, expected);
    Ok(())
}

#[apply(commit_modes)]
#[tokio::test(flavor = "multi_thread")]
async fn compaction_without_adds_preserves_state(
    txn_mode: CommitMode<impl TransactionTestHelper>,
    #[values("domain", "transaction", "removal", "empty")] action: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(1))
        .with_schema(schema_ref! { nullable "id": INTEGER })
        .with_features(FeatureSet::new().domain_metadata())
        .build()?;
    let txn_mode = txn_mode.for_store(table.store().clone());
    let (engine, reads) = test_engine(table.store().clone(), 1);
    let mut snapshot = Snapshot::builder_for(table.table_root()).build(engine.as_ref())?;
    for version in 1..=3 {
        let mut txn = txn_mode.begin_transaction(snapshot.clone(), engine.as_ref())?;
        match action {
            "transaction" => txn = txn.with_transaction_id("app".into(), version),
            "domain" => txn = txn.with_domain_metadata("app.config".into(), version.to_string()),
            "removal" => {
                for batch in snapshot
                    .scan_builder()
                    .build()?
                    .scan_metadata(engine.as_ref())?
                {
                    txn.remove_files_in(&txn_mode, batch?.scan_files)?;
                }
            }
            "empty" => (),
            _ => panic!("unknown action"),
        }
        snapshot = txn.commit_and_load(&txn_mode, engine.as_ref())?;
    }
    let expected_rows = scan_results(snapshot.clone(), engine.clone())?;
    if action == "removal" {
        assert!(expected_rows[0].files.is_empty());
    }
    let path =
        write_compaction_from_commits(table.table_root(), table.store().as_ref(), 2, 4).await?;
    reads.clear();
    let fresh = Snapshot::builder_for(table.table_root()).build(engine.as_ref())?;
    assert_eq!(fresh.version(), 4);
    if action == "transaction" {
        assert_eq!(
            fresh.reader().get_app_id_version("app", engine.as_ref())?,
            Some(3)
        );
    } else if action == "domain" {
        assert_eq!(
            fresh
                .reader()
                .get_domain_metadata("app.config", engine.as_ref())?
                .as_deref(),
            Some("3")
        );
    }
    assert_eq!(scan_results(fresh, engine.clone())?, expected_rows);
    if action == "empty" {
        assert_eq!(
            table
                .store()
                .head(&Path::from_url_path(path.path())?)
                .await?
                .size,
            0
        );
        assert!(!reads.requested_paths().contains(&path));
    } else {
        assert!(reads.successful_paths().contains(&path));
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn compaction_preserves_nested_variant_data() -> Result<(), Box<dyn std::error::Error>> {
    let directory = load_test_data("./tests/data", "unshredded-variant")?;
    let table_root = Url::from_directory_path(directory.path().join("unshredded-variant"))
        .unwrap()
        .to_string();
    let store: Arc<DynObjectStore> = Arc::new(LocalFileSystem::new());
    let (engine, reads) = test_engine(store.clone(), 1);
    // Version 1 precedes the fixture's checkpoint, so the scan must replay the compaction.
    let baseline = Snapshot::builder_for(&table_root)
        .at_version(1)
        .build(engine.as_ref())?;
    let predicates = vec![
        None,
        Some(Arc::new(Predicate::from_expr(expr!(col("id") >= 50i64)))),
    ];
    let expected =
        scan_results_with_predicates(baseline.clone(), engine.clone(), predicates.clone())?;
    assert!(!expected[0].files.is_empty());
    assert!(!expected[1].files.is_empty());
    assert!(expected[1].files.len() < expected[0].files.len());
    let path = write_compaction_from_commits(&table_root, store.as_ref(), 0, 1).await?;
    reads.clear();
    let fresh = Snapshot::builder_for(&table_root)
        .at_version(1)
        .build(engine.as_ref())?;
    assert_eq!(fresh.schema(), baseline.schema());
    assert_eq!(
        scan_results_with_predicates(fresh, engine.clone(), predicates)?,
        expected
    );
    assert!(reads.successful_paths().contains(&path));
    Ok(())
}

#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn existing_compaction_fixture_matches_original_commits(
    #[values(5, 15)] version: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    let directory = load_test_data("./tests/data", "compacted-log-files-table")?;
    let table_root = Url::from_directory_path(directory.path().join("compacted-log-files-table"))
        .unwrap()
        .to_string();
    let store: Arc<DynObjectStore> = Arc::new(LocalFileSystem::new());
    let (engine, reads) = test_engine(store.clone(), 1);
    let compacted = Snapshot::builder_for(&table_root)
        .at_version(version)
        .build(engine.as_ref())?;
    let actual = scan_results_with_predicates(compacted.clone(), engine.clone(), vec![None])?;
    assert!(!actual[0].files.is_empty());
    let paths = reads.successful_paths();
    assert!(paths.iter().any(|p| p.path().ends_with(".compacted.json")));

    let log_root = Url::parse(&table_root)?.join("_delta_log/")?;
    let prefix = Path::from_url_path(log_root.path())?;
    for file in store.list(Some(&prefix)).try_collect::<Vec<_>>().await? {
        if file.location.as_ref().ends_with(".compacted.json") {
            store.delete(&file.location).await?;
        }
    }
    reads.clear();
    let original = Snapshot::builder_for(&table_root)
        .at_version(version)
        .build(engine.as_ref())?;
    assert_eq!(original.schema(), compacted.schema());
    assert_eq!(
        original.table_configuration().protocol(),
        compacted.table_configuration().protocol()
    );
    assert_eq!(
        scan_results_with_predicates(original, engine.clone(), vec![None])?,
        actual
    );
    assert!(
        !reads
            .requested_paths()
            .iter()
            .any(|p| p.path().ends_with(".compacted.json"))
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn commit_consumers_preserve_history_with_compaction()
-> Result<(), Box<dyn std::error::Error>> {
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(3))
        .with_features(FeatureSet::new().change_data_feed().ict())
        .with_data(1, 2)
        .build()?;
    let (engine, reads) = test_engine(table.store().clone(), 1);
    let baseline = Snapshot::builder_for(table.table_root()).build(engine.as_ref())?;
    let timestamp = baseline.reader().get_timestamp(engine.as_ref())?;
    let path =
        write_compaction_from_commits(table.table_root(), table.store().as_ref(), 1, 3).await?;
    reads.clear();
    let range = CommitRange::builder_for(table.table_root(), 1)
        .with_end_version(3)
        .build(engine.as_ref())?;
    let mut versions = vec![];
    for commit in range.commits(engine.clone(), None, &[DeltaAction::CommitInfo])? {
        let commit = commit?;
        versions.push(commit.version());
        let batches = commit
            .get_actions(engine.as_ref())?
            .collect::<KernelResult<Vec<_>>>()?;
        assert!(
            batches
                .into_iter()
                .map(into_record_batch)
                .collect::<Vec<_>>()
                .iter()
                .any(|b| b.column(0).null_count() < b.num_rows())
        );
    }
    assert_eq!(versions, vec![1, 2, 3]);
    let changes =
        TableChanges::try_new(Url::parse(table.table_root())?, engine.as_ref(), 1, Some(3))?;
    let scan = changes.into_scan_builder().build()?;
    let batches = scan
        .execute(engine.clone())?
        .collect::<delta_kernel::Result<Vec<_>>>()?;
    assert_eq!(batches.iter().map(|b| b.len()).sum::<usize>(), 6);
    assert!(!reads.requested_paths().contains(&path));
    let compacted = Snapshot::builder_for(table.table_root()).build(engine.as_ref())?;
    assert_eq!(
        compacted.reader().get_timestamp(engine.as_ref())?,
        timestamp
    );
    let resolved = delta_kernel::history_manager::latest_version_as_of(
        &compacted,
        engine.as_ref(),
        timestamp,
        delta_kernel::history_manager::HistoryCommitType::Recreatable,
    )?;
    assert_eq!(resolved.version, 3);
    Ok(())
}

#[apply(commit_modes)]
#[tokio::test(flavor = "multi_thread")]
async fn compaction_preserves_schema_changes(
    txn_mode: CommitMode<impl TransactionTestHelper>,
    #[values("none", "name", "id")] column_mapping: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(1))
        .with_features(FeatureSet::new().column_mapping(column_mapping))
        .with_schema(schema_ref! { nullable "id": INTEGER })
        .build()?;
    let txn_mode = txn_mode.for_store(table.store().clone());
    let (engine, reads) = test_engine(table.store().clone(), 1);
    let old = Snapshot::builder_for(table.table_root()).build(engine.as_ref())?;
    let mut latest = old.clone();
    for field in [
        StructField::nullable("sequence", DataType::LONG),
        StructField::nullable("name", DataType::STRING),
    ] {
        latest = latest
            .update_table(UpdateTableOperation::AlterTable, "test", false)
            .add_column(field)
            .build_in(
                &txn_mode,
                engine.as_ref(),
                Box::new(FileSystemCommitter::new()),
            )?
            .commit_and_load(&txn_mode, engine.as_ref())?;
    }
    let expected = scan_results(latest.clone(), engine.clone())?;
    let path =
        write_compaction_from_commits(table.table_root(), table.store().as_ref(), 2, 3).await?;
    reads.clear();
    let fresh = Snapshot::builder_for(table.table_root()).build(engine.as_ref())?;
    let incremental = Snapshot::builder_from(old).build(engine.as_ref())?;
    for snapshot in [fresh, incremental] {
        assert_eq!(snapshot.schema(), latest.schema());
        assert_eq!(scan_results(snapshot, engine.clone())?, expected);
    }
    assert!(reads.successful_paths().contains(&path));
    Ok(())
}

#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn compaction_preserves_protocol_upgrades(
    #[values(false, true)] stale_crc: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut state = LogState::with_latest_version(1);
    if stale_crc {
        state = state.with_crc_at([1]);
    }
    let table = TestTableBuilder::new()
        .with_log_state(state)
        .with_schema(schema_ref! { nullable "id": INTEGER })
        .build()?;
    let (engine, reads) = test_engine(table.store().clone(), 1);
    let old = Snapshot::builder_for(table.table_root()).build(engine.as_ref())?;
    for (version, protocol) in [2, 3].into_iter().zip([
        Protocol::try_new(
            1,
            7,
            None::<Vec<TableFeature>>,
            Some([TableFeature::AppendOnly, TableFeature::Invariants]),
        )?,
        Protocol::try_new(
            3,
            7,
            Some([TableFeature::TimestampWithoutTimezone]),
            Some([
                TableFeature::AppendOnly,
                TableFeature::Invariants,
                TableFeature::TimestampWithoutTimezone,
            ]),
        )?,
    ]) {
        add_commit(
            table.table_root(),
            table.store().as_ref(),
            version,
            json!({ "protocol": protocol }).to_string(),
        )
        .await?;
        let upgraded = Snapshot::builder_for(table.table_root())
            .at_version(version)
            .build(engine.as_ref())?;
        assert_eq!(upgraded.table_configuration().protocol(), &protocol);
    }
    let latest = Snapshot::builder_for(table.table_root())
        .with_incremental_crc_replay(IncrementalReplay::Unlimited)
        .build(engine.as_ref())?;
    let expected = latest.table_configuration().protocol();
    assert_ne!(expected, old.table_configuration().protocol());
    let path =
        write_compaction_from_commits(table.table_root(), table.store().as_ref(), 2, 3).await?;
    reads.clear();
    let fresh = Snapshot::builder_for(table.table_root())
        .with_incremental_crc_replay(IncrementalReplay::Unlimited)
        .build(engine.as_ref())?;
    let incremental = Snapshot::builder_from(old).build(engine.as_ref())?;
    for snapshot in [fresh, incremental] {
        let config = snapshot.table_configuration();
        assert_eq!(config.protocol(), expected);
        assert!(config.is_feature_supported(&TableFeature::TimestampWithoutTimezone));
        assert_eq!(
            scan_results(snapshot, engine.clone())?,
            scan_results(latest.clone(), engine.clone())?
        );
    }
    assert!(reads.successful_paths().contains(&path));
    Ok(())
}

#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn parallel_metadata_uses_compaction_for_non_amt_tables(
    #[values(false, true)] checkpoint: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let table = TestTableBuilder::new()
        .with_log_state(
            LogState::with_latest_version(6)
                .maybe_with_checkpoint_at(checkpoint.then_some(2))
                .with_compaction_ranges([(3, 5)]),
        )
        .with_schema(schema_ref! { nullable "id": INTEGER })
        .build()?;
    let (engine, reads) = test_engine(table.store().clone(), 1);
    let snapshot = Snapshot::builder_for(table.table_root()).build(engine.as_ref())?;
    let scan = snapshot.scan_builder().build()?;
    let mut expected = vec![];
    for batch in scan.scan_metadata(engine.as_ref())? {
        expected =
            batch?.visit_scan_files(expected, |files: &mut Vec<String>, f| files.push(f.path))?;
    }
    let mut actual = vec![];
    reads.clear();
    let mut sequential = scan.parallel_scan_metadata(engine.clone())?;
    for batch in sequential.by_ref() {
        actual =
            batch?.visit_scan_files(actual, |files: &mut Vec<String>, f| files.push(f.path))?;
    }
    if let AfterSequentialScanMetadata::Parallel { state, files } = sequential.finish()? {
        let state = Arc::new(*state);
        for file in files {
            for batch in ParallelScanMetadata::try_new(engine.clone(), state.clone(), vec![file])? {
                actual = batch?
                    .visit_scan_files(actual, |files: &mut Vec<String>, f| files.push(f.path))?;
            }
        }
    }
    expected.sort();
    actual.sort();
    assert_eq!(actual.len(), 6);
    assert_eq!(actual, expected);
    assert!(
        reads
            .successful_paths()
            .iter()
            .any(|p| p.path().ends_with(".compacted.json"))
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn compaction_preserves_unsupported_reader_feature_error()
-> Result<(), Box<dyn std::error::Error>> {
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(1))
        .with_schema(schema_ref! { nullable "id": INTEGER })
        .build()?;
    let (engine, reads) = test_engine(table.store().clone(), 1);
    add_commit(
        table.table_root(),
        table.store().as_ref(),
        2,
        json!({"protocol": {"minReaderVersion": 3, "minWriterVersion": 7,
            "readerFeatures": ["unknownReaderFeature"],
            "writerFeatures": ["unknownReaderFeature"]}})
        .to_string(),
    )
    .await?;
    for version in 3..=4 {
        add_commit(
            table.table_root(),
            table.store().as_ref(),
            version,
            json!({"commitInfo": {"timestamp": 1}}).to_string(),
        )
        .await?;
    }
    let expected = Snapshot::builder_for(table.table_root())
        .build(engine.as_ref())
        .unwrap_err()
        .to_string();
    assert!(expected.contains("unknownReaderFeature"), "{expected}");
    let path =
        write_compaction_from_commits(table.table_root(), table.store().as_ref(), 2, 3).await?;
    reads.clear();
    let actual = Snapshot::builder_for(table.table_root())
        .build(engine.as_ref())
        .unwrap_err()
        .to_string();
    assert_eq!(actual, expected);
    assert!(reads.requested_paths().contains(&path));
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
struct ScanResult {
    files: Vec<String>,
    rows: Vec<String>,
}

fn scan_results(
    snapshot: Arc<Snapshot>,
    engine: Arc<dyn Engine>,
) -> Result<Vec<ScanResult>, Box<dyn std::error::Error>> {
    let mut predicates = vec![
        None,
        Some(Arc::new(Predicate::from_expr(expr!(col("id") >= 3000)))),
    ];
    if snapshot
        .schema()
        .fields()
        .any(|field| field.name() == "part")
    {
        predicates.push(Some(Arc::new(Predicate::from_expr(expr!(
            col("part") == "part_1000"
        )))));
    }
    scan_results_with_predicates(snapshot, engine, predicates)
}

fn scan_results_with_predicates(
    snapshot: Arc<Snapshot>,
    engine: Arc<dyn Engine>,
    predicates: Vec<Option<PredicateRef>>,
) -> Result<Vec<ScanResult>, Box<dyn std::error::Error>> {
    let mut schema = snapshot.schema().as_ref().clone();
    if snapshot.table_properties().enable_row_tracking == Some(true) {
        schema = schema
            .add_metadata_column("row_id", MetadataColumnSpec::RowId)?
            .add_metadata_column("row_commit_version", MetadataColumnSpec::RowCommitVersion)?;
    }
    let mut results = vec![];
    for predicate in predicates {
        let mut builder = snapshot
            .clone()
            .scan_builder()
            .with_schema(Arc::new(schema.clone()));
        if let Some(p) = predicate {
            builder = builder.with_predicate(p);
        }
        let scan = builder.build()?;
        let mut files = vec![];
        for batch in scan.scan_metadata(engine.as_ref())? {
            files =
                batch?.visit_scan_files(files, |paths: &mut Vec<String>, f| paths.push(f.path))?;
        }
        files.sort();
        let batches = read_scan(&scan, engine.clone())?;
        let mut rows = pretty_format_batches(&batches)?
            .to_string()
            .lines()
            .map(str::to_owned)
            .collect::<Vec<_>>();
        rows.sort();
        results.push(ScanResult { files, rows });
    }
    Ok(results)
}

fn test_engine(
    store: Arc<DynObjectStore>,
    batch_size: usize,
) -> (Arc<DelegatingEngine>, JsonReadCapture) {
    test_engine_with_plan(store, batch_size, false)
}

fn test_engine_with_plan(
    store: Arc<DynObjectStore>,
    batch_size: usize,
    #[cfg_attr(not(feature = "declarative-plans"), allow(unused_variables))] use_plan: bool,
) -> (Arc<DelegatingEngine>, JsonReadCapture) {
    #[cfg(feature = "declarative-plans")]
    let executor = use_plan.then(|| Arc::new(SyncPlanExecutor::new(Some(store.clone()))));
    let inner = Arc::new(
        DefaultEngineBuilder::new(store)
            .with_batch_size(NonZero::new(batch_size).unwrap())
            .with_task_executor(Arc::new(TokioMultiThreadExecutor::new(
                tokio::runtime::Handle::current(),
            )))
            .build(),
    );
    let engine = DelegatingEngine::new(inner).without_plan_executor();
    #[cfg(feature = "declarative-plans")]
    let engine = if let Some(executor) = executor {
        engine.with_plan_executor(executor)
    } else {
        engine
    };
    (Arc::new(engine), JsonReadCapture::new())
}

#[cfg(feature = "declarative-plans")]
fn plan_uses_compaction(plan: &Plan) -> bool {
    plan.nodes.iter().any(|node| match &node.op {
        Operator::ScanJson(scan) => scan
            .files
            .iter()
            .any(|file| file.meta.location.path().ends_with(".compacted.json")),
        _ => false,
    })
}
