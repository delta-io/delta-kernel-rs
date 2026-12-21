use std::error::Error as _;
use std::iter;
use std::sync::{Arc, LazyLock};

use itertools::Itertools;
use rstest::rstest;
use test_utils::{
    compacted_log_path_for_versions, delta_path_for_version, staged_commit_path_for_version,
};
use url::Url;

use super::*;
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::Snapshot;
use crate::actions::visitors::{AddVisitor, SidecarVisitor};
use crate::actions::{
    ADD_NAME, Add, COMMIT_INFO_NAME, CheckpointMetadata, LOG_METADATA_SCHEMA, MAX_VALUES,
    METADATA_NAME, MIN_VALUES, NUM_RECORDS, REMOVE_NAME, Remove, SIDECAR_FILE_SCHEMA_TAG,
    SIDECAR_NAME, Sidecar, get_all_actions_schema, get_commit_schema,
};
use crate::arrow::array::{StringArray, StructArray};
use crate::engine::arrow_data::{ArrowEngineData, EngineDataArrowExt as _};
use crate::engine::arrow_expression::evaluate_expression::extract_column_ref;
use crate::engine::sync::SyncEngine;
use crate::engine::sync::json::SyncJsonHandler;
use crate::engine::{CountingEngine, DelegatingEngine};
use crate::expressions::{col, column_name};
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::last_checkpoint_hint::{AmtCheckpoint, CheckpointType};
use crate::last_checkpoint_hint::{HintAction, LastCheckpointHint, LastCheckpointV2};
use crate::log_replay::ActionsBatch;
use crate::log_segment::{CheckpointReadOptions, LogSegment};
use crate::log_segment_files::LogSegmentFiles;
use crate::object_store::ObjectStoreExt as _;
use crate::object_store::memory::InMemory;
use crate::object_store::path::Path;
use crate::parquet::arrow::ArrowWriter;
use crate::path::tests::multipart_checkpoint_name;
use crate::path::{LogPathFileType, ParsedLogPath};
use crate::scan::log_replay::{ScanPartitionValuesOptions, ScanStatsOptions, scan_action_iter};
use crate::scan::state_info::tests::get_simple_state_info;
use crate::scan::test_utils::{
    add_batch_simple, add_batch_with_remove, adds_only_batch, remove_only_batch,
    sidecar_batch_with_given_paths, sidecar_batch_with_given_paths_and_sizes,
};
use crate::scan::{
    CHECKPOINT_READ_SCHEMA, CHECKPOINT_READ_SCHEMA_NO_JSON_STATS, COMMIT_READ_SCHEMA,
};
use crate::schema::{
    DataType, SchemaRef, SchemaStructPatchBuilder, StructField, StructType, schema, schema_ref,
};
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::unit_test_utils::adaptive_metadata_fixtures::{
    adaptive_metadata_protocol_and_metadata, minimal_checkpoint_action, setup_table,
    write_manifest_commit, write_manifest_commit_keeping_pm,
};
use crate::unit_test_utils::shaped_parquet::{self, ReadShape};
use crate::unit_test_utils::{
    Action, assert_batch_matches, assert_result_error_with_message, create_log_path,
    create_log_path_with_size, load_test_table, parse_json_batch, string_array_to_engine_data,
};
#[cfg(feature = "geo-type-in-dev")]
use crate::unit_test_utils::{geography_type, geometry_type};
use crate::{
    EngineData, Error, FileDataReadResultIterator, FileMeta, FileSize, JsonHandler, KernelResult,
    KernelResultIterator, ParquetFooter, ParquetHandler, Predicate, PredicateRef, Result,
    RowVisitor, StorageHandler, Version,
};

impl LogSegment {
    /// Lets tests supply the hint directly so they can exercise discovery without hint-file I/O.
    pub(super) fn for_snapshot_impl(
        storage: &dyn StorageHandler,
        log_root: Url,
        log_tail: Vec<ParsedLogPath>,
        checkpoint_hint: Option<LastCheckpointHint>,
        time_travel_version: Option<Version>,
    ) -> Result<Self> {
        Self::discover_for_snapshot(
            storage,
            log_root,
            log_tail,
            checkpoint_hint,
            time_travel_version,
            &SnapshotLoadMetricContext::for_test(),
        )
    }
}

/// Processes sidecar files for the given checkpoint batch.
///
/// This function extracts any sidecar file references from the provided batch.
/// Each sidecar file is read and an iterator of file action batches is returned.
fn process_sidecars(
    parquet_handler: Arc<dyn ParquetHandler>,
    log_root: Url,
    batch: &dyn EngineData,
    checkpoint_read_schema: SchemaRef,
    meta_predicate: Option<PredicateRef>,
) -> KernelResult<Option<impl KernelResultIterator<Box<dyn EngineData>> + use<>>> {
    // Visit the rows of the checkpoint batch to extract sidecar file references
    let mut visitor = SidecarVisitor::default();
    visitor.visit_rows_of(batch)?;

    // If there are no sidecar files, return early
    if visitor.sidecars.is_empty() {
        return Ok(None);
    }

    let sidecar_files: Vec<_> = visitor
        .sidecars
        .iter()
        .map(|sidecar| sidecar.to_filemeta(&log_root))
        .try_collect()?;

    // Read the sidecar files and return an iterator of sidecar file batches
    Ok(Some(parquet_handler.read_parquet_files(
        &sidecar_files,
        checkpoint_read_schema,
        meta_predicate,
    )?))
}

// get an ObjectStore path for a checkpoint file, based on version, part number, and total number of
// parts
fn delta_path_for_multipart_checkpoint(version: u64, part_num: u32, num_parts: u32) -> Path {
    let name = multipart_checkpoint_name(version, part_num, num_parts);
    Path::from(format!("_delta_log/{name}").as_str())
}

// Builds a log and returns the underlying engine so callers can wrap it in an engine decorator.
async fn build_log_with_paths_and_checkpoint_impl(
    paths: &[Path],
    checkpoint_metadata: Option<&LastCheckpointHint>,
) -> (Arc<SyncEngine>, Url) {
    let store = Arc::new(InMemory::new());

    let data = bytes::Bytes::from("kernel-data");

    // add log files to store
    for path in paths {
        store
            .put(path, data.clone().into())
            .await
            .expect("put log file in store");
    }
    if let Some(checkpoint_metadata) = checkpoint_metadata {
        let checkpoint_str =
            serde_json::to_string(checkpoint_metadata).expect("Serialize checkpoint");
        store
            .put(
                &Path::from("_delta_log/_last_checkpoint"),
                checkpoint_str.into(),
            )
            .await
            .expect("Write _last_checkpoint");
    }

    let engine = Arc::new(SyncEngine::new_with_store(store));
    let table_root = Url::parse("memory:///").expect("valid url");
    let log_root = table_root.join("_delta_log/").unwrap();
    (engine, log_root)
}

// Utility method to build a log using a list of log paths and an optional checkpoint hint. The
// LastCheckpointHint is written to `_delta_log/_last_checkpoint`.
async fn build_log_with_paths_and_checkpoint(
    paths: &[Path],
    checkpoint_metadata: Option<&LastCheckpointHint>,
) -> (Arc<dyn StorageHandler>, Url) {
    let (engine, log_root) =
        build_log_with_paths_and_checkpoint_impl(paths, checkpoint_metadata).await;
    (engine.storage_handler(), log_root)
}

// Create an in-memory store and return the store and the URL for the store's _delta_log directory.
fn new_in_memory_store() -> (Arc<InMemory>, Url) {
    (
        Arc::new(InMemory::new()),
        Url::parse("memory:///")
            .unwrap()
            .join("_delta_log/")
            .unwrap(),
    )
}

// Writes a record batch obtained from engine data to the in-memory store at a given path.
async fn write_parquet_to_store(
    store: &Arc<InMemory>,
    path: String,
    data: Box<dyn EngineData>,
) -> KernelResult<()> {
    write_multi_row_group_parquet_to_store(store, vec![data], &path).await
}

/// Lists the log segment for the latest version of the table at `table_root`.
#[cfg(feature = "adaptive-metadata-in-dev")]
pub(crate) fn latest_log_segment(table_root: &Url, engine: &dyn Engine) -> LogSegment {
    let log_root = table_root.join("_delta_log/").unwrap();
    let storage = engine.storage_handler();
    LogSegment::for_snapshot_impl(storage.as_ref(), log_root, vec![], None, None).unwrap()
}

/// Writes all actions to a _delta_log parquet checkpoint file in the store.
/// This function formats the provided filename into the _delta_log directory.
pub(crate) async fn add_checkpoint_to_store(
    store: &Arc<InMemory>,
    data: Box<dyn EngineData>,
    filename: &str,
) -> KernelResult<()> {
    let path = format!("_delta_log/{filename}");
    write_parquet_to_store(store, path, data).await
}

/// Writes a Parquet file with one row group per batch. All batches must share the same Arrow
/// schema.
async fn write_multi_row_group_parquet_to_store(
    store: &Arc<InMemory>,
    row_groups: Vec<Box<dyn EngineData>>,
    path: &str,
) -> KernelResult<()> {
    let batches = row_groups
        .into_iter()
        .map(ArrowEngineData::try_from_engine_data)
        .collect::<KernelResult<Vec<_>>>()?;
    let schema = batches
        .first()
        .ok_or_else(|| KernelError::internal_error("at least one row group is required"))?
        .record_batch()
        .schema();

    let mut buffer = vec![];
    let mut writer = ArrowWriter::try_new(&mut buffer, schema, None)?;
    for batch in &batches {
        writer.write(batch.record_batch())?;
        writer.flush()?;
    }
    writer.close()?;

    store.put(&Path::from(path), buffer.into()).await?;
    Ok(())
}

/// Returns the materialized row count and sorted paths of all materialized Add actions.
fn collect_materialized_adds(
    actions: impl KernelResultIterator<ActionsBatch>,
) -> KernelResult<(usize, Vec<String>)> {
    let mut rows = 0;
    let mut add_paths: Vec<String> = Vec::new();
    for batch in actions {
        let batch = batch?.actions;
        rows += batch.len();
        let mut visitor = AddVisitor::default();
        visitor.visit_rows_of(&*batch)?;
        add_paths.extend(visitor.adds.into_iter().map(|add| add.path));
    }
    add_paths.sort();
    Ok((rows, add_paths))
}

fn collect_projected_adds(
    log_segment: &LogSegment,
    engine: &dyn Engine,
) -> KernelResult<(usize, Vec<String>)> {
    let actions = log_segment
        .read_actions_with_projected_checkpoint_actions(
            engine,
            COMMIT_READ_SCHEMA.clone(),
            CHECKPOINT_READ_SCHEMA.clone(),
            CheckpointReadOptions::default(),
            true,
        )?
        .actions;
    collect_materialized_adds(actions)
}

struct IgnorePredicateParquetHandler(Arc<dyn ParquetHandler>);

impl ParquetHandler for IgnorePredicateParquetHandler {
    fn read_parquet_files(
        &self,
        files: &[FileMeta],
        physical_schema: SchemaRef,
        _predicate: Option<PredicateRef>,
    ) -> KernelResult<FileDataReadResultIterator> {
        self.0.read_parquet_files(files, physical_schema, None)
    }

    fn write_parquet_file(
        &self,
        location: Url,
        data: Box<dyn KernelResultIterator<Box<dyn EngineData>>>,
    ) -> KernelResult<FileSize> {
        self.0.write_parquet_file(location, data)
    }

    fn read_parquet_footer(&self, file: &FileMeta) -> KernelResult<ParquetFooter> {
        self.0.read_parquet_footer(file)
    }
}

fn ignore_predicate_engine(sync_engine: &Arc<SyncEngine>) -> DelegatingEngine {
    DelegatingEngine::new(sync_engine.clone()).with_parquet_handler(Arc::new(
        IgnorePredicateParquetHandler(sync_engine.parquet_handler()),
    ))
}

/// Writes all actions to a _delta_log/_sidecars file in the store and return the [`FileMeta`].
/// This function formats the provided filename into the _sidecars subdirectory.
async fn add_sidecar_to_store(
    store: &Arc<InMemory>,
    data: Box<dyn EngineData>,
    filename: &str,
) -> KernelResult<FileMeta> {
    let path = format!("_delta_log/_sidecars/{filename}");
    write_parquet_to_store(store, path.clone(), data).await?;
    let size = get_file_size(store, &path).await;
    let location = Url::parse(&format!("memory:///{path}")).expect("valid url");
    Ok(FileMeta {
        location,
        last_modified: 0,
        size,
    })
}

/// Writes all actions to a _delta_log json checkpoint file in the store.
/// This function formats the provided filename into the _delta_log directory.
async fn write_json_to_store(
    store: &Arc<InMemory>,
    actions: Vec<Action>,
    filename: &str,
) -> KernelResult<()> {
    let json_lines: Vec<String> = actions
        .into_iter()
        .map(|action| serde_json::to_string(&action).expect("action to string"))
        .collect();
    let content = json_lines.join("\n");
    let checkpoint_path = format!("_delta_log/{filename}");

    store
        .put(&Path::from(checkpoint_path), content.into())
        .await?;

    Ok(())
}

/// Builds a staged-commit log path (`ParsedLogPath`) for each version: a
/// `memory:///_delta_log/_staged_commits/<v>.<uuid>.json` entry that parses to
/// `file_type: StagedCommit`.
fn staged_commit_log_paths(versions: &[Version]) -> Vec<ParsedLogPath> {
    versions
        .iter()
        .map(|v| staged_commit_path_for_version(*v))
        .map(|path| create_log_path_with_size(&format!("memory:///{}", path.as_ref()), 100))
        .collect()
}

#[rstest]
#[case::start_above_max(Some(11), None, &[9, 10], Some("Requested version 11 exceeds"))]
#[case::empty_tail_start_above_max(Some(11), None, &[], Some("Requested version 11 exceeds"))]
#[case::tail_below_max(Some(3), None, &[7, 8, 9], Some("does not match max catalog version"))]
#[case::tail_at_max(Some(3), None, &[9, 10], None)]
#[case::empty_tail(Some(3), None, &[], None)]
#[case::time_travel_covered(None, Some(3), &[7, 8, 9], None)]
#[case::time_travel_uncovered(None, Some(10), &[7, 8, 9], Some("less than requested version"))]
fn catalog_tail_validates_start_and_target_independently(
    #[case] start_version: Option<Version>,
    #[case] requested_version: Option<Version>,
    #[case] versions: &[Version],
    #[case] expected_error: Option<&str>,
) {
    let tail = staged_commit_log_paths(versions);
    let result =
        validate_catalog_managed_log_tail(start_version, requested_version, Some(10), &tail);
    if let Some(message) = expected_error {
        assert_result_error_with_message(result, message);
    } else {
        result.unwrap();
    }
}

#[rstest]
#[case::empty(vec![], false, Some(0))]
#[case::version_zero(vec![0], false, Some(0))]
#[case::different_sizes(vec![7, 13, 29], false, Some(49))]
#[case::staged_and_published(vec![7, 13, 29], true, Some(49))]
#[case::unsigned_total(vec![i64::MAX as u64, 1], false, Some(1 << 63))]
#[case::maximum_total(vec![u64::MAX, 0], false, Some(u64::MAX))]
#[case::overflow(vec![u64::MAX, 1], false, None)]
fn log_segment_stats_counts_only_replay_commits(
    #[case] sizes: Vec<u64>,
    #[case] staged: bool,
    #[case] expected_bytes: Option<u64>,
) {
    let commits: Vec<_> = sizes
        .iter()
        .enumerate()
        .map(|(version, size)| {
            let path = if staged && version > 0 {
                staged_commit_path_for_version(version as u64)
            } else {
                delta_path_for_version(version as u64, "json")
            };
            create_log_path_with_size(&format!("memory:///{path}"), *size)
        })
        .collect();
    let checkpoint_only = commits.is_empty();
    let latest_commit_file = commits.last().cloned().unwrap_or_else(|| {
        create_log_path_with_size("memory:///_delta_log/00000000000000000000.json", u64::MAX)
    });
    let segment = LogSegment {
        end_version: sizes.len().saturating_sub(1) as u64,
        checkpoint_version: checkpoint_only.then_some(0),
        log_root: Url::parse("memory:///_delta_log/").unwrap(),
        last_checkpoint_metadata: None,
        listed: LogSegmentFiles {
            ascending_commit_files: commits,
            checkpoint_parts: if checkpoint_only {
                vec![create_log_path_with_size(
                    "memory:///_delta_log/00000000000000000000.checkpoint.parquet",
                    u64::MAX,
                )]
            } else {
                vec![]
            },
            latest_crc_file: Some(create_log_path_with_size(
                "memory:///_delta_log/00000000000000000000.crc",
                u64::MAX,
            )),
            latest_commit_file: Some(latest_commit_file),
            ..Default::default()
        },
    };
    match expected_bytes {
        Some(total_commit_file_bytes) => assert_eq!(
            segment.stats().unwrap(),
            LogSegmentStats {
                num_commit_files: sizes.len() as u64,
                total_commit_file_bytes,
            }
        ),
        None => assert_result_error_with_message(segment.stats(), "commit file size overflow"),
    }
}

#[rstest]
#[case::nested_same_start(
    &[10, 10, 10, 10],
    &[(1, 2, 7), (1, 3, 12)],
    &[(1, 3), (0, 0)],
    Some(22),
)]
#[case::uncovered_trailing_commits(
    &[10, 10, 10, 10, 10],
    &[(1, 2, 7)],
    &[(4, 4), (3, 3), (1, 2), (0, 0)],
    Some(37),
)]
#[case::disjoint_compactions(
    &[10, 10, 10, 10, 10, 10, 10],
    &[(0, 1, 7), (3, 4, 13)],
    &[(6, 6), (5, 5), (3, 4), (2, 2), (0, 1)],
    Some(50),
)]
#[case::maximum_total(
    &[10, 10, 1],
    &[(0, 1, u64::MAX - 1)],
    &[(2, 2), (0, 1)],
    Some(u64::MAX),
)]
#[case::overflow(
    &[10, 10, 1],
    &[(0, 1, u64::MAX)],
    &[(2, 2), (0, 1)],
    None,
)]
fn original_stats_require_originals_even_with_compaction_coverage(
    #[case] commit_sizes: &[u64],
    #[case] compactions: &[(Version, Version, u64)],
    #[case] expected_cover: &[(Version, Version)],
    #[case] expected_bytes: Option<u64>,
    #[values(false, true)] omit_covered_originals: bool,
) {
    // Given compaction coverage with either all or only uncovered original commits retained.
    let mut segment = LogSegment {
        end_version: commit_sizes.len() as u64 - 1,
        checkpoint_version: None,
        log_root: Url::parse("memory:///_delta_log/").unwrap(),
        last_checkpoint_metadata: None,
        listed: LogSegmentFiles {
            ascending_commit_files: commit_sizes
                .iter()
                .enumerate()
                .map(|(version, size)| {
                    let path = delta_path_for_version(version as u64, "json");
                    create_log_path_with_size(&format!("memory:///{path}"), *size)
                })
                .collect(),
            ascending_compaction_files: compactions
                .iter()
                .map(|(start, end, size)| {
                    let path = compacted_log_path_for_versions(*start, *end, "json");
                    create_log_path_with_size(&format!("memory:///{path}"), *size)
                })
                .collect(),
            ..Default::default()
        },
    };
    if omit_covered_originals {
        segment.listed.ascending_commit_files.retain(|file| {
            !compactions
                .iter()
                .any(|(start, end, _)| (*start..=*end).contains(&file.version))
        });
    }
    // When selecting replay files and requesting original-commit statistics.
    let cover = segment.find_commit_cover();
    let expected_locations = expected_cover
        .iter()
        .map(|(start, end)| {
            let path = if start == end {
                delta_path_for_version(*start, "json")
            } else {
                compacted_log_path_for_versions(*start, *end, "json")
            };
            format!("memory:///{path}")
        })
        .collect_vec();
    // Then replay selection is unchanged, but statistics require all original commits.
    assert_eq!(
        cover
            .iter()
            .map(|file| file.location.to_string())
            .collect_vec(),
        expected_locations,
    );
    let cover_bytes = cover
        .iter()
        .try_fold(0u64, |total, file| total.checked_add(file.size));
    assert_eq!(cover_bytes, expected_bytes);
    if omit_covered_originals {
        let error = segment.stats().unwrap_err();
        assert!(matches!(
            error.without_backtrace(),
            KernelError::OriginalCommitsUnavailable { start_version: 0, end_version }
                if *end_version == segment.end_version
        ));
    } else {
        assert_eq!(
            segment.stats().unwrap(),
            LogSegmentStats {
                num_commit_files: commit_sizes.len() as u64,
                total_commit_file_bytes: commit_sizes.iter().sum(),
            }
        );
    }
}

/// Gets the file size from the store for use in FileMeta
async fn get_file_size(store: &Arc<InMemory>, path: &str) -> u64 {
    let object_meta = store.head(&Path::from(path)).await.unwrap();
    object_meta.size
}

#[tokio::test]
async fn build_snapshot_with_uuid_checkpoint_parquet() {
    let (storage, log_root) = build_log_with_paths_and_checkpoint(
        &[
            delta_path_for_version(0, "json"),
            delta_path_for_version(1, "checkpoint.parquet"),
            delta_path_for_version(2, "json"),
            delta_path_for_version(3, "checkpoint.parquet"),
            delta_path_for_version(4, "json"),
            delta_path_for_version(5, "json"),
            delta_path_for_version(5, "checkpoint.3a0d65cd-4056-49b8-937b-95f9e3ee90e5.parquet"),
            delta_path_for_version(6, "json"),
            delta_path_for_version(7, "json"),
        ],
        None,
    )
    .await;

    let log_segment = LogSegment::for_snapshot_impl(
        storage.as_ref(),
        log_root,
        vec![], // log_tail
        None,
        None,
    )
    .unwrap();
    let commit_files = log_segment.listed.ascending_commit_files;
    let checkpoint_parts = log_segment.listed.checkpoint_parts;

    assert_eq!(checkpoint_parts.len(), 1);
    assert_eq!(checkpoint_parts[0].version, 5);

    let versions = commit_files.into_iter().map(|x| x.version).collect_vec();
    let expected_versions = vec![6, 7];
    assert_eq!(versions, expected_versions);
}

#[tokio::test]
async fn build_snapshot_with_uuid_checkpoint_json() {
    let (storage, log_root) = build_log_with_paths_and_checkpoint(
        &[
            delta_path_for_version(0, "json"),
            delta_path_for_version(1, "checkpoint.parquet"),
            delta_path_for_version(2, "json"),
            delta_path_for_version(3, "checkpoint.parquet"),
            delta_path_for_version(4, "json"),
            delta_path_for_version(5, "json"),
            delta_path_for_version(5, "checkpoint.3a0d65cd-4056-49b8-937b-95f9e3ee90e5.json"),
            delta_path_for_version(6, "json"),
            delta_path_for_version(7, "json"),
        ],
        None,
    )
    .await;

    let log_segment = LogSegment::for_snapshot_impl(
        storage.as_ref(),
        log_root,
        vec![], // log_tail
        None,
        None,
    )
    .unwrap();
    let commit_files = log_segment.listed.ascending_commit_files;
    let checkpoint_parts = log_segment.listed.checkpoint_parts;

    assert_eq!(checkpoint_parts.len(), 1);
    assert_eq!(checkpoint_parts[0].version, 5);

    let versions = commit_files.into_iter().map(|x| x.version).collect_vec();
    let expected_versions = vec![6, 7];
    assert_eq!(versions, expected_versions);
}

#[tokio::test]
async fn build_snapshot_with_correct_last_uuid_checkpoint() {
    let checkpoint_metadata = LastCheckpointHint {
        version: 5,
        size: 10,
        parts: Some(1),
        ..Default::default()
    };

    let (storage, log_root) = build_log_with_paths_and_checkpoint(
        &[
            delta_path_for_version(0, "json"),
            delta_path_for_version(1, "checkpoint.parquet"),
            delta_path_for_version(1, "json"),
            delta_path_for_version(2, "json"),
            delta_path_for_version(3, "checkpoint.parquet"),
            delta_path_for_version(3, "json"),
            delta_path_for_version(4, "json"),
            delta_path_for_version(5, "checkpoint.3a0d65cd-4056-49b8-937b-95f9e3ee90e5.parquet"),
            delta_path_for_version(5, "json"),
            delta_path_for_version(6, "json"),
            delta_path_for_version(7, "json"),
        ],
        Some(&checkpoint_metadata),
    )
    .await;

    let log_segment = LogSegment::for_snapshot_impl(
        storage.as_ref(),
        log_root,
        vec![], // log_tail
        Some(checkpoint_metadata),
        None,
    )
    .unwrap();
    let commit_files = log_segment.listed.ascending_commit_files;
    let checkpoint_parts = log_segment.listed.checkpoint_parts;

    assert_eq!(checkpoint_parts.len(), 1);
    assert_eq!(commit_files.len(), 2);
    assert_eq!(checkpoint_parts[0].version, 5);
    assert_eq!(commit_files[0].version, 6);
    assert_eq!(commit_files[1].version, 7);
}

#[tokio::test]
async fn build_snapshot_with_multiple_incomplete_multipart_checkpoints() {
    let (storage, log_root) = build_log_with_paths_and_checkpoint(
        &[
            delta_path_for_version(0, "json"),
            delta_path_for_multipart_checkpoint(1, 1, 3),
            // Part 2 of 3 at version 1 is missing!
            delta_path_for_multipart_checkpoint(1, 3, 3),
            delta_path_for_multipart_checkpoint(2, 1, 2),
            // Part 2 of 2 at version 2 is missing!
            delta_path_for_version(2, "json"),
            delta_path_for_multipart_checkpoint(3, 1, 3),
            // Part 2 of 3 at version 3 is missing!
            delta_path_for_multipart_checkpoint(3, 3, 3),
            delta_path_for_multipart_checkpoint(3, 1, 4),
            delta_path_for_multipart_checkpoint(3, 2, 4),
            delta_path_for_multipart_checkpoint(3, 3, 4),
            delta_path_for_multipart_checkpoint(3, 4, 4),
            delta_path_for_version(4, "json"),
            delta_path_for_version(5, "json"),
            delta_path_for_version(6, "json"),
            delta_path_for_version(7, "json"),
        ],
        None,
    )
    .await;

    let log_segment = LogSegment::for_snapshot_impl(
        storage.as_ref(),
        log_root,
        vec![], // log_tail
        None,
        None,
    )
    .unwrap();
    let commit_files = log_segment.listed.ascending_commit_files;
    let checkpoint_parts = log_segment.listed.checkpoint_parts;

    assert_eq!(checkpoint_parts.len(), 4);
    assert_eq!(checkpoint_parts[0].version, 3);

    let versions = commit_files.into_iter().map(|x| x.version).collect_vec();
    let expected_versions = vec![4, 5, 6, 7];
    assert_eq!(versions, expected_versions);
}

#[tokio::test]
async fn build_snapshot_with_out_of_date_last_checkpoint() {
    let checkpoint_metadata = LastCheckpointHint {
        version: 3,
        size: 10,
        ..Default::default()
    };

    let (storage, log_root) = build_log_with_paths_and_checkpoint(
        &[
            delta_path_for_version(0, "json"),
            delta_path_for_version(1, "checkpoint.parquet"),
            delta_path_for_version(2, "json"),
            delta_path_for_version(3, "checkpoint.parquet"),
            delta_path_for_version(4, "json"),
            delta_path_for_version(5, "checkpoint.parquet"),
            delta_path_for_version(6, "json"),
            delta_path_for_version(7, "json"),
        ],
        Some(&checkpoint_metadata),
    )
    .await;

    let log_segment = LogSegment::for_snapshot_impl(
        storage.as_ref(),
        log_root,
        vec![], // log_tail
        Some(checkpoint_metadata),
        None,
    )
    .unwrap();
    let commit_files = log_segment.listed.ascending_commit_files;
    let checkpoint_parts = log_segment.listed.checkpoint_parts;

    assert_eq!(checkpoint_parts.len(), 1);
    assert_eq!(commit_files.len(), 2);
    assert_eq!(checkpoint_parts[0].version, 5);
    assert_eq!(commit_files[0].version, 6);
    assert_eq!(commit_files[1].version, 7);
}

#[tokio::test]
async fn build_snapshot_with_correct_last_multipart_checkpoint() {
    let checkpoint_metadata = LastCheckpointHint {
        version: 5,
        size: 10,
        parts: Some(3),
        ..Default::default()
    };

    let (storage, log_root) = build_log_with_paths_and_checkpoint(
        &[
            delta_path_for_version(0, "json"),
            delta_path_for_version(1, "checkpoint.parquet"),
            delta_path_for_version(1, "json"),
            delta_path_for_version(2, "json"),
            delta_path_for_version(3, "checkpoint.parquet"),
            delta_path_for_version(3, "json"),
            delta_path_for_version(4, "json"),
            delta_path_for_multipart_checkpoint(5, 1, 3),
            delta_path_for_multipart_checkpoint(5, 2, 3),
            delta_path_for_multipart_checkpoint(5, 3, 3),
            delta_path_for_version(5, "json"),
            delta_path_for_version(6, "json"),
            delta_path_for_version(7, "json"),
        ],
        Some(&checkpoint_metadata),
    )
    .await;

    let log_segment = LogSegment::for_snapshot_impl(
        storage.as_ref(),
        log_root,
        vec![], // log_tail
        Some(checkpoint_metadata),
        None,
    )
    .unwrap();
    let commit_files = log_segment.listed.ascending_commit_files;
    let checkpoint_parts = log_segment.listed.checkpoint_parts;

    assert_eq!(checkpoint_parts.len(), 3);
    assert_eq!(commit_files.len(), 2);
    assert_eq!(checkpoint_parts[0].version, 5);
    assert_eq!(commit_files[0].version, 6);
    assert_eq!(commit_files[1].version, 7);
}

/// Pinned and latest reads use checkpoint 3 when the hinted multipart checkpoint is missing a part.
#[rstest]
#[case::at_incomplete_checkpoint(Some(5))]
#[case::latest(None)]
#[tokio::test]
async fn build_snapshot_with_missing_checkpoint_part_from_hint(#[case] target: Option<Version>) {
    let checkpoint_metadata = LastCheckpointHint {
        version: 5,
        size: 10,
        parts: Some(3),
        ..Default::default()
    };

    let (storage, log_root) = build_log_with_paths_and_checkpoint(
        &[
            delta_path_for_version(0, "json"),
            delta_path_for_version(1, "checkpoint.parquet"),
            delta_path_for_version(1, "json"),
            delta_path_for_version(2, "json"),
            delta_path_for_version(3, "checkpoint.parquet"),
            delta_path_for_version(3, "json"),
            delta_path_for_version(4, "json"),
            delta_path_for_multipart_checkpoint(5, 1, 3),
            // Part 2 of 3 at version 5 is missing!
            delta_path_for_multipart_checkpoint(5, 3, 3),
            delta_path_for_version(5, "json"),
            delta_path_for_version(6, "json"),
            delta_path_for_version(7, "json"),
        ],
        Some(&checkpoint_metadata),
    )
    .await;

    // At target 5 the incomplete multipart checkpoint is still the final filesystem group.
    let log_segment = LogSegment::discover_for_snapshot(
        storage.as_ref(),
        log_root,
        vec![], // log_tail
        Some(checkpoint_metadata),
        target,
        &SnapshotLoadMetricContext::for_test(),
    );
    let segment = log_segment.unwrap();
    assert_eq!(segment.checkpoint_version, Some(3));
    assert_eq!(
        extract_commit_versions(&segment),
        (4..=target.unwrap_or(7)).collect_vec()
    );
    assert_eq!(segment.last_checkpoint_version(), None);
}

/// Recovery reports the missing version if the commits cannot reach the target from a replay base.
/// A version at or below the missing hinted checkpoint 3 reports that checkpoint; an empty log has
/// no commit after the hint to show the checkpoint is missing.
#[rstest]
#[case::empty(None, &[], 0, None)]
#[case::after_checkpoint(Some(1), &[3, 4], 2, Some("DELTA_MISSING_PART_FILES"))]
#[case::interior(None, &[0, 1, 3, 4], 2, Some("DELTA_MISSING_PART_FILES"))]
#[case::at_hint(Some(1), &[2, 4], 3, Some("DELTA_MISSING_PART_FILES"))]
#[case::endpoint(Some(1), &[2, 3], 4, None)]
#[tokio::test]
async fn missing_checkpoint_recovery_rejects_incomplete_history(
    #[case] checkpoint: Option<Version>,
    #[case] commits: &[Version],
    #[case] missing: Version,
    #[case] condition: Option<&str>,
) {
    let paths = commits
        .iter()
        .map(|v| delta_path_for_version(*v, "json"))
        .chain(checkpoint.map(|v| delta_path_for_version(v, "checkpoint.parquet")))
        .collect_vec();
    let (storage, root) = build_log_with_paths_and_checkpoint(&paths, None).await;
    let result = LogSegment::discover_for_snapshot(
        storage.as_ref(),
        root,
        vec![],
        Some(LastCheckpointHint {
            version: 3,
            ..Default::default()
        }),
        Some(4),
        &SnapshotLoadMetricContext::for_test(),
    );
    match (result.unwrap_err(), condition) {
        (Error::Delta(error), Some(condition)) => {
            assert_eq!(error.name(), condition);
            assert_eq!(error.parameters()[0].value(), "3");
            assert!(
                matches!(std::error::Error::source(&error).and_then(|e| e.downcast_ref::<KernelError>()), Some(KernelError::MissingVersion(v)) if *v == missing)
            );
        }
        (Error::Kernel(error), None) => {
            assert!(
                matches!(error.without_backtrace(), KernelError::MissingVersion(v) if *v == missing)
            );
        }
        (error, expected) => panic!("unexpected error {error:?} for {expected:?}"),
    }
}

/// Expected outcome of a snapshot read whose `_last_checkpoint` hint may name a missing checkpoint.
#[derive(Debug)]
enum HintRecovery {
    /// The read succeeds from this checkpoint (or version zero) with these commits.
    Recovered(Option<Version>, &'static [Version]),
    /// The read fails with this Delta condition, whose source is `MissingVersion` of this version.
    Delta(&'static str, Version),
}

/// Only a terminal failure to replay a version at or below the missing hinted checkpoint 3 is
/// `DELTA_MISSING_PART_FILES`. The hinted checkpoint is either absent or an incomplete multi-part
/// checkpoint (`hint_parts`), and commits at or after it may come from the catalog log tail
/// (`staged`). Recovery that succeeds, a gap above the hint, and the same gap without a hint keep
/// their behavior.
#[rstest]
#[case::commits_intact(Some(3), None, &[0, 1, 2, 3, 4], &[], None, HintRecovery::Recovered(None, &[0, 1, 2, 3, 4]))]
#[case::older_checkpoint_covers_gap(Some(3), None, &[0, 2, 3, 4], &[], Some(2), HintRecovery::Recovered(Some(2), &[3, 4]))]
#[case::gap_below_hint(Some(3), None, &[0, 2, 3, 4], &[], None, HintRecovery::Delta("DELTA_MISSING_PART_FILES", 1))]
#[case::incomplete_multipart_hint(Some(3), Some(3), &[0, 2, 3, 4], &[], None, HintRecovery::Delta("DELTA_MISSING_PART_FILES", 1))]
#[case::catalog_commits_after_hint(Some(3), None, &[0, 2], &[3, 4], None, HintRecovery::Delta("DELTA_MISSING_PART_FILES", 1))]
#[case::gap_above_hint(Some(3), None, &[0, 1, 2, 3, 5], &[], None, HintRecovery::Delta("DELTA_VERSIONS_NOT_CONTIGUOUS", 4))]
#[case::same_gap_without_hint(None, None, &[0, 2, 3, 4], &[], None, HintRecovery::Delta("DELTA_VERSIONS_NOT_CONTIGUOUS", 1))]
#[tokio::test]
async fn missing_hinted_checkpoint_reports_missing_part_files_only_for_terminal_recovery(
    #[case] hint: Option<Version>,
    #[case] hint_parts: Option<usize>,
    #[case] commits: &[Version],
    #[case] staged: &[Version],
    #[case] checkpoint: Option<Version>,
    #[case] expected: HintRecovery,
    #[values(false, true)] pinned: bool,
) {
    // GIVEN: published commits, an optional older checkpoint, and at a multi-part hint every part
    // but part 2, plus staged catalog commits.
    let tip = *commits.iter().chain(staged).max().unwrap();
    let partial_parts = hint
        .zip(hint_parts)
        .into_iter()
        .flat_map(|(version, parts)| {
            [1, parts]
                .map(|part| delta_path_for_multipart_checkpoint(version, part as u32, parts as u32))
        });
    let paths = commits
        .iter()
        .map(|v| delta_path_for_version(*v, "json"))
        .chain(checkpoint.map(|v| delta_path_for_version(v, "checkpoint.parquet")))
        .chain(partial_parts)
        .collect_vec();
    let hint = hint.map(|version| LastCheckpointHint {
        version,
        parts: hint_parts,
        ..Default::default()
    });
    let (storage, root) = build_log_with_paths_and_checkpoint(&paths, hint.as_ref()).await;
    let log_tail = staged
        .iter()
        .map(|v| create_log_path(&format!("memory:///{}", staged_commit_path_for_version(*v))))
        .collect_vec();

    // WHEN: building a fresh snapshot segment at the tip or at latest.
    let result = LogSegment::for_snapshot(
        storage.as_ref(),
        root,
        log_tail,
        pinned.then_some(tip),
        SnapshotLoadMetricContext::for_test(),
    );

    // THEN: recovery returns the expected segment, or fails with the expected condition whose
    // source is the native missing version.
    match (result, expected) {
        (Ok(segment), HintRecovery::Recovered(checkpoint, commits)) => {
            assert_eq!(segment.checkpoint_version, checkpoint);
            assert_eq!(extract_commit_versions(&segment), commits);
            assert_eq!(segment.end_version, tip);
        }
        (Err(Error::Delta(error)), HintRecovery::Delta(condition, missing)) => {
            assert_eq!(error.name(), condition);
            if condition == "DELTA_MISSING_PART_FILES" {
                assert_eq!(error.sql_state(), Some("42KD6"));
                assert_eq!(
                    error
                        .parameters()
                        .iter()
                        .map(|p| (p.name(), p.value()))
                        .collect_vec(),
                    [("version", "3")]
                );
            }
            let source = std::error::Error::source(&error)
                .and_then(|e| e.downcast_ref::<KernelError>())
                .map(KernelError::without_backtrace);
            assert!(
                matches!(source, Some(KernelError::MissingVersion(v)) if *v == missing),
                "unexpected source {source:?}"
            );
        }
        (result, expected) => panic!("unexpected result {result:?} for {expected:?}"),
    }
}

/// Catalog commits at or beyond the missing checkpoint set the target for a latest read.
#[rstest]
#[case::at_hint(7..=7)]
#[case::across_hint(6..=8)]
#[tokio::test]
async fn missing_checkpoint_recovery_pins_latest_to_catalog_tail(
    #[case] tail_versions: std::ops::RangeInclusive<Version>,
) {
    let (storage, root) = build_log_with_paths_and_checkpoint(
        &[
            delta_path_for_version(5, "checkpoint.parquet"),
            delta_path_for_version(6, "json"),
        ],
        None,
    )
    .await;
    let target = *tail_versions.end();
    let staged = tail_versions
        .map(|v| create_log_path(&format!("memory:///{}", staged_commit_path_for_version(v))))
        .collect_vec();
    let segment = LogSegment::discover_for_snapshot(
        storage.as_ref(),
        root,
        staged.clone(),
        Some(LastCheckpointHint {
            version: 7,
            ..Default::default()
        }),
        None,
        &SnapshotLoadMetricContext::for_test(),
    )
    .unwrap();
    assert_eq!(segment.end_version, target);
    assert_eq!(segment.checkpoint_version, Some(5));
    assert!(segment.listed.staged_commits().eq(&staged));
    assert!(segment.last_checkpoint_metadata.is_none());
}

/// v5 holds three complete checkpoints (classic, 2-part, 3-part), so the 3-part one always wins.
/// The hint's `parts` decides only whether the hint describes that winner.
#[rstest]
#[case::hint_names_winner(Some(3), true)]
#[case::hint_names_losing_multipart(Some(2), false)]
#[case::hint_names_losing_classic(None, false)]
#[tokio::test]
async fn build_snapshot_applies_checkpoint_hint_iff_it_names_the_selected_checkpoint(
    #[case] hint_parts: Option<usize>,
    #[case] expect_hint_applies: bool,
) {
    let checkpoint_metadata = LastCheckpointHint {
        version: 5,
        size: 10,
        parts: hint_parts,
        ..Default::default()
    };

    let (storage, log_root) = build_log_with_paths_and_checkpoint(
        &[
            delta_path_for_version(0, "json"),
            delta_path_for_version(1, "checkpoint.parquet"),
            delta_path_for_version(1, "json"),
            delta_path_for_version(2, "json"),
            delta_path_for_version(3, "checkpoint.parquet"),
            delta_path_for_version(3, "json"),
            delta_path_for_version(4, "json"),
            delta_path_for_version(5, "checkpoint.parquet"),
            delta_path_for_multipart_checkpoint(5, 1, 2),
            delta_path_for_multipart_checkpoint(5, 2, 2),
            delta_path_for_multipart_checkpoint(5, 1, 3),
            delta_path_for_multipart_checkpoint(5, 2, 3),
            delta_path_for_multipart_checkpoint(5, 3, 3),
            delta_path_for_version(5, "json"),
            delta_path_for_version(6, "json"),
            delta_path_for_version(7, "json"),
        ],
        Some(&checkpoint_metadata),
    )
    .await;

    let log_segment = LogSegment::for_snapshot_impl(
        storage.as_ref(),
        log_root,
        vec![], // log_tail
        Some(checkpoint_metadata),
        None,
    )
    .unwrap();

    assert_eq!(log_segment.checkpoint_version, Some(5));
    assert_eq!(log_segment.end_version, 7);
    let checkpoint_filenames = log_segment
        .listed
        .checkpoint_parts
        .iter()
        .map(|p| p.filename.as_str())
        .collect_vec();
    assert_eq!(
        checkpoint_filenames,
        vec![
            "00000000000000000005.checkpoint.0000000001.0000000003.parquet",
            "00000000000000000005.checkpoint.0000000002.0000000003.parquet",
            "00000000000000000005.checkpoint.0000000003.0000000003.parquet",
        ]
    );

    // The hint is always retained; describing some other checkpoint only makes its fields
    // untrustworthy, and readers fall back to the checkpoint footer.
    assert!(log_segment.last_checkpoint_metadata.is_some());
    assert_eq!(log_segment.checkpoint_hint().is_some(), expect_hint_applies);

    let commit_versions = log_segment
        .listed
        .ascending_commit_files
        .iter()
        .map(|c| c.version)
        .collect_vec();
    assert_eq!(commit_versions, vec![6, 7]);
}

#[tokio::test]
async fn build_snapshot_with_missing_checkpoint_part_no_hint() {
    // Part 2 of 3 is missing from checkpoint 5. The Snapshot should be made of checkpoint
    // number 3 and commit files 4 to 7.
    let (storage, log_root) = build_log_with_paths_and_checkpoint(
        &[
            delta_path_for_version(0, "json"),
            delta_path_for_version(1, "checkpoint.parquet"),
            delta_path_for_version(1, "json"),
            delta_path_for_version(2, "json"),
            delta_path_for_version(3, "checkpoint.parquet"),
            delta_path_for_version(3, "json"),
            delta_path_for_version(4, "json"),
            delta_path_for_multipart_checkpoint(5, 1, 3),
            // Part 2 of 3 at version 5 is missing!
            delta_path_for_multipart_checkpoint(5, 3, 3),
            delta_path_for_version(5, "json"),
            delta_path_for_version(6, "json"),
            delta_path_for_version(7, "json"),
        ],
        None,
    )
    .await;

    let log_segment = LogSegment::for_snapshot_impl(
        storage.as_ref(),
        log_root,
        vec![], // log_tail
        None,
        None,
    )
    .unwrap();

    let commit_files = log_segment.listed.ascending_commit_files;
    let checkpoint_parts = log_segment.listed.checkpoint_parts;

    assert_eq!(checkpoint_parts.len(), 1);
    assert_eq!(checkpoint_parts[0].version, 3);

    let versions = commit_files.into_iter().map(|x| x.version).collect_vec();
    let expected_versions = vec![4, 5, 6, 7];
    assert_eq!(versions, expected_versions);
}

#[tokio::test]
async fn build_snapshot_with_out_of_date_last_checkpoint_and_incomplete_recent_checkpoint() {
    // When the _last_checkpoint is out of date and the most recent checkpoint is incomplete, the
    // Snapshot should be made of the most recent complete checkpoint and the commit files that
    // follow it.
    let checkpoint_metadata = LastCheckpointHint {
        version: 3,
        size: 10,
        ..Default::default()
    };

    let (storage, log_root) = build_log_with_paths_and_checkpoint(
        &[
            delta_path_for_version(0, "json"),
            delta_path_for_version(1, "checkpoint.parquet"),
            delta_path_for_version(2, "json"),
            delta_path_for_version(3, "checkpoint.parquet"),
            delta_path_for_version(4, "json"),
            delta_path_for_multipart_checkpoint(5, 1, 3),
            // Part 2 of 3 at version 5 is missing!
            delta_path_for_multipart_checkpoint(5, 3, 3),
            delta_path_for_version(5, "json"),
            delta_path_for_version(6, "json"),
            delta_path_for_version(7, "json"),
        ],
        Some(&checkpoint_metadata),
    )
    .await;

    let log_segment = LogSegment::for_snapshot_impl(
        storage.as_ref(),
        log_root,
        vec![], // log_tail
        Some(checkpoint_metadata),
        None,
    )
    .unwrap();
    let commit_files = log_segment.listed.ascending_commit_files;
    let checkpoint_parts = log_segment.listed.checkpoint_parts;

    assert_eq!(checkpoint_parts.len(), 1);
    assert_eq!(checkpoint_parts[0].version, 3);

    let versions = commit_files.into_iter().map(|x| x.version).collect_vec();
    let expected_versions = vec![4, 5, 6, 7];
    assert_eq!(versions, expected_versions);
}

#[tokio::test]
async fn build_snapshot_without_checkpoints() {
    let (storage, log_root) = build_log_with_paths_and_checkpoint(
        &[
            delta_path_for_version(0, "json"),
            delta_path_for_version(1, "json"),
            delta_path_for_version(1, "checkpoint.parquet"),
            delta_path_for_version(2, "json"),
            delta_path_for_version(3, "json"),
            delta_path_for_version(3, "checkpoint.parquet"),
            delta_path_for_version(4, "json"),
            delta_path_for_version(5, "json"),
            delta_path_for_version(5, "checkpoint.parquet"),
            delta_path_for_version(6, "json"),
            delta_path_for_version(7, "json"),
        ],
        None,
    )
    .await;

    ///////// Specify no checkpoint or end version /////////
    let log_segment = LogSegment::for_snapshot_impl(
        storage.as_ref(),
        log_root.clone(),
        vec![], // log_tail
        None,
        None,
    )
    .unwrap();
    let commit_files = log_segment.listed.ascending_commit_files;
    let checkpoint_parts = log_segment.listed.checkpoint_parts;

    assert_eq!(checkpoint_parts.len(), 1);
    assert_eq!(checkpoint_parts[0].version, 5);

    // All commit files should still be there
    let versions = commit_files.into_iter().map(|x| x.version).collect_vec();
    let expected_versions = vec![6, 7];
    assert_eq!(versions, expected_versions);

    ///////// Specify  only end version /////////
    let log_segment = LogSegment::for_snapshot_impl(
        storage.as_ref(),
        log_root,
        vec![], // log_tail
        None,
        Some(2),
    )
    .unwrap();
    let commit_files = log_segment.listed.ascending_commit_files;
    let checkpoint_parts = log_segment.listed.checkpoint_parts;

    assert_eq!(checkpoint_parts.len(), 1);
    assert_eq!(checkpoint_parts[0].version, 1);

    // All commit files should still be there
    let versions = commit_files.into_iter().map(|x| x.version).collect_vec();
    let expected_versions = vec![2];
    assert_eq!(versions, expected_versions);
}

#[tokio::test]
async fn build_snapshot_with_checkpoint_greater_than_time_travel_version() {
    let checkpoint_metadata = LastCheckpointHint {
        version: 5,
        size: 10,
        ..Default::default()
    };
    let (storage, log_root) = build_log_with_paths_and_checkpoint(
        &[
            delta_path_for_version(0, "json"),
            delta_path_for_version(1, "json"),
            delta_path_for_version(1, "checkpoint.parquet"),
            delta_path_for_version(2, "json"),
            delta_path_for_version(3, "json"),
            delta_path_for_version(3, "checkpoint.parquet"),
            delta_path_for_version(4, "json"),
            delta_path_for_version(5, "json"),
            delta_path_for_version(5, "checkpoint.parquet"),
            delta_path_for_version(6, "json"),
            delta_path_for_version(7, "json"),
        ],
        None,
    )
    .await;

    let log_segment = LogSegment::for_snapshot_impl(
        storage.as_ref(),
        log_root,
        vec![], // log_tail
        Some(checkpoint_metadata),
        Some(4),
    )
    .unwrap();
    let commit_files = log_segment.listed.ascending_commit_files;
    let checkpoint_parts = log_segment.listed.checkpoint_parts;

    assert_eq!(checkpoint_parts.len(), 1);
    assert_eq!(checkpoint_parts[0].version, 3);

    assert_eq!(commit_files.len(), 1);
    assert_eq!(commit_files[0].version, 4);
}

#[tokio::test]
async fn build_snapshot_with_start_checkpoint_and_time_travel_version() {
    let checkpoint_metadata = LastCheckpointHint {
        version: 3,
        size: 10,
        ..Default::default()
    };

    let (storage, log_root) = build_log_with_paths_and_checkpoint(
        &[
            delta_path_for_version(0, "json"),
            delta_path_for_version(1, "checkpoint.parquet"),
            delta_path_for_version(2, "json"),
            delta_path_for_version(3, "checkpoint.parquet"),
            delta_path_for_version(4, "json"),
            delta_path_for_version(5, "checkpoint.parquet"),
            delta_path_for_version(6, "json"),
            delta_path_for_version(7, "json"),
        ],
        Some(&checkpoint_metadata),
    )
    .await;

    let log_segment = LogSegment::for_snapshot_impl(
        storage.as_ref(),
        log_root,
        vec![], // log_tail
        Some(checkpoint_metadata),
        Some(4),
    )
    .unwrap();

    assert_eq!(log_segment.listed.checkpoint_parts[0].version, 3);
    assert_eq!(log_segment.listed.ascending_commit_files.len(), 1);
    assert_eq!(log_segment.listed.ascending_commit_files[0].version, 4);
}

#[rstest::rstest]
#[case::no_hint(None)]
#[case::stale_hint(Some(LastCheckpointHint {
    version: 10, // stale: 10 > end_version 5, so it is discarded
    size: 10,
    ..Default::default()
}))]
#[tokio::test]
async fn build_snapshot_time_travel_no_checkpoint_falls_back_to_v0(
    #[case] hint: Option<LastCheckpointHint>,
) {
    let paths: Vec<Path> = (0..=5).map(|v| delta_path_for_version(v, "json")).collect();
    let (storage, log_root) = build_log_with_paths_and_checkpoint(&paths, None).await;

    let log_segment =
        LogSegment::for_snapshot_impl(storage.as_ref(), log_root, vec![], hint, Some(5)).unwrap();

    let commit_files = log_segment.listed.ascending_commit_files;
    let checkpoint_parts = log_segment.listed.checkpoint_parts;

    assert_eq!(checkpoint_parts.len(), 0);
    let versions = commit_files.into_iter().map(|x| x.version).collect_vec();
    assert_eq!(versions, vec![0, 1, 2, 3, 4, 5]);
}

#[tokio::test]
async fn build_snapshot_time_travel_no_hint_checkpoint_at_end_version_included() {
    let (storage, log_root) = build_log_with_paths_and_checkpoint(
        &[
            delta_path_for_version(0, "json"),
            delta_path_for_version(1, "json"),
            delta_path_for_version(2, "json"),
            delta_path_for_version(3, "json"),
            delta_path_for_version(4, "json"),
            delta_path_for_version(5, "json"),
            delta_path_for_version(5, "checkpoint.parquet"),
        ],
        None,
    )
    .await;

    let log_segment =
        LogSegment::for_snapshot_impl(storage.as_ref(), log_root, vec![], None, Some(5)).unwrap();

    let commit_files = log_segment.listed.ascending_commit_files;
    let checkpoint_parts = log_segment.listed.checkpoint_parts;
    assert_eq!(checkpoint_parts.len(), 1);
    assert_eq!(checkpoint_parts[0].version, 5);
    assert_eq!(commit_files.len(), 0);
}

#[tokio::test]
async fn build_table_changes_with_commit_versions() {
    let (storage, log_root) = build_log_with_paths_and_checkpoint(
        &[
            delta_path_for_version(0, "json"),
            delta_path_for_version(1, "json"),
            delta_path_for_version(1, "checkpoint.parquet"),
            delta_path_for_version(2, "json"),
            delta_path_for_version(3, "json"),
            delta_path_for_version(3, "checkpoint.parquet"),
            delta_path_for_version(4, "json"),
            delta_path_for_version(5, "json"),
            delta_path_for_version(5, "checkpoint.parquet"),
            delta_path_for_version(6, "json"),
            delta_path_for_version(7, "json"),
        ],
        None,
    )
    .await;

    ///////// Specify start version and end version /////////

    let log_segment =
        LogSegment::for_table_changes(storage.as_ref(), log_root.clone(), 2, 5).unwrap();
    let commit_files = log_segment.listed.ascending_commit_files;
    let checkpoint_parts = log_segment.listed.checkpoint_parts;

    // Checkpoints should be omitted
    assert_eq!(checkpoint_parts.len(), 0);

    // Commits between 2 and 5 (inclusive) should be returned
    let versions = commit_files.into_iter().map(|x| x.version).collect_vec();
    let expected_versions = (2..=5).collect_vec();
    assert_eq!(versions, expected_versions);

    ///////// Start version and end version are the same /////////
    let log_segment =
        LogSegment::for_table_changes(storage.as_ref(), log_root.clone(), 0, Some(0)).unwrap();

    let commit_files = log_segment.listed.ascending_commit_files;
    let checkpoint_parts = log_segment.listed.checkpoint_parts;
    // Checkpoints should be omitted
    assert_eq!(checkpoint_parts.len(), 0);

    // There should only be commit version 0
    assert_eq!(commit_files.len(), 1);
    assert_eq!(commit_files[0].version, 0);

    ///////// Specify no start or end version /////////
    let log_segment = LogSegment::for_table_changes(storage.as_ref(), log_root, 0, None).unwrap();
    let commit_files = log_segment.listed.ascending_commit_files;
    let checkpoint_parts = log_segment.listed.checkpoint_parts;

    // Checkpoints should be omitted
    assert_eq!(checkpoint_parts.len(), 0);

    // Commits between 2 and 7 (inclusive) should be returned
    let versions = commit_files.into_iter().map(|x| x.version).collect_vec();
    let expected_versions = (0..=7).collect_vec();
    assert_eq!(versions, expected_versions);
}

#[tokio::test]
async fn test_non_contiguous_log() {
    // Commit with version 1 is missing
    let (storage, log_root) = build_log_with_paths_and_checkpoint(
        &[
            delta_path_for_version(0, "json"),
            delta_path_for_version(2, "json"),
        ],
        None,
    )
    .await;

    let log_segment_res =
        LogSegment::for_table_changes(storage.as_ref(), log_root.clone(), 0, None);
    assert!(matches!(
        log_segment_res,
        Err(Error::Kernel(KernelError::MissingVersion(1)))
    ));

    let log_segment_res =
        LogSegment::for_table_changes(storage.as_ref(), log_root.clone(), 1, None);
    assert!(matches!(
        log_segment_res,
        Err(Error::Kernel(KernelError::StartVersionNotFound {
            requested: 1,
            earliest: 2
        }))
    ));

    let log_segment_res = LogSegment::for_table_changes(storage.as_ref(), log_root, 0, Some(1));
    assert!(matches!(
        log_segment_res,
        Err(Error::Kernel(KernelError::MissingVersion(1)))
    ));
}

#[rstest]
#[tokio::test]
async fn table_changes_fails_with_larger_start_version_than_end(
    #[values(false, true)] with_log_tail: bool,
) {
    // GIVEN: a log containing both versions requested by the reversed range.
    let (storage, log_root) = build_log_with_paths_and_checkpoint(
        &[
            delta_path_for_version(0, "json"),
            delta_path_for_version(1, "json"),
        ],
        None,
    )
    .await;
    // WHEN: the requested CDF range is reversed, with or without a supplied log tail.
    let result = if with_log_tail {
        LogSegment::for_table_changes_with_log_tail(storage.as_ref(), log_root, 1, Some(0), vec![])
    } else {
        LogSegment::for_table_changes(storage.as_ref(), log_root, 1, Some(0))
    };
    // THEN: the range condition retains the requested bounds and the original validation error.
    let Error::Delta(error) = result.unwrap_err() else {
        panic!("expected Delta range error")
    };
    assert_eq!(error.name(), "DELTA_INVALID_CDC_RANGE");
    assert_eq!(error.sql_state(), Some("22003"));
    assert_eq!(
        error
            .parameters()
            .iter()
            .map(|p| (p.name(), p.value()))
            .collect::<Vec<_>>(),
        [("start", "1"), ("end", "0")]
    );
    let source = error
        .source()
        .unwrap()
        .downcast_ref::<KernelError>()
        .unwrap();
    assert!(matches!(source, KernelError::Generic(message)
        if message == "Failed to build LogSegment: start_version cannot be greater than end_version"));
}

#[test_log::test(rstest::rstest)]
#[case::simple_path("example.parquet", "file:///var/_delta_log/_sidecars/example.parquet")]
#[case::full_path(
    "file:///var/_delta_log/_sidecars/example.parquet",
    "file:///var/_delta_log/_sidecars/example.parquet"
)]
#[case::nested_path(
    "test/test/example.parquet",
    "file:///var/_delta_log/_sidecars/test/test/example.parquet"
)]
fn test_sidecar_to_filemeta_valid_paths(
    #[case] input_path: &str,
    #[case] expected_url: &str,
) -> KernelResult<()> {
    let log_root = Url::parse("file:///var/_delta_log/")?;
    let sidecar = Sidecar {
        path: expected_url.to_string(),
        modification_time: 0,
        size_in_bytes: 1000,
        tags: None,
    };

    let filemeta = sidecar.to_filemeta(&log_root)?;
    assert_eq!(
        filemeta.location.as_str(),
        expected_url,
        "Mismatch for input path: {input_path}"
    );
    Ok(())
}

#[test]
fn test_checkpoint_batch_with_no_sidecars_returns_none() -> KernelResult<()> {
    let (_, log_root) = new_in_memory_store();
    let engine = Arc::new(SyncEngine::new());
    let checkpoint_batch = add_batch_simple(get_all_actions_schema().clone());

    let mut iter = process_sidecars(
        engine.parquet_handler(),
        log_root,
        checkpoint_batch.as_ref(),
        get_all_actions_schema().project(&[ADD_NAME, REMOVE_NAME, SIDECAR_NAME])?,
        None,
    )?
    .into_iter()
    .flatten();

    // Assert no batches are returned
    assert!(iter.next().is_none());

    Ok(())
}

#[rstest]
#[tokio::test]
async fn checkpoint_replay_handles_unordered_parts_and_sidecars(
    #[values(false, true)] sidecars: bool,
    #[values(
        ReadShape::AsIs,
        ReadShape::Split,
        ReadShape::Reverse,
        ReadShape::Interleave
    )]
    shape: ReadShape,
) -> Result<()> {
    // GIVEN: a two-part classic checkpoint or a V2 checkpoint referencing two sidecars, read
    // through a handler that optionally reverses or interleaves file batches.
    let (store, log_root) = new_in_memory_store();
    let engine = shaped_parquet::engine(Arc::new(SyncEngine::new_with_store(store.clone())), shape);
    let rows = [
        vec![
            r#"{"add":{"path":"a.parquet","partitionValues":{},"size":1,"modificationTime":0,"dataChange":false}}"#,
            r#"{"add":{"path":"b.parquet","partitionValues":{},"size":1,"modificationTime":0,"dataChange":false}}"#,
        ],
        vec![
            r#"{"add":{"path":"c.parquet","partitionValues":{},"size":1,"modificationTime":0,"dataChange":false}}"#,
            r#"{"add":{"path":"d.parquet","partitionValues":{},"size":1,"modificationTime":0,"dataChange":false}}"#,
        ],
    ];
    let mut parts = Vec::new();
    if sidecars {
        let mut descriptors = Vec::new();
        for (index, batch) in rows.iter().enumerate() {
            let name = format!("sidecar{index}.parquet");
            let meta =
                add_sidecar_to_store(&store, parse_json_batch(batch.clone().into()), &name).await?;
            descriptors.push((name, meta.size));
        }
        let checkpoint = "00000000000000000001.checkpoint.parquet";
        let descriptors = descriptors
            .iter()
            .map(|(name, size)| (name.as_str(), *size))
            .collect();
        add_checkpoint_to_store(
            &store,
            sidecar_batch_with_given_paths_and_sizes(descriptors, get_all_actions_schema().clone()),
            checkpoint,
        )
        .await?;
        let size = get_file_size(&store, &format!("_delta_log/{checkpoint}")).await;
        parts.push(create_log_path_with_size(
            log_root
                .join(checkpoint)
                .map_err(KernelError::from)?
                .as_str(),
            size,
        ));
    } else {
        for (index, batch) in rows.iter().enumerate() {
            let checkpoint = multipart_checkpoint_name(1, index as u32 + 1, 2);
            add_checkpoint_to_store(&store, parse_json_batch(batch.clone().into()), &checkpoint)
                .await?;
            let size = get_file_size(&store, &format!("_delta_log/{checkpoint}")).await;
            parts.push(create_log_path_with_size(
                log_root
                    .join(&checkpoint)
                    .map_err(KernelError::from)?
                    .as_str(),
                size,
            ));
        }
    }

    // WHEN: checkpoint actions are replayed into scan metadata.
    let segment = LogSegment::try_new(
        LogSegmentFiles {
            checkpoint_parts: parts,
            latest_commit_file: Some(create_log_path("file:///00000000000000000001.json")),
            ..Default::default()
        },
        log_root,
        None,
        None,
    )?;
    let actions = segment.read_actions_with_projected_checkpoint_actions(
        &engine,
        COMMIT_READ_SCHEMA.clone(),
        CHECKPOINT_READ_SCHEMA.clone(),
        CheckpointReadOptions::default(),
        true,
    )?;
    let state = Arc::new(get_simple_state_info(
        schema_ref! { nullable "value": INTEGER },
        vec![],
    )?);
    let (scan, _) = scan_action_iter(
        &engine,
        actions.actions,
        state,
        actions.checkpoint_info,
        ScanStatsOptions::default(),
        ScanPartitionValuesOptions::default(),
    )?;
    let mut paths = Vec::new();
    for result in scan {
        result?.visit_scan_files(&mut paths, |paths, file| paths.push(file.path))?;
    }

    // THEN: every active file is recovered regardless of part/sidecar ordering or interleaving.
    paths.sort();
    assert_eq!(paths, ["a.parquet", "b.parquet", "c.parquet", "d.parquet"]);
    Ok(())
}

#[tokio::test]
async fn test_checkpoint_batch_with_sidecars_returns_sidecar_batches() -> KernelResult<()> {
    let (store, log_root) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let read_schema = get_all_actions_schema().project(&[ADD_NAME, REMOVE_NAME, SIDECAR_NAME])?;

    let sidecar1_size = add_sidecar_to_store(
        &store,
        add_batch_simple(read_schema.clone()),
        "sidecarfile1.parquet",
    )
    .await?
    .size;

    let sidecar2_size = add_sidecar_to_store(
        &store,
        add_batch_with_remove(read_schema.clone()),
        "sidecarfile2.parquet",
    )
    .await?
    .size;

    let checkpoint_batch = sidecar_batch_with_given_paths_and_sizes(
        vec![
            ("sidecarfile1.parquet", sidecar1_size),
            ("sidecarfile2.parquet", sidecar2_size),
        ],
        read_schema.clone(),
    );

    let mut iter = process_sidecars(
        engine.parquet_handler(),
        log_root,
        checkpoint_batch.as_ref(),
        read_schema.clone(),
        None,
    )?
    .into_iter()
    .flatten();

    // Assert the correctness of batches returned
    assert_batch_matches(iter.next().unwrap()?, add_batch_simple(read_schema.clone()));
    assert_batch_matches(iter.next().unwrap()?, add_batch_with_remove(read_schema));
    assert!(iter.next().is_none());

    Ok(())
}

#[test]
fn test_checkpoint_batch_with_sidecar_files_that_do_not_exist() -> KernelResult<()> {
    let (store, log_root) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());

    let checkpoint_batch = sidecar_batch_with_given_paths(
        vec!["sidecarfile1.parquet", "sidecarfile2.parquet"],
        get_all_actions_schema().clone(),
    );

    let mut iter = process_sidecars(
        engine.parquet_handler(),
        log_root,
        checkpoint_batch.as_ref(),
        get_all_actions_schema().project(&[ADD_NAME, REMOVE_NAME, SIDECAR_NAME])?,
        None,
    )?
    .into_iter()
    .flatten();

    // Assert that an error is returned when trying to read sidecar files that do not exist
    let err = iter.next().unwrap();
    assert_result_error_with_message(
        err,
        "File not found: _delta_log/_sidecars/sidecarfile1.parquet",
    );

    Ok(())
}

#[tokio::test]
async fn test_reading_sidecar_files_with_predicate() -> KernelResult<()> {
    let (store, log_root) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let read_schema = get_all_actions_schema().project(&[ADD_NAME, REMOVE_NAME, SIDECAR_NAME])?;

    // Add a sidecar file with only add actions
    let sidecar_size = add_sidecar_to_store(
        &store,
        add_batch_simple(read_schema.clone()),
        "sidecarfile1.parquet",
    )
    .await?
    .size;

    let checkpoint_batch = sidecar_batch_with_given_paths_and_sizes(
        vec![("sidecarfile1.parquet", sidecar_size)],
        read_schema.clone(),
    );

    // Filter out sidecar files that do not contain remove actions
    let remove_predicate: LazyLock<Option<PredicateRef>> =
        LazyLock::new(|| Some(Arc::new(col!(REMOVE_NAME, "path").is_not_null())));

    let mut iter = process_sidecars(
        engine.parquet_handler(),
        log_root,
        checkpoint_batch.as_ref(),
        read_schema.clone(),
        remove_predicate.clone(),
    )?
    .into_iter()
    .flatten();

    // As the sidecar batch contains only add actions, the batch should be filtered out
    assert!(iter.next().is_none());

    Ok(())
}

#[tokio::test]
async fn test_create_checkpoint_stream_returns_checkpoint_batches_as_is_if_schema_has_no_file_actions()
-> KernelResult<()> {
    let (store, log_root) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    add_checkpoint_to_store(
        &store,
        // Create a checkpoint batch with sidecar actions to verify that the sidecar actions are
        // not read.
        sidecar_batch_with_given_paths(vec!["sidecar1.parquet"], get_commit_schema().clone()),
        "00000000000000000001.checkpoint.parquet",
    )
    .await?;

    let checkpoint_one_file = log_root
        .join("00000000000000000001.checkpoint.parquet")?
        .to_string();

    let v2_checkpoint_read_schema = LOG_METADATA_SCHEMA.clone();

    let log_segment = LogSegment::try_new(
        LogSegmentFiles {
            checkpoint_parts: vec![create_log_path(&checkpoint_one_file)],
            latest_commit_file: Some(create_log_path("file:///00000000000000000001.json")),
            ..Default::default()
        },
        log_root,
        None,
        None,
    )?;
    let checkpoint_result = log_segment.create_checkpoint_stream(
        &engine,
        v2_checkpoint_read_schema.clone(),
        CheckpointReadOptions::default(),
    )?;
    let mut iter = checkpoint_result.actions;

    // Assert that the first batch returned is from reading checkpoint file 1
    let ActionsBatch {
        actions: first_batch,
        is_log_batch,
    } = iter.next().unwrap()?;
    assert!(!is_log_batch);
    assert_batch_matches(
        first_batch,
        sidecar_batch_with_given_paths(vec!["sidecar1.parquet"], v2_checkpoint_read_schema),
    );
    assert!(iter.next().is_none());

    Ok(())
}

#[tokio::test]
async fn test_create_checkpoint_stream_returns_checkpoint_batches_if_checkpoint_is_multi_part()
-> KernelResult<()> {
    let (store, log_root) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());

    // Multi-part checkpoints should never contain sidecar actions.
    // This test intentionally includes batches with sidecar actions in multi-part checkpoints
    // to verify that the reader does not process them. Instead, the reader should short-circuit
    // and return the checkpoint batches as-is when encountering a multi-part checkpoint.
    // Note: This is a test-only scenario; real tables should never have multi-part
    // checkpoints with sidecar actions.
    let checkpoint_part_1 = "00000000000000000001.checkpoint.0000000001.0000000002.parquet";
    let checkpoint_part_2 = "00000000000000000001.checkpoint.0000000002.0000000002.parquet";

    add_checkpoint_to_store(
        &store,
        sidecar_batch_with_given_paths(vec!["sidecar1.parquet"], get_all_actions_schema().clone()),
        checkpoint_part_1,
    )
    .await?;
    add_checkpoint_to_store(
        &store,
        sidecar_batch_with_given_paths(vec!["sidecar2.parquet"], get_all_actions_schema().clone()),
        checkpoint_part_2,
    )
    .await?;

    let cp1_size = get_file_size(&store, &format!("_delta_log/{checkpoint_part_1}")).await;
    let cp2_size = get_file_size(&store, &format!("_delta_log/{checkpoint_part_2}")).await;

    let checkpoint_one_file = log_root.join(checkpoint_part_1)?.to_string();
    let checkpoint_two_file = log_root.join(checkpoint_part_2)?.to_string();

    let v2_checkpoint_read_schema = CHECKPOINT_READ_SCHEMA.clone();

    let log_segment = LogSegment::try_new(
        LogSegmentFiles {
            checkpoint_parts: vec![
                create_log_path_with_size(&checkpoint_one_file, cp1_size),
                create_log_path_with_size(&checkpoint_two_file, cp2_size),
            ],
            latest_commit_file: Some(create_log_path("file:///00000000000000000001.json")),
            ..Default::default()
        },
        log_root,
        None,
        None,
    )?;
    let checkpoint_result = log_segment.create_checkpoint_stream(
        &engine,
        v2_checkpoint_read_schema.clone(),
        CheckpointReadOptions::default(),
    )?;
    let mut iter = checkpoint_result.actions;

    // Assert the correctness of batches returned
    for expected_sidecar in ["sidecar1.parquet", "sidecar2.parquet"].iter() {
        let ActionsBatch {
            actions: batch,
            is_log_batch,
        } = iter.next().unwrap()?;
        assert!(!is_log_batch);
        assert_batch_matches(
            batch,
            sidecar_batch_with_given_paths(
                vec![expected_sidecar],
                v2_checkpoint_read_schema.clone(),
            ),
        );
    }
    assert!(iter.next().is_none());

    Ok(())
}

#[tokio::test]
async fn test_create_checkpoint_stream_reads_parquet_checkpoint_batch_without_sidecars()
-> KernelResult<()> {
    let (store, log_root) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());

    add_checkpoint_to_store(
        &store,
        add_batch_simple(get_commit_schema().clone()),
        "00000000000000000001.checkpoint.parquet",
    )
    .await?;

    let checkpoint_one_file = log_root
        .join("00000000000000000001.checkpoint.parquet")?
        .to_string();

    // Get the actual file size for proper footer reading
    let checkpoint_size =
        get_file_size(&store, "_delta_log/00000000000000000001.checkpoint.parquet").await;

    let v2_checkpoint_read_schema = get_all_actions_schema().project(&[ADD_NAME, SIDECAR_NAME])?;

    let log_segment = LogSegment::try_new(
        LogSegmentFiles {
            checkpoint_parts: vec![create_log_path_with_size(
                &checkpoint_one_file,
                checkpoint_size,
            )],
            latest_commit_file: Some(create_log_path("file:///00000000000000000001.json")),
            ..Default::default()
        },
        log_root,
        None,
        None,
    )?;
    let checkpoint_result = log_segment.create_checkpoint_stream(
        &engine,
        v2_checkpoint_read_schema.clone(),
        CheckpointReadOptions::default(),
    )?;
    let mut iter = checkpoint_result.actions;

    // Assert that the first batch returned is from reading checkpoint file 1
    let ActionsBatch {
        actions: first_batch,
        is_log_batch,
    } = iter.next().unwrap()?;
    assert!(!is_log_batch);
    assert_batch_matches(first_batch, add_batch_simple(v2_checkpoint_read_schema));
    assert!(iter.next().is_none());

    Ok(())
}

#[rstest]
#[case::all_remove_part_skipped(vec![remove_only_batch(get_commit_schema().clone()) as _], 0, &[])]
// The single row group holds a live Add, so the whole batch is kept: all 4 rows are materialized
// (`add_batch_with_remove` = 1 remove + 2 adds + 1 metadata).
#[case::mixed_add_remove_part_kept(
    vec![add_batch_with_remove(get_commit_schema().clone()) as _],
    4,
    &[
        "part-00000-fae5310a-a37d-4e51-827b-c3d5516560ca-c000.snappy.parquet",
        "part-00000-fae5310a-a37d-4e51-827b-c3d5516560ca-c001.snappy.parquet",
    ],
)]
#[case::all_remove_group_skipped_adjacent_add_group_kept(
    vec![
        remove_only_batch(get_commit_schema().clone()) as _,
        adds_only_batch(get_commit_schema().clone()) as _,
    ],
    2,
    &[
        "part-00000-fae5310a-a37d-4e51-827b-c3d5516560ca-c000.snappy.parquet",
        "part-00000-fae5310a-a37d-4e51-827b-c3d5516560ca-c002.snappy.parquet",
    ],
)]
#[tokio::test]
async fn test_scan_checkpoint_read_handles_all_remove_row_groups(
    #[case] row_groups: Vec<Box<dyn EngineData>>,
    #[case] expected_rows_after_pruning: usize,
    #[case] expected_add_paths: &[&str],
    #[values(false, true)] ignore_predicate: bool,
) -> KernelResult<()> {
    let (store, log_root) = new_in_memory_store();
    let sync_engine = Arc::new(SyncEngine::new_with_store(store.clone()));
    let ignore_predicate_engine = ignore_predicate_engine(&sync_engine);
    let engine: &dyn Engine = if ignore_predicate {
        &ignore_predicate_engine
    } else {
        sync_engine.as_ref()
    };

    let checkpoint_name = "00000000000000000001.checkpoint.parquet";
    // Real checkpoints store removes with the full file-action schema; the add column is null.
    let total_rows: usize = row_groups.iter().map(|batch| batch.len()).sum();
    write_multi_row_group_parquet_to_store(
        &store,
        row_groups,
        &format!("_delta_log/{checkpoint_name}"),
    )
    .await?;

    let checkpoint_file = log_root.join(checkpoint_name)?.to_string();
    let checkpoint_size = get_file_size(&store, &format!("_delta_log/{checkpoint_name}")).await;

    let log_segment = LogSegment::try_new(
        LogSegmentFiles {
            checkpoint_parts: vec![create_log_path_with_size(&checkpoint_file, checkpoint_size)],
            latest_commit_file: Some(create_log_path("file:///00000000000000000001.json")),
            ..Default::default()
        },
        log_root,
        None,
        None,
    )?;

    // The projected checkpoint read derives `add.path IS NOT NULL`. Engines may use it to skip
    // all-remove row groups or ignore it and return extra rows; both paths must surface the same
    // Adds.
    let (materialized_rows, add_paths) = collect_projected_adds(&log_segment, engine)?;
    let expected_materialized_rows = if ignore_predicate {
        total_rows
    } else {
        expected_rows_after_pruning
    };
    assert_eq!(materialized_rows, expected_materialized_rows);

    let mut expected: Vec<String> = expected_add_paths.iter().map(|s| s.to_string()).collect();
    expected.sort();
    assert_eq!(
        add_paths, expected,
        "predicate handling must surface every live Add and no others"
    );

    Ok(())
}

/// `SyncJsonHandler` ignores the checkpoint predicate, so replay must tolerate the returned remove
/// row while still surfacing the live Add.
#[tokio::test]
async fn test_scan_checkpoint_read_tolerates_unfiltered_json_rows() -> KernelResult<()> {
    let (store, log_root) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());

    let checkpoint_name =
        "00000000000000000001.checkpoint.3a0d65cd-4056-49b8-937b-95f9e3ee90e5.json";
    write_json_to_store(
        &store,
        vec![
            Action::Remove(Remove {
                path: "part-00000-fae5310a-a37d-4e51-827b-c3d5516560ca-c001.snappy.parquet".into(),
                data_change: true,
                ..Default::default()
            }),
            Action::Add(Add {
                path: "part-00000-fae5310a-a37d-4e51-827b-c3d5516560ca-c000.snappy.parquet".into(),
                data_change: true,
                ..Default::default()
            }),
        ],
        checkpoint_name,
    )
    .await?;

    let checkpoint_file = log_root.join(checkpoint_name)?.to_string();
    let log_segment = LogSegment::try_new(
        LogSegmentFiles {
            checkpoint_parts: vec![create_log_path(&checkpoint_file)],
            latest_commit_file: Some(create_log_path("file:///00000000000000000001.json")),
            ..Default::default()
        },
        log_root,
        None,
        None,
    )?;

    let (materialized_rows, add_paths) = collect_projected_adds(&log_segment, &engine)?;
    assert_eq!(
        materialized_rows, 2,
        "SyncJsonHandler should return the unfiltered checkpoint rows"
    );
    assert_eq!(
        add_paths,
        vec!["part-00000-fae5310a-a37d-4e51-827b-c3d5516560ca-c000.snappy.parquet".to_string()],
    );

    Ok(())
}

#[rstest]
#[case::row_group_skipping(false, 2)]
#[case::predicate_ignored(true, 5)]
#[tokio::test]
async fn test_scan_checkpoint_read_handles_all_remove_sidecar_row_groups(
    #[case] ignore_predicate: bool,
    #[case] expected_materialized_rows: usize,
) -> KernelResult<()> {
    let (store, log_root) = new_in_memory_store();
    let sync_engine = Arc::new(SyncEngine::new_with_store(store.clone()));
    let ignore_predicate_engine = ignore_predicate_engine(&sync_engine);
    let engine: &dyn Engine = if ignore_predicate {
        &ignore_predicate_engine
    } else {
        sync_engine.as_ref()
    };

    let sidecar_name = "sidecarfile.parquet";
    write_multi_row_group_parquet_to_store(
        &store,
        vec![
            remove_only_batch(get_commit_schema().clone()) as _,
            adds_only_batch(get_commit_schema().clone()) as _,
        ],
        &format!("_delta_log/_sidecars/{sidecar_name}"),
    )
    .await?;
    let sidecar_size = get_file_size(&store, &format!("_delta_log/_sidecars/{sidecar_name}")).await;

    let checkpoint_name = "00000000000000000001.checkpoint.parquet";
    add_checkpoint_to_store(
        &store,
        sidecar_batch_with_given_paths_and_sizes(
            vec![(sidecar_name, sidecar_size)],
            get_all_actions_schema().clone(),
        ),
        checkpoint_name,
    )
    .await?;
    let checkpoint_file = log_root.join(checkpoint_name)?.to_string();
    let checkpoint_size = get_file_size(&store, &format!("_delta_log/{checkpoint_name}")).await;

    let log_segment = LogSegment::try_new(
        LogSegmentFiles {
            checkpoint_parts: vec![create_log_path_with_size(&checkpoint_file, checkpoint_size)],
            latest_commit_file: Some(create_log_path("file:///00000000000000000001.json")),
            ..Default::default()
        },
        log_root,
        None,
        None,
    )?;

    // Sidecar discovery reads the manifest without a predicate, so pruning its null-`add.path`
    // rows from the projected action stream cannot hide sidecar references.
    let (materialized_rows, add_paths) = collect_projected_adds(&log_segment, engine)?;
    assert_eq!(
        materialized_rows, expected_materialized_rows,
        "materialized rows must reflect whether the engine applies the predicate"
    );

    assert_eq!(
        add_paths,
        vec![
            "part-00000-fae5310a-a37d-4e51-827b-c3d5516560ca-c000.snappy.parquet".to_string(),
            "part-00000-fae5310a-a37d-4e51-827b-c3d5516560ca-c002.snappy.parquet".to_string(),
        ],
        "the kept sidecar row group must surface every live Add and no others"
    );

    Ok(())
}

#[tokio::test]
async fn test_create_checkpoint_stream_reads_json_checkpoint_batch_without_sidecars()
-> KernelResult<()> {
    let (store, log_root) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());

    let filename = "00000000000000000010.checkpoint.80a083e8-7026-4e79-81be-64bd76c43a11.json";

    write_json_to_store(
        &store,
        vec![Action::Add(Add {
            path: "fake_path_1".into(),
            data_change: true,
            ..Default::default()
        })],
        filename,
    )
    .await?;

    let checkpoint_one_file = log_root.join(filename)?.to_string();

    let v2_checkpoint_read_schema = get_all_actions_schema().project(&[ADD_NAME, SIDECAR_NAME])?;

    let log_segment = LogSegment::try_new(
        LogSegmentFiles {
            checkpoint_parts: vec![create_log_path(&checkpoint_one_file)],
            ..Default::default()
        },
        log_root,
        None,
        None,
    )?;
    let checkpoint_result = log_segment.create_checkpoint_stream(
        &engine,
        v2_checkpoint_read_schema,
        CheckpointReadOptions::default(),
    )?;
    let mut iter = checkpoint_result.actions;

    // Assert that the first batch returned is from reading checkpoint file 1
    let ActionsBatch {
        actions: first_batch,
        is_log_batch,
    } = iter.next().unwrap()?;
    assert!(!is_log_batch);
    let mut visitor = AddVisitor::default();
    visitor.visit_rows_of(&*first_batch)?;
    assert!(visitor.adds.len() == 1);
    assert!(visitor.adds[0].path == "fake_path_1");

    assert!(iter.next().is_none());

    Ok(())
}

// Tests the end-to-end process of creating a checkpoint stream.
// Verifies that:
// - The checkpoint file is read and produces batches containing references to sidecar files.
// - As sidecar references are present, the corresponding sidecar files are processed correctly.
// - Batches from both the checkpoint file and sidecar files are returned.
// - Each returned batch is correctly flagged with is_log_batch set to false
#[tokio::test]
async fn test_create_checkpoint_stream_reads_checkpoint_file_and_returns_sidecar_batches()
-> KernelResult<()> {
    let (store, log_root) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());

    // Write sidecars first so we can get their actual sizes
    let sidecar1_size = add_sidecar_to_store(
        &store,
        add_batch_simple(COMMIT_READ_SCHEMA.clone()),
        "sidecarfile1.parquet",
    )
    .await?
    .size;

    let sidecar2_size = add_sidecar_to_store(
        &store,
        add_batch_with_remove(COMMIT_READ_SCHEMA.clone()),
        "sidecarfile2.parquet",
    )
    .await?
    .size;

    // Now create checkpoint with correct sidecar sizes
    add_checkpoint_to_store(
        &store,
        sidecar_batch_with_given_paths_and_sizes(
            vec![
                ("sidecarfile1.parquet", sidecar1_size),
                ("sidecarfile2.parquet", sidecar2_size),
            ],
            get_all_actions_schema().clone(),
        ),
        "00000000000000000001.checkpoint.parquet",
    )
    .await?;

    let checkpoint_file_path = log_root
        .join("00000000000000000001.checkpoint.parquet")?
        .to_string();

    // Get the actual file size for proper footer reading
    let checkpoint_size =
        get_file_size(&store, "_delta_log/00000000000000000001.checkpoint.parquet").await;

    // Sidecar batches now use the same schema as checkpoint (including sidecar column)
    let v2_checkpoint_read_schema = get_all_actions_schema().project(&[ADD_NAME, SIDECAR_NAME])?;

    let log_segment = LogSegment::try_new(
        LogSegmentFiles {
            checkpoint_parts: vec![create_log_path_with_size(
                &checkpoint_file_path,
                checkpoint_size,
            )],
            latest_commit_file: Some(create_log_path("file:///00000000000000000001.json")),
            ..Default::default()
        },
        log_root,
        None,
        None,
    )?;
    let checkpoint_result = log_segment.create_checkpoint_stream(
        &engine,
        v2_checkpoint_read_schema.clone(),
        CheckpointReadOptions::default(),
    )?;
    let mut iter = checkpoint_result.actions;

    // Assert that the first batch returned is from reading checkpoint file 1
    let ActionsBatch {
        actions: first_batch,
        is_log_batch,
    } = iter.next().unwrap()?;
    assert!(!is_log_batch);
    // TODO: per contract this batch is not required to have sidecars, but leaving this test in to
    // verify no behavior change.
    assert_batch_matches(
        first_batch,
        sidecar_batch_with_given_paths_and_sizes(
            vec![
                ("sidecarfile1.parquet", sidecar1_size),
                ("sidecarfile2.parquet", sidecar2_size),
            ],
            get_all_actions_schema().project(&[ADD_NAME, SIDECAR_NAME])?,
        ),
    );
    // Assert that the second batch returned is from reading sidecarfile1
    let ActionsBatch {
        actions: second_batch,
        is_log_batch,
    } = iter.next().unwrap()?;
    assert!(!is_log_batch);
    assert_batch_matches(
        second_batch,
        add_batch_simple(v2_checkpoint_read_schema.clone()),
    );

    // Assert that the second batch returned is from reading sidecarfile2
    let ActionsBatch {
        actions: third_batch,
        is_log_batch,
    } = iter.next().unwrap()?;
    assert!(!is_log_batch);
    assert_batch_matches(
        third_batch,
        add_batch_with_remove(v2_checkpoint_read_schema),
    );

    assert!(iter.next().is_none());

    Ok(())
}

#[derive(Default)]
struct LogSegmentConfig<'a> {
    published_commit_versions: &'a [u64],
    staged_commit_versions: &'a [u64],
    compaction_versions: &'a [(u64, u64)],
    checkpoint_version: Option<u64>,
    version_to_load: Option<u64>,
}

async fn create_segment_for(segment: LogSegmentConfig<'_>) -> LogSegment {
    let mut paths: Vec<Path> = segment
        .published_commit_versions
        .iter()
        .map(|version| delta_path_for_version(*version, "json"))
        .chain(
            segment
                .compaction_versions
                .iter()
                .map(|(start, end)| compacted_log_path_for_versions(*start, *end, "json")),
        )
        .collect();
    if let Some(version) = segment.checkpoint_version {
        paths.push(delta_path_for_version(
            version,
            "checkpoint.3a0d65cd-4056-49b8-937b-95f9e3ee90e5.json",
        ));
    }
    let (storage, log_root) = build_log_with_paths_and_checkpoint(&paths, None).await;
    let staged_commits_log_tail = staged_commit_log_paths(segment.staged_commit_versions);
    LogSegment::for_snapshot_impl(
        storage.as_ref(),
        log_root.clone(),
        staged_commits_log_tail,
        None,
        segment.version_to_load,
    )
    .unwrap()
}

#[tokio::test]
async fn test_list_log_files_with_version() -> KernelResult<()> {
    let (storage, log_root) = build_log_with_paths_and_checkpoint(
        &[
            delta_path_for_version(0, "json"),
            delta_path_for_version(0, "crc"),
            delta_path_for_version(1, "json"),
            delta_path_for_version(1, "crc"),
            delta_path_for_version(2, "json"),
        ],
        None,
    )
    .await;
    let result = LogSegmentFiles::list(
        storage.as_ref(),
        &log_root,
        vec![], // log_tail
        Some(0),
        None,
    )?;
    let latest_crc = result.latest_crc_file.unwrap();
    assert_eq!(
        latest_crc.location.location.path(),
        "/_delta_log/00000000000000000001.crc".to_string()
    );
    assert_eq!(latest_crc.version, 1);
    assert_eq!(latest_crc.filename, "00000000000000000001.crc".to_string());
    assert_eq!(latest_crc.extension, "crc".to_string());
    assert_eq!(latest_crc.file_type, LogPathFileType::Crc);
    Ok(())
}

#[rstest]
#[case::simple(&[0, 1, 2], &[(1, 2)], None, None, &[0, 1, 2], &[(1, 2)])]
#[case::in_version_range(&[0, 1, 2, 3], &[(1, 2)], None, Some(2), &[0, 1, 2], &[(1, 2)])]
#[case::out_of_version_range(&[0, 1, 2, 3, 4], &[(1, 3)], None, Some(2), &[0, 1, 2], &[])]
#[case::multiple_compactions(
    &[0, 1, 2, 3, 4, 5], &[(1, 2), (3, 5)], None, None,
    &[0, 1, 2, 3, 4, 5], &[(1, 2), (3, 5)],
)]
#[case::one_compaction_out_of_range(
    &[0, 1, 2, 3, 4, 5], &[(1, 2), (3, 5)], None, Some(4),
    &[0, 1, 2, 3, 4], &[(1, 2)],
)]
#[case::with_checkpoint(&[0, 1, 2, 4, 5], &[(1, 2), (4, 5)], Some(3), None, &[4, 5], &[(4, 5)])]
#[case::before_checkpoint(&[0, 1, 2, 4, 5], &[(1, 2)], Some(3), None, &[4, 5], &[])]
#[case::starting_at_checkpoint(&[0, 1, 2, 4, 5], &[(3, 5)], Some(3), None, &[4, 5], &[])]
#[tokio::test]
async fn test_compaction_listing(
    #[case] commit_versions: &[Version],
    #[case] compaction_versions: &[(Version, Version)],
    #[case] checkpoint_version: Option<Version>,
    #[case] version_to_load: Option<Version>,
    #[case] expected_commits: &[Version],
    #[case] expected_compactions: &[(Version, Version)],
) {
    let log_segment = create_segment_for(LogSegmentConfig {
        published_commit_versions: commit_versions,
        compaction_versions,
        checkpoint_version,
        version_to_load,
        ..Default::default()
    })
    .await;

    assert!(
        log_segment
            .listed
            .ascending_commit_files
            .iter()
            .all(|file| file.is_commit())
    );
    assert_eq!(extract_commit_versions(&log_segment), expected_commits);
    assert_eq!(
        extract_compaction_ranges(&log_segment),
        expected_compactions
    );
}

#[rstest]
#[case::before_checkpoint(Some(10), 3, 8, false)]
#[case::ending_at_checkpoint(Some(10), 3, 10, false)]
#[case::starting_at_checkpoint(Some(10), 10, 12, false)]
#[case::spanning_checkpoint(Some(10), 5, 12, false)]
#[case::after_checkpoint(Some(10), 11, 12, true)]
#[case::after_checkpoint_past_end_version(Some(10), 11, 13, false)]
#[case::no_checkpoint(None, 0, 8, true)]
fn try_new_keeps_compactions_after_checkpoint_through_end_version(
    #[case] checkpoint: Option<Version>,
    #[case] lo: Version,
    #[case] hi: Version,
    #[case] expect_kept: bool,
) {
    let table_root = Url::parse("file:///test_table/").unwrap();
    let log_root = table_root.join("_delta_log/").unwrap();
    let first_commit = checkpoint.map_or(0, |cp| cp + 1);
    let commit_files = commits(&table_root, first_commit..=12);
    let log_segment = LogSegment::try_new(
        LogSegmentFiles {
            checkpoint_parts: checkpoint
                .map(|cp| classic_checkpoint(&table_root, cp))
                .into_iter()
                .collect(),
            latest_commit_file: commit_files.last().cloned(),
            ascending_commit_files: commit_files,
            ascending_compaction_files: vec![compaction(&table_root, lo, hi)],
            ..Default::default()
        },
        log_root,
        Some(12),
        None,
    )
    .unwrap();
    let expected = if expect_kept { vec![(lo, hi)] } else { vec![] };
    assert_eq!(extract_compaction_ranges(&log_segment), expected);
}

enum ExpectedFile {
    Commit(Version),
    Compaction(Version, Version),
}

#[rstest]
#[case::originals(&[0, 1, 2, 3], &[], 3,
    &[ExpectedFile::Commit(3), ExpectedFile::Commit(2), ExpectedFile::Commit(1), ExpectedFile::Commit(0)])]
#[case::compaction_only(&[], &[(0, 3)], 3, &[ExpectedFile::Compaction(0, 3)])]
#[case::mixed(&[0, 3], &[(1, 2)], 3,
    &[ExpectedFile::Commit(3), ExpectedFile::Compaction(1, 2), ExpectedFile::Commit(0)])]
#[case::prefer_compaction(&[0, 1, 2, 3], &[(0, 3)], 3, &[ExpectedFile::Compaction(0, 3)])]
#[case::overlapping_compactions(&[0, 1, 2, 3, 4, 5], &[(0, 3), (2, 5)], 5,
    &[ExpectedFile::Commit(5), ExpectedFile::Commit(4), ExpectedFile::Compaction(0, 3)])]
#[case::greedy_dead_end(&[], &[(0, 2), (0, 3), (3, 5)], 5,
    &[ExpectedFile::Compaction(3, 5), ExpectedFile::Compaction(0, 2)])]
#[case::original_avoids_dead_end(&[0], &[(0, 2), (1, 4)], 4,
    &[ExpectedFile::Compaction(1, 4), ExpectedFile::Commit(0)])]
fn try_new_selects_complete_cover_and_preserves_original_guards(
    #[case] originals: &[Version],
    #[case] compactions: &[(Version, Version)],
    #[case] end: Version,
    #[case] expected: &[ExpectedFile],
) {
    // GIVEN: original commits and compaction commits that together cover the requested range.
    let root = Url::parse("memory:///_delta_log/").unwrap();
    let commits: Vec<_> = originals
        .iter()
        .map(|version| create_log_path(&format!("{root}{version:020}.json")))
        .collect();
    // WHEN: constructing a segment from the supplied inventory.
    let segment = LogSegment::try_new(
        LogSegmentFiles {
            latest_commit_file: commits.last().cloned(),
            ascending_commit_files: commits.clone(),
            ascending_compaction_files: compactions
                .iter()
                .map(|(lo, hi)| create_log_path(&format!("{root}{lo:020}.{hi:020}.compacted.json")))
                .collect(),
            ..Default::default()
        },
        root.clone(),
        Some(end),
        None,
    )
    .unwrap();
    // THEN: retain all candidates and select a complete, non-overlapping replay cover.
    assert_eq!(segment.listed.ascending_commit_files, commits);
    assert_eq!(extract_compaction_ranges(&segment), compactions);
    assert_eq!(
        segment
            .find_commit_cover()
            .into_iter()
            .map(|file| file.location)
            .collect_vec(),
        expected_cover_locations(&root, expected),
    );
    // THEN: operations requiring original commits succeed only when all of them are retained.
    if originals.len() == (end + 1) as usize {
        segment.require_original_commits().unwrap();
    } else {
        let no_io = CountingEngine::new_no_io(Arc::new(SyncEngine::new()));
        assert!(matches!(
            segment.read_commit_actions(&no_io, LOG_METADATA_SCHEMA.clone()),
            Err(KernelError::OriginalCommitsUnavailable { .. }),
        ));
    }
}

#[rstest]
#[case::absent(None, true)]
#[case::checkpoint_original(Some(1), true)]
#[case::target_original(Some(3), true)]
#[case::before_checkpoint(Some(0), false)]
#[case::unretained_original(Some(2), false)]
#[case::after_target(Some(4), false)]
fn compacted_hint_normalizes_only_valid_latest_commits(
    #[case] latest_version: Option<Version>,
    #[case] valid: bool,
) {
    // Given a checkpoint at 1, compaction [2,3], and an optional latest-commit pointer.
    let log_root = Url::parse("memory:///_delta_log/").unwrap();
    let path = |name: String| create_log_path(log_root.join(&name).unwrap().as_str());
    // When constructing the hinted segment.
    let result = LogSegment::try_new(
        LogSegmentFiles {
            checkpoint_parts: vec![path(format!("{:020}.checkpoint.parquet", 1))],
            ascending_compaction_files: vec![path(format!("{:020}.{:020}.compacted.json", 2, 3))],
            latest_commit_file: latest_version.map(|v| path(format!("{v:020}.json"))),
            ..Default::default()
        },
        log_root.clone(),
        Some(3),
        None,
    );
    // Then only an absent, checkpoint-version, or target-version pointer is accepted.
    if valid {
        let segment = result.unwrap();
        assert_eq!(
            segment.listed.latest_commit_file.map(|p| p.version),
            latest_version.filter(|v| *v == 3)
        );
    } else {
        assert_result_error_with_message(result, "latest_commit_file version");
    }
}

// Cases specify original commit versions, compaction commit ranges, checkpoint version, target
// version, and the expected cover (newest first).
#[rstest]
#[case::one_compaction(
    &[0, 1, 2],
    &[(1, 2)],
    None,
    None,
    &[ExpectedFile::Compaction(1, 2), ExpectedFile::Commit(0)],
)]
#[case::in_version_range(
    &[0, 1, 2, 3],
    &[(1, 2)],
    None,
    Some(2),
    &[ExpectedFile::Compaction(1, 2), ExpectedFile::Commit(0)],
)]
#[case::out_of_version_range(
    &[0, 1, 2, 3, 4],
    &[(1, 3)],
    None,
    Some(2),
    &[
        ExpectedFile::Commit(2),
        ExpectedFile::Commit(1),
        ExpectedFile::Commit(0),
    ],
)]
#[case::compaction_does_not_advance_listed_version(
    &[0, 1, 2],
    &[(0, 3)],
    None,
    None,
    &[ExpectedFile::Commit(2), ExpectedFile::Commit(1), ExpectedFile::Commit(0)],
)]
#[case::multi_compaction(
    &[0, 1, 2, 3, 4, 5],
    &[(1, 2), (3, 5)],
    None,
    None,
    &[
        ExpectedFile::Compaction(3, 5),
        ExpectedFile::Compaction(1, 2),
        ExpectedFile::Commit(0),
    ],
)]
#[case::multi_compaction_one_out_of_range(
    &[0, 1, 2, 3, 4, 5],
    &[(1, 2), (3, 5)],
    None,
    Some(4),
    &[
        ExpectedFile::Commit(4),
        ExpectedFile::Commit(3),
        ExpectedFile::Compaction(1, 2),
        ExpectedFile::Commit(0),
    ],
)]
#[case::compaction_with_checkpoint(
    &[0, 1, 2, 4, 5],
    &[(1, 2), (4, 5)],
    Some(3),
    None,
    &[ExpectedFile::Compaction(4, 5)],
)]
#[case::too_early_with_checkpoint(
    &[0, 1, 2, 4, 5],
    &[(1, 2)],
    Some(3),
    None,
    &[ExpectedFile::Commit(5), ExpectedFile::Commit(4)],
)]
#[case::starts_at_checkpoint(
    &[0, 1, 2, 4, 5],
    &[(3, 5)],
    Some(3),
    None,
    &[ExpectedFile::Commit(5), ExpectedFile::Commit(4)],
)]
#[case::wider_range(
    &Vec::from_iter(0..20),
    &[(0, 5), (0, 10), (5, 10), (13, 19)],
    None,
    None,
    &[
        ExpectedFile::Compaction(13, 19),
        ExpectedFile::Commit(12),
        ExpectedFile::Commit(11),
        ExpectedFile::Compaction(0, 10),
    ],
)]
#[case::no_compactions(
    &Vec::from_iter(0..4),
    &[],
    None,
    None,
    &[
        ExpectedFile::Commit(3),
        ExpectedFile::Commit(2),
        ExpectedFile::Commit(1),
        ExpectedFile::Commit(0),
    ],
)]
#[case::minimal_overlap(
    &Vec::from_iter(0..6),
    &[(0, 2), (2, 5)],
    None,
    None,
    &[
        ExpectedFile::Commit(5),
        ExpectedFile::Commit(4),
        ExpectedFile::Commit(3),
        ExpectedFile::Compaction(0, 2),
    ],
)]
#[tokio::test]
async fn test_commit_cover(
    #[case] commit_versions: &[u64],
    #[case] compaction_versions: &[(u64, u64)],
    #[case] checkpoint_version: Option<u64>,
    #[case] version_to_load: Option<u64>,
    #[case] expected_files: &[ExpectedFile],
) {
    // Given a complete original-commit inventory and optional compaction commits/checkpoint.
    let log_segment = create_segment_for(LogSegmentConfig {
        published_commit_versions: commit_versions,
        compaction_versions,
        checkpoint_version,
        version_to_load,
        ..Default::default()
    })
    .await;
    // When the listed inventory is passed directly to the constructor, as a hint would be.
    let hinted = LogSegment::try_new(
        log_segment.listed.clone(),
        log_segment.log_root.clone(),
        Some(log_segment.end_version),
        log_segment.last_checkpoint_metadata.clone(),
    )
    .unwrap();
    // Then listing and direct construction produce the same segment and selected files.
    assert_eq!(hinted, log_segment);
    for segment in [&log_segment, &hinted] {
        assert_eq!(
            segment
                .find_commit_cover()
                .into_iter()
                .map(|f| f.location)
                .collect_vec(),
            expected_cover_locations(&segment.log_root, expected_files)
        );
    }
}

/// The locations of `expected_files` under `log_root`.
// Our test-utils include "_delta_log" in the path, which is already in `log_root`, so we don't use
// them. TODO: Unify this
fn expected_cover_locations(log_root: &Url, expected_files: &[ExpectedFile]) -> Vec<Url> {
    expected_files
        .iter()
        .map(|ef| match ef {
            ExpectedFile::Commit(version) => log_root.join(&format!("{version:020}.json")),
            ExpectedFile::Compaction(lo, hi) => {
                log_root.join(&format!("{lo:020}.{hi:020}.compacted.json"))
            }
        })
        .map(|url| url.expect("Couldn't join"))
        .collect()
}

/// The log segment holds commits `0..=end_version` and a single compaction covering `11..=20`.
/// Each case gives `end_version`, the `after` bound, and the expected cover, newest first: the
/// compaction is selected only when it starts after `after`.
#[rstest]
#[case::compaction_after_bound(20, Some(8), vec![
    ExpectedFile::Compaction(11, 20), ExpectedFile::Commit(10), ExpectedFile::Commit(9),
])]
#[case::bound_just_before_compaction_start(20, Some(10), vec![ExpectedFile::Compaction(11, 20)])]
#[case::bound_at_compaction_start(20, Some(11), (12..=20).rev().map(ExpectedFile::Commit).collect())]
#[case::compaction_spans_bound(20, Some(15), (16..=20).rev().map(ExpectedFile::Commit).collect())]
#[case::compaction_after_bound_with_later_commits(22, Some(5),
    [ExpectedFile::Commit(22), ExpectedFile::Commit(21), ExpectedFile::Compaction(11, 20)]
        .into_iter()
        .chain((6..=10).rev().map(ExpectedFile::Commit))
        .collect()
)]
#[case::compaction_spans_bound_with_later_commits(30, Some(15),
    (16..=30).rev().map(ExpectedFile::Commit).collect())]
#[case::no_bound(20, None,
    iter::once(ExpectedFile::Compaction(11, 20))
        .chain((0..=10).rev().map(ExpectedFile::Commit))
        .collect()
)]
fn commit_cover_after_excludes_compaction_starting_at_or_before_bound(
    #[case] end_version: Version,
    #[case] after: Option<Version>,
    #[case] expected_files: Vec<ExpectedFile>,
) {
    let log_root = Url::parse("memory:///_delta_log/").unwrap();
    let log_path = |name: String| create_log_path(log_root.join(&name).unwrap().as_str());
    let commits = (0..=end_version)
        .map(|v| log_path(format!("{v:020}.json")))
        .collect_vec();
    let log_segment = LogSegment::try_new(
        LogSegmentFiles {
            latest_commit_file: commits.last().cloned(),
            max_published_version: Some(end_version),
            ascending_commit_files: commits,
            ascending_compaction_files: vec![log_path(format!(
                "{:020}.{:020}.compacted.json",
                11, 20
            ))],
            ..Default::default()
        },
        log_root.clone(),
        Some(end_version),
        None,
    )
    .unwrap();

    let cover = log_segment.find_commit_cover_after(after);
    assert_eq!(
        cover.into_iter().map(|f| f.location).collect_vec(),
        expected_cover_locations(&log_root, &expected_files)
    );
}

#[rstest]
#[case::replaces_spanning_compaction_with_commits(
    (None, 4),
    &[2],
    &[
        ExpectedFile::Commit(4),
        ExpectedFile::Commit(3),
        ExpectedFile::Commit(2),
        ExpectedFile::Compaction(0, 1),
    ]
)]
#[case::spanning_compaction_end(
    (None, 4),
    &[1],
    &[
        ExpectedFile::Commit(4),
        ExpectedFile::Compaction(2, 3),
        ExpectedFile::Commit(1),
        ExpectedFile::Commit(0),
    ]
)]
#[case::no_compaction_spans_version(
    (None, 4),
    &[4],
    &[ExpectedFile::Commit(4), ExpectedFile::Compaction(2, 3), ExpectedFile::Compaction(0, 1)]
)]
#[case::compactions_spanning_either_version(
    (None, 4),
    &[0, 3],
    &[
        ExpectedFile::Commit(4),
        ExpectedFile::Commit(3),
        ExpectedFile::Commit(2),
        ExpectedFile::Commit(1),
        ExpectedFile::Commit(0),
    ]
)]
#[case::oldest_exclusive_drops_files_at_or_below_it(
    (Some(1), 4),
    &[],
    &[ExpectedFile::Commit(4), ExpectedFile::Compaction(2, 3)]
)]
#[case::newest_inclusive_drops_compaction_past_it(
    (None, 2),
    &[],
    &[ExpectedFile::Commit(2), ExpectedFile::Compaction(0, 1)]
)]
#[case::compaction_ending_at_newest_inclusive(
    (None, 3),
    &[],
    &[ExpectedFile::Compaction(2, 3), ExpectedFile::Compaction(0, 1)]
)]
#[case::oldest_exclusive_inside_compaction(
    (Some(0), 4),
    &[],
    &[ExpectedFile::Commit(4), ExpectedFile::Compaction(2, 3), ExpectedFile::Commit(1)]
)]
#[case::oldest_exclusive_at_compaction_start(
    (Some(2), 4),
    &[],
    &[ExpectedFile::Commit(4), ExpectedFile::Commit(3)]
)]
#[case::required_delta_outside_range_is_ignored(
    (Some(1), 4),
    &[1],
    &[ExpectedFile::Commit(4), ExpectedFile::Compaction(2, 3)]
)]
#[case::empty_range((Some(4), 4), &[], &[])]
#[tokio::test]
async fn commit_cover_in_range_reads_required_commits_as_their_own_files(
    #[case] (oldest_exclusive, newest_inclusive): (Option<Version>, Version),
    #[case] required_commits: &[Version],
    #[case] expected_files: &[ExpectedFile],
) {
    let mut log_segment = create_segment_for(LogSegmentConfig {
        published_commit_versions: &[0, 1, 2, 3, 4],
        ..Default::default()
    })
    .await;
    let compaction = |lo: Version, hi: Version| {
        let location = log_segment
            .log_root
            .join(&format!("{lo:020}.{hi:020}.compacted.json"))
            .unwrap();
        ParsedLogPath::new(FileMeta::new(location, 0, 100)).unwrap()
    };
    let compactions = vec![compaction(0, 1), compaction(2, 3)];
    log_segment.listed.ascending_compaction_files = compactions;

    let cover = log_segment
        .find_commit_cover_paths_in_range(oldest_exclusive, newest_inclusive, required_commits)
        .into_iter()
        .map(|path| path.location.location.clone())
        .collect_vec();
    assert_eq!(
        cover,
        expected_cover_locations(&log_segment.log_root, expected_files)
    );
}

#[tokio::test]
async fn test_commit_cover_zero_byte_compaction_uses_commits() {
    let store = Arc::new(InMemory::new());

    let commit_data = bytes::Bytes::from("kernel-data");
    for v in 0..=4u64 {
        let path = delta_path_for_version(v, "json");
        store
            .put(&path, commit_data.clone().into())
            .await
            .expect("put commit");
    }
    // Write a 0-byte compaction file covering v0-v4
    let compaction_path = compacted_log_path_for_versions(0, 4, "json");
    store
        .put(&compaction_path, bytes::Bytes::new().into())
        .await
        .expect("put empty compaction");

    let engine = SyncEngine::new_with_store(store);
    let table_root = Url::parse("memory:///").expect("valid url");
    let log_root = table_root.join("_delta_log/").unwrap();

    let log_segment = LogSegment::for_snapshot_impl(
        engine.storage_handler().as_ref(),
        log_root.clone(),
        vec![],
        None,
        None,
    )
    .unwrap();

    assert_eq!(
        log_segment.listed.ascending_compaction_files.len(),
        0,
        "0-byte compaction should have been filtered at listing time"
    );

    let cover = log_segment.find_commit_cover();
    assert_eq!(cover.len(), 5);
    for (i, file) in cover.iter().enumerate() {
        let expected_version = 4 - i as u64;
        let expected_url = log_root
            .join(&format!("{expected_version:020}.json"))
            .unwrap();
        assert_eq!(file.location, expected_url);
    }
}

#[test]
fn test_validate_listed_log_file_in_order_compaction_files() {
    let table_root = Url::parse("file:///test_table/").unwrap();
    let log_root = table_root.join("_delta_log/").unwrap();
    let commit_files = commits(&table_root, 0..=4);
    LogSegment::try_new(
        LogSegmentFiles {
            latest_commit_file: commit_files.last().cloned(),
            ascending_commit_files: commit_files,
            ascending_compaction_files: vec![
                compaction(&table_root, 0, 4),
                compaction(&table_root, 1, 2),
            ],
            ..Default::default()
        },
        log_root,
        None,
        None,
    )
    .unwrap();
}

#[test]
fn test_validate_listed_log_file_out_of_order_compaction_files() {
    let table_root = Url::parse("file:///test_table/").unwrap();
    let log_root = table_root.join("_delta_log/").unwrap();
    let result = LogSegment::try_new(
        LogSegmentFiles {
            ascending_commit_files: commits(&table_root, [1]),
            ascending_compaction_files: vec![
                compaction(&table_root, 0, 4),
                compaction(&table_root, 0, 3),
            ],
            ..Default::default()
        },
        log_root,
        None,
        None,
    );
    assert!(matches!(result, Err(KernelError::InvalidLogSegment(_))));
}

#[test]
fn test_validate_listed_log_file_different_multipart_checkpoint_versions() {
    let log_root = Url::parse("file:///_delta_log/").unwrap();
    let result = LogSegment::try_new(
        LogSegmentFiles {
            checkpoint_parts: vec![
                create_log_path(
                    "file:///_delta_log/00000000000000000010.checkpoint.0000000001.0000000002.parquet",
                ),
                create_log_path(
                    "file:///_delta_log/00000000000000000011.checkpoint.0000000002.0000000002.parquet",
                ),
            ],
            ..Default::default()
        },
        log_root,
        None,
        None,
    );
    assert!(matches!(result, Err(KernelError::InvalidCheckpoint(_))));
}

#[rstest]
#[case::out_of_order(&[3, 1], None)]
#[case::duplicate_versions(&[1, 1], None)]
#[case::gap_before_out_of_order(&[0, 2, 1], None)]
#[case::newer_than_requested_end(&[1, 2], Some(1))]
#[case::newer_than_requested_end_with_full_prefix(&[0, 1, 2, 3], Some(2))]
fn test_validate_listed_log_file_invalid_commit_sequence(
    #[case] versions: &[Version],
    #[case] end_version: Option<Version>,
    #[values(false, true)] with_compaction: bool,
) {
    // GIVEN: an invalid original commit sequence, with or without a compaction commit candidate.
    let table_root = Url::parse("file:///test_table/").unwrap();
    let log_root = table_root.join("_delta_log/").unwrap();
    let commits = commits(&table_root, versions.iter().copied());
    // WHEN: validating the inventory against its requested target.
    let result = LogSegment::try_new(
        LogSegmentFiles {
            latest_commit_file: commits.last().cloned(),
            ascending_commit_files: commits,
            ascending_compaction_files: with_compaction
                .then(|| compaction(&table_root, 0, 1))
                .into_iter()
                .collect(),
            ..Default::default()
        },
        log_root,
        end_version,
        None,
    );
    // THEN: both paths reject the sequence, including original commits beyond an explicit target.
    assert!(matches!(&result, Err(KernelError::InvalidLogSegment(_))));
    if let Some(end_version) = end_version {
        assert_result_error_with_message(
            result,
            &format!("is newer than requested end version {end_version}"),
        );
    }
}

#[rstest]
#[case::latest(None)]
#[case::specific_version(Some(9))]
fn test_validate_empty_log_segment(#[case] end_version: Option<Version>) {
    let log_root = Url::parse("file:///_delta_log/").unwrap();
    let result = LogSegment::try_new(LogSegmentFiles::default(), log_root, end_version, None);
    assert!(matches!(result, Err(KernelError::EmptyLog)));
}

#[test]
fn test_validate_listed_log_file_cached_fields_match_location() {
    let mut commit = create_log_path("file:///_delta_log/00000000000000000000.json");
    commit.version = 1;
    let err = validate_log_path_fields(&LogSegmentFiles {
        ascending_commit_files: vec![commit.clone()],
        latest_commit_file: Some(commit),
        ..Default::default()
    })
    .unwrap_err();
    assert!(matches!(err, KernelError::InvalidLogPath(_)));
}

#[test]
fn test_validate_listed_log_file_out_of_order_commit_files() {
    let log_root = Url::parse("file:///_delta_log/").unwrap();
    assert!(
        LogSegment::try_new(
            LogSegmentFiles {
                ascending_commit_files: vec![
                    create_log_path("file:///_delta_log/00000000000000000003.json"),
                    create_log_path("file:///_delta_log/00000000000000000001.json"),
                ],
                ..Default::default()
            },
            log_root,
            None,
            None,
        )
        .is_err()
    );
}

#[test]
fn test_validate_truncated_log_segment_reports_first_missing_version() {
    let log_root = Url::parse("file:///_delta_log/").unwrap();
    let result = LogSegment::try_new(
        LogSegmentFiles {
            ascending_commit_files: vec![
                create_log_path("file:///_delta_log/00000000000000000001.json"),
                create_log_path("file:///_delta_log/00000000000000000002.json"),
            ],
            ..Default::default()
        },
        log_root,
        Some(4),
        None,
    );
    assert!(matches!(result, Err(KernelError::MissingVersion(3))));
}

#[rstest]
#[case::checkpoint_gap(1, &[3], 2)]
#[case::checkpoint_and_inter_commit_gaps(2, &[4, 6], 3)]
fn test_validate_checkpoint_commit_gap_reports_lowest_missing_version(
    #[case] checkpoint_version: Version,
    #[case] commit_versions: &[Version],
    #[case] expected: Version,
) {
    let table_root = Url::parse("file:///test_table/").unwrap();
    let log_root = table_root.join("_delta_log/").unwrap();
    let result = LogSegment::try_new(
        LogSegmentFiles {
            checkpoint_parts: vec![classic_checkpoint(&table_root, checkpoint_version)],
            ascending_commit_files: commits(&table_root, commit_versions.iter().copied()),
            ..Default::default()
        },
        log_root,
        None,
        None,
    );
    assert!(matches!(result, Err(KernelError::MissingVersion(version)) if version == expected));
}

#[test]
fn test_checkpoint_covers_gap_before_retained_commits() {
    let log_root = Url::parse("file:///_delta_log/").unwrap();
    let result = LogSegment::try_new(
        LogSegmentFiles {
            checkpoint_parts: vec![create_log_path(
                "file:///_delta_log/00000000000000000005.checkpoint.parquet",
            )],
            ascending_commit_files: vec![
                create_log_path("file:///_delta_log/00000000000000000004.json"),
                create_log_path("file:///_delta_log/00000000000000000006.json"),
                create_log_path("file:///_delta_log/00000000000000000007.json"),
            ],
            latest_commit_file: Some(create_log_path(
                "file:///_delta_log/00000000000000000007.json",
            )),
            ..Default::default()
        },
        log_root,
        None,
        None,
    )
    .unwrap();

    let versions = result
        .listed
        .ascending_commit_files
        .iter()
        .map(|commit| commit.version)
        .collect_vec();
    assert_eq!(versions, vec![6, 7]);
}

#[test]
fn test_try_new_crc_at_end_version_is_ok() {
    let log_root = Url::parse("file:///_delta_log/").unwrap();
    assert!(
        LogSegment::try_new(
            LogSegmentFiles {
                ascending_commit_files: vec![create_log_path(
                    "file:///_delta_log/00000000000000000002.json",
                )],
                latest_commit_file: Some(create_log_path(
                    "file:///_delta_log/00000000000000000002.json",
                )),
                latest_crc_file: Some(create_log_path(
                    "file:///_delta_log/00000000000000000002.crc"
                )),
                ..Default::default()
            },
            log_root,
            None,
            None,
        )
        .is_ok()
    );
}

#[test]
fn test_try_new_crc_rejects_non_crc_path() {
    let log_root = Url::parse("file:///_delta_log/").unwrap();
    let commit = create_log_path("file:///_delta_log/00000000000000000002.json");
    let err = LogSegment::try_new(
        LogSegmentFiles {
            ascending_commit_files: vec![commit.clone()],
            latest_commit_file: Some(commit.clone()),
            latest_crc_file: Some(commit),
            ..Default::default()
        },
        log_root,
        None,
        None,
    )
    .unwrap_err();
    assert!(matches!(err, KernelError::InvalidLogPath(_)));
}

#[test]
fn test_try_new_crc_newer_than_end_version_is_err() {
    let log_root = Url::parse("file:///_delta_log/").unwrap();
    assert!(
        LogSegment::try_new(
            LogSegmentFiles {
                ascending_commit_files: vec![create_log_path(
                    "file:///_delta_log/00000000000000000002.json",
                )],
                latest_commit_file: Some(create_log_path(
                    "file:///_delta_log/00000000000000000002.json",
                )),
                latest_crc_file: Some(create_log_path(
                    "file:///_delta_log/00000000000000000003.crc"
                )),
                ..Default::default()
            },
            log_root,
            None,
            None,
        )
        .is_err()
    );
}

#[test]
fn test_try_new_crc_older_than_checkpoint_is_err() {
    let log_root = Url::parse("file:///_delta_log/").unwrap();
    assert!(
        LogSegment::try_new(
            LogSegmentFiles {
                ascending_commit_files: vec![create_log_path(
                    "file:///_delta_log/00000000000000000004.json",
                )],
                latest_commit_file: Some(create_log_path(
                    "file:///_delta_log/00000000000000000004.json",
                )),
                checkpoint_parts: vec![create_log_path(
                    "file:///_delta_log/00000000000000000003.checkpoint.parquet",
                )],
                latest_crc_file: Some(create_log_path(
                    "file:///_delta_log/00000000000000000002.crc"
                )),
                ..Default::default()
            },
            log_root,
            None,
            None,
        )
        .is_err()
    );
}

#[test]
fn test_validate_listed_log_file_checkpoint_parts_contains_non_checkpoint() {
    let log_root = Url::parse("file:///_delta_log/").unwrap();
    let result = LogSegment::try_new(
        LogSegmentFiles {
            checkpoint_parts: vec![create_log_path(
                "file:///_delta_log/00000000000000000010.json",
            )],
            ..Default::default()
        },
        log_root,
        None,
        None,
    );
    assert!(matches!(result, Err(KernelError::InvalidCheckpoint(_))));
}

#[rstest]
#[case::complete(&[1, 2], 2, None)]
#[case::out_of_order(&[2, 1], 2, None)]
#[case::three_complete(&[1, 2, 3], 3, None)]
#[case::duplicate(&[1, 1], 2, Some("duplicate part number 1"))]
#[case::zero(&[0, 2], 2, Some("part number 0 is outside 1..=2"))]
#[case::above_range(&[1, 3], 2, Some("part number 3 is outside 1..=2"))]
#[case::one_part(&[1], 1, Some("must contain at least two parts"))]
fn test_validate_multipart_checkpoint_part_numbers(
    #[case] part_numbers: &[u32],
    #[case] num_parts: u32,
    #[case] expected_error: Option<&str>,
) {
    let parts = part_numbers
        .iter()
        .map(|part_num| {
            let mut part =
                create_log_path("file:///_delta_log/00000000000000000010.checkpoint.parquet");
            part.file_type = LogPathFileType::MultiPartCheckpoint {
                part_num: *part_num,
                num_parts,
            };
            part
        })
        .collect_vec();

    let result = validate_checkpoint_parts(&parts);
    match expected_error {
        Some(expected_error) => assert_result_error_with_message(result, expected_error),
        None => result.unwrap(),
    }
}

#[test]
fn test_validate_listed_log_file_multipart_checkpoint_part_count_mismatch() {
    // Two parts that agree on version but claim num_parts=3 (count mismatch: 2 != 3)
    let log_root = Url::parse("file:///_delta_log/").unwrap();
    let result = LogSegment::try_new(
        LogSegmentFiles {
            checkpoint_parts: vec![
                create_log_path(
                    "file:///_delta_log/00000000000000000010.checkpoint.0000000001.0000000003.parquet",
                ),
                create_log_path(
                    "file:///_delta_log/00000000000000000010.checkpoint.0000000002.0000000003.parquet",
                ),
            ],
            ..Default::default()
        },
        log_root,
        None,
        None,
    );
    assert!(matches!(result, Err(KernelError::InvalidCheckpoint(_))));
}

#[test]
fn test_validate_listed_log_file_single_multipart_checkpoint_num_parts_mismatch() {
    // A single checkpoint file that claims num_parts=2: the count (1) disagrees with num_parts
    let log_root = Url::parse("file:///_delta_log/").unwrap();
    let result = LogSegment::try_new(
        LogSegmentFiles {
            checkpoint_parts: vec![create_log_path(
                "file:///_delta_log/00000000000000000010.checkpoint.0000000001.0000000002.parquet",
            )],
            ..Default::default()
        },
        log_root,
        None,
        None,
    );
    assert!(matches!(result, Err(KernelError::InvalidCheckpoint(_))));
}

#[test]
fn test_validate_listed_log_file_multiple_single_part_checkpoints() {
    // Two ClassicCheckpoints at the same version: n=2 but neither is a MultiPartCheckpoint
    let log_root = Url::parse("file:///_delta_log/").unwrap();
    let result = LogSegment::try_new(
        LogSegmentFiles {
            checkpoint_parts: vec![
                create_log_path("file:///_delta_log/00000000000000000010.checkpoint.parquet"),
                create_log_path("file:///_delta_log/00000000000000000010.checkpoint.parquet"),
            ],
            ..Default::default()
        },
        log_root,
        None,
        None,
    );
    assert!(matches!(result, Err(KernelError::InvalidCheckpoint(_))));
}

#[test]
fn test_validate_listed_log_file_commit_files_contains_non_commit() {
    let log_root = Url::parse("file:///_delta_log/").unwrap();
    let result = LogSegment::try_new(
        LogSegmentFiles {
            ascending_commit_files: vec![create_log_path(
                "file:///_delta_log/00000000000000000010.checkpoint.parquet",
            )],
            ..Default::default()
        },
        log_root,
        None,
        None,
    );
    assert!(matches!(result, Err(KernelError::InvalidLogSegment(_))));
}

#[test]
fn test_validate_listed_log_file_compaction_files_contains_non_compaction() {
    let log_root = Url::parse("file:///_delta_log/").unwrap();
    let result = LogSegment::try_new(
        LogSegmentFiles {
            ascending_commit_files: vec![create_log_path(
                "file:///_delta_log/00000000000000000002.json",
            )],
            ascending_compaction_files: vec![create_log_path(
                "file:///_delta_log/00000000000000000001.json",
            )],
            ..Default::default()
        },
        log_root,
        None,
        None,
    );
    assert!(matches!(
        result,
        Err(KernelError::InvalidLogSegment(message)) if message.contains("Commit")
    ));
}

#[test]
fn test_validate_listed_log_file_compaction_start_exceeds_end() {
    // A compaction file where the start version is greater than the end version
    let log_root = Url::parse("file:///_delta_log/").unwrap();
    let result = LogSegment::try_new(
        LogSegmentFiles {
            ascending_commit_files: vec![create_log_path(
                "file:///_delta_log/00000000000000000005.json",
            )],
            ascending_compaction_files: vec![create_log_path(
                "file:///_delta_log/00000000000000000005.00000000000000000002.compacted.json",
            )],
            ..Default::default()
        },
        log_root,
        None,
        None,
    );
    assert!(matches!(result, Err(KernelError::InvalidLogSegment(_))));
}

#[tokio::test]
async fn commits_since() {
    // simple
    let log_segment = create_segment_for(LogSegmentConfig {
        published_commit_versions: &Vec::from_iter(0..=4),
        ..Default::default()
    })
    .await;
    assert_eq!(log_segment.commits_since_checkpoint(), 4);
    assert_eq!(log_segment.commits_since_log_compaction_or_checkpoint(), 4);

    // with compaction, no checkpoint
    let log_segment = create_segment_for(LogSegmentConfig {
        published_commit_versions: &Vec::from_iter(0..=4),
        compaction_versions: &[(0, 2)],
        ..Default::default()
    })
    .await;
    assert_eq!(log_segment.commits_since_checkpoint(), 4);
    assert_eq!(log_segment.commits_since_log_compaction_or_checkpoint(), 2);

    // checkpoint, no compaction
    let log_segment = create_segment_for(LogSegmentConfig {
        published_commit_versions: &Vec::from_iter(0..=6),
        checkpoint_version: Some(3),
        ..Default::default()
    })
    .await;
    assert_eq!(log_segment.commits_since_checkpoint(), 3);
    assert_eq!(log_segment.commits_since_log_compaction_or_checkpoint(), 3);

    // checkpoint and compaction less than checkpoint
    let log_segment = create_segment_for(LogSegmentConfig {
        published_commit_versions: &Vec::from_iter(0..=6),
        compaction_versions: &[(0, 2)],
        checkpoint_version: Some(3),
        ..Default::default()
    })
    .await;
    assert_eq!(log_segment.commits_since_checkpoint(), 3);
    assert_eq!(log_segment.commits_since_log_compaction_or_checkpoint(), 3);

    // checkpoint and compaction greater than checkpoint
    let log_segment = create_segment_for(LogSegmentConfig {
        published_commit_versions: &Vec::from_iter(0..=6),
        compaction_versions: &[(3, 4)],
        checkpoint_version: Some(2),
        ..Default::default()
    })
    .await;
    assert_eq!(log_segment.commits_since_checkpoint(), 4);
    assert_eq!(log_segment.commits_since_log_compaction_or_checkpoint(), 2);

    // multiple compactions
    let log_segment = create_segment_for(LogSegmentConfig {
        published_commit_versions: &Vec::from_iter(0..=6),
        compaction_versions: &[(1, 2), (3, 4)],
        ..Default::default()
    })
    .await;
    assert_eq!(log_segment.commits_since_checkpoint(), 6);
    assert_eq!(log_segment.commits_since_log_compaction_or_checkpoint(), 2);

    // multiple compactions, out of order
    let log_segment = create_segment_for(LogSegmentConfig {
        published_commit_versions: &Vec::from_iter(0..=10),
        compaction_versions: &[(1, 2), (3, 9), (4, 6)],
        ..Default::default()
    })
    .await;
    assert_eq!(log_segment.commits_since_checkpoint(), 10);
    assert_eq!(log_segment.commits_since_log_compaction_or_checkpoint(), 1);
}

/// A log built from `published` commit versions, `checkpoints`, and catalog-supplied `staged`
/// commit versions, queried up to `end_version` (optionally bounded by `limit`), expecting
/// `expected` commit versions in the resulting segment.
struct TimestampConversionCase {
    published: &'static [Version],
    checkpoints: &'static [Version],
    staged: &'static [Version],
    end_version: Version,
    limit: Option<usize>,
    expected: &'static [Version],
}

/// `for_timestamp_conversion` returns the latest contiguous run of commit files (no checkpoint
/// parts), merging any caller-provided `log_tail` over the filesystem listing.
#[rstest]
// Filesystem-only (no log_tail):
#[case::full_range(TimestampConversionCase {
    published: &[0, 1, 2, 3, 4, 5, 6, 7], checkpoints: &[1, 3, 5], staged: &[],
    end_version: 7, limit: None, expected: &[0, 1, 2, 3, 4, 5, 6, 7],
})]
#[case::old_end_version(TimestampConversionCase {
    published: &[0, 1, 2, 3, 4, 5, 6, 7], checkpoints: &[1, 3, 5], staged: &[],
    end_version: 5, limit: None, expected: &[0, 1, 2, 3, 4, 5],
})]
#[case::only_contiguous_ranges(TimestampConversionCase {
    published: &[0, 1, 2, 3, 5, 6, 7], checkpoints: &[1, 3, 5], staged: &[],
    end_version: 7, limit: None, expected: &[5, 6, 7],
})]
#[case::with_limit(TimestampConversionCase {
    published: &[0, 1, 2, 3, 4, 5, 6, 7], checkpoints: &[1, 3, 5], staged: &[],
    end_version: 7, limit: Some(3), expected: &[5, 6, 7],
})]
#[case::with_large_limit(TimestampConversionCase {
    published: &[0, 1, 2, 3, 4, 5, 6, 7], checkpoints: &[1, 3, 5], staged: &[],
    end_version: 7, limit: Some(20), expected: &[0, 1, 2, 3, 4, 5, 6, 7],
})]
// Catalog-managed staged commits supplied via the log_tail:
#[case::log_tail_joins_prefix(TimestampConversionCase {
    published: &[0, 1], checkpoints: &[], staged: &[2, 3],
    end_version: 3, limit: None, expected: &[0, 1, 2, 3],
})]
#[case::log_tail_gap_drops_prefix(TimestampConversionCase {
    published: &[0], checkpoints: &[], staged: &[2, 3],
    end_version: 3, limit: None, expected: &[2, 3],
})]
#[case::log_tail_across_checkpoint(TimestampConversionCase {
    published: &[0, 1, 2], checkpoints: &[2], staged: &[3, 4],
    end_version: 4, limit: None, expected: &[0, 1, 2, 3, 4],
})]
#[case::log_tail_with_limit(TimestampConversionCase {
    published: &[0, 1, 2, 3], checkpoints: &[], staged: &[4, 5],
    end_version: 5, limit: Some(3), expected: &[3, 4, 5],
})]
#[tokio::test]
async fn for_timestamp_conversion_cases(#[case] case: TimestampConversionCase) {
    let TimestampConversionCase {
        published,
        checkpoints,
        staged,
        end_version,
        limit,
        expected,
    } = case;
    let mut paths: Vec<Path> = published
        .iter()
        .map(|v| delta_path_for_version(*v, "json"))
        .collect();
    paths.extend(
        checkpoints
            .iter()
            .map(|v| delta_path_for_version(*v, "checkpoint.parquet")),
    );
    let (storage, log_root) = build_log_with_paths_and_checkpoint(&paths, None).await;

    let log_segment = LogSegment::for_timestamp_conversion(
        storage.as_ref(),
        log_root.clone(),
        end_version,
        limit.map(|l| NonZero::new(l).unwrap()),
        staged_commit_log_paths(staged),
    )
    .unwrap();

    assert!(log_segment.listed.checkpoint_parts.is_empty());
    let versions = log_segment
        .listed
        .ascending_commit_files
        .iter()
        .map(|x| x.version)
        .collect_vec();
    assert_eq!(expected, versions.as_slice());
}

#[tokio::test]
async fn for_timestamp_conversion_no_commit_files() {
    let (storage, log_root) = build_log_with_paths_and_checkpoint(
        &[delta_path_for_version(5, "checkpoint.parquet")],
        None,
    )
    .await;

    let res =
        LogSegment::for_timestamp_conversion(storage.as_ref(), log_root.clone(), 0, None, vec![]);
    assert!(matches!(res, Err(KernelError::EmptyLog)));
}

#[tokio::test]
async fn test_latest_commit_file_field_is_captured() {
    // Test that the latest commit is preserved even after checkpoint filtering
    let (storage, log_root) = build_log_with_paths_and_checkpoint(
        &[
            delta_path_for_version(0, "json"),
            delta_path_for_version(1, "json"),
            delta_path_for_version(2, "json"),
            delta_path_for_version(2, "checkpoint.parquet"),
            delta_path_for_version(3, "json"),
            delta_path_for_version(4, "json"),
            delta_path_for_version(5, "json"),
        ],
        None,
    )
    .await;

    let log_segment = LogSegment::for_snapshot(
        storage.as_ref(),
        log_root.clone(),
        vec![],
        None,
        SnapshotLoadMetricContext::for_test(),
    )
    .unwrap();

    // The latest commit should be version 5
    assert_eq!(log_segment.listed.latest_commit_file.unwrap().version, 5);

    // The log segment should only contain commits 3, 4, 5 (after checkpoint 2)
    assert_eq!(log_segment.listed.ascending_commit_files.len(), 3);
    assert_eq!(log_segment.listed.ascending_commit_files[0].version, 3);
    assert_eq!(log_segment.listed.ascending_commit_files[2].version, 5);
}

#[tokio::test]
async fn test_latest_commit_file_with_checkpoint_filtering() {
    // Test when commits get filtered by checkpoint
    let (storage, log_root) = build_log_with_paths_and_checkpoint(
        &[
            delta_path_for_version(0, "json"),
            delta_path_for_version(1, "json"),
            delta_path_for_version(2, "json"),
            delta_path_for_version(3, "checkpoint.parquet"),
            delta_path_for_version(4, "json"),
        ],
        None,
    )
    .await;

    let log_segment = LogSegment::for_snapshot(
        storage.as_ref(),
        log_root.clone(),
        vec![],
        None,
        SnapshotLoadMetricContext::for_test(),
    )
    .unwrap();

    // The latest commit should be version 4
    assert_eq!(log_segment.listed.latest_commit_file.unwrap().version, 4);

    // The log segment should have only commit 4 (after checkpoint 3)
    assert_eq!(log_segment.listed.ascending_commit_files.len(), 1);
    assert_eq!(log_segment.listed.ascending_commit_files[0].version, 4);
}

#[tokio::test]
async fn test_latest_commit_file_with_no_commits() {
    // Test when there are only checkpoints and no commits at all
    // This should now succeed with latest_commit_file as None
    let (storage, log_root) = build_log_with_paths_and_checkpoint(
        &[delta_path_for_version(2, "checkpoint.parquet")],
        None,
    )
    .await;

    let log_segment = LogSegment::for_snapshot(
        storage.as_ref(),
        log_root.clone(),
        vec![],
        None,
        SnapshotLoadMetricContext::for_test(),
    )
    .unwrap();

    // latest_commit_file should be None when there are no commits
    assert!(log_segment.listed.latest_commit_file.is_none());

    // The checkpoint should be at version 2
    assert_eq!(log_segment.checkpoint_version, Some(2));
}

#[tokio::test]
async fn test_latest_commit_file_with_checkpoint_at_same_version() {
    // Test when checkpoint is at the same version as the latest commit
    // This tests: 0.json, 1.json, 1.checkpoint.parquet
    let (storage, log_root) = build_log_with_paths_and_checkpoint(
        &[
            delta_path_for_version(0, "json"),
            delta_path_for_version(1, "json"),
            delta_path_for_version(1, "checkpoint.parquet"),
        ],
        None,
    )
    .await;

    let log_segment = LogSegment::for_snapshot(
        storage.as_ref(),
        log_root.clone(),
        vec![],
        None,
        SnapshotLoadMetricContext::for_test(),
    )
    .unwrap();

    // The latest commit should be version 1 (saved before filtering)
    assert_eq!(log_segment.listed.latest_commit_file.unwrap().version, 1);

    // The log segment should have no commit files (all filtered by checkpoint at version 1)
    assert_eq!(log_segment.listed.ascending_commit_files.len(), 0);

    // The checkpoint should be at version 1
    assert_eq!(log_segment.checkpoint_version, Some(1));
}

#[tokio::test]
async fn test_latest_commit_file_edge_case_commit_before_checkpoint() {
    // Test edge case: 0.json, 1.checkpoint.parquet
    // The latest_commit_file should NOT be set to version 0 since there's no commit at version 1
    let (storage, log_root) = build_log_with_paths_and_checkpoint(
        &[
            delta_path_for_version(0, "json"),
            delta_path_for_version(1, "checkpoint.parquet"),
        ],
        None,
    )
    .await;

    let log_segment = LogSegment::for_snapshot(
        storage.as_ref(),
        log_root.clone(),
        vec![],
        None,
        SnapshotLoadMetricContext::for_test(),
    )
    .unwrap();

    // latest_commit_file should be None since there's no commit at the checkpoint version
    assert!(log_segment.listed.latest_commit_file.is_none());

    // The checkpoint should be at version 1
    assert_eq!(log_segment.checkpoint_version, Some(1));

    // There should be no commits in the log segment (all filtered by checkpoint)
    assert_eq!(log_segment.listed.ascending_commit_files.len(), 0);
}

#[test]
fn test_log_segment_contiguous_commit_files() {
    let log_root = Url::parse("file:///_delta_log/").unwrap();

    // contiguous commits are accepted
    assert!(
        LogSegment::try_new(
            LogSegmentFiles {
                ascending_commit_files: vec![
                    create_log_path("file:///_delta_log/00000000000000000001.json"),
                    create_log_path("file:///_delta_log/00000000000000000002.json"),
                    create_log_path("file:///_delta_log/00000000000000000003.json"),
                ],
                latest_commit_file: Some(create_log_path(
                    "file:///_delta_log/00000000000000000003.json",
                )),
                ..Default::default()
            },
            log_root.clone(),
            None,
            None,
        )
        .is_ok()
    );

    // gaps are disallowed by LogSegment::try_new
    let log_segment = LogSegment::try_new(
        LogSegmentFiles {
            ascending_commit_files: vec![
                create_log_path("file:///_delta_log/00000000000000000001.json"),
                create_log_path("file:///_delta_log/00000000000000000004.json"),
            ],
            ..Default::default()
        },
        log_root,
        None,
        None,
    );
    assert!(matches!(log_segment, Err(KernelError::MissingVersion(2))));
}

#[test]
fn test_log_segment_commit_contiguity_rejects_version_overflow() {
    let err = validate_commit_files_contiguous(&[
        create_log_path("file:///_delta_log/18446744073709551615.json"),
        create_log_path("file:///_delta_log/00000000000000000000.json"),
    ])
    .unwrap_err();
    assert!(err.to_string().contains("Expected contiguous commit files"));
}

#[test]
fn test_log_segment_checkpoint_gap_rejects_version_overflow() {
    let commit = create_log_path("file:///_delta_log/00000000000000000000.json");
    let err = validate_checkpoint_commit_gap(Some(Version::MAX), &[commit]).unwrap_err();
    assert!(matches!(err, KernelError::InvalidCheckpoint(_)));
    assert!(
        err.to_string()
            .contains("checkpoint version 18446744073709551615 is the maximum supported version")
    );
}

/// `checkpoint_sidecars()` distinguishes "the matched hint lists zero sidecars" (`Some(&[])`) from
/// "no applicable hint / no sidecar info" (`None`) -- the empty-vs-absent contract the accessor's
/// doc promises. Real V2 fixtures only carry non-empty sidecar lists, so this synthetic case is the
/// only place it is exercised.
#[test]
fn checkpoint_sidecars_distinguishes_empty_from_absent() -> KernelResult<()> {
    let (_store, log_root) = new_in_memory_store();
    let selected = "00000000000000000001.checkpoint.11111111-1111-1111-1111-111111111111.parquet";
    let checkpoint_file = log_root.join(selected)?.to_string();
    let commit = create_log_path(log_root.join("00000000000000000002.json")?.as_str());
    let log_segment = LogSegment::try_new(
        LogSegmentFiles {
            checkpoint_parts: vec![create_log_path_with_size(&checkpoint_file, 1)],
            ascending_commit_files: vec![commit.clone()],
            latest_commit_file: Some(commit),
            ..Default::default()
        },
        log_root,
        None,
        Some(LastCheckpointHint {
            version: 1,
            v2_checkpoint: Some(LastCheckpointV2 {
                path: selected.to_string(),
                sidecar_files: Some(vec![]),
                ..Default::default()
            }),
            ..Default::default()
        }),
    )?;

    assert_eq!(log_segment.checkpoint_hint_sidecars(), Some(&vec![]));
    Ok(())
}

/// The schema a valid `sidecarFileSchema` tag encodes, used both to build the tag and as the
/// expected result of parsing it back.
fn sidecar_hint_schema() -> StructType {
    schema! { nullable "add": { nullable "path": STRING } }
}

/// A `checkpointMetadata` action carrying the given `(key, value)` tag (`None` omits the `tags`
/// map entirely).
fn checkpoint_metadata_action(tag: Option<(&str, &str)>) -> HintAction {
    HintAction::CheckpointMetadata(CheckpointMetadata {
        version: 1,
        tags: tag.map(|(key, value)| {
            std::collections::HashMap::from([(key.to_string(), value.to_string())])
        }),
    })
}

/// `checkpoint_hint_sidecar_file_schema` returns the parsed sidecar schema only when the applicable
/// hint's `checkpointMetadata` carries a valid `sidecarFileSchema` tag. It returns `None` when the
/// hint is inapplicable, the action or tag is missing, or the value fails to parse -- in which case
/// the caller falls back to a footer read.
#[rstest]
#[case::valid_tag_applicable(
    true,
    Some(vec![checkpoint_metadata_action(Some((SIDECAR_FILE_SCHEMA_TAG, &serde_json::to_string(&sidecar_hint_schema()).unwrap())))]),
    true
)]
#[case::valid_tag_mismatched_checkpoint(
    false,
    Some(vec![checkpoint_metadata_action(Some((SIDECAR_FILE_SCHEMA_TAG, &serde_json::to_string(&sidecar_hint_schema()).unwrap())))]),
    false
)]
#[case::no_checkpoint_metadata(true, Some(vec![]), false)]
#[case::metadata_without_tag(true, Some(vec![checkpoint_metadata_action(None)]), false)]
#[case::metadata_with_unrelated_tag(true, Some(vec![checkpoint_metadata_action(Some(("numOfAddFiles", "42")))]), false)]
#[case::unparseable_tag(true, Some(vec![checkpoint_metadata_action(Some((SIDECAR_FILE_SCHEMA_TAG, "not valid json")))]), false)]
#[case::absent_non_file_actions(true, None, false)]
fn checkpoint_hint_sidecar_file_schema_resolution(
    #[case] path_matches: bool,
    #[case] non_file_actions: Option<Vec<HintAction>>,
    #[case] expect_schema: bool,
) {
    // A hint that names a different same-version checkpoint does not apply to the selected one.
    let (_store, log_root) = new_in_memory_store();
    let selected = "00000000000000000001.checkpoint.11111111-1111-1111-1111-111111111111.parquet";
    let other = "00000000000000000001.checkpoint.22222222-2222-2222-2222-222222222222.parquet";
    let checkpoint_file = log_root.join(selected).unwrap().to_string();
    let commit = create_log_path(log_root.join("00000000000000000002.json").unwrap().as_str());
    let log_segment = LogSegment::try_new(
        LogSegmentFiles {
            checkpoint_parts: vec![create_log_path_with_size(&checkpoint_file, 1)],
            ascending_commit_files: vec![commit.clone()],
            latest_commit_file: Some(commit),
            ..Default::default()
        },
        log_root,
        None,
        Some(LastCheckpointHint {
            version: 1,
            v2_checkpoint: Some(LastCheckpointV2 {
                path: if path_matches { selected } else { other }.to_string(),
                non_file_actions,
                ..Default::default()
            }),
            ..Default::default()
        }),
    )
    .unwrap();

    let resolved = log_segment.checkpoint_hint_sidecar_file_schema();
    if expect_schema {
        assert_eq!(resolved, Some(sidecar_hint_schema()));
    } else {
        assert!(resolved.is_none());
    }
}

#[rstest]
#[case::matching_version(1)]
#[case::newer_version(99)]
#[case::older_version(0)]
#[tokio::test]
async fn classic_checkpoint_uses_its_footer_schema(#[case] hint_version: u64) -> KernelResult<()> {
    let (store, log_root) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());

    // GIVEN: The selected classic checkpoint has a different schema from the hint.
    let v1_schema = COMMIT_READ_SCHEMA.clone();
    add_checkpoint_to_store(
        &store,
        add_batch_simple(v1_schema.clone()),
        "00000000000000000001.checkpoint.parquet",
    )
    .await?;

    let checkpoint_rel = "00000000000000000001.checkpoint.parquet";
    let checkpoint_file = log_root.join(checkpoint_rel)?.to_string();
    let cp_size = get_file_size(&store, &format!("_delta_log/{checkpoint_rel}")).await;

    let hint_schema: SchemaRef = schema_ref! {
        nullable "metadata": {},
    };

    let commit_v2_path = log_root.join("00000000000000000002.json")?.to_string();
    let commit_v2 = create_log_path(&commit_v2_path);
    let log_segment = LogSegment::try_new(
        LogSegmentFiles {
            checkpoint_parts: vec![create_log_path_with_size(&checkpoint_file, cp_size)],
            ascending_commit_files: vec![commit_v2.clone()],
            latest_commit_file: Some(commit_v2),
            ..Default::default()
        },
        log_root,
        None,
        Some(LastCheckpointHint {
            version: hint_version,
            checkpoint_schema: Some(hint_schema),
            ..Default::default()
        }),
    )?;

    assert_eq!(log_segment.checkpoint_version, Some(1));
    assert_eq!(log_segment.end_version, 2);
    // WHEN: Replay resolves the file actions for this checkpoint.
    let (schema, sidecars) = log_segment.get_file_actions_schema_and_sidecars(&engine)?;

    // THEN: The footer supplies its inline schema even when the hinted version matches.
    assert_eq!(schema, Some(v1_schema));
    assert!(sidecars.is_empty(), "V1 checkpoint should have no sidecars");

    Ok(())
}

/// For a V2 (UUID-named) parquet checkpoint, `get_file_actions_schema_and_sidecars` uses the
/// `_last_checkpoint` hint schema only when the hint names the selected checkpoint; a hint that
/// names a different same-version V2 checkpoint is ignored and the footer is read instead.
#[rstest]
#[case::identity_matches(true)]
#[case::identity_mismatch(false)]
#[tokio::test]
async fn test_get_file_actions_schema_v2_identity_filter(
    #[case] identity_matches: bool,
) -> KernelResult<()> {
    let (store, log_root) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());

    let selected = "00000000000000000001.checkpoint.3a0d65cd-4056-49b8-937b-95f9e3ee90e5.parquet";
    let other = "00000000000000000001.checkpoint.016ae953-37a9-438e-8683-9a9a4a79a395.parquet";

    // Schema actually written to the selected (leaf, no-sidecar) V2 checkpoint footer.
    let footer_schema = get_commit_schema().project(&[ADD_NAME, REMOVE_NAME])?;
    add_checkpoint_to_store(&store, add_batch_simple(footer_schema.clone()), selected).await?;
    let checkpoint_file = log_root.join(selected)?.to_string();
    let cp_size = get_file_size(&store, &format!("_delta_log/{selected}")).await;

    // A distinct hint schema so we can tell whether the hint or the footer was used.
    let hint_schema: SchemaRef = schema_ref! {
        nullable "metadata": {},
    };
    let hint_name = if identity_matches { selected } else { other };

    let commit_v2_path = log_root.join("00000000000000000002.json")?.to_string();
    let commit_v2 = create_log_path(&commit_v2_path);
    let log_segment = LogSegment::try_new(
        LogSegmentFiles {
            checkpoint_parts: vec![create_log_path_with_size(&checkpoint_file, cp_size)],
            ascending_commit_files: vec![commit_v2.clone()],
            latest_commit_file: Some(commit_v2),
            ..Default::default()
        },
        log_root,
        None,
        Some(LastCheckpointHint {
            version: 1,
            checkpoint_schema: Some(hint_schema.clone()),
            v2_checkpoint: Some(LastCheckpointV2 {
                path: hint_name.to_string(),
                ..Default::default()
            }),
            ..Default::default()
        }),
    )?;

    let (schema, sidecars) = log_segment.get_file_actions_schema_and_sidecars(&engine)?;
    let schema = schema.expect("leaf V2 checkpoint should yield a file actions schema");
    if identity_matches {
        assert_eq!(
            schema, hint_schema,
            "matching hint identity -> use hint schema"
        );
    } else {
        assert_eq!(
            schema, footer_schema,
            "mismatched hint identity -> read footer schema, not the stale hint"
        );
    }
    assert!(sidecars.is_empty(), "leaf V2 checkpoint has no sidecars");
    Ok(())
}

// Multi-part V1 checkpoint returns file_actions_schema with stats_parsed from hint or footer.
#[rstest]
#[case::with_hint(true)]
#[case::without_hint(false)]
#[tokio::test]
async fn test_get_file_actions_schema_multi_part_v1(#[case] use_hint: bool) -> KernelResult<()> {
    let (store, log_root) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());

    let checkpoint_part_1 = "00000000000000000001.checkpoint.0000000001.0000000002.parquet";
    let checkpoint_part_2 = "00000000000000000001.checkpoint.0000000002.0000000002.parquet";

    // Build a V1 checkpoint schema with stats_parsed containing an integer column.
    let v1_schema = schema_ref! {
        nullable ADD_NAME: {
            nullable "path": STRING,
            nullable "stats_parsed": {
                nullable NUM_RECORDS: LONG,
                nullable MIN_VALUES: { nullable "id": LONG },
                nullable MAX_VALUES: { nullable "id": LONG },
            },
        },
        nullable REMOVE_NAME: {
            nullable "path": STRING,
        },
    };

    add_checkpoint_to_store(
        &store,
        add_batch_simple(v1_schema.clone()),
        checkpoint_part_1,
    )
    .await?;
    add_checkpoint_to_store(
        &store,
        add_batch_simple(v1_schema.clone()),
        checkpoint_part_2,
    )
    .await?;

    let cp1_size = get_file_size(&store, &format!("_delta_log/{checkpoint_part_1}")).await;
    let cp2_size = get_file_size(&store, &format!("_delta_log/{checkpoint_part_2}")).await;

    let cp1_file = log_root.join(checkpoint_part_1)?.to_string();
    let cp2_file = log_root.join(checkpoint_part_2)?.to_string();

    let log_segment = LogSegment::try_new(
        LogSegmentFiles {
            checkpoint_parts: vec![
                create_log_path_with_size(&cp1_file, cp1_size),
                create_log_path_with_size(&cp2_file, cp2_size),
            ],
            ..Default::default()
        },
        log_root,
        None,
        use_hint.then(|| LastCheckpointHint {
            version: 1,
            parts: Some(2),
            checkpoint_schema: Some(v1_schema.clone()),
            ..Default::default()
        }),
    )?;

    let (schema, sidecars) = log_segment.get_file_actions_schema_and_sidecars(&engine)?;
    let schema = schema.expect("Multi-part V1 should return file actions schema");

    // Verify stats_parsed is detectable in the returned schema.
    let add_field = schema.field(ADD_NAME).expect("should have add field");
    let DataType::Struct(add_struct) = add_field.data_type() else {
        panic!("add field should be a struct type");
    };
    assert!(
        add_struct.field("stats_parsed").is_some(),
        "Returned schema should include stats_parsed for data skipping"
    );
    assert!(sidecars.is_empty(), "Multi-part V1 should have no sidecars");

    Ok(())
}

// ============================================================================
// max_published_version tests
// ============================================================================

#[rstest]
#[case::published_through_snapshot(&[0, 1, 2], &[], None, None)]
#[case::staged_only(&[], &[0, 1, 2], None, Some(0))]
#[case::published_prefix(&[0, 1, 2], &[3, 4, 5], None, Some(3))]
#[case::checkpoint_without_published_commit(&[], &[], Some(5), Some(0))]
#[case::checkpoint_with_staged_tail(&[5], &[6, 7, 8], Some(5), Some(6))]
#[case::checkpoint_supersedes_older_commits(
    &[0, 1, 2, 3, 4, 5],
    &[6, 7, 8],
    Some(5),
    Some(6)
)]
#[case::checkpoint_at_published_end(&[5], &[], Some(5), None)]
#[tokio::test]
async fn validate_published_uses_published_commit_watermark(
    #[case] published_commit_versions: &[Version],
    #[case] staged_commit_versions: &[Version],
    #[case] checkpoint_version: Option<Version>,
    #[case] expected: Option<Version>,
) {
    let log_segment = create_segment_for(LogSegmentConfig {
        published_commit_versions,
        staged_commit_versions,
        checkpoint_version,
        ..Default::default()
    })
    .await;

    let result = log_segment.validate_published();
    match expected {
        Some(expected) => assert!(matches!(
            result,
            Err(KernelError::UnpublishedVersion(version)) if version == expected
        )),
        None => assert!(result.is_ok()),
    }
}

#[tokio::test]
async fn validate_published_rejects_watermark_after_segment_end() {
    let mut log_segment = create_segment_for(LogSegmentConfig {
        published_commit_versions: &[0, 1, 2],
        ..Default::default()
    })
    .await;
    log_segment.listed.max_published_version = Some(3);

    let result = log_segment.validate_published();
    assert!(matches!(
        result,
        Err(KernelError::InvalidLogSegment(message))
            if message == "publication watermark 3 exceeds log segment end version 2"
    ));
}

#[tokio::test]
async fn test_max_published_version_only_published_commits() {
    let log_segment = create_segment_for(LogSegmentConfig {
        published_commit_versions: &[0, 1, 2, 3, 4],
        ..Default::default()
    })
    .await;
    assert_eq!(log_segment.listed.max_published_version.unwrap(), 4);
}

#[tokio::test]
async fn test_max_published_version_checkpoint_followed_by_published_commits() {
    let log_segment = create_segment_for(LogSegmentConfig {
        published_commit_versions: &[5, 6, 7, 8],
        checkpoint_version: Some(5),
        ..Default::default()
    })
    .await;
    assert_eq!(log_segment.listed.max_published_version.unwrap(), 8);
}

#[tokio::test]
async fn test_max_published_version_only_staged_commits() {
    let log_segment = create_segment_for(LogSegmentConfig {
        staged_commit_versions: &[0, 1, 2, 3, 4],
        ..Default::default()
    })
    .await;
    assert_eq!(log_segment.listed.max_published_version, None);
}

#[tokio::test]
async fn test_max_published_version_checkpoint_followed_by_staged_commits() {
    let log_segment = create_segment_for(LogSegmentConfig {
        staged_commit_versions: &[5, 6, 7, 8],
        checkpoint_version: Some(5),
        ..Default::default()
    })
    .await;
    assert_eq!(log_segment.listed.max_published_version, None);
}

#[tokio::test]
async fn test_max_published_version_published_and_staged_commits_no_overlap() {
    let log_segment = create_segment_for(LogSegmentConfig {
        published_commit_versions: &[0, 1, 2],
        staged_commit_versions: &[3, 4],
        ..Default::default()
    })
    .await;
    assert_eq!(log_segment.listed.max_published_version.unwrap(), 2);
}

#[tokio::test]
async fn test_max_published_version_checkpoint_followed_by_published_and_staged_commits_no_overlap()
{
    let log_segment = create_segment_for(LogSegmentConfig {
        published_commit_versions: &[5, 6, 7],
        staged_commit_versions: &[8, 9, 10],
        checkpoint_version: Some(5),
        ..Default::default()
    })
    .await;
    assert_eq!(log_segment.listed.max_published_version.unwrap(), 7);
}

#[tokio::test]
async fn test_max_published_version_published_and_staged_commits_with_overlap() {
    let log_segment = create_segment_for(LogSegmentConfig {
        published_commit_versions: &[0, 1, 2],
        staged_commit_versions: &[2, 3, 4],
        ..Default::default()
    })
    .await;
    assert_eq!(log_segment.listed.max_published_version.unwrap(), 2);
}

#[tokio::test]
async fn test_max_published_version_checkpoint_followed_by_published_and_staged_commits_with_overlap()
 {
    let log_segment = create_segment_for(LogSegmentConfig {
        published_commit_versions: &[5, 6, 7, 8, 9],
        staged_commit_versions: &[7, 8, 9, 10],
        checkpoint_version: Some(5),
        ..Default::default()
    })
    .await;
    assert_eq!(log_segment.listed.max_published_version.unwrap(), 9);
}

#[tokio::test]
async fn test_max_published_version_checkpoint_only() {
    let log_segment = create_segment_for(LogSegmentConfig {
        checkpoint_version: Some(5),
        ..Default::default()
    })
    .await;
    assert_eq!(log_segment.listed.max_published_version, None);
}

// ============================================================================
// schema_has_compatible_stats_parsed tests
// ============================================================================

// Helper to create a checkpoint schema with stats_parsed for testing
fn create_checkpoint_schema_with_stats_parsed(min_values_fields: Vec<StructField>) -> StructType {
    schema! {
        nullable "add": {
            nullable "path": STRING,
            nullable "stats_parsed": {
                nullable NUM_RECORDS: LONG,
                nullable MIN_VALUES: { ..(min_values_fields.clone()) },
                nullable MAX_VALUES: { ..(min_values_fields) },
            },
        },
    }
}

fn create_checkpoint_file_schema_with_stats_parsed(
    min_values_fields: Vec<StructField>,
    include_json_stats: bool,
) -> KernelResult<SchemaRef> {
    let stats_parsed = StructField::nullable(
        "stats_parsed",
        schema! {
            nullable NUM_RECORDS: LONG,
            nullable MIN_VALUES: { ..(min_values_fields.clone()) },
            nullable MAX_VALUES: { ..(min_values_fields) },
        },
    );
    let patch = SchemaStructPatchBuilder::new().append_at(["add"], stats_parsed);
    let patch = if include_json_stats {
        patch
    } else {
        patch.drop_at(["add"], "stats")
    };
    Ok(Arc::new(patch.build(get_commit_schema().as_ref())?))
}

// Helper to create a stats_schema with proper structure (numRecords, minValues, maxValues)
fn create_stats_schema(column_fields: Vec<StructField>) -> StructType {
    schema! {
        nullable NUM_RECORDS: LONG,
        nullable MIN_VALUES: { ..(column_fields.clone()) },
        nullable MAX_VALUES: { ..(column_fields) },
    }
}

// Helper to create a checkpoint schema without stats_parsed
fn create_checkpoint_schema_without_stats_parsed() -> StructType {
    schema! {
        nullable "add": {
            nullable "path": STRING,
            nullable "stats": STRING,
        },
    }
}

#[rstest]
#[case::missing_with_json(false, true, false, true)]
#[case::partial_with_json(true, true, true, false)]
#[case::partial_without_json(true, false, true, false)]
#[tokio::test]
async fn test_checkpoint_stream_resolves_stats_projection(
    #[case] include_parsed_stats: bool,
    #[case] include_json_stats: bool,
    #[case] expect_parsed_stats: bool,
    #[case] expect_json_stats: bool,
) -> KernelResult<()> {
    let (store, log_root) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let checkpoint_schema = if include_parsed_stats {
        create_checkpoint_file_schema_with_stats_parsed(
            vec![StructField::nullable("other", DataType::LONG)],
            include_json_stats,
        )?
    } else {
        get_commit_schema().clone()
    };
    add_checkpoint_to_store(
        &store,
        add_batch_simple(checkpoint_schema),
        "00000000000000000001.checkpoint.parquet",
    )
    .await?;

    let checkpoint_file = log_root
        .join("00000000000000000001.checkpoint.parquet")?
        .to_string();
    let checkpoint_size =
        get_file_size(&store, "_delta_log/00000000000000000001.checkpoint.parquet").await;
    let log_segment = LogSegment::try_new(
        LogSegmentFiles {
            checkpoint_parts: vec![create_log_path_with_size(&checkpoint_file, checkpoint_size)],
            latest_commit_file: Some(create_log_path("file:///00000000000000000001.json")),
            ..Default::default()
        },
        log_root,
        None,
        None,
    )?;
    let stats_schema = create_stats_schema(vec![StructField::nullable("id", DataType::LONG)]);

    let checkpoint_result = log_segment.create_checkpoint_stream(
        &engine,
        CHECKPOINT_READ_SCHEMA_NO_JSON_STATS.clone(),
        CheckpointReadOptions {
            stats_schema: Some(&stats_schema),
            ..Default::default()
        },
    )?;

    assert_eq!(
        checkpoint_result.checkpoint_info.has_stats_parsed,
        expect_parsed_stats
    );
    let add_field = checkpoint_result
        .checkpoint_info
        .checkpoint_read_schema
        .field("add")
        .expect("checkpoint read schema must contain add");
    let DataType::Struct(add) = add_field.data_type() else {
        panic!("checkpoint add field must be a struct");
    };
    assert_eq!(add.field("stats").is_some(), expect_json_stats);
    assert_eq!(add.field("stats_parsed").is_some(), expect_parsed_stats);

    let read_schema = checkpoint_result
        .checkpoint_info
        .checkpoint_read_schema
        .clone();
    let mut actions = checkpoint_result.actions;
    let batch = actions
        .next()
        .expect("checkpoint stream must yield one batch")?;
    assert!(!batch.is_log_batch);
    assert_eq!(
        batch.actions.has_field(&column_name!("add.stats")),
        expect_json_stats,
        "checkpoint batch JSON stats projection must match the resolved schema"
    );
    if include_json_stats {
        assert_batch_matches(batch.actions, add_batch_simple(read_schema));
    } else {
        assert!(!batch.actions.is_empty());
    }
    assert!(actions.next().is_none());

    Ok(())
}

#[test]
fn test_schema_has_compatible_stats_parsed_basic() {
    // Create a checkpoint schema with stats_parsed containing an integer column
    let checkpoint_schema =
        create_checkpoint_schema_with_stats_parsed(vec![StructField::nullable(
            "id",
            DataType::INTEGER,
        )]);

    // Exact type match should work
    let stats_schema = create_stats_schema(vec![StructField::nullable("id", DataType::INTEGER)]);
    assert!(LogSegment::schema_has_compatible_stats_parsed(
        &checkpoint_schema,
        &stats_schema
    ));

    // Type widening (int -> long) should work
    let stats_schema_widened =
        create_stats_schema(vec![StructField::nullable("id", DataType::LONG)]);
    assert!(LogSegment::schema_has_compatible_stats_parsed(
        &checkpoint_schema,
        &stats_schema_widened
    ));

    // Incompatible type (string -> int) should fail
    let checkpoint_schema_string =
        create_checkpoint_schema_with_stats_parsed(vec![StructField::nullable(
            "id",
            DataType::STRING,
        )]);
    assert!(!LogSegment::schema_has_compatible_stats_parsed(
        &checkpoint_schema_string,
        &stats_schema
    ));
}

#[test]
fn test_schema_has_compatible_stats_parsed_missing_column_ok() {
    // Checkpoint has "id" column, stats schema needs "other" column
    // Missing column is acceptable - it will return null when accessed
    let checkpoint_schema =
        create_checkpoint_schema_with_stats_parsed(vec![StructField::nullable(
            "id",
            DataType::INTEGER,
        )]);

    let stats_schema = create_stats_schema(vec![StructField::nullable("other", DataType::INTEGER)]);

    // Missing column in checkpoint is OK - it will return null when accessed,
    // which is acceptable for data skipping (just means we can't skip based on that column)
    assert!(LogSegment::schema_has_compatible_stats_parsed(
        &checkpoint_schema,
        &stats_schema
    ));
}

#[test]
fn test_schema_has_compatible_stats_parsed_extra_column_ok() {
    // Checkpoint has extra columns not needed by stats schema (should be OK)
    let checkpoint_schema = create_checkpoint_schema_with_stats_parsed(vec![
        StructField::nullable("id", DataType::INTEGER),
        StructField::nullable("extra", DataType::STRING),
    ]);

    let stats_schema = create_stats_schema(vec![StructField::nullable("id", DataType::INTEGER)]);

    assert!(LogSegment::schema_has_compatible_stats_parsed(
        &checkpoint_schema,
        &stats_schema
    ));
}

#[test]
fn test_schema_has_compatible_stats_parsed_no_stats_parsed() {
    // Checkpoint schema without stats_parsed field
    let checkpoint_schema = create_checkpoint_schema_without_stats_parsed();

    let stats_schema = create_stats_schema(vec![StructField::nullable("id", DataType::INTEGER)]);

    assert!(!LogSegment::schema_has_compatible_stats_parsed(
        &checkpoint_schema,
        &stats_schema
    ));
}

#[test]
fn test_schema_has_compatible_stats_parsed_empty_stats_schema() {
    // Empty stats schema (no columns needed for data skipping)
    let checkpoint_schema =
        create_checkpoint_schema_with_stats_parsed(vec![StructField::nullable(
            "id",
            DataType::INTEGER,
        )]);

    let stats_schema = create_stats_schema(vec![]);

    // If no columns are needed for data skipping, any stats_parsed is compatible
    assert!(LogSegment::schema_has_compatible_stats_parsed(
        &checkpoint_schema,
        &stats_schema
    ));
}

#[test]
fn test_schema_has_compatible_stats_parsed_multiple_columns() {
    // Multiple columns - check that we iterate over all columns and find incompatibility
    let checkpoint_schema = create_checkpoint_schema_with_stats_parsed(vec![
        StructField::nullable("good_col", DataType::LONG),
        StructField::nullable("bad_col", DataType::STRING),
    ]);

    // First column matches, second is incompatible
    let stats_schema = create_stats_schema(vec![
        StructField::nullable("good_col", DataType::LONG),
        StructField::nullable("bad_col", DataType::INTEGER),
    ]);

    assert!(!LogSegment::schema_has_compatible_stats_parsed(
        &checkpoint_schema,
        &stats_schema
    ));
}

#[rstest]
#[case::primitive(StructField::nullable("id", DataType::INTEGER))]
#[case::variant(StructField::nullable("v", DataType::unshredded_variant()))]
fn test_schema_has_compatible_stats_parsed_missing_min_max_values(#[case] needed: StructField) {
    // stats_parsed exists but has no minValues/maxValues fields - unusual but valid (continue case)
    let checkpoint_schema = schema! {
        nullable "add": {
            nullable "path": STRING,
            nullable "stats_parsed": {
                nullable NUM_RECORDS: LONG,
                // No minValues or maxValues fields
            },
        },
    };

    let stats_schema = create_stats_schema(vec![needed]);

    // Should return true - missing minValues/maxValues is handled gracefully with continue
    assert!(LogSegment::schema_has_compatible_stats_parsed(
        &checkpoint_schema,
        &stats_schema
    ));
}

#[test]
fn test_schema_has_compatible_stats_parsed_min_values_not_struct() {
    // minValues/maxValues exist but are not Struct types - malformed schema (return false case)
    let checkpoint_schema = schema! {
        nullable "add": {
            nullable "path": STRING,
            nullable "stats_parsed": {
                nullable NUM_RECORDS: LONG,
                // minValues/maxValues are primitives instead of Structs
                nullable MIN_VALUES: STRING,
                nullable MAX_VALUES: STRING,
            },
        },
    };

    let stats_schema = create_stats_schema(vec![StructField::nullable("id", DataType::INTEGER)]);

    // Should return false - minValues/maxValues must be Struct types
    assert!(!LogSegment::schema_has_compatible_stats_parsed(
        &checkpoint_schema,
        &stats_schema
    ));
}

#[test]
fn test_schema_has_compatible_stats_parsed_nested_struct() {
    // Create a nested struct: user: { name: string, age: integer }
    let user_struct = schema! {
        nullable "name": STRING,
        nullable "age": INTEGER,
    };

    let checkpoint_schema =
        create_checkpoint_schema_with_stats_parsed(vec![StructField::nullable(
            "user",
            user_struct.clone(),
        )]);

    // Exact match should work
    let stats_schema = create_stats_schema(vec![StructField::nullable("user", user_struct)]);
    assert!(LogSegment::schema_has_compatible_stats_parsed(
        &checkpoint_schema,
        &stats_schema
    ));
}

#[test]
fn test_schema_has_compatible_stats_parsed_nested_struct_with_extra_fields() {
    // Checkpoint has extra nested fields not needed by stats schema
    let checkpoint_user = schema! {
        nullable "name": STRING,
        nullable "age": INTEGER,
        nullable "extra": STRING,
    };

    let checkpoint_schema =
        create_checkpoint_schema_with_stats_parsed(vec![StructField::nullable(
            "user",
            checkpoint_user,
        )]);

    // Stats schema only needs a subset of fields
    let stats_user = schema! { nullable "name": STRING };

    let stats_schema = create_stats_schema(vec![StructField::nullable("user", stats_user)]);

    // Extra fields in checkpoint nested struct should be OK
    assert!(LogSegment::schema_has_compatible_stats_parsed(
        &checkpoint_schema,
        &stats_schema
    ));
}

#[test]
fn test_schema_has_compatible_stats_parsed_nested_struct_missing_field_ok() {
    // Checkpoint is missing a nested field that stats schema needs
    let checkpoint_user = schema! { nullable "name": STRING };

    let checkpoint_schema =
        create_checkpoint_schema_with_stats_parsed(vec![StructField::nullable(
            "user",
            checkpoint_user,
        )]);

    // Stats schema needs more fields than checkpoint has
    let stats_user = schema! {
        nullable "name": STRING,
        nullable "age": INTEGER,
    };

    let stats_schema = create_stats_schema(vec![StructField::nullable("user", stats_user)]);

    // Missing nested field is OK - it will return null when accessed
    assert!(LogSegment::schema_has_compatible_stats_parsed(
        &checkpoint_schema,
        &stats_schema
    ));
}

#[test]
fn test_schema_has_compatible_stats_parsed_nested_struct_type_mismatch() {
    // Checkpoint has incompatible type in nested field
    let checkpoint_user = schema! { nullable "name": INTEGER };

    let checkpoint_schema =
        create_checkpoint_schema_with_stats_parsed(vec![StructField::nullable(
            "user",
            checkpoint_user,
        )]);

    let stats_user = schema! { nullable "name": STRING };

    let stats_schema = create_stats_schema(vec![StructField::nullable("user", stats_user)]);

    // Type mismatch in nested field should fail
    assert!(!LogSegment::schema_has_compatible_stats_parsed(
        &checkpoint_schema,
        &stats_schema
    ));
}

#[test]
fn test_schema_has_compatible_stats_parsed_deeply_nested() {
    // Deeply nested: company: { department: { team: { name: string } } }
    let company = schema! {
        nullable "department": {
            nullable "team": { nullable "name": STRING },
        },
    };

    let checkpoint_schema =
        create_checkpoint_schema_with_stats_parsed(vec![StructField::nullable(
            "company",
            company.clone(),
        )]);

    let stats_schema = create_stats_schema(vec![StructField::nullable("company", company)]);

    assert!(LogSegment::schema_has_compatible_stats_parsed(
        &checkpoint_schema,
        &stats_schema
    ));
}

#[test]
fn test_schema_has_compatible_stats_parsed_deeply_nested_type_mismatch() {
    // Type mismatch deep in nested structure
    let checkpoint_company = schema! {
        nullable "department": {
            nullable "team": { nullable "name": INTEGER },
        },
    };

    let checkpoint_schema =
        create_checkpoint_schema_with_stats_parsed(vec![StructField::nullable(
            "company",
            checkpoint_company,
        )]);

    let stats_company = schema! {
        nullable "department": {
            nullable "team": { nullable "name": STRING },
        },
    };

    let stats_schema = create_stats_schema(vec![StructField::nullable("company", stats_company)]);

    // Type mismatch deep in hierarchy should be detected
    assert!(!LogSegment::schema_has_compatible_stats_parsed(
        &checkpoint_schema,
        &stats_schema
    ));
}

#[rstest]
#[case::unshredded(Some(schema! { not_null "metadata": BINARY, not_null "value": BINARY }), true)]
#[case::mismatched_inner_type(
    Some(schema! { not_null "metadata": BINARY, not_null "value": STRING }),
    false
)]
#[case::shredded(
    Some(schema! {
        not_null "metadata": BINARY,
        nullable "value": BINARY,
        nullable "typed_value": LONG,
    }),
    false
)]
#[case::shredded_without_value(
    Some(schema! { not_null "metadata": BINARY, nullable "typed_value": LONG }),
    false
)]
#[case::missing(None, true)]
fn test_schema_has_compatible_stats_parsed_variant_against_struct(
    #[case] checkpoint_variant: Option<StructType>,
    #[case] expected: bool,
) {
    let mut checkpoint_fields = vec![StructField::nullable("id", DataType::LONG)];
    checkpoint_fields.extend(checkpoint_variant.map(|v| StructField::nullable("v", v)));
    let checkpoint_schema = create_checkpoint_schema_with_stats_parsed(checkpoint_fields);
    let stats_schema = create_stats_schema(vec![
        StructField::nullable("id", DataType::LONG),
        StructField::nullable("v", DataType::unshredded_variant()),
    ]);

    assert_eq!(
        LogSegment::schema_has_compatible_stats_parsed(&checkpoint_schema, &stats_schema),
        expected
    );
}

#[cfg(feature = "geo-type-in-dev")]
#[rstest]
#[case::binary(Some(DataType::BINARY), true)]
#[case::geometry(Some(geometry_type("EPSG:4326")), true)]
#[case::different_crs(Some(geometry_type("EPSG:3857")), false)]
#[case::geography(
    Some(geography_type("EPSG:4326", crate::schema::EdgeInterpolationAlgorithm::Spherical)),
    false
)]
#[case::string(Some(DataType::STRING), false)]
#[case::missing(None, true)]
fn geometry_stats_checkpoint_compatibility(
    #[case] available: Option<DataType>,
    #[case] expected: bool,
    #[values(false, true)] nested: bool,
) {
    let fields = |data_type: Option<DataType>| {
        let fields: Vec<_> = data_type
            .map(|dt| StructField::nullable("g", dt))
            .into_iter()
            .collect();
        if nested {
            vec![StructField::nullable("location", schema! { ..(fields) })]
        } else {
            fields
        }
    };
    let checkpoint_schema = create_checkpoint_schema_with_stats_parsed(fields(available));
    let stats_schema = create_stats_schema(fields(Some(geometry_type("EPSG:4326"))));
    assert_eq!(
        LogSegment::schema_has_compatible_stats_parsed(&checkpoint_schema, &stats_schema),
        expected,
    );
}

#[cfg(feature = "geo-type-in-dev")]
#[rstest]
#[case::binary_to_geography(
    DataType::BINARY,
    geography_type("EPSG:4326", crate::schema::EdgeInterpolationAlgorithm::Spherical)
)]
#[case::geometry_to_binary(geometry_type("EPSG:4326"), DataType::BINARY)]
fn geometry_stats_compatibility_does_not_admit_other_conversions(
    #[case] available: DataType,
    #[case] needed: DataType,
) {
    let checkpoint_schema =
        create_checkpoint_schema_with_stats_parsed(vec![StructField::nullable("g", available)]);
    let stats_schema = create_stats_schema(vec![StructField::nullable("g", needed)]);
    assert!(!LogSegment::schema_has_compatible_stats_parsed(
        &checkpoint_schema,
        &stats_schema,
    ));
}

#[cfg(feature = "geo-type-in-dev")]
#[test]
fn binary_geometry_stats_compatibility_does_not_change_partitions_or_schema_casts() {
    let geometry = geometry_type("EPSG:4326");
    let checkpoint = create_checkpoint_schema_with_partition_parsed(vec![StructField::nullable(
        "g",
        DataType::BINARY,
    )]);
    let partitions = schema! { nullable "g": (geometry.clone()) };
    assert!(!LogSegment::schema_has_compatible_partition_values_parsed(
        &checkpoint,
        &partitions,
    ));
    assert!(DataType::BINARY.can_read_as(&geometry).is_err());
}

#[test]
fn test_schema_has_compatible_stats_parsed_long_to_timestamp() {
    // Checkpoint stores timestamp stats as Int64 (no logical type annotation)
    let checkpoint_schema = create_checkpoint_schema_with_stats_parsed(vec![
        StructField::nullable("ts_col", DataType::LONG),
        StructField::nullable("ts_ntz_col", DataType::LONG),
    ]);

    // Stats schema expects Timestamp and TimestampNtz types
    let stats_schema = create_stats_schema(vec![
        StructField::nullable("ts_col", DataType::TIMESTAMP),
        StructField::nullable("ts_ntz_col", DataType::TIMESTAMP_NTZ),
    ]);

    // Long -> Timestamp/TimestampNtz reinterpretation should be accepted
    assert!(LogSegment::schema_has_compatible_stats_parsed(
        &checkpoint_schema,
        &stats_schema
    ));
}

#[test]
fn test_schema_has_compatible_stats_parsed_timestamp_to_long_rejected() {
    // Checkpoint has Timestamp-typed stats
    let checkpoint_schema =
        create_checkpoint_schema_with_stats_parsed(vec![StructField::nullable(
            "ts_col",
            DataType::TIMESTAMP,
        )]);

    // Stats schema expects Long -- narrowing should be rejected
    let stats_schema = create_stats_schema(vec![StructField::nullable("ts_col", DataType::LONG)]);

    assert!(!LogSegment::schema_has_compatible_stats_parsed(
        &checkpoint_schema,
        &stats_schema
    ));
}

#[test]
fn test_schema_has_compatible_stats_parsed_integer_to_date() {
    // Checkpoint stores date stats as Int32 (no DATE logical annotation)
    let checkpoint_schema =
        create_checkpoint_schema_with_stats_parsed(vec![StructField::nullable(
            "date_col",
            DataType::INTEGER,
        )]);

    // Stats schema expects Date type
    let stats_schema = create_stats_schema(vec![StructField::nullable("date_col", DataType::DATE)]);

    // Integer -> Date reinterpretation should be accepted
    assert!(LogSegment::schema_has_compatible_stats_parsed(
        &checkpoint_schema,
        &stats_schema
    ));
}

#[test]
fn test_schema_has_compatible_stats_parsed_date_to_integer_rejected() {
    // Checkpoint has Date-typed stats
    let checkpoint_schema =
        create_checkpoint_schema_with_stats_parsed(vec![StructField::nullable(
            "date_col",
            DataType::DATE,
        )]);

    // Stats schema expects Integer -- narrowing should be rejected
    let stats_schema =
        create_stats_schema(vec![StructField::nullable("date_col", DataType::INTEGER)]);

    assert!(!LogSegment::schema_has_compatible_stats_parsed(
        &checkpoint_schema,
        &stats_schema
    ));
}

// Type widening + checkpoint reinterpretation interaction scenarios.
// Verifies that schema evolution doesn't create false-positive type matches.
#[rstest]
// Standard widening: Integer -> Long in old checkpoint after column was widened
#[case::widening_integer_to_long(DataType::INTEGER, DataType::LONG, true)]
// Checkpoint reinterpretation: Int32 without DATE annotation -> Date
#[case::reinterpret_integer_to_date(DataType::INTEGER, DataType::DATE, true)]
// Checkpoint reinterpretation: Int64 without TIMESTAMP annotation -> Timestamp
#[case::reinterpret_long_to_timestamp(DataType::LONG, DataType::TIMESTAMP, true)]
// Compound: checkpoint dropped Date annotation (Int32) + column widened to Timestamp.
// Integer -> Timestamp is neither a widening nor reinterpretation rule.
#[case::reinterpret_plus_widen_integer_to_timestamp(DataType::INTEGER, DataType::TIMESTAMP, false)]
#[case::reinterpret_plus_widen_integer_to_timestamp_ntz(
    DataType::INTEGER,
    DataType::TIMESTAMP_NTZ,
    false
)]
// Date -> Timestamp is a valid Delta type widening rule, but kernel's can_widen_to does not
// currently support it. This test documents the current behavior.
#[case::date_widened_to_timestamp(DataType::DATE, DataType::TIMESTAMP, false)]
fn test_stats_parsed_widening_and_reinterpretation_interaction(
    #[case] checkpoint_type: DataType,
    #[case] stats_type: DataType,
    #[case] expected: bool,
) {
    let checkpoint_schema =
        create_checkpoint_schema_with_stats_parsed(vec![StructField::nullable(
            "col",
            checkpoint_type,
        )]);
    let stats_schema = create_stats_schema(vec![StructField::nullable("col", stats_type)]);

    assert_eq!(
        LogSegment::schema_has_compatible_stats_parsed(&checkpoint_schema, &stats_schema),
        expected
    );
}

#[test]
fn test_stats_parsed_mixed_widening_and_reinterpretation() {
    // Multiple columns with different compatibility paths should all pass.
    let checkpoint_schema = create_checkpoint_schema_with_stats_parsed(vec![
        StructField::nullable("id", DataType::INTEGER),
        StructField::nullable("ts_col", DataType::LONG),
        StructField::nullable("date_col", DataType::INTEGER),
    ]);
    let stats_schema = create_stats_schema(vec![
        StructField::nullable("id", DataType::LONG),
        StructField::nullable("ts_col", DataType::TIMESTAMP),
        StructField::nullable("date_col", DataType::DATE),
    ]);

    assert!(LogSegment::schema_has_compatible_stats_parsed(
        &checkpoint_schema,
        &stats_schema
    ));
}

#[test]
fn test_stats_parsed_mixed_with_one_incompatible_rejects_all() {
    // One incompatible column (Integer -> Timestamp) rejects the whole schema.
    let checkpoint_schema = create_checkpoint_schema_with_stats_parsed(vec![
        StructField::nullable("id", DataType::INTEGER),
        StructField::nullable("ts_col", DataType::LONG),
        StructField::nullable("bad_col", DataType::INTEGER),
    ]);
    let stats_schema = create_stats_schema(vec![
        StructField::nullable("id", DataType::LONG),
        StructField::nullable("ts_col", DataType::TIMESTAMP),
        StructField::nullable("bad_col", DataType::TIMESTAMP),
    ]);

    assert!(!LogSegment::schema_has_compatible_stats_parsed(
        &checkpoint_schema,
        &stats_schema
    ));
}

// ============================================================================
// create_checkpoint_stream: partitionValues_parsed schema augmentation tests
// ============================================================================

/// Creates a checkpoint batch with `add.partitionValues_parsed` in the parquet schema.
fn add_batch_with_partition_values_parsed(output_schema: SchemaRef) -> Box<ArrowEngineData> {
    let handler = SyncJsonHandler::new(None);
    let json_strings: StringArray = vec![
        r#"{"add":{"path":"part-00000.parquet","partitionValues":{"id":"1"},"partitionValues_parsed":{"id":1},"size":635,"modificationTime":1677811178336,"dataChange":true}}"#,
        r#"{"metaData":{"id":"testId","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"value\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}]}","partitionColumns":["id"],"configuration":{},"createdTime":1677811175819}}"#,
    ]
    .into();
    let parsed = handler
        .parse_json(string_array_to_engine_data(json_strings), output_schema)
        .unwrap();
    ArrowEngineData::try_from_engine_data(parsed).unwrap()
}

#[tokio::test]
async fn test_checkpoint_stream_sets_has_partition_values_parsed() -> KernelResult<()> {
    let (store, log_root) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());

    // Build a schema that includes add.partitionValues_parsed.id: integer
    let checkpoint_schema: SchemaRef = schema_ref! {
        nullable "add": {
            nullable "path": STRING,
            nullable "partitionValues": { STRING => nullable STRING },
            nullable "partitionValues_parsed": { nullable "id": INTEGER },
            nullable "size": LONG,
            nullable "modificationTime": LONG,
            nullable "dataChange": BOOLEAN,
        },
        nullable "metaData": {
            nullable "id": STRING,
            nullable "format": { nullable "provider": STRING },
            nullable "schemaString": STRING,
            nullable "partitionColumns": [ not_null STRING ],
            nullable "configuration": { STRING => nullable STRING },
            nullable "createdTime": LONG,
        },
    };

    add_checkpoint_to_store(
        &store,
        add_batch_with_partition_values_parsed(checkpoint_schema),
        "00000000000000000001.checkpoint.parquet",
    )
    .await?;

    let checkpoint_file = log_root
        .join("00000000000000000001.checkpoint.parquet")?
        .to_string();
    let checkpoint_size =
        get_file_size(&store, "_delta_log/00000000000000000001.checkpoint.parquet").await;

    // Use a read schema that includes the add field
    let read_schema: SchemaRef = schema_ref! {
        nullable "add": {
            nullable "path": STRING,
            nullable "partitionValues": { STRING => nullable STRING },
            nullable "size": LONG,
            nullable "modificationTime": LONG,
            nullable "dataChange": BOOLEAN,
        },
    };

    let log_segment = LogSegment::try_new(
        LogSegmentFiles {
            checkpoint_parts: vec![create_log_path_with_size(&checkpoint_file, checkpoint_size)],
            latest_commit_file: Some(create_log_path("file:///00000000000000000001.json")),
            ..Default::default()
        },
        log_root,
        None,
        None,
    )?;

    // Pass a partition schema to trigger partitionValues_parsed detection
    let partition_schema = schema! { nullable "id": INTEGER };
    let checkpoint_result = log_segment.create_checkpoint_stream(
        &engine,
        read_schema,
        CheckpointReadOptions {
            partition_schema: Some(&partition_schema),
            ..Default::default()
        },
    )?;

    // Verify that checkpoint_info reports partitionValues_parsed as available
    assert!(
        checkpoint_result
            .checkpoint_info
            .has_partition_values_parsed,
        "Expected has_partition_values_parsed to be true"
    );

    // Verify that partitionValues_parsed was added to the checkpoint read schema
    let schema = &checkpoint_result.checkpoint_info.checkpoint_read_schema;
    let add_field = schema.field("add").expect("schema should have 'add' field");
    let DataType::Struct(add_struct) = add_field.data_type() else {
        panic!("add field should be a struct");
    };
    assert!(
        add_struct.field("partitionValues_parsed").is_some(),
        "checkpoint read schema should include add.partitionValues_parsed"
    );

    Ok(())
}

#[tokio::test]
async fn test_checkpoint_stream_no_partition_values_parsed_when_incompatible() -> KernelResult<()> {
    let (store, log_root) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());

    // Write a checkpoint WITHOUT partitionValues_parsed
    add_checkpoint_to_store(
        &store,
        add_batch_simple(get_all_actions_schema().project(&[ADD_NAME])?),
        "00000000000000000001.checkpoint.parquet",
    )
    .await?;

    let checkpoint_file = log_root
        .join("00000000000000000001.checkpoint.parquet")?
        .to_string();
    let checkpoint_size =
        get_file_size(&store, "_delta_log/00000000000000000001.checkpoint.parquet").await;

    let read_schema = get_all_actions_schema().project(&[ADD_NAME])?;

    let log_segment = LogSegment::try_new(
        LogSegmentFiles {
            checkpoint_parts: vec![create_log_path_with_size(&checkpoint_file, checkpoint_size)],
            latest_commit_file: Some(create_log_path("file:///00000000000000000001.json")),
            ..Default::default()
        },
        log_root,
        None,
        None,
    )?;

    // Pass a partition schema — but the checkpoint doesn't have partitionValues_parsed
    let partition_schema = schema! { nullable "id": INTEGER };
    let checkpoint_result = log_segment.create_checkpoint_stream(
        &engine,
        read_schema.clone(),
        CheckpointReadOptions {
            partition_schema: Some(&partition_schema),
            ..Default::default()
        },
    )?;

    // Verify it's false
    assert!(
        !checkpoint_result
            .checkpoint_info
            .has_partition_values_parsed,
        "Expected has_partition_values_parsed to be false"
    );

    // Verify partitionValues_parsed was NOT added to the schema
    let schema = &checkpoint_result.checkpoint_info.checkpoint_read_schema;
    if let Some(add_field) = schema.field("add") {
        let DataType::Struct(add_struct) = add_field.data_type() else {
            panic!("add field should be a struct");
        };
        assert!(
            add_struct.field("partitionValues_parsed").is_none(),
            "checkpoint read schema should NOT include add.partitionValues_parsed"
        );
    }

    Ok(())
}

// ============================================================================
// schema_has_compatible_partition_values_parsed tests
// ============================================================================

/// Helper to create a checkpoint schema with `add.partitionValues_parsed` for testing.
fn create_checkpoint_schema_with_partition_parsed(
    partition_fields: Vec<StructField>,
) -> StructType {
    schema! {
        nullable "add": {
            nullable "path": STRING,
            nullable "partitionValues_parsed": {
                ..(partition_fields),
            },
        },
    }
}

/// Helper to create a checkpoint schema without `partitionValues_parsed`.
fn create_checkpoint_schema_without_partition_parsed() -> StructType {
    schema! { nullable "add": { nullable "path": STRING } }
}

#[test]
fn test_partition_values_parsed_compatible_basic() {
    let checkpoint_schema = create_checkpoint_schema_with_partition_parsed(vec![
        StructField::nullable("date", DataType::DATE),
        StructField::nullable("region", DataType::STRING),
    ]);
    let partition_schema = schema! {
        nullable "date": DATE,
        nullable "region": STRING,
    };
    assert!(LogSegment::schema_has_compatible_partition_values_parsed(
        &checkpoint_schema,
        &partition_schema,
    ));
}

#[test]
fn test_partition_values_parsed_missing_field() {
    let checkpoint_schema =
        create_checkpoint_schema_with_partition_parsed(vec![StructField::nullable(
            "date",
            DataType::DATE,
        )]);
    // Partition schema expects both date and region, but checkpoint only has date.
    // Missing fields are OK — they just won't contribute to row group skipping.
    let partition_schema = schema! {
        nullable "date": DATE,
        nullable "region": STRING,
    };
    assert!(LogSegment::schema_has_compatible_partition_values_parsed(
        &checkpoint_schema,
        &partition_schema,
    ));
}

#[test]
fn test_partition_values_parsed_extra_field() {
    // Checkpoint has extra fields beyond what partition schema needs — fine
    let checkpoint_schema = create_checkpoint_schema_with_partition_parsed(vec![
        StructField::nullable("date", DataType::DATE),
        StructField::nullable("region", DataType::STRING),
        StructField::nullable("extra", DataType::INTEGER),
    ]);
    let partition_schema = schema! { nullable "date": DATE };
    assert!(LogSegment::schema_has_compatible_partition_values_parsed(
        &checkpoint_schema,
        &partition_schema,
    ));
}

#[test]
fn test_partition_values_parsed_type_mismatch() {
    let checkpoint_schema =
        create_checkpoint_schema_with_partition_parsed(vec![StructField::nullable(
            "date",
            DataType::STRING,
        )]);
    let partition_schema = schema! { nullable "date": DATE };
    assert!(!LogSegment::schema_has_compatible_partition_values_parsed(
        &checkpoint_schema,
        &partition_schema,
    ));
}

#[test]
fn test_partition_values_parsed_not_present() {
    let checkpoint_schema = create_checkpoint_schema_without_partition_parsed();
    let partition_schema = schema! { nullable "date": DATE };
    assert!(!LogSegment::schema_has_compatible_partition_values_parsed(
        &checkpoint_schema,
        &partition_schema,
    ));
}

#[test]
fn test_partition_values_parsed_not_a_struct() {
    // partitionValues_parsed is a string instead of a struct
    let checkpoint_schema = schema! {
        nullable "add": {
            nullable "path": STRING,
            nullable "partitionValues_parsed": STRING,
        },
    };
    let partition_schema = schema! { nullable "date": DATE };
    assert!(!LogSegment::schema_has_compatible_partition_values_parsed(
        &checkpoint_schema,
        &partition_schema,
    ));
}

#[test]
fn test_partition_values_parsed_empty_partition_schema() {
    let checkpoint_schema =
        create_checkpoint_schema_with_partition_parsed(vec![StructField::nullable(
            "date",
            DataType::DATE,
        )]);
    // Empty partition schema — any partitionValues_parsed is compatible
    let partition_schema = schema! {};
    assert!(LogSegment::schema_has_compatible_partition_values_parsed(
        &checkpoint_schema,
        &partition_schema,
    ));
}

// ============================================================================
// new_with_commit tests
// ============================================================================

/// Asserts that `new` is `orig` extended with exactly one commit via `LogSegment::new_with_commit`.
fn assert_log_segment_extended(orig: LogSegment, new: LogSegment) {
    // Check: What should have changed
    assert_eq!(orig.end_version + 1, new.end_version);
    assert_eq!(
        orig.listed.ascending_commit_files.len() + 1,
        new.listed.ascending_commit_files.len()
    );
    assert_eq!(
        orig.listed.latest_commit_file.as_ref().unwrap().version + 1,
        new.listed.latest_commit_file.as_ref().unwrap().version
    );

    // Check: What should be the same
    fn normalize(log_segment: LogSegment) -> LogSegment {
        use crate::log_segment_files::LogSegmentFiles;
        LogSegment {
            end_version: 0,
            listed: LogSegmentFiles {
                max_published_version: None,
                ascending_commit_files: vec![],
                latest_commit_file: None,
                ..log_segment.listed
            },
            ..log_segment
        }
    }

    assert_eq!(normalize(orig), normalize(new));
}

#[tokio::test]
async fn test_new_with_commit_published_commit() {
    let log_segment = create_segment_for(LogSegmentConfig {
        published_commit_versions: &[0, 1, 2, 3, 4],
        ..Default::default()
    })
    .await;
    let table_root = Url::parse("memory:///").unwrap();
    let new_commit = ParsedLogPath::create_parsed_published_commit(&table_root, 5);

    let new_log_segment = log_segment
        .clone()
        .new_with_commit_appended(new_commit)
        .unwrap();

    assert_eq!(new_log_segment.listed.max_published_version, Some(5));
    assert_log_segment_extended(log_segment, new_log_segment);
}

#[tokio::test]
async fn test_new_with_commit_staged_commit() {
    let log_segment = create_segment_for(LogSegmentConfig {
        published_commit_versions: &[0, 1, 2, 3, 4],
        ..Default::default()
    })
    .await;
    let table_root = Url::parse("memory:///").unwrap();
    let new_commit = ParsedLogPath::create_parsed_staged_commit(&table_root, 5);

    let new_log_segment = log_segment
        .clone()
        .new_with_commit_appended(new_commit)
        .unwrap();

    assert_eq!(new_log_segment.listed.max_published_version, Some(4));
    assert_log_segment_extended(log_segment, new_log_segment);
}

#[tokio::test]
async fn test_new_with_commit_not_commit_type() {
    let log_segment = create_segment_for(LogSegmentConfig {
        published_commit_versions: &[0, 1, 2, 3, 4],
        ..Default::default()
    })
    .await;
    let checkpoint = create_log_path("file:///_delta_log/00000000000000000005.checkpoint.parquet");

    let result = log_segment.new_with_commit_appended(checkpoint);

    assert_result_error_with_message(
        result,
        "Cannot extend and create new LogSegment. Tail log file is not a commit file.",
    );
}

#[tokio::test]
async fn test_new_with_commit_not_end_version_plus_one() {
    let log_segment = create_segment_for(LogSegmentConfig {
        published_commit_versions: &[0, 1, 2, 3, 4],
        ..Default::default()
    })
    .await;
    let table_root = Url::parse("memory:///").unwrap();

    let wrong_version_commit = ParsedLogPath::create_parsed_published_commit(&table_root, 10);
    let result = log_segment.new_with_commit_appended(wrong_version_commit);

    assert_result_error_with_message(
        result,
        "Cannot extend and create new LogSegment. Tail commit file version (10) does not equal LogSegment end_version (4) + 1.",
    );
}

// ============================================================================
// try_new_with_checkpoint tests
// ============================================================================

#[rstest]
#[case::non_checkpoint_file(
    "file:///_delta_log/00000000000000000002.json",
    "Path is not a single-file checkpoint"
)]
#[case::multi_part_checkpoint(
    "file:///_delta_log/00000000000000000002.checkpoint.0000000001.0000000002.parquet",
    "Path is not a single-file checkpoint"
)]
#[case::wrong_version(
    "file:///_delta_log/00000000000000000005.checkpoint.parquet",
    "Checkpoint version (5) does not equal LogSegment end_version (2)"
)]
#[tokio::test]
async fn test_try_new_with_checkpoint_rejects_invalid_path(
    #[case] path: &str,
    #[case] expected_error: &str,
) {
    let log_segment = create_segment_for(LogSegmentConfig {
        published_commit_versions: &[0, 1, 2],
        ..Default::default()
    })
    .await;
    let result = log_segment.try_new_with_checkpoint(create_log_path(path));
    assert_result_error_with_message(result, expected_error);
}

#[rstest]
#[case::no_crc(None, None)]
#[case::stale_crc_cleared(Some(1), None)]
#[case::crc_at_checkpoint_retained(Some(2), Some(2))]
#[tokio::test]
async fn test_try_new_with_checkpoint(
    #[values(
        "checkpoint.parquet",
        "checkpoint.3a0d65cd-4056-49b8-937b-95f9e3ee90e5.parquet"
    )]
    ckpt_suffix: &str,
    #[case] crc_version: Option<u64>,
    #[case] expected_crc_version: Option<u64>,
) {
    const CHECKPOINT_VERSION: u64 = 2;
    let ckpt_url = format!("file:///_delta_log/{CHECKPOINT_VERSION:020}.{ckpt_suffix}");

    let mut log_segment = create_segment_for(LogSegmentConfig {
        published_commit_versions: &[0, 1, 2],
        compaction_versions: &[(0, 2)],
        ..Default::default()
    })
    .await;
    if let Some(v) = crc_version {
        // Bypass try_new_with_crc_file's end_version check so we can plant a stale CRC.
        log_segment.listed.latest_crc_file =
            Some(create_log_path(&format!("file:///_delta_log/{v:020}.crc")));
    }
    assert!(!log_segment.listed.ascending_commit_files.is_empty());
    assert!(!log_segment.listed.ascending_compaction_files.is_empty());

    let result = log_segment
        .try_new_with_checkpoint(create_log_path(&ckpt_url))
        .unwrap();

    assert_eq!(result.checkpoint_version, Some(CHECKPOINT_VERSION));
    assert_eq!(result.listed.checkpoint_parts.len(), 1);
    assert_eq!(
        result.listed.checkpoint_parts[0].version,
        CHECKPOINT_VERSION
    );
    assert!(result.listed.ascending_commit_files.is_empty());
    assert!(result.listed.ascending_compaction_files.is_empty());
    assert!(result.last_checkpoint_metadata.is_none());
    assert_eq!(
        result.listed.latest_crc_file.as_ref().map(|c| c.version),
        expected_crc_version
    );

    // latest_commit_file is preserved for ICT access even though commits are cleared
    assert_eq!(
        result.listed.latest_commit_file.as_ref().map(|f| f.version),
        log_segment
            .listed
            .latest_commit_file
            .as_ref()
            .map(|f| f.version)
    );

    // Structural fields are preserved
    assert_eq!(result.end_version, log_segment.end_version);
    assert_eq!(result.log_root, log_segment.log_root);
}

// ============================================================================
// try_new_with_crc_file tests
// ============================================================================

#[rstest]
#[case::non_crc_file(
    "file:///_delta_log/00000000000000000002.json",
    "Path is not a CRC file"
)]
#[case::wrong_version(
    "file:///_delta_log/00000000000000000005.crc",
    "CRC version (5) does not equal LogSegment end_version (2)"
)]
#[tokio::test]
async fn test_try_new_with_crc_file_rejects_invalid_path(
    #[case] path: &str,
    #[case] expected_error: &str,
) {
    let log_segment = create_segment_for(LogSegmentConfig {
        published_commit_versions: &[0, 1, 2],
        ..Default::default()
    })
    .await;
    let url = Url::parse(path).unwrap();
    let crc_path = ParsedLogPath::new(url).unwrap();
    let result = log_segment.try_new_with_crc_file(crc_path);
    assert_result_error_with_message(result, expected_error);
}

#[tokio::test]
async fn test_try_new_with_crc_file_sets_crc_and_preserves_other_fields() {
    let log_segment = create_segment_for(LogSegmentConfig {
        published_commit_versions: &[0, 1, 2],
        checkpoint_version: Some(1),
        ..Default::default()
    })
    .await;
    let url = Url::parse("file:///_delta_log/00000000000000000002.crc").unwrap();
    let crc_path = ParsedLogPath::new(url).unwrap();
    let result = log_segment.try_new_with_crc_file(crc_path).unwrap();

    let crc_file = result.listed.latest_crc_file.as_ref().unwrap();
    assert_eq!(crc_file.version, 2);

    // Everything else is preserved
    assert_eq!(result.end_version, log_segment.end_version);
    assert_eq!(result.checkpoint_version, log_segment.checkpoint_version);
    assert_eq!(
        result.listed.ascending_commit_files.len(),
        log_segment.listed.ascending_commit_files.len()
    );
    assert_eq!(
        result.listed.checkpoint_parts.len(),
        log_segment.listed.checkpoint_parts.len()
    );
    assert_eq!(result.log_root, log_segment.log_root);
}

// ============================================================================
// Commit publication tests
// ============================================================================

/// With published commits 0 and 1 and staged commits 1 and 2, publishing through 2 replaces both
/// staged paths. Commit 1's path must change even though commit 1 was already published.
/// Commits newer than `published_through` must keep their staged paths.
#[rstest]
#[case::one_commit_already_published(&[0, 1], &[1, 2], Some(2), true)]
#[case::commit_2_stays_staged(&[0], &[1, 2], Some(1), true)]
#[case::none_published(&[], &[0, 1], None, false)]
#[case::version_zero(&[], &[0], Some(0), true)]
#[case::all_staged(&[], &[0, 1], Some(1), true)]
#[case::all_paths_already_published(&[0, 1, 2], &[], Some(2), false)]
#[case::published_commits_with_staged_paths(&[0, 1, 2], &[1, 2], Some(2), true)]
#[tokio::test]
async fn test_new_as_published_uses_published_file_metadata(
    #[case] published_commit_versions: &[Version],
    #[case] staged_commit_versions: &[Version],
    #[case] published_through: Option<Version>,
    #[case] expect_updated: bool,
) {
    // GIVEN: a commit version may have both a published file and a catalog-supplied staged file.
    let mut original = create_segment_for(LogSegmentConfig {
        published_commit_versions,
        staged_commit_versions,
        ..Default::default()
    })
    .await;
    // Only destinations eligible for replacement exist; reading any other path must fail.
    let paths: Vec<_> = staged_commit_versions
        .iter()
        .filter(|version| published_through.is_some_and(|through| **version <= through))
        .map(|version| delta_path_for_version(*version, "json"))
        .collect();
    let (engine, _) = build_log_with_paths_and_checkpoint_impl(&paths, None).await;
    let storage = engine.storage_handler();
    let engine = if expect_updated {
        CountingEngine::new_only_storage_io(engine)
    } else {
        CountingEngine::new_no_io(engine)
    };
    for file in original
        .listed
        .ascending_commit_files
        .iter_mut()
        .chain(original.listed.latest_commit_file.iter_mut())
    {
        file.location.size = 123 + file.version;
        if file.file_type == StagedCommit
            && published_through.is_some_and(|version| file.version <= version)
        {
            let destination = original
                .log_root
                .join(&published_commit_file_name(file.version))
                .unwrap();
            file.location.last_modified = storage.head(&destination).unwrap().last_modified - 1000;
        }
    }
    let source = original.clone();

    // WHEN: replace staged references through the published version.
    let mut num_metadata_lookups = 0;
    let updated = original
        .new_as_published(&engine, published_through, &mut num_metadata_lookups)
        .unwrap();

    // THEN: use destination metadata only for eligible references.
    assert_eq!(num_metadata_lookups, paths.len() as u64);
    assert_eq!(updated.is_some(), expect_updated);
    let published = updated.as_ref().unwrap_or(&original);

    let assert_reference = |before: &ParsedLogPath, after: &ParsedLogPath| {
        if before.file_type == StagedCommit
            && published_through.is_some_and(|version| before.version <= version)
        {
            let filename = format!("{:020}.json", before.version);
            assert_eq!(
                after.location.location,
                original.log_root.join(&filename).unwrap()
            );
            assert_eq!(after.filename, filename);
            assert_eq!(after.extension, "json");
            assert_eq!(after.file_type, Commit);
            assert_eq!(after.version, before.version);
            let expected = storage.head(&after.location.location).unwrap();
            assert_eq!(after.location, expected);
            assert_eq!(
                after.location.last_modified - before.location.last_modified,
                1000
            );
            assert_ne!(after.location.size, before.location.size);
        } else {
            assert_eq!(after, before);
        }
    };
    assert_eq!(
        published.listed.ascending_commit_files.len(),
        original.listed.ascending_commit_files.len()
    );
    for (before, after) in original
        .listed
        .ascending_commit_files
        .iter()
        .zip(&published.listed.ascending_commit_files)
    {
        assert_reference(before, after);
    }
    assert_reference(
        original.listed.latest_commit_file.as_ref().unwrap(),
        published.listed.latest_commit_file.as_ref().unwrap(),
    );
    assert_eq!(published.listed.max_published_version, published_through);
    assert_eq!(published.end_version, original.end_version);
    assert_eq!(published.log_root, original.log_root);
    assert_eq!(original, source);
    let counting = CountingEngine::new_no_io(Arc::new(SyncEngine::new()));
    assert!(
        published
            .new_as_published(&counting, published_through, &mut 0)
            .unwrap()
            .is_none()
    );
}

/// A checkpoint at version 2 supplies all log actions, so `ascending_commit_files` is empty.
/// `latest_commit_file` can still name staged commit 2 for in-commit timestamp reads.
/// Replace that path only when version 2 is known to be published.
#[rstest]
#[case::none_published(None, StagedCommit, false)]
#[case::published_before_checkpoint(Some(1), StagedCommit, true)]
#[case::checkpoint_commit_published(Some(2), Commit, true)]
#[tokio::test]
async fn test_new_as_published_with_checkpoint_at_snapshot_version(
    #[case] published_through: Option<Version>,
    #[case] expected_type: LogPathFileType,
    #[case] expected_updated: bool,
    #[values(false, true)] retain_latest: bool,
) {
    // GIVEN: a checkpoint at the snapshot version, with or without latest_commit_file.
    let mut original = create_segment_for(LogSegmentConfig {
        checkpoint_version: Some(2),
        staged_commit_versions: &[2],
        ..Default::default()
    })
    .await;
    original.listed.latest_crc_file = Some(create_log_path(
        "memory:///_delta_log/00000000000000000002.crc",
    ));
    original.last_checkpoint_metadata = Some(LastCheckpointHint {
        version: 2,
        ..Default::default()
    });
    if !retain_latest {
        original.listed.latest_commit_file = None;
    }

    let (engine, _) =
        build_log_with_paths_and_checkpoint_impl(&[delta_path_for_version(2, "json")], None).await;
    let storage = engine.storage_handler();
    let engine = if retain_latest && published_through == Some(2) {
        CountingEngine::new_only_storage_io(engine)
    } else {
        CountingEngine::new_no_io(engine)
    };
    let updated = original
        .new_as_published(&engine, published_through, &mut 0)
        .unwrap();

    assert_eq!(updated.is_some(), expected_updated);
    let published = updated.as_ref().unwrap_or(&original);

    assert!(published.listed.ascending_commit_files.is_empty());
    assert_eq!(published.checkpoint_version, original.checkpoint_version);
    assert_eq!(
        published.listed.checkpoint_parts,
        original.listed.checkpoint_parts
    );
    assert_eq!(
        published.listed.latest_crc_file,
        original.listed.latest_crc_file
    );
    assert_eq!(
        published.last_checkpoint_metadata,
        original.last_checkpoint_metadata
    );
    assert_eq!(
        published.listed.ascending_compaction_files,
        original.listed.ascending_compaction_files
    );
    assert_eq!(published.listed.max_published_version, published_through);
    assert_eq!(
        published
            .listed
            .latest_commit_file
            .as_ref()
            .map(|file| file.file_type.clone()),
        retain_latest.then_some(expected_type)
    );
    if retain_latest && published_through == Some(2) {
        let latest = published.listed.latest_commit_file.as_ref().unwrap();
        assert_eq!(
            latest.location,
            storage.head(&latest.location.location).unwrap()
        );
    }
}

#[rstest]
#[case::first_destination_missing(2)]
#[case::last_destination_missing(1)]
#[tokio::test]
async fn test_new_as_published_missing_destination_preserves_original(
    #[case] present_version: Version,
) {
    let original = create_segment_for(LogSegmentConfig {
        published_commit_versions: &[0],
        staged_commit_versions: &[1, 2],
        ..Default::default()
    })
    .await;
    let source = original.clone();
    let (engine, _) = build_log_with_paths_and_checkpoint_impl(
        &[delta_path_for_version(present_version, "json")],
        None,
    )
    .await;

    let engine = CountingEngine::new_only_storage_io(engine);
    let mut num_metadata_lookups = 0;
    let result = original.new_as_published(&engine, Some(2), &mut num_metadata_lookups);
    assert!(matches!(result, Err(KernelError::FileNotFound(_))));
    assert_eq!(
        num_metadata_lookups,
        if present_version == 1 { 2 } else { 1 }
    );
    assert_eq!(original, source);
}

#[rstest]
#[case::after_snapshot_version(Some(3))]
#[case::before_published_version(Some(0))]
#[case::missing_published_version(None)]
#[tokio::test]
async fn test_new_as_published_rejects_invalid_published_version(
    #[case] published_through: Option<Version>,
) {
    // GIVEN: commits 0 and 1 are published; staged commit 2 is not.
    let original = create_segment_for(LogSegmentConfig {
        published_commit_versions: &[0, 1],
        staged_commit_versions: &[2],
        ..Default::default()
    })
    .await;

    // WHEN: publication would exceed version 2 or forget that version 1 is already published.
    let counting = CountingEngine::new_no_io(Arc::new(SyncEngine::new()));
    let result = original.new_as_published(&counting, published_through, &mut 0);

    // THEN: reject the invalid published version.
    assert!(matches!(result, Err(KernelError::InvalidLogSegment(_))));
}

#[tokio::test]
async fn test_new_as_published_preserves_checkpoints_and_log_compactions() {
    // GIVEN: a checkpoint at 0, a log compaction for 1-2, and staged paths for published commits
    // 2-3.
    let original = create_segment_for(LogSegmentConfig {
        published_commit_versions: &[0, 1, 2, 3],
        staged_commit_versions: &[2, 3],
        checkpoint_version: Some(0),
        ..Default::default()
    })
    .await;
    // Snapshot listing excludes compactions, so construct the retained reference directly.
    let mut listed = original.listed;
    listed.ascending_compaction_files.push(create_log_path(
        "memory:///_delta_log/00000000000000000001.00000000000000000002.compacted.json",
    ));
    let original = LogSegment::try_new(
        listed,
        original.log_root,
        Some(original.end_version),
        original.last_checkpoint_metadata,
    )
    .unwrap();
    assert!(!original.listed.ascending_compaction_files.is_empty());
    assert!(!original.listed.checkpoint_parts.is_empty());

    let (engine, _) = build_log_with_paths_and_checkpoint_impl(
        &[
            delta_path_for_version(2, "json"),
            delta_path_for_version(3, "json"),
        ],
        None,
    )
    .await;
    let engine = CountingEngine::new_only_storage_io(engine);
    let published = original
        .new_as_published(&engine, Some(3), &mut 0)
        .unwrap()
        .unwrap();

    // THEN: the checkpoint and log compaction files are unchanged.
    assert_eq!(
        published.listed.ascending_compaction_files,
        original.listed.ascending_compaction_files
    );
    assert_eq!(
        published.listed.checkpoint_parts,
        original.listed.checkpoint_parts
    );
}

#[tokio::test]
async fn test_get_unpublished_catalog_commits() {
    let log_segment = create_segment_for(LogSegmentConfig {
        published_commit_versions: &[0, 1, 2],
        staged_commit_versions: &[2, 3, 4],
        ..Default::default()
    })
    .await;

    assert_eq!(log_segment.listed.max_published_version, Some(2));
    let unpublished = log_segment.get_unpublished_catalog_commits().unwrap();
    let versions: Vec<_> = unpublished.iter().map(|c| c.version()).collect();
    assert_eq!(versions, vec![3, 4]);
}

// ============================================================================
// Tests: segment_after_version
// ============================================================================

#[rstest]
#[case::from_zero(&[0, 1, 2], None, 2, true)]
#[case::empty_from_zero(&[], None, 0, false)]
#[case::missing_zero(&[1, 2], None, 2, false)]
#[case::interior_gap(&[0, 2], None, 2, false)]
#[case::missing_end(&[0, 1], None, 2, false)]
#[case::bounded_range(&[0, 1, 2, 3], Some(0), 2, true)]
#[case::gap_before_bound(&[0, 2], Some(1), 2, true)]
#[case::gap_after_bound(&[0, 2], Some(0), 2, false)]
#[case::empty_range(&[], Some(2), 2, true)]
#[case::reversed_range(&[1, 2], Some(2), 1, false)]
#[case::maximum_empty_range(&[], Some(Version::MAX), Version::MAX, true)]
fn original_commit_coverage_respects_range_bounds(
    #[case] commits: &[Version],
    #[case] after: Option<Version>,
    #[case] through: Version,
    #[case] covered: bool,
) {
    // Given an original-commit inventory and requested range.
    let segment = LogSegment {
        end_version: through,
        checkpoint_version: None,
        log_root: Url::parse("memory:///_delta_log/").unwrap(),
        last_checkpoint_metadata: None,
        listed: LogSegmentFiles {
            ascending_commit_files: commits
                .iter()
                .map(|v| create_log_path(&format!("memory:///_delta_log/{v:020}.json")))
                .collect(),
            ..Default::default()
        },
    };
    // When checking the range, then gaps and empty/reversed bounds have explicit semantics.
    assert_eq!(segment.has_original_commits(after, through), covered);
}

#[rstest]
#[case::whole_segment(None, None, Some(vec![5, 4, 3, 2, 1, 0]), None)]
#[case::after_checkpoint(Some(0), None, Some(vec![5, 4, 3, 2, 1]), None)]
#[case::before_checkpoint(Some(3), Some(1), None, None)]
#[case::inside_compaction(None, Some(1), Some(vec![5, 4, 3, 2]), None)]
#[case::after_compaction(None, Some(2), Some(vec![5, 4, 3]), Some(vec![5, 4, 3]))]
#[case::empty_tail(None, Some(5), Some(vec![]), Some(vec![]))]
#[tokio::test]
async fn original_commit_paths_require_only_the_requested_range(
    #[case] checkpoint: Option<Version>,
    #[case] after: Option<Version>,
    #[case] complete_versions: Option<Vec<Version>>,
    #[case] compacted_versions: Option<Vec<Version>>,
    #[values(false, true)] omit_covered_originals: bool,
) {
    // Given a segment whose compaction-covered original commits may be omitted.
    let mut segment = create_segment_for(LogSegmentConfig {
        published_commit_versions: &[0, 1, 2, 3, 4],
        staged_commit_versions: &[5],
        compaction_versions: &[(1, 2)],
        checkpoint_version: checkpoint,
        ..Default::default()
    })
    .await;
    if omit_covered_originals {
        segment
            .listed
            .ascending_commit_files
            .retain(|file| !(1..=2).contains(&file.version));
    }
    let expected = if omit_covered_originals {
        compacted_versions
    } else {
        complete_versions
    };
    // When requesting original commits for the whole segment or a bounded tail.
    let paths = segment.original_commit_paths(after);
    // Then only missing original commits within that range cause an error.
    match expected {
        Some(expected) => {
            let versions: Vec<_> = paths.unwrap().iter().map(|path| path.version).collect();
            assert_eq!(versions, expected);
        }
        None => {
            let error = paths.unwrap_err();
            let expected_start = after.or(checkpoint).map_or(0, |v| v + 1);
            assert!(matches!(
                error.without_backtrace(),
                KernelError::OriginalCommitsUnavailable { start_version, end_version: 5 }
                    if *start_version == expected_start
            ));
        }
    }
}

fn extract_commit_versions(seg: &LogSegment) -> Vec<u64> {
    seg.listed
        .ascending_commit_files
        .iter()
        .map(|c| c.version)
        .collect()
}

fn extract_compaction_ranges(seg: &LogSegment) -> Vec<(u64, u64)> {
    seg.listed
        .ascending_compaction_files
        .iter()
        .map(|c| match c.file_type {
            LogPathFileType::CompactedCommit { hi } => (c.version, hi),
            _ => panic!("expected compaction"),
        })
        .collect()
}

struct CrcPruningCase {
    commits: &'static [u64],
    compactions: &'static [(u64, u64)],
    checkpoint: Option<u64>,
    crc_version: u64,
    after_commits: &'static [u64],
    after_compactions: &'static [(u64, u64)],
}

#[rstest::rstest]
//                      0  1  2  3  4  5  6  7  8  9
// commits:             x  x  x  x  x  x  x  x  x  x
// crc:                             |
// after commits:                      x  x  x  x  x
#[case::only_deltas_no_checkpoint(CrcPruningCase {
    commits: &[0, 1, 2, 3, 4, 5, 6, 7, 8, 9],
    compactions: &[],
    checkpoint: None,
    crc_version: 4,
    after_commits: &[5, 6, 7, 8, 9],
    after_compactions: &[],
})]
//                      0  1  2  3  4  5  6  7  8  9
// checkpoint:                |
// commits:                      x  x  x  x  x  x  x
// crc:                             |
// after commits:                      x  x  x  x  x
#[case::only_deltas_with_checkpoint(CrcPruningCase {
    commits: &[3, 4, 5, 6, 7, 8, 9],
    compactions: &[],
    checkpoint: Some(2),
    crc_version: 4,
    after_commits: &[5, 6, 7, 8, 9],
    after_compactions: &[],
})]
//                      0  1  2  3  4  5  6  7  8  9
// commits:             x  x  x  x  x  x  x  x  x  x
// compactions:                        [-----]
// crc:                             |
// after commits:                      x  x  x  x  x
// after compactions:                  [-----]
#[case::compaction_after_crc(CrcPruningCase {
    commits: &[0, 1, 2, 3, 4, 5, 6, 7, 8, 9],
    compactions: &[(5, 7)],
    checkpoint: None,
    crc_version: 4,
    after_commits: &[5, 6, 7, 8, 9],
    after_compactions: &[(5, 7)],
})]
//                      0  1  2  3  4  5  6  7  8  9
// commits:             x  x  x  x  x  x  x  x  x  x
// compactions:               [-----------]
// crc:                             |
// after commits:                      x  x  x  x  x
#[case::compaction_overlaps_crc(CrcPruningCase {
    commits: &[0, 1, 2, 3, 4, 5, 6, 7, 8, 9],
    compactions: &[(2, 6)],
    checkpoint: None,
    crc_version: 4,
    after_commits: &[5, 6, 7, 8, 9],
    after_compactions: &[],
})]
//                      0  1  2  3  4  5  6  7  8  9
// commits:             x  x  x  x  x  x  x  x  x  x
// compactions:         [-----]
// crc:                             |
// after commits:                      x  x  x  x  x
#[case::compaction_before_crc(CrcPruningCase {
    commits: &[0, 1, 2, 3, 4, 5, 6, 7, 8, 9],
    compactions: &[(0, 2)],
    checkpoint: None,
    crc_version: 4,
    after_commits: &[5, 6, 7, 8, 9],
    after_compactions: &[],
})]
#[case::empty_tail(CrcPruningCase {
    commits: &[0, 1],
    compactions: &[],
    checkpoint: None,
    crc_version: 1,
    after_commits: &[],
    after_compactions: &[],
})]
#[tokio::test]
async fn test_segment_crc_filtering(
    #[case] case: CrcPruningCase,
    #[values(false, true)] omit_covered_originals: bool,
) {
    // Given a CRC boundary and optional original commits covered by compaction commits.
    let mut seg = create_segment_for(LogSegmentConfig {
        published_commit_versions: case.commits,
        compaction_versions: case.compactions,
        checkpoint_version: case.checkpoint,
        ..Default::default()
    })
    .await;

    let keep_original = |v: &Version| {
        !omit_covered_originals
            || !case
                .compactions
                .iter()
                .any(|&(lo, hi)| (lo..=hi).contains(v))
    };
    seg.listed
        .ascending_commit_files
        .retain(|p| keep_original(&p.version));
    // When pruning the segment to the tail after the CRC.
    let result = seg.segment_after_version(case.crc_version);
    // Then a boundary through a compaction requires original commits to cover the split.
    if omit_covered_originals
        && case
            .compactions
            .iter()
            .any(|&(lo, hi)| lo <= case.crc_version && case.crc_version < hi)
    {
        let error = result.unwrap_err();
        assert!(
            matches!(error.without_backtrace(), KernelError::MissingVersion(v) if *v == case.crc_version + 1)
        );
        return;
    }
    let after = result.unwrap();
    assert_eq!(
        extract_commit_versions(&after),
        case.after_commits
            .iter()
            .copied()
            .filter(keep_original)
            .collect_vec()
    );
    assert_eq!(extract_compaction_ranges(&after), case.after_compactions);
    assert!(after.checkpoint_version.is_none());
    assert!(after.listed.checkpoint_parts.is_empty());
    let originals = after.original_commit_paths(None);
    if omit_covered_originals && !case.after_compactions.is_empty() {
        assert_result_error_with_message(originals, "original commit metadata is unavailable");
    } else {
        assert_eq!(
            originals.unwrap().iter().map(|p| p.version).collect_vec(),
            case.after_commits.iter().rev().copied().collect_vec()
        );
    }
}

#[rstest::rstest]
#[case::empty_schema(schema! {}, None)]
#[case::add_field(
    schema! { nullable ADD_NAME: {} },
    Some(Arc::new(
        col!(ADD_NAME, "path").is_not_null(),
    )),
)]
#[case::remove_field(
    schema! { nullable REMOVE_NAME: {} },
    Some(Arc::new(
        col!(REMOVE_NAME, "path").is_not_null(),
    )),
)]
#[case::action_without_required_leaf_returns_none(
    schema! { nullable COMMIT_INFO_NAME: {} },
    None,
)]
#[case::add_and_remove_fields(
    schema! {
        nullable ADD_NAME: {},
        nullable REMOVE_NAME: {},
    },
    Some(Arc::new(Predicate::or(
        col!(ADD_NAME, "path").is_not_null(),
        col!(REMOVE_NAME, "path").is_not_null(),
    ))),
)]
#[case::witness_and_witnessless_field_returns_none(
    schema! {
        nullable METADATA_NAME: {},
        nullable COMMIT_INFO_NAME: {},
    },
    None,
)]
#[case::known_and_unknown_field_returns_none(
    schema! {
        nullable ADD_NAME: {},
        nullable "futureAction": {},
    },
    None,
)]
fn test_checkpoint_action_projection_predicate(
    #[case] schema: StructType,
    #[case] expected: Option<PredicateRef>,
) {
    assert_eq!(checkpoint_action_projection_predicate(&schema), expected);
}

#[rstest]
#[case::neither(false, false)]
#[case::projection_only(true, false)]
#[case::metadata_only(false, true)]
#[case::both(true, true)]
fn test_combine_checkpoint_predicates(
    #[case] include_projection: bool,
    #[case] include_metadata: bool,
) {
    let projection = Arc::new(col!(ADD_NAME, "path").is_not_null());
    let metadata = Arc::new(col!(ADD_NAME, "size").is_not_null());
    let expected = match (include_projection, include_metadata) {
        (false, false) => None,
        (true, false) => Some(projection.clone()),
        (false, true) => Some(metadata.clone()),
        (true, true) => Some(Arc::new(Predicate::and(
            (*projection).clone(),
            (*metadata).clone(),
        ))),
    };

    assert_eq!(
        combine_checkpoint_predicates(
            include_projection.then_some(projection),
            include_metadata.then_some(metadata),
        ),
        expected,
    );
}

/// Verify that `read_actions` correctly handles null values in map fields across all
/// action types. The Delta protocol allows null values in `partitionValues` maps (a null
/// partition value means the partition column is null for that file) and in `tags` maps.
///
/// Spark defaults all `Map[String, String]` types to `valueContainsNull = true`, and
/// checkpoint writing calls `schema.asNullable` which forces all maps nullable. The
/// schema must match this behavior.
///
/// This test reads JSON actions through `DefaultEngine` + `InMemory` store +
/// `log_segment.read_actions()`, then re-validates the resulting Arrow `StructArray` with
/// `StructArray::try_new`. Without the fix, non-nullable map value fields cause:
///   "Found unmasked nulls for non-nullable StructArray field 'value'"
#[rstest]
// remove.partitionValues.month: null
#[case::remove_partition_values(
    "remove",
    "partitionValues",
    r#"{"remove":{"path":"file.parquet","deletionTimestamp":1000,"dataChange":true,"extendedFileMetadata":true,"partitionValues":{"year":"2024","month":null},"size":100}}"#
)]
// remove.tags.key2: null
#[case::remove_tags(
    "remove",
    "tags",
    r#"{"remove":{"path":"file.parquet","deletionTimestamp":1000,"dataChange":true,"tags":{"key1":"val1","key2":null}}}"#
)]
// add.partitionValues.month: null
#[case::add_partition_values(
    "add",
    "partitionValues",
    r#"{"add":{"path":"file.parquet","partitionValues":{"year":"2024","month":null},"size":100,"modificationTime":1000,"dataChange":true}}"#
)]
// add.tags.key2: null
#[case::add_tags(
    "add",
    "tags",
    r#"{"add":{"path":"file.parquet","partitionValues":{},"size":100,"modificationTime":1000,"dataChange":true,"tags":{"key1":"val1","key2":null}}}"#
)]
// cdc.partitionValues.month: null
#[case::cdc_partition_values(
    "cdc",
    "partitionValues",
    r#"{"cdc":{"path":"file.parquet","partitionValues":{"year":"2024","month":null},"size":100,"dataChange":false}}"#
)]
// cdc.tags.key2: null
#[case::cdc_tags(
    "cdc",
    "tags",
    r#"{"cdc":{"path":"file.parquet","partitionValues":{},"size":100,"dataChange":false,"tags":{"key1":"val1","key2":null}}}"#
)]
// sidecar.tags.key2: null
#[case::sidecar_tags(
    "sidecar",
    "tags",
    r#"{"sidecar":{"path":"sidecar.parquet","sizeInBytes":100,"modificationTime":1000,"tags":{"key1":"val1","key2":null}}}"#
)]
// checkpointMetadata.tags.key2: null
#[case::checkpoint_metadata_tags(
    "checkpointMetadata",
    "tags",
    r#"{"checkpointMetadata":{"version":0,"tags":{"key1":"val1","key2":null}}}"#
)]
// commitInfo.operationParameters.description: null
#[case::commit_info_operation_parameters(
    "commitInfo",
    "operationParameters",
    r#"{"commitInfo":{"timestamp":1000,"operation":"WRITE","operationParameters":{"mode":"ErrorIfExists","description":null}}}"#
)]
// metaData.configuration.key2: null
#[should_panic(expected = "Found unmasked nulls for non-nullable StructArray field")]
#[case::metadata_configuration_known_issue(
    "metaData",
    "configuration",
    r#"{"metaData":{"id":"test","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[]}","partitionColumns":[],"configuration":{"key1":"val1","key2":null},"createdTime":1000}}"#
)]
// metaData.format.options.k: null
#[should_panic(expected = "Found unmasked nulls for non-nullable StructArray field")]
#[case::metadata_format_options_known_issue(
    "metaData",
    "format.options",
    r#"{"metaData":{"id":"test","format":{"provider":"parquet","options":{"k":null}},"schemaString":"{\"type\":\"struct\",\"fields\":[]}","partitionColumns":[],"configuration":{},"createdTime":1000}}"#
)]
#[tokio::test]
async fn read_actions_with_null_map_values(
    #[case] action_name: &str,
    #[case] map_field: &str,
    #[case] json_action: &str,
) {
    use crate::arrow::array::{Array, AsArray, MapArray, StructArray};

    let store = Arc::new(InMemory::new());
    let log_root = Url::parse("memory:///_delta_log/").unwrap();

    // Write a single commit file with the action containing null map values.
    store
        .put(
            &delta_path_for_version(0, "json"),
            json_action.to_string().into(),
        )
        .await
        .unwrap();

    // Build engine and read actions -- same as DeltaActionExtractor::get_actions.
    let engine = SyncEngine::new_with_store(store);
    let log_segment =
        LogSegment::for_table_changes(engine.storage_handler().as_ref(), log_root, 0, Some(0))
            .unwrap();

    // Use all_actions_schema to cover sidecar and checkpointMetadata (checkpoint-only actions).
    let action_schema = get_all_actions_schema().clone();
    let action_batches = log_segment
        .read_actions(&engine, action_schema)
        .expect("read_actions should succeed");

    // Iterate batches and verify the map value field is nullable.
    let mut found = false;
    for batch_result in action_batches {
        let actions_batch = batch_result.expect("Iterating action batches should succeed");

        let data_any = actions_batch.actions.into_any();
        let arrow_data = data_any
            .downcast_ref::<ArrowEngineData>()
            .expect("ArrowEngineData");
        let rb = arrow_data.record_batch();

        let Some(action_col) = rb.column_by_name(action_name) else {
            continue;
        };
        let map_path = map_field.split('.').collect_vec();
        let map_col = extract_column_ref(action_col.as_struct(), &map_path)
            .unwrap_or_else(|e| panic!("{action_name}.{map_field}: {e}"));
        let map_array = map_col
            .as_any()
            .downcast_ref::<MapArray>()
            .unwrap_or_else(|| panic!("{action_name}.{map_field} should be a MapArray"));
        // Re-validate the entries StructArray with its own schema, same as what Arrow's
        // IPC deserializer does. Without the fix, this fails with:
        // "Found unmasked nulls for non-nullable StructArray field 'value'"
        let entries = map_array.entries();
        StructArray::try_new(
            entries.fields().clone(),
            entries.columns().to_vec(),
            entries.nulls().cloned(),
        )
        .unwrap_or_else(|e| {
            panic!(
                "{action_name}.{map_field} entries StructArray re-validation failed: {e}. \
                 This means the schema has non-nullable value field but the data has nulls."
            )
        });
        found = true;
    }
    assert!(found, "Should have found a {action_name} action batch");
}

#[test]
fn new_for_version_zero_creates_valid_log_segment() {
    let log_root = Url::parse("memory:///_delta_log/").unwrap();
    let commit_path = create_log_path("memory:///_delta_log/00000000000000000000.json");
    let segment = super::LogSegment::new_for_version_zero(log_root.clone(), commit_path).unwrap();
    assert_eq!(segment.end_version, 0);
    assert_eq!(segment.log_root, log_root);
}

#[test]
fn new_for_version_zero_rejects_non_zero_version() {
    let log_root = Url::parse("memory:///_delta_log/").unwrap();
    let commit_path = create_log_path("memory:///_delta_log/00000000000000000001.json");
    let err = super::LogSegment::new_for_version_zero(log_root, commit_path).unwrap_err();
    assert!(err.to_string().contains("version"));
}

#[test]
fn new_for_version_zero_rejects_non_commit_file() {
    let log_root = Url::parse("memory:///_delta_log/").unwrap();
    let checkpoint_path =
        create_log_path("memory:///_delta_log/00000000000000000000.checkpoint.parquet");
    let err = super::LogSegment::new_for_version_zero(log_root, checkpoint_path).unwrap_err();
    assert!(err.to_string().contains("non-commit"));
}

#[test]
fn test_commit_phase_processes_commits() -> Result<()> {
    let (engine, snapshot, _tempdir) = load_test_table("app-txn-no-checkpoint")?;
    let log_segment = snapshot.log_segment();

    let schema = COMMIT_READ_SCHEMA.clone();
    let commit_actions = log_segment.read_commit_actions(engine.as_ref(), schema)?;

    let mut file_paths = vec![];
    for result in commit_actions {
        let ActionsBatch {
            actions,
            is_log_batch,
        } = result?;
        assert!(is_log_batch);

        let record_batch = actions.try_into_record_batch()?;
        let add_struct = test_utils::get_column!(record_batch, "add", StructArray);

        let path = test_utils::get_column!(add_struct, "path", StringArray);

        let batch_paths = path.iter().flatten().map(ToString::to_string).collect_vec();
        file_paths.extend(batch_paths);
    }

    file_paths.sort();
    let expected_files = vec![
        "modified=2021-02-01/part-00001-80996595-a345-43b7-b213-e247d6f091f7-c000.snappy.parquet",
        "modified=2021-02-01/part-00001-8ebcaf8b-0f48-4213-98c9-5c2156d20a7e-c000.snappy.parquet",
        "modified=2021-02-02/part-00001-9a16b9f6-c12a-4609-a9c4-828eacb9526a-c000.snappy.parquet",
        "modified=2021-02-02/part-00001-bfac5c74-426e-410f-ab74-21a64e518e9c-c000.snappy.parquet",
    ];
    assert_eq!(
        file_paths, expected_files,
        "read_commit_actions should find exactly the expected files"
    );

    Ok(())
}

#[cfg(feature = "adaptive-metadata-in-dev")]
#[rstest]
#[case::no_checkpoint_action(false)]
#[case::checkpoint_action_in_log(true)]
fn latest_checkpoint_action_returns_none_on_non_amt_table(
    #[case] write_checkpoint_action: bool,
) -> Result<()> {
    let (engine, table_root) = setup_table()?;
    if write_checkpoint_action {
        // The action carries the table's own protocol, so adaptiveMetadata stays disabled.
        let config = Snapshot::builder_for(table_root.clone())
            .build(&engine)?
            .table_configuration()
            .clone();
        let checkpoint = CheckpointAction {
            protocol: config.protocol().clone(),
            metadata: config.metadata().clone(),
            ..minimal_checkpoint_action("metadata/root-v1.parquet", 1)?
        };
        write_manifest_commit(&engine, &table_root, 1, checkpoint)?;
    }
    let snapshot = Snapshot::builder_for(table_root).build(&engine)?;
    assert!(snapshot.latest_checkpoint_action(&engine)?.is_none());
    Ok(())
}

// The log is replayed newest-first, so the most recent `checkpoint` action wins.
#[cfg(feature = "adaptive-metadata-in-dev")]
#[test]
fn latest_checkpoint_action_returns_the_latest_of_multiple() -> Result<()> {
    let (engine, table_root) = setup_table()?;
    write_manifest_commit(
        &engine,
        &table_root,
        1,
        minimal_checkpoint_action("metadata/root-v1.parquet", 1)?,
    )?;
    write_manifest_commit(
        &engine,
        &table_root,
        2,
        minimal_checkpoint_action("metadata/root-v2.parquet", 2)?,
    )?;

    let snapshot = Snapshot::builder_for(table_root).build(&engine)?;
    assert_eq!(snapshot.version(), 2);
    let checkpoint = snapshot
        .latest_checkpoint_action(&engine)?
        .expect("checkpoint present");
    assert_eq!(checkpoint.version(), 2);
    assert_eq!(checkpoint.path(), "metadata/root-v2.parquet");
    Ok(())
}

// A snapshot's frozen log segment makes `latest_checkpoint_action` stable: a newer checkpoint
// action written to storage after the snapshot is built does not change the snapshot's result.
// A fresh snapshot does observe it.
#[cfg(feature = "adaptive-metadata-in-dev")]
#[test]
fn latest_checkpoint_action_is_stable_when_newer_checkpoint_written_later() -> Result<()> {
    let (engine, table_root) = setup_table()?;
    write_manifest_commit(
        &engine,
        &table_root,
        1,
        minimal_checkpoint_action("metadata/root-v1.parquet", 1)?,
    )?;

    let snapshot = Snapshot::builder_for(table_root.clone()).build(&engine)?;
    assert_eq!(snapshot.version(), 1);
    let first = snapshot
        .latest_checkpoint_action(&engine)?
        .expect("checkpoint present");
    assert_eq!(first.version(), 1);

    // Write a newer checkpoint action AFTER the snapshot's log segment was frozen.
    write_manifest_commit(
        &engine,
        &table_root,
        2,
        minimal_checkpoint_action("metadata/root-v2.parquet", 2)?,
    )?;

    // The frozen snapshot still reports version 1.
    let second = snapshot
        .latest_checkpoint_action(&engine)?
        .expect("checkpoint present");
    assert_eq!(second.version(), 1);
    assert_eq!(second.path(), "metadata/root-v1.parquet");

    // A fresh snapshot observes the newer checkpoint action.
    let updated = Snapshot::builder_for(table_root).build(&engine)?;
    assert_eq!(
        updated
            .latest_checkpoint_action(&engine)?
            .expect("checkpoint present")
            .version(),
        2
    );
    Ok(())
}

// An AMT `_last_checkpoint` hint at version 5 has no checkpoint file. The listing starts at the
// hinted version as long as the manifest commit carrying the checkpoint action is listed.
#[cfg(feature = "adaptive-metadata-in-dev")]
#[rstest]
#[case::manifest_commit_at_hint(5, None, &[], None, Ok((None, vec![5, 6, 7])))]
#[case::manifest_commit_after_hint(6, None, &[], None, Ok((None, vec![5, 6, 7])))]
#[case::hinted_commit_cleaned_up(6, None, &[0, 1, 2, 3, 4, 5], None, Ok((None, vec![6, 7])))]
#[case::time_travel_after_manifest_commit(6, None, &[], Some(7), Ok((None, vec![5, 6, 7])))]
#[case::time_travel_at_manifest_commit(6, None, &[], Some(6), Ok((None, vec![5, 6])))]
#[case::time_travel_before_hint(5, None, &[], Some(3), Ok((None, vec![0, 1, 2, 3])))]
#[case::newer_checkpoint_file_wins(5, Some(6), &[], None, Ok((Some(6), vec![7])))]
#[case::commits_after_hint_missing(
    7,
    None,
    &[5, 6],
    None,
    Err("requires commits starting at or before version 6, but the first listed commit is Some(7)")
)]
#[case::manifest_commit_not_listed(
    9,
    None,
    &[],
    None,
    Err("names manifest commit 9, which was not found in the log (listed commits Some(5)..=Some(7))")
)]
#[case::manifest_commit_before_hint(
    4,
    None,
    &[],
    None,
    Err("checkpoint version 5 must be less than or equal to the version of the manifest commit it was added in (4)")
)]
#[tokio::test]
async fn amt_last_checkpoint_hint_bounds_listing(
    #[case] manifest_commit_version: Version,
    #[case] checkpoint_file: Option<Version>,
    #[case] missing_commits: &[Version],
    #[case] end_version: Option<Version>,
    #[case] expected: KernelResult<(Option<Version>, Vec<Version>), &str>,
) {
    let hint = LastCheckpointHint {
        version: 5,
        size: 10,
        checkpoint_type: Some(CheckpointType::AdaptiveMetadataTree),
        amt_checkpoint: Some(AmtCheckpoint {
            manifest_commit_version,
            ..Default::default()
        }),
        ..Default::default()
    };
    let paths = (0..=7)
        .filter(|v| !missing_commits.contains(v))
        .map(|v| delta_path_for_version(v, "json"))
        .chain(checkpoint_file.map(|v| delta_path_for_version(v, "checkpoint.parquet")))
        .collect_vec();
    let (storage, log_root) = build_log_with_paths_and_checkpoint(&paths, None).await;

    let log_segment = LogSegment::discover_for_snapshot(
        storage.as_ref(),
        log_root,
        vec![], // log_tail
        Some(hint),
        end_version,
        &SnapshotLoadMetricContext::for_test(),
    );
    match expected {
        Ok((checkpoint_version, commits)) => {
            let log_segment = log_segment.unwrap();
            assert_eq!(log_segment.checkpoint_version, checkpoint_version);
            assert_eq!(extract_commit_versions(&log_segment), commits);
        }
        Err(message) => assert_result_error_with_message(log_segment, message),
    }
}

// With an AMT hint, a snapshot is built from the commits at and after the hinted version alone:
// the protocol and metadata come from the manifest commit's checkpoint action, not commit 0.
#[cfg(feature = "adaptive-metadata-in-dev")]
#[test]
fn snapshot_with_amt_last_checkpoint_hint_skips_earlier_commits() -> Result<()> {
    let (engine, table_root) = setup_table()?;
    write_manifest_commit(
        &engine,
        &table_root,
        1,
        minimal_checkpoint_action("metadata/root-v1.parquet", 1)?,
    )?;
    // v2 leaves P&M unchanged, so it has no top-level P&M and only its checkpoint action has them.
    write_manifest_commit_keeping_pm(
        &engine,
        &table_root,
        2,
        minimal_checkpoint_action("metadata/root-v2.parquet", 2)?,
    )?;
    let hint = LastCheckpointHint {
        version: 2,
        size: 1,
        checkpoint_type: Some(CheckpointType::AdaptiveMetadataTree),
        amt_checkpoint: Some(AmtCheckpoint {
            manifest_commit_version: 2,
            ..Default::default()
        }),
        ..Default::default()
    };
    let log_root = table_root.join("_delta_log/").map_err(KernelError::from)?;
    engine.storage_handler().put(
        &LastCheckpointHint::path(&log_root)?,
        hint.to_json_bytes().into(),
        true,
    )?;

    let snapshot = Snapshot::builder_for(table_root).build(&engine)?;
    assert_eq!(extract_commit_versions(snapshot.log_segment()), vec![2]);
    let (protocol, _) = adaptive_metadata_protocol_and_metadata();
    assert_eq!(snapshot.table_configuration().protocol(), &protocol);
    let checkpoint = snapshot
        .latest_checkpoint_action(&engine)?
        .expect("checkpoint present");
    assert_eq!(checkpoint.path(), "metadata/root-v2.parquet");
    Ok(())
}

#[rstest]
#[case::latest(None)]
#[case::pinned(Some(7))]
#[case::beyond_observed_history(Some(8))]
#[tokio::test]
async fn snapshot_checkpoint_gap_preserves_replay_context(
    #[case] target: Option<Version>,
    #[values(false, true)] with_compaction: bool,
) {
    let mut paths = vec![
        delta_path_for_version(4, "checkpoint.parquet"),
        delta_path_for_version(6, "json"),
        delta_path_for_version(7, "json"),
    ];
    if with_compaction {
        paths.push(compacted_log_path_for_versions(5, 7, "json"));
    }
    let (storage, log_root) = build_log_with_paths_and_checkpoint(&paths, None).await;
    let error =
        LogSegment::for_snapshot_impl(storage.as_ref(), log_root.clone(), vec![], None, target)
            .unwrap_err();
    let Error::Delta(error) = error else {
        panic!("expected Delta error")
    };
    assert_eq!(error.name(), "DELTA_TRUNCATED_TRANSACTION_LOG");
    assert_eq!(error.sql_state(), Some("42K03"));
    let parameters: Vec<_> = error
        .parameters()
        .iter()
        .map(|p| (p.name(), p.value()))
        .collect();
    assert_eq!(
        parameters,
        [
            (
                "path",
                log_root.join("00000000000000000005.json").unwrap().as_str()
            ),
            ("version", "7"),
            ("logRetentionKey", "delta.logRetentionDuration"),
            ("logRetention", "unknown"),
            (
                "checkpointRetentionKey",
                "delta.checkpointRetentionDuration"
            ),
            ("checkpointRetention", "unknown"),
        ]
    );
    assert!(matches!(
        std::error::Error::source(&error).and_then(|source| source.downcast_ref::<KernelError>()),
        Some(KernelError::MissingVersion(5)),
    ));
    assert!(matches!(
        LogSegment::for_table_changes(storage.as_ref(), log_root, 4, Some(7)),
        Err(Error::Kernel(
            KernelError::MissingVersion(_) | KernelError::StartVersionNotFound { .. }
        )),
    ));
}

#[rstest]
#[case::commits_only(None, &[0, 1], 2)]
#[case::checkpoint_only(Some(4), &[], 5)]
#[case::checkpoint_and_covered_commits(Some(4), &[0, 2, 4], 5)]
#[case::checkpoint_and_replay_commits(Some(4), &[5, 6], 7)]
fn snapshot_missing_endpoint_preserves_kernel_error(
    #[case] checkpoint: Option<Version>,
    #[case] versions: &[Version],
    #[case] missing: Version,
    #[values(false, true)] with_compaction_commit: bool,
) {
    let root = Url::parse("file:///_delta_log/").unwrap();
    let files = LogSegmentFiles {
        ascending_compaction_files: with_compaction_commit
            .then(|| {
                let start = checkpoint.map_or(0, |version| version + 1);
                create_log_path(&format!(
                    "{root}{start:020}.{:020}.compacted.json",
                    missing + 1
                ))
            })
            .into_iter()
            .collect(),
        checkpoint_parts: checkpoint
            .map(|version| create_log_path(&format!("{root}{version:020}.checkpoint.parquet")))
            .into_iter()
            .collect(),
        ascending_commit_files: versions
            .iter()
            .map(|version| create_log_path(&format!("{root}{version:020}.json")))
            .collect(),
        ..Default::default()
    };
    let error = LogSegment::try_new_for_snapshot(
        files,
        root,
        Some(missing + 1),
        /* checkpoint_hint */ None,
        /* missing_checkpoint_version */ None,
    )
    .unwrap_err();
    let Error::Kernel(error) = error else {
        panic!("expected Kernel error")
    };
    assert!(matches!(error.without_backtrace(), KernelError::MissingVersion(v) if *v == missing));
}

#[rstest]
#[case::from_origin(None, vec![0, 2, 3], "0,2,3", 1)]
#[case::after_checkpoint(Some(4), vec![5, 7, 9], "5,7,9", 6)]
#[tokio::test]
async fn snapshot_commit_gap_reports_full_replay_sequence(
    #[case] checkpoint: Option<Version>,
    #[case] versions: Vec<Version>,
    #[case] expected_versions: &str,
    #[case] missing: Version,
    #[values(false, true)] with_compaction: bool,
) {
    let mut files: Vec<_> = versions
        .iter()
        .map(|v| delta_path_for_version(*v, "json"))
        .collect();
    if let Some(checkpoint) = checkpoint {
        files.push(delta_path_for_version(checkpoint, "checkpoint.parquet"));
    }
    if with_compaction {
        files.push(compacted_log_path_for_versions(
            versions[0],
            *versions.last().unwrap(),
            "json",
        ));
    }
    let (storage, root) = build_log_with_paths_and_checkpoint(&files, None).await;
    let error =
        LogSegment::for_snapshot_impl(storage.as_ref(), root, vec![], None, None).unwrap_err();
    let Error::Delta(error) = error else {
        panic!("expected Delta gap")
    };
    assert_eq!(error.name(), "DELTA_VERSIONS_NOT_CONTIGUOUS");
    assert_eq!(error.sql_state(), Some("KD00C"));
    assert_eq!(error.parameters()[0].value(), expected_versions);
    assert_eq!(
        error.parameters()[1].value(),
        versions.first().unwrap().to_string()
    );
    assert_eq!(
        error.parameters()[2].value(),
        versions.last().unwrap().to_string()
    );
    assert_eq!(
        error.parameters()[3].value(),
        versions.last().unwrap().to_string()
    );
    assert!(matches!(
        std::error::Error::source(&error).and_then(|source| source.downcast_ref::<KernelError>()),
        Some(KernelError::MissingVersion(version)) if *version == missing,
    ));
}

/// Builds commit paths in the supplied order, preserving duplicates and gaps.
fn commits(table_root: &Url, versions: impl IntoIterator<Item = Version>) -> Vec<ParsedLogPath> {
    versions
        .into_iter()
        .map(|version| ParsedLogPath::create_parsed_published_commit(table_root, version))
        .collect()
}

/// Builds a classic checkpoint path with synthetic file metadata.
fn classic_checkpoint(table_root: &Url, version: Version) -> ParsedLogPath {
    let path = ParsedLogPath::new_classic_parquet_checkpoint(table_root, version)
        .unwrap_or_else(|error| panic!("checkpoint {version} under {table_root}: {error}"));
    ParsedLogPath::new(FileMeta::new(path.location, 0, 100))
        .unwrap_or_else(|| panic!("invalid checkpoint {version} under {table_root}"))
}

/// Builds a compaction path with synthetic file metadata.
fn compaction(table_root: &Url, lo: Version, hi: Version) -> ParsedLogPath {
    let path = ParsedLogPath::new_log_compaction(table_root, lo, hi)
        .unwrap_or_else(|error| panic!("compaction {lo}-{hi} under {table_root}: {error}"));
    ParsedLogPath::new(FileMeta::new(path.location, 0, 100))
        .unwrap_or_else(|| panic!("invalid compaction {lo}-{hi} under {table_root}"))
}
