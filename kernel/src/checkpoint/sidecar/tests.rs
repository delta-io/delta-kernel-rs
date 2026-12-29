use std::collections::HashMap;
use std::sync::Arc;

use rstest::rstest;
use serde_json::json;
use url::Url;

use crate::action_reconciliation::{
    ActionReconciliationIterator, ActionReconciliationIteratorState,
};
use crate::actions::{ADD_NAME, Add, MAX_VALUES, MIN_VALUES, NULL_COUNT, NUM_RECORDS};
use crate::arrow::array::{Array, ArrayRef, AsArray, RecordBatch, StructArray};
use crate::arrow::datatypes::{ArrowPrimitiveType, Int32Type, Int64Type};
use crate::checkpoint::sidecar::{SidecarReference, SidecarSplitter, SingleSidecarDataIterator};
use crate::checkpoint::tests::{
    assert_last_checkpoint_contents, create_add_action, create_metadata_action,
    create_metadata_with_stats_config_and_partitions, create_remove_action,
    create_v2_checkpoint_protocol_action, new_in_memory_store, write_commit_to_store,
};
use crate::checkpoint::{CheckpointWriter, InheritedSidecars};
use crate::engine::arrow_data::{ArrowEngineData, EngineDataArrowExt};
use crate::engine::arrow_expression::ArrowEvaluationHandler;
use crate::engine::sync::SyncEngine;
use crate::object_store::ObjectStoreExt as _;
use crate::object_store::memory::InMemory;
use crate::object_store::path::Path;
use crate::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use crate::schema::{DataType, StructType, schema, schema_ref};
use crate::unit_test_utils::Action;
use crate::{Engine, EngineData, FileMeta, KernelError, KernelResult, Result, Snapshot};

struct CheckpointParts {
    sidecar_files: Vec<Url>,
    non_file_batches: Vec<Box<dyn EngineData>>,
    iter_state: Arc<ActionReconciliationIteratorState>,
}

/// Writes sidecars and returns the batches buffered for the checkpoint root.
fn generate_checkpoint_parts(
    writer: &CheckpointWriter,
    engine: &dyn Engine,
    file_actions_per_sidecar_hint: usize,
) -> KernelResult<CheckpointParts> {
    let (data_iter, schema) = writer.sidecar_checkpoint_data(engine, Default::default())?;
    let parts = writer.write_sidecars(
        engine,
        file_actions_per_sidecar_hint,
        data_iter,
        schema,
        &Default::default(),
    )?;
    Ok(CheckpointParts {
        sidecar_files: parts
            .sidecar_metadata
            .into_iter()
            .map(|reference| reference.file_meta.location)
            .collect(),
        non_file_batches: parts.non_file_action_batches,
        iter_state: parts.iter_state,
    })
}

struct ExpectedNonFileContent<'a> {
    reader_version: i32,
    writer_version: i32,
    table_name: &'a str,
}

/// Reads sidecar parquet files from storage and returns all record batches.
async fn read_sidecar_batches(store: &Arc<InMemory>, sidecar_urls: &[Url]) -> Vec<RecordBatch> {
    let mut batches = Vec::new();
    for url in sidecar_urls {
        let obj_path = Path::from(url.path().strip_prefix('/').unwrap_or(url.path()));
        let bytes = store
            .get(&obj_path)
            .await
            .unwrap_or_else(|_| panic!("sidecar should exist: {url}"))
            .bytes()
            .await
            .unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .unwrap()
            .build()
            .unwrap();
        for rb in reader {
            batches.push(rb.unwrap());
        }
    }
    batches
}

fn get_column_by_path<'a>(rb: &'a RecordBatch, path: &[&str]) -> Option<&'a ArrayRef> {
    let mut col = rb.column_by_name(path.first()?)?;
    for segment in &path[1..] {
        col = col.as_struct_opt()?.column_by_name(segment)?;
    }
    Some(col)
}

/// Collects non-null string values at the given column path across all batches, sorted.
/// Checks validity of the immediate parent struct and the leaf column.
fn collect_string_column(batches: &[RecordBatch], path: &[&str]) -> Vec<String> {
    assert!(!path.is_empty());
    let mut values = Vec::new();
    for rb in batches {
        let Some(parent) = get_column_by_path(rb, &path[..path.len() - 1]) else {
            continue;
        };
        let Some(leaf) = parent.as_struct().column_by_name(path.last().unwrap()) else {
            continue;
        };
        let string_col = leaf.as_string::<i32>();
        for row in 0..string_col.len() {
            if parent.is_valid(row) && string_col.is_valid(row) {
                values.push(string_col.value(row).to_string());
            }
        }
    }
    values.sort();
    values
}

/// Extracts sorted add/remove paths from sidecar record batches.
fn collect_file_action_paths(batches: &[RecordBatch]) -> (Vec<String>, Vec<String>) {
    (
        collect_string_column(batches, &["add", "path"]),
        collect_string_column(batches, &["remove", "path"]),
    )
}

/// Extract a typed value from a named field of a [`StructArray`] at the given row.
fn struct_field_value<T: ArrowPrimitiveType>(
    s: &StructArray,
    field: &str,
    row: usize,
) -> T::Native {
    s.column_by_name(field)
        .unwrap_or_else(|| panic!("missing field '{field}'"))
        .as_primitive::<T>()
        .value(row)
}

/// Extract a string value from a named field of a [`StructArray`] at the given row.
fn struct_field_string<'a>(s: &'a StructArray, field: &str, row: usize) -> &'a str {
    s.column_by_name(field)
        .unwrap_or_else(|| panic!("missing field '{field}'"))
        .as_string::<i32>()
        .value(row)
}

/// Inspects non-file-action batches and verifies:
/// - Counts of protocol and table metadata rows
/// - Protocol has the expected minReaderVersion/minWriterVersion
/// - Metadata has the expected table name
/// - add, remove and checkpointMetadata columns are null in every row
///
/// The root writer adds checkpointMetadata after writing the sidecars, so we check its
/// contents in the completed checkpoint.
fn verify_non_file_batches(batches: &[Box<dyn EngineData>], expected: &ExpectedNonFileContent<'_>) {
    assert!(!batches.is_empty(), "non-file batches should not be empty");
    let mut protocol_count = 0usize;
    let mut metadata_count = 0usize;
    for batch in batches {
        let arrow = batch
            .as_ref()
            .any_ref()
            .downcast_ref::<ArrowEngineData>()
            .expect("should be ArrowEngineData");
        let rb = arrow.record_batch();
        for row in 0..rb.num_rows() {
            let mut has_non_file_action = false;
            if let Some(col) = rb.column_by_name("protocol")
                && col.is_valid(row)
            {
                has_non_file_action = true;
                protocol_count += 1;
                let parent_struct = col.as_struct();
                let reader_v =
                    struct_field_value::<Int32Type>(parent_struct, "minReaderVersion", row);
                let writer_v =
                    struct_field_value::<Int32Type>(parent_struct, "minWriterVersion", row);
                assert_eq!(
                    reader_v, expected.reader_version,
                    "protocol minReaderVersion mismatch"
                );
                assert_eq!(
                    writer_v, expected.writer_version,
                    "protocol minWriterVersion mismatch"
                );
            }

            if let Some(col) = rb.column_by_name("metaData")
                && col.is_valid(row)
            {
                has_non_file_action = true;
                metadata_count += 1;
                let ms = col.as_struct();
                assert_eq!(
                    struct_field_string(ms, "name", row),
                    expected.table_name,
                    "metadata name mismatch"
                );
            }

            if let Some(col) = rb.column_by_name("checkpointMetadata") {
                assert!(
                    col.is_null(row),
                    "unexpected checkpointMetadata in splitter output"
                );
            }
            if let Some(add_col) = rb.column_by_name("add") {
                assert!(
                    !add_col.is_valid(row),
                    "add should be null in non-file batch (row {row})"
                );
            }
            if let Some(remove_col) = rb.column_by_name("remove") {
                assert!(
                    !remove_col.is_valid(row),
                    "remove should be null in non-file batch (row {row})"
                );
            }

            assert!(
                has_non_file_action,
                "row {row} has all non-file-action columns null (should have been filtered)"
            );
        }
    }
    assert_eq!(protocol_count, 1, "expected exactly 1 protocol action");
    assert_eq!(metadata_count, 1, "expected exactly 1 metadata action");
}

/// Read the stored tag map directly so a key with a null value is distinguishable from a
/// missing key.
fn read_tags(action: &StructArray, row: usize) -> HashMap<String, Option<String>> {
    let entries = action.column_by_name("tags").unwrap().as_map().value(row);
    let keys = entries.column(0).as_string::<i32>();
    let values = entries.column(1).as_string::<i32>();
    keys.iter()
        .zip(values.iter())
        .map(|(key, value)| (key.unwrap().to_owned(), value.map(str::to_owned)))
        .collect()
}

const MAX_I64: u64 = i64::MAX as u64;

// Cases specify whether to write a new sidecar, the inherited Add count, Remove count and
// byte size, whether the schemas match, and the expected error and root publication state.
#[rstest]
#[case::only_inherited(false, 3, 2, 123, true, None)]
#[case::mixed(true, 3, 2, 123, true, None)]
#[case::schema_mismatch(false, 3, 2, 123, false, Some(("inherited sidecar schema differs", false)))]
#[case::add_overflow(true, u64::MAX, 2, 123, true, Some(("Add count overflowed", false)))]
#[case::remove_overflow(true, 3, u64::MAX, 123, true, Some(("Remove count overflowed", false)))]
#[case::file_overflow(false, MAX_I64, 1, 123, true, Some(("sidecar action count", false)))]
#[case::hint_action_count_overflow(
    false,
    MAX_I64 - 2,
    2,
    123,
    true,
    Some(("_last_checkpoint action count", false))
)]
#[case::sum_overflow(true, 3, 2, u64::MAX, true, Some(("sidecar sizes sum overflowed", false)))]
#[case::root_bytes(false, 3, 2, MAX_I64, true, Some(("checkpoint size overflowed", true)))]
#[case::tag_overflow(false, 3, 2, MAX_I64 + 1, true, Some(("sidecarSizeInBytes exceeds", false)))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_totals_include_inherited_sidecars(
    #[case] write_new: bool,
    #[case] inherited_adds: u64,
    #[case] inherited_removes: u64,
    #[case] inherited_bytes: u64,
    #[case] matching_schema: bool,
    #[case] expected_error: Option<(&str, bool)>,
) -> Result<()> {
    // Given: an inherited reference with no file in the store. Opening it or looking up
    // its size would fail.
    let (store, log_root) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let mut actions = vec![
        create_v2_checkpoint_protocol_action(),
        create_metadata_action(),
    ];
    if write_new {
        actions.extend([
            create_add_action("new.parquet"),
            create_remove_action("old.parquet"),
        ]);
    }
    write_commit_to_store(&store, actions, 0 /* version */).await?;
    let snapshot = Snapshot::builder_for(log_root.join("../").unwrap()).build(&engine)?;
    let writer = snapshot.create_checkpoint_writer(&engine)?;
    let path = "base%20file.parquet";
    let tags = HashMap::from([
        ("source".to_owned(), Some("base".to_owned())),
        ("unknown".to_owned(), None),
    ]);
    let metrics = crate::checkpoint::CheckpointMetrics::default();
    let (data, schema) = writer.sidecar_checkpoint_data(&engine, metrics.clone())?;
    let parts = writer.write_sidecars(
        &engine,
        usize::MAX, /* file_actions_per_sidecar_hint: one sidecar */
        data,
        schema.clone(),
        &metrics,
    )?;
    assert_eq!(parts.sidecar_metadata.len(), usize::from(write_new));
    let new_bytes = parts
        .sidecar_metadata
        .first()
        .map_or(0, |r| r.file_meta.size);
    let mut expected_paths = vec![path.to_owned()];
    expected_paths.extend(parts.sidecar_metadata.iter().map(|r| r.path.clone()));
    expected_paths.sort();
    let inherited = InheritedSidecars {
        sidecar_file_schema: if matching_schema {
            parts.sidecar_file_schema.clone()
        } else {
            schema_ref! {}
        },
        references: vec![SidecarReference {
            path: path.to_owned(),
            file_meta: FileMeta {
                location: log_root.join(&format!("_sidecars/{path}")).unwrap(),
                size: inherited_bytes,
                last_modified: 456,
            },
            tags: Some(tags.clone()),
        }],
        num_adds: inherited_adds,
        num_removes: inherited_removes,
    };

    // When: the writer combines inherited and newly written references.
    let result = writer.write_checkpoint_root(&engine, schema, parts, Some(inherited), &metrics);
    if let Some((message, root_written)) = expected_error {
        // Then: only the final byte total depends on the size of the written root.
        let error = result.expect_err("expected checkpoint write to fail");
        let KernelError::CheckpointWrite(detail) = error.without_backtrace() else {
            panic!("expected CheckpointWrite, got {error}");
        };
        assert!(detail.contains(message), "{error}");
        let root = Path::from_url_path(writer.checkpoint_path()?.path()).unwrap();
        if root_written {
            assert!(store.head(&root).await.is_ok());
        } else {
            assert!(matches!(
                store.head(&root).await,
                Err(crate::object_store::Error::NotFound { .. })
            ));
        }
        assert!(matches!(
            store.head(&Path::from("_delta_log/_last_checkpoint")).await,
            Err(crate::object_store::Error::NotFound { .. })
        ));
        return Ok(());
    }
    let info = result?;
    writer.finalize(&engine, &info.last_checkpoint_stats)?;

    // Then: the root preserves the inherited reference and counts file actions across both
    // sets of sidecars. Only the hint includes root rows and bytes.
    let sidecar_bytes = inherited_bytes + new_bytes;
    let adds = inherited_adds + u64::from(write_new);
    let removes = inherited_removes + u64::from(write_new);
    let sidecars = 1 + u64::from(write_new);
    assert_eq!(info.num_sidecars, sidecars);
    assert_eq!(info.num_remove_files, removes);
    let batches = read_sidecar_batches(&store, &[info.file_meta.location]).await;
    assert_eq!(
        collect_string_column(&batches, &["sidecar", "path"]),
        expected_paths
    );
    let mut inherited_rows = 0;
    let mut metadata_rows = 0;
    for batch in &batches {
        let references = batch.column_by_name("sidecar").unwrap().as_struct();
        let metadata = batch
            .column_by_name("checkpointMetadata")
            .unwrap()
            .as_struct();
        for row in 0..batch.num_rows() {
            if references.is_valid(row) && struct_field_string(references, "path", row) == path {
                inherited_rows += 1;
                assert_eq!(
                    struct_field_value::<Int64Type>(references, "sizeInBytes", row),
                    inherited_bytes as i64
                );
                assert_eq!(
                    struct_field_value::<Int64Type>(references, "modificationTime", row),
                    456
                );
                assert_eq!(read_tags(references, row), tags);
            } else if references.is_valid(row) {
                assert_eq!(
                    struct_field_value::<Int64Type>(references, "sizeInBytes", row),
                    new_bytes as i64
                );
                assert!(references.column_by_name("tags").unwrap().is_null(row));
            }
            if metadata.is_valid(row) {
                metadata_rows += 1;
                let counts = read_tags(metadata, row);
                assert_eq!(counts["numOfAddFiles"], Some(adds.to_string()));
                assert_eq!(
                    counts["sidecarNumActions"],
                    Some((adds + removes).to_string())
                );
                assert_eq!(
                    counts["sidecarSizeInBytes"],
                    Some(sidecar_bytes.to_string())
                );
            }
        }
    }
    assert_eq!(inherited_rows, 1);
    assert_eq!(metadata_rows, 1);
    // Root rows are protocol, table metadata, checkpoint metadata and one per sidecar.
    assert_last_checkpoint_contents(
        &store,
        0, /* expected_version */
        3 + sidecars + adds + removes,
        adds,
        info.file_meta.size + sidecar_bytes,
    )
    .await?;
    Ok(())
}

/// V2 table with 3 adds + 1 remove, single sidecar.
/// Verifies: exactly 1 sidecar file, non-file batches buffered, iterator exhausted,
/// action counts correct.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_generate_sidecars_single_sidecar() -> Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());

    write_commit_to_store(
        &store,
        vec![
            create_v2_checkpoint_protocol_action(),
            create_metadata_action(),
        ],
        0,
    )
    .await?;

    write_commit_to_store(
        &store,
        vec![
            create_add_action("file1.parquet"),
            create_add_action("file2.parquet"),
            create_add_action("file3.parquet"),
        ],
        1,
    )
    .await?;

    write_commit_to_store(&store, vec![create_remove_action("file1.parquet")], 2).await?;

    let table_root = Url::parse("memory:///").map_err(KernelError::from)?;
    let snapshot = Snapshot::builder_for(table_root).build(&engine)?;
    let writer = snapshot.create_checkpoint_writer(&engine)?;

    let result = generate_checkpoint_parts(&writer, &engine, usize::MAX)?;

    assert_eq!(result.sidecar_files.len(), 1);

    verify_non_file_batches(
        &result.non_file_batches,
        &ExpectedNonFileContent {
            reader_version: 3,
            writer_version: 7,
            table_name: "test-table",
        },
    );

    assert!(result.iter_state.is_exhausted());

    // 1 protocol + 1 metadata + 2 adds (file1 removed) + 1 remove = 5
    assert_eq!(result.iter_state.actions_count(), 5);

    let batches = read_sidecar_batches(&store, &result.sidecar_files).await;
    let (adds, removes) = collect_file_action_paths(&batches);
    assert_eq!(adds, vec!["file2.parquet", "file3.parquet"]);
    assert_eq!(removes, vec!["file1.parquet"]);

    Ok(())
}

/// V2 table with adds and removes across multiple commits, `max_file_actions_hint` = 3.
/// Verifies: multiple sidecar files produced with adds/removes distributed across sidecars,
/// batches with both file and non-file actions correctly split, and the row count of the
/// file and non-file batches is correct.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_generate_sidecars_multiple_chunks() -> Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());

    // Commit 0: v2 protocol + metadata + 3 adds (mixed batch of file and non-file actions)
    write_commit_to_store(
        &store,
        vec![
            create_v2_checkpoint_protocol_action(),
            create_metadata_action(),
            create_add_action("file0a.parquet"),
            create_add_action("file0b.parquet"),
            create_add_action("file0c.parquet"),
        ],
        0,
    )
    .await?;

    // Spread adds and removes across commits so the hint=3 causes chunking at batch
    // boundaries, with removes landing in multiple sidecars.
    write_commit_to_store(
        &store,
        vec![
            create_add_action("file1.parquet"),
            create_add_action("file2.parquet"),
            create_remove_action("file0a.parquet"),
        ],
        1,
    )
    .await?;
    write_commit_to_store(
        &store,
        vec![
            create_add_action("file3.parquet"),
            create_add_action("file4.parquet"),
            create_remove_action("file0b.parquet"),
        ],
        2,
    )
    .await?;
    write_commit_to_store(&store, vec![create_add_action("file5.parquet")], 3).await?;

    let table_root = Url::parse("memory:///").map_err(KernelError::from)?;
    let snapshot = Snapshot::builder_for(table_root).build(&engine)?;
    let writer = snapshot.create_checkpoint_writer(&engine)?;

    // hint=3: with DefaultEngine, each commit is one batch. Reconciliation replays
    // in reverse: commit 3 (1 add), commit 2 (2 adds + 1 remove = 3 file rows),
    // commit 1 (2 adds + 1 remove = 3 file rows, file0a add reconciled out of commit 0),
    // commit 0 (1 add [file0a,file0b reconciled away] + protocol + metadata).
    //
    // Sidecar 1: commit 3 (1) + commit 2 (3) = 4 file action rows (hint exceeded)
    // Sidecar 2: commit 1 (3) = 3 file action rows (hint reached)
    // Sidecar 3: commit 0 file part (1) = 1 file action row
    let result = generate_checkpoint_parts(&writer, &engine, 3)?;

    assert!(result.iter_state.is_exhausted());

    let total_non_file_rows: usize = result.non_file_batches.iter().map(|b| b.len()).sum();
    assert_eq!(total_non_file_rows, 2); // 1 protocol + 1 metadata
    verify_non_file_batches(
        &result.non_file_batches,
        &ExpectedNonFileContent {
            reader_version: 3,
            writer_version: 7,
            table_name: "test-table",
        },
    );

    assert_eq!(
        result.sidecar_files.len(),
        3,
        "should produce exactly 3 sidecars"
    );

    // Sidecar 1: file5 (add) from commit 3, file3+file4 (add) + file0b (remove) from commit 2
    let s1 = read_sidecar_batches(&store, &result.sidecar_files[..1]).await;
    let s1_rows: usize = s1.iter().map(|b| b.num_rows()).sum();
    assert_eq!(s1_rows, 4);
    let (s1_adds, s1_removes) = collect_file_action_paths(&s1);
    assert_eq!(
        s1_adds,
        vec!["file3.parquet", "file4.parquet", "file5.parquet"]
    );
    assert_eq!(s1_removes, vec!["file0b.parquet"]);

    // Sidecar 2: file1+file2 (add) + file0a (remove) from commit 1
    let s2 = read_sidecar_batches(&store, &result.sidecar_files[1..2]).await;
    let s2_rows: usize = s2.iter().map(|b| b.num_rows()).sum();
    assert_eq!(s2_rows, 3);
    let (s2_adds, s2_removes) = collect_file_action_paths(&s2);
    assert_eq!(s2_adds, vec!["file1.parquet", "file2.parquet"]);
    assert_eq!(s2_removes, vec!["file0a.parquet"]);

    // Sidecar 3: file0c (add) from commit 0 (file0a and file0b reconciled away)
    let s3 = read_sidecar_batches(&store, &result.sidecar_files[2..]).await;
    let s3_rows: usize = s3.iter().map(|b| b.num_rows()).sum();
    assert_eq!(s3_rows, 1);
    let (s3_adds, s3_removes) = collect_file_action_paths(&s3);
    assert_eq!(s3_adds, vec!["file0c.parquet"]);
    assert!(s3_removes.is_empty());

    Ok(())
}

/// V2 table with adds across multiple commits, hint=1 (very small).
/// Verifies: produces multiple sidecar files, splitter is exhausted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_generate_sidecars_hint_one_per_batch() -> Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());

    write_commit_to_store(
        &store,
        vec![
            create_v2_checkpoint_protocol_action(),
            create_metadata_action(),
        ],
        0,
    )
    .await?;

    write_commit_to_store(
        &store,
        vec![
            create_add_action("file1.parquet"),
            create_add_action("file2.parquet"),
        ],
        1,
    )
    .await?;

    write_commit_to_store(
        &store,
        vec![
            create_add_action("file3.parquet"),
            create_add_action("file4.parquet"),
        ],
        2,
    )
    .await?;

    let table_root = Url::parse("memory:///").map_err(KernelError::from)?;
    let snapshot = Snapshot::builder_for(table_root).build(&engine)?;
    let writer = snapshot.create_checkpoint_writer(&engine)?;

    // hint=1: each batch exceeds the hint, so each gets its own sidecar.
    let result = generate_checkpoint_parts(&writer, &engine, 1)?;

    assert!(result.iter_state.is_exhausted());
    assert_eq!(
        result.sidecar_files.len(),
        2,
        "hint=1 sidecar count mismatch"
    );

    // sidecar_1: commit 2 (reverse replay order)
    let s1 = read_sidecar_batches(&store, &result.sidecar_files[..1]).await;
    let (s1_adds, s1_removes) = collect_file_action_paths(&s1);
    assert_eq!(s1_adds, vec!["file3.parquet", "file4.parquet"]);
    assert!(s1_removes.is_empty());

    // sidecar_2: commit 1
    let s2 = read_sidecar_batches(&store, &result.sidecar_files[1..]).await;
    let (s2_adds, s2_removes) = collect_file_action_paths(&s2);
    assert_eq!(s2_adds, vec!["file1.parquet", "file2.parquet"]);
    assert!(s2_removes.is_empty());

    Ok(())
}

/// V2 partitioned table with `writeStatsAsStruct` = true. This test will:
/// 1. Set up a V2 table with a partition column and `writeStatsAsStruct` enabled.
/// 2. Insert an add action with partition values and JSON stats.
/// 3. Generate checkpoint data.
/// 4. Validate the output schema includes `stats_parsed` and `partitionValues_parsed`.
/// 5. Validate the actual values in `stats_parsed` and `partitionValues_parsed` match the input.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_generate_sidecars_stats_and_partition_values() -> Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());

    write_commit_to_store(
        &store,
        vec![
            create_v2_checkpoint_protocol_action(),
            create_metadata_with_stats_config_and_partitions(true, true, vec!["category".into()]),
        ],
        0,
    )
    .await?;

    let mut add = Add {
        path: "category=books/file1.parquet".into(),
        data_change: true,
        stats: Some(
            json!({
                "numRecords": 42,
                "minValues": {"id": 1, "name": "alice"},
                "maxValues": {"id": 100, "name": "zoe"},
                "nullCount": {"id": 0, "name": 5}
            })
            .to_string(),
        ),
        ..Default::default()
    };
    add.partition_values
        .insert("category".into(), "books".into());
    write_commit_to_store(&store, vec![Action::Add(add)], 1).await?;

    let table_root = Url::parse("memory:///").map_err(KernelError::from)?;
    let snapshot = Snapshot::builder_for(table_root).build(&engine)?;
    let writer = snapshot.create_checkpoint_writer(&engine)?;

    let (data_iter, schema) = writer.sidecar_checkpoint_data(&engine, Default::default())?;
    let mut all_batches = Vec::new();
    for batch_result in data_iter {
        let batch = batch_result?;
        let data = batch.apply_selection_vector()?;
        all_batches.push(data.try_into_record_batch()?);
    }

    // Validate the checkpoint data schema
    let add_field = schema.field(ADD_NAME).expect("schema should have 'add'");
    if let DataType::Struct(ref add_struct) = add_field.data_type {
        assert!(
            add_struct.field("stats").is_some(),
            "add should have 'stats'"
        );
        assert!(
            add_struct.field("stats_parsed").is_some(),
            "add should have 'stats_parsed'"
        );
        let pv_field = add_struct
            .field("partitionValues_parsed")
            .expect("add should have 'partitionValues_parsed'");
        if let DataType::Struct(ref pv_struct) = pv_field.data_type {
            assert!(
                pv_struct.field("category").is_some(),
                "partitionValues_parsed should have 'category'"
            );
        } else {
            panic!("partitionValues_parsed should be a struct");
        }
    } else {
        panic!("add should be a struct");
    }

    // Validate the actual values.
    let mut found_add = false;
    for rb in &all_batches {
        let add_col = rb.column_by_name("add").unwrap();
        let add_struct = add_col.as_struct();
        for row in 0..rb.num_rows() {
            if !add_col.is_valid(row) {
                continue;
            }
            found_add = true;

            let pv = add_struct
                .column_by_name("partitionValues_parsed")
                .unwrap()
                .as_struct();
            assert_eq!(struct_field_string(pv, "category", row), "books");

            let stats = add_struct
                .column_by_name("stats_parsed")
                .unwrap()
                .as_struct();
            assert_eq!(struct_field_value::<Int64Type>(stats, NUM_RECORDS, row), 42);
            let min_vals = stats.column_by_name(MIN_VALUES).unwrap().as_struct();
            assert_eq!(struct_field_value::<Int64Type>(min_vals, "id", row), 1);
            assert_eq!(struct_field_string(min_vals, "name", row), "alice");
            let max_vals = stats.column_by_name(MAX_VALUES).unwrap().as_struct();
            assert_eq!(struct_field_value::<Int64Type>(max_vals, "id", row), 100);
            assert_eq!(struct_field_string(max_vals, "name", row), "zoe");
            let null_count = stats.column_by_name(NULL_COUNT).unwrap().as_struct();
            assert_eq!(struct_field_value::<Int64Type>(null_count, "id", row), 0);
            assert_eq!(struct_field_value::<Int64Type>(null_count, "name", row), 5);
        }
    }
    assert!(found_add, "should have found an add action");

    Ok(())
}

/// V2 table with only protocol + metadata (no adds/removes).
/// Verifies: SidecarSplitter yields no file-action rows and buffers all non-file actions.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_splitter_no_file_actions() -> Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());

    write_commit_to_store(
        &store,
        vec![
            create_v2_checkpoint_protocol_action(),
            create_metadata_action(),
        ],
        0,
    )
    .await?;

    let table_root = Url::parse("memory:///").map_err(KernelError::from)?;
    let snapshot = Snapshot::builder_for(table_root).build(&engine)?;
    let writer = snapshot.create_checkpoint_writer(&engine)?;

    let result = generate_checkpoint_parts(&writer, &engine, usize::MAX)?;
    assert!(result.sidecar_files.is_empty());
    assert!(result.iter_state.is_exhausted());
    verify_non_file_batches(
        &result.non_file_batches,
        &ExpectedNonFileContent {
            reader_version: 3,
            writer_version: 7,
            table_name: "test-table",
        },
    );

    Ok(())
}

/// Dummy struct type used as the data type for add/remove fields in schema validation tests.
fn dummy_struct() -> DataType {
    schema! {}.into()
}

#[rstest]
#[case::missing_add(
    schema! { nullable "remove": (dummy_struct()) },
    "missing 'add'"
)]
#[case::missing_remove(
    schema! { nullable "add": (dummy_struct()) },
    "missing 'remove'"
)]
#[case::non_nullable_add(
    schema! {
        not_null "add": (dummy_struct()),
        nullable "remove": (dummy_struct()),
    },
    "'add' field must be nullable"
)]
#[case::non_nullable_remove(
    schema! {
        nullable "add": (dummy_struct()),
        not_null "remove": (dummy_struct()),
    },
    "'remove' field must be nullable"
)]
fn test_splitter_rejects_invalid_schema(#[case] schema: StructType, #[case] expected_msg: &str) {
    let iter = ActionReconciliationIterator::new(Box::new(std::iter::empty()));
    let result = SidecarSplitter::new(
        iter,
        &ArrowEvaluationHandler,
        Arc::new(schema),
        Default::default(),
    );
    assert!(result.is_err(), "should reject invalid schema");
    let err = result.err().unwrap();
    assert!(
        err.to_string().contains(expected_msg),
        "error '{err}' should contain '{expected_msg}'"
    );
}

#[test]
fn test_single_sidecar_data_iterator_rejects_zero_max_file_actions_hint() {
    let schema = schema_ref! {
        nullable "add": (dummy_struct()),
        nullable "remove": (dummy_struct()),
    };
    let iter = ActionReconciliationIterator::new(Box::new(std::iter::empty()));
    let splitter =
        SidecarSplitter::new_mut_shared(iter, &ArrowEvaluationHandler, schema, Default::default())
            .unwrap();
    let result = SingleSidecarDataIterator::new(splitter, 0);
    assert!(result.is_err());
    let err = result.err().unwrap();
    assert!(
        err.to_string()
            .contains("max_file_actions_hint must be greater than 0"),
        "error '{err}' should mention max_file_actions_hint"
    );
}
