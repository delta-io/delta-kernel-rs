//! Integration tests for remove-file and deletion-vector-update write paths.

use std::collections::HashMap;
#[cfg(feature = "adaptive-metadata-in-dev")]
use std::collections::HashSet;
use std::sync::Arc;

use delta_kernel::actions::deletion_vector::{DeletionVectorDescriptor, DeletionVectorStorageType};
use delta_kernel::actions::{NUM_RECORDS, TIGHT_BOUNDS};
use delta_kernel::arrow::array::builder::{MapBuilder, MapFieldNames, StringBuilder};
use delta_kernel::arrow::array::{
    Array, ArrayRef, AsArray, Int32Array, Int64Array, RecordBatch, StringArray, StructArray,
    new_null_array,
};
use delta_kernel::arrow::compute::concat_batches;
use delta_kernel::arrow::datatypes::{
    DataType as ArrowDataType, Field as ArrowField, Int64Type, Schema as ArrowSchema,
};
use delta_kernel::arrow::error::ArrowError;
use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::engine::arrow_conversion::TryIntoArrow as _;
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::engine_data::FilteredEngineData;
use delta_kernel::expressions::{
    ExpressionStructPatchBuilder, MapData, Scalar, expr, lit, null_lit,
};
#[cfg(feature = "adaptive-metadata-in-dev")]
use delta_kernel::log_replay::FileActionKey;
use delta_kernel::object_store::ObjectStoreExt as _;
use delta_kernel::object_store::path::Path;
use delta_kernel::scan::{PartitionValuesOptions, StatsOptions, scan_row_schema};
use delta_kernel::schema::{DataType, MapType, schema_ref};
use delta_kernel::transaction::create_table::create_table;
use delta_kernel::transaction::{CommitResult, UpdateTableOperation};
use delta_kernel::{
    Engine, Expression as Expr, KernelError, KernelResult, Predicate as Pred, Snapshot,
};
use itertools::Itertools;
use rstest::rstest;
use rstest_reuse::{apply, template};
use serde_json::Deserializer;
use tempfile::tempdir;
use test_utils::transaction::prelude::*;
use test_utils::{
    AddActionRowTracking, assert_result_error_with_message, commit_modes, copy_directory,
    create_default_engine, create_default_engine_mt_executor,
    create_table_with_column_mapping_mode, deletion_vector_array, engine_store_setup,
    into_record_batch, read_actions_from_commit, replace_array_row, replace_column,
    setup_test_table_p37, setup_test_tables, test_table_setup,
};
use url::Url;

use crate::common::write_utils::{
    create_dv_table_with_files, get_scan_files, get_simple_int_schema, sequential_dv_descriptors,
    set_table_properties, write_data_and_check_result_and_stats,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AppendOnlyWrite {
    Remove,
    DeletionVectorUpdate,
}

#[apply(commit_modes)]
fn dv_updates_require_enablement(
    txn_mode: CommitMode<impl TransactionTestHelper>,
) -> delta_kernel::Result<()> {
    // GIVEN: The protocol supports DVs, but the table property does not enable DV writes.
    let (_dir, table_path, engine) = test_table_setup()?;
    let mut create = create_table(&table_path, get_simple_int_schema(), "test", true)
        .with_table_properties([("delta.feature.deletionVectors", "supported")])
        .build_in(
            &txn_mode,
            engine.as_ref(),
            Box::new(FileSystemCommitter::new()),
        )?;
    let path = "data.parquet";
    create.add_files_in(
        &txn_mode,
        create.add_file_metadata(vec![(path, 10, 1, Some(3))])?,
    )?;
    let snapshot = create.commit_and_load(&txn_mode, engine.as_ref())?;

    // WHEN: The update stages a descriptor for the existing file.
    let files = get_scan_files(snapshot.clone(), engine.as_ref())?;
    let mut txn = txn_mode.begin_transaction(snapshot, engine.as_ref())?;
    let staged = txn.update_deletion_vectors_in(
        &txn_mode,
        sequential_dv_descriptors(&[path.to_owned()]),
        files.into_iter().map(Ok),
    );

    // THEN: Imperative staging and declarative commit enforce the enablement property.
    let expected = "delta.enableDeletionVectors";
    if txn_mode.uses_relations() {
        staged?;
        assert_result_error_with_message(txn.commit_in(&txn_mode, engine.as_ref()), expected);
    } else {
        assert_result_error_with_message(staged, expected);
    }
    assert_eq!(
        Snapshot::builder_for(&table_path)
            .build(engine.as_ref())?
            .version(),
        0
    );
    Ok(())
}

#[apply(commit_modes)]
#[case::no_data_change_all_selected(
    false, /* data_change */
    &[true, true, true], /* selection_vector */
    None, /* expected_error */
)]
#[case::data_change_all_selected(
    true, /* data_change */
    &[true, true, true], /* selection_vector */
    Some("cannot remove file"), /* expected_error */
)]
#[case::no_data_change_partially_selected(
    false, /* data_change */
    &[true, false, true], /* selection_vector */
    None, /* expected_error */
)]
#[case::data_change_partially_selected(
    true, /* data_change */
    &[true, false, true], /* selection_vector */
    Some("cannot remove file"), /* expected_error */
)]
#[case::data_change_none_selected(
    true, /* data_change */
    &[false, false, false], /* selection_vector */
    None, /* expected_error */
)]
#[tokio::test]
async fn append_only_enforces_data_change_for_file_actions(
    txn_mode: CommitMode<impl TransactionTestHelper>,
    #[values(AppendOnlyWrite::Remove, AppendOnlyWrite::DeletionVectorUpdate)]
    operation: AppendOnlyWrite,
    #[values(0, 1)] batch_index: usize,
    #[case] data_change: bool,
    #[case] selection_vector: &[bool],
    #[case] expected_error: Option<&str>,
) -> delta_kernel::Result<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let table_url = Url::from_directory_path(&table_path).unwrap();
    let schema = schema_ref! { nullable "number": INTEGER };

    let snapshot = create_table(&table_path, schema, "Test/1.0", true)
        .with_table_properties([
            ("delta.appendOnly", "true"),
            ("delta.enableDeletionVectors", "true"),
        ])
        .build_in(
            &txn_mode,
            engine.as_ref(),
            Box::new(FileSystemCommitter::new()),
        )?
        .commit_and_load(&txn_mode, engine.as_ref())?;
    let mut txn = txn_mode.begin_transaction_with(
        snapshot,
        engine.as_ref(),
        UpdateTableOperation::Write,
        "test-engine",
        true,
        |builder| builder,
    )?;
    let write_context = txn.write_state()?.write_context_builder().build()?;
    let arrow_schema: Arc<ArrowSchema> = Arc::new(
        write_context
            .physical_data_schema()
            .as_ref()
            .try_into_arrow()
            .map_err(KernelError::from)?,
    );
    for value in [1, 2, 3] {
        let data = ArrowEngineData::new(
            RecordBatch::try_new(
                arrow_schema.clone(),
                vec![Arc::new(Int32Array::from(vec![value]))],
            )
            .map_err(KernelError::from)?,
        );
        txn.add_files_in(
            &txn_mode,
            engine.write_parquet(&data, &write_context).await?,
        )?;
    }
    let snapshot = txn.commit_and_load(&txn_mode, engine.as_ref())?;

    let scan_files = selected_scan_file_batch(snapshot.clone(), engine.as_ref())?;
    let batch = into_record_batch(scan_files.apply_selection_vector()?);
    assert_eq!(batch.num_rows(), selection_vector.len());
    let selected_paths = selected_file_paths(&batch, selection_vector);
    let staged_batches = (0..2)
        .map(|index| {
            let selected = if index == batch_index {
                selection_vector.to_vec()
            } else {
                vec![false; batch.num_rows()]
            };
            FilteredEngineData::try_new(Box::new(ArrowEngineData::new(batch.clone())), selected)
        })
        .collect::<KernelResult<Vec<_>>>()?;
    let mut txn = txn_mode.begin_transaction_with(
        snapshot,
        engine.as_ref(),
        UpdateTableOperation::Delete,
        "test-engine",
        data_change,
        |builder| builder,
    )?;
    // NOTE: The data_change=false cases do not preserve removed records in replacement AddFiles.
    // This is not a valid rearrangement, we construct such commit only for testing.
    let commit_result = match operation {
        AppendOnlyWrite::Remove => {
            for scan_files in staged_batches {
                txn.remove_files_in(&txn_mode, scan_files)?;
            }
            txn.commit_in(&txn_mode, engine.as_ref())
        }
        AppendOnlyWrite::DeletionVectorUpdate => {
            let dv_map = selected_paths
                .into_iter()
                .enumerate()
                .map(|(index, path)| {
                    let dv = DeletionVectorDescriptor {
                        storage_type: DeletionVectorStorageType::PersistedAbsolute,
                        path_or_inline_dv: format!("memory:///dv-{index}.bin"),
                        offset: Some(0),
                        size_in_bytes: 1,
                        cardinality: 1,
                    };
                    (path, dv)
                })
                .collect();
            txn.update_deletion_vectors_in(&txn_mode, dv_map, staged_batches.into_iter().map(Ok))?;
            txn.commit_in(&txn_mode, engine.as_ref())
        }
    };

    if let Some(expected_error) = expected_error {
        assert_result_error_with_message(commit_result, expected_error);
    } else {
        commit_result?.unwrap_committed();
    }

    let snapshot = Snapshot::builder_for(table_url).build(engine.as_ref())?;
    assert_eq!(
        snapshot.version(),
        if expected_error.is_some() { 1 } else { 2 }
    );
    let scan = snapshot.scan_builder().build()?;
    let mut active_files = 0;
    for scan_metadata in scan.scan_metadata(engine.as_ref())? {
        let scan_files = scan_metadata?.scan_files;
        active_files += scan_files
            .selection_vector()
            .iter()
            .filter(|selected| **selected)
            .count()
            + scan_files.data().len()
            - scan_files.selection_vector().len();
    }
    let selected_files = selection_vector
        .iter()
        .filter(|selected| **selected)
        .count();
    let expected_active_files = match operation {
        AppendOnlyWrite::Remove if expected_error.is_none() => 3 - selected_files,
        AppendOnlyWrite::Remove | AppendOnlyWrite::DeletionVectorUpdate => 3,
    };
    assert_eq!(active_files, expected_active_files);

    Ok(())
}

fn selected_scan_file_batch(
    snapshot: Arc<Snapshot>,
    engine: &dyn Engine,
) -> delta_kernel::Result<FilteredEngineData> {
    for scan_files in get_scan_files(snapshot, engine)? {
        let data = scan_files.apply_selection_vector()?;
        if !data.is_empty() {
            return Ok(FilteredEngineData::with_all_rows_selected(data));
        }
    }
    Err(delta_kernel::Error::Kernel(KernelError::generic(
        "expected at least one scan file",
    )))
}

#[apply(commit_modes)]
#[case::valid(FileActionUniquenessCase::valid())]
#[case::dedup_disabled(FileActionUniquenessCase {
    adds: [
        file_action("remove-0.parquet", None),
        file_action("remove-0.parquet", None),
    ],
    removes: SelectedFileActions {
        rows: [
            file_action("remove-0.parquet", None),
            file_action("remove-0.parquet", None),
        ],
        selection_vector: &[true, true],
    },
    dedup_validation_enabled: false,
    ..FileActionUniquenessCase::valid()
})]
#[case::dedup_disabled_empty_add_path(FileActionUniquenessCase {
    adds: [file_action("", None), file_action("add-1.parquet", None)],
    dedup_validation_enabled: false,
    expected_error: Some(("AddFile path must not be empty", "AddFile for '' has an empty path")),
    ..FileActionUniquenessCase::valid()
})]
#[case::dedup_disabled_empty_remove_path(FileActionUniquenessCase {
    removes: SelectedFileActions {
        rows: [file_action("", None), file_action("remove-1.parquet", None)],
        selection_vector: &[true, true],
    },
    dedup_validation_enabled: false,
    expected_error: Some(("RemoveFile path must not be empty", "RemoveFile for '' has an empty path")),
    ..FileActionUniquenessCase::valid()
})]
#[case::dedup_disabled_empty_dv_path(FileActionUniquenessCase {
    dv_updates: SelectedFileActions {
        rows: [file_action("", None), file_action("dv-1.parquet", None)],
        selection_vector: &[true, true],
    },
    dedup_validation_enabled: false,
    expected_error: Some(("AddFile path must not be empty", "Invalid deletion vector descriptor or path")),
    ..FileActionUniquenessCase::valid()
})]
#[case::duplicate_add(FileActionUniquenessCase {
    adds: [
        file_action("same.parquet", None),
        file_action("same.parquet", None),
    ],
    expected_error: Some(("multiple AddFile actions", "Duplicate file action in deletion vector transaction")),
    ..FileActionUniquenessCase::valid()
})]
#[case::duplicate_remove(FileActionUniquenessCase {
    removes: SelectedFileActions {
        rows: [
            file_action("remove-0.parquet", None),
            file_action("remove-0.parquet", Some("memory:///different-dv")),
        ],
        selection_vector: &[true, true],
    },
    expected_error: Some(("multiple RemoveFile actions", "Duplicate file action in deletion vector transaction")),
    ..FileActionUniquenessCase::valid()
})]
#[case::duplicate_remove_implicit_tail(FileActionUniquenessCase {
    removes: SelectedFileActions {
        rows: [
            file_action("remove-0.parquet", None),
            file_action("remove-0.parquet", None),
        ],
        selection_vector: &[true],
    },
    expected_error: Some(("multiple RemoveFile actions", "Duplicate file action in deletion vector transaction")),
    ..FileActionUniquenessCase::valid()
})]
#[case::duplicate_remove_unselected(FileActionUniquenessCase {
    removes: SelectedFileActions {
        rows: [
            file_action("remove-0.parquet", None),
            file_action("remove-0.parquet", None),
        ],
        selection_vector: &[true, false],
    },
    ..FileActionUniquenessCase::valid()
})]
#[case::add_remove_same_key(FileActionUniquenessCase {
    adds: [
        file_action("remove-0.parquet", None),
        file_action("add-1.parquet", None),
    ],
    expected_error: Some(("without a deletion vector", "Duplicate file action in deletion vector transaction")),
    ..FileActionUniquenessCase::valid()
})]
#[case::add_remove_same_path_different_dv(FileActionUniquenessCase {
    adds: [
        file_action("remove-0.parquet", None),
        file_action("add-1.parquet", None),
    ],
    removes: SelectedFileActions {
        rows: [
            file_action("remove-0.parquet", Some("memory:///old-dv")),
            file_action("remove-1.parquet", None),
        ],
        selection_vector: &[true, true],
    },
    ..FileActionUniquenessCase::valid()
})]
#[case::add_collides_with_dv_update(FileActionUniquenessCase {
    adds: [
        file_action("dv-0.parquet", None),
        file_action("add-1.parquet", None),
    ],
    dv_updates: SelectedFileActions {
        rows: [
            file_action("dv-0.parquet", Some("memory:///old-dv")),
            file_action("dv-1.parquet", None),
        ],
        selection_vector: &[true, true],
    },
    expected_error: Some(("multiple AddFile actions", "Duplicate file action in deletion vector transaction")),
    ..FileActionUniquenessCase::valid()
})]
#[case::add_ignores_unselected_dv_update_collision(FileActionUniquenessCase {
    adds: [
        file_action("dv-0.parquet", None),
        file_action("add-1.parquet", None),
    ],
    dv_updates: SelectedFileActions {
        rows: [
            file_action("dv-0.parquet", None),
            file_action("dv-1.parquet", None),
        ],
        selection_vector: &[false, true],
    },
    ..FileActionUniquenessCase::valid()
})]
#[case::remove_collides_with_dv_update(FileActionUniquenessCase {
    removes: SelectedFileActions {
        rows: [
            file_action("dv-0.parquet", None),
            file_action("remove-1.parquet", None),
        ],
        selection_vector: &[true, true],
    },
    expected_error: Some(("multiple RemoveFile actions", "Duplicate file action in deletion vector transaction")),
    ..FileActionUniquenessCase::valid()
})]
#[tokio::test]
async fn commit_validates_file_action_uniqueness(
    txn_mode: CommitMode<impl TransactionTestHelper>,
    #[case] case: FileActionUniquenessCase,
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    // === Initialize table with files ===
    let schema = schema_ref! { nullable "id": INTEGER };
    let (store, engine, table_url, _) = create_dv_table_with_files(
        &txn_mode,
        "file_action_uniqueness",
        schema,
        &[],
        &[
            "remove-0.parquet",
            "remove-1.parquet",
            "dv-0.parquet",
            "dv-1.parquet",
        ],
    )
    .await?;
    let txn_mode = txn_mode.for_store(store.clone());
    let snapshot = Snapshot::builder_for(table_url).build(engine.as_ref())?;
    let scan_files = get_scan_files(snapshot.clone(), engine.as_ref())?;
    let batches = scan_files
        .into_iter()
        .map(|scan_files| scan_files.apply_selection_vector().map(into_record_batch))
        .collect::<KernelResult<Vec<_>>>()?;
    let batch = concat_batches(&batches[0].schema(), &batches)?;
    let base_row = batch.slice(0, 1);
    let mut txn = txn_mode.begin_transaction_with(
        snapshot,
        engine.as_ref(),
        UpdateTableOperation::Write,
        "test-engine",
        true,
        |builder| {
            if case.dedup_validation_enabled {
                builder
            } else {
                builder.without_dedup_validation()
            }
        },
    )?;

    // === Stage AddFiles ===
    txn.add_files_in(
        &txn_mode,
        txn.add_file_metadata(
            case.adds
                .iter()
                .map(|file| {
                    (
                        file.path,
                        1, /* size */
                        1, /* modification_time */
                        Some(1),
                    )
                })
                .collect(),
        )?,
    )?;

    // === Stage RemoveFiles ===
    let removes = apply_path_dv(&base_row, &case.removes.rows)?;
    txn.remove_files_in(
        &txn_mode,
        FilteredEngineData::try_new(
            Box::new(ArrowEngineData::new(removes)),
            case.removes.selection_vector.to_vec(),
        )?,
    )?;

    // === Stage DV updates ===
    let scan_file = apply_path_dv(&base_row, &case.dv_updates.rows)?;
    let descriptors = case
        .dv_updates
        .rows
        .iter()
        .enumerate()
        .filter(|(index, _)| {
            case.dv_updates
                .selection_vector
                .get(*index)
                .copied()
                .unwrap_or(true)
        })
        .map(|(index, file)| {
            let descriptor = DeletionVectorDescriptor {
                storage_type: DeletionVectorStorageType::PersistedAbsolute,
                path_or_inline_dv: format!("memory:///new-dv-{index}.bin"),
                offset: Some(0),
                size_in_bytes: 1,
                cardinality: 1,
            };
            (file.path.to_string(), descriptor)
        })
        .collect();
    txn.update_deletion_vectors_in(
        &txn_mode,
        descriptors,
        std::iter::once(Ok(FilteredEngineData::try_new(
            Box::new(ArrowEngineData::new(scan_file)),
            case.dv_updates.selection_vector.to_vec(),
        )?)),
    )?;

    // === Commit and assert the result ===
    let result = txn.commit_in(&txn_mode, engine.as_ref());
    if let Some((imperative, declarative)) = case.expected_error {
        assert_result_error_with_message(
            result,
            if txn_mode.uses_relations() {
                declarative
            } else {
                imperative
            },
        );
    } else {
        result?.unwrap_committed();
    }
    Ok(())
}

#[derive(Clone)]
struct SelectedFileActions {
    rows: [FileActionInput; 2],
    selection_vector: &'static [bool],
}

#[derive(Clone)]
struct FileActionUniquenessCase {
    adds: [FileActionInput; 2],
    removes: SelectedFileActions,
    dv_updates: SelectedFileActions,
    dedup_validation_enabled: bool,
    expected_error: Option<(&'static str, &'static str)>,
}

impl FileActionUniquenessCase {
    fn valid() -> Self {
        Self {
            adds: [
                file_action("add-0.parquet", None),
                file_action("add-1.parquet", None),
            ],
            removes: SelectedFileActions {
                rows: [
                    file_action("remove-0.parquet", None),
                    file_action("remove-1.parquet", None),
                ],
                selection_vector: &[true, true],
            },
            dv_updates: SelectedFileActions {
                rows: [
                    file_action("dv-0.parquet", None),
                    file_action("dv-1.parquet", None),
                ],
                selection_vector: &[true, true],
            },
            expected_error: None,
            dedup_validation_enabled: true,
        }
    }
}

#[derive(Clone, Copy)]
struct FileActionInput {
    path: &'static str,
    path_or_inline_dv: Option<&'static str>,
}

const fn file_action(
    path: &'static str,
    path_or_inline_dv: Option<&'static str>,
) -> FileActionInput {
    FileActionInput {
        path,
        path_or_inline_dv,
    }
}

fn apply_path_dv(
    base_row: &RecordBatch,
    file_actions: &[FileActionInput],
) -> std::result::Result<RecordBatch, ArrowError> {
    let batch = concat_batches(
        &base_row.schema(),
        &vec![base_row.clone(); file_actions.len()],
    )?;
    let paths = Arc::new(StringArray::from(
        file_actions
            .iter()
            .map(|file| file.path)
            .collect::<Vec<_>>(),
    ));
    let batch = replace_column(&batch, "path", paths);

    let paths_or_inline_dvs = file_actions
        .iter()
        .map(|file| file.path_or_inline_dv)
        .collect::<Vec<_>>();
    let deletion_vectors = Arc::new(deletion_vector_array("p", &paths_or_inline_dvs));
    Ok(replace_column(&batch, "deletionVector", deletion_vectors))
}

#[derive(Clone, Copy)]
struct StagedRemoveFileModification {
    field: &'static str,
    value: StagedRemoveFileFieldValue,
    modified_row_index: usize,
}

#[derive(Clone, Copy)]
enum StagedRemoveFileFieldValue {
    Null,
    String(&'static str),
    Int64(i64),
}

impl StagedRemoveFileModification {
    const fn modify_value(
        field: &'static str,
        string_value: Option<&'static str>,
        modified_row_index: usize,
    ) -> Self {
        Self {
            field,
            value: match string_value {
                Some(value) => StagedRemoveFileFieldValue::String(value),
                None => StagedRemoveFileFieldValue::Null,
            },
            modified_row_index,
        }
    }

    const fn modify_size(size: i64, modified_row_index: usize) -> Self {
        Self {
            field: "size",
            value: StagedRemoveFileFieldValue::Int64(size),
            modified_row_index,
        }
    }
}

#[apply(commit_modes)]
#[case::missing_path(
    StagedRemoveFileModification::modify_value("path", None, 0 /* modified_row_index */),
    &[true, true, true],
    Some("missing required field 'path'"),
)]
#[case::empty_path(
    StagedRemoveFileModification::modify_value("path", Some(""), 1 /* modified_row_index */),
    &[true, true, true],
    Some("empty"),
)]
#[case::missing_path_unselected(
    StagedRemoveFileModification::modify_value("path", None, 2 /* modified_row_index */),
    &[true, true, false],
    None,
)]
#[case::short_selection_vector_missing_path(
    StagedRemoveFileModification::modify_value("path", None, 2 /* modified_row_index */),
    &[false, false],
    Some("missing required field 'path'"),
)]
#[case::missing_size(
    StagedRemoveFileModification::modify_value("size", None, 1 /* modified_row_index */),
    &[true, true, true],
    Some("missing required field 'size'"),
)]
#[case::missing_size_unselected(
    StagedRemoveFileModification::modify_value("size", None, 2 /* modified_row_index */),
    &[true, true, false],
    None,
)]
#[case::negative_size(
    StagedRemoveFileModification::modify_size(-1, 1 /* modified_row_index */),
    &[true, true, true],
    Some("size must be non-negative"),
)]
#[case::missing_modification_time(
    StagedRemoveFileModification::modify_value(
        "modificationTime",
        None,
        1 /* modified_row_index */,
    ),
    &[true, true, true],
    None,
)]
#[case::missing_stats(
    StagedRemoveFileModification::modify_value("stats", None, 2 /* modified_row_index */),
    &[true, true, true],
    None,
)]
#[case::missing_deletion_vector(
    StagedRemoveFileModification::modify_value(
        "deletionVector",
        None,
        0 /* modified_row_index */,
    ),
    &[true, true, true],
    None,
)]
#[case::missing_file_constant_values(
    StagedRemoveFileModification::modify_value(
        "fileConstantValues",
        None,
        1 /* modified_row_index */,
    ),
    &[true, true, true],
    None,
)]
#[tokio::test]
async fn commit_validates_staged_remove_fields(
    txn_mode: CommitMode<impl TransactionTestHelper>,
    #[case] modification: StagedRemoveFileModification,
    #[case] selection_vector: &[bool],
    #[case] expected_error: Option<&str>,
) -> delta_kernel::Result<()> {
    // === Create table ===
    let schema = get_simple_int_schema();
    let (table_url, engine, store, _table_name) =
        setup_test_table_p37(schema, &[], None, "remove_required_field_table").await?;
    let txn_mode = txn_mode.for_store(store.clone());
    let engine = Arc::new(engine);

    // === Insert files ===
    let snapshot = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
    let mut txn = txn_mode.begin_transaction_with(
        snapshot,
        engine.as_ref(),
        UpdateTableOperation::Write,
        "test-engine",
        true,
        |builder| builder,
    )?;
    let adds = txn.add_file_metadata(vec![
        ("file-1.parquet", 1, 1, Some(1)),
        ("file-2.parquet", 2, 2, Some(1)),
        ("file-3.parquet", 3, 3, Some(1)),
    ])?;
    txn.add_files_in(&txn_mode, adds)?;
    txn.commit_in(&txn_mode, engine.as_ref())?
        .unwrap_committed();

    // === Modify staged remove metadata ===
    let snapshot = Snapshot::builder_for(table_url).build(engine.as_ref())?;
    let mut batches = Vec::new();
    for scan_files in get_scan_files(snapshot.clone(), engine.as_ref())? {
        batches.push(into_record_batch(scan_files.apply_selection_vector()?));
    }
    let schema = batches
        .first()
        .expect("at least one scan metadata batch")
        .schema();
    let batch = concat_batches(&schema, &batches).map_err(KernelError::from)?;
    assert_eq!(batch.num_rows(), 3);
    let path_index = batch.schema().index_of("path").map_err(KernelError::from)?;
    let paths = batch
        .column(path_index)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("path is a string column");
    let mut expected_surviving_paths = paths
        .iter()
        .enumerate()
        .filter(|(row, _)| !selection_vector.get(*row).copied().unwrap_or(true))
        .map(|(_, path)| path.expect("path is present").to_owned())
        .collect::<Vec<_>>();
    expected_surviving_paths.sort();
    let corrupted = modify_staged_remove_file(&batch, modification).map_err(KernelError::from)?;

    // === Commit and assert ===
    let mut txn = txn_mode.begin_transaction(snapshot, engine.as_ref())?;
    txn.remove_files_in(
        &txn_mode,
        FilteredEngineData::try_new(
            Box::new(ArrowEngineData::new(corrupted)),
            selection_vector.to_vec(),
        )?,
    )?;
    if let Some(expected_error) = expected_error {
        assert_result_error_with_message(txn.commit_in(&txn_mode, engine.as_ref()), expected_error);
    } else {
        let snapshot = txn.commit_and_load(&txn_mode, engine.as_ref())?;
        let mut surviving_paths = Vec::new();
        for scan_files in get_scan_files(snapshot, engine.as_ref())? {
            let (data, selection_vector) = scan_files.into_parts();
            let batch = into_record_batch(data);
            let path_index = batch.schema().index_of("path").map_err(KernelError::from)?;
            let paths = batch
                .column(path_index)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("path is a string column");
            for row in 0..batch.num_rows() {
                if selection_vector.get(row).copied().unwrap_or(true) {
                    surviving_paths.push(paths.value(row).to_owned());
                }
            }
        }
        surviving_paths.sort();
        assert_eq!(surviving_paths, expected_surviving_paths);
    }
    Ok(())
}

#[apply(commit_modes)]
#[tokio::test]
async fn test_remove_files_adds_expected_entries(
    txn_mode: CommitMode<impl TransactionTestHelper>,
) -> delta_kernel::Result<()> {
    // This test verifies that Remove actions generated from scan metadata contain all expected
    // fields from the Remove struct (defined in kernel/src/actions/mod.rs).
    //
    // This test uses the table-with-dv-small dataset which contains files with tags and deletion
    // vectors.
    //
    // Not populated in the dataset are (covered by row_tracking tests):
    // baseRowId (optional i64)
    // defaultRowCommitVersion (optional i64)
    let _ = tracing_subscriber::fmt::try_init();

    let (_tmp_dir, tmp_table_path, engine, snapshot) = setup_table_with_dv_small()?;

    let mut txn = snapshot
        .clone()
        .update_table(UpdateTableOperation::Write, "test engine", true)
        .build_in(
            &txn_mode,
            engine.as_ref(),
            Box::new(FileSystemCommitter::new()),
        )?;

    let scan = snapshot.scan_builder().build()?;
    let scan_metadata = scan.scan_metadata(engine.as_ref())?.next().unwrap()?;

    let (data, selection_vector) = scan_metadata.scan_files.into_parts();
    let remove_metadata = FilteredEngineData::try_new(data, selection_vector)?;

    txn.remove_files_in(&txn_mode, remove_metadata)?;

    let result = txn.commit_in(&txn_mode, engine.as_ref())?;

    match result {
        CommitResult::Committed(committed) => {
            let commit_version = committed.commit_version();

            // Read the commit log directly to verify remove actions
            let commit_path = tmp_table_path.join(format!("_delta_log/{commit_version:020}.json"));
            let commit_content = std::fs::read_to_string(commit_path).map_err(KernelError::from)?;

            let parsed_commits: Vec<_> = Deserializer::from_str(&commit_content)
                .into_iter::<serde_json::Value>()
                .try_collect()
                .map_err(KernelError::from)?;

            // Verify we have at least commitInfo and remove actions
            assert!(
                parsed_commits.len() >= 2,
                "Expected at least 2 actions (commitInfo + remove)"
            );

            // Extract the commitInfo timestamp to validate against deletionTimestamp
            let commit_info_action = parsed_commits
                .iter()
                .find(|action| action.get("commitInfo").is_some())
                .expect("Missing commitInfo action");
            let commit_info = &commit_info_action["commitInfo"];
            let commit_timestamp = commit_info["timestamp"]
                .as_i64()
                .expect("Missing timestamp in commitInfo");

            // Verify remove actions
            let remove_actions: Vec<_> = parsed_commits
                .iter()
                .filter(|action| action.get("remove").is_some())
                .collect();

            assert!(
                !remove_actions.is_empty(),
                "Expected at least one remove action"
            );

            assert_eq!(remove_actions.len(), 1);
            let remove_action = remove_actions[0];
            let remove = &remove_action["remove"];

            // path (required)
            assert!(remove.get("path").is_some(), "Missing path field");
            let path = remove["path"].as_str().expect("path should be a string");
            assert_eq!(
                path,
                "part-00000-fae5310a-a37d-4e51-827b-c3d5516560ca-c000.snappy.parquet"
            );

            // dataChange (required)
            assert_eq!(remove["dataChange"].as_bool(), Some(true));

            // deletionTimestamp (optional) - should match commit timestamp
            let deletion_timestamp = remove["deletionTimestamp"]
                .as_i64()
                .expect("Missing deletionTimestamp");
            assert_eq!(
                deletion_timestamp, commit_timestamp,
                "deletionTimestamp should match commit timestamp"
            );

            // extendedFileMetadata (optional)
            assert_eq!(remove["extendedFileMetadata"].as_bool(), Some(true));

            // partitionValues (optional)
            let partition_vals = remove["partitionValues"]
                .as_object()
                .expect("Missing partitionValues");
            assert_eq!(partition_vals.len(), 0);

            // size (optional)
            let size = remove["size"].as_i64().expect("Missing size");
            assert_eq!(size, 635);

            // stats (optional)
            let stats = remove["stats"].as_str().expect("Missing stats");
            let stats_json: serde_json::Value =
                serde_json::from_str(stats).map_err(KernelError::from)?;
            assert_eq!(stats_json[NUM_RECORDS], 10);

            // tags (optional)
            let tags = remove["tags"].as_object().expect("Missing tags");
            assert_eq!(
                tags.get("INSERTION_TIME").and_then(|v| v.as_str()),
                Some("1677811178336000")
            );
            assert_eq!(
                tags.get("MIN_INSERTION_TIME").and_then(|v| v.as_str()),
                Some("1677811178336000")
            );
            assert_eq!(
                tags.get("MAX_INSERTION_TIME").and_then(|v| v.as_str()),
                Some("1677811178336000")
            );
            assert_eq!(
                tags.get("OPTIMIZE_TARGET_SIZE").and_then(|v| v.as_str()),
                Some("268435456")
            );

            // deletionVector (optional)
            let dv = remove["deletionVector"]
                .as_object()
                .expect("Missing deletionVector");
            assert_eq!(dv.get("storageType").and_then(|v| v.as_str()), Some("u"));
            assert_eq!(
                dv.get("pathOrInlineDv").and_then(|v| v.as_str()),
                Some("vBn[lx{q8@P<9BNH/isA")
            );
            assert_eq!(dv.get("offset").and_then(|v| v.as_i64()), Some(1));
            assert_eq!(dv.get("sizeInBytes").and_then(|v| v.as_i64()), Some(36));
            assert_eq!(dv.get("cardinality").and_then(|v| v.as_i64()), Some(2));

            // Row tracking fields should be absent as the feature is was not enabled on writing
            // row_tracking tests cover having these populated.
            assert!(remove.get("baseRowId").is_none());
            assert!(remove.get("defaultRowCommitVersion").is_none());

            // Kernel never populates adaptive-metadata-tree back references on writes, so a
            // classic remove must emit the field as null (omitted from the JSON commit).
            assert!(remove.get("backReference").is_none());
        }
        _ => panic!("Transaction should be committed"),
    }

    Ok(())
}

/// End-to-end check that a Remove committed to an adaptiveMetadata table conforms to the RFC:
/// `deletionTimestamp` is null (cleanup uses tree reachability, not timestamp expiry) and
/// `extendedFileMetadata` is true. Outside adaptiveMetadata,
/// `test_remove_files_adds_expected_entries` covers the timestamped, conditionally-extended shape.
#[cfg(feature = "adaptive-metadata-in-dev")]
#[tokio::test]
async fn remove_on_adaptive_metadata_table_nulls_deletion_timestamp_and_forces_extended_metadata()
-> delta_kernel::Result<()> {
    let txn_mode = imperative();
    // v1: create a `number: INTEGER` adaptiveMetadata table and append a data file.
    let (_tmp_dir, table_url, engine, snapshot) = create_number_table(
        &txn_mode,
        vec!["adaptiveMetadata-preview"],
        vec![],
        "id",
        true,
    )
    .await?;

    // v2: remove the file.
    let scan_files = snapshot
        .clone()
        .scan_builder()
        .build()?
        .scan_metadata(engine.as_ref())?
        .next()
        .expect("one scan-metadata batch")?
        .scan_files;
    let mut txn = txn_mode.begin_transaction_with(
        snapshot,
        engine.as_ref(),
        UpdateTableOperation::Write,
        "test-engine",
        true,
        |builder| builder,
    )?;
    txn.remove_files_in(&txn_mode, scan_files)?;
    txn.ack_row_tracking_preservation();
    let version = txn
        .commit_in(&txn_mode, engine.as_ref())?
        .unwrap_committed()
        .commit_version();

    let removes = read_actions_from_commit(&table_url, version, "remove")?;
    assert_eq!(removes.len(), 1, "expected exactly one remove action");
    let remove = &removes[0];
    assert!(
        remove.get("deletionTimestamp").is_none_or(|v| v.is_null()),
        "deletionTimestamp must be null under adaptiveMetadata, got {remove}"
    );
    assert_eq!(
        remove["extendedFileMetadata"].as_bool(),
        Some(true),
        "extendedFileMetadata must be true under adaptiveMetadata, got {remove}"
    );
    Ok(())
}

/// Verifies that `extendedFileMetadata` is true exactly when `size` and `partitionValues` are
/// present; `tags` does not affect it.
///
/// `Transaction::remove_files` requires `size`, so only `partitionValues` may be missing from that
/// pair.
#[apply(commit_modes)]
#[case::all_present(&[], true)]
#[case::missing_partition_values(&[ExtendedMetadataField::PartitionValues], false)]
#[case::missing_tags(&[ExtendedMetadataField::Tags], true)]
#[case::only_size(&[
    ExtendedMetadataField::PartitionValues,
    ExtendedMetadataField::Tags,
], false)]
#[tokio::test]
async fn test_remove_scanned_file_sets_extended_metadata(
    txn_mode: CommitMode<impl TransactionTestHelper>,
    #[case] missing_fields: &[ExtendedMetadataField],
    #[case] expected_extended_file_metadata: bool,
) -> delta_kernel::Result<()> {
    let (_temp_dir, table_url, engine, snapshot) =
        create_number_table(&txn_mode, vec![], vec![], "none", true).await?;

    let scan = snapshot.clone().scan_builder().build()?;
    let mut txn = txn_mode.begin_transaction_with(
        snapshot,
        engine.as_ref(),
        UpdateTableOperation::Write,
        "test-engine",
        true,
        |builder| builder,
    )?;
    for scan_metadata in scan.scan_metadata(engine.as_ref())? {
        txn.remove_files_in(
            &txn_mode,
            with_missing_extended_metadata_fields(
                engine.as_ref(),
                scan_metadata?.scan_files,
                missing_fields,
            )?,
        )?;
    }
    let commit_result = txn.commit_in(&txn_mode, engine.as_ref());
    commit_result?.unwrap_committed();
    let snapshot = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;

    let remove_actions = read_actions_from_commit(&table_url, 2, "remove")?;
    assert_eq!(remove_actions.len(), 1);
    let remove = &remove_actions[0];
    assert_eq!(
        remove["extendedFileMetadata"],
        expected_extended_file_metadata
    );
    for field in ExtendedMetadataField::ALL {
        let present = remove
            .get(field.name())
            .is_some_and(|value| !value.is_null());
        assert_eq!(present, !missing_fields.contains(&field));
    }

    let scan = snapshot.scan_builder().build()?;
    let mut surviving_files = 0;
    for scan_metadata in scan.scan_metadata(engine.as_ref())? {
        surviving_files += scan_metadata?
            .scan_files
            .selection_vector()
            .iter()
            .filter(|selected| **selected)
            .count();
    }
    assert_eq!(surviving_files, 0);

    Ok(())
}

#[apply(commit_modes)]
#[tokio::test]
async fn test_update_deletion_vectors_adds_expected_entries(
    txn_mode: CommitMode<impl TransactionTestHelper>,
    #[values(false, true)] data_change: bool,
) -> delta_kernel::Result<()> {
    // This test verifies that deletion vector updates write proper Remove and Add actions
    // to the transaction log.
    //
    // NOTE: Additional unit tests for update_deletion_vectors exist in
    // kernel/src/transaction/mod.rs
    //
    // The test validates:
    // 1. Transaction setup for DV updates
    // 2. Scanning and extracting scan files with DV data
    // 3. Creating new DV descriptors for the files
    // 4. Calling update_deletion_vectors to update the DVs
    // 5. Committing and verifying the generated actions
    //
    // Expected commit log structure:
    // - commitInfo: Contains metadata about the transaction
    // - remove: Contains OLD deletion vector data and original file metadata
    // - add: Contains NEW deletion vector data and updated file metadata
    //
    // The test ensures:
    // - Remove action has the OLD DV descriptor with all 5 fields
    // - Add action has the NEW DV descriptor with all 5 fields
    // - All file metadata is preserved (size, stats, tags, partitionValues)
    // - dataChange comes from the transaction, not from the scanned add's stored value
    // - deletionTimestamp matches commit timestamp
    let _ = tracing_subscriber::fmt::try_init();

    let (_tmp_dir, tmp_table_path, engine, snapshot) = setup_table_with_dv_small()?;

    // Create transaction with DV update mode enabled
    let mut txn = snapshot
        .clone()
        .update_table(UpdateTableOperation::Update, "test engine", data_change)
        .build_in(
            &txn_mode,
            engine.as_ref(),
            Box::new(FileSystemCommitter::new()),
        )?;

    let scan_files = get_scan_files(snapshot.clone(), engine.as_ref())?;

    // Create new DV descriptors for the files
    let file_path = "part-00000-fae5310a-a37d-4e51-827b-c3d5516560ca-c000.snappy.parquet";
    let mut dv_map = HashMap::new();

    // Create a NEW deletion vector descriptor (different from the original)
    let new_dv = DeletionVectorDescriptor {
        storage_type: DeletionVectorStorageType::PersistedRelative,
        path_or_inline_dv: "cd^-aqEH.-t@S}K{vb[*k^".to_string(),
        offset: Some(10),
        size_in_bytes: 40,
        cardinality: 3,
    };
    dv_map.insert(file_path.to_string(), new_dv);

    // Call update_deletion_vectors to exercise the API
    txn.update_deletion_vectors_in(&txn_mode, dv_map, scan_files.into_iter().map(Ok))?;

    // Commit the transaction
    let result = txn.commit_in(&txn_mode, engine.as_ref())?;

    match result {
        CommitResult::Committed(committed) => {
            let commit_version = committed.commit_version();

            // Read the original version 1 log to get original file metadata
            let original_log_path = tmp_table_path.join("_delta_log/00000000000000000001.json");
            let original_log_content =
                std::fs::read_to_string(original_log_path).map_err(KernelError::from)?;
            let original_commits: Vec<_> = Deserializer::from_str(&original_log_content)
                .into_iter::<serde_json::Value>()
                .try_collect()
                .map_err(KernelError::from)?;

            let file_path = "part-00000-fae5310a-a37d-4e51-827b-c3d5516560ca-c000.snappy.parquet";

            // Extract original file metadata from version 1
            let original_add = original_commits
                .iter()
                .find(|action| {
                    action
                        .get("add")
                        .and_then(|add| add.get("path").and_then(|p| p.as_str()))
                        == Some(file_path)
                })
                .expect("Missing original add action in version 1")
                .get("add")
                .expect("Should have add field");

            let original_size = original_add["size"]
                .as_i64()
                .expect("Original add action should have size");
            let original_partition_values = original_add["partitionValues"]
                .as_object()
                .expect("Original add action should have partitionValues");
            let original_tags = original_add.get("tags");

            // Read the commit log directly
            let commit_path = tmp_table_path.join(format!("_delta_log/{commit_version:020}.json"));
            let commit_content = std::fs::read_to_string(commit_path).map_err(KernelError::from)?;

            let parsed_commits: Vec<_> = Deserializer::from_str(&commit_content)
                .into_iter::<serde_json::Value>()
                .try_collect()
                .map_err(KernelError::from)?;

            // Should have commitInfo, remove, and add actions
            assert!(
                parsed_commits.len() >= 3,
                "Expected at least 3 actions (commitInfo + remove + add), got {}",
                parsed_commits.len()
            );

            // Extract commitInfo timestamp
            let commit_info_action = parsed_commits
                .iter()
                .find(|action| action.get("commitInfo").is_some())
                .expect("Missing commitInfo action");
            let commit_info = &commit_info_action["commitInfo"];
            let commit_timestamp = commit_info["timestamp"]
                .as_i64()
                .expect("Missing timestamp in commitInfo");

            // Verify remove action contains OLD DV information
            let remove_actions: Vec<_> = parsed_commits
                .iter()
                .filter(|action| action.get("remove").is_some())
                .collect();

            assert_eq!(
                remove_actions.len(),
                1,
                "Expected exactly one remove action"
            );

            let remove_action = remove_actions[0];
            let remove = &remove_action["remove"];

            assert_eq!(
                remove["path"].as_str(),
                Some(file_path),
                "Remove path should match"
            );
            assert_eq!(remove["dataChange"].as_bool(), Some(data_change));
            assert_eq!(
                remove["deletionTimestamp"].as_i64(),
                Some(commit_timestamp),
                "deletionTimestamp should match commit timestamp"
            );

            // Verify OLD deletion vector in remove action
            let old_dv = remove["deletionVector"]
                .as_object()
                .expect("Remove action should have deletionVector");
            assert_eq!(
                old_dv.get("storageType").and_then(|v| v.as_str()),
                Some("u"),
                "Old DV storage type should be 'u'"
            );
            assert_eq!(
                old_dv.get("pathOrInlineDv").and_then(|v| v.as_str()),
                Some("vBn[lx{q8@P<9BNH/isA"),
                "Old DV path should match original"
            );
            assert_eq!(
                old_dv.get("offset").and_then(|v| v.as_i64()),
                Some(1),
                "Old DV offset should be 1"
            );
            assert_eq!(
                old_dv.get("sizeInBytes").and_then(|v| v.as_i64()),
                Some(36),
                "Old DV size should be 36"
            );
            assert_eq!(
                old_dv.get("cardinality").and_then(|v| v.as_i64()),
                Some(2),
                "Old DV cardinality should be 2"
            );

            // Verify file metadata is preserved in remove action
            let remove_size = remove["size"]
                .as_i64()
                .expect("Remove action should have size");
            let remove_partition_values = remove["partitionValues"]
                .as_object()
                .expect("Remove action should have partitionValues");
            let remove_tags = remove.get("tags");

            // Verify add action contains NEW DV information
            let add_actions: Vec<_> = parsed_commits
                .iter()
                .filter(|action| action.get("add").is_some())
                .collect();

            assert_eq!(add_actions.len(), 1, "Expected exactly one add action");

            let add_action = add_actions[0];
            let add = &add_action["add"];

            assert_eq!(
                add["path"].as_str(),
                Some(file_path),
                "Add path should match"
            );
            assert_eq!(add["dataChange"].as_bool(), Some(data_change));

            // Verify NEW deletion vector in add action
            let new_dv = add["deletionVector"]
                .as_object()
                .expect("Add action should have deletionVector");
            assert_eq!(
                new_dv.get("storageType").and_then(|v| v.as_str()),
                Some("u"),
                "New DV storage type should be 'u'"
            );
            assert_eq!(
                new_dv.get("pathOrInlineDv").and_then(|v| v.as_str()),
                Some("cd^-aqEH.-t@S}K{vb[*k^"),
                "New DV path should match updated value"
            );
            assert_eq!(
                new_dv.get("offset").and_then(|v| v.as_i64()),
                Some(10),
                "New DV offset should be 10"
            );
            assert_eq!(
                new_dv.get("sizeInBytes").and_then(|v| v.as_i64()),
                Some(40),
                "New DV size should be 40"
            );
            assert_eq!(
                new_dv.get("cardinality").and_then(|v| v.as_i64()),
                Some(3),
                "New DV cardinality should be 3"
            );

            // Verify file metadata is preserved in add action
            let add_size = add["size"].as_i64().expect("Add action should have size");
            let add_partition_values = add["partitionValues"]
                .as_object()
                .expect("Add action should have partitionValues");
            let add_tags = add.get("tags");

            // Ensure metadata is consistent between remove and add actions
            assert_eq!(
                remove_size, add_size,
                "File size should be preserved between remove and add"
            );
            assert_eq!(
                remove_partition_values, add_partition_values,
                "Partition values should be preserved between remove and add"
            );
            assert_eq!(
                remove_tags, add_tags,
                "Tags should be preserved between remove and add"
            );
            // Ensure metadata matches the original file metadata from version 1
            assert_eq!(
                remove_size, original_size,
                "Remove action size should match original file size"
            );
            assert_eq!(
                add_size, original_size,
                "Add action size should match original file size"
            );
            assert_eq!(
                remove_partition_values, original_partition_values,
                "Remove action partition values should match original"
            );
            assert_eq!(
                add_partition_values, original_partition_values,
                "Add action partition values should match original"
            );
            assert_eq!(
                remove_tags, original_tags,
                "Remove action tags should match original"
            );
            assert_eq!(
                add_tags, original_tags,
                "Add action tags should match original"
            );
            let parse_stats = |action: &serde_json::Value| {
                serde_json::from_str::<serde_json::Value>(action["stats"].as_str().unwrap())
                    .map_err(KernelError::from)
            };
            let mut expected_stats = parse_stats(original_add)?;
            assert_eq!(parse_stats(remove)?, expected_stats);
            expected_stats[TIGHT_BOUNDS] = false.into();
            assert_eq!(parse_stats(add)?, expected_stats);
        }
        _ => panic!("Transaction should be committed"),
    }

    Ok(())
}

#[derive(Clone)]
struct ScanFileModification {
    field_name: &'static str,
    value: ArrayRef,
    row_id: usize,
}

#[apply(commit_modes)]
#[case::missing_path(
    ScanFileModification {
        field_name: "path",
        value: new_null_array(&ArrowDataType::Utf8, 1),
        row_id: 0,
    },
    "Number of matched DV files does not match number of new DV descriptors"
)]
#[case::empty_path(
    ScanFileModification {
        field_name: "path",
        value: string_array(""),
        row_id: 0,
    },
    "path must not be empty"
)]
#[case::missing_partition_values(
    ScanFileModification {
        field_name: "partitionValues",
        value: null_partition_values(),
        row_id: 1,
    },
    "missing required field 'partitionValues'"
)]
#[case::extra_partition_key(
    ScanFileModification {
        field_name: "partitionValues",
        value: string_map_array(&[("stray", Some("value"))]),
        row_id: 2,
    },
    "partitionValues keys"
)]
#[case::duplicate_partition_key(
    ScanFileModification {
        field_name: "partitionValues",
        value: string_map_array(&[
            ("stray", Some("first")),
            ("stray", Some("second")),
        ]),
        row_id: 0,
    },
    "duplicate partition column names"
)]
#[case::missing_size(
    ScanFileModification {
        field_name: "size",
        value: new_null_array(&ArrowDataType::Int64, 1),
        row_id: 1,
    },
    "missing required field 'size'"
)]
#[case::negative_size(
    ScanFileModification {
        field_name: "size",
        value: int64_array(-1),
        row_id: 2,
    },
    "size must be non-negative"
)]
#[case::missing_modification_time(
    ScanFileModification {
        field_name: "modificationTime",
        value: new_null_array(&ArrowDataType::Int64, 1),
        row_id: 0,
    },
    "missing required field 'modificationTime'"
)]
#[tokio::test]
async fn test_update_deletion_vectors_rejects_corrupted_scan_files(
    txn_mode: CommitMode<impl TransactionTestHelper>,
    #[case] modification: ScanFileModification,
    #[case] expected_error: &str,
    #[values(0, 1, 2)] invalid_batch_index: usize,
) -> delta_kernel::Result<()> {
    const BATCH_COUNT: usize = 3;

    let schema = schema_ref! {
        nullable "id": INTEGER,
        nullable "part": STRING,
    };
    let (store, engine, table_url, _) = create_dv_table_with_files(
        &txn_mode,
        "test_table",
        schema,
        &[("part", Some("value"))],
        &["file0.parquet", "file1.parquet", "file2.parquet"],
    )
    .await?;

    let txn_mode = txn_mode.for_store(store);
    let snapshot = Snapshot::builder_for(table_url).build(engine.as_ref())?;
    let scan_file = get_scan_files(snapshot.clone(), engine.as_ref())?
        .into_iter()
        .next()
        .expect("table should contain one scan-file batch");
    let (paths, scan_files) =
        make_scan_file_batches(scan_file, &modification, invalid_batch_index, BATCH_COUNT);
    let mut txn = txn_mode.begin_transaction_with(
        snapshot,
        engine.as_ref(),
        UpdateTableOperation::Write,
        "test-engine",
        true,
        |builder| builder,
    )?;
    let mut descriptors = sequential_dv_descriptors(&paths);
    if modification.field_name == "path" && !modification.value.is_null(0) {
        let path = modification.value.as_string::<i32>().value(0);
        let descriptor = descriptors
            .remove(&paths[modification.row_id])
            .expect("descriptor for the original path modified by this test");
        descriptors.insert(path.to_string(), descriptor);
    }
    let staged =
        txn.update_deletion_vectors_in(&txn_mode, descriptors, scan_files.into_iter().map(Ok));
    if txn_mode.uses_relations() {
        staged?;
        let expected_error = match modification.field_name {
            "path" if modification.value.is_null(0) => {
                "Missing scan file for a deletion vector update"
            }
            "path" => "Invalid deletion vector descriptor or path",
            "partitionValues" => "partitionValues that do not match the table",
            _ => expected_error,
        };
        assert_result_error_with_message(txn.commit_in(&txn_mode, engine.as_ref()), expected_error);
    } else if modification.field_name == "path" && modification.value.is_null(0) {
        assert_result_error_with_message(staged, expected_error);
    } else {
        staged?;
        assert_result_error_with_message(txn.commit_in(&txn_mode, engine.as_ref()), expected_error);
    }
    Ok(())
}

fn make_scan_file_batches(
    scan_file: FilteredEngineData,
    modification: &ScanFileModification,
    invalid_batch_index: usize,
    batch_count: usize,
) -> (Vec<String>, Vec<FilteredEngineData>) {
    let (data, selection_vector) = scan_file.into_parts();
    let batch = into_record_batch(data);
    let paths = selected_file_paths(&batch, &selection_vector);
    let batches = (0..batch_count)
        .map(|batch_index| {
            let selection_vector = if batch_index == invalid_batch_index {
                selection_vector.clone()
            } else {
                vec![false; batch.num_rows()]
            };
            let scan_file = FilteredEngineData::try_new(
                Box::new(ArrowEngineData::new(batch.clone())),
                selection_vector,
            )
            .expect("selection vector length should match scan-file row count");
            if batch_index == invalid_batch_index {
                modify_scan_file(scan_file, modification)
            } else {
                scan_file
            }
        })
        .collect();
    (paths, batches)
}

fn modify_scan_file(
    scan_file: FilteredEngineData,
    modification: &ScanFileModification,
) -> FilteredEngineData {
    let (data, selection_vector) = scan_file.into_parts();
    let batch = into_record_batch(data);
    let schema = batch.schema();
    let mut columns = batch.columns().to_vec();
    let row_index = (0..batch.num_rows())
        .filter(|&row_index| selection_vector.get(row_index).copied().unwrap_or(true))
        .nth(modification.row_id)
        .expect("modified selected row must exist in scan-file batch");

    if ["partitionValues", "baseRowId", "defaultRowCommitVersion"]
        .contains(&modification.field_name)
    {
        let constants_index = schema
            .index_of("fileConstantValues")
            .expect("fileConstantValues field in scan data");
        let constants = columns[constants_index].as_struct();
        let field_index = constants
            .fields()
            .iter()
            .position(|field| field.name() == modification.field_name)
            .expect("modified field in fileConstantValues");
        let value = constants.column(field_index);
        let mut constant_columns = constants.columns().to_vec();
        constant_columns[field_index] =
            replace_array_row(value, modification.value.clone(), row_index);
        columns[constants_index] = Arc::new(StructArray::new(
            constants.fields().clone(),
            constant_columns,
            constants.nulls().cloned(),
        ));
    } else {
        let field_index = schema
            .index_of(modification.field_name)
            .expect("modified field in scan data");
        columns[field_index] =
            replace_array_row(&columns[field_index], modification.value.clone(), row_index);
    }

    let batch = RecordBatch::try_new(schema, columns)
        .expect("modified scan-file schema and columns should form a valid batch");
    FilteredEngineData::try_new(Box::new(ArrowEngineData::new(batch)), selection_vector)
        .expect("selection vector length should match modified scan-file row count")
}

fn string_array(value: &str) -> ArrayRef {
    Arc::new(StringArray::from(vec![value]))
}

fn int64_array(value: i64) -> ArrayRef {
    Arc::new(Int64Array::from(vec![value]))
}

fn null_partition_values() -> ArrayRef {
    let partition_values = string_map_array(&[]);
    new_null_array(partition_values.data_type(), 1)
}

fn string_map_array(values: &[(&str, Option<&str>)]) -> ArrayRef {
    let mut builder = MapBuilder::new(
        Some(MapFieldNames {
            entry: "key_value".to_string(),
            key: "key".to_string(),
            value: "value".to_string(),
        }),
        StringBuilder::new(),
        StringBuilder::new(),
    )
    .with_keys_field(ArrowField::new("key", ArrowDataType::Utf8, false))
    .with_values_field(ArrowField::new("value", ArrowDataType::Utf8, true));
    for (key, value) in values {
        builder.keys().append_value(key);
        match value {
            Some(value) => builder.values().append_value(value),
            None => builder.values().append_null(),
        }
    }
    builder
        .append(true)
        .expect("partition-values row should be valid");
    Arc::new(builder.finish())
}

#[apply(commit_modes)]
#[case::unpartitioned(&[])]
#[case::partitioned(&[("value", Some("partition"))])]
#[tokio::test]
async fn test_update_deletion_vectors_multiple_files(
    txn_mode: CommitMode<impl TransactionTestHelper>,
    #[case] partition_values: &[(&str, Option<&str>)],
) -> delta_kernel::Result<()> {
    // This test verifies that update_deletion_vectors can update multiple files
    // in a single call, creating proper Remove and Add actions for each file.
    let _ = tracing_subscriber::fmt::try_init();

    let schema = schema_ref! {
        nullable "id": INTEGER,
        nullable "value": STRING,
    };

    // Setup: Create table with 3 files
    let file_names = &["file0.parquet", "file1.parquet", "file2.parquet"];
    let (store, engine, table_url, file_paths) = create_dv_table_with_files(
        &txn_mode,
        "test_table",
        schema,
        partition_values,
        file_names,
    )
    .await?;
    let txn_mode = txn_mode.for_store(store.clone());

    // Create DV update transaction
    let snapshot = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
    let mut txn = snapshot
        .clone()
        .update_table(UpdateTableOperation::Update, "test engine", true)
        .build_in(
            &txn_mode,
            engine.as_ref(),
            Box::new(FileSystemCommitter::new()),
        )?;

    let mut scan_files = get_scan_files(snapshot.clone(), engine.as_ref())?;

    // Update deletion vectors for all 3 files in a single call
    let dv_map = sequential_dv_descriptors(&file_paths);

    txn.update_deletion_vectors_in(&txn_mode, dv_map, scan_files.drain(..).map(Ok))?;

    // Commit the transaction
    let result = txn.commit_in(&txn_mode, engine.as_ref())?;

    match result {
        CommitResult::Committed(committed) => {
            let commit_version = committed.commit_version();

            // Read the commit log directly from object store
            let final_commit_path = table_url
                .join(&format!("_delta_log/{commit_version:020}.json"))
                .map_err(KernelError::from)?;
            let commit_content = store
                .get(&Path::from_url_path(final_commit_path.path()).map_err(KernelError::from)?)
                .await
                .map_err(KernelError::from)?
                .bytes()
                .await
                .map_err(KernelError::from)?;

            let parsed_commits: Vec<_> = Deserializer::from_slice(&commit_content)
                .into_iter::<serde_json::Value>()
                .try_collect()
                .map_err(KernelError::from)?;

            // Extract all remove and add actions
            let remove_actions: Vec<_> = parsed_commits
                .iter()
                .filter(|action| action.get("remove").is_some())
                .collect();

            let add_actions: Vec<_> = parsed_commits
                .iter()
                .filter(|action| action.get("add").is_some())
                .collect();

            // Should have 3 remove and 3 add actions
            assert_eq!(
                remove_actions.len(),
                3,
                "Expected 3 remove actions for 3 files"
            );
            assert_eq!(add_actions.len(), 3, "Expected 3 add actions for 3 files");

            // Verify each file has a DV in both remove and add
            for (idx, file_path) in file_paths.iter().enumerate() {
                // Find the remove action for this file
                let remove_action = remove_actions
                    .iter()
                    .find(|action| action["remove"]["path"].as_str() == Some(file_path.as_str()))
                    .unwrap_or_else(|| panic!("Should find remove action for {file_path}"));

                // Find the add action for this file
                let add_action = add_actions
                    .iter()
                    .find(|action| action["add"]["path"].as_str() == Some(file_path.as_str()))
                    .unwrap_or_else(|| panic!("Should find add action for {file_path}"));

                // Verify remove action does NOT have a DV (since these were newly written files)
                assert!(
                    remove_action["remove"]["deletionVector"].is_null(),
                    "Remove action for newly written file should not have a DV"
                );

                // Verify add action has the NEW DV
                let add_dv = add_action["add"]["deletionVector"]
                    .as_object()
                    .expect("Add action should have deletionVector");

                let expected_path = format!("memory:///dv_file_{idx}.bin");
                assert_eq!(
                    add_dv.get("pathOrInlineDv").and_then(|v| v.as_str()),
                    Some(expected_path.as_str()),
                    "DV path should match for file {file_path}"
                );
                assert_eq!(
                    add_dv.get("offset").and_then(|v| v.as_i64()),
                    Some(idx as i64 * 10),
                    "DV offset should match for file {file_path}"
                );
                assert_eq!(
                    add_dv.get("sizeInBytes").and_then(|v| v.as_i64()),
                    Some(40 + idx as i64),
                    "DV size should match for file {file_path}"
                );
                assert_eq!(
                    add_dv.get("cardinality").and_then(|v| v.as_i64()),
                    Some(idx as i64 + 1),
                    "DV cardinality should match for file {file_path}"
                );
            }
        }
        _ => panic!("Transaction should be committed"),
    }

    Ok(())
}

#[apply(commit_modes)]
#[case::target_in_explicit_prefix(&[true, true], &[0], false)]
#[case::target_in_implicit_tail(&[true, true], &[3], false)]
#[case::multiple_targets(&[true, true], &[0, 3], false)]
#[case::empty_selection_vector(&[], &[3], false)]
#[case::unselected_rows_are_ignored(&[true, false, true, false], &[2], false)]
#[case::unselected_target_is_rejected(&[true, false, true, false], &[2, 3], true)]
#[case::no_updates_short_selection_vector(&[true, true], &[], false)]
#[case::no_updates_empty_selection_vector(&[], &[], false)]
#[tokio::test]
async fn test_update_deletion_vectors_respects_selection_vector(
    txn_mode: CommitMode<impl TransactionTestHelper>,
    #[case] selection_vector: &[bool],
    #[case] target_indexes: &[usize],
    #[case] expect_mismatch: bool,
) -> delta_kernel::Result<()> {
    let schema = schema_ref! {
        nullable "id": INTEGER,
        nullable "value": STRING,
    };

    let file_names = &[
        "file0.parquet",
        "file1.parquet",
        "file2.parquet",
        "file3.parquet",
    ];
    let (store, engine, table_url, file_paths) =
        create_dv_table_with_files(&txn_mode, "test_table", schema, &[], file_names).await?;
    let txn_mode = txn_mode.for_store(store.clone());

    // Attach DV to all files first, if later DV updates incorrectly remove the existing DV,
    // the test will fail.
    let snapshot = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
    let mut setup_txn = txn_mode.begin_transaction(snapshot.clone(), engine.as_ref())?;
    let initial_dvs = sequential_dv_descriptors(&file_paths);
    let initial_dv_ids: HashMap<_, _> = initial_dvs
        .iter()
        .map(|(path, dv)| Ok((path.clone(), dv.unique_id_for(&snapshot)?)))
        .collect::<KernelResult<_>>()?;
    setup_txn.update_deletion_vectors_in(
        &txn_mode,
        initial_dvs,
        get_scan_files(snapshot, engine.as_ref())?
            .into_iter()
            .map(Ok),
    )?;
    setup_txn
        .commit_in(&txn_mode, engine.as_ref())?
        .unwrap_committed();

    let snapshot = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
    let mut txn = snapshot
        .clone()
        .update_table(UpdateTableOperation::Update, "test engine", true)
        .build_in(
            &txn_mode,
            engine.as_ref(),
            Box::new(FileSystemCommitter::new()),
        )?;

    let batches = get_scan_files(snapshot.clone(), engine.as_ref())?
        .into_iter()
        .map(|scan_files| scan_files.apply_selection_vector().map(into_record_batch))
        .collect::<KernelResult<Vec<_>>>()?;
    let batch = concat_batches(&batches[0].schema(), &batches).map_err(KernelError::from)?;
    let paths = batch.column_by_name("path").unwrap().as_string::<i32>();
    let targeted: Vec<_> = target_indexes
        .iter()
        .map(|&index| paths.value(index).to_owned())
        .collect();
    let dv_map: HashMap<String, DeletionVectorDescriptor> = targeted
        .iter()
        .map(|path| {
            (
                path.clone(),
                DeletionVectorDescriptor {
                    storage_type: DeletionVectorStorageType::PersistedAbsolute,
                    path_or_inline_dv: format!("memory:///dv_{path}.bin"),
                    offset: Some(1),
                    size_in_bytes: 40,
                    cardinality: 1,
                },
            )
        })
        .collect();
    let updated_dv_ids: HashMap<_, _> = dv_map
        .iter()
        .map(|(path, dv)| Ok((path.clone(), dv.unique_id_for(&snapshot)?)))
        .collect::<KernelResult<_>>()?;

    let scan_files = FilteredEngineData::try_new(
        Box::new(ArrowEngineData::new(batch)),
        selection_vector.to_vec(),
    )?;

    let update_result =
        txn.update_deletion_vectors_in(&txn_mode, dv_map, std::iter::once(Ok(scan_files)));
    if expect_mismatch {
        let expected_error =
            "Number of matched DV files does not match number of new DV descriptors";
        if txn_mode.uses_relations() {
            update_result?;
            assert_result_error_with_message(
                txn.commit_in(&txn_mode, engine.as_ref()),
                "Missing scan file for a deletion vector update",
            );
            let latest = Snapshot::builder_for(table_url).build(engine.as_ref())?;
            assert_eq!(latest.version(), snapshot.version());
            return Ok(());
        }
        assert_result_error_with_message(update_result, expected_error);
    } else {
        update_result?;
    }
    let committed = txn
        .commit_in(&txn_mode, engine.as_ref())?
        .unwrap_committed();
    let version = committed.commit_version();

    // Read the commit directly from the (in-memory) store.
    let commit_path = table_url
        .join(&format!("_delta_log/{version:020}.json"))
        .map_err(KernelError::from)?;
    let commit_content = store
        .get(&Path::from_url_path(commit_path.path()).map_err(KernelError::from)?)
        .await
        .map_err(KernelError::from)?
        .bytes()
        .await
        .map_err(KernelError::from)?;
    let actions: Vec<serde_json::Value> = Deserializer::from_slice(&commit_content)
        .into_iter()
        .try_collect()
        .map_err(KernelError::from)?;
    let adds: Vec<&serde_json::Value> = actions.iter().filter_map(|a| a.get("add")).collect();
    let removes: Vec<&serde_json::Value> = actions.iter().filter_map(|a| a.get("remove")).collect();

    let expected_count = if expect_mismatch {
        0
    } else {
        target_indexes.len()
    };
    assert_eq!(adds.len(), expected_count, "unexpected re-added files");
    assert_eq!(removes.len(), expected_count, "unexpected removed files");

    let mut added_paths: Vec<&str> = adds.iter().map(|a| a["path"].as_str().unwrap()).collect();
    added_paths.sort();
    let mut removed_paths: Vec<&str> = removes
        .iter()
        .map(|a| a["path"].as_str().unwrap())
        .collect();
    removed_paths.sort();
    let mut expected: Vec<&str> = if expect_mismatch {
        Vec::new()
    } else {
        targeted.iter().map(String::as_str).collect()
    };
    expected.sort();
    assert_eq!(
        added_paths, expected,
        "re-added paths must be exactly the targeted files"
    );
    assert_eq!(
        removed_paths, expected,
        "removed paths must be exactly the targeted files"
    );

    let dv_id = |action: &serde_json::Value| {
        let dv = &action["deletionVector"];
        format!(
            "{}{}@{}",
            dv["storageType"].as_str().unwrap(),
            dv["pathOrInlineDv"].as_str().unwrap(),
            dv["offset"].as_i64().unwrap()
        )
    };
    for add in &adds {
        let path = add["path"].as_str().unwrap();
        assert_eq!(dv_id(add), updated_dv_ids[path]);
    }
    for remove in &removes {
        let path = remove["path"].as_str().unwrap();
        assert_eq!(dv_id(remove), initial_dv_ids[path]);
    }

    // Each new add carries its DV and widened tightBounds, with numRecords preserved.
    for add in &adds {
        assert!(
            add["deletionVector"].is_object(),
            "new add must carry a deletion vector"
        );
        let stats: serde_json::Value =
            serde_json::from_str(add["stats"].as_str().unwrap()).map_err(KernelError::from)?;
        assert_eq!(
            stats[TIGHT_BOUNDS].as_bool(),
            Some(false),
            "DV-updated add must widen tightBounds"
        );
        assert_eq!(
            stats[NUM_RECORDS].as_i64(),
            Some(3),
            "numRecords must be preserved"
        );
    }

    Ok(())
}

#[apply(commit_modes)]
#[tokio::test]
async fn test_remove_files_verify_files_excluded_from_scan(
    txn_mode: CommitMode<impl TransactionTestHelper>,
) -> delta_kernel::Result<()> {
    // Adds and then removes files and then verifies they don't appear in the scan.

    // setup tracing
    let _ = tracing_subscriber::fmt::try_init();

    // create a simple table: one int column named 'number'
    let schema = get_simple_int_schema();

    for (table_url, engine, store, _table_name) in
        setup_test_tables(schema.clone(), &[], None, "test_table").await?
    {
        let txn_mode = txn_mode.for_store(store.clone());
        // First, add some files to the table
        let engine = Arc::new(engine);
        write_data_and_check_result_and_stats(
            &txn_mode,
            table_url.clone(),
            schema.clone(),
            engine.clone(),
            1,
        )
        .await?;

        // Get initial file count
        let snapshot = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
        let scan = snapshot.clone().scan_builder().build()?;
        let scan_metadata = scan.scan_metadata(engine.as_ref())?.next().unwrap()?;
        let (_, selection_vector) = scan_metadata.scan_files.into_parts();
        let initial_file_count = selection_vector.iter().filter(|&x| *x).count();

        assert!(initial_file_count > 0);

        // Now create a transaction to remove files
        let mut txn = txn_mode.begin_transaction(snapshot.clone(), engine.as_ref())?;

        // Create a new scan to get file metadata for removal
        let scan2 = snapshot.scan_builder().build()?;
        let scan_metadata2 = scan2.scan_metadata(engine.as_ref())?.next().unwrap()?;

        // Create FilteredEngineData for removal (select all rows for removal)
        let file_remove_count = (scan_metadata2.scan_files.data().len()
            - scan_metadata2.scan_files.selection_vector().len())
            + scan_metadata2
                .scan_files
                .selection_vector()
                .iter()
                .filter(|&x| *x)
                .count();
        assert!(file_remove_count > 0);

        // Add remove files to transaction
        txn.remove_files_in(&txn_mode, scan_metadata2.scan_files)?;

        // Commit the transaction
        let result = txn.commit_in(&txn_mode, engine.as_ref());

        match result? {
            CommitResult::Committed(committed) => {
                assert_eq!(committed.commit_version(), 2);

                let new_snapshot = Snapshot::builder_for(table_url.clone())
                    .at_version(2)
                    .build(engine.as_ref())?;

                let new_scan = new_snapshot.scan_builder().build()?;
                let mut new_file_count = 0;
                for new_metadata in new_scan.scan_metadata(engine.as_ref())? {
                    new_file_count += new_metadata?.scan_files.data().len();
                }

                // All files were removed, so new_file_count should be zero
                assert_eq!(new_file_count, 0);
            }
            _ => panic!("Transaction did not succeeed."),
        }
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ExtendedMetadataField {
    Size,
    PartitionValues,
    Tags,
}

impl ExtendedMetadataField {
    const ALL: [Self; 3] = [Self::Size, Self::PartitionValues, Self::Tags];

    fn name(self) -> &'static str {
        match self {
            Self::Size => "size",
            Self::PartitionValues => "partitionValues",
            Self::Tags => "tags",
        }
    }
}

fn with_missing_extended_metadata_fields(
    engine: &dyn Engine,
    scan_files: FilteredEngineData,
    missing_fields: &[ExtendedMetadataField],
) -> KernelResult<FilteredEngineData> {
    let (data, selection_vector) = scan_files.into_parts();
    let map_type = MapType::new(DataType::STRING, DataType::STRING, true);
    let tags = if missing_fields.contains(&ExtendedMetadataField::Tags) {
        Scalar::null(map_type.clone())
    } else {
        Scalar::Map(MapData::try_new(map_type.clone(), [("key", "value")])?)
    };
    let mut patch =
        ExpressionStructPatchBuilder::new().replace_at(["fileConstantValues"], "tags", lit(tags));
    for field in missing_fields {
        patch = match field {
            ExtendedMetadataField::Size => patch.replace("size", null_lit(DataType::LONG)),
            ExtendedMetadataField::PartitionValues => patch.replace_at(
                ["fileConstantValues"],
                field.name(),
                null_lit(map_type.clone()),
            ),
            ExtendedMetadataField::Tags => patch,
        };
    }
    let schema = scan_row_schema();
    let evaluator = engine.evaluation_handler().new_expression_evaluator(
        schema.clone(),
        Arc::new(Expr::struct_patch(patch)?),
        schema.into(),
    )?;
    let data = evaluator.evaluate(data.as_ref())?;
    FilteredEngineData::try_new(data, selection_vector)
}

#[apply(commit_modes)]
#[tokio::test]
async fn test_remove_files_with_modified_selection_vector(
    txn_mode: CommitMode<impl TransactionTestHelper>,
) -> delta_kernel::Result<()> {
    // This test verifies that we can selectively remove files by:
    // 1. Calling remove_files multiple times with different subsets
    // 2. Modifying the selection vector to choose which files to remove

    let _ = tracing_subscriber::fmt::try_init();

    let schema = get_simple_int_schema();

    for (table_url, engine, store, _table_name) in
        setup_test_tables(schema.clone(), &[], None, "test_table").await?
    {
        let txn_mode = txn_mode.for_store(store.clone());
        let engine = Arc::new(engine);

        // Write data multiple times to create multiple files
        for i in 1..=5 {
            write_data_and_check_result_and_stats(
                &txn_mode,
                table_url.clone(),
                schema.clone(),
                engine.clone(),
                i,
            )
            .await?;
        }

        // Get initial file count
        let snapshot = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
        let scan = snapshot.clone().scan_builder().build()?;

        let mut initial_file_count = 0;
        for metadata in scan.scan_metadata(engine.as_ref())? {
            let metadata = metadata?;
            initial_file_count += metadata
                .scan_files
                .selection_vector()
                .iter()
                .filter(|&x| *x)
                .count();
        }

        assert!(
            initial_file_count >= 3,
            "Need at least 3 files for this test, got {initial_file_count}"
        );

        // Create a transaction to remove files in two batches
        let mut txn = snapshot
            .clone()
            .update_table(UpdateTableOperation::Delete, "selective remove test", true)
            .build_in(
                &txn_mode,
                engine.as_ref(),
                Box::new(FileSystemCommitter::new()),
            )?;

        // First batch: Remove only the first file
        let scan2 = snapshot.clone().scan_builder().build()?;
        let scan_metadata2 = scan2.scan_metadata(engine.as_ref())?.next().unwrap()?;
        let (data, mut selection_vector) = scan_metadata2.scan_files.into_parts();

        // Select only the first file for removal
        let mut first_batch_removed = 0;
        for selected in selection_vector.iter_mut() {
            if *selected && first_batch_removed < 1 {
                // Keep selected for removal
                first_batch_removed += 1;
            } else {
                // Don't remove
                *selected = false;
            }
        }

        assert_eq!(
            first_batch_removed, 1,
            "Should remove exactly 1 file in first batch"
        );
        txn.remove_files_in(
            &txn_mode,
            FilteredEngineData::try_new(data, selection_vector)?,
        )?;

        // Second batch: Remove only the last file
        let scan3 = snapshot.clone().scan_builder().build()?;
        let scan_metadata3 = scan3.scan_metadata(engine.as_ref())?.next().unwrap()?;
        let (data2, mut selection_vector2) = scan_metadata3.scan_files.into_parts();

        // Find the last selected file and keep only that one selected
        let mut last_selected_idx = None;
        for (i, &selected) in selection_vector2.iter().enumerate() {
            if selected {
                last_selected_idx = Some(i);
            }
        }

        // Deselect all except the last one
        for (i, selected) in selection_vector2.iter_mut().enumerate() {
            if Some(i) != last_selected_idx {
                *selected = false;
            }
        }

        let second_batch_removed = selection_vector2.iter().filter(|&x| *x).count();
        assert_eq!(
            second_batch_removed, 1,
            "Should remove exactly 1 file in second batch"
        );
        txn.remove_files_in(
            &txn_mode,
            FilteredEngineData::try_new(data2, selection_vector2)?,
        )?;

        // Commit the transaction
        let result = txn.commit_in(&txn_mode, engine.as_ref())?;

        match result {
            CommitResult::Committed(committed) => {
                assert_eq!(committed.commit_version(), 6);

                // Verify that exactly 2 files were removed (1 from each batch)
                let new_snapshot = Snapshot::builder_for(table_url.clone())
                    .at_version(6)
                    .build(engine.as_ref())?;

                let new_scan = new_snapshot.scan_builder().build()?;
                let mut new_file_count = 0;
                for new_metadata in new_scan.scan_metadata(engine.as_ref())? {
                    let metadata = new_metadata?;
                    new_file_count += metadata
                        .scan_files
                        .selection_vector()
                        .iter()
                        .filter(|&x| *x)
                        .count();
                }

                // Verify we removed exactly 2 files (1 + 1)
                let total_removed = first_batch_removed + second_batch_removed;
                assert_eq!(total_removed, 2);
                assert_eq!(new_file_count, initial_file_count - total_removed);
                assert!(new_file_count > 0, "At least one file should remain");
            }
            _ => panic!("Transaction did not succeed"),
        }
    }
    Ok(())
}

/// Regression test for https://github.com/delta-io/delta-kernel-rs/issues/2040
///
/// When `scan_metadata()` is called with a predicate, the scan row schema includes a
/// `stats_parsed` column (7th column). Passing that scan metadata to `remove_files()` then
/// `commit()` previously failed with "Too few fields in output schema" because the transform
/// evaluator exhausted the output schema when it encountered the extra column.
///
/// Both predicate and non-predicate scans are tested because `remove_files` should behave
/// identically regardless. Cases also vary the checkpoint format:
/// - `use_struct_stats_checkpoint=false`: `stats` is non-null (raw JSON from the Add action). The
///   remove action's `stats` comes from passthrough.
/// - `use_struct_stats_checkpoint=true`: a checkpoint is written with `writeStatsAsJson=false,
///   writeStatsAsStruct=true`, so the checkpoint stores `stats_parsed` but omits the raw `stats`
///   JSON string. Scan rows from that checkpoint have `stats=null` but `stats_parsed` non-null. The
///   remove action's `stats` is produced via `coalesce(null, to_json(stats_parsed))`, which
///   exercises the coalesce path in the fix.
#[apply(commit_modes)]
#[case(false, false)]
#[case(false, true)]
#[case(true, false)]
#[case(true, true)]
// Multi-thread runtime required because the struct-stats checkpoint case calls
// `Snapshot::checkpoint`, which makes nested `block_on` calls that deadlock
// a single-threaded executor. `TokioMultiThreadExecutor` uses `block_in_place`
// which avoids the deadlock.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_remove_files_after_predicate_scan_includes_stats_parsed(
    txn_mode: CommitMode<impl TransactionTestHelper>,
    #[case] use_struct_stats_checkpoint: bool,
    #[case] use_predicate: bool,
) -> delta_kernel::Result<()> {
    let _ = tracing_subscriber::fmt::try_init();

    let schema = get_simple_int_schema();

    // Use a local directory so we can inspect the commit log for stats content.
    let tmp_dir = tempdir().map_err(KernelError::from)?;
    let tmp_url = Url::from_directory_path(tmp_dir.path()).unwrap();

    for (table_url, engine, _store, _table_name) in
        setup_test_tables(schema.clone(), &[], Some(&tmp_url), "test_table").await?
    {
        let engine = Arc::new(engine);

        // Write data (two parquet files with numbers [1,2,3] and [4,5,6]).
        write_data_and_check_result_and_stats(
            &txn_mode,
            table_url.clone(),
            schema.clone(),
            engine.clone(),
            1,
        )
        .await?;

        // When use_struct_stats_checkpoint=true, update table properties so the checkpoint
        // omits the stats JSON string (writeStatsAsJson=false) but stores stats as a struct
        // (writeStatsAsStruct=true). After checkpointing, scan rows from the checkpoint have
        // stats=null and stats_parsed=non-null, exercising the coalesce path in the fix.
        let snapshot = if use_struct_stats_checkpoint {
            let table_path = table_url.to_file_path().unwrap();
            let snapshot_v2 = set_table_properties(
                table_path.to_str().unwrap(),
                &table_url,
                engine.as_ref(),
                1,
                &[
                    ("delta.checkpoint.writeStatsAsJson", "false"),
                    ("delta.checkpoint.writeStatsAsStruct", "true"),
                ],
            )?;
            // `Snapshot::checkpoint` makes nested `block_on` calls internally (it reads the
            // log segment lazily while writing). This requires `TokioMultiThreadExecutor`,
            // which uses `block_in_place` to avoid deadlocking a single-thread runtime.
            let mt_engine = create_default_engine_mt_executor(&table_url)?;
            snapshot_v2.checkpoint(mt_engine.as_ref(), None)?;
            Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?
        } else {
            Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?
        };

        // commit_version = 2 (no checkpoint) or 3 (properties commit + checkpoint bump)
        let expected_commit_version = if use_struct_stats_checkpoint { 3 } else { 2 };

        // Always request all stats columns so stats_parsed is present in scan metadata
        // regardless of whether a predicate is used. This ensures remove_files can always
        // reconstruct stats (including the coalesce path when writeStatsAsJson=false).
        let mut scan_builder = snapshot
            .clone()
            .scan_builder()
            .with_stats(StatsOptions::all());
        if use_predicate {
            scan_builder = scan_builder
                .with_predicate(Arc::new(Pred::from_expr(expr!(col("number") > 0_i32))));
        }
        let scan = scan_builder.build()?;

        let mut txn = txn_mode.begin_transaction_with(
            snapshot,
            engine.as_ref(),
            UpdateTableOperation::Write,
            "test-engine",
            true,
            |builder| builder,
        )?;

        // Pass scan metadata (which contains stats_parsed) directly to remove_files.
        // This previously failed with "Too few fields in output schema".
        for scan_metadata in scan.scan_metadata(engine.as_ref())? {
            txn.remove_files_in(&txn_mode, scan_metadata?.scan_files)?;
        }

        let committed = txn
            .commit_in(&txn_mode, engine.as_ref())?
            .unwrap_committed();
        assert_eq!(committed.commit_version(), expected_commit_version);

        let remove_actions =
            read_actions_from_commit(&table_url, expected_commit_version, "remove")?;
        assert!(
            !remove_actions.is_empty(),
            "expected remove actions in commit"
        );

        // stats must be populated in every remove action: stats_parsed is always present
        // (via `StatsOptions::all()`), so the coalesce path handles even checkpoints
        // that omit the raw JSON stats string (writeStatsAsJson=false).
        for remove in &remove_actions {
            let stats_str = remove["stats"]
                .as_str()
                .expect("stats field should be a non-null JSON string");
            let stats: serde_json::Value =
                serde_json::from_str(stats_str).map_err(KernelError::from)?;
            assert!(
                stats[NUM_RECORDS].as_i64().unwrap_or(0) > 0,
                "stats.numRecords should be populated, got: {stats}"
            );
        }
    }
    Ok(())
}

/// Remove files via scan metadata on a partitioned table. Covers these parsed-column shapes:
///
/// - no predicate: `stats_parsed` only.
/// - data-column predicate: `stats_parsed` only.
/// - partition predicate: both parsed columns.
/// - partition values only: `partitionValues_parsed` only.
///
/// `expected_partitions` lists the `country` values expected across the generated Remove actions.
#[apply(commit_modes)]
#[case::no_predicate(
    StatsOptions::all(),
    PartitionValuesOptions::string_map_only(),
    None /* predicate */,
    &["usa", "japan"],
    true /* expect_stats */,
)]
#[case::data_predicate(
    StatsOptions::all(),
    PartitionValuesOptions::string_map_only(),
    Some(Pred::from_expr(expr!(col("id") > 0_i32))),
    &["usa", "japan"],
    true /* expect_stats */,
)]
#[case::partition_predicate(
    StatsOptions::all(),
    PartitionValuesOptions::string_map_only(),
    Some(Pred::from_expr(expr!(col("country") == lit("usa".to_string())))),
    &["usa"],
    true /* expect_stats */,
)]
#[case::partition_values_only(
    StatsOptions::none(),
    PartitionValuesOptions::with_struct(),
    None /* predicate */,
    &["usa", "japan"],
    false /* expect_stats */,
)]
#[tokio::test]
async fn test_remove_files_partitioned_with_parsed_columns(
    txn_mode: CommitMode<impl TransactionTestHelper>,
    #[case] stats: StatsOptions,
    #[case] partition_values: PartitionValuesOptions,
    #[case] predicate: Option<Pred>,
    #[case] expected_partitions: &[&str],
    #[case] expect_stats: bool,
) -> delta_kernel::Result<()> {
    let _ = tracing_subscriber::fmt::try_init();

    let partition_col = "country";
    let table_schema = schema_ref! {
        nullable "id": INTEGER,
        nullable "country": STRING,
    };
    let data_schema = schema_ref! { nullable "id": INTEGER };

    // Local directory backing: `read_actions_from_commit` reads commit JSON off disk
    // and does not support the default in-memory store's `memory://` URL.
    let tmp_dir = tempdir().map_err(KernelError::from)?;
    let tmp_url = Url::from_directory_path(tmp_dir.path()).unwrap();

    for (table_url, engine, _store, _table_name) in setup_test_tables(
        table_schema.clone(),
        &[partition_col],
        Some(&tmp_url),
        "test_table",
    )
    .await?
    {
        let engine = Arc::new(engine);

        // Write two partitions: country="usa" and country="japan".
        let mut txn = txn_mode.load_and_begin_transaction_with(
            table_url.clone(),
            engine.as_ref(),
            UpdateTableOperation::Write,
            "test-engine",
            true,
            |builder| builder,
        )?;
        let write_state = txn.write_state()?;
        let append_data = [[1, 2, 3], [10, 20, 30]].map(|data| -> delta_kernel::KernelResult<_> {
            let data = RecordBatch::try_new(
                Arc::new(data_schema.as_ref().try_into_arrow()?),
                vec![Arc::new(Int32Array::from(data.to_vec()))],
            )?;
            Ok(Box::new(ArrowEngineData::new(data)))
        });
        for (data, partition_val) in append_data.into_iter().zip(["usa", "japan"]) {
            let ctx = write_state
                .write_context_builder()
                .with_partition_values(HashMap::from([(
                    partition_col.to_string(),
                    Scalar::String(partition_val.into()),
                )]))
                .build()?;
            let add_meta = engine.write_parquet(data?.as_ref(), &ctx).await?;
            txn.add_files_in(&txn_mode, add_meta)?;
        }
        txn.commit_in(&txn_mode, engine.as_ref())?
            .unwrap_committed();

        let snapshot = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
        let mut scan_builder = snapshot
            .clone()
            .scan_builder()
            .with_stats(stats.clone())
            .with_partition_values(partition_values.clone());
        if let Some(pred) = predicate.clone() {
            scan_builder = scan_builder.with_predicate(Arc::new(pred));
        }
        let scan = scan_builder.build()?;

        let mut txn = txn_mode.begin_transaction_with(
            snapshot,
            engine.as_ref(),
            UpdateTableOperation::Write,
            "test-engine",
            true,
            |builder| builder,
        )?;
        for scan_metadata in scan.scan_metadata(engine.as_ref())? {
            txn.remove_files_in(&txn_mode, scan_metadata?.scan_files)?;
        }
        let committed = txn
            .commit_in(&txn_mode, engine.as_ref())?
            .unwrap_committed();
        assert_eq!(committed.commit_version(), 2);

        let remove_actions = read_actions_from_commit(&table_url, 2, "remove")?;
        assert_eq!(
            remove_actions.len(),
            expected_partitions.len(),
            "unexpected remove count; got {}: {remove_actions:?}",
            remove_actions.len()
        );

        let mut actual_partitions: Vec<String> = remove_actions
            .iter()
            .filter_map(|r| {
                r["partitionValues"][partition_col]
                    .as_str()
                    .map(String::from)
            })
            .collect();
        actual_partitions.sort();
        let mut expected_sorted: Vec<String> =
            expected_partitions.iter().map(|s| s.to_string()).collect();
        expected_sorted.sort();
        assert_eq!(
            actual_partitions, expected_sorted,
            "partitionValues mismatch across removes; got: {remove_actions:?}"
        );

        for remove in &remove_actions {
            if expect_stats {
                let stats_str = remove["stats"]
                    .as_str()
                    .expect("stats field should be a non-null JSON string");
                let stats: serde_json::Value =
                    serde_json::from_str(stats_str).map_err(KernelError::from)?;
                assert!(
                    stats[NUM_RECORDS].as_i64().unwrap_or(0) > 0,
                    "stats.numRecords should be populated, got: {stats}"
                );
            } else {
                assert!(remove["stats"].is_null());
            }
        }
    }
    Ok(())
}

fn modify_staged_remove_file(
    batch: &RecordBatch,
    modification: StagedRemoveFileModification,
) -> KernelResult<RecordBatch, ArrowError> {
    let field_index = batch.schema().index_of(modification.field)?;
    let modified_value = match modification.value {
        StagedRemoveFileFieldValue::Null => {
            new_null_array(batch.schema().field(field_index).data_type(), 1)
        }
        StagedRemoveFileFieldValue::String(value) => {
            Arc::new(StringArray::from(vec![value])) as ArrayRef
        }
        StagedRemoveFileFieldValue::Int64(value) => {
            Arc::new(Int64Array::from(vec![value])) as ArrayRef
        }
    };
    let mut columns = batch.columns().to_vec();
    columns[field_index] = replace_array_row(
        batch.column(field_index),
        modified_value,
        modification.modified_row_index,
    );
    RecordBatch::try_new(batch.schema(), columns)
}

/// `(temp_dir, table_path, engine, snapshot)` returned by [`setup_table_with_dv_small`].
type DvSmallTableSetup = (
    tempfile::TempDir,
    std::path::PathBuf,
    Arc<dyn Engine>,
    Arc<Snapshot>,
);

/// Copies the `table-with-dv-small` fixture into a fresh tempdir, builds a default engine, and
/// loads a snapshot at version 1.
///
/// Returns `(temp_dir, table_path, engine, snapshot)`. Keep `temp_dir` alive for the test;
/// `table_path` lets callers read commit JSON directly off disk.
fn setup_table_with_dv_small() -> delta_kernel::Result<DvSmallTableSetup> {
    let temp_dir = tempfile::tempdir().map_err(KernelError::from)?;
    let table_path = temp_dir.path().join("table-with-dv-small");
    let source_path = std::fs::canonicalize(std::path::PathBuf::from(
        "./tests/data/table-with-dv-small/",
    ))
    .map_err(KernelError::from)?;
    copy_directory(&source_path, &table_path)?;

    let table_url = Url::from_directory_path(&table_path).expect("table path must be a valid URL");
    let engine: Arc<dyn Engine> = create_default_engine(&table_url)?;
    let snapshot = Snapshot::builder_for(table_url)
        .at_version(1)
        .build(engine.as_ref())?;
    Ok((temp_dir, table_path, engine, snapshot))
}

/// On an adaptiveMetadata table, a remove naming a DV file as `'r'` cancels the add that named the
/// same DV file as `'u'`: the file drops out of the scan, and the incremental scan reports the
/// remove under the id that [`DeletionVectorDescriptor::unique_id_for`] derives for the add's DV.
#[cfg(feature = "adaptive-metadata-in-dev")]
#[tokio::test]
async fn adaptive_metadata_remove_cancels_add_across_dv_storage_types()
-> std::result::Result<(), Box<dyn std::error::Error>> {
    let txn_mode = imperative();
    // v1: create an adaptiveMetadata table with one data file.
    let (_tmp_dir, table_url, engine, snapshot) = create_number_table(
        &txn_mode,
        vec!["adaptiveMetadata-preview"],
        vec![],
        "id",
        true,
    )
    .await?;
    let path = read_actions_from_commit(&table_url, 1, "add")?[0]["path"]
        .as_str()
        .expect("add path should be present")
        .to_string();

    // v2: attach a `'u'` DV to the file.
    let u_dv = DeletionVectorDescriptor {
        storage_type: DeletionVectorStorageType::PersistedRelative,
        path_or_inline_dv: "ab^-aqEH.-t@S}K{vb[*k^".to_string(),
        offset: Some(4),
        size_in_bytes: 40,
        cardinality: 1,
    };
    let mut txn = txn_mode.begin_transaction_with(
        snapshot.clone(),
        engine.as_ref(),
        UpdateTableOperation::Update,
        "test-engine",
        true,
        |builder| builder,
    )?;
    txn.update_deletion_vectors_in(
        &txn_mode,
        HashMap::from([(path.clone(), u_dv.clone())]),
        get_scan_files(snapshot, engine.as_ref())?
            .into_iter()
            .map(Ok),
    )?;
    txn.ack_row_tracking_preservation();
    let snapshot = txn.commit_and_load(&txn_mode, engine.as_ref())?;

    // v3: remove the file, then rewrite the remove's DV to the equivalent `'r'` encoding.
    let mut txn = txn_mode.begin_transaction_with(
        snapshot.clone(),
        engine.as_ref(),
        UpdateTableOperation::Delete,
        "test-engine",
        true,
        |builder| builder,
    )?;
    for scan_files in get_scan_files(snapshot, engine.as_ref())? {
        txn.remove_files_in(&txn_mode, scan_files)?;
    }
    txn.ack_row_tracking_preservation();
    let version = txn
        .commit_in(&txn_mode, engine.as_ref())?
        .unwrap_committed()
        .commit_version();
    let commit_path = table_url
        .join(&format!("_delta_log/{version:020}.json"))
        .map_err(delta_kernel::KernelError::from)?
        .to_file_path()
        .expect("local table");
    let commit = std::fs::read_to_string(&commit_path)?;
    let u_json = r#""storageType":"u","pathOrInlineDv":"ab^-aqEH.-t@S}K{vb[*k^""#;
    let r_json = r#""storageType":"r","pathOrInlineDv":"ab/deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin""#;
    assert!(
        commit.contains(u_json),
        "unexpected remove encoding: {commit}"
    );
    std::fs::write(&commit_path, commit.replace(u_json, r_json))
        .map_err(delta_kernel::KernelError::from)?;

    let snapshot = Snapshot::builder_for(table_url).build(engine.as_ref())?;
    let live_files: usize = get_scan_files(snapshot.clone(), engine.as_ref())?
        .into_iter()
        .map(|scan_files| Ok(into_record_batch(scan_files.apply_selection_vector()?).num_rows()))
        .sum::<KernelResult<_>>()?;
    assert_eq!(live_files, 0, "the 'r' remove should cancel the 'u' add");

    let expected_remove = FileActionKey::new(path, Some(u_dv.unique_id_for(&snapshot)?));
    let summary = snapshot
        .incremental_scan_builder(version - 1)
        .build(engine.as_ref())?
        .expect("commits in range should be available")
        .into_summary()?;
    assert_eq!(summary.removes, HashSet::from([expected_remove]));
    Ok(())
}

/// Creates a `number: INTEGER` table with the given protocol/features/column-mapping mode and
/// appends one data file with values `[1, 2, 3]`.
///
/// Returns `(temp_dir, table_url, engine, snapshot)` with `snapshot` at version 1 (post-append).
/// Backed by a local filesystem store so callers can use `read_actions_from_commit`.
async fn create_number_table<M: TransactionTestHelper>(
    txn_mode: &CommitMode<M>,
    reader_features: Vec<&str>,
    writer_features: Vec<&str>,
    column_mapping_mode: &str,
    use_37_protocol: bool,
) -> delta_kernel::Result<(tempfile::TempDir, Url, Arc<dyn Engine>, Arc<Snapshot>)> {
    let temp_dir = tempfile::tempdir().map_err(KernelError::from)?;
    let temp_dir_url =
        Url::from_directory_path(temp_dir.path()).expect("tempdir path must be a valid URL");
    let (store, engine, table_location) = engine_store_setup("number_table", Some(&temp_dir_url));
    let engine = Arc::new(engine);

    let table_url = create_table_with_column_mapping_mode(
        store,
        table_location,
        get_simple_int_schema(),
        &[],
        use_37_protocol,
        reader_features,
        writer_features,
        column_mapping_mode,
    )
    .await?;

    let snapshot = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
    let snapshot = txn_mode
        .insert_data_and_load(
            snapshot,
            &engine,
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .await?;
    Ok((temp_dir, table_url, engine, snapshot))
}

#[template]
#[apply(commit_modes)]
#[case::enabled_selected(RowTrackingMetadataCase {
    row_tracking_state: RowTrackingState::Enabled,
    selection_vector: &[true, true, true],
    expected_error: Some("row-tracking field"),
})]
#[case::supported_selected(RowTrackingMetadataCase {
    row_tracking_state: RowTrackingState::Supported,
    selection_vector: &[true, true, true],
    expected_error: None,
})]
#[case::suspended_selected(RowTrackingMetadataCase {
    row_tracking_state: RowTrackingState::Suspended,
    selection_vector: &[true, true, true],
    expected_error: None,
})]
#[case::unsupported_selected(RowTrackingMetadataCase {
    row_tracking_state: RowTrackingState::Unsupported,
    selection_vector: &[true, true, true],
    expected_error: None,
})]
#[case::enabled_implicitly_selected(RowTrackingMetadataCase {
    row_tracking_state: RowTrackingState::Enabled,
    selection_vector: &[false],
    expected_error: Some("row-tracking field"),
})]
#[case::supported_implicitly_selected(RowTrackingMetadataCase {
    row_tracking_state: RowTrackingState::Supported,
    selection_vector: &[false],
    expected_error: None,
})]
#[case::enabled_invalid_row_unselected(RowTrackingMetadataCase {
    row_tracking_state: RowTrackingState::Enabled,
    selection_vector: &[true, false, true],
    expected_error: None,
})]
#[case::supported_invalid_row_unselected(RowTrackingMetadataCase {
    row_tracking_state: RowTrackingState::Supported,
    selection_vector: &[true, false, true],
    expected_error: None,
})]
#[case::enabled_none_selected(RowTrackingMetadataCase {
    row_tracking_state: RowTrackingState::Enabled,
    selection_vector: &[false, false, false],
    expected_error: None,
})]
#[case::supported_none_selected(RowTrackingMetadataCase {
    row_tracking_state: RowTrackingState::Supported,
    selection_vector: &[false, false, false],
    expected_error: None,
})]
fn row_tracking_metadata_cases(
    #[case] case: RowTrackingMetadataCase,
    #[values(None, Some(-1))] value: Option<i64>,
    #[values("baseRowId", "defaultRowCommitVersion")] field: &'static str,
    #[values("none", "name", "id")] cm_mode: &str,
) {
}

#[apply(row_tracking_metadata_cases)]
#[tokio::test]
async fn commit_validates_remove_row_tracking_metadata(
    case: RowTrackingMetadataCase,
    value: Option<i64>,
    field: &'static str,
    cm_mode: &str,
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    check_remove_row_tracking_metadata(imperative(), &case, value, field, cm_mode)?;
    // Declarative commits validate row IDs on DV replacements. Only imperative commits also
    // require valid row IDs on selected ordinary removes.
    #[cfg(feature = "declarative-plans")]
    if case.expected_error.is_none() {
        check_remove_row_tracking_metadata(declarative(), &case, value, field, cm_mode)?;
    }
    Ok(())
}

fn check_remove_row_tracking_metadata(
    txn_mode: CommitMode<impl TransactionTestHelper>,
    case: &RowTrackingMetadataCase,
    value: Option<i64>,
    field: &'static str,
    cm_mode: &str,
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    let RowTrackingMetadataCase {
        row_tracking_state,
        selection_vector,
        expected_error,
    } = *case;
    // === Given a table with row tracking in the requested state ===
    let (_temp_dir, engine, snapshot) =
        create_row_tracking_table(&txn_mode, row_tracking_state, cm_mode)?;
    let (original, corrupted) = batch_with_invalid_row_tracking_meta(
        snapshot.clone(),
        engine.as_ref(),
        ScanFileModification {
            field_name: field,
            value: Arc::new(Int64Array::from(vec![value])),
            row_id: 1,
        },
    )?;
    let selected_paths = selected_file_paths(&original, selection_vector);
    let mut expected = row_tracking_file_metadata(&original);
    for path in &selected_paths {
        expected.remove(path);
    }

    // === When committing removals of the selected files ===
    let corrupted = FilteredEngineData::try_new(
        Box::new(ArrowEngineData::new(corrupted)),
        selection_vector.to_vec(),
    )?;
    let mut txn = txn_mode.begin_transaction(snapshot, engine.as_ref())?;
    txn.ack_row_tracking_preservation();
    txn.remove_files_in(&txn_mode, corrupted)?;

    // === Expect a validation error or the exact surviving file metadata ===
    if let Some(expected_error) = expected_error {
        assert_result_error_with_message(
            txn.commit_in(&txn_mode, engine.as_ref()),
            &format!("{expected_error} '{field}'"),
        );
    } else {
        assert_row_tracking_files(
            txn.commit_and_load(&txn_mode, engine.as_ref())?,
            engine.as_ref(),
            &expected,
        )?;
    }
    Ok(())
}

#[apply(row_tracking_metadata_cases)]
#[tokio::test]
async fn commit_validates_dv_row_tracking_metadata(
    txn_mode: CommitMode<impl TransactionTestHelper>,
    case: RowTrackingMetadataCase,
    value: Option<i64>,
    field: &'static str,
    cm_mode: &str,
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    let RowTrackingMetadataCase {
        row_tracking_state,
        selection_vector,
        expected_error,
    } = case;
    // === Given a table with row tracking in the requested state ===
    let (_temp_dir, engine, snapshot) =
        create_row_tracking_table(&txn_mode, row_tracking_state, cm_mode)?;
    let (original, corrupted) = batch_with_invalid_row_tracking_meta(
        snapshot.clone(),
        engine.as_ref(),
        ScanFileModification {
            field_name: field,
            value: Arc::new(Int64Array::from(vec![value])),
            row_id: 1,
        },
    )?;
    let selected_paths = selected_file_paths(&original, selection_vector);
    let mut expected = row_tracking_file_metadata(&original);
    let corrupted_metadata = row_tracking_file_metadata(&corrupted);
    for path in &selected_paths {
        expected.insert(path.clone(), corrupted_metadata[path]);
    }

    // === When committing DV updates for the selected files ===
    let corrupted = FilteredEngineData::try_new(
        Box::new(ArrowEngineData::new(corrupted)),
        selection_vector.to_vec(),
    )?;
    let mut txn = txn_mode.begin_transaction(snapshot, engine.as_ref())?;
    txn.ack_row_tracking_preservation();
    txn.update_deletion_vectors_in(
        &txn_mode,
        sequential_dv_descriptors(&selected_paths),
        std::iter::once(Ok(corrupted)),
    )?;

    // === Expect a validation error or the exact surviving file metadata ===
    if let Some(expected_error) = expected_error {
        let message = if txn_mode.uses_relations() {
            "Invalid row-tracking metadata for DV update".to_owned()
        } else {
            format!("{expected_error} '{field}'")
        };
        assert_result_error_with_message(txn.commit_in(&txn_mode, engine.as_ref()), &message);
    } else {
        assert_row_tracking_files(
            txn.commit_and_load(&txn_mode, engine.as_ref())?,
            engine.as_ref(),
            &expected,
        )?;
    }
    Ok(())
}

#[derive(Debug)]
struct RowTrackingMetadataCase {
    row_tracking_state: RowTrackingState,
    selection_vector: &'static [bool],
    expected_error: Option<&'static str>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RowTrackingState {
    Enabled,
    Supported,
    Suspended,
    Unsupported,
}

type RowTrackingTableSetup = (tempfile::TempDir, Arc<dyn Engine>, Arc<Snapshot>);

fn create_row_tracking_table<M: TransactionTestHelper>(
    txn_mode: &CommitMode<M>,
    row_tracking_state: RowTrackingState,
    cm_mode: &str,
) -> std::result::Result<RowTrackingTableSetup, Box<dyn std::error::Error>> {
    let (temp_dir, table_path, engine) = test_table_setup()?;
    let mut properties = vec![
        ("delta.enableDeletionVectors", "true"),
        ("delta.columnMapping.mode", cm_mode),
    ];
    match row_tracking_state {
        RowTrackingState::Enabled => properties.push(("delta.enableRowTracking", "true")),
        RowTrackingState::Supported | RowTrackingState::Suspended => {
            properties.push(("delta.feature.rowTracking", "supported"));
        }
        RowTrackingState::Unsupported => {}
    }
    let snapshot = create_table(
        &table_path,
        schema_ref! { nullable "id": INTEGER },
        "Test/1.0",
        true,
    )
    .with_table_properties(properties)
    .build_in(
        txn_mode,
        engine.as_ref(),
        Box::new(FileSystemCommitter::new()),
    )?
    .commit_and_load(txn_mode, engine.as_ref())?;
    let mut txn = txn_mode.begin_transaction(snapshot, engine.as_ref())?;
    txn.add_files_in(
        txn_mode,
        txn.add_file_metadata(vec![
            ("file0.parquet", 10, 1, Some(3)),
            ("file1.parquet", 10, 1, Some(3)),
            ("file2.parquet", 10, 1, Some(3)),
        ])?,
    )?;
    let snapshot = txn.commit_and_load(txn_mode, engine.as_ref())?;
    // Create-table does not support suspension; suspend after assigning the original metadata.
    let snapshot = if row_tracking_state == RowTrackingState::Suspended {
        let table_url = Url::from_directory_path(&table_path).unwrap();
        set_table_properties(
            &table_path,
            &table_url,
            engine.as_ref(),
            snapshot.version(),
            &[("delta.rowTrackingSuspended", "true")],
        )?
    } else {
        snapshot
    };
    Ok((temp_dir, engine, snapshot))
}

fn batch_with_invalid_row_tracking_meta(
    snapshot: Arc<Snapshot>,
    engine: &dyn Engine,
    modification: ScanFileModification,
) -> delta_kernel::Result<(RecordBatch, RecordBatch)> {
    let scan_file = selected_scan_file_batch(snapshot, engine)?;
    assert_eq!(scan_file.data().len(), 3);
    let original = into_record_batch(scan_file.apply_selection_vector()?);
    let scan_file = FilteredEngineData::with_all_rows_selected(Box::new(ArrowEngineData::new(
        original.clone(),
    )));
    let (corrupted, _) = modify_scan_file(scan_file, &modification).into_parts();
    Ok((original, into_record_batch(corrupted)))
}

fn selected_file_paths(batch: &RecordBatch, selection_vector: &[bool]) -> Vec<String> {
    batch
        .column_by_name("path")
        .unwrap()
        .as_string::<i32>()
        .iter()
        .enumerate()
        .filter(|(row, _)| selection_vector.get(*row).copied().unwrap_or(true))
        .map(|(_, path)| path.unwrap().to_owned())
        .collect()
}

fn row_tracking_file_metadata(batch: &RecordBatch) -> HashMap<String, AddActionRowTracking> {
    let constants = batch
        .column_by_name("fileConstantValues")
        .unwrap()
        .as_struct();
    let base_row_ids = constants
        .column_by_name("baseRowId")
        .unwrap()
        .as_primitive::<Int64Type>();
    let versions = constants
        .column_by_name("defaultRowCommitVersion")
        .unwrap()
        .as_primitive::<Int64Type>();
    batch
        .column_by_name("path")
        .unwrap()
        .as_string::<i32>()
        .iter()
        .zip(base_row_ids.iter())
        .zip(versions.iter())
        .map(|((path, base_row_id), default_row_commit_version)| {
            (
                path.unwrap().to_owned(),
                AddActionRowTracking {
                    base_row_id,
                    default_row_commit_version,
                },
            )
        })
        .collect()
}

fn assert_row_tracking_files(
    snapshot: Arc<Snapshot>,
    engine: &dyn Engine,
    expected: &HashMap<String, AddActionRowTracking>,
) -> delta_kernel::Result<()> {
    let mut actual = HashMap::new();
    for scan_files in get_scan_files(snapshot, engine)? {
        let batch = into_record_batch(scan_files.apply_selection_vector()?);
        actual.extend(row_tracking_file_metadata(&batch));
    }
    assert_eq!(&actual, expected);
    Ok(())
}
