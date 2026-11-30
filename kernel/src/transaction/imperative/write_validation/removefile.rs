//! Remove-file validations.

use std::sync::LazyLock;

use super::utils::{
    DELETION_VECTOR_NAME, OFFSET_NAME, PATH_OR_INLINE_DV_NAME, STORAGE_TYPE_NAME,
    columns_and_types_from_schema, dv_id_at, validate_required_field_exist,
    validate_row_tracking_metadata,
};
use super::{
    FileActionUniquenessValidator, RowTrackingEnablement, StagedDataValidator, Validation,
};
#[cfg(feature = "declarative-plans")]
use crate::EngineData;
#[cfg(feature = "declarative-plans")]
use crate::engine_data::RowVisitor;
use crate::engine_data::{FilteredEngineData, GetData, TypedGetData as _};
use crate::expressions::column_name;
use crate::scan::log_replay::{
    BASE_ROW_ID_NAME, DEFAULT_ROW_COMMIT_VERSION_NAME, FILE_CONSTANT_VALUES_NAME, PATH_NAME,
    SIZE_NAME,
};
use crate::scan::scan_row_schema;
use crate::schema::ColumnNamesAndTypes;
use crate::utils::require;
use crate::{KernelError, KernelResult};

/// Column indices, matching the order in [`REMOVE_FILE_COLUMNS_FOR_VALIDATION`].
const PATH: usize = 0;
const SIZE: usize = 1;
const DELETION_VECTOR_STORAGE_TYPE: usize = 2;
const BASE_ROW_ID: usize = 5;
const DEFAULT_ROW_COMMIT_VERSION: usize = 6;

static REMOVE_FILE_COLUMNS_FOR_VALIDATION: LazyLock<KernelResult<ColumnNamesAndTypes>> =
    LazyLock::new(|| {
        let names = vec![
            column_name!(PATH_NAME),
            column_name!(SIZE_NAME),
            column_name!(DELETION_VECTOR_NAME, STORAGE_TYPE_NAME),
            column_name!(DELETION_VECTOR_NAME, PATH_OR_INLINE_DV_NAME),
            column_name!(DELETION_VECTOR_NAME, OFFSET_NAME),
            column_name!(FILE_CONSTANT_VALUES_NAME, BASE_ROW_ID_NAME),
            column_name!(FILE_CONSTANT_VALUES_NAME, DEFAULT_ROW_COMMIT_VERSION_NAME),
        ];
        columns_and_types_from_schema(&scan_row_schema(), names)
    });

/// Runs mandatory validations for every selected RemoveFile row. When `uniqueness_validator` is
/// provided, also checks and records each selected RemoveFile against the file actions (addFile,
/// removeFile) already recorded in it.
/// For example, this can detect a file staged for both removal and a DV update.
pub(crate) fn validate_remove_files(
    removes: &[FilteredEngineData],
    row_tracking_enablement: RowTrackingEnablement,
    uniqueness_validator: Option<&mut FileActionUniquenessValidator>,
) -> KernelResult<()> {
    StagedDataValidator::for_remove_files(row_tracking_enablement, uniqueness_validator)?
        .validate_selected_rows(removes)
}

/// Runs the mandatory RemoveFile rules on every row of one batch. The caller passes a batch whose
/// rows are all selected.
#[cfg(feature = "declarative-plans")]
pub(in crate::transaction) fn validate_remove_file_rows(
    batch: &dyn EngineData,
    row_tracking_enablement: RowTrackingEnablement,
) -> KernelResult<()> {
    let mut validator = StagedDataValidator::for_remove_files(row_tracking_enablement, None)?;
    RowVisitor::visit_rows_of(&mut validator, batch)
}

impl<'a> StagedDataValidator<'a> {
    fn for_remove_files(
        row_tracking_enablement: RowTrackingEnablement,
        uniqueness_validator: Option<&'a mut FileActionUniquenessValidator>,
    ) -> KernelResult<Self> {
        let columns = REMOVE_FILE_COLUMNS_FOR_VALIDATION
            .as_ref()
            .map_err(|error| {
                KernelError::internal_error(format!(
                    "RemoveFile validation columns must exist in the scan-row schema: {error}"
                ))
            })?;
        let mut validations: Vec<Box<dyn Validation + 'a>> =
            vec![Box::new(MandatoryRemoveFileValidation {
                row_tracking_enablement,
            })];
        if let Some(uniqueness_validator) = uniqueness_validator {
            validations.push(Box::new(RemoveFileUniquenessValidation {
                uniqueness_validator,
            }));
        }
        Ok(StagedDataValidator::new(columns, validations))
    }
}

/// Mandatory validations for every selected RemoveFile row.
///
/// `path` must be present and non-empty, and `size` must be present and non-negative.
///
/// The protocol defines `size` as optional, but kernel requires it because its `RemoveFile`
/// actions currently come only from `AddFile` actions, which provide `size`.
struct MandatoryRemoveFileValidation {
    row_tracking_enablement: RowTrackingEnablement,
}

impl Validation for MandatoryRemoveFileValidation {
    fn validate_row<'a>(
        &mut self,
        row: usize,
        getters: &[&'a dyn GetData<'a>],
    ) -> KernelResult<()> {
        let path: &str = getters[PATH].get_opt(row, "path")?.ok_or_else(|| {
            KernelError::missing_data("RemoveFile is missing required field 'path'")
        })?;
        require!(
            !path.is_empty(),
            KernelError::generic("RemoveFile path must not be empty")
        );
        let size = validate_required_field_exist::<i64>(
            getters[SIZE].get_opt(row, "size")?,
            path,
            "size",
        )?;
        require!(
            size >= 0,
            KernelError::generic(format!(
                "RemoveFile for '{path}' has negative size {size}; size must be non-negative"
            ))
        );
        if self.row_tracking_enablement == RowTrackingEnablement::Enabled {
            validate_row_tracking_metadata(
                path,
                getters[BASE_ROW_ID].get_opt(row, BASE_ROW_ID_NAME)?,
                getters[DEFAULT_ROW_COMMIT_VERSION]
                    .get_opt(row, DEFAULT_ROW_COMMIT_VERSION_NAME)?,
            )?;
        }
        Ok(())
    }
}

/// Validates selected RemoveFile uniqueness against file actions (addFile, removeFile) in
/// `uniqueness_validator` and records each selected RemoveFile into it.
struct RemoveFileUniquenessValidation<'a> {
    uniqueness_validator: &'a mut FileActionUniquenessValidator,
}

impl Validation for RemoveFileUniquenessValidation<'_> {
    fn validate_row<'a>(
        &mut self,
        row: usize,
        getters: &[&'a dyn GetData<'a>],
    ) -> KernelResult<()> {
        let path: &str = getters[PATH].get(row, PATH_NAME)?;
        let dv_id = dv_id_at(getters, DELETION_VECTOR_STORAGE_TYPE, row)?;
        self.uniqueness_validator.record_remove(path, dv_id)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rstest::rstest;
    use test_utils::{deletion_vector_array, replace_column};

    use super::*;
    use crate::arrow::array::{ArrayRef, Int64Array, StringArray, new_null_array};
    use crate::arrow::compute::concat_batches;
    use crate::arrow::datatypes::Schema as ArrowSchema;
    use crate::arrow::record_batch::RecordBatch;
    use crate::engine::arrow_conversion::TryIntoArrow as _;
    use crate::engine::arrow_data::ArrowEngineData;
    use crate::expressions::ColumnName;
    use crate::unit_test_utils::assert_result_error_with_message;

    #[test]
    fn column_indices_match_schema_order() {
        let columns = REMOVE_FILE_COLUMNS_FOR_VALIDATION
            .as_ref()
            .expect("RemoveFile validation columns should exist in the scan-row schema");
        let (names, _) = columns.as_ref();
        assert_eq!(names[PATH], ColumnName::new(["path"]));
        assert_eq!(names[SIZE], ColumnName::new(["size"]));
        assert_eq!(
            names[DELETION_VECTOR_STORAGE_TYPE],
            ColumnName::new([DELETION_VECTOR_NAME, STORAGE_TYPE_NAME])
        );
        assert_eq!(
            names[DELETION_VECTOR_STORAGE_TYPE + 1],
            ColumnName::new([DELETION_VECTOR_NAME, PATH_OR_INLINE_DV_NAME])
        );
        assert_eq!(
            names[DELETION_VECTOR_STORAGE_TYPE + 2],
            ColumnName::new([DELETION_VECTOR_NAME, OFFSET_NAME])
        );
        assert_eq!(
            names[BASE_ROW_ID],
            ColumnName::new([FILE_CONSTANT_VALUES_NAME, BASE_ROW_ID_NAME])
        );
        assert_eq!(
            names[DEFAULT_ROW_COMMIT_VERSION],
            ColumnName::new([FILE_CONSTANT_VALUES_NAME, DEFAULT_ROW_COMMIT_VERSION_NAME])
        );
        assert_eq!(names.len(), 7);
    }

    #[rstest]
    #[case::selected(&[true, true], Some("multiple RemoveFile actions"))]
    #[case::unselected(&[true, false], None)]
    fn duplicate_remove_paths_validate_selected_rows(
        #[case] selection_vector: &[bool],
        #[case] expected_error: Option<&str>,
        #[values(false, true)] multiple_batches: bool,
    ) {
        let removes = if multiple_batches {
            selection_vector
                .iter()
                .zip(["dv-1", "dv-2"])
                .map(|(&selected, dv_id)| {
                    FilteredEngineData::try_new(
                        Box::new(ArrowEngineData::new(nullable_staged_remove_file(
                            "same",
                            Some(dv_id),
                        ))),
                        vec![selected],
                    )
                    .expect("selection vector length should match staged RemoveFile row count")
                })
                .collect()
        } else {
            let batch =
                nullable_staged_remove_files(&["same", "same"], &[Some("dv-1"), Some("dv-2")]);
            vec![
                FilteredEngineData::try_new(
                    Box::new(ArrowEngineData::new(batch)),
                    selection_vector.to_vec(),
                )
                .expect("selection vector length should match staged RemoveFile row count"),
            ]
        };
        let result = validate_remove_files(&removes);

        if let Some(expected_error) = expected_error {
            assert_result_error_with_message(result, expected_error);
        } else {
            result.expect("unselected duplicate RemoveFile should be ignored");
        }
    }

    #[rstest]
    #[case::valid_non_negative_sizes(
        &[
            Some("dummy_path_1"),
            Some("dummy_path_2"),
            Some("dummy_path_3"),
        ],
        &[Some(1), Some(0), Some(1)],
        &[true, true, true],
        None,
    )]
    #[case::missing_path_selected(
        &[None, Some("dummy_path_2"), Some("dummy_path_3")],
        &[Some(1), Some(1), Some(1)],
        &[true, true, true],
        Some("missing required field 'path'"),
    )]
    #[case::empty_path_selected(
        &[Some("dummy_path_1"), Some(""), Some("dummy_path_3")],
        &[Some(1), Some(1), Some(1)],
        &[true, true, true],
        Some("path must not be empty"),
    )]
    #[case::invalid_paths_unselected(
        &[None, Some(""), Some("dummy_path_3")],
        &[Some(1), Some(1), Some(1)],
        &[false, false, true],
        None,
    )]
    #[case::missing_size_selected(
        &[
            Some("dummy_path_1"),
            Some("dummy_path_2"),
            Some("dummy_path_3"),
        ],
        &[Some(1), None, Some(1)],
        &[true, true, true],
        Some("missing required field 'size'"),
    )]
    #[case::negative_size_selected(
        &[
            Some("dummy_path_1"),
            Some("dummy_path_2"),
            Some("dummy_path_3"),
        ],
        &[Some(1), Some(1), Some(-1)],
        &[true, true, true],
        Some("size must be non-negative"),
    )]
    #[case::invalid_sizes_unselected(
        &[
            Some("dummy_path_1"),
            Some("dummy_path_2"),
            Some("dummy_path_3"),
        ],
        &[None, Some(-1), Some(1)],
        &[false, false, true],
        None,
    )]
    #[case::short_selection_vector_selects_trailing_invalid_row(
        &[Some("dummy_path_1"), Some("dummy_path_2"), None],
        &[Some(1), Some(1), Some(1)],
        &[false, false],
        Some("missing required field 'path'"),
    )]
    fn remove_file_values_accepted_or_rejected(
        #[case] paths: &[Option<&str>],
        #[case] sizes: &[Option<i64>],
        #[case] selection_vector: &[bool],
        #[case] expected_error: Option<&str>,
        #[values(0, 1)] case_batch_index: usize,
    ) {
        let batch = replace_column(
            &nullable_staged_remove_files(
                &["valid-path-0", "valid-path-1", "valid-path-2"],
                &[None, None, None],
            ),
            "path",
            Arc::new(StringArray::from(paths.to_vec())),
        );
        let batch = replace_column(&batch, "size", Arc::new(Int64Array::from(sizes.to_vec())));
        let remove = FilteredEngineData::try_new(
            Box::new(ArrowEngineData::new(batch)),
            selection_vector.to_vec(),
        )
        .expect("selection vector length should match staged RemoveFile row count");
        let mut removes = vec![
            all_rows_selected(nullable_staged_remove_file("default-path-0", None)),
            all_rows_selected(nullable_staged_remove_file("default-path-1", None)),
        ];
        removes[case_batch_index] = remove;
        let result = validate_remove_files(&removes);

        if let Some(expected_error) = expected_error {
            assert_result_error_with_message(result, expected_error);
        } else {
            result.unwrap();
        }
    }

    fn nullable_staged_remove_file(path: &str, dv_id: Option<&str>) -> RecordBatch {
        let arrow_schema: ArrowSchema = scan_row_schema()
            .as_ref()
            .try_into_arrow()
            .expect("scan-row schema should convert to Arrow");
        let columns = arrow_schema
            .fields()
            .iter()
            .map(|field| match field.name().as_str() {
                "path" => Arc::new(StringArray::from(vec![path])) as ArrayRef,
                "size" => Arc::new(Int64Array::from(vec![1])) as ArrayRef,
                DELETION_VECTOR_NAME => Arc::new(deletion_vector_array("i", &[dv_id])) as ArrayRef,
                _ => new_null_array(field.data_type(), 1 /* length */),
            })
            .collect();

        RecordBatch::try_new(Arc::new(arrow_schema), columns)
            .expect("valid staged remove-file batch")
    }

    fn nullable_staged_remove_files(paths: &[&str], dv_ids: &[Option<&str>]) -> RecordBatch {
        assert_eq!(paths.len(), dv_ids.len());
        let batches: Vec<_> = paths
            .iter()
            .zip(dv_ids)
            .map(|(path, dv_id)| nullable_staged_remove_file(path, *dv_id))
            .collect();
        concat_batches(&batches[0].schema(), &batches)
            .expect("failed to concatenate remove-file rows")
    }

    fn all_rows_selected(batch: RecordBatch) -> FilteredEngineData {
        FilteredEngineData::with_all_rows_selected(Box::new(ArrowEngineData::new(batch)))
    }

    fn validate_remove_files(removes: &[FilteredEngineData]) -> KernelResult<()> {
        let mut uniqueness_validator = FileActionUniquenessValidator::default();
        super::validate_remove_files(
            removes,
            RowTrackingEnablement::Disabled,
            Some(&mut uniqueness_validator),
        )
    }
}
