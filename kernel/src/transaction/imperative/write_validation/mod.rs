//! Pre-commit validation of data staged on a [`Transaction`].
//!
//! [`Transaction`]: crate::transaction::Transaction

mod addfile;
mod dv;
mod removefile;
mod utils;

use std::borrow::Borrow;
use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock};

pub(super) use addfile::{validate_add_files, validate_no_clustering_providers_set};
use derive_more::Constructor;
pub(super) use dv::validate_dv_matched_files;
pub(super) use removefile::validate_remove_files;
use utils::columns_and_types_from_schema;

use crate::engine_data::{
    FilteredEngineData, FilteredRowVisitor, GetData, RowIndexIterator, RowVisitor,
    TypedGetData as _,
};
use crate::expressions::{ColumnName, column_name};
use crate::scan::log_replay::PATH_NAME;
use crate::scan::scan_row_schema;
use crate::schema::{ColumnNamesAndTypes, DataType};
use crate::utils::require;
use crate::{EngineData, KernelError, KernelResult};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RowTrackingEnablement {
    Enabled,
    Disabled,
}

/// Validates staged file-action (addFile, removeFile) uniqueness across a transaction.
///
/// - AddFile paths must be unique, regardless of deletion vector ID.
/// - RemoveFile paths must be unique, regardless of deletion vector ID.
/// - An AddFile and RemoveFile cannot share the same `(path, dv_id)`, including when both IDs are
///   `None` (no deletion vector). Different DV IDs on the same path are allowed for DV updates.
///
/// Note that [`FileActionDeduplicator`](crate::log_replay::FileActionDeduplicator) uses different
/// rules: it deduplicates `(path, dv_id)` pairs during log replay.
// TODO(#3692): Optimize by using only one map.
#[derive(Default)]
pub(super) struct FileActionUniquenessValidator {
    add_paths: HashMap<String, Option<String>>,
    remove_paths: HashMap<String, Option<String>>,
}

impl FileActionUniquenessValidator {
    fn record_add(&mut self, path: &str, dv_id: Option<String>) -> KernelResult<()> {
        Self::record(
            path,
            dv_id,
            "AddFile",
            &mut self.add_paths,
            &self.remove_paths,
        )
    }

    fn record_remove(&mut self, path: &str, dv_id: Option<String>) -> KernelResult<()> {
        Self::record(
            path,
            dv_id,
            "RemoveFile",
            &mut self.remove_paths,
            &self.add_paths,
        )
    }

    fn record(
        path: &str,
        dv_id: Option<String>,
        action_name: &str,
        same_type_actions: &mut HashMap<String, Option<String>>,
        different_type_actions: &HashMap<String, Option<String>>,
    ) -> KernelResult<()> {
        let Entry::Vacant(entry) = same_type_actions.entry(path.to_owned()) else {
            return Err(KernelError::invalid_transaction_state(format!(
                "Transaction contains multiple {action_name} actions for path '{path}'"
            )));
        };
        require!(
            different_type_actions.get(path) != Some(&dv_id),
            KernelError::invalid_transaction_state(match dv_id.as_deref() {
                Some(dv_id) => format!(
                    "Transaction contains AddFile and RemoveFile actions for path '{path}' with the \
                     same deletion vector ID '{dv_id}'"
                ),
                None => format!(
                    "Transaction contains AddFile and RemoveFile actions for path '{path}' \
                     without a deletion vector"
                ),
            })
        );
        entry.insert(dv_id);
        Ok(())
    }
}

/// A single row-level validation.
pub(crate) trait Validation {
    fn validate_row<'a>(&mut self, row: usize, getters: &[&'a dyn GetData<'a>])
    -> KernelResult<()>;
}

/// Runs validations over batches that share one staged-data schema.
///
/// Each instance uses one column projection and applies its configured validations to every staged
/// row. Every [`Validation`] sees the full getter list and reads the columns it needs.
/// The `'a` lifetime lets validations borrow shared state, such as
/// [`FileActionUniquenessValidator`], so all the checks can be run in one pass.
#[derive(Constructor)]
struct StagedDataValidator<'a> {
    columns_and_types: &'static ColumnNamesAndTypes,
    validations: Vec<Box<dyn Validation + 'a>>,
}

impl<'a> StagedDataValidator<'a> {
    /// Run every validation against each batch. Returns the first validation error encountered.
    fn validate_batches(mut self, batches: &[impl AsRef<dyn EngineData>]) -> KernelResult<()> {
        for batch in batches {
            RowVisitor::visit_rows_of(&mut self, batch.as_ref())?;
        }
        Ok(())
    }

    /// Runs every validation against each selected staged-data row.
    fn validate_selected_rows(
        mut self,
        batches: &[impl Borrow<FilteredEngineData>],
    ) -> KernelResult<()> {
        for batch in batches {
            FilteredRowVisitor::visit_rows_of(&mut self, batch.borrow())?;
        }
        Ok(())
    }

    fn validate_rows<'data>(
        &mut self,
        rows: impl IntoIterator<Item = usize>,
        getters: &[&'data dyn GetData<'data>],
    ) -> KernelResult<()> {
        for row in rows {
            for validation in &mut self.validations {
                validation.validate_row(row, getters)?;
            }
        }
        Ok(())
    }
}

impl RowVisitor for StagedDataValidator<'_> {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        self.columns_and_types.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        self.validate_rows(0..row_count, getters)
    }
}

impl FilteredRowVisitor for StagedDataValidator<'_> {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        self.columns_and_types.as_ref()
    }

    fn visit_filtered<'a>(
        &mut self,
        getters: &[&'a dyn GetData<'a>],
        rows: RowIndexIterator<'_>,
    ) -> KernelResult<()> {
        self.validate_rows(rows, getters)
    }
}

/// Fails unless the `path` of each selected remove and DV-update row is in `read_files`. The
/// paths are compared as exact strings.
pub(super) fn validate_removed_paths_are_read(
    removes: &[Arc<FilteredEngineData>],
    dv_matched_files: &[Arc<FilteredEngineData>],
    read_files: &HashSet<&str>,
) -> KernelResult<()> {
    static PATH_COLUMNS: LazyLock<KernelResult<ColumnNamesAndTypes>> = LazyLock::new(|| {
        columns_and_types_from_schema(&scan_row_schema(), vec![column_name!(PATH_NAME)])
    });
    let columns = PATH_COLUMNS.as_ref().map_err(|error| {
        KernelError::internal_error(format!(
            "The path column must exist in the scan-row schema: {error}"
        ))
    })?;
    let validator = || {
        StagedDataValidator::new(
            columns,
            vec![Box::new(ReadPathValidation { read_files }) as Box<dyn Validation + '_>],
        )
    };
    validator().validate_selected_rows(removes)?;
    validator().validate_selected_rows(dv_matched_files)
}

/// Checks that the `path` of a row is one of the read files.
struct ReadPathValidation<'a> {
    read_files: &'a HashSet<&'a str>,
}

impl Validation for ReadPathValidation<'_> {
    fn validate_row<'a>(
        &mut self,
        row: usize,
        getters: &[&'a dyn GetData<'a>],
    ) -> KernelResult<()> {
        let path: &str = getters[0].get(row, PATH_NAME)?;
        require!(
            self.read_files.contains(path),
            KernelError::invalid_transaction_state(format!(
                "The transaction removes or updates '{path}', but its read files don't include it"
            ))
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::unit_test_utils::assert_result_error_with_message;

    #[rstest]
    #[case::duplicate_add_same_dv(
        &[FileActionUniquenessValidatorTestCase::new(
            TestFileActionType::Add,
            "same_path" /* path */,
            Some("dv"),
        ); 2],
        Some("multiple AddFile actions for path 'same_path'"),
    )]
    #[case::duplicate_add_without_dv(
        &[FileActionUniquenessValidatorTestCase::new(
            TestFileActionType::Add,
            "same_path" /* path */,
            None /* dv_id */,
        ); 2],
        Some("multiple AddFile actions for path 'same_path'"),
    )]
    #[case::duplicate_remove_same_dv(
        &[FileActionUniquenessValidatorTestCase::new(
            TestFileActionType::Remove,
            "same_path" /* path */,
            Some("dv"),
        ); 2],
        Some("multiple RemoveFile actions for path 'same_path'"),
    )]
    #[case::duplicate_remove_without_dv(
        &[FileActionUniquenessValidatorTestCase::new(
            TestFileActionType::Remove,
            "same_path" /* path */,
            None /* dv_id */,
        ); 2],
        Some("multiple RemoveFile actions for path 'same_path'"),
    )]
    #[case::duplicate_add_different_dv(
        &[
            FileActionUniquenessValidatorTestCase::new(
                TestFileActionType::Add,
                "same_path" /* path */,
                Some("dv-1"),
            ),
            FileActionUniquenessValidatorTestCase::new(
                TestFileActionType::Add,
                "same_path" /* path */,
                Some("dv-2"),
            ),
        ],
        Some("multiple AddFile actions for path 'same_path'"),
    )]
    #[case::duplicate_remove_different_dv(
        &[
            FileActionUniquenessValidatorTestCase::new(
                TestFileActionType::Remove,
                "same_path" /* path */,
                Some("dv-1"),
            ),
            FileActionUniquenessValidatorTestCase::new(
                TestFileActionType::Remove,
                "same_path" /* path */,
                Some("dv-2"),
            ),
        ],
        Some("multiple RemoveFile actions for path 'same_path'"),
    )]
    #[case::add_remove_same_dv(
        &[
            FileActionUniquenessValidatorTestCase::new(
                TestFileActionType::Add,
                "same_path" /* path */,
                Some("dv"),
            ),
            FileActionUniquenessValidatorTestCase::new(
                TestFileActionType::Remove,
                "same_path" /* path */,
                Some("dv"),
            ),
        ],
        Some("actions for path 'same_path' with the same deletion vector ID 'dv'"),
    )]
    #[case::add_remove_without_dv(
        &[
            FileActionUniquenessValidatorTestCase::new(
                TestFileActionType::Add,
                "same_path" /* path */,
                None /* dv_id */,
            ),
            FileActionUniquenessValidatorTestCase::new(
                TestFileActionType::Remove,
                "same_path" /* path */,
                None /* dv_id */,
            ),
        ],
        Some("AddFile and RemoveFile actions for path 'same_path' without a deletion vector"),
    )]
    #[case::remove_add_same_dv(
        &[
            FileActionUniquenessValidatorTestCase::new(
                TestFileActionType::Remove,
                "same_path" /* path */,
                None /* dv_id */,
            ),
            FileActionUniquenessValidatorTestCase::new(
                TestFileActionType::Add,
                "same_path" /* path */,
                None /* dv_id */,
            ),
        ],
        Some("AddFile and RemoveFile actions for path 'same_path' without a deletion vector"),
    )]
    #[case::remove_add_same_non_null_dv(
        &[
            FileActionUniquenessValidatorTestCase::new(
                TestFileActionType::Remove,
                "same_path" /* path */,
                Some("dv"),
            ),
            FileActionUniquenessValidatorTestCase::new(
                TestFileActionType::Add,
                "same_path" /* path */,
                Some("dv"),
            ),
        ],
        Some("actions for path 'same_path' with the same deletion vector ID 'dv'"),
    )]
    #[case::remove_add_different_dv(
        &[
            FileActionUniquenessValidatorTestCase::new(
                TestFileActionType::Remove,
                "same_path" /* path */,
                Some("dv-1"),
            ),
            FileActionUniquenessValidatorTestCase::new(
                TestFileActionType::Add,
                "same_path" /* path */,
                Some("dv-2"),
            ),
        ],
        None,
    )]
    #[case::add_remove_different_dv(
        &[
            FileActionUniquenessValidatorTestCase::new(
                TestFileActionType::Add,
                "same_path" /* path */,
                Some("dv-1"),
            ),
            FileActionUniquenessValidatorTestCase::new(
                TestFileActionType::Remove,
                "same_path" /* path */,
                Some("dv-2"),
            ),
        ],
        None,
    )]
    #[case::same_dv_different_paths(
        &[
            FileActionUniquenessValidatorTestCase::new(
                TestFileActionType::Add,
                "path_0" /* path */,
                Some("dv"),
            ),
            FileActionUniquenessValidatorTestCase::new(
                TestFileActionType::Add,
                "path_1" /* path */,
                Some("dv"),
            ),
        ],
        None,
    )]
    fn file_action_combinations_accepted_or_rejected(
        #[case] file_actions: &[FileActionUniquenessValidatorTestCase],
        #[case] expected_error: Option<&str>,
    ) {
        let mut uniqueness_validator = FileActionUniquenessValidator::default();
        let result = file_actions
            .iter()
            .try_for_each(|file_action| file_action.record(&mut uniqueness_validator));

        if let Some(expected_error) = expected_error {
            assert!(matches!(
                result,
                Err(KernelError::InvalidTransactionState(_))
            ));
            assert_result_error_with_message(result, expected_error);
        } else {
            result.expect("valid file-action combination should be accepted");
        }
    }

    #[derive(Clone, Copy)]
    enum TestFileActionType {
        Add,
        Remove,
    }

    impl TestFileActionType {
        fn record(
            self,
            uniqueness_validator: &mut FileActionUniquenessValidator,
            path: &str,
            dv_id: Option<String>,
        ) -> KernelResult<()> {
            match self {
                Self::Add => uniqueness_validator.record_add(path, dv_id),
                Self::Remove => uniqueness_validator.record_remove(path, dv_id),
            }
        }
    }

    #[derive(Clone, Copy)]
    struct FileActionUniquenessValidatorTestCase {
        action_type: TestFileActionType,
        path: &'static str,
        dv_id: Option<&'static str>,
    }

    impl FileActionUniquenessValidatorTestCase {
        const fn new(
            action_type: TestFileActionType,
            path: &'static str,
            dv_id: Option<&'static str>,
        ) -> Self {
            Self {
                action_type,
                path,
                dv_id,
            }
        }

        fn record(
            self,
            uniqueness_validator: &mut FileActionUniquenessValidator,
        ) -> KernelResult<()> {
            self.action_type.record(
                uniqueness_validator,
                self.path,
                self.dv_id.map(str::to_owned),
            )
        }
    }
}
