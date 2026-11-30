mod commit;
mod conflict;
pub(crate) mod lookup;
mod precommit;
pub(super) mod rebase_state;
#[cfg(test)]
mod scenario_tests;
#[cfg(test)]
pub(in crate::transaction) mod test_utils;

use std::collections::HashMap;
use std::sync::LazyLock;

pub(crate) use conflict::DeclarativeConflict;
use precommit::{
    AddFileFieldsCheck, AppendOnlyCheck, CheckList, ClusteringStatsCheck, DvUpdateFileCheck,
    NumRecordsCheck, StagedFileFieldsCheck, StagedFileOnceCheck, StagedInputs, UnclusteredAddCheck,
};

use super::file_actions::validate_add_file_partition_keys;
use super::{
    CommitResult, CreateTable, Declarative, Transaction, UpdateTable, mandatory_add_file_schema,
};
use crate::actions::deletion_vector::{DeletionVectorDescriptor, DeletionVectorStorageType};
use crate::actions::{DomainMetadata, SetTransaction};
use crate::engine_data::{GetData, RowVisitor};
use crate::expressions::{ColumnName, Expression, MapToStructOptions, Predicate, col, null_lit};
use crate::plans::{Operation, Plan, PlanBuilder, RelationRef, ScopedPlanExecutor};
#[cfg(doc)]
use crate::scan::scan_row_schema;
use crate::schema::{ColumnNamesAndTypes, DataType, SchemaRef, StructType, lazy_schema_ref};
use crate::table_features::TableFeature;
use crate::{Engine, EngineData, KernelError, KernelResult, PredicateRef, Result};

/// Rows that name a file by its `file_id`. This is the schema of [`Transaction::remove_files_ref`]
/// and of [`Reads::files`].
///
/// A `file_id` is the `path` value of the file's scan row (see [`scan_row_schema`]). Treat it as
/// an opaque string, and copy it unchanged from Kernel's scan rows. Kernel matches it by string
/// equality.
pub static FILE_ID_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null "file_id": STRING,
};

/// What a transaction read, as staged by [`Transaction::reads`].
///
/// `Reads::default()` means that the transaction read nothing. A scan with no predicate reads
/// every file. Such a scan sets `whole_table`, or passes the files that it returned in `files`.
///
/// A blind append ([`with_blind_append`]) must read nothing. If a blind append's reads set a
/// predicate, files or `whole_table`, its commit returns
/// [`KernelError::InvalidTransactionState`] and writes nothing.
///
/// When a declarative commit conflicts, the conflict view reads these values.
/// Before a commit, the pre-commit check validates the schema of [`Reads::files`].
///
/// [`with_blind_append`]: crate::transaction::TransactionBuilder::with_blind_append
#[derive(Debug, Clone, Default)]
pub struct Reads {
    /// The read predicate, over logical columns. It must be the OR of the predicates of every
    /// scan that the transaction ran. Kernel doesn't check it. `None` means that one of its scans
    /// had no predicate, or that it ran no scan. It does not mean that the transaction read the
    /// whole table. Set `whole_table` or `files` for that.
    pub predicate: Option<PredicateRef>,
    /// The files that the transaction's scans returned, as rows of [`FILE_ID_SCHEMA`]. `None`
    /// means that the transaction staged no file list. A whole-table read also has `None`. A
    /// predicate needs the files of its scan, so a commit with a predicate and no files returns
    /// [`KernelError::InvalidTransactionState`]. A scan that returned no file gives an empty
    /// relation. Kernel reads only `file_id` and ignores other columns.
    pub files: Option<RelationRef>,
    /// Whether the transaction read the whole table.
    pub whole_table: bool,
    /// The options that parse the raw partition values of the winning files, such as the time zone
    /// of an offset-less `TIMESTAMP` value. The default reads those values in UTC. To use the time
    /// zone of T's scan, read it with `PartitionValuesOptions::timestamp_timezone()` from
    /// `crate::scan`. If it returns `Some(zone)`, pass `zone` to
    /// [`MapToStructOptions::with_timestamp_timezone`]. Kernel does not check that the options
    /// match T's scan.
    pub partition_value_options: MapToStructOptions,
}

/// What a retry of a `Retryable` declarative commit must stage again. The earlier attempt may have
/// landed with the earlier staging, so a retry with other staging must fail.
///
/// Each field compares with `==`. Relation IDs stay in lists, one list per kind, in staging order.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Fingerprint {
    add_files: Vec<String>,
    remove_files: Vec<String>,
    dv_updates: Vec<(String, String)>,
    reads: ReadsFingerprint,
    operation_metrics: Option<HashMap<String, Option<String>>>,
    user_domain_metadata: Vec<DomainMetadata>,
    system_domain_metadata: Vec<DomainMetadata>,
    user_domain_removals: Vec<String>,
    set_transactions: Vec<SetTransaction>,
    provided_row_tracking_high_water_mark: Option<i64>,
}

impl<S> Transaction<S, Declarative> {
    /// Returns the fingerprint of what this transaction stages and sets.
    pub(super) fn fingerprint(&self) -> Fingerprint {
        let staged = &self.staged_data_changes;
        let state = &self.state;
        Fingerprint {
            add_files: staged.add_files.iter().map(relation_id).collect(),
            remove_files: staged.remove_files.iter().map(relation_id).collect(),
            dv_updates: staged
                .dv_updates
                .iter()
                .map(|(new_dvs, files)| (relation_id(new_dvs), relation_id(files)))
                .collect(),
            // No `reads` call and `Reads::default()` both mean that the transaction read nothing.
            reads: staged
                .reads
                .as_ref()
                .map(|reads| ReadsFingerprint {
                    predicate: reads.predicate.clone(),
                    files: reads.files.as_ref().map(relation_id),
                    whole_table: reads.whole_table,
                    partition_value_options: reads.partition_value_options.clone(),
                })
                .unwrap_or_default(),
            operation_metrics: state.operation_metrics.clone(),
            user_domain_metadata: state.user_domain_metadata_additions.clone(),
            system_domain_metadata: state.system_domain_metadata_additions.clone(),
            user_domain_removals: state.user_domain_removals.clone(),
            set_transactions: state.set_transactions.clone(),
            provided_row_tracking_high_water_mark: state.provided_row_tracking_high_water_mark,
        }
    }
}

impl Transaction<CreateTable, Declarative> {
    /// Consume the transaction and commit it to the table.
    ///
    /// Declarative create-table commits are not implemented and always return
    /// [`KernelError::Unsupported`].
    pub fn commit_declarative(
        self,
        _engine: &dyn Engine,
        _executor: &dyn ScopedPlanExecutor,
    ) -> Result<CommitResult<CreateTable, Declarative>> {
        Err(KernelError::unsupported("Declarative create-table commits are not implemented").into())
    }
}

impl<S> Transaction<S, Declarative> {
    /// Add files to include in this transaction. This API generally enables the engine to
    /// add/append/insert data (files) to the table. Note that this API can be called multiple times
    /// to add multiple relations.
    ///
    /// The expected schema for `add_metadata` is given by [`Transaction::add_files_schema`].
    /// The relation can also have the optional `tags` and `clusteringProvider` columns. Before a
    /// commit, the pre-commit check rejects a relation with any other column.
    /// The relation must remain available in the executor passed to
    /// [`commit_declarative`](Self::commit_declarative) until commit completes. Staging does not
    /// execute the relation or validate its rows.
    pub fn add_files_ref(&mut self, add_metadata: RelationRef) {
        self.staged_data_changes.add_files.push(add_metadata);
    }

    /// Performs validation against this transaction's staged file actions by executing a
    /// declarative plan (containing the needed set of validations). See `precommit` module for
    /// plan-based check logic.
    fn validate_file_actions(&self, executor: &dyn ScopedPlanExecutor) -> KernelResult<()> {
        let staged = &self.staged_data_changes;
        if let Some(files) = staged.reads.as_ref().and_then(|reads| reads.files.as_ref()) {
            precommit::ensure_input_columns(files, &FILE_ID_SCHEMA)?;
        }
        let checks = self.file_action_checks()?;
        let inputs = StagedInputs {
            adds: &staged.add_files,
            removes: &staged.remove_files,
            dv_updates: &staged.dv_updates,
        };
        let plan = precommit::build_plan(&inputs, &checks, self.stats_schema()?.as_ref())?;
        let result = executor
            .execute_op(Operation::QueryPlan(plan))?
            .into_data()?;
        precommit::validate_result(result, &checks)?;
        self.validate_partition_keys(executor)?;
        self.validate_dv_descriptors(executor)
    }

    /// Checks each new deletion vector descriptor with `DeletionVectorDescriptor::try_new`.
    ///
    /// The plan IR cannot read string contents, so the driver checks every descriptor field. The
    /// driver visits one batch at a time and keeps no batch.
    fn validate_dv_descriptors(&self, executor: &dyn ScopedPlanExecutor) -> KernelResult<()> {
        for (new_dvs, _) in &self.staged_data_changes.dv_updates {
            let row = Expression::struct_from([
                col!("path"),
                Expression::from(Predicate::is_not_null(col!("deletionVector"))),
                col!("deletionVector.storageType"),
                col!("deletionVector.pathOrInlineDv"),
                Expression::cast(col!("deletionVector.offset"), DataType::LONG),
                Expression::cast(col!("deletionVector.sizeInBytes"), DataType::LONG),
                col!("deletionVector.cardinality"),
            ]);
            let plan = PlanBuilder::relation_source(new_dvs.clone())
                .project(row, DV_DESCRIPTOR_SCHEMA.clone())?
                .build()?;
            visit_plan_batches(executor, plan, |batch| {
                RowVisitor::visit_rows_of(&mut DvDescriptorVisitor, batch)
            })?;
        }
        Ok(())
    }

    /// Checks the partition keys of the staged adds with the imperative partition-key rule. An add
    /// relation without a `partitionValues` column fails with [`KernelError::MissingColumn`].
    ///
    /// The plan IR cannot read the keys of a map, so the driver runs this check. Each batch is
    /// checked and then dropped, so the driver never holds all staged adds.
    fn validate_partition_keys(&self, executor: &dyn ScopedPlanExecutor) -> KernelResult<()> {
        let schema = mandatory_add_file_schema().clone();
        let config = &self.state.effective_table_config;
        for add in &self.staged_data_changes.add_files {
            // The projected `partitionValues` is not nullable, so a missing column must fail here.
            // The pre-commit input check requires the other columns of `schema`.
            if !add.schema().contains("partitionValues") {
                return Err(KernelError::missing_column(
                    "add_files_ref stages a relation without a 'partitionValues' column",
                ));
            }
            let row = copy_when_present(&schema, add.schema());
            let plan = PlanBuilder::relation_source(add.clone())
                .project(row, schema.clone())?
                .build()?;
            visit_plan_batches(executor, plan, |batch| {
                validate_add_file_partition_keys(batch, config.physical_partition_columns())
            })?;
        }
        Ok(())
    }

    /// Selects which pre-commit check should be run (based on the effective table configuration
    /// and transaction intent.)
    fn file_action_checks(&self) -> KernelResult<CheckList> {
        let mut checks: CheckList = vec![
            Box::new(AddFileFieldsCheck),
            Box::new(StagedFileFieldsCheck),
            Box::new(StagedFileOnceCheck),
            Box::new(DvUpdateFileCheck),
        ];

        if !self
            .state
            .effective_table_config
            .is_feature_supported(&TableFeature::ClusteredTable)
        {
            checks.push(Box::new(UnclusteredAddCheck));
        }

        if self.state.data_change
            && self
                .state
                .effective_table_config
                .is_feature_enabled(&TableFeature::AppendOnly)
        {
            checks.push(Box::new(AppendOnlyCheck));
        }

        // Row tracking derives each file's row ID range from `numRecords`, so a null value must
        // fail before any write.
        if self
            .state
            .effective_table_config
            .requires_stats_num_records()
            || self
                .state
                .effective_table_config
                .should_assign_fresh_row_tracking_metadata()
        {
            checks.push(Box::new(NumRecordsCheck));
        }

        let physical_schema = self.state.effective_table_config.physical_schema();
        let columns = self
            .state
            .physical_clustering_columns
            .iter()
            .flatten()
            .map(|column| {
                Ok((
                    column.clone(),
                    physical_schema.field_at(column)?.data_type().clone(),
                ))
            })
            .collect::<KernelResult<Vec<_>>>()?;
        if !columns.is_empty() {
            checks.push(Box::new(ClusteringStatsCheck::new(columns)?));
        }
        Ok(checks)
    }
}

impl Transaction<UpdateTable, Declarative> {
    /// Remove files from the table in this transaction. This API generally enables the engine to
    /// delete data (at file-level granularity) from the table. Note that this API can be called
    /// multiple times to remove multiple relations.
    ///
    /// The expected schema for `files` is [`FILE_ID_SCHEMA`]: one row per file to remove. The
    /// commit removes the current version of each file on the transaction's read snapshot. A file
    /// with no current version fails the commit with
    /// [`CommitFailure::FileGone`](crate::transaction::CommitFailure::FileGone). The relation must
    /// remain available in the executor passed to
    /// [`commit_declarative`](Self::commit_declarative) until commit completes. Staging does not
    /// execute the relation or validate its rows. Kernel reads only `file_id` and ignores other
    /// columns.
    ///
    /// A transaction that is built again on a newer snapshot removes the newer version of each
    /// file, with no check.
    ///
    /// If another writer commits after the read, the commit returns [`CommitResult::Conflicted`]
    /// with the winners. Kernel doesn't check the removed files against them.
    pub fn remove_files_ref(&mut self, files: RelationRef) {
        self.staged_data_changes.remove_files.push(files);
    }

    /// Records what this transaction read. A later call replaces the reads of an earlier call. If
    /// a blind append's reads set a predicate, files or `whole_table`, its commit returns
    /// [`KernelError::InvalidTransactionState`], as [`Reads`] says.
    ///
    /// [`Reads::files`] must remain available in the executor passed to
    /// [`commit_declarative`](Self::commit_declarative) until commit completes. Staging does not
    /// execute the relation or validate its rows.
    pub fn reads(&mut self, reads: Reads) {
        self.staged_data_changes.reads = Some(reads);
    }

    /// Update deletion vectors for files in the table.
    ///
    /// This method can be called multiple times to update deletion vectors for different sets of
    /// files. It stages relations to match by file path and generate remove/add actions at commit.
    /// Staging does not execute the relations or validate their rows.
    ///
    /// If the table does not allow deletion vector writes, the commit returns
    /// [`KernelError::Unsupported`] before it writes anything. A table allows them when it
    /// supports the `deletionVectors` feature and sets `delta.enableDeletionVectors` to `true`.
    ///
    /// # Arguments
    ///
    /// * `new_dv_descriptors` - A relation with a string `path` column and a `deletionVector`
    ///   column containing the new [`DeletionVectorDescriptor`] for each file. Kernel reads only
    ///   `path` and `deletionVector` and ignores other columns.
    /// * `existing_data_files` - Scan file metadata using [`scan_row_schema`], covering every path
    ///   in `new_dv_descriptors`. The commit reads `stats.numRecords` from the current version of
    ///   each file, so the `stats` of these rows need no accurate `numRecords`. Kernel reads only
    ///   `path`, `size` and `deletionVector` and ignores other columns. The relation holds the
    ///   selected scan rows only. A row that the scan's selection vector drops
    ///   fails with the "existing data file rows" error.
    ///
    /// Both relations must remain available in the executor passed to
    /// [`commit_declarative`](Self::commit_declarative) until commit completes.
    ///
    /// At commit, a staged file whose current deletion vector identity (`storageType`,
    /// `pathOrInlineDv` and `offset`) or size differs from its row of `existing_data_files` returns
    /// [`CommitResult::Failed`] with
    /// [`CommitFailure::CannotRebase`](crate::transaction::CommitFailure::CannotRebase), and
    /// nothing is written.
    pub fn update_deletion_vectors_ref(
        &mut self,
        new_dv_descriptors: RelationRef,
        existing_data_files: RelationRef,
    ) {
        self.staged_data_changes
            .dv_updates
            .push((new_dv_descriptors, existing_data_files));
    }
}

/// The fields of a new deletion vector descriptor that the driver reads. The offset and size are
/// widened to `LONG` so that the visitor reads them as `i64`.
static DV_DESCRIPTOR_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    nullable "path": STRING,
    nullable "has_dv": BOOLEAN,
    nullable "storageType": STRING,
    nullable "pathOrInlineDv": STRING,
    nullable "offset": LONG,
    nullable "sizeInBytes": LONG,
    nullable "cardinality": LONG,
};

static DV_DESCRIPTOR_COLUMNS: LazyLock<ColumnNamesAndTypes> =
    LazyLock::new(|| DV_DESCRIPTOR_SCHEMA.leaves(None));

/// Checks each row's descriptor fields and runs `DeletionVectorDescriptor::try_new` on them. A row
/// without a descriptor is skipped, because `StagedFileFieldsCheck` rejects it.
struct DvDescriptorVisitor;

impl RowVisitor for DvDescriptorVisitor {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        DV_DESCRIPTOR_COLUMNS.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        for row in 0..row_count {
            if getters[1].get_bool(row, "has_dv")? != Some(true) {
                continue;
            }
            let path = getters[0].get_str(row, "path")?.unwrap_or_default();
            let missing = |field: &str| {
                KernelError::invalid_transaction_state(format!(
                    "update_deletion_vectors_ref stages a deletion vector for '{path}' with a \
                     null '{field}'"
                ))
            };
            let storage_type = getters[2]
                .get_str(row, "storageType")?
                .ok_or_else(|| missing("storageType"))?;
            let payload = getters[3]
                .get_str(row, "pathOrInlineDv")?
                .ok_or_else(|| missing("pathOrInlineDv"))?;
            let size = getters[5]
                .get_long(row, "sizeInBytes")?
                .ok_or_else(|| missing("sizeInBytes"))?;
            let cardinality = getters[6]
                .get_long(row, "cardinality")?
                .ok_or_else(|| missing("cardinality"))?;
            let offset = getters[4]
                .get_long(row, "offset")?
                .map(i32::try_from)
                .transpose()
                .map_err(|_| {
                    KernelError::deletion_vector(format!(
                        "deletion vector for '{path}' has an offset that does not fit in an int"
                    ))
                })?;
            let size = i32::try_from(size).map_err(|_| {
                KernelError::deletion_vector(format!(
                    "deletion vector for '{path}' has a sizeInBytes that does not fit in an int"
                ))
            })?;
            // A `DeletionVector` error's text already names its kind, so only its message is kept.
            let invalid = |error: KernelError| {
                let reason = match error.without_backtrace() {
                    KernelError::DeletionVector(reason) => reason.clone(),
                    other => other.to_string(),
                };
                KernelError::deletion_vector(format!(
                    "update_deletion_vectors_ref stages an invalid deletion vector for '{path}': \
                     {reason}"
                ))
            };
            let storage_type: DeletionVectorStorageType = storage_type.parse().map_err(invalid)?;
            DeletionVectorDescriptor::try_new(storage_type, payload, offset, size, cardinality)
                .map_err(invalid)?;
        }
        Ok(())
    }
}

/// The column that names a staged file.
pub(crate) const FILE_ID_NAME: &str = "file_id";

/// The `change` that names the adds of [`Transaction::add_files_ref`] in the pre-commit checks.
const ADD_CHANGE: &str = "add";
/// The `change` of a staged row from [`Transaction::remove_files_ref`].
const REMOVE_CHANGE: &str = "remove";
/// The `change` of a staged row from [`Transaction::update_deletion_vectors_ref`].
pub(crate) const DV_UPDATE_CHANGE: &str = "dv_update";

/// Returns the name of the staging call that stages rows of `change`, for error messages.
fn staging_call(change: Option<&str>) -> KernelResult<&'static str> {
    match change {
        Some(ADD_CHANGE) => Ok("add_files_ref"),
        Some(REMOVE_CHANGE) => Ok("remove_files_ref"),
        Some(DV_UPDATE_CHANGE) => Ok("update_deletion_vectors_ref"),
        other => Err(KernelError::internal_error(format!(
            "Unknown staged file change {other:?}"
        ))),
    }
}

/// Executes `plan` and passes each of its batches to `visit`, one batch at a time.
fn visit_plan_batches(
    executor: &dyn ScopedPlanExecutor,
    plan: Plan,
    mut visit: impl FnMut(&dyn EngineData) -> KernelResult<()>,
) -> KernelResult<()> {
    for batch in executor
        .execute_op(Operation::QueryPlan(plan))?
        .into_data()?
    {
        visit(batch?.as_ref())?;
    }
    Ok(())
}

/// Builds a struct over `schema` that has each field named in `values` and null for the others.
fn null_except(schema: &StructType, values: &[(&str, Expression)]) -> Expression {
    Expression::struct_from(schema.fields().map(|field| {
        values
            .iter()
            .find(|(name, _)| *name == field.name())
            .map(|(_, value)| value.clone())
            .unwrap_or_else(|| null_lit(field.data_type().clone()))
    }))
}

/// Builds a struct over `schema` that copies each field that `source` has and sets the others to
/// null.
fn copy_when_present(schema: &StructType, source: &StructType) -> Expression {
    let copied: Vec<(&str, Expression)> = schema
        .fields()
        .filter(|field| source.contains(field.name()))
        .map(|field| {
            (
                field.name().as_str(),
                Expression::column([field.name().as_str()]),
            )
        })
        .collect();
    null_except(schema, &copied)
}

/// The reads of a [`Fingerprint`]. The read files are compared by relation ID.
#[derive(Debug, Clone, Default, PartialEq)]
struct ReadsFingerprint {
    predicate: Option<PredicateRef>,
    files: Option<String>,
    whole_table: bool,
    partition_value_options: MapToStructOptions,
}

/// The relation ID of `relation`, as a [`Fingerprint`] stores it.
fn relation_id(relation: &RelationRef) -> String {
    relation.id().to_string()
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::Result;
    use crate::actions::deletion_vector::DeletionVectorDescriptor;
    use crate::committer::FileSystemCommitter;
    use crate::engine::sync::SyncEngine;
    use crate::engine::sync::plan::SyncPlanExecutor;
    use crate::expressions::{MapData, Scalar, StructData};
    use crate::plans::PlanBuilder;
    use crate::scan::scan_row_schema;
    use crate::schema::{DataType, MapType, ToSchema, schema_ref};
    use crate::transaction::UpdateTableOperation;
    use crate::transaction::create_table::create_table;
    use crate::transaction::data_layout::DataLayout;
    use crate::transaction::exec_mode::StagedDataChanges;
    use crate::unit_test_utils::{assert_result_error_with_message, load_test_table};

    // This test only validates which checks are selected. The check logic is validated in
    // precommit/tests.rs.
    #[rstest]
    #[case::plain(&[], false)]
    #[case::v2_supported(&[
        ("delta.feature.icebergCompatV2", "supported"),
        ("delta.columnMapping.mode", "name"),
    ], false)]
    #[case::v2_enabled(&[("delta.enableIcebergCompatV2", "true")], true)]
    #[case::v3_supported(&[
        ("delta.feature.icebergCompatV3", "supported"),
        ("delta.columnMapping.mode", "name"),
        ("delta.enableRowTracking", "true"),
    ], true)]
    #[case::v3_enabled(&[("delta.enableIcebergCompatV3", "true")], true)]
    fn selects_checks_based_on_table_props(
        #[case] properties: &[(&str, &str)],
        #[case] requires_num_records: bool,
        #[values(false, true)] append_only: bool,
        #[values(false, true)] data_change: bool,
    ) -> Result<()> {
        let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
        let txn = create_table(
            tempdir.path().to_string_lossy(),
            schema_ref! { nullable "id": LONG },
            "test-engine",
            data_change,
        )
        .with_table_properties(properties.iter().copied())
        .with_table_properties([("delta.appendOnly", append_only.to_string())])
        .with_execution_mode::<Declarative>()
        .build(&SyncEngine::new(), Box::new(FileSystemCommitter::new()))?;
        let checks = txn.file_action_checks()?;
        let mut expected = vec![
            "add_fields",
            "staged_file_fields",
            "staged_file_once",
            "dv_update_file",
            "clustering_provider",
        ];
        if append_only && data_change {
            expected.push("append_only_no_removes");
        }
        if requires_num_records {
            expected.push("add_num_records_present");
        }
        assert_eq!(
            checks.iter().map(|check| check.name()).collect::<Vec<_>>(),
            expected
        );
        Ok(())
    }

    // This test only validates which checks are selected. The check logic is validated in
    // precommit/tests.rs.
    #[rstest]
    #[case::no_clustering(&[])]
    #[case::one_column(&["id"])]
    #[case::multiple_columns(&["id", "tag"])]
    fn selects_checks_for_clustering_columns(
        #[case] columns: &[&str],
        #[values("none", "name")] column_mapping: &str,
    ) -> Result<()> {
        let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
        let layout = if columns.is_empty() {
            DataLayout::None
        } else {
            DataLayout::clustered(columns)
        };
        let mut txn = create_table(
            tempdir.path().to_string_lossy(),
            schema_ref! { nullable "id": LONG, nullable "tag": STRING },
            "test-engine",
            true,
        )
        .with_table_properties([("delta.columnMapping.mode", column_mapping)])
        .with_data_layout(layout)
        .with_execution_mode::<Declarative>()
        .build(&SyncEngine::new(), Box::new(FileSystemCommitter::new()))?;
        let mut expected = vec![
            "add_fields",
            "staged_file_fields",
            "staged_file_once",
            "dv_update_file",
        ];
        if columns.is_empty() {
            expected.push("clustering_provider");
        } else {
            expected.push("add_clustering_stats");
        }
        let checks = txn.file_action_checks()?;
        assert_eq!(
            checks.iter().map(|check| check.name()).collect::<Vec<_>>(),
            expected
        );
        let source_schema = schema_ref! {
            ..(txn.add_files_schema().fields().filter(|field| field.name() != "stats")),
            nullable "stats": (txn.stats_schema()?),
        };
        txn.add_files_ref(RelationRef::new("adds", source_schema));
        let inputs = StagedInputs {
            adds: &txn.staged_data_changes.add_files,
            removes: &[],
            dv_updates: &[],
        };
        precommit::build_plan(&inputs, &checks, txn.stats_schema()?.as_ref())?;
        Ok(())
    }

    #[rstest]
    fn declarative_transaction_can_stage_relations(
        #[values(false, true)] add_files: bool,
        #[values(false, true)] remove_files: bool,
        #[values(false, true)] update_dvs: bool,
        #[values(false, true)] reads: bool,
    ) -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let mut txn = snapshot
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .with_execution_mode::<Declarative>()
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;
        if add_files {
            txn.add_files_ref(RelationRef::new("adds", txn.add_files_schema().clone()));
        }
        if remove_files {
            txn.remove_files_ref(RelationRef::new("removes", FILE_ID_SCHEMA.clone()));
        }
        if reads {
            txn.reads(Reads {
                whole_table: true,
                ..Default::default()
            });
        }
        if update_dvs {
            txn.update_deletion_vectors_ref(
                RelationRef::new(
                    "dvs",
                    schema_ref! {
                        not_null "path": STRING,
                        not_null "deletionVector": (DeletionVectorDescriptor::to_schema()),
                    },
                ),
                RelationRef::new("files", scan_row_schema()),
            );
        }

        let staged = &txn.staged_data_changes;
        assert_eq!(staged.has_adds(), add_files);
        assert_eq!(staged.has_removes(), remove_files);
        assert_eq!(staged.has_dv_inputs(), update_dvs);
        assert_eq!(staged.has_dv_updates(), update_dvs);
        assert_eq!(
            staged.reads.as_ref().map(|reads| reads.whole_table),
            reads.then_some(true)
        );
        Ok(())
    }

    #[rstest]
    #[case::clustering_provider_on_unclustered_table(
        "table-without-dv-small",
        Some("liquid"),
        "sets clusteringProvider, which requires the 'clustering' writer feature"
    )]
    fn staged_adds_are_checked_in_the_plan(
        #[case] table: &str,
        #[case] clustering_provider: Option<&str>,
        #[case] message: &str,
    ) -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table(table)?;
        let mut txn = snapshot
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .with_execution_mode::<Declarative>()
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;
        let stats_schema = txn.stats_schema()?;
        let schema = schema_ref! {
            not_null "path": STRING,
            not_null "size": LONG,
            not_null "modificationTime": LONG,
            nullable "stats": (stats_schema.clone()),
            nullable "clusteringProvider": STRING,
        };
        let clustering_provider =
            clustering_provider.map_or(Scalar::Null(DataType::STRING), |provider| provider.into());
        let row = vec![
            "a.parquet".into(),
            10i64.into(),
            1i64.into(),
            Scalar::Null(DataType::from(stats_schema.as_ref().clone())),
            clustering_provider,
        ];
        let executor = SyncPlanExecutor::default().get_scoped();
        let plan = PlanBuilder::values(schema, vec![row])?.build()?;
        txn.add_files_ref(executor.execute_and_retain("adds", plan)?);

        assert_result_error_with_message(txn.validate_file_actions(&executor), message);
        Ok(())
    }

    #[test]
    fn staged_add_without_partition_values_fails_with_missing_column() -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let mut txn = snapshot
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .with_execution_mode::<Declarative>()
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;
        let stats_schema = txn.stats_schema()?;
        let schema = schema_ref! {
            not_null "path": STRING,
            not_null "size": LONG,
            not_null "modificationTime": LONG,
            nullable "stats": (stats_schema.clone()),
        };
        let row = vec![
            "a.parquet".into(),
            10i64.into(),
            1i64.into(),
            Scalar::Null(DataType::from(stats_schema.as_ref().clone())),
        ];
        let executor = SyncPlanExecutor::default().get_scoped();
        let plan = PlanBuilder::values(schema, vec![row])?.build()?;
        txn.add_files_ref(executor.execute_and_retain("adds", plan)?);

        let result = txn.validate_file_actions(&executor);
        assert!(
            matches!(
                result.as_ref().map_err(KernelError::without_backtrace),
                Err(KernelError::MissingColumn(_))
            ),
            "{result:?}"
        );
        assert_result_error_with_message(result, "without a 'partitionValues' column");
        Ok(())
    }

    #[rstest]
    #[case::partition_keys_match("basic_partitioned", false, false, None)]
    #[case::missing_partition_key(
        "basic_partitioned",
        true,
        false,
        Some("has partitionValues keys")
    )]
    #[case::extra_partition_key("basic_partitioned", false, true, Some("has partitionValues keys"))]
    #[case::extra_key_on_unpartitioned_table(
        "table-without-dv-small",
        false,
        true,
        Some("has partitionValues keys")
    )]
    fn staged_add_partition_keys_follow_the_imperative_rules(
        #[case] table: &str,
        #[case] drop_key: bool,
        #[case] extra_key: bool,
        #[case] message: Option<&str>,
    ) -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table(table)?;
        let mut txn = snapshot
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .with_execution_mode::<Declarative>()
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;
        let keys: Vec<String> = txn
            .state
            .effective_table_config
            .physical_partition_columns()
            .collect();
        let mut bad_keys = keys.clone();
        if drop_key {
            bad_keys.pop();
        }
        if extra_key {
            bad_keys.push("extra".to_owned());
        }
        let stats_schema = txn.stats_schema()?;
        let schema = schema_ref! {
            not_null "path": STRING,
            not_null "partitionValues": { STRING => nullable STRING },
            not_null "size": LONG,
            not_null "modificationTime": LONG,
            nullable "stats": (stats_schema.clone()),
        };
        let partition_row = |path: &str, keys: &[String]| -> KernelResult<Vec<Scalar>> {
            let pairs: Vec<(&str, &str)> = keys.iter().map(|key| (key.as_str(), "1")).collect();
            Ok(vec![
                path.into(),
                Scalar::Map(MapData::try_new(
                    MapType::new(DataType::STRING, DataType::STRING, true),
                    pairs,
                )?),
                10i64.into(),
                1i64.into(),
                Scalar::Null(DataType::from(stats_schema.as_ref().clone())),
            ])
        };
        // The first batch holds two valid adds. The second batch holds one valid add, then the
        // add under test, so the check must visit every row of every batch.
        let first = PlanBuilder::values(
            schema.clone(),
            vec![
                partition_row("a.parquet", &keys)?,
                partition_row("b.parquet", &keys)?,
            ],
        )?;
        let second = PlanBuilder::values(
            schema,
            vec![
                partition_row("c.parquet", &keys)?,
                partition_row("d.parquet", &bad_keys)?,
            ],
        )?;
        let plan = PlanBuilder::union_all([first, second])?.build()?;
        let executor = SyncPlanExecutor::default().get_scoped();
        txn.add_files_ref(executor.execute_and_retain("adds", plan)?);

        match message {
            None => txn.validate_file_actions(&executor)?,
            Some(message) => {
                let result = txn.validate_file_actions(&executor);
                assert!(
                    matches!(result, Err(KernelError::InvalidPartitionValues(_))),
                    "{result:?}"
                );
                assert_result_error_with_message(result, message);
            }
        }
        Ok(())
    }

    #[rstest]
    #[case::persisted_path(Some("u"), Some("ab^-aqEH.-t@S}K{vb[*k^"), Some(1), 10, 1, None)]
    #[case::inline_payload(Some("i"), Some("abc"), None, 10, 1, None)]
    #[case::absolute_url(Some("p"), Some("file:///tmp/deletion_vector.bin"), None, 10, 1, None)]
    #[case::bad_z85_suffix(
        Some("u"),
        Some("ab^-aqEH.-t@S}K{vb[*k "),
        Some(1),
        10,
        1,
        Some("must end with a z85-encoded UUID")
    )]
    #[case::short_relative_path(
        Some("u"),
        Some("short"),
        Some(1),
        10,
        1,
        Some("must be at least 20 bytes")
    )]
    #[case::bad_absolute_url(
        Some("p"),
        Some("not a url"),
        None,
        10,
        1,
        Some("must parse as a URL")
    )]
    #[case::unknown_storage_type(
        Some("z"),
        Some("ab^-aqEH.-t@S}K{vb[*k^"),
        Some(1),
        10,
        1,
        Some("Unsupported deletion vector format option: z")
    )]
    #[case::missing_storage_type(
        None,
        Some("ab^-aqEH.-t@S}K{vb[*k^"),
        Some(1),
        10,
        1,
        Some("with a null 'storageType'")
    )]
    #[case::inline_with_offset(
        Some("i"),
        Some("abc"),
        Some(1),
        10,
        1,
        Some("inline deletion vectors must not carry an offset")
    )]
    #[case::missing_payload(Some("u"), None, Some(1), 10, 1, Some("with a null 'pathOrInlineDv'"))]
    #[case::negative_offset(
        Some("u"),
        Some("ab^-aqEH.-t@S}K{vb[*k^"),
        Some(-1),
        10,
        1,
        Some("offset must be non-negative")
    )]
    #[case::negative_size(
        Some("u"),
        Some("ab^-aqEH.-t@S}K{vb[*k^"),
        Some(1),
        -1,
        1,
        Some("size_in_bytes must be non-negative")
    )]
    #[case::negative_cardinality(
        Some("u"),
        Some("ab^-aqEH.-t@S}K{vb[*k^"),
        Some(1),
        10,
        -1,
        Some("cardinality must be non-negative")
    )]
    fn dv_descriptor_fields_are_validated(
        #[case] storage_type: Option<&str>,
        #[case] payload: Option<&str>,
        #[case] offset: Option<i32>,
        #[case] size_in_bytes: i32,
        #[case] cardinality: i64,
        #[case] message: Option<&str>,
    ) -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let mut txn = snapshot
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .with_execution_mode::<Declarative>()
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;
        let dv_schema = schema_ref! {
            nullable "storageType": STRING,
            nullable "pathOrInlineDv": STRING,
            nullable "offset": (DataType::INTEGER),
            nullable "sizeInBytes": (DataType::INTEGER),
            nullable "cardinality": LONG,
        };
        let descriptor = Scalar::Struct(StructData::try_new(
            dv_schema.clone(),
            vec![
                storage_type.map_or(Scalar::Null(DataType::STRING), Scalar::from),
                payload.map_or(Scalar::Null(DataType::STRING), Scalar::from),
                offset.map_or(Scalar::Null(DataType::INTEGER), Scalar::from),
                size_in_bytes.into(),
                cardinality.into(),
            ],
        )?);
        let relation_schema = schema_ref! {
            nullable "path": STRING,
            nullable "deletionVector": (dv_schema.clone()),
        };
        let executor = SyncPlanExecutor::default().get_scoped();
        let new_dvs = executor.execute_and_retain(
            "dvs",
            PlanBuilder::values(
                relation_schema.clone(),
                vec![vec!["part".into(), descriptor]],
            )?
            .build()?,
        )?;
        let files_schema = schema_ref! {
            nullable "path": STRING,
            nullable "size": LONG,
            nullable "deletionVector": (dv_schema.clone()),
        };
        let files = executor.execute_and_retain(
            "files",
            PlanBuilder::values(
                files_schema,
                vec![vec![
                    "part".into(),
                    Scalar::Null(DataType::LONG),
                    Scalar::Null(DataType::from(dv_schema)),
                ]],
            )?
            .build()?,
        )?;
        txn.update_deletion_vectors_ref(new_dvs, files);

        let result = txn.validate_file_actions(&executor);
        match message {
            None => result?,
            Some(message) => {
                // A null field fails the staging rules. A bad value fails the descriptor rules.
                if storage_type.is_some() && payload.is_some() {
                    assert!(
                        matches!(result, Err(KernelError::DeletionVector(_))),
                        "{result:?}"
                    );
                } else {
                    assert!(
                        matches!(result, Err(KernelError::InvalidTransactionState(_))),
                        "{result:?}"
                    );
                }
                assert_result_error_with_message(result, message);
            }
        }
        Ok(())
    }

    #[rstest]
    #[case::all_valid(10, None)]
    #[case::invalid_size_in_second_batch(
        -1,
        Some("stages an invalid deletion vector for 'd'")
    )]
    fn dv_descriptors_are_checked_in_every_batch(
        #[case] bad_size: i32,
        #[case] message: Option<&str>,
    ) -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let mut txn = snapshot
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .with_execution_mode::<Declarative>()
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;
        let dv_schema = schema_ref! {
            nullable "storageType": STRING,
            nullable "pathOrInlineDv": STRING,
            nullable "offset": (DataType::INTEGER),
            nullable "sizeInBytes": (DataType::INTEGER),
            nullable "cardinality": LONG,
        };
        let relation_schema = schema_ref! {
            nullable "path": STRING,
            nullable "deletionVector": (dv_schema.clone()),
        };
        let dv_row = |path: &str, size: i32| -> KernelResult<Vec<Scalar>> {
            let descriptor = Scalar::Struct(StructData::try_new(
                dv_schema.clone(),
                vec![
                    "u".into(),
                    "ab^-aqEH.-t@S}K{vb[*k^".into(),
                    1i32.into(),
                    size.into(),
                    1i64.into(),
                ],
            )?);
            Ok(vec![path.into(), descriptor])
        };
        let files_schema = schema_ref! {
            nullable "path": STRING,
            nullable "size": LONG,
            nullable "deletionVector": (dv_schema.clone()),
        };
        let file_row = |path: &str| -> Vec<Scalar> {
            vec![
                path.into(),
                Scalar::Null(DataType::LONG),
                Scalar::Null(DataType::from(dv_schema.clone())),
            ]
        };
        let new_dvs = PlanBuilder::union_all([
            PlanBuilder::values(
                relation_schema.clone(),
                vec![dv_row("a", 10)?, dv_row("b", 10)?],
            )?,
            PlanBuilder::values(
                relation_schema.clone(),
                vec![dv_row("c", 10)?, dv_row("d", bad_size)?],
            )?,
        ])?;
        let files = PlanBuilder::union_all([
            PlanBuilder::values(files_schema.clone(), vec![file_row("a"), file_row("b")])?,
            PlanBuilder::values(files_schema, vec![file_row("c"), file_row("d")])?,
        ])?;
        let executor = SyncPlanExecutor::default().get_scoped();
        let new_dvs = executor.execute_and_retain("dvs", new_dvs.build()?)?;
        let files = executor.execute_and_retain("files", files.build()?)?;
        txn.update_deletion_vectors_ref(new_dvs, files);

        let result = txn.validate_file_actions(&executor);
        match message {
            None => result?,
            Some(message) => assert_result_error_with_message(result, message),
        }
        Ok(())
    }

    #[test]
    fn create_table_commit_returns_unsupported_error() -> Result<()> {
        let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
        let engine = SyncEngine::new();
        let txn = create_table(
            tempdir.path().to_string_lossy(),
            schema_ref! { nullable "id": LONG },
            "test-engine",
            true,
        )
        .with_execution_mode::<Declarative>()
        .build(&engine, Box::new(FileSystemCommitter::new()))?;
        let executor = SyncPlanExecutor::default().get_scoped();
        let error = txn.commit_declarative(&engine, &executor).unwrap_err();
        assert!(matches!(
            &error,
            crate::Error::Kernel(KernelError::Unsupported(_))
        ));
        assert!(error.to_string().contains("not implemented"));
        Ok(())
    }
}
