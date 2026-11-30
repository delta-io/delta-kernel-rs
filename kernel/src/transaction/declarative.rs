mod precommit;
#[cfg(test)]
mod test_utils;

use std::sync::LazyLock;

use precommit::{
    AddFileFieldsCheck, AppendOnlyCheck, CheckList, ClusteringStatsCheck, DvUpdateFileCheck,
    NumRecordsCheck, StagedFileFieldsCheck, StagedFileOnceCheck, StagedInputs, UnclusteredAddCheck,
};

use super::imperative::write_validation;
use super::{CommitResult, Declarative, Transaction, UpdateTable, mandatory_add_file_schema};
#[cfg(doc)]
use crate::actions::deletion_vector::DeletionVectorDescriptor;
use crate::expressions::{Expression, null_lit};
use crate::plans::{Operation, Plan, PlanBuilder, RelationRef, ScopedPlanExecutor};
#[cfg(doc)]
use crate::scan::scan_row_schema;
use crate::schema::{SchemaRef, StructType, lazy_schema_ref};
use crate::table_features::TableFeature;
use crate::{EngineData, KernelError, KernelResult, PredicateRef};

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
/// Kernel stores the reads and does not use them to detect conflicts. Before a commit, the
/// pre-commit check validates the schema of [`Reads::files`].
#[derive(Debug, Clone, Default)]
pub struct Reads {
    /// The read predicate, over logical columns. `None` does not mean that the transaction read
    /// the whole table. Set `whole_table` or `files` for that.
    pub predicate: Option<PredicateRef>,
    /// The files that the transaction's scans returned, as rows of [`FILE_ID_SCHEMA`]. `None`
    /// means that the transaction ran no scan. Kernel reads only `file_id` and ignores other
    /// columns.
    pub files: Option<RelationRef>,
    /// Whether the transaction read the whole table.
    pub whole_table: bool,
}

impl<S> Transaction<S, Declarative> {
    /// Consume the transaction and commit it to the table.
    ///
    /// See [`Transaction::commit`] for result semantics and validation requirements.
    /// The executor runs plans against staged relations, which must remain available in its scope.
    pub fn commit_declarative(
        self,
        _executor: &dyn ScopedPlanExecutor,
    ) -> KernelResult<CommitResult<S, Declarative>> {
        Err(KernelError::unsupported(
            "Declarative transaction commits are not implemented",
        ))
    }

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
    #[allow(dead_code)]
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
        self.validate_partition_keys(executor)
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
                write_validation::validate_add_file_partition_keys(
                    batch,
                    config.physical_partition_columns(),
                )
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

        if self
            .state
            .effective_table_config
            .requires_stats_num_records()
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
    /// relation must remain available in the executor passed to
    /// [`commit_declarative`](Self::commit_declarative) until commit completes. Staging does not
    /// execute the relation or validate its rows. Kernel reads only `file_id` and ignores other
    /// columns.
    ///
    /// If another writer changes a removed file after the read, the commit conflicts with that
    /// writer. A winner's change to a removed file conflicts with T. A conflict check over
    /// `ConflictView` must fail T or merge it. A transaction that is built again on a newer
    /// snapshot removes the newer version, with no check.
    pub fn remove_files_ref(&mut self, files: RelationRef) {
        self.staged_data_changes.remove_files.push(files);
    }

    /// Records what this transaction read. A later call replaces the reads of an earlier call.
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
    /// # Arguments
    ///
    /// * `new_dv_descriptors` - A relation with a string `path` column and a `deletionVector`
    ///   column containing the new [`DeletionVectorDescriptor`] for each file.
    /// * `existing_data_files` - Scan file metadata using [`scan_row_schema`], covering every path
    ///   in `new_dv_descriptors`. Every row in `existing_data_files` must have an accurate
    ///   `stats.numRecords` value. The relation holds the selected scan rows of the read
    ///   snapshot only. A row that the scan's selection vector drops fails with the
    ///   "existing data file rows" error.
    ///
    /// Both relations must remain available in the executor passed to
    /// [`commit_declarative`](Self::commit_declarative) until commit completes.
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

/// The column that names a staged file.
const FILE_ID_NAME: &str = "file_id";

/// The `change` that names the adds of [`Transaction::add_files_ref`] in the pre-commit checks.
const ADD_CHANGE: &str = "add";
/// The `change` of a staged row from [`Transaction::remove_files_ref`].
const REMOVE_CHANGE: &str = "remove";
/// The `change` of a staged row from [`Transaction::update_deletion_vectors_ref`].
const DV_UPDATE_CHANGE: &str = "dv_update";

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

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::Result;
    use crate::actions::deletion_vector::DeletionVectorDescriptor;
    use crate::committer::FileSystemCommitter;
    use crate::engine::sync::SyncEngine;
    use crate::engine::sync::plan::SyncPlanExecutor;
    use crate::expressions::{MapData, Scalar};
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
    ], false)]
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

    #[test]
    fn commit_returns_unsupported_error() -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let txn = snapshot
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .with_execution_mode::<Declarative>()
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;
        let executor = SyncPlanExecutor::default().get_scoped();
        let error = txn.commit_declarative(&executor).unwrap_err();
        assert!(matches!(&error, KernelError::Unsupported(_)));
        assert!(error.to_string().contains("not implemented"));
        Ok(())
    }
}
