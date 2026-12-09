mod precommit;
mod prepare;
#[cfg(test)]
mod test_utils;

use std::sync::Arc;
use std::time::{Duration, Instant};

use precommit::{
    AddFileFieldsCheck, AppendOnlyCheck, CheckList, ClusteringStatsCheck, NumRecordsCheck,
    PartitionValuesCheck, RemoveFileFieldsCheck,
};
use prepare::CommitBatches;
use tracing::instrument;

use super::commit_info::validate_commit_info_tags_type;
use super::{
    CommitResult, Declarative, NonfileCommitActions, PostCommitInputs, Transaction, UpdateTable,
    add_files_schema_with,
};
#[cfg(doc)]
use crate::actions::deletion_vector::DeletionVectorDescriptor;
use crate::committer::{CommitMetadata, CommitResponse};
use crate::crc::FileStatsDelta;
use crate::metrics::events::TRANSACTION_COMMIT_SPAN;
use crate::plans::{PlanExecutorExt as _, RelationRef, ScopedPlanExecutor};
use crate::scan::log_replay::{
    CLUSTERING_PROVIDER_NAME, PARTITION_VALUES_PARSED_NAME, STATS_NAME, STATS_PARSED_NAME,
    TAGS_NAME, scan_row_schema_with_parsed_columns,
};
#[cfg(doc)]
use crate::scan::scan_row_schema;
use crate::schema::{DataType, SchemaRef, SchemaStructPatchBuilder, StructField, StructType};
use crate::table_features::TableFeature;
use crate::{Engine, KernelError, KernelResult, Result};

impl<S> Transaction<S, Declarative> {
    /// Consume the transaction and commit it to the table.
    ///
    /// See [`Transaction::commit`] for result semantics and validation requirements.
    /// The executor runs plans against staged relations, which must remain available in its scope.
    /// Keep that scope alive to reuse staged relations after a recoverable failure. `engine`
    /// reads table metadata needed to prepare the commit.
    ///
    /// Declarative commits return no post-commit snapshot and do not update CRC statistics.
    /// Load a new snapshot to read the committed table. Deletion-vector updates and adaptive
    /// metadata are unsupported. Declarative builds reject builder `with_commit_info`.
    /// Stage commit info with [`Self::commit_info_ref`].
    // TODO: Make this public once all required pre-commit validations are implemented.
    #[cfg_attr(not(test), allow(dead_code))] // No production callers until validation is complete.
    #[instrument(
        parent = &self.span,
        name = TRANSACTION_COMMIT_SPAN,
        skip_all,
        fields(
            operation_id = %self.operation_id,
            is_catalog_managed = self.effective_table_config.is_catalog_managed(),
            correlation_id = self.correlation_id.as_deref().unwrap_or(""),
            commit_version = self.get_commit_version(),
            num_add_files,
            num_remove_files,
            num_dv_updates,
            add_files_bytes,
            remove_files_bytes,
            is_blind_append,
            data_change,
            operation,
            prepare_duration_ns,
            committer_duration_ns,
            failure_reason,
        ),
        err
    )]
    pub(crate) fn commit_declarative(
        self,
        engine: &dyn Engine,
        executor: &dyn ScopedPlanExecutor,
    ) -> Result<CommitResult<S, Declarative>> {
        let commit_start = Instant::now();

        // === Pre-commit validation ===
        self.validate_operation_compatibility()?;
        self.validate_commit()?;
        self.validate_file_actions(executor)?;

        // === Action generation ===
        let nonfile = self.prepare_nonfile_actions(engine)?;
        let CommitBatches {
            actions,
            domain_metadata_changes: dm_changes,
        } = self.assemble_commit_batches(engine, executor, &nonfile)?;
        let NonfileCommitActions {
            commit_version,
            kernel_commit_info,
            protocol,
            metadata,
            ..
        } = nonfile;

        // === Commit ===
        let commit_metadata = self.create_commit_metadata(
            commit_version,
            kernel_commit_info.in_commit_timestamp,
            protocol,
            metadata,
            dm_changes.clone(),
        )?;
        let prepare_duration = commit_start.elapsed();
        let (commit_response, committer_duration) =
            self.perform_commit(executor, actions, commit_metadata);

        // === Result translation ===
        let post_commit_inputs = PostCommitInputs {
            commit_info: kernel_commit_info,
            dm_changes,
            num_dv_updates: 0,
            #[cfg(feature = "adaptive-metadata-in-dev")]
            checkpoint_action: None,
        };
        self.translate_commit_result(
            commit_response,
            post_commit_inputs,
            prepare_duration,
            committer_duration,
            |txn| txn.compute_file_stats(executor),
        )
    }

    /// Stages a relation with one connector-provided commitInfo row.
    ///
    /// The relation must remain available in the executor passed to `commit_declarative` until
    /// commit completes. Commit reads it more than once, so it must return the same row on every
    /// read. Commit requires exactly one row. Staging requires `tags`, when present, to be a map of
    /// strings to nullable strings. Calling this method again returns an error and preserves the
    /// staged relation. Declarative builds reject builder `with_commit_info`.
    ///
    /// Kernel overrides these fields with its own values:
    ///
    /// - `timestamp`
    /// - `inCommitTimestamp`
    /// - `operation`
    /// - `operationParameters`
    /// - `operationMetrics`
    /// - `kernelVersion`
    /// - `isBlindAppend`
    /// - `engineInfo`
    /// - `txnId`
    /// - `dataChange` and `lastManifestCommit` (only with the `adaptive-metadata-in-dev` feature)
    ///
    /// Kernel merges `tags` with its own tags. Kernel's value takes precedence for matching keys.
    pub fn commit_info_ref(&mut self, commit_info: RelationRef) -> KernelResult<()> {
        if self.staged_data_changes.commit_info.is_some() {
            return Err(KernelError::invalid_transaction_state(
                "Commit info has already been staged",
            ));
        }
        validate_commit_info_tags_type(commit_info.schema())?;
        self.staged_data_changes.commit_info = Some(commit_info);
        Ok(())
    }

    /// Add files to include in this transaction. This API generally enables the engine to
    /// add/append/insert data (files) to the table. Note that this API can be called multiple times
    /// to add multiple relations.
    ///
    /// The schema must equal [`Transaction::add_files_schema`], with the `stats` field replaced
    /// by [`Transaction::stats_schema`] and optional nullable `tags` and `clusteringProvider`
    /// columns as described in [`Transaction::add_files_schema`]. Schema errors leave the staged
    /// relations unchanged. Field order is ignored, including within nested structs.
    /// All add relations staged in a transaction must have identical schemas, including optional
    /// columns and the structure of `stats`. The `partitionValues` keys of each row must match
    /// the table's physical partition column names.
    ///
    /// The relation must remain available in the executor passed to `commit_declarative` until
    /// commit completes. Staging does not execute the relation or validate its rows.
    pub fn add_files_ref(&mut self, add_metadata: RelationRef) -> KernelResult<()> {
        let actual = add_metadata.schema();
        let expected = SchemaStructPatchBuilder::new()
            .replace(
                STATS_NAME,
                StructField::nullable(STATS_NAME, self.stats_schema()?),
            )
            .build(add_files_schema_with(
                actual.contains(TAGS_NAME),
                actual.contains(CLUSTERING_PROVIDER_NAME),
            ))?;
        validate_staged_schema(actual, &expected)?;
        self.staged_data_changes.add_files.push(add_metadata);
        Ok(())
    }

    /// Submits actions and returns the committer's response with its elapsed time.
    fn perform_commit(
        &self,
        executor: &dyn ScopedPlanExecutor,
        actions: Vec<RelationRef>,
        commit_metadata: CommitMetadata,
    ) -> (KernelResult<CommitResponse>, Duration) {
        let committer_start = Instant::now();
        let commit_response = self.committer.commit_declarative(
            executor,
            Box::new(actions.into_iter()),
            commit_metadata,
        );
        (commit_response, committer_start.elapsed())
    }

    fn compute_file_stats(
        &self,
        _executor: &dyn ScopedPlanExecutor,
    ) -> KernelResult<Option<FileStatsDelta>> {
        // TODO: Compute declarative file statistics for CRC updates and enable the report field
        // on the commit span. A post-commit snapshot requires these statistics.
        Ok(None)
    }

    /// Performs validation against this transaction's staged file actions by executing a
    /// declarative plan (containing the needed set of validations). See `precommit` module for
    /// plan-based check logic.
    fn validate_file_actions(&self, executor: &dyn ScopedPlanExecutor) -> KernelResult<()> {
        // TODO: DV updates is not yet supported
        if !self.staged_data_changes.dv_updates.is_empty() {
            return Err(KernelError::unsupported(
                "Declarative validation of staged DV updates",
            ));
        }

        let checks = self.file_action_checks()?;
        let plan = precommit::build_plan(
            &self.staged_data_changes.add_files,
            &self.staged_data_changes.remove_files,
            &checks,
            self.stats_schema()?.as_ref(),
        )?;
        precommit::validate_result(executor.execute_plan_into(plan)?, &checks)
    }

    /// Selects which pre-commit check should be run (based on the effective table configuration
    /// and transaction intent.)
    fn file_action_checks(&self) -> KernelResult<CheckList> {
        let mut checks: CheckList = vec![
            Box::new(AddFileFieldsCheck),
            Box::new(RemoveFileFieldsCheck),
            Box::new(PartitionValuesCheck::new(
                self.effective_table_config.physical_partition_columns(),
            )?),
        ];

        if self.data_change
            && self
                .effective_table_config
                .is_feature_enabled(&TableFeature::AppendOnly)
        {
            checks.push(Box::new(AppendOnlyCheck));
        }

        // TODO(#4391): Require file-level statistics for clustered tables even without keys.
        if self.effective_table_config.requires_stats_num_records()
            || self
                .effective_table_config
                .should_assign_fresh_row_tracking_metadata()
        {
            checks.push(Box::new(NumRecordsCheck));
        }

        let physical_schema = self.effective_table_config.physical_schema();
        let columns = self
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
    /// The schema for `remove_metadata` must equal [`scan_row_schema`], optionally extended with
    /// nullable `stats_parsed` and `partitionValues_parsed` structs emitted by the scan. Their
    /// struct schemas depend on the scan options. Field order is ignored, including within nested
    /// structs. Schema errors leave the staged relations unchanged.
    /// The relation must contain only the rows selected for removal and remain
    /// available in the executor passed to `commit_declarative` until commit completes. Staging
    /// does not execute the relation or validate its rows.
    pub fn remove_files_ref(&mut self, remove_metadata: RelationRef) -> KernelResult<()> {
        let actual = remove_metadata.schema();
        let expected = scan_row_schema_with_parsed_columns(
            parsed_column_schema(actual, STATS_PARSED_NAME)?,
            parsed_column_schema(actual, PARTITION_VALUES_PARSED_NAME)?,
        )?;
        validate_staged_schema(actual, &expected)?;
        self.staged_data_changes.remove_files.push(remove_metadata);
        Ok(())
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
    ///   `stats.numRecords` value.
    ///
    /// Both relations must remain available in the executor passed to `commit_declarative` until
    /// commit completes.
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

fn validate_staged_schema(actual: &StructType, expected: &StructType) -> KernelResult<()> {
    if actual != expected {
        return Err(KernelError::schema(format!(
            "Unexpected staged schema; expected {expected:?}, got {actual:?}"
        )));
    }
    Ok(())
}

fn parsed_column_schema(schema: &StructType, name: &str) -> KernelResult<Option<SchemaRef>> {
    schema
        .field(name)
        .map(|field| match field.data_type() {
            // Scan options select these fields independently of the transaction's write stats.
            DataType::Struct(schema) => Ok(Arc::new(schema.as_ref().clone())),
            _ => Err(KernelError::schema(format!(
                "Unexpected staged schema; expected {name} to be a struct"
            ))),
        })
        .transpose()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    use ::test_utils::read_actions_from_commit;
    use rstest::rstest;
    use serde_json::json;
    use url::Url;

    use super::*;
    use crate::Result;
    use crate::actions::deletion_vector::DeletionVectorDescriptor;
    use crate::arrow::array::RecordBatch;
    use crate::committer::FileSystemCommitter;
    use crate::engine::arrow_conversion::{TryIntoArrow, TryIntoKernel};
    use crate::engine::arrow_data::{ArrowEngineData, EngineDataArrowExt};
    use crate::engine::sync::SyncEngine;
    use crate::engine::sync::plan::SyncPlanExecutor;
    use crate::expressions::{Expression, Predicate, col};
    use crate::plans::{PlanBuilder, PlanExecutor};
    use crate::scan::{PartitionValuesOptions, StatsOptions, scan_row_schema};
    use crate::schema::{ArrayType, ColumnName, DataType, MapType, ToSchema, schema_ref};
    use crate::transaction::UpdateTableOperation;
    use crate::transaction::create_table::create_table;
    use crate::transaction::data_layout::DataLayout;
    use crate::transaction::declarative::test_utils::stage_rows;
    use crate::transaction::exec_mode::StagedDataChanges;
    use crate::transaction::test_utils::FailingCommitter;
    use crate::unit_test_utils::{assert_result_error_with_message, load_test_table};

    #[rstest]
    #[case::add_schema(true, SchemaStructPatchBuilder::new(), true)]
    #[case::remove_schema(false, SchemaStructPatchBuilder::new(), true)]
    #[case::add_without_optional_columns(true,
        SchemaStructPatchBuilder::new().drop(TAGS_NAME).drop(CLUSTERING_PROVIDER_NAME), true)]
    #[case::add_with_only_tags(true,
        SchemaStructPatchBuilder::new().drop(CLUSTERING_PROVIDER_NAME), true)]
    #[case::add_with_only_clustering_provider(true,
        SchemaStructPatchBuilder::new().drop(TAGS_NAME), true)]
    #[case::add_reordered(true, SchemaStructPatchBuilder::new()
        .drop("path").append(StructField::not_null("path", DataType::STRING)), true)]
    #[case::remove_reordered(false, SchemaStructPatchBuilder::new()
        .drop("path").append(StructField::nullable("path", DataType::STRING)), true)]
    #[case::add_reordered_stats(true, SchemaStructPatchBuilder::new()
        .drop_at(["stats"], "numRecords")
        .append_at(["stats"], StructField::nullable("numRecords", DataType::LONG)), true)]
    #[case::remove_reordered_nested_fields(false, SchemaStructPatchBuilder::new()
        .drop_at(["fileConstantValues"], "baseRowId")
        .append_at(["fileConstantValues"], StructField::nullable("baseRowId", DataType::LONG)), true)]
    #[case::remove_with_parsed_stats(false, SchemaStructPatchBuilder::new()
        .append(StructField::nullable(STATS_PARSED_NAME,
            schema_ref! { nullable "numRecords": LONG })), true)]
    #[case::remove_with_parsed_partitions(false, SchemaStructPatchBuilder::new()
        .append(StructField::nullable(PARTITION_VALUES_PARSED_NAME,
            schema_ref! { nullable "part": INTEGER })), true)]
    #[case::remove_with_both_parsed_columns(false, SchemaStructPatchBuilder::new()
        .append(StructField::nullable(STATS_PARSED_NAME,
            schema_ref! { nullable "numRecords": LONG }))
        .append(StructField::nullable(PARTITION_VALUES_PARSED_NAME,
            schema_ref! { nullable "part": INTEGER })), true)]
    #[case::remove_nonstruct_parsed_stats(false, SchemaStructPatchBuilder::new()
        .append(StructField::nullable(STATS_PARSED_NAME, DataType::STRING)), false)]
    #[case::remove_nonstruct_parsed_partitions(false, SchemaStructPatchBuilder::new()
        .append(StructField::nullable(PARTITION_VALUES_PARSED_NAME, DataType::STRING)), false)]
    #[case::remove_nonnullable_parsed_stats(false, SchemaStructPatchBuilder::new()
        .append(StructField::not_null(STATS_PARSED_NAME,
            schema_ref! { nullable "numRecords": LONG })), false)]
    #[case::remove_nonnullable_parsed_partitions(false, SchemaStructPatchBuilder::new()
        .append(StructField::not_null(PARTITION_VALUES_PARSED_NAME,
            schema_ref! { nullable "part": INTEGER })), false)]
    #[case::remove_parsed_stats_metadata(false, SchemaStructPatchBuilder::new()
        .append(StructField::nullable(STATS_PARSED_NAME,
            schema_ref! { nullable "numRecords": LONG }).with_metadata([("test", "value")])), false)]
    #[case::remove_parsed_partitions_metadata(false, SchemaStructPatchBuilder::new()
        .append(StructField::nullable(PARTITION_VALUES_PARSED_NAME,
            schema_ref! { nullable "part": INTEGER }).with_metadata([("test", "value")])), false)]
    #[case::remove_parsed_stats_with_missing_path(false, SchemaStructPatchBuilder::new()
        .drop("path").append(StructField::nullable(STATS_PARSED_NAME,
            schema_ref! { nullable "numRecords": LONG })), false)]
    #[case::add_reordered_with_extra_column(true, SchemaStructPatchBuilder::new()
        .drop("path").append(StructField::not_null("path", DataType::STRING))
        .prepend(StructField::nullable("extra", DataType::BOOLEAN)), false)]
    #[case::remove_reordered_with_extra_column(false, SchemaStructPatchBuilder::new()
        .drop("path").append(StructField::nullable("path", DataType::STRING))
        .prepend(StructField::nullable("extra", DataType::BOOLEAN)), false)]
    #[case::add_nullable_path(true, SchemaStructPatchBuilder::new()
        .replace("path", StructField::nullable("path", DataType::STRING)), false)]
    #[case::remove_nonnullable_size(false, SchemaStructPatchBuilder::new()
        .replace("size", StructField::not_null("size", DataType::LONG)), false)]
    #[case::add_nonnullable_map_values(true, SchemaStructPatchBuilder::new().replace(
        "partitionValues", StructField::not_null("partitionValues", MapType::new(
            DataType::STRING, DataType::STRING, false))), false)]
    #[case::add_field_metadata(true, SchemaStructPatchBuilder::new().replace(
        "path", StructField::not_null("path", DataType::STRING)
            .with_metadata([("test", "value")])), false)]
    #[case::remove_field_metadata(false, SchemaStructPatchBuilder::new().replace(
        "size", StructField::nullable("size", DataType::LONG)
            .with_metadata([("test", "value")])), false)]
    #[case::add_extra_stats(true, SchemaStructPatchBuilder::new()
        .append_at(["stats"], StructField::nullable("extra", DataType::BOOLEAN)), false)]
    #[case::add_nonnullable_stats_count(true, SchemaStructPatchBuilder::new().replace_at(
        ["stats"], "numRecords", StructField::not_null("numRecords", DataType::LONG)), false)]
    #[case::add_missing_path(true, SchemaStructPatchBuilder::new().drop("path"), false)]
    #[case::add_missing_partitions(true, SchemaStructPatchBuilder::new().drop("partitionValues"),
        false)]
    #[case::add_missing_stats(true, SchemaStructPatchBuilder::new().drop("stats"), false)]
    #[case::add_missing_record_count(true,
        SchemaStructPatchBuilder::new().drop_at(["stats"], "numRecords"), false)]
    #[case::add_missing_column_stats(true,
        SchemaStructPatchBuilder::new().drop_at(["stats", "minValues"], "physical.id"),
        false)]
    #[case::add_wrong_size_type(true, SchemaStructPatchBuilder::new()
        .replace("size", StructField::nullable("size", DataType::INTEGER)), false)]
    #[case::add_json_stats(true, SchemaStructPatchBuilder::new()
        .replace("stats", StructField::nullable("stats", DataType::STRING)), false)]
    #[case::add_wrong_record_count_type(true, SchemaStructPatchBuilder::new().replace_at(
        ["stats"], "numRecords", StructField::nullable("numRecords", DataType::STRING)),
        false)]
    #[case::add_wrong_column_stats_type(true, SchemaStructPatchBuilder::new().replace_at(
        ["stats", "minValues"], "physical.id",
        StructField::nullable("physical.id", DataType::INTEGER)),
        false)]
    #[case::add_wrong_partition_key_type(true, SchemaStructPatchBuilder::new().replace(
        "partitionValues", StructField::nullable("partitionValues", MapType::new(
            DataType::INTEGER, DataType::STRING, true))), false)]
    #[case::add_wrong_tags_type(true, SchemaStructPatchBuilder::new().replace(
        "tags", StructField::nullable("tags",
            MapType::new(DataType::STRING, DataType::LONG, true))),
        false)]
    #[case::add_wrong_clustering_provider_type(true, SchemaStructPatchBuilder::new()
        .replace("clusteringProvider", StructField::nullable("clusteringProvider", DataType::LONG)),
        false)]
    #[case::remove_missing_path(false, SchemaStructPatchBuilder::new().drop("path"), false)]
    #[case::remove_missing_nullable_column(false, SchemaStructPatchBuilder::new().drop("stats"),
        false)]
    #[case::remove_missing_nested_field(false,
        SchemaStructPatchBuilder::new().drop_at(["fileConstantValues"], "partitionValues"),
        false)]
    #[case::remove_wrong_stats_type(false, SchemaStructPatchBuilder::new()
        .replace("stats", StructField::nullable("stats", DataType::LONG)), false)]
    #[case::remove_wrong_row_id_type(false, SchemaStructPatchBuilder::new().replace_at(
        ["fileConstantValues"], "baseRowId", StructField::nullable("baseRowId", DataType::STRING)),
        false)]
    #[case::remove_wrong_deletion_vector_type(false, SchemaStructPatchBuilder::new().replace_at(
        ["deletionVector"], "storageType", StructField::nullable("storageType", DataType::LONG)),
        false)]
    fn validates_relation_schema_before_staging(
        #[case] is_add: bool,
        #[case] patch: SchemaStructPatchBuilder,
        #[case] is_valid: bool,
    ) -> Result<()> {
        // GIVEN: A transaction and a candidate schema, with an existing ref for rejection cases.
        let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
        let engine = SyncEngine::new();
        let snapshot = create_table(
            tempdir.path().to_string_lossy(),
            schema_ref! { nullable "physical.id": LONG },
            "test-engine",
            true,
        )
        .build(&engine, Box::new(FileSystemCommitter::new()))?
        .commit(&engine)?
        .unwrap_post_commit_snapshot();
        let mut txn = snapshot
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .with_execution_mode::<Declarative>()
            .build(&engine, Box::new(FileSystemCommitter::new()))?;
        let schema = if is_add {
            Arc::new(
                SchemaStructPatchBuilder::new()
                    .replace("stats", StructField::nullable("stats", txn.stats_schema()?))
                    .build(add_files_schema_with(true, true))?,
            )
        } else {
            scan_row_schema()
        };
        if !is_valid {
            let existing = RelationRef::new("existing", schema.clone());
            if is_add {
                txn.add_files_ref(existing)?;
            } else {
                txn.remove_files_ref(existing)?;
            }
        }

        // WHEN: The ref is submitted without being materialized by an executor.
        let candidate = RelationRef::new("candidate", patch.build(&schema)?);
        let result = if is_add {
            txn.add_files_ref(candidate)
        } else {
            txn.remove_files_ref(candidate)
        };

        // THEN: Valid schemas are accepted and rejected refs leave the existing staging unchanged.
        if is_valid {
            result?;
        } else {
            assert_result_error_with_message(result, "Unexpected staged schema");
        }
        let (staged, other) = if is_add {
            (
                &txn.staged_data_changes.add_files,
                &txn.staged_data_changes.remove_files,
            )
        } else {
            (
                &txn.staged_data_changes.remove_files,
                &txn.staged_data_changes.add_files,
            )
        };
        assert_eq!(staged.len(), 1);
        assert_eq!(
            staged[0].id(),
            if !is_valid { "existing" } else { "candidate" }
        );
        assert!(other.is_empty());
        Ok(())
    }

    #[rstest]
    fn stages_remove_scan_output_with_parsed_columns(
        #[values(
            StatsOptions::json_only(),
            StatsOptions::all_struct(),
            StatsOptions::struct_columns(vec![ColumnName::new(["id"])])
        )]
        stats: StatsOptions,
        #[values(false, true)] parsed_partitions: bool,
    ) -> Result<()> {
        // GIVEN: A scan chooses its stats fields and whether to emit typed partition values.
        let (engine, snapshot, _tempdir) =
            load_test_table("v1-multi-part-partitioned-struct-stats-only")?;
        let builder = snapshot.clone().scan_builder().with_stats(stats);
        let expected_stats = builder
            .stats_output_schemas()?
            .map(|schemas| StructField::nullable(STATS_PARSED_NAME, schemas.physical));
        let expected_partitions = parsed_partitions
            .then(|| {
                snapshot
                    .table_configuration()
                    .build_partition_values_parsed_schema()
            })
            .flatten()
            .map(|schema| StructField::nullable(PARTITION_VALUES_PARSED_NAME, schema));
        let scan = builder
            .with_partition_values(if parsed_partitions {
                PartitionValuesOptions::with_struct()
            } else {
                PartitionValuesOptions::default()
            })
            .build()?;
        let mut txn = snapshot
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .with_execution_mode::<Declarative>()
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;
        let executor = SyncPlanExecutor::default().get_scoped();

        // WHEN: Scan metadata batches are retained and staged directly for removal.
        let mut batch_count = 0;
        for metadata in scan.scan_metadata(engine.as_ref())? {
            let batch = metadata?
                .scan_files
                .apply_selection_vector()?
                .try_into_record_batch()?;
            let schema: StructType = batch
                .schema()
                .try_into_kernel()
                .map_err(KernelError::from)?;
            assert_eq!(schema.field(STATS_PARSED_NAME), expected_stats.as_ref());
            assert_eq!(
                schema.field(PARTITION_VALUES_PARSED_NAME),
                expected_partitions.as_ref()
            );
            txn.remove_files_ref(executor.create_ref("removes", Arc::new(schema), batch)?)?;
            batch_count += 1;
        }

        // THEN: Every batch is accepted with the parsed schemas selected by the scan.
        assert!(batch_count > 0);
        assert_eq!(txn.staged_data_changes.remove_files.len(), batch_count);
        Ok(())
    }

    // This test only validates which checks are selected. The check logic is validated in
    // precommit/tests.rs.
    #[rstest]
    #[case::plain(&[], false)]
    #[case::v2_supported(&[
        ("delta.feature.icebergCompatV2", "supported"),
        ("delta.columnMapping.mode", "name"),
    ], false)]
    #[case::v2_enabled(&[("delta.enableIcebergCompatV2", "true")], true)]
    #[case::row_tracking(&[("delta.enableRowTracking", "true")], true)]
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
        let mut expected = vec!["addFields", "removeFields", "partitionValues"];
        if append_only && data_change {
            expected.push("appendOnly");
        }
        if requires_num_records {
            expected.push("numRecords");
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
        let mut expected = vec!["addFields", "removeFields", "partitionValues"];
        if !columns.is_empty() {
            expected.push("clusteringStats");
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
        txn.add_files_ref(RelationRef::new("adds", source_schema))?;
        precommit::build_plan(
            &txn.staged_data_changes.add_files,
            &txn.staged_data_changes.remove_files,
            &checks,
            txn.stats_schema()?.as_ref(),
        )?;
        Ok(())
    }

    #[rstest]
    #[case::no_mapping_logical_key("none", false, true)]
    #[case::name_mapping_physical_key("name", true, true)]
    #[case::name_mapping_logical_key("name", false, false)]
    #[case::id_mapping_physical_key("id", true, true)]
    #[case::id_mapping_logical_key("id", false, false)]
    fn partition_values_check_uses_physical_partition_columns(
        #[case] column_mapping: &str,
        #[case] use_physical_key: bool,
        #[case] is_valid: bool,
    ) -> Result<()> {
        // GIVEN: a table partitioned by `part` and a staged add keyed by its logical or physical
        // partition column name.
        let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
        let mut txn = create_table(
            tempdir.path().to_string_lossy(),
            schema_ref! { nullable "id": LONG, nullable "part": STRING },
            "test-engine",
            true,
        )
        .with_table_properties([("delta.columnMapping.mode", column_mapping)])
        .with_data_layout(DataLayout::partitioned(["part"]))
        .with_execution_mode::<Declarative>()
        .build(&SyncEngine::new(), Box::new(FileSystemCommitter::new()))?;
        let physical_columns: Vec<String> = txn
            .effective_table_config
            .physical_partition_columns()
            .collect();
        let key = if use_physical_key {
            physical_columns[0].clone()
        } else {
            "part".to_owned()
        };
        let schema = Arc::new(
            SchemaStructPatchBuilder::new()
                .replace("stats", StructField::nullable("stats", txn.stats_schema()?))
                .build(txn.add_files_schema())?,
        );
        let row = json!({
            "path": "part",
            "partitionValues": { (key): "a" },
            "size": 1,
            "modificationTime": 1,
        });
        let executor = SyncPlanExecutor::default().get_scoped();
        let adds = stage_rows(&executor, schema, [row])?;
        txn.add_files_ref(adds)?;

        // WHEN: the transaction validates its staged file actions.
        let result = txn.validate_file_actions(&executor);

        // THEN: the add passes only when its key is the physical partition column name.
        if is_valid {
            result?;
        } else {
            let error = result.unwrap_err();
            let is_partition_values_error = matches!(
                error.without_backtrace(),
                KernelError::InvalidPartitionValues(_)
            );
            assert!(is_partition_values_error, "{error}");
        }
        Ok(())
    }

    #[rstest]
    fn declarative_transaction_can_stage_relations(
        #[values(false, true)] add_files: bool,
        #[values(false, true)] remove_files: bool,
        #[values(false, true)] update_dvs: bool,
    ) -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let mut txn = snapshot
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .with_execution_mode::<Declarative>()
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;
        if add_files {
            let schema = schema_ref! {
                ..(txn.add_files_schema().fields().filter(|field| field.name() != "stats")),
                nullable "stats": (txn.stats_schema()?),
            };
            txn.add_files_ref(RelationRef::new("adds", schema))?;
        }
        if remove_files {
            txn.remove_files_ref(RelationRef::new("removes", scan_row_schema()))?;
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

        assert_eq!(txn.staged_data_changes.has_adds(), add_files);
        assert_eq!(txn.staged_data_changes.has_removes(), remove_files);
        assert_eq!(txn.staged_data_changes.has_dv_inputs(), update_dvs);
        assert_eq!(txn.staged_data_changes.has_dv_updates(), update_dvs);
        Ok(())
    }

    #[test]
    fn successful_commits_return_maintenance_counts_without_a_snapshot() -> Result<()> {
        // GIVEN: A declarative create-table transaction with no staged data files.
        let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        let txn = create_table(
            tempdir.path().to_string_lossy(),
            schema_ref! { nullable "id": LONG },
            "test-engine",
            true,
        )
        .with_execution_mode::<Declarative>()
        .build(&engine, Box::new(FileSystemCommitter::new()))?;

        // WHEN: The create-table transaction commits.
        let committed = txn
            .commit_declarative(&engine, &executor)?
            .unwrap_committed();

        // THEN: The result has initial maintenance counts and no post-commit snapshot.
        assert_eq!(committed.commit_version(), 0);
        assert!(committed.post_commit_snapshot().is_none());
        assert_eq!(committed.post_commit_stats().commits_since_checkpoint, 1);
        assert_eq!(
            committed.post_commit_stats().commits_since_log_compaction,
            1
        );

        // GIVEN: A declarative update built from the persisted table's snapshot.
        let snapshot =
            crate::Snapshot::builder_for(tempdir.path().to_string_lossy()).build(&engine)?;
        let expected_checkpoint_count = snapshot.log_segment().commits_since_checkpoint() + 1;
        let expected_compaction_count = snapshot
            .log_segment()
            .commits_since_log_compaction_or_checkpoint()
            + 1;
        let expected_version = snapshot.version() + 1;
        let txn = snapshot
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .with_execution_mode::<Declarative>()
            .build(&engine, Box::new(FileSystemCommitter::new()))?;

        // WHEN: The existing-table transaction commits.
        let committed = txn
            .commit_declarative(&engine, &executor)?
            .unwrap_committed();

        // THEN: Both maintenance counts advance from the read snapshot, without returning one.
        assert_eq!(committed.commit_version(), expected_version);
        assert!(committed.post_commit_snapshot().is_none());
        assert_eq!(
            committed.post_commit_stats().commits_since_checkpoint,
            expected_checkpoint_count,
        );
        assert_eq!(
            committed.post_commit_stats().commits_since_log_compaction,
            expected_compaction_count,
        );
        Ok(())
    }

    #[rstest]
    fn commit_info_preserves_engine_fields_and_kernel_values(
        #[values(false, true)] declarative: bool,
        #[values("populated", "null", "missing")] tags_case: &str,
    ) -> Result<()> {
        // GIVEN: A row-tracking table and connector fields that conflict with Kernel fields.
        let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
        let table_url = Url::from_directory_path(tempdir.path()).unwrap();
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        let snapshot = create_table(
            tempdir.path().to_string_lossy(),
            schema_ref! { nullable "id": LONG },
            "test-engine",
            true,
        )
        .with_table_properties([
            ("delta.enableRowTracking", "true"),
            ("delta.enableInCommitTimestamps", "true"),
        ])
        .build(&engine, Box::new(FileSystemCommitter::new()))?
        .commit(&engine)?
        .unwrap_post_commit_snapshot();
        let schema = schema_ref! {
            nullable "customApp": STRING,
            nullable "complex": (schema_ref! {
                nullable "numbers": (ArrayType::new(DataType::INTEGER, true)),
            }),
            nullable "timestamp": STRING,
            nullable "inCommitTimestamp": LONG,
            nullable "operation": LONG,
            nullable "operationParameters": { STRING => nullable STRING },
            nullable "operationMetrics": { STRING => nullable STRING },
            nullable "kernelVersion": STRING,
            nullable "isBlindAppend": BOOLEAN,
            nullable "engineInfo": STRING,
            nullable "txnId": STRING,
            nullable "tags": { STRING => nullable STRING },
        };
        #[cfg(feature = "adaptive-metadata-in-dev")]
        let schema = Arc::new(
            SchemaStructPatchBuilder::new()
                .append(StructField::nullable("dataChange", DataType::BOOLEAN))
                .append(StructField::nullable(
                    "lastManifestCommit",
                    DataType::STRING,
                ))
                .build(&schema)?,
        );
        let schema = if tags_case == "missing" {
            Arc::new(
                SchemaStructPatchBuilder::new()
                    .drop("tags")
                    .build(&schema)?,
            )
        } else {
            schema
        };
        let tags = if tags_case == "populated" {
            json!({"delta.rowTracking.preserved": "false", "custom": "value", "nullTag": null})
        } else {
            serde_json::Value::Null
        };
        let row = json!({
            "customApp": "connector",
            "complex": {"numbers": [1, null, 3]},
            "timestamp": "stale",
            "inCommitTimestamp": 2,
            "operation": 1,
            "operationParameters": {"stale": "parameter"},
            "operationMetrics": {"stale": "metric"},
            "kernelVersion": "stale",
            "isBlindAppend": true,
            "engineInfo": "stale",
            "txnId": "stale",
            "tags": tags,
            "dataChange": true,
            "lastManifestCommit": "stale",
        });
        let relation = stage_rows(&executor, schema.clone(), [row])?;
        let expected_version = snapshot.version() + 1;
        let expected_checkpoint_count = snapshot.log_segment().commits_since_checkpoint() + 1;
        let expected_compaction_count = snapshot
            .log_segment()
            .commits_since_log_compaction_or_checkpoint()
            + 1;
        let builder = snapshot
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .with_operation_parameters([("mode", Some("Append"))])
            .with_operation_metrics([("numFiles", Some("3"))]);

        // WHEN: Either transaction mode commits the supplied row.
        let (committed, timestamp, ict) = if declarative {
            let mut txn = builder
                .with_execution_mode::<Declarative>()
                .build(&engine, Box::new(FileSystemCommitter::new()))?;
            let timestamp = txn.commit_timestamp;
            let ict = txn.get_in_commit_timestamp(&engine)?;
            txn.commit_info_ref(relation)?;
            let committed = txn
                .commit_declarative(&engine, &executor)?
                .unwrap_committed();
            assert!(committed.post_commit_snapshot().is_none());
            let reloaded = crate::Snapshot::builder_for(table_url.as_str()).build(&engine)?;
            assert_eq!(reloaded.version(), committed.commit_version());
            assert_eq!(reloaded.reader().get_timestamp(&engine)?, ict.unwrap());
            (committed, timestamp, ict)
        } else {
            let mut batches = executor
                .execute_plan(PlanBuilder::relation_source(relation).build()?)?
                .into_data()?;
            let data = batches.next().unwrap()?;
            let txn = builder
                .build(&engine, Box::new(FileSystemCommitter::new()))?
                .with_commit_info(data, schema);
            let timestamp = txn.commit_timestamp;
            let ict = txn.get_in_commit_timestamp(&engine)?;
            let committed = txn.commit(&engine)?.unwrap_committed();
            assert!(committed.post_commit_snapshot().is_some());
            (committed, timestamp, ict)
        };

        // THEN: The result and action preserve Kernel state and connector fields.
        assert_eq!(committed.commit_version(), expected_version);
        assert_eq!(
            committed.post_commit_stats().commits_since_checkpoint,
            expected_checkpoint_count
        );
        assert_eq!(
            committed.post_commit_stats().commits_since_log_compaction,
            expected_compaction_count
        );
        let actions =
            read_actions_from_commit(&table_url, committed.commit_version(), "commitInfo").unwrap();
        assert_eq!(actions.len(), 1);
        let info = &actions[0];
        assert_eq!(info["customApp"], "connector");
        assert_eq!(info["complex"], json!({"numbers": [1, null, 3]}));
        assert_eq!(info["timestamp"], timestamp);
        assert_eq!(info["inCommitTimestamp"], ict.unwrap());
        assert_eq!(info["operation"], "WRITE");
        assert_eq!(info["operationParameters"], json!({"mode": "Append"}));
        assert_eq!(info["operationMetrics"], json!({"numFiles": "3"}));
        assert_eq!(
            info["kernelVersion"],
            format!("v{}", env!("CARGO_PKG_VERSION"))
        );
        assert!(info["isBlindAppend"].is_null());
        #[cfg(feature = "adaptive-metadata-in-dev")]
        {
            assert!(info["dataChange"].is_null());
            assert!(info["lastManifestCommit"].is_null());
        }
        assert_eq!(info["engineInfo"], "test-engine");
        assert!(uuid::Uuid::parse_str(info["txnId"].as_str().unwrap()).is_ok());
        assert_eq!(info["tags"]["delta.rowTracking.preserved"], "true");
        let commit_path = tempdir.path().join(format!(
            "_delta_log/{:020}.json",
            committed.commit_version()
        ));
        let contents = std::fs::read_to_string(commit_path).map_err(KernelError::from)?;
        let first: serde_json::Value =
            serde_json::from_str(contents.lines().next().unwrap()).map_err(KernelError::from)?;
        assert_eq!(first["commitInfo"], *info);
        if tags_case == "populated" {
            assert_eq!(info["tags"]["custom"], "value");
            assert!(info["tags"].as_object().unwrap().contains_key("nullTag"));
            assert!(info["tags"]["nullTag"].is_null());
        }
        Ok(())
    }

    #[derive(Clone, Copy, Debug)]
    enum ExpectedCommitInfoError {
        RowCount,
        TagType,
    }

    #[derive(Clone, Copy, Debug)]
    enum CommitInfoTags {
        Missing,
        Invalid,
        Valid,
    }

    #[rstest]
    #[case::zero_imperative(
        0,
        false,
        false,
        CommitInfoTags::Missing,
        ExpectedCommitInfoError::RowCount
    )]
    #[case::zero_declarative(
        0,
        false,
        true,
        CommitInfoTags::Missing,
        ExpectedCommitInfoError::RowCount
    )]
    #[case::zero_bad_tags_imperative(
        0,
        false,
        false,
        CommitInfoTags::Invalid,
        ExpectedCommitInfoError::RowCount
    )]
    #[case::zero_bad_tags_declarative(
        0,
        false,
        true,
        CommitInfoTags::Invalid,
        ExpectedCommitInfoError::TagType
    )]
    #[case::two_imperative(
        2,
        false,
        false,
        CommitInfoTags::Missing,
        ExpectedCommitInfoError::RowCount
    )]
    #[case::two_declarative(
        2,
        false,
        true,
        CommitInfoTags::Missing,
        ExpectedCommitInfoError::RowCount
    )]
    #[case::two_bad_tags_imperative(
        2,
        false,
        false,
        CommitInfoTags::Invalid,
        ExpectedCommitInfoError::RowCount
    )]
    #[case::two_bad_tags_declarative(
        2,
        false,
        true,
        CommitInfoTags::Invalid,
        ExpectedCommitInfoError::TagType
    )]
    #[case::two_batches_declarative(
        2,
        true,
        true,
        CommitInfoTags::Missing,
        ExpectedCommitInfoError::RowCount
    )]
    #[case::two_batches_bad_tags(
        2,
        true,
        true,
        CommitInfoTags::Invalid,
        ExpectedCommitInfoError::TagType
    )]
    #[case::mistyped_tags_imperative(
        1,
        false,
        false,
        CommitInfoTags::Invalid,
        ExpectedCommitInfoError::TagType
    )]
    #[case::mistyped_tags_declarative(
        1,
        false,
        true,
        CommitInfoTags::Invalid,
        ExpectedCommitInfoError::TagType
    )]
    #[case::zero_valid_tags_declarative(
        0,
        false,
        true,
        CommitInfoTags::Valid,
        ExpectedCommitInfoError::RowCount
    )]
    #[case::two_valid_tags_declarative(
        2,
        false,
        true,
        CommitInfoTags::Valid,
        ExpectedCommitInfoError::RowCount
    )]
    #[case::two_batches_valid_tags_declarative(
        2,
        true,
        true,
        CommitInfoTags::Valid,
        ExpectedCommitInfoError::RowCount
    )]
    fn commit_info_rejects_invalid_rows_and_tags(
        #[case] row_count: usize,
        #[case] split_batches: bool,
        #[case] declarative: bool,
        #[case] tags: CommitInfoTags,
        #[case] expected: ExpectedCommitInfoError,
    ) -> Result<()> {
        // GIVEN: Commit info with an invalid row count or tags type.
        let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        let (schema, row) = match tags {
            CommitInfoTags::Missing => (
                schema_ref! { nullable "custom": STRING },
                json!({"custom": "value"}),
            ),
            CommitInfoTags::Invalid => (
                schema_ref! { nullable "tags": STRING },
                json!({"tags": "value"}),
            ),
            CommitInfoTags::Valid => (
                schema_ref! { nullable "tags": { STRING => nullable STRING } },
                json!({"tags": {"key": "value"}}),
            ),
        };
        let relation = if split_batches {
            let first = stage_rows(&executor, schema.clone(), [row.clone()])?;
            let second = stage_rows(&executor, schema.clone(), [row])?;
            let plan = PlanBuilder::union_all([
                PlanBuilder::relation_source(first),
                PlanBuilder::relation_source(second),
            ])?
            .build()?;
            executor.execute_and_retain("split", plan)?
        } else if row_count == 0 {
            let input = stage_rows(&executor, schema.clone(), [row])?;
            let plan = PlanBuilder::relation_source(input)
                .filter(Predicate::FALSE)?
                .build()?;
            executor.execute_and_retain("empty", plan)?
        } else {
            stage_rows(&executor, schema.clone(), vec![row; row_count])?
        };
        let builder = create_table(
            tempdir.path().to_string_lossy(),
            schema_ref! { nullable "id": LONG },
            "test-engine",
            true,
        );

        // WHEN: A transaction attempts to commit the input.
        let error = if declarative {
            let mut txn = builder
                .with_execution_mode::<Declarative>()
                .build(&engine, Box::new(FileSystemCommitter::new()))?;
            match txn.commit_info_ref(relation) {
                Ok(()) => txn.commit_declarative(&engine, &executor).unwrap_err(),
                Err(error) => error.into(),
            }
        } else {
            let data: Box<dyn crate::EngineData> = if row_count == 0 {
                let arrow_schema = Arc::new(
                    schema
                        .as_ref()
                        .try_into_arrow()
                        .map_err(KernelError::from)?,
                );
                Box::new(ArrowEngineData::new(RecordBatch::new_empty(arrow_schema)))
            } else {
                let mut batches = executor
                    .execute_plan(PlanBuilder::relation_source(relation).build()?)?
                    .into_data()?;
                batches.next().unwrap()?
            };
            let txn = builder
                .build(&engine, Box::new(FileSystemCommitter::new()))?
                .with_commit_info(data, schema);
            txn.commit(&engine).unwrap_err()
        };

        // THEN: Both modes return the expected error before writing a commit.
        let crate::Error::Kernel(error) = error else {
            panic!("Expected a kernel error");
        };
        let matches_expected = match expected {
            ExpectedCommitInfoError::RowCount => matches!(
                error.without_backtrace(),
                KernelError::InvalidTransactionState(_)
            ),
            ExpectedCommitInfoError::TagType => matches!(
                error.without_backtrace(),
                KernelError::UnexpectedColumnType(_)
            ),
        };
        assert!(matches_expected, "{error}");
        assert!(
            !tempdir
                .path()
                .join("_delta_log/00000000000000000000.json")
                .exists()
        );
        Ok(())
    }

    #[rstest]
    #[case::string(DataType::STRING)]
    #[case::numeric_key(DataType::from(MapType::new(DataType::LONG, DataType::STRING, true)))]
    #[case::numeric_value(DataType::from(MapType::new(DataType::STRING, DataType::LONG, true)))]
    #[case::nonnullable_value(DataType::from(MapType::new(
        DataType::STRING,
        DataType::STRING,
        false
    )))]
    fn commit_info_ref_rejects_invalid_tags_without_staging(
        #[case] tags_type: DataType,
        #[values(false, true)] nullable: bool,
    ) -> Result<()> {
        // GIVEN: A transaction and a relation with an invalid tags type.
        let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
        let table_url = Url::from_directory_path(tempdir.path()).unwrap();
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        let mut txn = create_table(
            tempdir.path().to_string_lossy(),
            schema_ref! { nullable "id": LONG },
            "test-engine",
            true,
        )
        .with_execution_mode::<Declarative>()
        .build(&engine, Box::new(FileSystemCommitter::new()))?;
        let invalid = RelationRef::new(
            "invalid",
            schema_ref! { (StructField::new("tags", tags_type, nullable)) },
        );

        // WHEN: The invalid relation is submitted for staging.
        let error = txn.commit_info_ref(invalid).unwrap_err();

        // THEN: Staging rejects the schema and accepts a valid relation afterward.
        assert!(matches!(
            error.without_backtrace(),
            KernelError::UnexpectedColumnType(_)
        ));
        assert!(
            !tempdir
                .path()
                .join("_delta_log/00000000000000000000.json")
                .exists()
        );
        let valid = stage_rows(
            &executor,
            schema_ref! {
                not_null "tags": { STRING => nullable STRING },
                nullable "custom": STRING,
            },
            [json!({"tags": {"key": "value"}, "custom": "valid"})],
        )?;
        txn.commit_info_ref(valid)?;
        let committed = txn
            .commit_declarative(&engine, &executor)?
            .unwrap_committed();
        let actions =
            read_actions_from_commit(&table_url, committed.commit_version(), "commitInfo").unwrap();
        assert_eq!(actions.len(), 1);
        assert_eq!(actions[0]["custom"], "valid");
        assert_eq!(actions[0]["tags"], json!({"key": "value"}));
        Ok(())
    }

    #[test]
    fn commit_info_ref_reads_tag_after_empty_batch() -> Result<()> {
        // GIVEN: A retained tags relation with an empty batch before its single row.
        let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
        let table_url = Url::from_directory_path(tempdir.path()).unwrap();
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        let schema = schema_ref! { nullable "tags": { STRING => nullable STRING } };
        let row = stage_rows(
            &executor,
            schema.clone(),
            [json!({"tags": {"key": "value"}})],
        )?;
        let empty_plan = PlanBuilder::relation_source(row.clone())
            .filter(Predicate::FALSE)?
            .build()?;
        let empty = executor.execute_and_retain("empty", empty_plan)?;
        let plan = PlanBuilder::union_all([
            PlanBuilder::relation_source(empty),
            PlanBuilder::relation_source(row),
        ])?
        .build()?;
        let relation = executor.execute_and_retain("commit_info", plan)?;
        let projection = PlanBuilder::relation_source(relation.clone())
            .project(Expression::struct_from([col!("tags")]), schema)?
            .build()?;
        let batch_sizes = executor
            .execute_plan(projection)?
            .into_data()?
            .map(|batch| batch.map(|batch| batch.len()))
            .collect::<KernelResult<Vec<_>>>()?;
        assert_eq!(batch_sizes, [0, 1]);
        let mut txn = create_table(
            tempdir.path().to_string_lossy(),
            schema_ref! { nullable "id": LONG },
            "test-engine",
            true,
        )
        .with_execution_mode::<Declarative>()
        .build(&engine, Box::new(FileSystemCommitter::new()))?;

        // WHEN: The relation is staged and committed.
        txn.commit_info_ref(relation)?;
        let committed = txn
            .commit_declarative(&engine, &executor)?
            .unwrap_committed();

        // THEN: The committed action contains the tag from the single row.
        let actions =
            read_actions_from_commit(&table_url, committed.commit_version(), "commitInfo").unwrap();
        assert_eq!(actions.len(), 1);
        assert_eq!(actions[0]["tags"], json!({"key": "value"}));
        Ok(())
    }

    #[test]
    fn commit_info_ref_rejects_second_relation_and_keeps_first() -> Result<()> {
        // GIVEN: Two commit info relations for one transaction.
        let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
        let table_url = Url::from_directory_path(tempdir.path()).unwrap();
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        let schema = schema_ref! { nullable "custom": STRING };
        let first = stage_rows(&executor, schema.clone(), [json!({"custom": "first"})])?;
        let second = stage_rows(&executor, schema, [json!({"custom": "second"})])?;
        let mut txn = create_table(
            tempdir.path().to_string_lossy(),
            schema_ref! { nullable "id": LONG },
            "test-engine",
            true,
        )
        .with_execution_mode::<Declarative>()
        .build(&engine, Box::new(FileSystemCommitter::new()))?;

        // WHEN: The transaction attempts to stage both relations.
        txn.commit_info_ref(first)?;
        let error = txn.commit_info_ref(second).unwrap_err();

        // THEN: The second staging fails and the commit uses the first relation.
        assert!(matches!(
            error.without_backtrace(),
            KernelError::InvalidTransactionState(_)
        ));
        let committed = txn
            .commit_declarative(&engine, &executor)?
            .unwrap_committed();
        let actions =
            read_actions_from_commit(&table_url, committed.commit_version(), "commitInfo").unwrap();
        assert_eq!(actions[0]["custom"], "first");
        Ok(())
    }

    #[rstest]
    fn declarative_build_rejects_engine_commit_info(
        #[values(false, true)] create: bool,
        #[values(0, 1, 2)] row_count: usize,
    ) -> Result<()> {
        // GIVEN: Engine commit info for a create or update builder.
        let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        let schema = schema_ref! { nullable "custom": STRING };
        let data: Box<dyn crate::EngineData> = if row_count == 0 {
            let arrow_schema = Arc::new(
                schema
                    .as_ref()
                    .try_into_arrow()
                    .map_err(KernelError::from)?,
            );
            Box::new(ArrowEngineData::new(RecordBatch::new_empty(arrow_schema)))
        } else {
            let rows = vec![json!({"custom": "value"}); row_count];
            let relation = stage_rows(&executor, schema.clone(), rows)?;
            let mut batches = executor
                .execute_plan(PlanBuilder::relation_source(relation).build()?)?
                .into_data()?;
            batches.next().unwrap()?
        };

        // WHEN: The builder selects declarative execution and supplies engine commit info.
        let error = if create {
            create_table(
                tempdir.path().to_string_lossy(),
                schema_ref! { nullable "id": LONG },
                "test-engine",
                true,
            )
            .with_execution_mode::<Declarative>()
            .with_commit_info(data, schema)
            .build(&engine, Box::new(FileSystemCommitter::new()))
            .unwrap_err()
        } else {
            let snapshot = create_table(
                tempdir.path().to_string_lossy(),
                schema_ref! { nullable "id": LONG },
                "test-engine",
                true,
            )
            .build(&engine, Box::new(FileSystemCommitter::new()))?
            .commit(&engine)?
            .unwrap_post_commit_snapshot();
            snapshot
                .update_table(UpdateTableOperation::Write, "test-engine", true)
                .with_execution_mode::<Declarative>()
                .with_commit_info(data, schema)
                .build(&engine, Box::new(FileSystemCommitter::new()))
                .unwrap_err()
        };

        // THEN: Build returns an unsupported error before writing the transaction.
        let crate::Error::Kernel(error) = error else {
            panic!("Expected a kernel error");
        };
        assert!(matches!(
            error.without_backtrace(),
            KernelError::Unsupported(_)
        ));
        let version = u64::from(!create);
        let commit_path = tempdir
            .path()
            .join(format!("_delta_log/{version:020}.json"));
        assert!(!commit_path.exists());
        Ok(())
    }

    #[test]
    fn preparation_errors_never_submit() -> Result<()> {
        // GIVEN: A transaction with an unavailable input relation.
        let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        let committer = FailingCommitter::terminal();
        let calls = committer.calls.clone();
        let mut txn = create_table(
            tempdir.path().to_string_lossy(),
            schema_ref! { nullable "physical.id": LONG },
            "test-engine",
            true,
        )
        .with_execution_mode::<Declarative>()
        .build(&engine, Box::new(committer))?;
        let schema = schema_ref! {
            ..(txn.add_files_schema().fields().filter(|field| field.name() != "stats")),
            nullable "stats": (txn.stats_schema()?),
        };
        let row = json!({
            "path": "a.parquet", "partitionValues": {},
            "size": 10,
            "modificationTime": 100, "stats": {"numRecords": 1},
        });
        let other_scope = SyncPlanExecutor::default().get_scoped();
        txn.add_files_ref(stage_rows(&other_scope, schema, [row])?)?;

        // WHEN: Commit preparation reads the unavailable relation.
        let error = txn.commit_declarative(&engine, &executor).unwrap_err();

        // THEN: The executor returns an error before submission.
        let crate::Error::Kernel(error) = error else {
            panic!("Expected a kernel error");
        };
        assert!(matches!(error.without_backtrace(), KernelError::Generic(_)));
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        assert!(
            !tempdir
                .path()
                .join("_delta_log/00000000000000000000.json")
                .exists()
        );
        Ok(())
    }
}
