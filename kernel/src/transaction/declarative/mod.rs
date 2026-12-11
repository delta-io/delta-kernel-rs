mod precommit;
mod prepare;
#[cfg(test)]
mod test_utils;

use std::sync::Arc;
use std::time::{Duration, Instant};

use precommit::{
    AddFileFieldsCheck, AppendOnlyCheck, CheckList, ClusteringProviderCheck, ClusteringStatsCheck,
    FileActionUniquenessCheck, NumRecordsCheck, PartitionValuesCheck, RemoveFileFieldsCheck,
    RowTrackingFieldsCheck,
};
use prepare::CommitBatches;
use tracing::instrument;

use super::{
    CommitResult, Declarative, NonfileCommitActions, PostCommitInputs, Transaction, UpdateTable,
    add_files_schema_with,
};
#[cfg(doc)]
use crate::actions::deletion_vector::DeletionVectorDescriptor;
use crate::actions::{NUM_RECORDS, TIGHT_BOUNDS};
use crate::committer::{CommitMetadata, CommitResponse};
use crate::crc::FileStatsDelta;
use crate::metrics::events::TRANSACTION_COMMIT_SPAN;
use crate::plans::{PlanExecutor, PlanExecutorExt as _, RelationRef};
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
    /// The executor runs plans against retained relations, which must remain valid for the duration
    /// of the transaction (see [`Declarative`]). `engine` reads the table metadata needed to
    /// prepare the commit.
    ///
    /// Declarative commits return no post-commit snapshot and do not update CRC statistics.
    /// Load a new snapshot to read the committed table. Adaptive metadata
    /// and connector-supplied `EngineData` commit info are unsupported.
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
        executor: &dyn PlanExecutor,
    ) -> Result<CommitResult<S, Declarative>> {
        let commit_start = Instant::now();

        // === Pre-commit validation ===
        self.validate_operation_compatibility()?;
        let dv_actions = self.prepare_dv_updates(executor)?;
        let num_dv_updates = self.validate_file_actions(executor, dv_actions.as_ref())?;
        self.validate_commit(num_dv_updates > 0)?;

        // === Action generation ===
        let nonfile = self.prepare_nonfile_actions(engine)?;
        let CommitBatches {
            actions,
            domain_metadata_changes: dm_changes,
        } = self.assemble_commit_batches(engine, executor, &nonfile, dv_actions.as_ref())?;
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
            num_dv_updates,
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

    /// Add files to include in this transaction. This API generally enables the engine to
    /// add/append/insert data (files) to the table. Note that this API can be called multiple times
    /// to add multiple relations.
    ///
    /// The schema must equal [`Transaction::add_files_schema`], with the `stats` field replaced
    /// by [`Transaction::stats_schema`] and optional nullable `tags` and `clusteringProvider`
    /// columns as described in [`Transaction::add_files_schema`]. Schema errors leave the staged
    /// relations unchanged. Field order is ignored, including within nested structs.
    /// Each relation may supply its own optional columns. The `partitionValues` keys of each
    /// row must match the table's physical partition column names.
    ///
    /// Staging does not execute the relation or validate its rows. See [`Declarative`] for
    /// relation lifetime requirements.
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
        executor: &dyn PlanExecutor,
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
        _executor: &dyn PlanExecutor,
    ) -> KernelResult<Option<FileStatsDelta>> {
        // TODO: Compute declarative file statistics for CRC updates and enable the report field
        // on the commit span. A post-commit snapshot requires these statistics.
        Ok(None)
    }

    /// Performs validation against this transaction's staged file actions by executing a
    /// declarative plan (containing the needed set of validations). See `precommit` module for
    /// plan-based check logic.
    fn validate_file_actions(
        &self,
        executor: &dyn PlanExecutor,
        dvs: Option<&RelationRef>,
    ) -> KernelResult<u64> {
        let mut checks = self.file_action_checks()?;
        if dvs.is_some() {
            checks.insert(0, Box::new(precommit::DvUpdateCheck));
        }
        let plan = precommit::build_plan(
            &self.staged_data_changes.add_files,
            &self.staged_data_changes.remove_files,
            &checks,
            self.stats_schema()?.as_ref(),
            dvs.map(|relation| precommit::DvInput {
                relation,
                dedup: !self.skip_dedup_validation,
                row_tracking: self
                    .effective_table_config
                    .is_feature_enabled(&TableFeature::RowTracking),
            }),
        )?;
        let result: precommit::CheckResults = executor.execute_plan_into(plan)?;
        let count = result.num_dv_updates;
        precommit::validate_result(result, &checks)?;
        u64::try_from(count).map_err(|_| KernelError::internal_error("Negative DV update count"))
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

        if !self
            .effective_table_config
            .is_feature_supported(&TableFeature::ClusteredTable)
        {
            checks.push(Box::new(ClusteringProviderCheck));
        }
        if !self.skip_dedup_validation {
            checks.push(Box::new(FileActionUniquenessCheck));
        }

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

        if !self.staged_data_changes.remove_files.is_empty()
            && self
                .effective_table_config
                .is_feature_enabled(&TableFeature::RowTracking)
        {
            checks.push(Box::new(RowTrackingFieldsCheck));
        }
        if self.staged_data_changes.add_files.is_empty()
            && self.staged_data_changes.dv_updates.is_empty()
        {
            return Ok(checks);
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
    /// The relation must contain only the rows selected for removal. Staging does not execute
    /// the relation or validate its rows. See [`Declarative`] for relation lifetime requirements.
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
    /// Commit requires deletion vectors to be enabled. Each requested path must be unique and
    /// match exactly one scan row in the same call. Other scan rows are ignored. The replacement
    /// Add preserves the file's row-tracking metadata and sets `stats.tightBounds` to false.
    /// Staging does not execute the relations or validate their rows.
    ///
    /// # Arguments
    ///
    /// * `new_dv_descriptors` - A relation with a string `path` column and a `deletionVector`
    ///   column containing the new [`DeletionVectorDescriptor`] for each file.
    /// * `existing_data_files` - Selected [scan metadata](crate::scan::Scan::scan_metadata) rows
    ///   covering every requested path. Request [structured
    ///   stats](crate::scan::StatsOptions::all_struct) and include every statistic you want to
    ///   carry forward, including required clustering stats. The nullable `stats_parsed` struct
    ///   must contain a LONG `numRecords` with an accurate physical row count for each matched
    ///   file. An optional `tightBounds` field must be BOOLEAN. Both actions serialize the supplied
    ///   struct, including connector-specific fields. Fields omitted by the scan cannot be
    ///   recovered. The legacy JSON `stats` column is optional and ignored. The scan's optional
    ///   `partitionValues_parsed` column is accepted.
    ///
    /// See [`Declarative`] for the lifetime requirements of both relations.
    pub fn update_deletion_vectors_ref(
        &mut self,
        new_dv_descriptors: RelationRef,
        existing_data_files: RelationRef,
    ) -> KernelResult<()> {
        let actual = existing_data_files.schema();
        let stats = parsed_column_schema(actual, STATS_PARSED_NAME)?
            .ok_or_else(|| KernelError::schema("DV updates require structured stats_parsed"))?;
        if stats.field(NUM_RECORDS).map(StructField::data_type) != Some(&DataType::LONG) {
            return Err(KernelError::schema(
                "DV updates require a LONG stats_parsed.numRecords",
            ));
        }
        if stats
            .field(TIGHT_BOUNDS)
            .is_some_and(|f| f.data_type() != &DataType::BOOLEAN)
        {
            return Err(KernelError::schema(
                "Expected BOOLEAN stats_parsed.tightBounds",
            ));
        }
        let expected = scan_row_schema_with_parsed_columns(
            Some(stats),
            parsed_column_schema(actual, PARTITION_VALUES_PARSED_NAME)?,
        )?;
        let expected = if actual.contains(STATS_NAME) {
            expected
        } else {
            Arc::new(
                SchemaStructPatchBuilder::new()
                    .drop(STATS_NAME)
                    .build(&expected)?,
            )
        };
        validate_staged_schema(actual, &expected)?;
        self.staged_data_changes
            .dv_updates
            .push((new_dv_descriptors, existing_data_files));
        Ok(())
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

    use rstest::rstest;
    use serde_json::json;

    use super::*;
    use crate::Result;
    use crate::actions::deletion_vector::DeletionVectorDescriptor;
    use crate::arrow::array::RecordBatch;
    use crate::committer::FileSystemCommitter;
    use crate::engine::arrow_conversion::{TryIntoArrow, TryIntoKernel};
    use crate::engine::arrow_data::{ArrowEngineData, EngineDataArrowExt};
    use crate::engine::sync::SyncEngine;
    use crate::engine::sync::plan::SyncPlanExecutor;
    use crate::scan::{PartitionValuesOptions, StatsOptions, scan_row_schema};
    use crate::schema::{ColumnName, DataType, MapType, ToSchema, schema_ref};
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
        let executor = SyncPlanExecutor::default();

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

    #[rstest]
    #[case::json_only(None, "require structured stats_parsed")]
    #[case::missing_count(Some(schema_ref! { nullable "tightBounds": BOOLEAN }), "numRecords")]
    #[case::wrong_count(Some(schema_ref! { nullable "numRecords": STRING }), "numRecords")]
    #[case::wrong_bounds(Some(schema_ref! { nullable "numRecords": LONG, nullable "tightBounds": STRING }), "tightBounds")]
    fn rejects_invalid_dv_scan_schema_before_staging(
        #[case] invalid_stats: Option<SchemaRef>,
        #[case] error: &str,
    ) -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-with-dv-small")?;
        let mut txn = snapshot
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .with_execution_mode::<Declarative>()
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;
        let descriptors = RelationRef::new(
            "dvs",
            schema_ref! {
                nullable "path": STRING,
                nullable "deletionVector": (DeletionVectorDescriptor::to_schema()),
            },
        );
        let partitions = Some(schema_ref! { nullable "part": STRING });
        let files = RelationRef::new(
            "files",
            scan_row_schema_with_parsed_columns(Some(txn.stats_schema()?), partitions.clone())?,
        );
        txn.update_deletion_vectors_ref(descriptors.clone(), files)?;
        let invalid = RelationRef::new(
            "invalid",
            scan_row_schema_with_parsed_columns(invalid_stats, partitions)?,
        );
        assert_result_error_with_message(
            txn.update_deletion_vectors_ref(descriptors, invalid),
            error,
        );
        let staged = &txn.staged_data_changes.dv_updates;
        assert_eq!(staged.len(), 1);
        assert_eq!(staged[0].1.id(), "files");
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
        let mut expected = vec![
            "addFields",
            "removeFields",
            "partitionValues",
            "clusteringProviderError",
            "fileActionUniqueness",
        ];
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
        if columns.is_empty() {
            expected.push("clusteringProviderError");
        }
        expected.push("fileActionUniqueness");
        assert_eq!(
            txn.file_action_checks()?
                .iter()
                .map(|check| check.name())
                .collect::<Vec<_>>(),
            expected
        );
        let source_schema = schema_ref! {
            ..(txn.add_files_schema().fields().filter(|field| field.name() != "stats")),
            nullable "stats": (txn.stats_schema()?),
        };
        txn.add_files_ref(RelationRef::new("adds", source_schema))?;
        if !columns.is_empty() {
            expected.push("clusteringStats");
        }
        let checks = txn.file_action_checks()?;
        assert_eq!(
            checks.iter().map(|check| check.name()).collect::<Vec<_>>(),
            expected
        );
        precommit::build_plan(
            &txn.staged_data_changes.add_files,
            &txn.staged_data_changes.remove_files,
            &checks,
            txn.stats_schema()?.as_ref(),
            None,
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
        let executor = SyncPlanExecutor::default();
        let adds = stage_rows(&executor, schema, [row])?;
        txn.add_files_ref(adds)?;

        // WHEN: the transaction validates its staged file actions.
        let result = txn.validate_file_actions(&executor, None);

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
                RelationRef::new(
                    "files",
                    scan_row_schema_with_parsed_columns(Some(txn.stats_schema()?), None)?,
                ),
            )?;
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
        let executor = SyncPlanExecutor::default();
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
    #[case::relation("relation", "relation")]
    #[case::commit_info("commit_info", "EngineData commit info")]
    fn preparation_errors_never_submit(
        #[case] failure: &str,
        #[case] expected: &str,
    ) -> Result<()> {
        // GIVEN: A transaction with an unavailable input relation or unsupported commit-info
        // format.
        let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default();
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
        match failure {
            "relation" => {
                let other_executor = SyncPlanExecutor::default();
                txn.add_files_ref(stage_rows(&other_executor, schema, [row])?)?;
            }
            "commit_info" => {
                let schema = schema_ref! { nullable "custom": STRING };
                let data = RecordBatch::new_empty(Arc::new(
                    schema
                        .as_ref()
                        .try_into_arrow()
                        .map_err(KernelError::from)?,
                ));
                txn.engine_commit_info = Some((Arc::new(ArrowEngineData::new(data)), schema));
            }
            _ => unreachable!(),
        }

        // WHEN: Commit preparation encounters the error.
        let error = txn.commit_declarative(&engine, &executor).unwrap_err();

        // THEN: The committer is never called and no commit file is created.
        assert!(error.to_string().contains(expected), "{error}");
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
