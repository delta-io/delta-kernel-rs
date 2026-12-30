mod precommit;
mod prepare;
#[cfg(test)]
mod test_utils;

use std::sync::Arc;
use std::time::{Duration, Instant};

use precommit::{
    AddFileFieldsCheck, AppendOnlyCheck, CheckList, ClusteringStatsCheck,
    DeletionVectorFieldsCheck, FileActionUniquenessCheck, NoClusteringProviderCheck,
    NumRecordsCheck, PartitionValuesCheck, RemoveFileFieldsCheck,
};
use prepare::CommitBatches;
use tracing::instrument;

use super::exec_mode::StagedDataChanges;
use super::{
    CommitResult, Declarative, NonfileCommitActions, PostCommitInputs, Transaction, UpdateTable,
    add_files_schema_with,
};
use crate::actions::deletion_vector::DeletionVectorDescriptor;
use crate::actions::{NUM_RECORDS, TIGHT_BOUNDS};
use crate::committer::{CommitMetadata, CommitResponse, Committer};
use crate::crc::FileStatsDelta;
use crate::expressions::{Expression, col, column_name, lit, null_lit};
use crate::metrics::events::TRANSACTION_COMMIT_SPAN;
use crate::plans::{PlanBuilder, PlanExecutor, PlanExecutorExt as _, RelationRef};
use crate::row_tracking::ROW_TRACKING_INITIAL_HIGH_WATER_MARK;
use crate::scan::data_skipping::stats_schema::schema_with_all_fields_nullable;
use crate::scan::log_replay::{
    BASE_ROW_ID_NAME, CLUSTERING_PROVIDER_NAME, DEFAULT_ROW_COMMIT_VERSION_NAME,
    PARTITION_VALUES_PARSED_NAME, STATS_NAME, STATS_PARSED_NAME, TAGS_NAME,
    scan_row_schema_with_parsed_columns,
};
#[cfg(doc)]
use crate::scan::scan_row_schema;
use crate::schema::{
    DataType, SchemaRef, SchemaStructPatchBuilder, StructField, StructType, ToSchema, schema_ref,
};
use crate::struct_patch::project_struct_preserving_nulls;
use crate::table_features::TableFeature;
use crate::transaction::actions::{build_dv_add_projection, build_remove_projection};
use crate::{Engine, KernelError, KernelResult, Result, version_as_i64};

/// Results of pre-commit validation used to prepare file actions and domain updates.
#[derive(Debug)]
struct ValidatedFileActions {
    dv_updates: Option<RelationRef>,
    num_dv_updates: u64,
    max_fresh_row_id: Option<i64>,
}

impl<S> Transaction<S, Declarative> {
    /// Consume the transaction and commit it to the table.
    ///
    /// See [`Transaction::commit`] for result semantics and validation requirements.
    /// The engine's plan executor runs plans against retained relations, which must remain valid
    /// for the duration of the transaction (see [`Declarative`]). The engine also reads the table
    /// metadata needed to prepare the commit.
    ///
    /// When available, the post-commit snapshot retains the committed log without updating CRC
    /// statistics.
    /// Metadata reads may replay the log when the snapshot cannot answer from cached state.
    /// Adaptive metadata and connector-supplied `EngineData` commit info are unsupported.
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
    pub fn commit_declarative(
        self,
        engine: &dyn Engine,
        committer: &dyn Committer,
    ) -> Result<CommitResult<S, Declarative>> {
        let executor = engine.require_plan_executor()?;
        let executor = executor.as_ref();
        let commit_start = Instant::now();

        // === Pre-commit validation ===
        self.validate_operation_compatibility()?;
        self.validate_commit()?;
        let dv_updates = self.prepare_dv_updates(executor)?;
        let validated = self.validate_file_actions(engine, executor, dv_updates)?;
        let num_dv_updates = validated.num_dv_updates;
        self.validate_removal_dependent_guards(num_dv_updates > 0)?;

        // === Action generation ===
        let nonfile = self.prepare_nonfile_actions(engine)?;
        let CommitBatches {
            actions,
            domain_metadata_changes: dm_changes,
        } = self.assemble_commit_batches(engine, executor, &nonfile, &validated)?;
        let NonfileCommitActions {
            commit_version,
            kernel_commit_info,
            protocol,
            metadata,
            ..
        } = nonfile;

        // === Commit ===
        let commit_metadata = self.create_commit_metadata(
            committer,
            commit_version,
            kernel_commit_info.in_commit_timestamp,
            protocol,
            metadata,
            dm_changes.clone(),
        )?;
        let prepare_duration = commit_start.elapsed();
        let (commit_response, committer_duration) =
            self.perform_commit(engine, committer, actions, commit_metadata);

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

    /// Checks the schema and stages a relation describing file additions.
    /// Each successful call retains another relation for the commit. Staging does not execute
    /// the relation or validate its rows. See [`Declarative`] for relation lifetime requirements.
    ///
    /// # Schemas
    ///
    /// The schema must match [`Transaction::add_files_schema`], including its rules for optional
    /// `tags` and `clusteringProvider` columns. [`Transaction::stats_schema`] must be a subset of
    /// the relation's `stats` schema. At each nesting level, required fields must match by
    /// physical name, type, nullability and metadata. Field order is ignored.
    ///
    /// All Add relations staged in a transaction must have identical schemas, including optional
    /// columns and the structure of `stats`. Each row's `partitionValues` keys must match the
    /// table's physical partition column names. Schema errors leave staged relations unchanged.
    ///
    /// # Row Tracking
    ///
    /// Staging rejects `baseRowId` and `defaultRowCommitVersion` when row tracking is unsupported
    /// or suspended. Otherwise, choose one assignment mode for all staged Adds, even if
    /// `delta.enableRowTracking` is false. Staging rejects schemas with only one tracking column.
    ///
    /// * Omit both columns for Kernel to assign fresh IDs and the committing version. Use this mode
    ///   only for new files.
    /// * Include both as nullable LONG columns to supply the assignments yourself. Commit requires
    ///   non-null, non-negative values for every file and writes them unchanged. For new files, use
    ///   the committing version and disjoint row ID ranges above the read snapshot's high-water
    ///   mark. Kernel advances the mark to cover the highest assigned ID. Blind appends require the
    ///   committing version on every Add.
    ///
    /// For a recommitted path, supply the original Add's tracking values and physical record
    /// count. This API cannot recommit a file whose active Add has a deletion vector. Staged
    /// Adds cannot carry the deletion vector, so replacing the active Add would expose deleted
    /// rows.
    ///
    /// Kernel checks each assignment against the high-water mark and committing version.
    /// Kernel also rejects overlaps between nonempty fresh ranges in the transaction. This
    /// check collects the path and two LONG values per nonempty fresh file in Kernel.
    ///
    /// The connector must verify the identity and original metadata of recommitted files.
    /// Kernel does not compare these Adds with the active files in the snapshot. If a connector
    /// supplies an older commit version for a new path, Kernel can accept duplicate row IDs.
    ///
    /// # Stats
    ///
    /// The commit serializes the full input statistics, including extra top-level fields such as
    /// `statsWithCollation`. Extra per-column statistics must use physical column names. Entries
    /// in `minValues` and `maxValues` must be valid bounds for the column or null. Entries in
    /// `nullCount` must be valid null counts for the column.
    pub fn stage_file_additions_ref(&mut self, add_metadata: RelationRef) -> KernelResult<()> {
        let actual = add_metadata.schema();
        let expected_stats = self.stats_schema()?;
        let input_stats = struct_column_schema(actual, STATS_NAME)?
            .ok_or_else(|| KernelError::schema("Unexpected staged schema: missing stats"))?;
        if !expected_stats.is_subset_of(&input_stats) {
            return Err(KernelError::schema(format!(
                "Unexpected staged schema: expected stats {expected_stats:?} \
                 to be a subset of {input_stats:?}"
            )));
        }

        let has_assigned_row_tracking = self.validate_row_tracking_fields(actual)?;
        let mut schema = add_files_schema_with(
            actual.contains(TAGS_NAME),
            actual.contains(CLUSTERING_PROVIDER_NAME),
        )
        .clone();
        if has_assigned_row_tracking {
            schema = super::with_row_tracking_cols(&schema)?;
        }
        let expected = SchemaStructPatchBuilder::new()
            .replace(STATS_NAME, StructField::nullable(STATS_NAME, input_stats))
            .build(&schema)?;
        validate_staged_schema(actual, &expected)?;

        // Commit assembly unions the staged relations before projecting the add actions.
        let adds = &mut self.staged_data_changes.add_files;
        if let Some(first) = adds.first()
            && first.schema() != actual
        {
            return Err(KernelError::schema(
                "Unexpected staged schema; all staged adds must have the same stats schema \
                 and optional columns (tags, clusteringProvider, baseRowId and \
                 defaultRowCommitVersion)",
            ));
        }
        if adds.is_empty() {
            self.staged_data_changes.connector_assigned_row_tracking = has_assigned_row_tracking;
        }
        adds.push(add_metadata);
        Ok(())
    }

    /// Returns whether the staged schema supplies a valid pair of row tracking fields.
    fn validate_row_tracking_fields(&self, schema: &StructType) -> KernelResult<bool> {
        let has_base = schema.contains(BASE_ROW_ID_NAME);
        if has_base != schema.contains(DEFAULT_ROW_COMMIT_VERSION_NAME) {
            return Err(KernelError::schema(
                "Staged adds must include both baseRowId and defaultRowCommitVersion or neither",
            ));
        }
        if has_base {
            let config = &self.effective_table_config;
            if !config.is_feature_supported(&TableFeature::RowTracking) {
                return Err(KernelError::invalid_transaction_state(
                    "Cannot stage baseRowId and defaultRowCommitVersion because the table \
                     protocol does not support row tracking",
                ));
            }
            if config.is_row_tracking_suspended() {
                return Err(KernelError::invalid_transaction_state(
                    "Cannot stage baseRowId and defaultRowCommitVersion while \
                     delta.rowTrackingSuspended is true",
                ));
            }
        }
        Ok(has_base)
    }

    /// Submits actions and returns the committer's response with its elapsed time.
    fn perform_commit(
        &self,
        engine: &dyn Engine,
        committer: &dyn Committer,
        actions: Vec<RelationRef>,
        commit_metadata: CommitMetadata,
    ) -> (KernelResult<CommitResponse>, Duration) {
        let committer_start = Instant::now();
        let commit_response =
            committer.commit_declarative(engine, Box::new(actions.into_iter()), commit_metadata);
        (commit_response, committer_start.elapsed())
    }

    fn compute_file_stats(
        &self,
        _executor: &dyn PlanExecutor,
    ) -> KernelResult<Option<FileStatsDelta>> {
        // TODO: Compute declarative file statistics for CRC updates and enable the report field
        // on the commit span.
        Ok(None)
    }

    /// Matches staged DV updates with their scan rows and builds a single relation containing the
    /// replacement Add + Remove pair.
    fn prepare_dv_updates(&self, executor: &dyn PlanExecutor) -> KernelResult<Option<RelationRef>> {
        let staged_dv_updates = &self.staged_data_changes.dv_updates;
        let Some((_, scan_rows)) = staged_dv_updates.first() else {
            return Ok(None);
        };
        let stats_schema = struct_column_schema(scan_rows.schema(), STATS_PARSED_NAME)?
            .ok_or_else(|| KernelError::schema("DV updates require structured stats_parsed"))?;

        // Nest the requested DV update under a named struct because InnerJoin requires disjoint
        // top-level columns.
        let descriptor = DeletionVectorDescriptor::schema_ref();
        let dv_update_schema = schema_ref! {
            not_null "dvUpdate": {
                nullable "path": STRING,
                nullable "deletionVector": (schema_with_all_fields_nullable(descriptor)),
            },
        };
        let dv_descriptor = project_struct_preserving_nulls(["deletionVector"], descriptor);
        let dv_update_row = Arc::new(Expression::struct_from([Expression::struct_from([
            col!("path"),
            dv_descriptor.clone(),
        ])]));

        // Build projections from joined DV updates to the Add/Remove schema used by pre-commit.
        let schema = precommit::precommit_input_schema(&stats_schema)?;
        let stats = project_struct_preserving_nulls([STATS_PARSED_NAME], &stats_schema);
        // Even a newly introduced DV must have a `replacedDv` struct because pre-commit checks
        // rely on its presence.
        let replaced_dv = Expression::struct_from(
            descriptor
                .field_names()
                .map(|name| Expression::column(["deletionVector", name])),
        );
        let new_dv = col!("dvUpdate.deletionVector");
        let add = Arc::new(Expression::struct_from([
            build_dv_add_projection(self.data_change, new_dv.clone(), stats.clone()),
            null_lit(
                schema
                    .field_at(&column_name!("remove"))?
                    .data_type()
                    .clone(),
            ),
            col!("path"),
            new_dv,
            replaced_dv.clone(),
        ]));
        let remove = Arc::new(Expression::struct_from([
            null_lit(schema.field_at(&column_name!("add"))?.data_type().clone()),
            build_remove_projection(
                lit(self.commit_timestamp),
                lit(self.data_change),
                stats,
                dv_descriptor.clone(),
            ),
            col!("path"),
            dv_descriptor,
            replaced_dv,
        ]));

        // Build the final InnerJoin + Project plan.
        let mut adds_removes = Vec::new();
        for (dv_updates, scan_rows) in staged_dv_updates {
            let dv_updates = PlanBuilder::relation_source(dv_updates.clone())
                .project(dv_update_row.clone(), dv_update_schema.clone())?;
            let matched = PlanBuilder::relation_source(scan_rows.clone()).inner_join(
                dv_updates,
                [column_name!("path")],
                [column_name!("dvUpdate.path")],
            )?;
            adds_removes.push(matched.clone().project(add.clone(), schema.clone())?);
            adds_removes.push(matched.project(remove.clone(), schema.clone())?);
        }
        let plan = PlanBuilder::union_all(adds_removes)?.build()?;
        Ok(Some(executor.execute_and_retain("dv_updates", plan)?))
    }

    /// Runs the shared pre-commit checks, then checks connector-assigned fresh ranges for
    /// overlaps and retains their highest row ID for action preparation.
    fn validate_file_actions(
        &self,
        engine: &dyn Engine,
        executor: &dyn PlanExecutor,
        dv_updates: Option<RelationRef>,
    ) -> KernelResult<ValidatedFileActions> {
        // TODO(#4632): Add a pre-commit check that compares the number of staged DV requests with
        // the number of matched updates and rejects missing scan files.
        let checks = self.file_action_checks(engine)?;
        let plan = precommit::build_plan(
            &self.staged_data_changes.add_files,
            &self.staged_data_changes.remove_files,
            &checks,
            self.stats_schema()?.as_ref(),
            dv_updates.as_ref(),
        )?;
        let result: precommit::CheckResults = executor.execute_plan_into(plan)?;
        let num_dv_updates = result.num_dv_updates();
        precommit::validate_result(result, &checks)?;
        let max_fresh_row_id = if self.staged_data_changes.connector_assigned_row_tracking {
            precommit::validate_fresh_ranges(
                executor,
                &self.staged_data_changes.add_files,
                version_as_i64(self.get_commit_version())?,
            )?
        } else {
            None
        };
        Ok(ValidatedFileActions {
            dv_updates,
            num_dv_updates: num_dv_updates?,
            max_fresh_row_id,
        })
    }

    /// Selects which pre-commit check should be run (based on the effective table configuration
    /// and transaction intent.)
    fn file_action_checks(&self, engine: &dyn Engine) -> KernelResult<CheckList> {
        let mut checks: CheckList = vec![
            Box::new(AddFileFieldsCheck),
            Box::new(RemoveFileFieldsCheck),
        ];
        if self.staged_data_changes.has_removes()
            && self
                .effective_table_config
                .is_feature_enabled(&TableFeature::RowTracking)
        {
            checks.push(Box::new(precommit::RemoveRowTrackingCheck));
        }
        checks.push(Box::new(PartitionValuesCheck::new(
            self.effective_table_config.physical_partition_columns(),
        )?));
        checks.push(Box::new(DeletionVectorFieldsCheck));

        if !self.skip_dedup_validation {
            checks.push(Box::new(FileActionUniquenessCheck));
        }

        if !self
            .effective_table_config
            .is_feature_supported(&TableFeature::ClusteredTable)
        {
            checks.push(Box::new(NoClusteringProviderCheck));
        }

        if self.data_change
            && self
                .effective_table_config
                .is_feature_enabled(&TableFeature::AppendOnly)
        {
            checks.push(Box::new(AppendOnlyCheck));
        }

        let require_row_tracking_metadata = self
            .effective_table_config
            .should_assign_fresh_row_tracking_metadata();
        // TODO(#4391): Require file-level statistics for clustered tables even without keys.
        let include_adds = self.effective_table_config.requires_stats_num_records()
            || require_row_tracking_metadata;
        let include_dvs = !self.staged_data_changes.dv_updates.is_empty();
        if include_adds || include_dvs {
            checks.push(Box::new(NumRecordsCheck {
                include_adds,
                include_dvs,
            }));
        }
        if self.staged_data_changes.connector_assigned_row_tracking {
            let watermark = self
                .read_row_tracking_high_water_mark(engine)?
                .unwrap_or(ROW_TRACKING_INITIAL_HIGH_WATER_MARK)
                .max(ROW_TRACKING_INITIAL_HIGH_WATER_MARK);
            checks.push(Box::new(precommit::AddRowTrackingCheck {
                commit_version: version_as_i64(self.get_commit_version())?,
                blind_append: self.is_blind_append,
                watermark,
            }));
        }
        if include_dvs {
            checks.push(Box::new(precommit::ComputeNumDvUpdates));
            if require_row_tracking_metadata {
                checks.push(Box::new(precommit::DvRowTrackingCheck));
            }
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
    /// Checks the schema and stages a relation describing file removals.
    /// Each successful call retains another relation for the commit. The data files remain in
    /// storage after removal from the table.
    ///
    /// The schema for `remove_metadata` must equal [`scan_row_schema`], optionally extended with
    /// nullable `stats_parsed` and `partitionValues_parsed` structs emitted by the scan. Their
    /// struct schemas depend on the scan options. Field order is ignored, including within nested
    /// structs. Schema errors leave the staged relations unchanged.
    /// The relation must contain only the rows selected for removal. Staging does not execute
    /// the relation or validate its rows. See [`Declarative`] for relation lifetime requirements.
    /// When row tracking is enabled, commit requires non-null, non-negative `baseRowId` and
    /// `defaultRowCommitVersion` in each row's `fileConstantValues`.
    pub fn stage_file_removals_ref(&mut self, remove_metadata: RelationRef) -> KernelResult<()> {
        let actual = remove_metadata.schema();
        let expected = scan_row_schema_with_parsed_columns(
            true,
            struct_column_schema(actual, STATS_PARSED_NAME)?,
            struct_column_schema(actual, PARTITION_VALUES_PARSED_NAME)?,
        )?;
        validate_staged_schema(actual, &expected)?;
        self.staged_data_changes.remove_files.push(remove_metadata);
        Ok(())
    }

    /// Stages a pair of relations describing deletion vector updates.
    ///
    /// This method can be called multiple times to update deletion vectors for different sets of
    /// files. It stages relations to match by file path and generate remove/add actions at commit.
    /// Staging requires an existing table with deletion vectors enabled. The caller must supply
    /// unique file paths within each input relation and use the same structured stats schema
    /// across DV staging calls. Only paths present in both relations in the same
    /// call produce updates.
    /// The replacement Add sets `stats.tightBounds` to false.
    /// Staging does not execute the relations or validate their rows. Errors leave previously
    /// staged relations unchanged.
    ///
    /// # Arguments
    ///
    /// * `new_dv_descriptors` - A relation with a string `path` column and a `deletionVector`
    ///   column containing a non-null replacement [`DeletionVectorDescriptor`] for each file. The
    ///   replacement DV must include all previously deleted rows. Encode the descriptor path
    ///   according to its storage type.
    /// * `existing_data_files` - Selected [scan metadata](crate::scan::Scan::scan_metadata) rows
    ///   covering every requested path. When the protocol supports row tracking and tracking is not
    ///   suspended, preserve the file's non-negative `baseRowId` and `defaultRowCommitVersion` in
    ///   `fileConstantValues`, even if `delta.enableRowTracking` is false. Supply the physical row
    ///   count in `stats_parsed.numRecords` (LONG) and, if present, a BOOLEAN `tightBounds`. The
    ///   scan stats schema is independent of the schema for newly staged Adds. Request [all indexed
    ///   stats](crate::scan::StatsOptions::all_struct) and [include any additional clustering
    ///   columns](crate::scan::StatsOptions::all_struct_with_extra_indexed). Both actions serialize
    ///   only `stats_parsed`, including additional fields at any struct level. Fields present only
    ///   in the JSON `stats` are lost. The JSON `stats` and `partitionValues_parsed` columns are
    ///   optional.
    ///
    /// See [`Declarative`] for the lifetime requirements of both relations.
    pub fn stage_deletion_vector_updates_ref(
        &mut self,
        new_dv_descriptors: RelationRef,
        existing_data_files: RelationRef,
    ) -> KernelResult<()> {
        self.ensure_deletion_vectors_enabled()?;
        let actual = existing_data_files.schema();
        // TODO(#4630): Structured scans should emit file-level stats even with no indexed columns.
        let stats = struct_column_schema(actual, STATS_PARSED_NAME)?
            .ok_or_else(|| KernelError::schema("DV updates require structured stats_parsed"))?;
        if stats.field(NUM_RECORDS).map(StructField::data_type) != Some(&DataType::LONG) {
            return Err(KernelError::schema(
                "DV updates require LONG stats_parsed.numRecords",
            ));
        }
        if stats
            .field(TIGHT_BOUNDS)
            .is_some_and(|field| field.data_type() != &DataType::BOOLEAN)
        {
            return Err(KernelError::schema(
                "DV updates require BOOLEAN stats_parsed.tightBounds",
            ));
        }
        let expected = scan_row_schema_with_parsed_columns(
            actual.contains(STATS_NAME),
            Some(stats),
            struct_column_schema(actual, PARTITION_VALUES_PARSED_NAME)?,
        )?;
        validate_staged_schema(actual, &expected)?;
        if let Some((_, first)) = self.staged_data_changes.dv_updates.first()
            && first.schema().field(STATS_PARSED_NAME) != actual.field(STATS_PARSED_NAME)
        {
            return Err(KernelError::schema(
                "All DV updates must use the same stats_parsed schema",
            ));
        }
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

fn struct_column_schema(schema: &StructType, name: &str) -> KernelResult<Option<SchemaRef>> {
    schema
        .field(name)
        .map(|field| match field.data_type() {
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

    use super::*;
    use crate::Result;
    use crate::actions::deletion_vector::DeletionVectorDescriptor;
    use crate::arrow::array::RecordBatch;
    use crate::committer::FileSystemCommitter;
    use crate::engine::DelegatingEngine;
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
    use crate::transaction::test_fixtures::FailingCommitter;
    use crate::unit_test_utils::{assert_result_error_with_message, load_test_table};

    const EXACT_MISMATCH: Option<&str> = Some("Unexpected staged schema; expected StructType");
    const NOT_SUBSET: Option<&str> = Some("to be a subset of");

    #[rstest]
    #[case::add_schema(true, SchemaStructPatchBuilder::new(), None)]
    #[case::remove_schema(false, SchemaStructPatchBuilder::new(), None)]
    #[case::add_without_optional_columns(true,
        SchemaStructPatchBuilder::new().drop(TAGS_NAME).drop(CLUSTERING_PROVIDER_NAME), None)]
    #[case::add_with_only_tags(true,
        SchemaStructPatchBuilder::new().drop(CLUSTERING_PROVIDER_NAME), None)]
    #[case::add_with_only_clustering_provider(true,
        SchemaStructPatchBuilder::new().drop(TAGS_NAME), None)]
    #[case::add_with_base(true, SchemaStructPatchBuilder::new()
        .append(StructField::nullable(BASE_ROW_ID_NAME, DataType::LONG)),
        Some("must include both"))]
    #[case::add_with_version(true, SchemaStructPatchBuilder::new()
        .append(StructField::nullable(DEFAULT_ROW_COMMIT_VERSION_NAME, DataType::LONG)),
        Some("must include both"))]
    #[case::add_with_tracking(true, SchemaStructPatchBuilder::new()
        .append(StructField::nullable(BASE_ROW_ID_NAME, DataType::LONG))
        .append(StructField::nullable(DEFAULT_ROW_COMMIT_VERSION_NAME, DataType::LONG)), None)]
    #[case::add_wrong_base_type(true, SchemaStructPatchBuilder::new()
        .append(StructField::nullable(DEFAULT_ROW_COMMIT_VERSION_NAME, DataType::LONG))
        .append(StructField::nullable(BASE_ROW_ID_NAME, DataType::INTEGER)), EXACT_MISMATCH)]
    #[case::add_nonnullable_version(true, SchemaStructPatchBuilder::new()
        .append(StructField::nullable(BASE_ROW_ID_NAME, DataType::LONG))
        .append(StructField::not_null(DEFAULT_ROW_COMMIT_VERSION_NAME, DataType::LONG)),
        EXACT_MISMATCH)]
    #[case::add_reordered(true, SchemaStructPatchBuilder::new()
        .drop("path").append(StructField::not_null("path", DataType::STRING)), None)]
    #[case::remove_reordered(false, SchemaStructPatchBuilder::new()
        .drop("path").append(StructField::nullable("path", DataType::STRING)), None)]
    #[case::add_reordered_stats(true, SchemaStructPatchBuilder::new()
        .drop_at(["stats"], "numRecords")
        .append_at(["stats"], StructField::nullable("numRecords", DataType::LONG)), None)]
    #[case::remove_reordered_nested_fields(false, SchemaStructPatchBuilder::new()
        .drop_at(["fileConstantValues"], "baseRowId")
        .append_at(["fileConstantValues"], StructField::nullable("baseRowId", DataType::LONG)),
        None)]
    #[case::remove_with_parsed_stats(false, SchemaStructPatchBuilder::new()
        .append(StructField::nullable(STATS_PARSED_NAME,
            schema_ref! { nullable "numRecords": LONG })), None)]
    #[case::remove_with_parsed_partitions(false, SchemaStructPatchBuilder::new()
        .append(StructField::nullable(PARTITION_VALUES_PARSED_NAME,
            schema_ref! { nullable "part": INTEGER })), None)]
    #[case::remove_with_both_parsed_columns(false, SchemaStructPatchBuilder::new()
        .append(StructField::nullable(STATS_PARSED_NAME,
            schema_ref! { nullable "numRecords": LONG }))
        .append(StructField::nullable(PARTITION_VALUES_PARSED_NAME,
            schema_ref! { nullable "part": INTEGER })), None)]
    #[case::remove_nonstruct_parsed_stats(false, SchemaStructPatchBuilder::new()
        .append(StructField::nullable(STATS_PARSED_NAME, DataType::STRING)),
        Some("expected stats_parsed to be a struct"))]
    #[case::remove_nonstruct_parsed_partitions(false, SchemaStructPatchBuilder::new()
        .append(StructField::nullable(PARTITION_VALUES_PARSED_NAME, DataType::STRING)),
        Some("expected partitionValues_parsed to be a struct"))]
    #[case::remove_nonnullable_parsed_stats(false, SchemaStructPatchBuilder::new()
        .append(StructField::not_null(STATS_PARSED_NAME,
            schema_ref! { nullable "numRecords": LONG })), EXACT_MISMATCH)]
    #[case::remove_nonnullable_parsed_partitions(false, SchemaStructPatchBuilder::new()
        .append(StructField::not_null(PARTITION_VALUES_PARSED_NAME,
            schema_ref! { nullable "part": INTEGER })), EXACT_MISMATCH)]
    #[case::remove_parsed_stats_metadata(false, SchemaStructPatchBuilder::new()
        .append(StructField::nullable(STATS_PARSED_NAME,
            schema_ref! { nullable "numRecords": LONG }).with_metadata([("test", "value")])),
        EXACT_MISMATCH)]
    #[case::remove_parsed_partitions_metadata(false, SchemaStructPatchBuilder::new()
        .append(StructField::nullable(PARTITION_VALUES_PARSED_NAME,
            schema_ref! { nullable "part": INTEGER }).with_metadata([("test", "value")])),
        EXACT_MISMATCH)]
    #[case::remove_parsed_stats_with_missing_path(false, SchemaStructPatchBuilder::new()
        .drop("path").append(StructField::nullable(STATS_PARSED_NAME,
            schema_ref! { nullable "numRecords": LONG })), EXACT_MISMATCH)]
    #[case::add_reordered_with_extra_column(true, SchemaStructPatchBuilder::new()
        .drop("path").append(StructField::not_null("path", DataType::STRING))
        .prepend(StructField::nullable("extra", DataType::BOOLEAN)), EXACT_MISMATCH)]
    #[case::remove_reordered_with_extra_column(false, SchemaStructPatchBuilder::new()
        .drop("path").append(StructField::nullable("path", DataType::STRING))
        .prepend(StructField::nullable("extra", DataType::BOOLEAN)), EXACT_MISMATCH)]
    #[case::add_nullable_path(true, SchemaStructPatchBuilder::new()
        .replace("path", StructField::nullable("path", DataType::STRING)), EXACT_MISMATCH)]
    #[case::remove_nonnullable_size(false, SchemaStructPatchBuilder::new()
        .replace("size", StructField::not_null("size", DataType::LONG)), EXACT_MISMATCH)]
    #[case::add_nonnullable_map_values(true, SchemaStructPatchBuilder::new().replace(
        "partitionValues", StructField::not_null("partitionValues", MapType::new(
            DataType::STRING, DataType::STRING, false))), EXACT_MISMATCH)]
    #[case::add_field_metadata(true, SchemaStructPatchBuilder::new().replace(
        "path", StructField::not_null("path", DataType::STRING)
            .with_metadata([("test", "value")])), EXACT_MISMATCH)]
    #[case::remove_field_metadata(false, SchemaStructPatchBuilder::new().replace(
        "size", StructField::nullable("size", DataType::LONG)
            .with_metadata([("test", "value")])), EXACT_MISMATCH)]
    #[case::add_extra_stats(true, SchemaStructPatchBuilder::new()
        .append_at(["stats"], StructField::nullable("extra", DataType::BOOLEAN)), None)]
    #[case::add_extra_bounds(true, SchemaStructPatchBuilder::new()
        .append_at(["stats", "minValues"], StructField::nullable("flag", DataType::BOOLEAN))
        .append_at(["stats", "maxValues"], StructField::nullable("flag", DataType::BOOLEAN)), None)]
    #[case::add_extra_bound_instead_of_required_bound(true, SchemaStructPatchBuilder::new()
        .drop_at(["stats", "minValues"], "physical.id")
        .append_at(["stats", "minValues"], StructField::nullable("other", DataType::LONG)),
        NOT_SUBSET)]
    #[case::add_nested_stats_metadata(true, SchemaStructPatchBuilder::new()
        .replace_at(["stats"], "minValues", StructField::nullable(
            "minValues", schema_ref! { nullable "physical.id": LONG }
        ).with_metadata([("test", "value")])), NOT_SUBSET)]
    #[case::add_nonnullable_nested_stats(true, SchemaStructPatchBuilder::new()
        .replace_at(["stats"], "minValues", StructField::not_null(
            "minValues", schema_ref! { nullable "physical.id": LONG }
        )), NOT_SUBSET)]
    #[case::add_nonnullable_stats_count(true, SchemaStructPatchBuilder::new().replace_at(
        ["stats"], "numRecords", StructField::not_null("numRecords", DataType::LONG)), NOT_SUBSET)]
    #[case::add_missing_path(true, SchemaStructPatchBuilder::new().drop("path"), EXACT_MISMATCH)]
    #[case::add_missing_partitions(true, SchemaStructPatchBuilder::new().drop("partitionValues"),
        EXACT_MISMATCH)]
    #[case::add_missing_stats(true, SchemaStructPatchBuilder::new().drop("stats"),
        Some("missing stats"))]
    #[case::add_missing_record_count(true,
        SchemaStructPatchBuilder::new().drop_at(["stats"], "numRecords"), NOT_SUBSET)]
    #[case::add_missing_column_stats(true,
        SchemaStructPatchBuilder::new().drop_at(["stats", "minValues"], "physical.id"),
        NOT_SUBSET)]
    #[case::add_wrong_size_type(true, SchemaStructPatchBuilder::new()
        .replace("size", StructField::nullable("size", DataType::INTEGER)), EXACT_MISMATCH)]
    #[case::add_json_stats(true, SchemaStructPatchBuilder::new()
        .replace("stats", StructField::nullable("stats", DataType::STRING)),
        Some("expected stats to be a struct"))]
    #[case::add_wrong_record_count_type(true, SchemaStructPatchBuilder::new().replace_at(
        ["stats"], "numRecords", StructField::nullable("numRecords", DataType::STRING)),
        NOT_SUBSET)]
    #[case::add_wrong_column_stats_type(true, SchemaStructPatchBuilder::new().replace_at(
        ["stats", "minValues"], "physical.id",
        StructField::nullable("physical.id", DataType::INTEGER)),
        NOT_SUBSET)]
    #[case::add_wrong_partition_key_type(true, SchemaStructPatchBuilder::new().replace(
        "partitionValues", StructField::nullable("partitionValues", MapType::new(
            DataType::INTEGER, DataType::STRING, true))), EXACT_MISMATCH)]
    #[case::add_wrong_tags_type(true, SchemaStructPatchBuilder::new().replace(
        "tags", StructField::nullable("tags",
            MapType::new(DataType::STRING, DataType::LONG, true))),
        EXACT_MISMATCH)]
    #[case::add_wrong_clustering_provider_type(true, SchemaStructPatchBuilder::new()
        .replace("clusteringProvider", StructField::nullable("clusteringProvider", DataType::LONG)),
        EXACT_MISMATCH)]
    #[case::remove_missing_path(false, SchemaStructPatchBuilder::new().drop("path"),
        EXACT_MISMATCH)]
    #[case::remove_missing_nullable_column(false, SchemaStructPatchBuilder::new().drop("stats"),
        EXACT_MISMATCH)]
    #[case::remove_missing_nested_field(false,
        SchemaStructPatchBuilder::new().drop_at(["fileConstantValues"], "partitionValues"),
        EXACT_MISMATCH)]
    #[case::remove_wrong_stats_type(false, SchemaStructPatchBuilder::new()
        .replace("stats", StructField::nullable("stats", DataType::LONG)), EXACT_MISMATCH)]
    #[case::remove_wrong_row_id_type(false, SchemaStructPatchBuilder::new().replace_at(
        ["fileConstantValues"], "baseRowId", StructField::nullable("baseRowId", DataType::STRING)),
        EXACT_MISMATCH)]
    #[case::remove_wrong_deletion_vector_type(false, SchemaStructPatchBuilder::new().replace_at(
        ["deletionVector"], "storageType", StructField::nullable("storageType", DataType::LONG)),
        EXACT_MISMATCH)]
    fn validates_relation_schema_before_staging(
        #[case] is_add: bool,
        #[case] patch: SchemaStructPatchBuilder,
        #[case] expected_error: Option<&str>,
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
        .with_table_properties([("delta.feature.rowTracking", "supported")])
        .build(&engine)?
        .commit(&engine, &FileSystemCommitter)?
        .unwrap_post_commit_snapshot();
        let mut txn = snapshot
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .with_execution_mode::<Declarative>()
            .build(&engine)?;
        let schema = if is_add {
            Arc::new(
                SchemaStructPatchBuilder::new()
                    .replace("stats", StructField::nullable("stats", txn.stats_schema()?))
                    .build(add_files_schema_with(true, true))?,
            )
        } else {
            scan_row_schema()
        };
        if expected_error.is_some() {
            let existing = RelationRef::new("existing", schema.clone());
            if is_add {
                txn.stage_file_additions_ref(existing)?;
            } else {
                txn.stage_file_removals_ref(existing)?;
            }
        }

        // WHEN: The ref is submitted without being materialized by an executor.
        let candidate = RelationRef::new("candidate", patch.build(&schema)?);
        let result = if is_add {
            txn.stage_file_additions_ref(candidate)
        } else {
            txn.stage_file_removals_ref(candidate)
        };

        // THEN: Valid schemas are accepted and rejected refs leave the existing staging unchanged.
        let expected_id = if let Some(message) = expected_error {
            assert_result_error_with_message(result, message);
            "existing"
        } else {
            result?;
            "candidate"
        };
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
        assert_eq!(staged[0].id(), expected_id);
        assert!(other.is_empty());
        Ok(())
    }

    #[rstest]
    #[case::different_stats(SchemaStructPatchBuilder::new()
        .drop_at([STATS_NAME], "extra")
        .append_at([STATS_NAME], StructField::nullable("other", DataType::LONG)))]
    #[case::extra_tracking(SchemaStructPatchBuilder::new()
        .append(StructField::nullable(BASE_ROW_ID_NAME, DataType::LONG))
        .append(StructField::nullable(DEFAULT_ROW_COMMIT_VERSION_NAME, DataType::LONG)))]
    #[case::missing_tags(SchemaStructPatchBuilder::new().drop(TAGS_NAME))]
    #[case::missing_clustering_provider(
        SchemaStructPatchBuilder::new().drop(CLUSTERING_PROVIDER_NAME))]
    fn staged_adds_must_share_the_same_schema(
        #[case] patch: SchemaStructPatchBuilder,
        #[values(false, true)] row_tracking: bool,
    ) -> Result<()> {
        // GIVEN: The first add includes tags, clusteringProvider, and an extra statistic.
        let engine = SyncEngine::in_memory();
        let mut txn = create_table(
            "memory:///t",
            schema_ref! { nullable "id": LONG },
            "test-engine",
            true,
        )
        .with_table_properties([
            ("delta.feature.rowTracking", "supported".to_owned()),
            ("delta.enableRowTracking", row_tracking.to_string()),
        ])
        .with_execution_mode::<Declarative>()
        .build(&engine)?;
        let first = schema_ref! {
            ..(add_files_schema_with(true, true).fields().filter(|f| f.name() != STATS_NAME)),
            nullable "stats": { ..(txn.stats_schema()?.fields()), nullable "extra": LONG },
        };
        let other = patch.build(&first)?;
        txn.stage_file_additions_ref(RelationRef::new("first", first.clone()))?;

        // WHEN: The second schema is valid in isolation but differs from the first.
        assert_result_error_with_message(
            txn.stage_file_additions_ref(RelationRef::new("other", other)),
            "all staged adds must have the same stats schema and optional columns",
        );

        // THEN: Rejection preserves the first relation and its assignment mode.
        assert!(!txn.staged_data_changes.connector_assigned_row_tracking);
        let staged = &txn.staged_data_changes.add_files;
        assert_eq!(staged.len(), 1);
        assert_eq!(staged[0].id(), "first");
        let reordered = SchemaStructPatchBuilder::new()
            .drop_at([STATS_NAME], "extra")
            .prepend_at([STATS_NAME], StructField::nullable("extra", DataType::LONG))
            .build(&first)?;
        txn.stage_file_additions_ref(RelationRef::new("reordered", reordered))?;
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
            .build(engine.as_ref())?;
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
            txn.stage_file_removals_ref(executor.create_ref(
                "removes",
                Arc::new(schema),
                batch,
            )?)?;
            batch_count += 1;
        }

        // THEN: Every batch is accepted with the parsed schemas selected by the scan.
        assert!(batch_count > 0);
        assert_eq!(txn.staged_data_changes.remove_files.len(), batch_count);
        Ok(())
    }

    #[test]
    fn dv_updates_require_a_read_snapshot() -> Result<()> {
        // GIVEN: a DV-enabled update transaction without a read snapshot.
        let (engine, snapshot, _dir) = load_test_table("table-with-dv-small")?;
        let mut txn = snapshot
            .update_table(UpdateTableOperation::Update, "test-engine", true)
            .with_execution_mode::<Declarative>()
            .build(engine.as_ref())?;
        txn.read_snapshot_opt = None;
        // WHEN: staging checks DV eligibility.
        let result = txn.ensure_deletion_vectors_enabled();
        // THEN: only existing tables are eligible.
        assert_result_error_with_message(result, "require an existing table");
        Ok(())
    }

    #[rstest]
    #[case::json_only(SchemaStructPatchBuilder::new().drop(STATS_PARSED_NAME),
        "require structured stats_parsed")]
    #[case::missing_count(SchemaStructPatchBuilder::new().drop_at([STATS_PARSED_NAME], "numRecords"),
        "require LONG stats_parsed.numRecords")]
    #[case::wrong_bounds(SchemaStructPatchBuilder::new().replace_at([STATS_PARSED_NAME], "tightBounds",
        StructField::nullable("tightBounds", DataType::STRING)), "require BOOLEAN stats_parsed.tightBounds")]
    #[case::wrong_count(SchemaStructPatchBuilder::new().replace_at([STATS_PARSED_NAME], "numRecords",
        StructField::nullable("numRecords", DataType::STRING)), "require LONG stats_parsed.numRecords")]
    #[case::different_extensions(SchemaStructPatchBuilder::new().append_at([STATS_PARSED_NAME],
        StructField::nullable("extension", DataType::LONG)), "same stats_parsed schema")]
    fn rejects_invalid_dv_scan_schema_before_staging(
        #[case] patch: SchemaStructPatchBuilder,
        #[case] error: &str,
    ) -> Result<()> {
        // GIVEN: an existing DV-enabled table and one valid staged update.
        let (engine, snapshot, _tempdir) = load_test_table("table-with-dv-small")?;
        let mut txn = snapshot
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .with_execution_mode::<Declarative>()
            .build(engine.as_ref())?;
        let descriptors = RelationRef::new(
            "dvs",
            schema_ref! {
                nullable "path": STRING,
                nullable "deletionVector": (DeletionVectorDescriptor::to_schema()),
            },
        );
        let schema = scan_row_schema_with_parsed_columns(
            true,
            Some(txn.stats_schema()?),
            Some(schema_ref! { nullable "part": STRING }),
        )?;
        let invalid = RelationRef::new("invalid", Arc::new(patch.build(&schema)?));
        txn.stage_deletion_vector_updates_ref(
            descriptors.clone(),
            RelationRef::new("files", schema),
        )?;
        // WHEN: another staging call supplies an incompatible scan schema.
        let result = txn.stage_deletion_vector_updates_ref(descriptors, invalid);
        // THEN: the first update is still the only staged update.
        assert_result_error_with_message(result, error);
        let staged = &txn.staged_data_changes.dv_updates;
        assert_eq!(staged.len(), 1);
        assert_eq!(staged[0].1.id(), "files");
        Ok(())
    }

    #[rstest]
    fn selects_checks_for_staged_dv_updates(
        #[values(false, true)] row_tracking: bool,
    ) -> Result<()> {
        // GIVEN: an existing DV-enabled table with or without row tracking.
        let dir = tempfile::tempdir().map_err(KernelError::from)?;
        let engine = SyncEngine::new();
        let snapshot = create_table(
            dir.path().to_string_lossy(),
            schema_ref! { nullable "id": LONG },
            "test-engine",
            true,
        )
        .with_table_properties([
            ("delta.enableDeletionVectors", "true"),
            (
                "delta.enableRowTracking",
                if row_tracking { "true" } else { "false" },
            ),
        ])
        .build(&engine)?
        .commit(&engine, &FileSystemCommitter)?
        .unwrap_post_commit_snapshot();
        let mut txn = snapshot
            .update_table(UpdateTableOperation::Update, "test-engine", true)
            .with_execution_mode::<Declarative>()
            .build(&engine)?;
        let scan = scan_row_schema_with_parsed_columns(true, Some(txn.stats_schema()?), None)?;
        let descriptors = schema_ref! {
            nullable "path": STRING,
            nullable "deletionVector": (DeletionVectorDescriptor::to_schema()),
        };
        // WHEN: a DV update is staged before selecting the checks.
        txn.stage_deletion_vector_updates_ref(
            RelationRef::new("requests", descriptors),
            RelationRef::new("files", scan),
        )?;
        let checks = txn.file_action_checks(&engine)?;
        let names: Vec<_> = checks.iter().map(|check| check.name()).collect();
        // THEN: every update requires a record count, and only row-tracked tables require row IDs.
        assert!(names.contains(&"numRecords"));
        assert!(names.contains(&"numDvUpdates"));
        assert_eq!(names.contains(&"dvRowTracking"), row_tracking);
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
        #[values(false, true)] skip_dedup: bool,
    ) -> Result<()> {
        let engine = SyncEngine::new();
        let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
        let builder = create_table(
            tempdir.path().to_string_lossy(),
            schema_ref! { nullable "id": LONG },
            "test-engine",
            data_change,
        )
        .with_table_properties(properties.iter().copied())
        .with_table_properties([("delta.appendOnly", append_only.to_string())])
        .with_execution_mode::<Declarative>();
        let builder = if skip_dedup {
            builder.without_dedup_validation()
        } else {
            builder
        };
        let txn = builder.build(&engine)?;
        let checks = txn.file_action_checks(&engine)?;
        let mut expected = vec![
            "addFields",
            "removeFields",
            "partitionValues",
            "deletionVectorFields",
        ];
        if !skip_dedup {
            expected.push("fileActionUniqueness");
        }
        expected.push("noClusteringProvider");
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
        let engine = SyncEngine::new();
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
        .build(&engine)?;
        let mut expected = vec![
            "addFields",
            "removeFields",
            "partitionValues",
            "deletionVectorFields",
            "fileActionUniqueness",
        ];
        if columns.is_empty() {
            expected.push("noClusteringProvider");
        } else {
            expected.push("clusteringStats");
        }
        let checks = txn.file_action_checks(&engine)?;
        assert_eq!(
            checks.iter().map(|check| check.name()).collect::<Vec<_>>(),
            expected
        );
        let source_schema = schema_ref! {
            ..(txn.add_files_schema().fields().filter(|field| field.name() != "stats")),
            nullable "stats": (txn.stats_schema()?),
        };
        txn.stage_file_additions_ref(RelationRef::new("adds", source_schema))?;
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
        let engine = SyncEngine::new();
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
        .build(&engine)?;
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
        txn.stage_file_additions_ref(adds)?;

        // WHEN: the transaction validates its staged file actions.
        let result = txn.validate_file_actions(&engine, &executor, None);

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
    #[case::absent(false, None)]
    #[case::null(true, None)]
    #[case::set(true, Some("custom"))]
    fn clustering_provider_requires_table_feature(
        #[case] has_column: bool,
        #[case] provider: Option<&str>,
        #[values(false, true)] clustered: bool,
    ) -> Result<()> {
        // GIVEN: a table and a staged add with an absent, NULL, or set clusteringProvider.
        let engine = SyncEngine::new();
        let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
        let layout = if clustered {
            DataLayout::clustered(["id"])
        } else {
            DataLayout::None
        };
        let mut txn = create_table(
            tempdir.path().to_string_lossy(),
            schema_ref! { nullable "id": LONG },
            "test-engine",
            true,
        )
        .with_data_layout(layout)
        .with_execution_mode::<Declarative>()
        .build(&engine)?;
        let schema = Arc::new(
            SchemaStructPatchBuilder::new()
                .replace("stats", StructField::nullable("stats", txn.stats_schema()?))
                .build(add_files_schema_with(false, has_column))?,
        );
        let stats = clustered.then(|| {
            json!({
                "numRecords": 3,
                "nullCount": {"id": 0},
                "minValues": {"id": 1},
                "maxValues": {"id": 2},
            })
        });
        let mut row = json!({
            "path": "file",
            "partitionValues": {},
            "size": 1,
            "modificationTime": 1,
            "stats": stats,
        });
        if has_column {
            row["clusteringProvider"] = json!(provider);
        }
        let executor = SyncPlanExecutor::default();
        txn.stage_file_additions_ref(stage_rows(&executor, schema, [row])?)?;

        // WHEN: the transaction validates its staged file actions.
        let result = txn.validate_file_actions(&engine, &executor, None);

        // THEN: a set clusteringProvider passes only when the table supports the clustering
        // feature.
        if clustered || provider.is_none() {
            result?;
        } else {
            let error = result.unwrap_err();
            let is_invalid_state = matches!(
                error.without_backtrace(),
                KernelError::InvalidTransactionState(_)
            );
            assert!(is_invalid_state, "{error}");
            let message = error.to_string();
            let expected = "for 'file' sets clusteringProvider";
            assert!(message.contains(expected), "{message}");
        }
        Ok(())
    }

    #[rstest]
    #[case::zero(Some(0), Some(0), None)]
    #[case::positive(Some(42), Some(3), None)]
    #[case::missing_base(None, Some(3), Some("missing required row-tracking field 'baseRowId'"))]
    #[case::missing_version(
        Some(42),
        None,
        Some("missing required row-tracking field 'defaultRowCommitVersion'")
    )]
    #[case::negative_base(Some(-1), Some(3), Some("negative row-tracking field 'baseRowId': -1"))]
    #[case::negative_version(
        Some(42),
        Some(-2),
        Some("negative row-tracking field 'defaultRowCommitVersion': -2")
    )]
    fn remove_rejects_invalid_row_tracking_fields_only_when_enabled(
        #[case] base_row_id: Option<i64>,
        #[case] default_row_commit_version: Option<i64>,
        #[case] error_when_enabled: Option<&str>,
        #[values(false, true)] enabled: bool,
    ) -> Result<()> {
        // GIVEN: a scan row staged for removal on a table that supports row tracking.
        let engine = SyncEngine::in_memory();
        let property = if enabled {
            ("delta.enableRowTracking", "true")
        } else {
            ("delta.feature.rowTracking", "supported")
        };
        let schema = schema_ref! { nullable "id": LONG };
        let data_change = true;
        let snapshot = create_table("memory:///", schema, "test-engine", data_change)
            .with_table_properties([property])
            .build(&engine)?
            .commit(&engine, &FileSystemCommitter)?
            .unwrap_post_commit_snapshot();
        let mut txn = snapshot
            .update_table(UpdateTableOperation::Write, "test-engine", data_change)
            .with_execution_mode::<Declarative>()
            .build(&engine)?;
        let executor = SyncPlanExecutor::default();
        let row = json!({
            "path": "part.parquet", "size": 1,
            "fileConstantValues": {
                "baseRowId": base_row_id,
                "defaultRowCommitVersion": default_row_commit_version,
            },
        });
        txn.stage_file_removals_ref(stage_rows(&executor, scan_row_schema(), [row])?)?;

        // WHEN: the transaction executes its pre-commit plan.
        let result = txn.validate_file_actions(&engine, &executor, /* dv_updates */ None);

        // THEN: only enabled tables require both values to be present and non-negative.
        if let Some(message) = error_when_enabled.filter(|_| enabled) {
            let error = result.unwrap_err();
            let KernelError::InvalidTransactionState(detail) = error.without_backtrace() else {
                panic!("Expected invalid transaction state, got {error}");
            };
            assert!(detail.contains("part.parquet"), "{detail}");
            assert!(detail.contains(message), "{detail}");
        } else {
            result?;
        }
        Ok(())
    }

    #[rstest]
    fn declarative_transaction_can_stage_relations(
        #[values(false, true)] add_files: bool,
        #[values(false, true)] remove_files: bool,
        #[values(false, true)] update_dvs: bool,
    ) -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-with-dv-small")?;
        let mut txn = snapshot
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .with_execution_mode::<Declarative>()
            .build(engine.as_ref())?;
        if add_files {
            let schema = schema_ref! {
                ..(txn.add_files_schema().fields().filter(|field| field.name() != "stats")),
                nullable "stats": (txn.stats_schema()?),
            };
            txn.stage_file_additions_ref(RelationRef::new("adds", schema))?;
        }
        if remove_files {
            txn.stage_file_removals_ref(RelationRef::new("removes", scan_row_schema()))?;
        }
        if update_dvs {
            txn.stage_deletion_vector_updates_ref(
                RelationRef::new(
                    "dvs",
                    schema_ref! {
                        not_null "path": STRING,
                        not_null "deletionVector": (DeletionVectorDescriptor::to_schema()),
                    },
                ),
                RelationRef::new(
                    "files",
                    scan_row_schema_with_parsed_columns(true, Some(txn.stats_schema()?), None)?,
                ),
            )?;
        }

        assert_eq!(txn.staged_data_changes.has_adds(), add_files);
        assert_eq!(txn.staged_data_changes.has_removes(), remove_files);
        assert_eq!(txn.staged_data_changes.has_dv_inputs(), update_dvs);
        Ok(())
    }

    #[rstest]
    #[case::duplicate_adds(true, false, "multiple AddFile actions")]
    #[case::duplicate_removes(false, true, "multiple RemoveFile actions")]
    #[case::same_identity(true, true, "add DV None, remove DV None")]
    fn duplicate_file_actions_prevent_commit(
        #[case] add_files: bool,
        #[case] remove_files: bool,
        #[case] expected_error: &str,
        #[values(false, true)] skip_dedup: bool,
    ) -> Result<()> {
        // GIVEN: an existing table and staged actions that violate file-action uniqueness.
        let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
        let executor = Arc::new(SyncPlanExecutor::default());
        let engine =
            DelegatingEngine::new(Arc::new(SyncEngine::new())).with_plan_executor(executor.clone());
        let snapshot = create_table(
            tempdir.path().to_string_lossy(),
            schema_ref! { nullable "id": LONG },
            "test-engine",
            true,
        )
        .build(&engine)?
        .commit(&engine, &FileSystemCommitter)?
        .unwrap_post_commit_snapshot();
        let builder = snapshot
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .with_execution_mode::<Declarative>();
        let builder = if skip_dedup {
            builder.without_dedup_validation()
        } else {
            builder
        };
        let mut txn = builder.build(&engine)?;
        let row = json!({
            "path": "same.parquet", "size": 1, "modificationTime": 1, "partitionValues": {},
        });
        if add_files {
            let schema = Arc::new(
                SchemaStructPatchBuilder::new()
                    .replace("stats", StructField::nullable("stats", txn.stats_schema()?))
                    .build(txn.add_files_schema())?,
            );
            let rows = vec![row.clone(); if remove_files { 1 } else { 2 }];
            txn.stage_file_additions_ref(stage_rows(&executor, schema, rows)?)?;
        }
        if remove_files {
            let rows = vec![row; if add_files { 1 } else { 2 }];
            txn.stage_file_removals_ref(stage_rows(&executor, scan_row_schema(), rows)?)?;
        }

        // WHEN: the declarative transaction attempts to commit.
        let result = txn.commit_declarative(&engine, &FileSystemCommitter);

        // THEN: validation prevents writing a commit unless the caller explicitly skips dedup.
        let commit_path = tempdir.path().join("_delta_log/00000000000000000001.json");
        if skip_dedup {
            assert_eq!(result?.unwrap_committed().commit_version(), 1);
            assert!(commit_path.exists());
        } else {
            let error = result.expect_err("duplicates must prevent a commit");
            let crate::Error::Kernel(error) = error else {
                panic!("{error}");
            };
            assert!(
                matches!(
                    error.without_backtrace(),
                    KernelError::InvalidTransactionState(_)
                ),
                "{error}"
            );
            let message = error.to_string();
            assert!(message.contains(expected_error), "{message}");
            assert!(message.contains("same.parquet"), "{message}");
            assert!(!commit_path.exists());
        }
        Ok(())
    }

    #[test]
    fn serializes_extra_statistics_and_column_bounds() -> Result<()> {
        // GIVEN: The table indexes only id, but the connector also collects bounds for other.
        let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
        let table_url = url::Url::from_directory_path(tempdir.path()).unwrap();
        let executor = Arc::new(SyncPlanExecutor::default());
        let engine =
            DelegatingEngine::new(Arc::new(SyncEngine::new())).with_plan_executor(executor.clone());
        let mut txn = create_table(
            table_url.as_str(),
            schema_ref! { nullable "id": LONG, nullable "other": LONG },
            "test-engine",
            true,
        )
        .with_table_properties([("delta.dataSkippingNumIndexedCols", "1")])
        .with_execution_mode::<Declarative>()
        .build(&engine)?;

        let stats_schema = SchemaStructPatchBuilder::new()
            .prepend(StructField::nullable("extra", DataType::LONG))
            .prepend_at(
                ["minValues"],
                StructField::nullable("other", DataType::LONG),
            )
            .prepend_at(
                ["maxValues"],
                StructField::nullable("other", DataType::LONG),
            )
            .build(txn.stats_schema()?.as_ref())?;
        let schema = schema_ref! {
            ..(txn.add_files_schema().fields().filter(|field| field.name() != "stats")),
            nullable "stats": (stats_schema),
        };
        let stats = json!({
            "numRecords": 3,
            "nullCount": {"id": 0},
            "minValues": {"id": 1, "other": 10},
            "maxValues": {"id": 5, "other": 20},
            "extra": 42,
        });
        let row = json!({
            "path": "part.parquet", "partitionValues": {}, "size": 10, "modificationTime": 100,
            "stats": stats,
        });

        // WHEN: The connector commits an add with extra top-level and per-column statistics.
        txn.stage_file_additions_ref(stage_rows(&executor, schema, [row])?)?;
        txn.commit_declarative(&engine, &FileSystemCommitter)?
            .unwrap_committed();

        // THEN: The log retains every statistic under its original name.
        let adds = read_actions_from_commit(&table_url, 0, "add").unwrap();
        assert_eq!(adds.len(), 1);
        let actual: serde_json::Value =
            serde_json::from_str(adds[0]["stats"].as_str().unwrap()).map_err(KernelError::from)?;
        assert_eq!(actual, stats);
        Ok(())
    }

    #[rstest]
    fn successful_commits_return_maintenance_counts_and_snapshots(
        #[values(false, true)] with_base_crc: bool,
    ) -> Result<()> {
        // GIVEN: An empty create-table transaction in a mode that does or does not produce a CRC.
        let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
        let executor = Arc::new(SyncPlanExecutor::default());
        let engine =
            DelegatingEngine::new(Arc::new(SyncEngine::new())).with_plan_executor(executor.clone());
        let builder = create_table(
            tempdir.path().to_string_lossy(),
            schema_ref! { nullable "id": LONG },
            "test-engine",
            true,
        )
        .with_transaction_id("app", 0);

        // WHEN: The create-table transaction commits.
        let committed = if with_base_crc {
            builder
                .build(&engine)?
                .commit(&engine, &FileSystemCommitter)?
                .unwrap_committed()
        } else {
            builder
                .with_execution_mode::<Declarative>()
                .build(&engine)?
                .commit_declarative(&engine, &FileSystemCommitter)?
                .unwrap_committed()
        };

        // THEN: The result has initial maintenance counts and a readable post-commit snapshot.
        assert_eq!(committed.commit_version(), 0);
        let snapshot = committed.post_commit_snapshot().unwrap().clone();
        assert_eq!(snapshot.version(), 0);
        assert!(snapshot.is_built_as_latest());
        assert_eq!(snapshot.crc_at_version().is_some(), with_base_crc);
        let base_crc = snapshot.base_crc().cloned();
        assert_eq!(
            snapshot.reader().get_app_id_version("app", &engine)?,
            Some(0)
        );
        assert_eq!(committed.post_commit_stats().commits_since_checkpoint, 1);
        assert_eq!(
            committed.post_commit_stats().commits_since_log_compaction,
            1
        );

        // GIVEN: A declarative append built directly from the returned snapshot.
        let expected_checkpoint_count = snapshot.log_segment().commits_since_checkpoint() + 1;
        let expected_compaction_count = snapshot
            .log_segment()
            .commits_since_log_compaction_or_checkpoint()
            + 1;
        let expected_version = snapshot.version() + 1;
        let mut txn = snapshot
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .with_transaction_id("app", 1)
            .with_execution_mode::<Declarative>()
            .build(&engine)?;
        let schema = schema_ref! {
            ..(txn.add_files_schema().fields().filter(|field| field.name() != "stats")),
            nullable "stats": (txn.stats_schema()?),
        };
        txn.stage_file_additions_ref(stage_rows(
            &executor,
            schema,
            [json!({
                "path": "a.parquet", "partitionValues": {}, "size": 10,
                "modificationTime": 100, "stats": {"numRecords": 1},
            })],
        )?)?;

        // WHEN: The existing-table transaction commits.
        let committed = txn
            .commit_declarative(&engine, &FileSystemCommitter)?
            .unwrap_committed();

        // THEN: The snapshot sees the new file and transaction without serving stale CRC stats.
        assert_eq!(committed.commit_version(), expected_version);
        let snapshot = committed.post_commit_snapshot().unwrap();
        assert_eq!(snapshot.version(), expected_version);
        assert!(snapshot.is_built_as_latest());
        assert_eq!(
            snapshot.reader().get_app_id_version("app", &engine)?,
            Some(1)
        );
        assert!(snapshot.get_file_stats_if_present().is_none());
        match (snapshot.base_crc(), base_crc.as_ref()) {
            (Some(actual), Some(expected)) => assert!(Arc::ptr_eq(actual, expected)),
            (None, None) => (),
            _ => panic!("post-commit snapshot must retain the base CRC"),
        }
        let mut num_files = 0;
        for metadata in snapshot
            .clone()
            .scan_builder()
            .build()?
            .scan_metadata(&engine)?
        {
            num_files += metadata?.scan_files.apply_selection_vector()?.len();
        }
        assert_eq!(num_files, 1);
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
    #[case::no_executor("no_executor", "this engine does not provide a PlanExecutor")]
    fn preparation_errors_never_submit(
        #[case] failure: &str,
        #[case] expected: &str,
    ) -> Result<()> {
        // GIVEN: A transaction with an unavailable input relation, unsupported commit-info
        // format, or an engine without an executor.
        let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
        let mut engine = DelegatingEngine::new(Arc::new(SyncEngine::new()));
        let committer = FailingCommitter::terminal();
        let calls = committer.calls.clone();
        let mut txn = create_table(
            tempdir.path().to_string_lossy(),
            schema_ref! { nullable "physical.id": LONG },
            "test-engine",
            true,
        )
        .with_execution_mode::<Declarative>()
        .build(&engine)?;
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
                txn.stage_file_additions_ref(stage_rows(&other_executor, schema, [row])?)?;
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
            "no_executor" => engine = engine.without_plan_executor(),
            _ => unreachable!(),
        }

        // WHEN: Commit preparation encounters the error.
        let error = txn.commit_declarative(&engine, &committer).unwrap_err();

        // THEN: The committer is never called and no commit file is created.
        assert!(error.to_string().contains(expected), "{error}");
        if failure == "no_executor" {
            assert!(matches!(
                error,
                crate::Error::Kernel(ref error)
                    if matches!(error.without_backtrace(), KernelError::Unsupported(_))
            ));
        }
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
