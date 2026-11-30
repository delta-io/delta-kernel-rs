use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use delta_kernel_derive::{ToSchema, TryFromStructData};
use tracing::instrument;

use super::conflict::{is_io_error, retryable_after_io};
use super::lookup::{NON_SCAN_LOOKUP_COLUMNS, check_dv_update_rows, check_lookup, retain_lookup};
use super::{
    CommitResult, DV_UPDATE_CHANGE, Declarative, REMOVE_CHANGE, Transaction, UpdateTable,
    null_except, visit_plan_batches,
};
use crate::actions::deletion_vector::DeletionVectorDescriptor;
use crate::actions::{
    ADD_FIELD, ADD_NAME, ADD_SCHEMA, COMMIT_INFO_FIELD, COMMIT_INFO_NAME, CommitInfo,
    DOMAIN_METADATA_FIELD, DOMAIN_METADATA_NAME, DomainMetadata, METADATA_FIELD, METADATA_NAME,
    NUM_RECORDS, PROTOCOL_FIELD, PROTOCOL_NAME, REMOVE_FIELD, REMOVE_NAME, SET_TRANSACTION_FIELD,
    SET_TRANSACTION_NAME, as_log_add_schema,
};
use crate::committer::CommitResponse;
use crate::crc::FileStatsDelta;
use crate::expressions::{
    BinaryExpressionOp, ColumnName, Expression, Predicate, Scalar, UnaryExpressionOp, col,
    column_name, lit, null_lit,
};
use crate::metrics::CommitFailureReason;
use crate::metrics::events::TRANSACTION_COMMIT_SPAN;
use crate::plans::ir::nodes::Agg;
use crate::plans::{PlanBuilder, PlanExecutorExt, RelationRef, ScopedPlanExecutor};
use crate::row_tracking::RowTrackingDomainMetadata;
use crate::scan::log_replay::{
    CLUSTERING_PROVIDER_NAME, STATS_NAME, TAGS_NAME, get_scan_metadata_transform_expr,
};
use crate::scan::restored_add_schema;
use crate::schema::{DataType, SchemaRef, StructField, StructType, ToSchema, lazy_schema_ref};
use crate::table_features::TableFeature;
use crate::transaction::file_actions::{
    build_add_action_projection, build_remove_struct_patch, ensure_deletion_vectors_enabled,
    validate_remove_file_batch,
};
use crate::transaction::imperative::write_validation::RowTrackingEnablement;
use crate::transaction::{
    ADD_FILE_CLUSTERING_PROVIDER_FIELD, ADD_FILE_TAGS_FIELD, NonfileCommitActions,
    RetryableTransaction, mandatory_add_file_schema,
};
use crate::utils::require;
use crate::{Engine, KernelError, KernelResult, Result, Version, version_as_i64};

#[cfg(test)]
mod tests;

/// The rows of every commit action relation. Each row sets one action column and nulls the others.
static COMMIT_ACTIONS_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    (&COMMIT_INFO_FIELD),
    (&PROTOCOL_FIELD),
    (&METADATA_FIELD),
    (&ADD_FIELD),
    (&REMOVE_FIELD),
    (&SET_TRANSACTION_FIELD),
    (&DOMAIN_METADATA_FIELD),
};

impl Transaction<UpdateTable, Declarative> {
    /// Consumes the transaction and commits it to the table.
    ///
    /// The result follows [`Transaction::commit`]: `Ok` carries a [`CommitResult`], and `Err`
    /// reports a non-retryable error. Kernel runs no version-conflict check before the commit.
    /// The committer reports a version conflict.
    ///
    /// On a version conflict, Kernel lists the winning commits through the committer and reads
    /// their facts. Kernel checks the `txnId` of each winner, but it runs no conflict check
    /// against the winners. If a winner carries the `txnId` of this transaction, an earlier
    /// attempt landed. The result is then [`CommitResult::Committed`] at that winner's version,
    /// with no post-commit snapshot. Otherwise the result is [`CommitResult::Conflicted`], which
    /// holds this transaction and the winners. A committer that does not list winners returns
    /// [`KernelError::Unsupported`].
    ///
    /// A [`CommitResult::Retryable`] result means that the attempt may have landed: an IO error
    /// can occur after the commit file is written, or while Kernel lists the winners, reads their
    /// facts or builds the table after them. Retry the transaction that the result holds, because
    /// it keeps its `txnId`. The retry must stage the same relations and reads, and keep each value
    /// that a setter adds to the commit, for example domain metadata. Otherwise it returns
    /// [`KernelError::InvalidTransactionState`] before any write. After an IO error in the
    /// discovery, the retry conflicts at the same version and runs the discovery again.
    ///
    /// An `Err` consumes the transaction. A non-IO discovery error returns `Err`, for example when
    /// a winner has two `commitInfo` actions. If a winner holds this transaction's `txnId` and its
    /// facts read, the result is still [`CommitResult::Committed`]. A landed winner with two
    /// `commitInfo` actions returns `Err`. The next sentences apply to that `Err`. An `Err` from a
    /// retry after an earlier `Retryable` result may mean that the earlier attempt landed. A new
    /// transaction has a new `txnId`, so Kernel does not treat it as a retry of the earlier
    /// attempt. The transaction that [`get_rebaseable`] returns keeps the `txnId` of the conflicted
    /// transaction, so Kernel finds a landed attempt of it. So before the caller builds a new
    /// transaction, it must check whether the change landed.
    ///
    /// Kernel needs both arguments. It reads the log through `engine` to compute the in-commit
    /// timestamp, the row ID high-water mark and the domain metadata. It builds the commit actions
    /// as plans and runs them through `executor`, which also passes them to the committer. The
    /// staged relations and the action relations stay in `executor`'s scope until this method
    /// returns. An executor must not reuse a relation ID for other rows in one scope, because a
    /// retry compares relations by ID.
    ///
    /// Before it writes anything, Kernel checks each staged file against the read snapshot of the
    /// transaction. A staged file with no live add in that snapshot returns
    /// [`CommitResult::Failed`] with
    /// [`CommitFailure::FileGone`](crate::transaction::CommitFailure::FileGone), and nothing is
    /// written. A staged deletion vector update returns
    /// [`CommitFailure::CannotRebase`](crate::transaction::CommitFailure::CannotRebase), and
    /// nothing is written, when the deletion vector identity (`storageType`, `pathOrInlineDv` and
    /// `offset`) or the file size differs from its `existing_data_files` row. Kernel does not check
    /// the commits of other writers before it writes. It finds a conflict only when the committer
    /// rejects the version.
    ///
    /// The commit returns [`KernelError::Unsupported`], before it writes, if the transaction stages
    /// connector commit info or a manifest write, or a deletion vector update on a table that
    /// doesn't allow deletion vector writes. Before it writes, the commit checks each deletion
    /// vector update: the file needs a non-negative `numRecords` and a new deletion vector that
    /// differs from the current one, and with row tracking it needs valid row IDs.
    ///
    /// A blind append returns [`KernelError::InvalidTransactionState`], before it writes, if its
    /// staged reads set a predicate, files or `whole_table`, as
    /// [`Reads`](crate::transaction::Reads) says.
    ///
    /// [`get_rebaseable`]: crate::transaction::ConflictedTransaction::get_rebaseable
    #[instrument(
        parent = &self.state.span,
        name = TRANSACTION_COMMIT_SPAN,
        skip_all,
        fields(
            report,
            operation_id = %self.state.operation_id,
            is_catalog_managed = self.state.effective_table_config.is_catalog_managed(),
            correlation_id = self.state.correlation_id.as_deref().unwrap_or(""),
            commit_version = self.state.get_commit_version(),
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
        executor: &dyn ScopedPlanExecutor,
    ) -> Result<CommitResult<UpdateTable, Declarative>> {
        let commit_start = Instant::now();

        // === Pre-commit validation ===
        self.ensure_commit_supported()?;
        self.validate_operation_compatibility()?;
        self.validate_commit()?;
        self.validate_file_actions(executor)?;

        // === File lookup ===
        let lookup = self.retain_file_lookup(engine, executor)?;
        if let Some(lookup) = &lookup
            && let Some(failure) = check_lookup(executor, lookup)?
        {
            let reason = CommitFailureReason::from(&failure);
            tracing::Span::current().record("failure_reason", reason.as_ref());
            return Ok(CommitResult::Failed(failure));
        }
        if let Some(lookup) = &lookup {
            self.validate_lookup_removes(executor, lookup)?;
            self.validate_lookup_dv_updates(executor, lookup)?;
        }

        // === Action generation ===
        let mut nonfile = self.state.prepare_nonfile_actions(engine)?;
        // Every attempt writes the same id, so a winner that carries it is an earlier attempt.
        nonfile.kernel_commit_info.txn_id = Some(self.state.txn_id.clone());
        let CommitRelations {
            relations,
            dm_changes,
            file_stats,
            num_dv_updates,
        } = self.build_commit_relations(engine, executor, &nonfile, lookup.as_ref())?;
        let NonfileCommitActions {
            commit_version,
            kernel_commit_info,
            protocol,
            metadata,
            ..
        } = nonfile;

        // === Commit ===
        let commit_metadata = self.state.create_commit_metadata(
            commit_version,
            kernel_commit_info.in_commit_timestamp,
            protocol,
            metadata,
            dm_changes.clone(),
        )?;
        let prepare_duration = commit_start.elapsed();
        let committer_start = Instant::now();
        let commit_response = self.state.committer.commit_declarative(
            executor,
            Box::new(relations.into_iter()),
            commit_metadata,
        );
        let committer_duration = committer_start.elapsed();

        // === Result translation ===
        self.translate_commit_result(
            commit_response,
            CommitOutcome {
                commit_info: kernel_commit_info,
                dm_changes,
                file_stats,
                num_dv_updates,
                prepare_duration,
                committer_duration,
            },
            engine,
            executor,
            lookup.as_ref(),
        )
    }
}

impl Transaction<UpdateTable, Declarative> {
    /// Rejects staged inputs that this commit does not write, and a blind append with reads,
    /// before any relation is retained.
    fn ensure_commit_supported(&self) -> KernelResult<()> {
        let staged = &self.staged_data_changes;
        // An earlier attempt may have landed. Staging that changed since then would be lost
        // without this check.
        if let Some(recorded) = &staged.retry_fingerprint {
            let current = self.fingerprint();
            require!(
                *recorded == current,
                KernelError::invalid_transaction_state(
                    "A Retryable transaction must be retried with the same staged relations, \
                     reads and setter values, because an earlier attempt may have landed"
                )
            );
        }
        // A blind append must have read nothing, as Delta Spark marks it.
        if self.state.is_blind_append
            && let Some(reads) = &staged.reads
        {
            require!(
                reads.predicate.is_none() && reads.files.is_none() && !reads.whole_table,
                KernelError::invalid_transaction_state(
                    "A blind append cannot read a predicate, read files or the whole table"
                )
            );
        }
        // Without the files of a read predicate, a conflict check can't tell which files the
        // transaction read.
        if let Some(reads) = &staged.reads {
            require!(
                reads.predicate.is_none() || reads.files.is_some(),
                KernelError::invalid_transaction_state(
                    "A read predicate needs the files of its scan in Reads::files"
                )
            );
        }
        if !staged.dv_updates.is_empty() {
            ensure_deletion_vectors_enabled(&self.state.effective_table_config)?;
        }
        require!(
            self.state.engine_commit_info.is_none(),
            KernelError::unsupported("commit_declarative does not support with_commit_info")
        );
        #[cfg(feature = "adaptive-metadata-in-dev")]
        require!(
            self.state.manifest_write.is_none(),
            KernelError::unsupported("commit_declarative does not support manifest writes")
        );
        Ok(())
    }

    /// Retains the lookup of the staged file changes. Returns `None` when the transaction stages no
    /// file change, so the commit reads no file state.
    fn retain_file_lookup(
        &self,
        engine: &dyn Engine,
        executor: &dyn ScopedPlanExecutor,
    ) -> Result<Option<RelationRef>> {
        let staged = &self.staged_data_changes;
        if staged.remove_files.is_empty() && staged.dv_updates.is_empty() {
            return Ok(None);
        }
        let snapshot = self.state.read_snapshot_opt.as_ref().ok_or_else(|| {
            KernelError::internal_error("A declarative update has no read snapshot")
        })?;
        retain_lookup(engine, snapshot, staged, executor).map(Some)
    }

    /// Returns whether the table has row tracking. The remove and DV update checks read it.
    fn row_tracking_enablement(&self) -> RowTrackingEnablement {
        if self
            .state
            .effective_table_config
            .is_feature_enabled(&TableFeature::RowTracking)
        {
            RowTrackingEnablement::Enabled
        } else {
            RowTrackingEnablement::Disabled
        }
    }

    /// Validates the removes of the lookup with the imperative remove rules, which need the row
    /// IDs of the current version when row tracking is enabled. The batches are checked one at a
    /// time, so the removes are not held in memory.
    fn validate_lookup_removes(
        &self,
        executor: &dyn ScopedPlanExecutor,
        lookup: &RelationRef,
    ) -> KernelResult<()> {
        let plan = PlanBuilder::relation_source(lookup.clone())
            .filter(Predicate::eq(col!("change"), lit(REMOVE_CHANGE)))?
            .build()?;
        visit_plan_batches(executor, plan, |batch| {
            validate_remove_file_batch(batch, self.row_tracking_enablement())
        })
    }

    /// Checks the deletion vector updates of the lookup before the commit writes anything. Each
    /// update's file is the current version on the read snapshot, and the batches are checked one
    /// at a time.
    fn validate_lookup_dv_updates(
        &self,
        executor: &dyn ScopedPlanExecutor,
        lookup: &RelationRef,
    ) -> KernelResult<()> {
        if self.staged_data_changes.dv_updates.is_empty() {
            return Ok(());
        }
        check_dv_update_rows(executor, lookup, self.row_tracking_enablement())
    }

    /// Retains the removes of the commit, one per staged remove. Each remove is the current
    /// version of its file on the read snapshot. Returns `None` when the transaction stages no
    /// remove.
    fn retain_removes(
        &self,
        executor: &dyn ScopedPlanExecutor,
        lookup: Option<&RelationRef>,
    ) -> KernelResult<Option<RelationRef>> {
        if self.staged_data_changes.remove_files.is_empty() {
            return Ok(None);
        }
        let lookup = lookup
            .ok_or_else(|| KernelError::internal_error("Staged removes have no file lookup"))?;
        self.retain_removes_of(executor, lookup, REMOVE_CHANGE)
            .map(Some)
    }

    /// Retains a remove of the current version of each file of the lookup rows whose change is
    /// `change`.
    fn retain_removes_of(
        &self,
        executor: &dyn ScopedPlanExecutor,
        lookup: &RelationRef,
        change: &str,
    ) -> KernelResult<RelationRef> {
        let removes = PlanBuilder::relation_source(lookup.clone())
            .filter(Predicate::eq(col!("change"), lit(change)))?;
        let remove = build_remove_struct_patch(
            self.state.commit_timestamp,
            self.state.data_change,
            &NON_SCAN_LOOKUP_COLUMNS,
            false, /* coalesce_stats_with_parsed */
            self.state.is_adaptive_metadata_enabled(),
        )?;
        let row = action_row_expression(REMOVE_NAME, Expression::struct_patch(remove)?);
        let plan = removes
            .project(row, COMMIT_ACTIONS_SCHEMA.clone())?
            .build()?;
        executor.execute_and_retain(REMOVE_NAME, plan)
    }

    /// Retains the actions of the deletion vector updates: a remove of the current version of each
    /// file, then an add of its new version. Returns `None` when the transaction has no deletion
    /// vector update.
    ///
    /// The add takes every field of the restored add of `get_scan_metadata_transform_expr`, so it
    /// keeps the row IDs of the current version. Its `stats` are rewritten with `tightBounds` set
    /// to `false`, as the imperative path does.
    fn retain_dv_updates(
        &self,
        executor: &dyn ScopedPlanExecutor,
        lookup: Option<&RelationRef>,
    ) -> KernelResult<Option<(RelationRef, RelationRef)>> {
        if self.staged_data_changes.dv_updates.is_empty() {
            return Ok(None);
        }
        let lookup = lookup.ok_or_else(|| {
            KernelError::internal_error("Staged deletion vector updates have no file lookup")
        })?;
        let removes = self.retain_removes_of(executor, lookup, DV_UPDATE_CHANGE)?;
        let updates = PlanBuilder::relation_source(lookup.clone())
            .filter(Predicate::eq(col!("change"), lit(DV_UPDATE_CHANGE)))?
            .project_patch(|patch| {
                patch
                    .replace(
                        "deletionVector",
                        StructField::nullable(
                            "deletionVector",
                            DeletionVectorDescriptor::to_schema(),
                        ),
                        col!("new_deletion_vector"),
                    )
                    .replace(
                        "stats",
                        StructField::nullable("stats", DataType::STRING),
                        Expression::unary(UnaryExpressionOp::SetTightBoundsFalse, col!("stats")),
                    )
            })?
            .project(
                get_scan_metadata_transform_expr(),
                restored_add_schema().clone(),
            )?;
        let row =
            action_row_expression(ADD_NAME, dv_add_action_expression(self.state.data_change)?);
        let plan = updates
            .project(row, COMMIT_ACTIONS_SCHEMA.clone())?
            .build()?;
        let adds = executor.execute_and_retain(ADD_NAME, plan)?;
        Ok(Some((removes, adds)))
    }

    /// Retains the relations of the commit actions, in commit order, and computes the file
    /// statistics of its adds and removes.
    fn build_commit_relations(
        &self,
        engine: &dyn Engine,
        executor: &dyn ScopedPlanExecutor,
        nonfile: &NonfileCommitActions,
        lookup: Option<&RelationRef>,
    ) -> KernelResult<CommitRelations> {
        // The committer reads the relations in order, and the row order within a relation is
        // unspecified. The commitInfo must come first, so each head action has its own relation.
        let mut relations = vec![action_relation(
            executor,
            COMMIT_INFO_NAME,
            &[Scalar::from(nonfile.kernel_commit_info.clone())],
        )?];
        if let Some(protocol) = &nonfile.protocol {
            relations.push(action_relation(
                executor,
                PROTOCOL_NAME,
                &[Scalar::from(protocol.clone())],
            )?);
        }
        if let Some(metadata) = &nonfile.metadata {
            relations.push(action_relation(
                executor,
                METADATA_NAME,
                &[Scalar::from(metadata.clone())],
            )?);
        }

        let (adds, row_tracking_dm) = self.retain_adds(engine, executor, nonfile.commit_version)?;
        let removes = self.retain_removes(executor, lookup)?;
        let dv_updates = self.retain_dv_updates(executor, lookup)?;
        // As in the imperative path, the gross file counts cover the staged adds and removes only.
        // Each deletion vector update is counted by its own remove, which is the update count.
        let file_stats = file_stats(executor, adds.iter(), removes.iter())?;
        let num_dv_updates = match &dv_updates {
            Some((removes, _)) => file_totals(executor, [removes], REMOVE_NAME)?.0,
            None => 0,
        };
        relations.extend(adds);

        if !nonfile.set_transactions.is_empty() {
            let txns: Vec<Scalar> = nonfile
                .set_transactions
                .iter()
                .cloned()
                .map(Scalar::from)
                .collect();
            relations.push(action_relation(executor, SET_TRANSACTION_NAME, &txns)?);
        }

        let dm_changes = self
            .state
            .generate_domain_metadata_actions(engine, row_tracking_dm)?;
        if !dm_changes.is_empty() {
            let rows: Vec<Scalar> = dm_changes.iter().cloned().map(Scalar::from).collect();
            relations.push(action_relation(executor, DOMAIN_METADATA_NAME, &rows)?);
        }
        relations.extend(removes);
        if let Some((dv_remove, dv_add)) = dv_updates {
            relations.push(dv_remove);
            relations.push(dv_add);
        }

        Ok(CommitRelations {
            relations,
            dm_changes,
            file_stats,
            num_dv_updates,
        })
    }

    /// Retains the adds of the commit as one relation of commit action rows. Returns `None` when
    /// the commit adds no files. Also returns the row tracking domain metadata of the commit, if
    /// row tracking assigns row IDs.
    fn retain_adds(
        &self,
        engine: &dyn Engine,
        executor: &dyn ScopedPlanExecutor,
        commit_version: Version,
    ) -> KernelResult<(Option<RelationRef>, Option<RowTrackingDomainMetadata>)> {
        let inputs = &self.staged_data_changes.add_files;
        let row_tracking = self
            .state
            .effective_table_config
            .should_assign_fresh_row_tracking_metadata();
        let mut output = None;
        let mut projected = Vec::with_capacity(inputs.len());
        for input in inputs {
            let (plan, add_output) =
                add_action_relation(input, self.state.data_change, row_tracking)?;
            output.get_or_insert(add_output);
            projected.push(plan);
        }
        let Some(output) = output else {
            return Ok((None, None));
        };
        let adds = PlanBuilder::union_all(projected)?;

        let (adds, row_ids, row_tracking_dm) = if row_tracking {
            let high_water_mark = self
                .state
                .read_snapshot()?
                .reader()
                .get_row_tracking_high_water_mark(engine)?
                .unwrap_or(-1);
            let (assigned, num_records) = assign_row_ids(executor, adds)?;
            let new_high_water_mark = high_water_mark
                .checked_add(num_records)
                .ok_or_else(row_id_overflow)?;
            let first_row_id = high_water_mark.checked_add(1).ok_or_else(row_id_overflow)?;
            let base_row_id = Expression::binary(
                BinaryExpressionOp::Plus,
                lit(first_row_id),
                col!(ROW_ID_OFFSET),
            );
            let default_row_commit_version = lit(version_as_i64(commit_version)?);
            (
                assigned,
                Some((base_row_id, default_row_commit_version)),
                Some(RowTrackingDomainMetadata::new(new_high_water_mark)),
            )
        } else {
            (adds, None, None)
        };

        let row = action_row_expression(ADD_NAME, add_action_expression(&output, row_ids));
        let plan = adds.project(row, COMMIT_ACTIONS_SCHEMA.clone())?.build()?;
        let relation = executor.execute_and_retain(ADD_NAME, plan)?;
        Ok((Some(relation), row_tracking_dm))
    }

    /// Translates the response of the committer into a commit result, as the imperative path does.
    fn translate_commit_result(
        self,
        commit_response: KernelResult<CommitResponse>,
        outcome: CommitOutcome,
        engine: &dyn Engine,
        executor: &dyn ScopedPlanExecutor,
        lookup: Option<&RelationRef>,
    ) -> Result<CommitResult<UpdateTable, Declarative>> {
        match commit_response {
            Ok(CommitResponse::Committed { file_meta }) => {
                let CommitOutcome {
                    commit_info,
                    dm_changes,
                    file_stats,
                    num_dv_updates,
                    prepare_duration,
                    committer_duration,
                } = outcome;
                self.state.record_commit_success_metrics(
                    &file_stats,
                    num_dv_updates,
                    prepare_duration,
                    committer_duration,
                );
                let crc_delta = self
                    .state
                    .build_crc_delta(file_stats, commit_info, dm_changes)?;
                Ok(CommitResult::Committed(self.state.into_committed(
                    file_meta,
                    crc_delta,
                    #[cfg(feature = "adaptive-metadata-in-dev")]
                    None,
                )?))
            }
            // `resolve_conflict` records the failure reason of the outcome it returns.
            Ok(CommitResponse::Conflict { version }) => {
                self.resolve_conflict(engine, executor, version, &outcome, lookup)
            }
            Err(e) if is_io_error(&e) => Ok(retryable_after_io(self, e)),
            Err(e) => Err(e.into()),
        }
    }

    /// Returns a retryable transaction with its staging recorded. The next commit fails if the
    /// staged file changes or reads differ, because an earlier attempt may have landed.
    pub(super) fn into_retryable_with_staging(
        mut self,
        error: KernelError,
    ) -> RetryableTransaction<UpdateTable, Declarative> {
        self.staged_data_changes.retry_fingerprint = Some(self.fingerprint());
        self.into_retryable(error)
    }
}

/// The relations of one commit, in commit order, and the state that its post-commit CRC needs.
struct CommitRelations {
    relations: Vec<RelationRef>,
    dm_changes: Vec<DomainMetadata>,
    file_stats: FileStatsDelta,
    num_dv_updates: u64,
}

/// The state that the post-commit CRC and the commit metrics are built from.
pub(super) struct CommitOutcome {
    pub(super) commit_info: CommitInfo,
    dm_changes: Vec<DomainMetadata>,
    // A landed earlier attempt records the metrics of this attempt's staging.
    pub(super) file_stats: FileStatsDelta,
    pub(super) num_dv_updates: u64,
    pub(super) prepare_duration: Duration,
    pub(super) committer_duration: Duration,
}

/// The number and the total size of the files of one kind in a commit, read from one aggregate.
#[derive(ToSchema, TryFromStructData)]
struct FileTotals {
    files: i64,
    size: Option<i64>,
}

/// The number of adds of a commit and the sum of their `numRecords`, read from one aggregate.
#[derive(ToSchema, TryFromStructData)]
struct NumRecordsTotal {
    files: i64,
    num_records: Option<i64>,
}

/// The column that holds each add's row ID offset within the commit.
const ROW_ID_OFFSET: &str = "rowIdOffset";

/// Adds an exclusive prefix sum of `numRecords` to each add of `adds`, as [`ROW_ID_OFFSET`]. Also
/// returns the sum of `numRecords` over all adds.
fn assign_row_ids(
    executor: &dyn ScopedPlanExecutor,
    adds: PlanBuilder,
) -> KernelResult<(PlanBuilder, i64)> {
    let total = executor.execute_plan_into::<NumRecordsTotal>(
        adds.clone()
            .aggregate_ungrouped(|aggs| {
                aggs.aggregate_as(Agg::count_star(), "files")
                    .aggregate_as(Agg::sum(column_name!("add.numRecords")), "numRecords")
            })?
            .build()?,
    )?;
    let num_records = match total.num_records {
        Some(num_records) => num_records,
        // SUM is null when no row has a value. Only an empty relation may use 0.
        None if total.files == 0 => 0,
        None => {
            return Err(KernelError::invalid_transaction_state(
                "A staged add has no numRecords, so Kernel cannot assign its row IDs",
            ));
        }
    };
    let adds = adds.prefix_sum(column_name!("add.numRecords"), ROW_ID_OFFSET)?;
    Ok((adds, num_records))
}

fn row_id_overflow() -> KernelError {
    KernelError::generic("Row ID high water mark overflows")
}

/// Retains a relation with one commit action row per entry of `actions`, each in the `slot`
/// column.
fn action_relation(
    executor: &dyn ScopedPlanExecutor,
    slot: &str,
    actions: &[Scalar],
) -> KernelResult<RelationRef> {
    let rows: Vec<Vec<Scalar>> = actions
        .iter()
        .map(|action| {
            COMMIT_ACTIONS_SCHEMA
                .fields()
                .map(|field| {
                    if field.name() == slot {
                        action.clone()
                    } else {
                        Scalar::Null(field.data_type().clone())
                    }
                })
                .collect()
        })
        .collect();
    let plan = PlanBuilder::values(COMMIT_ACTIONS_SCHEMA.clone(), rows)?.build()?;
    executor.execute_and_retain(slot, plan)
}

/// Builds the expression of a commit action row whose `slot` column is `action`.
fn action_row_expression(slot: &str, action: Expression) -> Expression {
    null_except(&COMMIT_ACTIONS_SCHEMA, &[(slot, action)])
}

/// Builds the `add` struct of a commit action row. `value` gives the expression of each field of
/// `ADD_SCHEMA` by its name. A field for which `value` returns `None` is null.
fn add_struct_expression(value: impl Fn(&str) -> Option<Expression>) -> Expression {
    Expression::struct_from(ADD_SCHEMA.fields().map(|field| {
        value(field.name()).unwrap_or_else(|| null_lit(field.data_type().clone()))
    }))
}

/// Builds the `add` struct of a commit action row. It reads each field of `ADD_SCHEMA` from the
/// `add` column of its input, and a field that `output` lacks is null. The row ID fields are
/// `row_ids` (the base row ID and the default row commit version), or null when row tracking
/// does not assign row IDs.
fn add_action_expression(
    output: &StructType,
    row_ids: Option<(Expression, Expression)>,
) -> Expression {
    add_struct_expression(|name| match name {
        "baseRowId" => row_ids.as_ref().map(|(base, _)| base.clone()),
        "defaultRowCommitVersion" => row_ids.as_ref().map(|(_, version)| version.clone()),
        _ if output.contains(name) => Some(Expression::column([ADD_NAME, name])),
        _ => None,
    })
}

/// Builds the `add` struct of a deletion vector update from the restored add of
/// [`get_scan_metadata_transform_expr`]. It copies each field that the restored add has, so the
/// row IDs stay. `dataChange` is `data_change`, and a field that the restored add lacks is null.
fn dv_add_action_expression(data_change: bool) -> KernelResult<Expression> {
    let restored = restored_add_fields()?;
    Ok(add_struct_expression(|name| {
        if name == "dataChange" {
            Some(lit(data_change))
        } else if restored.contains(name) {
            Some(Expression::column([ADD_NAME, name]))
        } else {
            None
        }
    }))
}

/// The fields of the `add` struct of [`restored_add_schema`].
fn restored_add_fields() -> KernelResult<&'static StructType> {
    match restored_add_schema()
        .field(ADD_NAME)
        .map(StructField::data_type)
    {
        Some(DataType::Struct(fields)) => Ok(fields.as_ref()),
        _ => Err(KernelError::internal_error(
            "The restored add schema has no add struct",
        )),
    }
}

/// Projects one staged add relation to the `add` column of the commit, with the add struct of
/// the imperative path. The `stats` struct is written as JSON as the relation gives it, without
/// a cast to the table's stats schema. A missing `tags` or `clusteringProvider` column is null.
/// With row tracking, the relation also carries `stats.numRecords` as a LONG column, for the
/// row ID assignment.
///
/// Returns the projected relation and the schema of its add struct.
fn add_action_relation(
    input: &RelationRef,
    data_change: bool,
    row_tracking: bool,
) -> KernelResult<(PlanBuilder, SchemaRef)> {
    let schema = input.schema();
    let stats = schema
        .field(STATS_NAME)
        .ok_or_else(|| KernelError::generic("Staged add relation has no stats column"))?;
    let mut fields: Vec<StructField> = mandatory_add_file_schema().fields().cloned().collect();
    fields.extend([
        StructField::nullable(STATS_NAME, stats.data_type().clone()),
        ADD_FILE_TAGS_FIELD.clone(),
        ADD_FILE_CLUSTERING_PROVIDER_FIELD.clone(),
    ]);
    let optional = |name: &str, field: &StructField| {
        if schema.contains(name) {
            Expression::column([name])
        } else {
            null_lit(field.data_type().clone())
        }
    };
    let mut columns = vec![
        col!("path"),
        col!("partitionValues"),
        col!("size"),
        col!("modificationTime"),
        col!(STATS_NAME),
        optional(TAGS_NAME, &ADD_FILE_TAGS_FIELD),
        optional(
            CLUSTERING_PROVIDER_NAME,
            &ADD_FILE_CLUSTERING_PROVIDER_FIELD,
        ),
    ];
    if row_tracking {
        fields.push(StructField::nullable(NUM_RECORDS, DataType::LONG));
        columns.push(col!(STATS_NAME, NUM_RECORDS));
    }
    let normalised: SchemaRef = Arc::new(StructType::try_new(fields)?);
    let (output, adds_expr) = build_add_action_projection(&normalised, data_change)?;
    let plan = PlanBuilder::relation_source(input.clone())
        .project(Expression::struct_from(columns), normalised)?
        .project(adds_expr, as_log_add_schema(output.clone()))?;
    Ok((plan, output))
}

/// Reads the file statistics of a commit from the adds and removes that it retains.
fn file_stats<'a>(
    executor: &dyn ScopedPlanExecutor,
    adds: impl IntoIterator<Item = &'a RelationRef>,
    removes: impl IntoIterator<Item = &'a RelationRef>,
) -> KernelResult<FileStatsDelta> {
    let (gross_add_files, gross_add_bytes) = file_totals(executor, adds, ADD_NAME)?;
    let (gross_remove_files, gross_remove_bytes) = file_totals(executor, removes, REMOVE_NAME)?;
    Ok(FileStatsDelta {
        gross_add_files,
        gross_remove_files,
        gross_add_bytes,
        gross_remove_bytes,
        net_histogram: None,
    })
}

/// Returns the number and the total size of the files in `relations`, whose rows set the `slot`
/// column. No relation counts zero files.
fn file_totals<'a>(
    executor: &dyn ScopedPlanExecutor,
    relations: impl IntoIterator<Item = &'a RelationRef>,
    slot: &str,
) -> KernelResult<(u64, u64)> {
    let mut files = 0u64;
    let mut size = 0u64;
    for actions in relations {
        let plan = PlanBuilder::relation_source(actions.clone())
            .aggregate_ungrouped(|aggs| {
                aggs.aggregate_as(Agg::count_star(), "files")
                    .aggregate_as(Agg::sum(ColumnName::new([slot, "size"])), "size")
            })?
            .build()?;
        let totals = executor.execute_plan_into::<FileTotals>(plan)?;
        files = files
            .checked_add(count_as_u64(totals.files)?)
            .ok_or_else(file_total_overflow)?;
        size = size
            .checked_add(count_as_u64(totals.size.unwrap_or(0))?)
            .ok_or_else(file_total_overflow)?;
    }
    Ok((files, size))
}

fn file_total_overflow() -> KernelError {
    KernelError::internal_error("File count or size overflows in a commit")
}

fn count_as_u64(value: i64) -> KernelResult<u64> {
    u64::try_from(value).map_err(|_| {
        KernelError::internal_error(format!("Negative file count or size in commit: {value}"))
    })
}
