use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use delta_kernel_derive::{ToSchema, TryFromStructData};
use tracing::instrument;

use super::{CommitResult, Declarative, Transaction, UpdateTable, null_except};
use crate::actions::{
    ADD_FIELD, ADD_NAME, ADD_SCHEMA, COMMIT_INFO_FIELD, COMMIT_INFO_NAME, CommitInfo,
    DOMAIN_METADATA_FIELD, DOMAIN_METADATA_NAME, DomainMetadata, METADATA_FIELD, METADATA_NAME,
    PROTOCOL_FIELD, PROTOCOL_NAME, REMOVE_FIELD, SET_TRANSACTION_FIELD, SET_TRANSACTION_NAME,
    as_log_add_schema,
};
use crate::committer::CommitResponse;
use crate::crc::FileStatsDelta;
use crate::expressions::{Expression, Scalar, col, column_name, null_lit};
use crate::metrics::CommitFailureReason;
use crate::metrics::events::TRANSACTION_COMMIT_SPAN;
use crate::plans::ir::nodes::Agg;
use crate::plans::{PlanBuilder, PlanExecutorExt, RelationRef, ScopedPlanExecutor};
use crate::scan::log_replay::{CLUSTERING_PROVIDER_NAME, STATS_NAME, TAGS_NAME};
use crate::schema::{SchemaRef, StructField, StructType, lazy_schema_ref};
use crate::transaction::imperative::build_add_action_projection;
use crate::transaction::{
    ADD_FILE_CLUSTERING_PROVIDER_FIELD, ADD_FILE_TAGS_FIELD, NonfileCommitActions,
    mandatory_add_file_schema,
};
use crate::utils::require;
use crate::{Engine, KernelError, KernelResult, Result};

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
    /// reports a non-retryable error. A version conflict returns [`KernelError::Unsupported`],
    /// because Kernel does not discover the winning commits.
    ///
    /// A [`CommitResult::Retryable`] transaction may have landed. An IO error can occur after
    /// the commit file is written. An `Err` from a retry after an earlier `Retryable` result may
    /// also mean that the earlier attempt landed. Retry the same `Transaction` value, which keeps
    /// its `txnId`.
    /// A rebuilt transaction has a new `txnId`, so Kernel does not treat it as a retry of the
    /// earlier attempt.
    ///
    /// Kernel needs both arguments. It reads the log through `engine` to compute the in-commit
    /// timestamp and the domain metadata. It builds the commit actions as plans and runs them
    /// through `executor`, which also passes them to the committer. The staged relations and the
    /// action relations stay in `executor`'s scope until this method returns.
    ///
    /// Before it writes anything, the commit returns [`KernelError::Unsupported`] if the
    /// transaction stages a removed file, a deletion vector update, connector commit info or a
    /// manifest write. It also returns `Unsupported` for a table that assigns row IDs.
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

        // === Action generation ===
        let mut nonfile = self.state.prepare_nonfile_actions(engine)?;
        // Every attempt writes the same id, so a winner that carries it is an earlier attempt.
        nonfile.kernel_commit_info.txn_id = Some(self.state.txn_id.clone());
        let CommitRelations {
            relations,
            dm_changes,
            file_stats,
        } = self.build_commit_relations(engine, executor, &nonfile)?;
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
                prepare_duration,
                committer_duration,
            },
        )
    }
}

impl Transaction<UpdateTable, Declarative> {
    /// Rejects staged inputs that this commit does not write, and a blind append with reads,
    /// before any relation is retained.
    fn ensure_commit_supported(&self) -> KernelResult<()> {
        let staged = &self.staged_data_changes;
        require!(
            !self
                .state
                .effective_table_config
                .should_assign_fresh_row_tracking_metadata(),
            KernelError::unsupported(
                "commit_declarative does not assign row IDs, so it cannot commit to a table \
                 that tracks row IDs"
            )
        );
        require!(
            staged.remove_files.is_empty(),
            KernelError::unsupported("commit_declarative does not support remove_files_ref")
        );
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
        require!(
            staged.dv_updates.is_empty(),
            KernelError::unsupported(
                "commit_declarative does not support update_deletion_vectors_ref"
            )
        );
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

    /// Retains the relations of the commit actions, in commit order, and computes the file
    /// statistics of its adds.
    fn build_commit_relations(
        &self,
        engine: &dyn Engine,
        executor: &dyn ScopedPlanExecutor,
        nonfile: &NonfileCommitActions,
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

        let adds = self.retain_adds(executor)?;
        let file_stats = match &adds {
            Some(adds) => add_file_stats(executor, adds)?,
            None => FileStatsDelta {
                gross_add_files: 0,
                gross_remove_files: 0,
                gross_add_bytes: 0,
                gross_remove_bytes: 0,
                net_histogram: None,
            },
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

        let dm_changes = self.state.generate_domain_metadata_actions(engine, None)?;
        if !dm_changes.is_empty() {
            let rows: Vec<Scalar> = dm_changes.iter().cloned().map(Scalar::from).collect();
            relations.push(action_relation(executor, DOMAIN_METADATA_NAME, &rows)?);
        }

        Ok(CommitRelations {
            relations,
            dm_changes,
            file_stats,
        })
    }

    /// Retains the adds of the commit as one relation of commit action rows. Returns `None` when
    /// the commit adds no files.
    fn retain_adds(&self, executor: &dyn ScopedPlanExecutor) -> KernelResult<Option<RelationRef>> {
        let inputs = &self.staged_data_changes.add_files;
        let mut output = None;
        let mut projected = Vec::with_capacity(inputs.len());
        for input in inputs {
            let (plan, add_output) = add_action_relation(input, self.state.data_change)?;
            output.get_or_insert(add_output);
            projected.push(plan);
        }
        let Some(output) = output else {
            return Ok(None);
        };
        let adds = PlanBuilder::union_all(projected)?;
        let row = action_row_expression(ADD_NAME, add_action_expression(&output));
        let plan = adds.project(row, COMMIT_ACTIONS_SCHEMA.clone())?.build()?;
        let relation = executor.execute_and_retain(ADD_NAME, plan)?;
        Ok(Some(relation))
    }

    /// Translates the response of the committer into a commit result, as the imperative path does.
    fn translate_commit_result(
        self,
        commit_response: KernelResult<CommitResponse>,
        outcome: CommitOutcome,
    ) -> Result<CommitResult<UpdateTable, Declarative>> {
        match commit_response {
            Ok(CommitResponse::Committed { file_meta }) => {
                let CommitOutcome {
                    commit_info,
                    dm_changes,
                    file_stats,
                    prepare_duration,
                    committer_duration,
                } = outcome;
                self.state.record_commit_success_metrics(
                    &file_stats,
                    0,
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
            Ok(CommitResponse::Conflict { .. }) => Err(KernelError::unsupported(
                "commit_declarative does not discover the winning commits of a conflict",
            )
            .into()),
            Err(e) if matches!(e.without_backtrace(), KernelError::IOError(_)) => {
                tracing::Span::current()
                    .record("failure_reason", CommitFailureReason::RetryableIo.as_ref());
                Ok(CommitResult::Retryable(self.into_retryable(e)))
            }
            Err(e) => Err(e.into()),
        }
    }
}

/// The relations of one commit, in commit order, and the state that its post-commit CRC needs.
struct CommitRelations {
    relations: Vec<RelationRef>,
    dm_changes: Vec<DomainMetadata>,
    file_stats: FileStatsDelta,
}

/// The state that the post-commit CRC and the commit metrics are built from.
struct CommitOutcome {
    commit_info: CommitInfo,
    dm_changes: Vec<DomainMetadata>,
    file_stats: FileStatsDelta,
    prepare_duration: Duration,
    committer_duration: Duration,
}

/// The number and the total size of the adds of a commit, read from one aggregate over their
/// relation.
#[derive(ToSchema, TryFromStructData)]
struct AddTotals {
    files: i64,
    size: Option<i64>,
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
/// `add` column of its input, and a field that `output` lacks is null.
fn add_action_expression(output: &StructType) -> Expression {
    add_struct_expression(|name| {
        output
            .contains(name)
            .then(|| Expression::column([ADD_NAME, name]))
    })
}

/// Projects one staged add relation to the `add` column of the commit, with the add struct of
/// the imperative path. The `stats` struct is written as JSON as the relation gives it, without
/// a cast to the table's stats schema. A missing `tags` or `clusteringProvider` column is null.
///
/// Returns the projected relation and the schema of its add struct.
fn add_action_relation(
    input: &RelationRef,
    data_change: bool,
) -> KernelResult<(PlanBuilder, SchemaRef)> {
    let schema = input.schema();
    let stats = schema
        .field(STATS_NAME)
        .ok_or_else(|| KernelError::generic("Staged add relation has no stats column"))?;
    let normalised: SchemaRef = Arc::new(StructType::try_new(
        mandatory_add_file_schema().fields().cloned().chain([
            StructField::nullable(STATS_NAME, stats.data_type().clone()),
            ADD_FILE_TAGS_FIELD.clone(),
            ADD_FILE_CLUSTERING_PROVIDER_FIELD.clone(),
        ]),
    )?);
    let optional = |name: &str, field: &StructField| {
        if schema.contains(name) {
            Expression::column([name])
        } else {
            null_lit(field.data_type().clone())
        }
    };
    let row = Expression::struct_from([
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
    ]);
    let (output, adds_expr) = build_add_action_projection(&normalised, data_change)?;
    let plan = PlanBuilder::relation_source(input.clone())
        .project(row, normalised)?
        .project(adds_expr, as_log_add_schema(output.clone()))?;
    Ok((plan, output))
}

/// Reads the number and the total size of the files that `adds` holds.
fn add_file_stats(
    executor: &dyn ScopedPlanExecutor,
    adds: &RelationRef,
) -> KernelResult<FileStatsDelta> {
    let plan = PlanBuilder::relation_source(adds.clone())
        .aggregate_ungrouped(|aggs| {
            aggs.aggregate_as(Agg::count_star(), "files")
                .aggregate_as(Agg::sum(column_name!("add.size")), "size")
        })?
        .build()?;
    let totals = executor.execute_plan_into::<AddTotals>(plan)?;
    Ok(FileStatsDelta {
        gross_add_files: count_as_u64(totals.files)?,
        gross_remove_files: 0,
        gross_add_bytes: count_as_u64(totals.size.unwrap_or(0))?,
        gross_remove_bytes: 0,
        net_histogram: None,
    })
}

fn count_as_u64(value: i64) -> KernelResult<u64> {
    u64::try_from(value).map_err(|_| {
        KernelError::internal_error(format!("Negative file count or size in commit: {value}"))
    })
}
