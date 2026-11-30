//! Checkpoint reconstruction using shared metadata planning and action replay.

mod result;
mod write_metadata;

use super::CheckpointWriter;
use crate::action_reconciliation::RetentionCalculator as _;
use crate::action_reconciliation::plan::action_set::ActionSet;
use crate::action_reconciliation::plan::{MetadataPlanner, VERSION};
use crate::actions::{CHECKPOINT_METADATA_FIELD, CHECKPOINT_METADATA_NAME, CheckpointMetadata};
use crate::expressions::{Expression as Expr, Predicate, Scalar, col, lit, null_lit};
use crate::plans::{Plan, PlanBuilder};
use crate::scan::{PartitionValuesOptions, StatsOptions};
use crate::struct_patch::ProjectionStructPatchBuilder;
use crate::{Engine, KernelError, KernelResult};

impl CheckpointWriter {
    /// Builds rows for a single-part V1 or inline V2 checkpoint, based on the table features.
    ///
    /// Shares source planning and typed metadata conversion with scans. File writing and
    /// publication remain with the caller. Statistics and parsed partition values follow the
    /// writer's configuration.
    #[cfg(test)]
    pub(crate) fn declarative_checkpoint_data_plan(
        &self,
        engine: &dyn Engine,
    ) -> KernelResult<Plan> {
        self.checkpoint_actions(engine)?.build()
    }

    fn checkpoint_actions(&self, engine: &dyn Engine) -> KernelResult<PlanBuilder> {
        let actions = self
            .metadata_planner(ActionSet::ALL)?
            .with_checkpoint_info(self.snapshot.checkpoint_info(engine)?)
            .replay()?
            .filter(Predicate::and(
                file_retention_predicate(self.deleted_file_retention_timestamp()?),
                non_content_retention_predicate(self.get_transaction_expiration_timestamp()?),
            ))?
            .project_patch(|patch| {
                let patch = checkpoint_file_projection(patch);
                if self.schema_context.is_v2 {
                    patch.append(
                        CHECKPOINT_METADATA_FIELD.clone(),
                        null_lit(CHECKPOINT_METADATA_FIELD.data_type().clone()),
                    )
                } else {
                    patch
                }
            })?;
        if !self.schema_context.is_v2 {
            return Ok(actions);
        }
        let checkpoint_metadata: Scalar = CheckpointMetadata {
            version: self.version,
            tags: None,
        }
        .into();
        let row = actions
            .schema()
            .fields()
            .map(|field| {
                if field.name() == CHECKPOINT_METADATA_NAME {
                    checkpoint_metadata.clone()
                } else {
                    Scalar::null(field.data_type().clone())
                }
            })
            .collect();
        let metadata = PlanBuilder::values(actions.schema().clone(), vec![row])?;
        PlanBuilder::union_all([actions, metadata])
    }

    /// Builds separate content and non-content reconstruction plans for a V2 checkpoint.
    /// Returns `(content, non_content)` for sidecar and manifest writes, respectively.
    ///
    /// The non-content plan reads the checkpoint root without resolving sidecars. Sidecar
    /// references, checkpointMetadata, and publication are supplied by the write orchestration.
    pub fn declarative_v2_checkpoint_data_plans(
        &self,
        engine: &dyn Engine,
    ) -> KernelResult<(Plan, Plan)> {
        if !self.schema_context.is_v2 {
            return Err(KernelError::unsupported(
                "V2 checkpoint plans require the v2Checkpoint feature",
            ));
        }
        let content = self
            .metadata_planner(ActionSet::live_adds_with_tombstones())?
            .with_checkpoint_info(self.snapshot.checkpoint_info(engine)?)
            .replay()?
            .filter(file_retention_predicate(
                self.deleted_file_retention_timestamp()?,
            ))?
            .project_patch(checkpoint_file_projection)?
            .build()?;
        let non_content = MetadataPlanner::new(
            self.snapshot.log_segment(),
            ActionSet {
                live_adds: false,
                include_tombstones: false,
                ..ActionSet::ALL
            },
            false,
        )
        .replay()?
        .filter(non_content_retention_predicate(
            self.get_transaction_expiration_timestamp()?,
        ))?
        .project_patch(|patch| patch.drop(VERSION))?
        .build()?;
        Ok((content, non_content))
    }

    /// Configures metadata replay using this writer's output representations and schemas.
    fn metadata_planner(&self, actions: ActionSet) -> KernelResult<MetadataPlanner<'_>> {
        let context = &self.schema_context;
        let config = self.snapshot.table_configuration();
        let segment = self.snapshot.log_segment();
        let parsed_partitions = context.stats_config.write_stats_as_struct;
        // Omit VARIANT bounds from synthesized JSON: TO_JSON does not encode them as Z85.
        if context.is_v2 && parsed_partitions && config.has_collations_feature() {
            return Err(KernelError::unsupported(
                "Declarative checkpoint prototype does not implement collation-stat sampling",
            ));
        }
        let stats = StatsOptions {
            synthesize_json: context.stats_config.write_stats_as_json,
            #[cfg(feature = "geo-type-in-dev")]
            geometry_min_max: true,
            ..if context.stats_config.write_stats_as_struct {
                StatsOptions::all_struct()
            } else {
                StatsOptions::none()
            }
        };
        let output_stats_schema = context
            .stats_config
            .write_stats_as_struct
            .then(|| context.stats_schema.clone());
        let read_stats_schema = stats
            .json_synthesis_schema(config)?
            .or_else(|| output_stats_schema.clone());
        Ok(MetadataPlanner::new(segment, actions, false)
            .with_prefer_reading_json_over_structured_stats()
            .with_stats_schemas(read_stats_schema, output_stats_schema)
            .with_read_collations(stats.synthesize_json && config.has_collations_feature())
            .with_stats(stats)
            .with_partition_values(
                PartitionValuesOptions {
                    parsed_struct: parsed_partitions,
                    ..Default::default()
                },
                context.partition_schema.clone().filter(|_| parsed_partitions),
            ))
    }
}

// Checkpoint removes carry only tombstone metadata; sparse patches preserve null actions.
fn checkpoint_file_projection(
    patch: ProjectionStructPatchBuilder<'_>,
) -> ProjectionStructPatchBuilder<'_> {
    patch
        .drop_at(["remove"], "stats")
        .drop_at(["remove"], "tags")
        .replace_expr_at(["add"], "dataChange", lit(false))
        .replace_expr_at(["remove"], "dataChange", lit(false))
        .drop(VERSION)
}

// Retention follows replay so expired removes and deleted domains still suppress older state.
fn file_retention_predicate(file_cutoff: i64) -> Predicate {
    Predicate::or(
        col!("remove.path").is_null(),
        Expr::coalesce([col!("remove.deletionTimestamp"), lit(0i64)]).gt(lit(file_cutoff)),
    )
}

fn non_content_retention_predicate(txn_cutoff: Option<i64>) -> Predicate {
    let txn_retained = match txn_cutoff {
        // Replay has already suppressed older versions; missing lastUpdated expires with retention.
        Some(cutoff) => Predicate::or(
            col!("txn.appId").is_null(),
            col!("txn.lastUpdated").gt(lit(cutoff)),
        ),
        None => Predicate::TRUE,
    };
    Predicate::and(
        txn_retained,
        Expr::coalesce([col!("domainMetadata.removed"), lit(false)]).eq(lit(false)),
    )
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod write_tests;
