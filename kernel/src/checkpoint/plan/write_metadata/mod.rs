//! Checkpoint manifests and complete `_last_checkpoint` metadata.
//!
//! The complete checkpoint plan shares reconstruction between counts and writes. Byte sizes come
//! from completed file descriptors; V2 prefetch is bounded in the engine. Kernel drains the result
//! and serializes the hint, including schema hints, before publication.
//! AMT and legacy multipart generation are outside this planner's scope.

use std::sync::Arc;

mod json_checksum;
mod write;

use super::super::{CheckpointWriter, LastCheckpointHintStats, V2CheckpointConfig};
use super::result::{
    CheckpointResult, CheckpointRoot, HINT_COUNTS_SCHEMA, RESULT_SCHEMA, ROOT_SCHEMA,
    STATISTICS_SCHEMA,
};
use crate::actions::{
    CHECKPOINT_METADATA_FIELD, CheckpointMetadata, DomainMetadata, Metadata, Protocol,
    SIDECAR_FIELD, SIDECAR_FILE_SCHEMA_TAG, SetTransaction, Sidecar,
};
#[cfg(test)]
use crate::expressions::Scalar;
use crate::expressions::{Expression as Expr, col, column_name, lit, null_lit};
use crate::last_checkpoint_hint::{
    HintAction, LAST_CHECKPOINT_NON_FILE_ACTIONS_THRESHOLD, LAST_CHECKPOINT_SIDECARS_THRESHOLD,
    LastCheckpointHint, LastCheckpointV2,
};
use crate::path::{CheckpointInstance, ParsedLogPath};
use crate::plans::ir::nodes::Agg;
use crate::schema::{DataType, SchemaRef, StructField, StructType, ToSchema, schema};
use crate::{FileMeta, KernelError, KernelResult, PlanBuilder};

const NUM_ACTIONS: &str = "numActions";
const NUM_ADDS: &str = "numOfAddFiles";
const NUM_BYTES: &str = "sizeInBytes";
// Delta-Spark's checkpointSchema.writeThresholdLength default, measured in UTF-16 code units.
const CHECKPOINT_SCHEMA_THRESHOLD: usize = 20_000;

impl CheckpointRoot {
    fn into_parts(self) -> KernelResult<(FileMeta, SchemaRef)> {
        let root = FileMeta::new(
            url::Url::parse(&self.location)?,
            self.last_modified,
            self.size
                .try_into()
                .map_err(|_| KernelError::checkpoint_write("Negative root size"))?,
        );
        Ok((root, serde_json::from_str(&self.checkpoint_schema)?))
    }
}

impl CheckpointWriter {
    // Combine completed sidecars, retained non-content actions, and fresh checkpoint metadata.
    fn v2_manifest(
        &self,
        non_content: PlanBuilder,
        sidecars: PlanBuilder,
        content_counts: PlanBuilder,
        content_schema: &SchemaRef,
    ) -> KernelResult<PlanBuilder> {
        if !self.schema_context.is_v2 {
            return Err(KernelError::unsupported(
                "A V2 manifest requires a V2 checkpoint writer",
            ));
        }
        let tags = [
            ("sidecarNumActions", NUM_ACTIONS),
            ("sidecarSizeInBytes", NUM_BYTES),
            ("numOfAddFiles", NUM_ADDS),
        ]
        .into_iter()
        .map(|(tag, column)| {
            (
                lit(tag),
                Expr::cast(Expr::column([column]), DataType::STRING),
            )
        })
        .chain(
            checkpoint_schema_json(content_schema)?
                .map(|schema| (lit(SIDECAR_FILE_SCHEMA_TAG), lit(schema))),
        );
        let metadata = checkpoint_totals(content_counts, Some(sidecars.clone()), None)?.project(
            Expr::struct_from([Expr::struct_from([lit(self.version), Expr::map(tags)])]),
            Arc::new(schema! { (&CHECKPOINT_METADATA_FIELD) }),
        )?;
        let schema = Arc::new(StructType::try_new(
            non_content
                .schema()
                .fields()
                .cloned()
                .chain([SIDECAR_FIELD.clone(), CHECKPOINT_METADATA_FIELD.clone()]),
        )?);
        let inputs = [non_content, sidecar_actions(sidecars)?, metadata]
            .into_iter()
            .map(|input| {
                // Disjoint action arms share a root schema; only the union needs typed null
                // columns.
                let expr = Expr::struct_from(schema.fields().map(|field| {
                    if input.schema().contains(field.name()) {
                        Expr::column([field.name()])
                    } else {
                        null_lit(field.data_type().clone())
                    }
                }));
                input.project(expr, schema.clone())
            })
            .collect::<KernelResult<Vec<_>>>()?;
        PlanBuilder::union_all(inputs)
    }

    // Return required singletons and bound complete repeated lists in the engine.
    fn last_checkpoint_prefetch(&self, actions: PlanBuilder) -> KernelResult<PlanBuilder> {
        let with_sidecars = matches!(
            &self.v2_checkpoint_config,
            V2CheckpointConfig::WithSidecar { .. }
        );
        let checkpoint_metadata_count = if self.schema_context.is_v2 {
            col!("checkpointMetadataCount")
        } else {
            lit(0i64)
        };
        let sidecar_count = if with_sidecars {
            col!("numSidecars")
        } else {
            lit(0i64)
        };
        let counts = actions
            .clone()
            .aggregate_ungrouped(|aggs| {
                let aggs = aggs
                    .aggregate_as(Agg::count(column_name!("protocol")), "protocolCount")
                    .aggregate_as(Agg::count(column_name!("metaData")), "metadataCount")
                    .aggregate_as(Agg::count(column_name!("txn")), "txnCount")
                    .aggregate_as(
                        Agg::count(column_name!("domainMetadata")),
                        "domainMetadataCount",
                    );
                let aggs = if self.schema_context.is_v2 {
                    aggs.aggregate_as(
                        Agg::count(column_name!("checkpointMetadata")),
                        "checkpointMetadataCount",
                    )
                } else {
                    aggs
                };
                if with_sidecars {
                    aggs.aggregate_as(Agg::count(column_name!("sidecar")), "numSidecars")
                } else {
                    aggs
                }
            })?
            .project(
                Expr::struct_from([
                    col!("protocolCount")
                        + col!("metadataCount")
                        + checkpoint_metadata_count
                        + col!("txnCount")
                        + col!("domainMetadataCount"),
                    sidecar_count,
                ]),
                HINT_COUNTS_SCHEMA.clone(),
            )?;
        let complete_non_file_actions = counts.clone().filter(
            col!("numNonFileActions").le(lit(LAST_CHECKPOINT_NON_FILE_ACTIONS_THRESHOLD as i64)),
        )?;
        let complete_sidecars = counts
            .clone()
            .filter(col!("numSidecars").le(lit(LAST_CHECKPOINT_SIDECARS_THRESHOLD as i64)))?;
        let protocol = actions
            .clone()
            .filter(col!("protocol").is_not_null())?
            .project(
                Expr::struct_from([
                    null_lit(STATISTICS_SCHEMA.clone()),
                    null_lit(ROOT_SCHEMA.clone()),
                    col!("protocol"),
                    null_lit(Metadata::schema_ref().clone()),
                    null_lit(CheckpointMetadata::schema_ref().clone()),
                    null_lit(SetTransaction::schema_ref().clone()),
                    null_lit(DomainMetadata::schema_ref().clone()),
                    null_lit(Sidecar::schema_ref().clone()),
                    null_lit(HINT_COUNTS_SCHEMA.clone()),
                ]),
                RESULT_SCHEMA.clone(),
            )?;
        let metadata = actions
            .clone()
            .filter(col!("metaData").is_not_null())?
            .project(
                Expr::struct_from([
                    null_lit(STATISTICS_SCHEMA.clone()),
                    null_lit(ROOT_SCHEMA.clone()),
                    null_lit(Protocol::schema_ref().clone()),
                    col!("metaData"),
                    null_lit(CheckpointMetadata::schema_ref().clone()),
                    null_lit(SetTransaction::schema_ref().clone()),
                    null_lit(DomainMetadata::schema_ref().clone()),
                    null_lit(Sidecar::schema_ref().clone()),
                    null_lit(HINT_COUNTS_SCHEMA.clone()),
                ]),
                RESULT_SCHEMA.clone(),
            )?;
        let checkpoint_metadata = if self.schema_context.is_v2 {
            actions
                .clone()
                .filter(col!("checkpointMetadata").is_not_null())?
                .project(
                    Expr::struct_from([
                        null_lit(STATISTICS_SCHEMA.clone()),
                        null_lit(ROOT_SCHEMA.clone()),
                        null_lit(Protocol::schema_ref().clone()),
                        null_lit(Metadata::schema_ref().clone()),
                        col!("checkpointMetadata"),
                        null_lit(SetTransaction::schema_ref().clone()),
                        null_lit(DomainMetadata::schema_ref().clone()),
                        null_lit(Sidecar::schema_ref().clone()),
                        null_lit(HINT_COUNTS_SCHEMA.clone()),
                    ]),
                    RESULT_SCHEMA.clone(),
                )?
        } else {
            PlanBuilder::values(RESULT_SCHEMA.clone(), vec![])?
        };
        let transactions = actions
            .clone()
            .filter(col!("txn").is_not_null())?
            .semi_join(complete_non_file_actions.clone(), [], [])?
            .project(
                Expr::struct_from([
                    null_lit(STATISTICS_SCHEMA.clone()),
                    null_lit(ROOT_SCHEMA.clone()),
                    null_lit(Protocol::schema_ref().clone()),
                    null_lit(Metadata::schema_ref().clone()),
                    null_lit(CheckpointMetadata::schema_ref().clone()),
                    col!("txn"),
                    null_lit(DomainMetadata::schema_ref().clone()),
                    null_lit(Sidecar::schema_ref().clone()),
                    null_lit(HINT_COUNTS_SCHEMA.clone()),
                ]),
                RESULT_SCHEMA.clone(),
            )?;
        let domains = actions
            .clone()
            .filter(col!("domainMetadata").is_not_null())?
            .semi_join(complete_non_file_actions.clone(), [], [])?
            .project(
                Expr::struct_from([
                    null_lit(STATISTICS_SCHEMA.clone()),
                    null_lit(ROOT_SCHEMA.clone()),
                    null_lit(Protocol::schema_ref().clone()),
                    null_lit(Metadata::schema_ref().clone()),
                    null_lit(CheckpointMetadata::schema_ref().clone()),
                    null_lit(SetTransaction::schema_ref().clone()),
                    col!("domainMetadata"),
                    null_lit(Sidecar::schema_ref().clone()),
                    null_lit(HINT_COUNTS_SCHEMA.clone()),
                ]),
                RESULT_SCHEMA.clone(),
            )?;
        let sidecars = if with_sidecars {
            actions
                .clone()
                .filter(col!("sidecar").is_not_null())?
                .semi_join(complete_sidecars, [], [])?
                .project(
                    Expr::struct_from([
                        null_lit(STATISTICS_SCHEMA.clone()),
                        null_lit(ROOT_SCHEMA.clone()),
                        null_lit(Protocol::schema_ref().clone()),
                        null_lit(Metadata::schema_ref().clone()),
                        null_lit(CheckpointMetadata::schema_ref().clone()),
                        null_lit(SetTransaction::schema_ref().clone()),
                        null_lit(DomainMetadata::schema_ref().clone()),
                        col!("sidecar"),
                        null_lit(HINT_COUNTS_SCHEMA.clone()),
                    ]),
                    RESULT_SCHEMA.clone(),
                )?
        } else {
            PlanBuilder::values(RESULT_SCHEMA.clone(), vec![])?
        };
        let counts = counts.project(
            Expr::struct_from([
                null_lit(STATISTICS_SCHEMA.clone()),
                null_lit(ROOT_SCHEMA.clone()),
                null_lit(Protocol::schema_ref().clone()),
                null_lit(Metadata::schema_ref().clone()),
                null_lit(CheckpointMetadata::schema_ref().clone()),
                null_lit(SetTransaction::schema_ref().clone()),
                null_lit(DomainMetadata::schema_ref().clone()),
                null_lit(Sidecar::schema_ref().clone()),
                Expr::struct_from([col!("numNonFileActions"), col!("numSidecars")]),
            ]),
            RESULT_SCHEMA.clone(),
        )?;
        PlanBuilder::union_all([
            protocol,
            metadata,
            checkpoint_metadata,
            transactions,
            domains,
            sidecars,
            counts,
        ])
    }

    fn serialize_checkpoint_hint(
        &self,
        stats: &LastCheckpointHintStats,
        root_file: &FileMeta,
        checkpoint_schema: SchemaRef,
        mut v2: LastCheckpointV2,
    ) -> KernelResult<Vec<u8>> {
        stats.validate()?;
        let min_non_adds = if self.schema_context.is_v2 { 3 } else { 2 };
        if stats.num_actions - stats.num_of_add_files < min_non_adds {
            return Err(KernelError::checkpoint_write(
                "Invalid checkpoint statistics",
            ));
        }
        let root = ParsedLogPath::new(root_file.clone())
            .ok_or_else(|| KernelError::checkpoint_write("Invalid checkpoint root file"))?;
        let valid_format = match CheckpointInstance::of(&root) {
            Some(CheckpointInstance::Classic) => true,
            Some(CheckpointInstance::Uuid { .. }) => self.schema_context.is_v2,
            _ => false,
        };
        if !valid_format
            || root.extension != "parquet"
            || root.version != self.snapshot.version()
            || root_file.location != self.snapshot.log_segment().log_root.join(&root.filename)?
        {
            return Err(KernelError::checkpoint_write(
                "Checkpoint root does not match this writer",
            ));
        }
        let root_size = i64::try_from(root_file.size)
            .map_err(|_| KernelError::checkpoint_write("Checkpoint root size exceeds i64"))?;
        let with_sidecars = self.schema_context.is_v2
            && matches!(
                &self.v2_checkpoint_config,
                V2CheckpointConfig::WithSidecar { .. }
            );
        if stats.size_in_bytes < root_size || (!with_sidecars && stats.size_in_bytes != root_size) {
            return Err(KernelError::checkpoint_write(
                "Checkpoint byte count does not match root file",
            ));
        }
        let uuid_root = matches!(
            CheckpointInstance::of(&root),
            Some(CheckpointInstance::Uuid { .. })
        );
        v2.path = root.filename.clone();
        v2.size_in_bytes = Some(root_size);
        v2.modification_time = Some(root_file.last_modified);
        let mut hint = LastCheckpointHint {
            version: self.snapshot.version(),
            size: stats.num_actions,
            parts: None,
            size_in_bytes: Some(stats.size_in_bytes),
            num_of_add_files: Some(stats.num_of_add_files),
            checkpoint_schema: checkpoint_schema_json(&checkpoint_schema)?
                .map(|_| checkpoint_schema),
            checksum: None,
            tags: None,
            v2_checkpoint: uuid_root.then_some(v2),
            #[cfg(feature = "adaptive-metadata-in-dev")]
            checkpoint_type: None,
            #[cfg(feature = "adaptive-metadata-in-dev")]
            amt_checkpoint: None,
        };
        hint.checksum = Some(json_checksum::json_checksum(&serde_json::to_value(&hint)?));
        Ok(serde_json::to_vec(&hint)?)
    }
}

fn action_counts(actions: PlanBuilder, includes_adds: bool) -> KernelResult<PlanBuilder> {
    let counts = actions.aggregate_ungrouped(|aggs| {
        let aggs = aggs.aggregate_as(Agg::count_star(), NUM_ACTIONS);
        if includes_adds {
            aggs.aggregate_as(Agg::count(column_name!("add")), NUM_ADDS)
        } else {
            aggs
        }
    })?;
    if includes_adds {
        Ok(counts)
    } else {
        counts.project_patch(|patch| {
            patch.append(StructField::not_null(NUM_ADDS, DataType::LONG), lit(0i64))
        })
    }
}

// Only count rows and file descriptors enter this union; full action state stays in the engine.
fn checkpoint_totals(
    counts: PlanBuilder,
    sidecars: Option<PlanBuilder>,
    root: Option<PlanBuilder>,
) -> KernelResult<PlanBuilder> {
    let mut inputs = vec![counts.project(
        Expr::struct_from([col!(NUM_ACTIONS), lit(0i64), col!(NUM_ADDS)]),
        STATISTICS_SCHEMA.clone(),
    )?];
    for files in [sidecars, root].into_iter().flatten() {
        inputs.push(files.project(
            Expr::struct_from([lit(0i64), col!("size"), lit(0i64)]),
            STATISTICS_SCHEMA.clone(),
        )?);
    }
    PlanBuilder::union_all(inputs)?.aggregate_ungrouped(|aggs| {
        aggs.sum(column_name!(NUM_ACTIONS))
            .sum(column_name!(NUM_BYTES))
            .sum(column_name!(NUM_ADDS))
    })
}

fn sidecar_actions(sidecars: PlanBuilder) -> KernelResult<PlanBuilder> {
    sidecars.project(
        Expr::struct_from([Expr::struct_from([
            col!("path"),
            col!("size"),
            col!("file_modification"),
            null_lit(
                Sidecar::to_schema()
                    .field_at(&column_name!("tags"))?
                    .data_type()
                    .clone(),
            ),
        ])]),
        Arc::new(schema! { (&SIDECAR_FIELD) }),
    )
}

fn checkpoint_schema_json(schema: &SchemaRef) -> KernelResult<Option<String>> {
    let json = serde_json::to_string(schema)?;
    Ok((json.encode_utf16().count() <= CHECKPOINT_SCHEMA_THRESHOLD).then_some(json))
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod v2_tests;
