//! Bounded checkpoint discovery for reconstruction, separate from complete checkpoint information.

use super::VERSION;
use crate::action_reconciliation::checkpoint_info::{
    resolve_leaf_schema, validate_checkpoint_metadata,
};
use crate::actions::{
    CHECKPOINT_METADATA_FIELD, CHECKPOINT_METADATA_NAME, CheckpointMetadata, SIDECAR_FIELD,
    SIDECAR_NAME, Sidecar,
};
use crate::expressions::{Expression as Expr, Predicate, col, column_name, lit, null_lit};
use crate::last_checkpoint_hint::{HintAction, LAST_CHECKPOINT_SIDECARS_THRESHOLD};
use crate::log_segment::LogSegment;
use crate::metrics::CheckpointMetrics;
use crate::path::LogPathFileType;
use crate::plans::ir::nodes::{Agg, DynamicScan, FileType};
use crate::plans::{PlanBuilder, PlanExecutorExt};
use crate::schema::{DataType, SchemaRef, schema_ref};
use crate::{Engine, KernelError, KernelResult};

/// Leaf shape and engine-owned sidecar descriptors for checkpoint reconstruction.
#[derive(Clone)]
pub(crate) struct CheckpointDiscovery {
    pub(super) leaf_schema: SchemaRef,
    sidecars: Option<PlanBuilder>,
}

impl CheckpointDiscovery {
    /// Resolves only layout, schema, and one representative descriptor without caching full info.
    pub(crate) fn resolve(segment: &LogSegment, engine: &dyn Engine) -> KernelResult<Option<Self>> {
        let Some(root) = segment.listed.checkpoint_parts.first() else {
            return Ok(None);
        };
        let exec = engine.require_plan_executor()?;
        let v2_hint = segment
            .checkpoint_hint()
            .and_then(|hint| hint.v2_checkpoint());
        let prefetched = if let Some((sidecars, non_file_actions)) = v2_hint.and_then(|hint| {
            hint.sidecar_files()
                .filter(|sidecars| sidecars.len() <= LAST_CHECKPOINT_SIDECARS_THRESHOLD)
                .zip(hint.non_file_actions())
        }) {
            let mut metadata = non_file_actions.iter().filter_map(|action| match action {
                HintAction::CheckpointMetadata(metadata) => Some(metadata),
                _ => None,
            });
            let first_metadata = metadata.next();
            if metadata.next().is_some() {
                return Err(KernelError::invalid_checkpoint(
                    "Duplicate checkpointMetadata action",
                ));
            }
            first_metadata.map(|metadata| (sidecars, metadata))
        } else {
            None
        };
        // Classic paths can be replaced; a hint schema may describe different contents (#4048).
        let mut root_schema = (root.file_type != LogPathFileType::ClassicCheckpoint)
            .then(|| segment.checkpoint_hint_schema())
            .flatten();
        if prefetched.is_none()
            && !root.is_json()
            && root.file_type != LogPathFileType::UuidCheckpoint
        {
            if root_schema.is_none() {
                root_schema = Some(exec.read_parquet_footer(root.location.clone())?.schema);
            }
            if let Some(schema) = &root_schema
                && !schema.contains(SIDECAR_NAME)
                && !schema.contains(CHECKPOINT_METADATA_NAME)
            {
                return Ok(Some(Self {
                    leaf_schema: schema.clone(),
                    sidecars: None,
                }));
            }
        }
        let root_scan = || {
            let schema = schema_ref! { (&SIDECAR_FIELD), (&CHECKPOINT_METADATA_FIELD) };
            let files = [root.location.clone()];
            if root.is_json() {
                PlanBuilder::scan_json(files, &[], schema)
            } else {
                PlanBuilder::scan_parquet(files, &[], schema)
            }
        };
        let (first, metadata, sidecars) = if let Some((sidecars, metadata)) = prefetched {
            for sidecar in sidecars {
                sidecar.to_filemeta(&segment.log_root)?;
            }
            let descriptors = if sidecars.is_empty() {
                None
            } else {
                Some(PlanBuilder::values(
                    schema_ref! { (&SIDECAR_FIELD) },
                    sidecars
                        .iter()
                        .map(|sidecar| vec![sidecar.clone().into()])
                        .collect(),
                )?)
            };
            (
                sidecars.first().cloned(),
                Some(metadata.clone()),
                descriptors,
            )
        } else {
            let root_actions = root_scan()?;
            let summary = root_actions
                .clone()
                .project_patch(|patch| {
                    patch.append(
                        crate::schema::StructField::nullable("invalid_descriptor", DataType::LONG),
                        Expr::case_when(
                            [(
                                Predicate::and(
                                    col!(SIDECAR_NAME).is_not_null(),
                                    Predicate::or_from([
                                        col!(SIDECAR_NAME, "path").is_null(),
                                        col!(SIDECAR_NAME, "sizeInBytes").is_null(),
                                        col!(SIDECAR_NAME, "sizeInBytes").lt(lit(0i64)),
                                        col!(SIDECAR_NAME, "modificationTime").is_null(),
                                        col!(CHECKPOINT_METADATA_NAME).is_not_null(),
                                    ]),
                                ),
                                lit(1i64),
                            )],
                            null_lit(DataType::LONG),
                        ),
                    )
                })?
                .aggregate_ungrouped(|agg| {
                    agg.first_non_null(column_name!(SIDECAR_NAME))
                        .aggregate_as(
                            Agg::first_non_null(column_name!(CHECKPOINT_METADATA_NAME)),
                            "metadata",
                        )
                        .aggregate_as(
                            Agg::count(column_name!(CHECKPOINT_METADATA_NAME)),
                            "metadataCount",
                        )
                        .aggregate_as(
                            Agg::count(column_name!("invalid_descriptor")),
                            "invalidCount",
                        )
                })?
                .build()?;
            let summary: RootSummary = exec.execute_plan_into(summary)?;
            if summary.metadata_count > 1 {
                return Err(KernelError::invalid_checkpoint(
                    "Duplicate checkpointMetadata action",
                ));
            }
            if summary.invalid_count != 0 {
                return Err(KernelError::invalid_checkpoint(
                    "Invalid sidecar descriptor",
                ));
            }
            let descriptors = if summary.sidecar.is_some() {
                Some(root_actions.filter(col!(SIDECAR_NAME).is_not_null())?)
            } else {
                None
            };
            (summary.sidecar, summary.metadata, descriptors)
        };
        validate_checkpoint_metadata(metadata.as_ref(), root)?;
        let first = first
            .map(|sidecar| sidecar.to_filemeta(&segment.log_root))
            .transpose()?;
        let leaf_schema = resolve_leaf_schema(
            exec.as_ref(),
            segment,
            first.as_ref(),
            metadata.as_ref(),
            &mut root_schema,
            &mut CheckpointMetrics::default(),
        )?;
        Ok(Some(Self {
            leaf_schema,
            sidecars,
        }))
    }

    pub(super) fn sidecar_actions(
        &self,
        segment: &LogSegment,
        schema: SchemaRef,
    ) -> KernelResult<Option<PlanBuilder>> {
        let Some(descriptors) = &self.sidecars else {
            return Ok(None);
        };
        let version = segment
            .checkpoint_version
            .ok_or_else(|| KernelError::internal_error("Sidecars require a checkpoint version"))?;
        let descriptors = descriptors.clone().project(
            Expr::struct_from([
                col!(SIDECAR_NAME, "path"),
                col!(SIDECAR_NAME, "sizeInBytes"),
                col!(SIDECAR_NAME, "modificationTime"),
                lit(crate::version_as_i64(version)?),
            ]),
            schema_ref! {
                not_null "path": STRING, not_null "size": LONG, not_null "modification_time": LONG,
                nullable VERSION: LONG,
            },
        )?;
        let scan = DynamicScan::try_new(
            descriptors.schema(),
            schema,
            FileType::Parquet,
            segment.log_root.join("_sidecars/")?,
            [VERSION],
            column_name!("path"),
            column_name!("size"),
            column_name!("modification_time"),
            None,
        )?;
        Ok(Some(descriptors.dynamic_scan(scan)?))
    }
}

#[derive(delta_kernel_derive::ToSchema, delta_kernel_derive::TryFromStructData)]
struct RootSummary {
    sidecar: Option<Sidecar>,
    metadata: Option<CheckpointMetadata>,
    metadata_count: i64,
    invalid_count: i64,
}
