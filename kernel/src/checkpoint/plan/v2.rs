use url::Url;
use uuid::Uuid;

use super::{
    CHECKPOINT_SCHEMA_THRESHOLD, CheckpointResult, CheckpointWriter, NUM_ACTIONS, NUM_ADDS,
    NUM_REMOVES, checkpoint_aggregates,
};
use crate::actions::{
    CHECKPOINT_METADATA_FIELD, CHECKPOINT_NUM_ADD_FILES_TAG, CheckpointMetadata, DomainMetadata,
    SIDECAR_FIELD, SIDECAR_FILE_SCHEMA_TAG, SetTransaction, Sidecar,
};
use crate::expressions::{
    Expression as Expr, Predicate, TryFromStructRows, col, column_name, lit, null_lit,
};
use crate::file_namer::FileNamer;
use crate::last_checkpoint_hint::{
    HintAction, LAST_CHECKPOINT_NON_FILE_ACTIONS_THRESHOLD, LAST_CHECKPOINT_SIDECARS_THRESHOLD,
    LastCheckpointV2,
};
use crate::plans::PlanBuilder;
use crate::plans::ir::nodes::{Agg, WriteParquet, WriteParquetFiles};
use crate::schema::{DataType, MapType, SchemaRef, StructField, ToSchema, schema_ref};
use crate::table_properties::{ParquetCompressionCodec, ParquetDataPageFormat};
use crate::{KernelError, KernelResult};

impl CheckpointWriter {
    pub(super) fn v2_json_root_path(&self) -> KernelResult<Url> {
        let filename = format!(
            "{:020}.checkpoint.{}.json",
            self.snapshot.version(),
            Uuid::new_v4()
        );
        Ok(self.snapshot.log_segment().log_root.join(&filename)?)
    }

    pub(super) fn v2_parquet_options(
        &self,
    ) -> KernelResult<(ParquetCompressionCodec, ParquetDataPageFormat)> {
        let props = self.snapshot.table_properties();
        let page_format = match props.parquet_format_version.as_deref() {
            None => ParquetDataPageFormat::DataPageV1,
            Some(version) => ParquetDataPageFormat::from_version(version).ok_or_else(|| {
                KernelError::unsupported(format!("Unsupported Parquet format version {version}"))
            })?,
        };
        Ok((
            props
                .parquet_compression_codec
                .unwrap_or(ParquetCompressionCodec::Snappy),
            page_format,
        ))
    }

    pub(super) fn with_checkpoint_metadata(
        &self,
        actions: PlanBuilder,
    ) -> KernelResult<PlanBuilder> {
        let actions = actions.project_patch(|patch| {
            patch.append(
                CHECKPOINT_METADATA_FIELD.clone(),
                null_lit(CHECKPOINT_METADATA_FIELD.data_type().clone()),
            )
        })?;
        let metadata = PlanBuilder::values(
            actions.schema().clone(),
            vec![self.checkpoint_metadata_row(actions.schema())],
        )?;
        PlanBuilder::union_all([actions, metadata])
    }

    pub(super) fn write_v2_with_sidecars(
        &self,
        actions: PlanBuilder,
        path: Url,
        json_root: bool,
    ) -> KernelResult<(PlanBuilder, Option<SchemaRef>, Option<PlanBuilder>)> {
        let statistics = actions.clone().aggregate_ungrouped(|aggs| {
            checkpoint_aggregates()
                .into_iter()
                .fold(aggs, |aggs, stat| aggs.aggregate_as(stat.agg, stat.name))
        })?;
        let is_file_action = Predicate::or(
            col!("add.path").is_not_null(),
            col!("remove.path").is_not_null(),
        );
        let content_schema = actions.schema().project(&["add", "remove"])?;
        let content = actions.clone().filter(is_file_action.clone())?.project(
            Expr::struct_from([col!("add"), col!("remove")]),
            content_schema.clone(),
        )?;
        let (codec, page) = self.v2_parquet_options()?;
        let write = WriteParquetFiles::new(
            content_schema.clone(),
            self.snapshot.log_segment().log_root.join("_sidecars/")?,
            FileNamer::for_sidecar(self.snapshot.version()),
        )
        .with_compression_codec(codec)
        .with_data_page_format(page)
        .with_emit_empty_file(true);
        let descriptors = PlanBuilder::write_parquet_files([content], write)?;
        let sidecar_stats = descriptors.clone().aggregate_ungrouped(|aggs| {
            aggs.aggregate_as(Agg::count_star(), "sidecarCount")
                .aggregate_as(Agg::sum(column_name!("size")), "sidecarBytes")
        })?;
        let totals = join_rows(statistics, sidecar_stats)?;
        let non_content = actions
            .filter(Predicate::not(is_file_action))?
            .project_patch(|patch| patch.drop("add").drop("remove"))?;
        let tags_type = MapType::new(DataType::STRING, DataType::STRING, true);
        let sidecar_rows = descriptors.project(
            Expr::struct_from([Expr::struct_from([
                col!("file_name"),
                col!("size"),
                col!("last_modified"),
                null_lit(tags_type.clone()),
            ])]),
            schema_ref! { (&SIDECAR_FIELD) },
        )?;
        let content_schema_json = serde_json::to_string(&content_schema)?;
        let tags = [
            (
                lit("sidecarNumActions"),
                Expr::cast(col!(NUM_ADDS) + col!(NUM_REMOVES), DataType::STRING),
            ),
            (
                lit("sidecarSizeInBytes"),
                Expr::cast(col!("sidecarBytes"), DataType::STRING),
            ),
            (
                lit(CHECKPOINT_NUM_ADD_FILES_TAG),
                Expr::cast(col!(NUM_ADDS), DataType::STRING),
            ),
        ]
        .into_iter()
        .chain(
            (content_schema_json.encode_utf16().count() <= CHECKPOINT_SCHEMA_THRESHOLD)
                .then(|| (lit(SIDECAR_FILE_SCHEMA_TAG), lit(content_schema_json))),
        );
        let metadata = totals.clone().project(
            Expr::struct_from([Expr::struct_from([
                lit(self.version),
                Expr::map_from_entries(tags_type, tags),
            ])]),
            schema_ref! { (&CHECKPOINT_METADATA_FIELD) },
        )?;
        let root_schema: SchemaRef = non_content
            .schema()
            .add([SIDECAR_FIELD.clone(), CHECKPOINT_METADATA_FIELD.clone()])?
            .into();
        let [non_content, sidecar_rows, metadata] =
            [non_content, sidecar_rows, metadata].map(|input| align_schema(input, &root_schema));
        let manifest = PlanBuilder::union_all([non_content?, sidecar_rows?, metadata?])?;
        let (root, schema, prefetch) = if json_root {
            (
                PlanBuilder::write_json([manifest.clone()], path, false, false)?,
                None,
                Some(manifest),
            )
        } else {
            let write = WriteParquet::new(root_schema.clone(), path)
                .with_compression_codec(codec)
                .with_data_page_format(page);
            (
                PlanBuilder::write_parquet([manifest], write)?,
                Some(root_schema),
                None,
            )
        };
        let totals = totals.project_patch(|patch| {
            patch.replace_expr(NUM_ACTIONS, col!(NUM_ACTIONS) + lit(1i64))
        })?;
        Ok((join_rows(root, totals)?, schema, prefetch))
    }
}

#[derive(delta_kernel_derive::TryFromStructRows)]
pub(super) struct V2CheckpointRows {
    result: CheckpointResult,
    sidecar: Vec<Sidecar>,
    checkpoint_metadata: CheckpointMetadata,
    txn: Vec<SetTransaction>,
    domain_metadata: Vec<DomainMetadata>,
}

impl V2CheckpointRows {
    pub(super) fn into_checkpoint(
        self,
        path: &Url,
        version: i64,
    ) -> KernelResult<(CheckpointResult, Option<LastCheckpointV2>)> {
        let Self {
            result,
            sidecar,
            checkpoint_metadata,
            txn,
            domain_metadata,
        } = self;
        let sidecar_count = result.sidecar_stats.map_or(0, |stats| stats.count);
        let non_file_count = result
            .statistics
            .num_actions
            .checked_sub(result.statistics.num_of_add_files)
            .and_then(|count| count.checked_sub(result.num_removes));
        let prefetch_non_file = non_file_count
            .is_some_and(|count| count <= LAST_CHECKPOINT_NON_FILE_ACTIONS_THRESHOLD as i64);
        let prefetch_sidecars = sidecar_count <= LAST_CHECKPOINT_SIDECARS_THRESHOLD as i64;
        if checkpoint_metadata.version != version
            || (prefetch_sidecars && sidecar.len() as i64 != sidecar_count)
            || (prefetch_non_file
                && non_file_count != Some((3 + txn.len() + domain_metadata.len()) as i64))
        {
            return Err(KernelError::invalid_checkpoint(
                "Incomplete or invalid V2 checkpoint hint data",
            ));
        }
        let hint = LastCheckpointV2 {
            path: path
                .path_segments()
                .and_then(Iterator::last)
                .ok_or_else(|| KernelError::internal_error("Missing checkpoint root filename"))?
                .into(),
            size_in_bytes: Some(result.root.size),
            modification_time: Some(result.root.last_modified),
            sidecar_files: prefetch_sidecars.then_some(sidecar),
            non_file_actions: prefetch_non_file.then(|| {
                result
                    .protocol
                    .iter()
                    .cloned()
                    .map(HintAction::Protocol)
                    .chain(result.meta_data.iter().cloned().map(HintAction::Metadata))
                    .chain([HintAction::CheckpointMetadata(checkpoint_metadata)])
                    .chain(txn.into_iter().map(HintAction::Txn))
                    .chain(domain_metadata.into_iter().map(HintAction::DomainMetadata))
                    .collect()
            }),
        };
        Ok((result, Some(hint)))
    }
}

pub(super) fn hint_result(
    manifest: PlanBuilder,
    totals: PlanBuilder,
    result: PlanBuilder,
) -> KernelResult<PlanBuilder> {
    let result_schema = <V2CheckpointRows as TryFromStructRows>::Row::schema_ref();
    let allow_sidecars = col!("sidecarCount").le(lit(LAST_CHECKPOINT_SIDECARS_THRESHOLD as i64));
    let allow_non_file = (col!(NUM_ACTIONS) - col!(NUM_ADDS) - col!(NUM_REMOVES))
        .le(lit(LAST_CHECKPOINT_NON_FILE_ACTIONS_THRESHOLD as i64));
    let gate = |kind: &str, allow| {
        totals.clone().filter(allow)?.project(
            Expr::struct_from([lit(kind)]),
            schema_ref! { not_null "hintKind": STRING },
        )
    };
    let allowed = PlanBuilder::union_all([
        gate("metadata", Predicate::TRUE)?,
        gate("sidecar", allow_sidecars)?,
        gate("nonFile", allow_non_file)?,
    ])?;
    let rows = manifest
        .project_patch(|patch| {
            patch.append(
                StructField::nullable("hintKind", DataType::STRING),
                Expr::case_when(
                    [
                        (col!("checkpointMetadata").is_not_null(), lit("metadata")),
                        (col!("sidecar").is_not_null(), lit("sidecar")),
                        (
                            Predicate::or(
                                col!("txn").is_not_null(),
                                col!("domainMetadata").is_not_null(),
                            ),
                            lit("nonFile"),
                        ),
                    ],
                    null_lit(DataType::STRING),
                ),
            )
        })?
        .semi_join(
            allowed,
            [column_name!("hintKind")],
            [column_name!("hintKind")],
        )?;
    let summary = Expr::struct_from(
        result
            .schema()
            .fields()
            .map(|field| Expr::column([field.name()])),
    );
    let result = result.project(
        Expr::struct_from([summary]),
        schema_ref! { nullable "result": (CheckpointResult::schema_ref().clone()) },
    )?;
    PlanBuilder::union_all([
        align_schema(result, result_schema)?,
        align_schema(rows, result_schema)?,
    ])
}

fn align_schema(input: PlanBuilder, schema: &SchemaRef) -> KernelResult<PlanBuilder> {
    let expr = Expr::struct_from(schema.fields().map(|field| {
        if input.schema().contains(field.name()) {
            Expr::column([field.name()])
        } else {
            null_lit(field.data_type().clone())
        }
    }));
    input.project(expr, schema.clone())
}

fn join_rows(left: PlanBuilder, right: PlanBuilder) -> KernelResult<PlanBuilder> {
    let left = left.project_patch(|patch| {
        patch.append(
            StructField::not_null("leftKey", DataType::BOOLEAN),
            lit(true),
        )
    })?;
    let right = right.project_patch(|patch| {
        patch.append(
            StructField::not_null("rightKey", DataType::BOOLEAN),
            lit(true),
        )
    })?;
    left.inner_join(right, [column_name!("leftKey")], [column_name!("rightKey")])?
        .project_patch(|patch| patch.drop("leftKey").drop("rightKey"))
}
