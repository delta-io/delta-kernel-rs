//! Content-tree candidate files expressed using the common plan algebra.

use std::sync::Arc;

use super::dv_conversion::{DV_ABSOLUTE_PATH_HELPER, DV_STORAGE_TYPE_HELPER};
use super::reader::{
    AddFieldSources, ENCODED_PATH_HELPER, ReadContext, build_entry_to_add_expression,
};
use super::*;
use crate::KernelError;
use crate::actions::CheckpointAction;
use crate::expressions::{
    BinaryPredicateOp, ColumnName, Expression as Expr, Predicate, UnaryExpressionOp,
    UnaryPredicateOp, lit,
};
use crate::plans::ir::nodes::{DeletionVectorFormat, DynamicScan, FileType, ScanFile};
use crate::schema::{MetadataColumnSpec, SchemaRef, StructField};
use crate::utils::require;
use crate::{KernelResult, PlanBuilder};

const OCCURRENCE: &str = "_manifest";
const BASE: &str = "_base";
const SEQUENCE: &str = "_sequence";
const DELETED: &str = "_deleted";
const CONTRIBUTION: &str = "_records";
const OFFSET: &str = "_offset";
const ROW_ID: &str = "_rowId";

fn field(path: &[&str]) -> Expr {
    Expr::column(path.iter().copied())
}
fn tracking(name: &str) -> Expr {
    field(&[TRACKING, name])
}
fn live() -> Predicate {
    Predicate::or_from([0, 1, 4].map(|status| tracking(TRACKING_STATUS).eq(lit(status))))
}
fn absent_or_empty(name: &str) -> Predicate {
    Predicate::or(
        field(&[name]).is_null(),
        Expr::unary(UnaryExpressionOp::ArrayLen, field(&[name])).eq(lit(0)),
    )
}
fn path(expr: Expr) -> Expr {
    Expr::unary(UnaryExpressionOp::UriEncodeFileLocation, expr)
}

fn valid_path(expr: Expr) -> Predicate {
    let matches = |pattern: &str| {
        Predicate::binary(BinaryPredicateOp::RegexMatch, expr.clone(), lit(pattern))
    };
    Predicate::and(
        Predicate::not(matches(r"(^|/)\.{1,2}(/|\z)")),
        Predicate::or(
            Predicate::unary(UnaryPredicateOp::HasUriScheme, expr.clone()),
            matches(r"(?s)^[^/].*\z"),
        ),
    )
}

fn nullable(name: &str, data_type: impl Into<DataType>) -> StructField {
    StructField::nullable(name, data_type)
}

/// Read inline root data and expand live leaf occurrences before normal log reconciliation.
/// Prefix contributions include metadata-deleted entries; pruning is applied only afterwards.
pub(crate) fn metadata_plan(
    checkpoint: &CheckpointAction,
    ctx: &ReadContext,
) -> KernelResult<PlanBuilder> {
    require!(
        checkpoint.content_root_version() == checkpoint.version(),
        KernelError::unsupported("AMT standalone checkpoints with an older content root")
    );
    require!(
        checkpoint.metadata().partition_columns().is_empty(),
        KernelError::unsupported("AMT partition specs are not yet supported")
    );
    let entry = Arc::new(ContentTreeNodeEntry::to_schema_with_content_stats(
        ctx.content_stats(),
    ));
    let root_schema = Arc::new(entry.add([StructField::create_metadata_column(
        OCCURRENCE,
        MetadataColumnSpec::RowIndex,
    )])?);
    let root = PlanBuilder::scan_parquet(
        vec![ScanFile::new(checkpoint.root_filemeta(&ctx.table_root)?)],
        &[],
        root_schema,
    )?
    .validate(
        Predicate::and_from([
            tracking(TRACKING_STATUS).ge(lit(0)),
            tracking(TRACKING_STATUS).le(lit(4)),
            Predicate::or_from([0, 3, 4].map(|kind| field(&[CONTENT_TYPE]).eq(lit(kind)))),
            Predicate::or(Predicate::not(live()), field(&[CONTENT_TYPE]).ne(lit(4))),
        ]),
        "Invalid AMT content/status or unsupported live DeleteManifest",
    )?;

    let inline = root
        .clone()
        .filter(Predicate::and(live(), field(&[CONTENT_TYPE]).eq(lit(0))))?
        .validate(
            Predicate::and(
                tracking(FIRST_ROW_ID).is_not_null(),
                tracking(SEQUENCE_NUMBER).is_not_null(),
            ),
            "AMT root data requires explicit tracking",
        )?;
    let inline = project_adds(inline, ctx, AddFieldSources::root())?;

    let files_schema = Arc::new(StructType::new_unchecked([
        StructField::not_null(LOCATION, DataType::STRING),
        StructField::not_null(FILE_SIZE_IN_BYTES, DataType::LONG),
        StructField::not_null("modified", DataType::LONG),
        nullable("dv", DataType::BINARY),
        StructField::not_null(BASE, DataType::LONG),
        StructField::not_null(SEQUENCE, DataType::LONG),
        StructField::not_null(OCCURRENCE, DataType::LONG),
    ]));
    let files = root
        .filter(Predicate::and(live(), field(&[CONTENT_TYPE]).eq(lit(3))))?
        .validate(
            Predicate::and_from([
                field(&[MANIFEST_INFO, FORMAT_VERSION]).eq(lit(AMT_FORMAT_VERSION)),
                absent_or_empty(COLUMN_FILES),
                tracking(FIRST_ROW_ID).is_not_null(),
                tracking(SEQUENCE_NUMBER).is_not_null(),
                field(&[FILE_SIZE_IN_BYTES]).ge(lit(0i64)),
            ]),
            "Unsupported AMT leaf manifest or missing parent tracking",
        )?
        .validate(
            valid_path(field(&[LOCATION])),
            "Invalid metadata file location",
        )?
        .project(
            Expr::struct_from([
                path(field(&[LOCATION])),
                field(&[FILE_SIZE_IN_BYTES]),
                lit(i64::MAX),
                field(&[MANIFEST_INFO, MANIFEST_DV]),
                tracking(FIRST_ROW_ID),
                tracking(SEQUENCE_NUMBER),
                field(&[OCCURRENCE]),
            ]),
            files_schema.clone(),
        )?;
    let leaf_schema: SchemaRef = Arc::new(entry.add([
        StructField::create_metadata_column(ROW_ID, MetadataColumnSpec::RowIndex),
        StructField::not_null(BASE, DataType::LONG),
        StructField::not_null(SEQUENCE, DataType::LONG),
        StructField::not_null(OCCURRENCE, DataType::LONG),
        StructField::not_null(DELETED, DataType::BOOLEAN),
    ])?);
    let scan = DynamicScan::try_new(
        &files_schema,
        leaf_schema,
        FileType::Parquet,
        ctx.table_root.clone(),
        vec![BASE.to_owned(), SEQUENCE.to_owned(), OCCURRENCE.to_owned()],
        ColumnName::new([LOCATION]),
        ColumnName::new([FILE_SIZE_IN_BYTES]),
        ColumnName::new(["modified"]),
        None,
    )?
    .with_deletion_marker(
        &files_schema,
        ColumnName::new(["dv"]),
        DeletionVectorFormat::MumblingInline,
        DELETED,
    )?;
    let contributes = Predicate::and(
        tracking(TRACKING_STATUS).eq(lit(1)),
        tracking(FIRST_ROW_ID).is_null(),
    );
    let leaves = files
        .dynamic_scan(scan)?
        .validate(
            Predicate::and_from([
                field(&[CONTENT_TYPE]).eq(lit(0)),
                tracking(TRACKING_STATUS).ge(lit(0)),
                tracking(TRACKING_STATUS).le(lit(4)),
                Predicate::or(
                    Predicate::not(contributes.clone()),
                    field(&[RECORD_COUNT]).ge(lit(0i64)),
                ),
                Predicate::or_from([
                    Predicate::not(live()),
                    tracking(TRACKING_STATUS).eq(lit(1)),
                    tracking(SEQUENCE_NUMBER).is_not_null(),
                ]),
            ]),
            "Invalid AMT leaf content, status, record count or sequence number",
        )?
        .project_patch(|patch| {
            patch.append(
                StructField::not_null(CONTRIBUTION, DataType::LONG),
                Expr::case_when([(contributes, field(&[RECORD_COUNT]))], lit(0i64)),
            )
        })?
        .prefix_sum_ordered(
            ColumnName::new([CONTRIBUTION]),
            OFFSET,
            vec![ColumnName::new([OCCURRENCE])],
            ColumnName::new([ROW_ID]),
        )?
        .filter(Predicate::and(
            live(),
            Predicate::not(Predicate::from_expr(field(&[DELETED]))),
        ))?
        .validate(
            Predicate::or(
                tracking(TRACKING_STATUS).eq(lit(1)),
                tracking(FIRST_ROW_ID).is_not_null(),
            ),
            "Live non-Added AMT leaf requires firstRowId",
        )?;
    let sources = AddFieldSources {
        base_row_id: Expr::coalesce([tracking(FIRST_ROW_ID), field(&[BASE]) + field(&[OFFSET])]),
        default_row_commit_version: Expr::coalesce([tracking(SEQUENCE_NUMBER), field(&[SEQUENCE])]),
    };
    PlanBuilder::union_all([inline, project_adds(leaves, ctx, sources)?])
}

fn project_adds(
    plan: PlanBuilder,
    ctx: &ReadContext,
    sources: AddFieldSources,
) -> KernelResult<PlanBuilder> {
    let dv = |name| field(&[DV_INFO, name]);
    let has_dv = field(&[DV_INFO]).is_not_null();
    let plan = plan
        .validate(
            Predicate::and_from([
                // Kernel currently supports unpartitioned Parquet and metadata DVs, but no column files.
                Expr::unary(UnaryExpressionOp::AsciiLower, field(&[FILE_FORMAT]))
                    .eq(lit("parquet")),
                Predicate::or(
                    field(&[PARTITION_SPEC_ID]).is_null(),
                    field(&[PARTITION_SPEC_ID]).eq(lit(0)),
                ),
                absent_or_empty(COLUMN_FILES),
                Predicate::or(tracking(MODIFIED_SNAPSHOT_ID).is_null(), has_dv.clone()),
                Predicate::or(
                    Predicate::not(has_dv.clone()),
                    Predicate::and_from([
                        dv(KEY_METADATA).is_null(),
                        dv(DV_INFO_OFFSET).ge(lit(0i64)),
                        dv(DV_INFO_SIZE_IN_BYTES).ge(lit(8i64)),
                        dv(DV_INFO_CARDINALITY).ge(lit(0i64)),
                    ]),
                ),
            ]),
            "Unsupported AMT data entry or invalid deletion vector",
        )?
        .validate(
            Predicate::and(
                valid_path(field(&[LOCATION])),
                Predicate::or(Predicate::not(has_dv.clone()), valid_path(dv(LOCATION))),
            ),
            "Invalid metadata data/deletion-vector location",
        )?
        .project_patch(|patch| {
            patch
                .append(
                    nullable(ENCODED_PATH_HELPER, DataType::STRING),
                    path(field(&[LOCATION])),
                )
                .append(
                    nullable(DV_STORAGE_TYPE_HELPER, DataType::STRING),
                    Expr::case_when(
                        [
                            (Predicate::not(has_dv), null_lit(DataType::STRING)),
                            (Predicate::has_uri_scheme(dv(LOCATION)), lit("p")),
                        ],
                        lit("r"),
                    ),
                )
                .append(
                    nullable(DV_ABSOLUTE_PATH_HELPER, DataType::STRING),
                    path(dv(LOCATION)),
                )
        })?;
    plan.project(
        build_entry_to_add_expression(ctx, &sources)?,
        ctx.add_schema(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Engine;
    use crate::arrow::array::AsArray as _;
    use crate::content_tree::test_utils::{
        added_data_entry, data_manifest_entry, mumbling_bitmap, write_manifest,
    };
    use crate::engine::arrow_data::EngineDataArrowExt as _;
    use crate::plans::Operation;
    use crate::schema::schema_ref;
    use crate::unit_test_utils::adaptive_metadata_fixtures::{
        checkpoint_action_with_root, setup_adaptive_metadata_table,
    };

    #[test]
    fn generic_path_expressions_match_metadata_reader() -> KernelResult<()> {
        use crate::arrow::array::{Array as _, ArrayRef, StringArray};
        use crate::engine::arrow_expression::evaluate_expression::evaluate_predicate;
        // URI authority, escapes and newlines must retain the ordinary metadata-reader semantics.
        let locations = [
            "",
            "/root",
            ".",
            "..",
            "a/./b",
            "a/../b",
            "a/..",
            "a/.",
            "a/b",
            "a//b",
            "a b",
            "a%2Fb",
            "é",
            "a\nb",
            "a/.\n",
            "1abc:/file",
            "s3://bucket/a",
            "s3://bucket/..",
            "s3://./file",
            "s3://../file",
            "s3://..",
            "s3:../file",
            "s3:a/../file",
            "s3:foo",
            "file:/a",
            "file:///a",
            "s3:",
            "s3://bucket/a?b#c",
            "a/.hidden",
            "a/...",
            "a/..hidden",
        ];
        let batch = crate::arrow::array::RecordBatch::try_from_iter([(
            "path",
            Arc::new(StringArray::from(locations.to_vec())) as ArrayRef,
        )])?;
        let actual = evaluate_predicate(&valid_path(field(&["path"])), &batch, false)?;
        for (row, location) in locations.iter().enumerate() {
            assert!(!actual.is_null(row));
            assert_eq!(
                actual.value(row),
                crate::amt_path_util::amt_location_to_add_path(location).is_ok(),
                "{location:?}"
            );
        }
        Ok(())
    }

    #[rstest::rstest]
    #[case::no_mask(None)]
    #[case::first_masked(Some(0))]
    #[case::middle_masked(Some(1))]
    #[case::last_masked(Some(2))]
    fn marked_manifest_prefix_precedes_filter(#[case] masked: Option<u32>) -> crate::Result<()> {
        // GIVEN: two occurrences of the same leaf, with different parent tracking ranges.
        let (engine, _) = setup_adaptive_metadata_table();
        let table_root = Url::parse("memory:///").unwrap();
        let entries: Vec<_> = ["a", "b", "c"]
            .into_iter()
            .map(|name| {
                let mut entry = added_data_entry(name, 1, 10, 0, 0);
                entry.tracking.first_row_id = None;
                entry.tracking.sequence_number = None;
                entry
            })
            .collect();
        let leaf = write_manifest(&engine, table_root.join("leaf.parquet").unwrap(), &entries);
        let parents: Vec<_> = [(100, 7), (1000, 9)]
            .into_iter()
            .map(|(first, sequence)| {
                let mut parent =
                    data_manifest_entry("leaf.parquet", leaf.size as i64, TrackingStatus::Added);
                parent.tracking.first_row_id = Some(first);
                parent.tracking.sequence_number = Some(sequence);
                parent.manifest_info.as_mut().unwrap().dv =
                    masked.map(|row| mumbling_bitmap(&[row]));
                parent
            })
            .collect();
        let root = write_manifest(&engine, table_root.join("root.parquet").unwrap(), &parents);
        let checkpoint = checkpoint_action_with_root("root.parquet", root.size as i64, 1)?;
        let ctx = ReadContext {
            table_root,
            modification_time: 1,
            data_change: false,
            stats: None,
        };
        let projected =
            schema_ref! { nullable "path": STRING, nullable "id": LONG, nullable "version": LONG };

        // WHEN: the plan expands, marks, prefixes and only then removes manifest entries.
        let plan = metadata_plan(&checkpoint, &ctx)?
            .project(
                Expr::struct_from([
                    field(&["add", "path"]),
                    field(&["add", "baseRowId"]),
                    field(&["add", "defaultRowCommitVersion"]),
                ]),
                projected,
            )?
            .build()?;
        let wire = crate::plans::proto::plan::Plan::from(&plan);
        assert!(
            !format!("{wire:?}").contains("Unknown("),
            "AMT plan lost an expression"
        );
        let batches = engine
            .plan_executor()
            .unwrap()
            .execute_op(Operation::QueryPlan(plan))?
            .into_data()?;
        let mut actual = Vec::new();
        for batch in batches {
            let batch = batch?.try_into_record_batch()?;
            for row in 0..batch.num_rows() {
                actual.push((
                    batch.column(0).as_string::<i32>().value(row).to_owned(),
                    batch
                        .column(1)
                        .as_primitive::<crate::arrow::datatypes::Int64Type>()
                        .value(row),
                    batch
                        .column(2)
                        .as_primitive::<crate::arrow::datatypes::Int64Type>()
                        .value(row),
                ));
            }
        }

        // THEN: masked entries consume their original range; each occurrence starts at its parent.
        let expected: Vec<_> = [(100, 7), (1000, 9)]
            .into_iter()
            .flat_map(|(first, sequence)| {
                ["a", "b", "c"]
                    .into_iter()
                    .enumerate()
                    .filter(move |(row, _)| Some(*row as u32) != masked)
                    .map(move |(row, name)| (name.to_owned(), first + row as i64 * 10, sequence))
            })
            .collect();
        assert_eq!(actual, expected);
        Ok(())
    }
    #[rstest::rstest]
    #[case("parent_id")]
    #[case("parent_sequence")]
    #[case("manifest_version")]
    #[case("leaf_id")]
    #[case("leaf_sequence")]
    #[case("negative_count")]
    #[case("masked_negative_count")]
    #[case("overflow")]
    #[case("masked_overflow")]
    #[case("bad_bitmap")]
    #[case("bitmap_past_end")]
    fn invalid_manifest_fails_before_emitting_candidates(
        #[case] problem: &str,
    ) -> crate::Result<()> {
        // GIVEN: one malformed leaf or parent, including failures hidden by a metadata DV.
        let (engine, _) = setup_adaptive_metadata_table();
        let table_root = Url::parse("memory:///").unwrap();
        let mut entry = added_data_entry("data.parquet", 1, 10, 0, 0);
        entry.tracking.first_row_id = None;
        entry.tracking.sequence_number = None;
        match problem {
            "leaf_id" => {
                entry.tracking.status = TrackingStatus::Existing;
                entry.tracking.sequence_number = Some(1);
            }
            "leaf_sequence" => entry.tracking.status = TrackingStatus::Existing,
            "negative_count" | "masked_negative_count" => entry.record_count = -1,
            _ => {}
        }
        let entries = match problem {
            "overflow" | "masked_overflow" => vec![entry.clone(), entry],
            _ => vec![entry],
        };
        let leaf = write_manifest(&engine, table_root.join("leaf.parquet").unwrap(), &entries);
        let mut parent =
            data_manifest_entry("leaf.parquet", leaf.size as i64, TrackingStatus::Added);
        match problem {
            "parent_id" => parent.tracking.first_row_id = None,
            "parent_sequence" => parent.tracking.sequence_number = None,
            "manifest_version" => parent.manifest_info.as_mut().unwrap().format_version = -1,
            "overflow" | "masked_overflow" => parent.tracking.first_row_id = Some(i64::MAX),
            _ => {}
        }
        parent.manifest_info.as_mut().unwrap().dv = match problem {
            "masked_negative_count" | "masked_overflow" => Some(mumbling_bitmap(&[0])),
            "bad_bitmap" => Some(vec![0].into()),
            "bitmap_past_end" => Some(mumbling_bitmap(&[1])),
            _ => None,
        };
        let root = write_manifest(&engine, table_root.join("root.parquet").unwrap(), &[parent]);
        let checkpoint = checkpoint_action_with_root("root.parquet", root.size as i64, 1)?;
        let ctx = ReadContext {
            table_root,
            modification_time: 1,
            data_change: false,
            stats: None,
        };
        // WHEN: execute the candidate-file plan.
        let result = engine
            .plan_executor()
            .unwrap()
            .execute_op(Operation::QueryPlan(
                metadata_plan(&checkpoint, &ctx)?.build()?,
            ))
            .and_then(|result| result.into_data())
            .and_then(|data| data.collect::<KernelResult<Vec<_>>>());
        // THEN: invalid tracking, arithmetic and physical bitmap positions are rejected.
        assert!(result.is_err(), "accepted {problem}");
        Ok(())
    }
}
