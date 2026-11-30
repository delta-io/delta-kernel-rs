use StagedAction::{Add, AddWithStats, DvUpdate, Remove};
use rstest::rstest;

use super::*;
use crate::actions::deletion_vector::DeletionVectorDescriptor;
use crate::arrow::compute::concat_batches;
use crate::engine::arrow_data::{ArrowEngineData, EngineDataArrowExt};
use crate::engine::sync::plan::SyncPlanExecutor;
use crate::expressions::{col, lit};
use crate::plans::{Operation, PlanExecutor, ScopedPlanExecutor};
use crate::scan::scan_row_schema;
use crate::schema::{SchemaStructPatchBuilder, schema_ref};
use crate::transaction::declarative::test_utils::{
    STATS_SCHEMA, StagedAction, StagedRelations, Stats, fields_input,
};

fn run_checks(checks: CheckList, actions: &[StagedAction]) -> KernelResult<()> {
    let executor = SyncPlanExecutor::default().get_scoped();
    let staged = StagedRelations::stage(&executor, actions)?;
    let plan = build_plan(&staged.inputs(), &checks, &STATS_SCHEMA)?;
    let results = executor
        .execute_op(Operation::QueryPlan(plan))?
        .into_data()?;
    validate_result(results, &checks)
}

fn assert_result(result: KernelResult<()>, expected_error: Option<&str>) -> KernelResult<()> {
    if let Some(message) = expected_error {
        let error = result.unwrap_err();
        assert!(
            matches!(error, KernelError::InvalidTransactionState(_)),
            "{error}"
        );
        assert!(error.to_string().contains(message), "{error}");
    } else {
        result?;
    }
    Ok(())
}

#[rstest]
#[case::empty(&[], None)]
#[case::valid(&[Add(Some("part"), Some(0), Some(-1))], None)]
#[case::missing_path(&[Add(None, Some(1), Some(1))], Some("missing required field 'path'"))]
#[case::all_null(&[Add(None, None, None)], Some("missing required field 'path'"))]
#[case::empty_path(&[Add(Some(""), Some(1), Some(1))], Some("empty path"))]
#[case::missing_size(&[Add(Some("part"), None, Some(1))], Some("missing required field 'size'"))]
#[case::negative_size(&[Add(Some("part"), Some(-1), Some(1))], Some("negative size -1"))]
#[case::missing_modified(&[Add(Some("part"), Some(1), None)],
    Some("missing required field 'modificationTime'"))]
#[case::ignores_removes(&[Remove(None)], None)]
#[case::mixed(&[Remove(Some("removed")), Add(Some("part"), None, Some(1))],
    Some("missing required field 'size'"))]
#[case::first_failure(&[
    Add(Some("good"), Some(1), Some(1)), Add(Some("missing-size"), None, Some(1)),
    Add(Some("negative-size"), Some(-7), Some(1)),
], Some("AddFile for 'missing-size' is missing required field 'size'"))]
#[case::first_failure_all_null(&[
    Add(Some("good"), Some(1), Some(1)), Add(None, None, None),
    Add(Some("negative-size"), Some(-7), Some(1)),
], Some("AddFile with missing path is missing required field 'path'"))]
fn add_file_fields(
    #[case] actions: &[StagedAction],
    #[case] error: Option<&str>,
) -> KernelResult<()> {
    assert_result(
        run_checks(vec![Box::new(AddFileFieldsCheck)], actions),
        error,
    )
}

const fn dv_update(path: Option<&'static str>, has_dv: bool, with_file: bool) -> StagedAction {
    dv_update_with_rows(path, has_dv, if with_file { 1 } else { 0 })
}

const fn dv_update_with_rows(
    path: Option<&'static str>,
    has_dv: bool,
    existing_rows: usize,
) -> StagedAction {
    DvUpdate {
        path,
        has_dv,
        existing_rows,
    }
}

#[rstest]
#[case::empty(&[], None)]
#[case::remove(&[Remove(Some("part"))], None)]
#[case::remove_missing_id(&[Remove(None)],
    Some("A row of remove_files_ref is missing required field 'file_id'"))]
#[case::remove_empty_id(&[Remove(Some(""))],
    Some("A row of remove_files_ref has an empty 'file_id'"))]
#[case::dv_update(&[dv_update(Some("part"), true, true)], None)]
#[case::dv_update_missing_path(&[dv_update(None, true, true)],
    Some("A row of update_deletion_vectors_ref is missing required field 'path'"))]
#[case::dv_update_empty_path(&[dv_update(Some(""), true, true)],
    Some("A row of update_deletion_vectors_ref has an empty 'path'"))]
#[case::dv_update_missing_dv(&[dv_update(Some("part"), false, true)],
    Some("The row of update_deletion_vectors_ref for 'part' has a null 'deletionVector'"))]
#[case::ignores_adds(&[Add(None, None, None)], None)]
#[case::mixed(&[Add(Some("added"), Some(1), Some(1)), Remove(Some("removed")),
    dv_update(Some("updated"), false, true)], Some("has a null 'deletionVector'"))]
fn staged_file_fields(
    #[case] actions: &[StagedAction],
    #[case] error: Option<&str>,
) -> KernelResult<()> {
    assert_result(
        run_checks(vec![Box::new(StagedFileFieldsCheck)], actions),
        error,
    )
}

#[rstest]
#[case::empty(&[], None)]
#[case::distinct_files(&[Remove(Some("a")), dv_update(Some("c"), true, true)], None)]
#[case::removes_twice(&[Remove(Some("f")), Remove(Some("f"))],
    Some("remove_files_ref stages the file for 'f' more than once"))]
#[case::dv_updates_twice(&[dv_update(Some("f"), true, true), dv_update(Some("f"), true, true)],
    Some("update_deletion_vectors_ref stages the file for 'f' more than once"))]
#[case::remove_and_dv_update(&[Remove(Some("f")), dv_update(Some("f"), true, true)],
    Some("The file for 'f' is staged by more than one of"))]
#[case::distinct_adds(&[Add(Some("f"), Some(1), Some(1)), Add(Some("g"), Some(1), Some(1))], None)]
#[case::adds_twice(&[Add(Some("f"), Some(1), Some(1)), Add(Some("f"), Some(1), Some(1))],
    Some("Transaction contains multiple AddFile actions for path 'f'"))]
#[case::add_and_remove(&[Add(Some("f"), Some(1), Some(1)), Remove(Some("f"))],
    Some("Transaction contains AddFile and a staged change for path 'f'"))]
#[case::add_and_dv_update(&[Add(Some("f"), Some(1), Some(1)), dv_update(Some("f"), true, true)],
    Some("Transaction contains AddFile and a staged change for path 'f'"))]
fn staged_file_once(
    #[case] actions: &[StagedAction],
    #[case] error: Option<&str>,
) -> KernelResult<()> {
    assert_result(
        run_checks(vec![Box::new(StagedFileOnceCheck)], actions),
        error,
    )
}

#[rstest]
#[case::empty(&[], None)]
#[case::matched(&[dv_update(Some("part"), true, true)], None)]
#[case::unmatched(&[dv_update(Some("part"), true, false)],
    Some("update_deletion_vectors_ref has no existing data file row for 'part'"))]
#[case::two_rows_for_one_file(&[dv_update_with_rows(Some("part"), true, 2)],
    Some("update_deletion_vectors_ref has 2 existing data file rows for 'part'"))]
#[case::ignores_other_changes(&[Remove(Some("part")), dv_update(Some("other"), true, true)], None)]
fn dv_update_file(
    #[case] actions: &[StagedAction],
    #[case] error: Option<&str>,
) -> KernelResult<()> {
    assert_result(
        run_checks(vec![Box::new(DvUpdateFileCheck)], actions),
        error,
    )
}

#[rstest]
#[case::empty(&[], None)]
#[case::adds(&[Add(Some("part"), Some(1), Some(1))], None)]
#[case::ignores_invalid_adds(&[Add(None, None, None)], None)]
#[case::removes(&[Remove(Some("part"))], Some("cannot remove file for 'part'"))]
#[case::missing_id(&[Remove(None)], Some("cannot remove file with missing path"))]
#[case::dv_updates(&[dv_update(Some("part"), true, true)],
    Some("cannot change the deletion vector of file for 'part'"))]
#[case::mixed(&[Add(Some("added"), Some(1), Some(1)), Remove(Some("part"))],
    Some("cannot remove file for 'part'"))]
fn append_only(#[case] actions: &[StagedAction], #[case] error: Option<&str>) -> KernelResult<()> {
    assert_result(run_checks(vec![Box::new(AppendOnlyCheck)], actions), error)
}

const fn stats(nr: Option<i64>, nc: Option<i64>, min: Option<i64>, max: Option<i64>) -> Stats {
    Stats {
        num_records: nr,
        null_count: nc,
        min,
        max,
        null_parent: false,
    }
}

#[rstest]
#[case::empty(&[], None)]
#[case::missing(&[AddWithStats("part", stats(None, None, None, None))], Some("numRecords"))]
#[case::negative(&[AddWithStats("part", stats(Some(-1), None, None, None))],
    Some("AddFile for 'part' has negative numRecords -1"))]
#[case::zero(&[AddWithStats("part", stats(Some(0), None, None, None))], None)]
#[case::positive(&[AddWithStats("part", stats(Some(1), None, None, None))], None)]
#[case::null_parent(&[AddWithStats("part", Stats {
    null_parent: true, ..stats(Some(1), Some(0), Some(1), Some(2))
})], Some("numRecords"))]
#[case::ignores_removes(&[Remove(Some("part"))], None)]
#[case::mixed(&[Remove(Some("removed")),
    AddWithStats("part", stats(None, None, None, None))], Some("numRecords"))]
fn record_count_is_present_and_non_negative(
    #[case] actions: &[StagedAction],
    #[case] error: Option<&str>,
) -> KernelResult<()> {
    assert_result(run_checks(vec![Box::new(NumRecordsCheck)], actions), error)
}

#[rstest]
#[case::empty(&[], None)]
#[case::missing(&[AddWithStats("part", stats(None, None, None, None))],
    Some("[nullCount, minValues, maxValues]"))]
#[case::empty_file(&[AddWithStats("part", stats(Some(0), Some(0), None, None))], None)]
#[case::all_null(&[AddWithStats("part", stats(Some(3), Some(3), None, None))], None)]
#[case::no_record_count(&[AddWithStats("part", stats(None, Some(1), Some(2), Some(4)))], None)]
#[case::no_null_count(&[AddWithStats("part", stats(Some(3), None, Some(2), Some(4)))],
    Some("[nullCount]"))]
#[case::no_min(&[AddWithStats("part", stats(Some(3), Some(1), None, Some(4)))],
    Some("[minValues]"))]
#[case::no_max(&[AddWithStats("part", stats(Some(3), Some(1), Some(2), None))],
    Some("[maxValues]"))]
#[case::present(&[AddWithStats("part", stats(Some(3), Some(1), Some(2), Some(5)))], None)]
#[case::null_parent(&[AddWithStats("part", Stats {
    null_parent: true, ..stats(Some(1), Some(0), Some(1), Some(2))
})], Some("[nullCount, minValues, maxValues]"))]
#[case::ignores_removes(&[Remove(Some("part"))], None)]
#[case::mixed(&[Remove(Some("removed")),
    AddWithStats("part", stats(Some(3), Some(1), None, Some(4)))], Some("[minValues]"))]
fn clustering_statistics(
    #[case] actions: &[StagedAction],
    #[case] error: Option<&str>,
) -> KernelResult<()> {
    let column = ColumnName::new(["physical.id"]);
    let check = ClusteringStatsCheck::new([(column, DataType::LONG)])?;
    assert_eq!(check.name(), "add_clustering_stats");
    assert_result(run_checks(vec![Box::new(check)], actions), error)
}

#[rstest]
#[case::present(false, false, None)]
#[case::first_column_missing(true, false, Some("physical.id"))]
#[case::nested_column_missing(false, true, Some("physical.tag"))]
#[case::both_missing(true, true, Some("physical.id"))]
fn clustering_statistics_identify_failing_physical_column(
    #[case] missing_id_min: bool,
    #[case] missing_tag_min: bool,
    #[case] expected_column: Option<&str>,
    #[values(false, true)] extra_and_reordered_fields: bool,
) -> KernelResult<()> {
    let stats_schema = schema_ref! {
        nullable "numRecords": LONG,
        nullable "nullCount": {
            nullable "physical.id": LONG,
            nullable "parent": { nullable "physical.tag": LONG },
        },
        nullable "minValues": {
            nullable "physical.id": LONG,
            nullable "parent": { nullable "physical.tag": STRING },
        },
        nullable "maxValues": {
            nullable "physical.id": LONG,
            nullable "parent": { nullable "physical.tag": STRING },
        },
    };
    let source_schema = schema_ref! {
        nullable "path": STRING,
        nullable "size": LONG,
        nullable "modificationTime": LONG,
        nullable "stats": (stats_schema.clone()),
    };
    let input = PlanBuilder::values(
        schema_ref! { nullable "id_min": LONG, nullable "tag_min": STRING },
        vec![vec![
            if missing_id_min {
                Scalar::Null(DataType::LONG)
            } else {
                1i64.into()
            },
            if missing_tag_min {
                Scalar::Null(DataType::STRING)
            } else {
                "a".into()
            },
        ]],
    )?
    .project(
        Expression::struct_from([
            lit("part"),
            lit(1i64),
            lit(1i64),
            Expression::struct_from([
                lit(3i64),
                Expression::struct_from([lit(0i64), Expression::struct_from([lit(0i64)])]),
                Expression::struct_from([
                    col!("id_min"),
                    Expression::struct_from([col!("tag_min")]),
                ]),
                Expression::struct_from([lit(4i64), Expression::struct_from([lit("z")])]),
            ]),
        ]),
        source_schema,
    )?;
    let input = if extra_and_reordered_fields {
        input.project_patch(|patch| {
            patch
                .drop("path")
                .append(
                    StructField::nullable("path", DataType::STRING),
                    col!("path"),
                )
                .prepend(
                    StructField::nullable("clusteringProvider", DataType::STRING),
                    lit("liquid"),
                )
        })?
    } else {
        input
    };
    let executor = SyncPlanExecutor::default().get_scoped();
    let source = executor.execute_and_retain("adds", input.build()?)?;
    let checks: CheckList = vec![
        Box::new(AddFileFieldsCheck),
        Box::new(ClusteringStatsCheck::new([
            (ColumnName::new(["physical.id"]), DataType::LONG),
            (
                ColumnName::new(["parent", "physical.tag"]),
                DataType::STRING,
            ),
        ])?),
    ];
    let staged = StagedRelations {
        adds: vec![source],
        ..Default::default()
    };
    let plan = build_plan(&staged.inputs(), &checks, &stats_schema)?;
    assert_eq!(plan.schema, *RESULT_SCHEMA);
    let results = executor
        .execute_op(Operation::QueryPlan(plan))?
        .into_data()?;
    let result = validate_result(results, &checks);
    if let Some(column) = expected_column {
        let error = result.unwrap_err();
        assert!(
            matches!(error, KernelError::InvalidTransactionState(_)),
            "{error}"
        );
        assert!(error.to_string().contains("AddFile for 'part'"), "{error}");
        assert!(error.to_string().contains(column), "{error}");
        assert!(error.to_string().contains("[minValues]"), "{error}");
    } else {
        result?;
    }
    Ok(())
}

#[test]
fn common_input_schema_keeps_table_statistics_independently_of_checks() -> KernelResult<()> {
    let stats_schema = schema_ref! {
        nullable "numRecords": LONG,
        nullable "minValues": { nullable "unused_by_checks": DOUBLE },
    };
    let staged = StagedRelations::default();
    let input = build_input(&staged.inputs(), &stats_schema, &[])?.build()?;
    assert_eq!(
        input
            .schema
            .field_at(&ColumnName::new(["add", "stats"]))?
            .data_type(),
        &DataType::from(stats_schema.clone()),
    );
    for check in [
        Box::new(AddFileFieldsCheck) as Box<dyn DynStagedDataCheck>,
        Box::new(AppendOnlyCheck),
    ] {
        let plan = build_plan(&staged.inputs(), &[check], &stats_schema)?;
        assert_eq!(plan.schema, *RESULT_SCHEMA);
    }
    Ok(())
}

#[test]
fn input_column_through_a_non_struct_field_fails_with_the_path_error() {
    let new_dvs = RelationRef::new(
        "new_dvs",
        schema_ref! { nullable "path": STRING, nullable "deletionVector": STRING },
    );
    let result = ensure_input_columns(&new_dvs, &DV_UPDATE_INPUT_SCHEMA);
    assert!(
        matches!(
            &result,
            Err(KernelError::Generic(message)) if message.contains("is not a struct")
        ),
        "{result:?}"
    );
}

#[rstest]
#[case::add_missing_path("add", SchemaStructPatchBuilder::new().drop("path"), "path")]
#[case::add_missing_size("add", SchemaStructPatchBuilder::new().drop("size"), "size")]
#[case::add_missing_time("add", SchemaStructPatchBuilder::new().drop("modificationTime"),
    "modificationTime")]
#[case::add_missing_stats("add", SchemaStructPatchBuilder::new().drop("stats"), "stats")]
#[case::add_wrong_size_type("add", SchemaStructPatchBuilder::new()
    .replace("size", StructField::nullable("size", DataType::STRING)), "Unexpected input type at size")]
#[case::add_wrong_stat_type("add", SchemaStructPatchBuilder::new()
    .replace_at(["stats"], "numRecords", StructField::nullable("numRecords", DataType::STRING)),
    "Unexpected input type at stats.numRecords")]
#[case::remove_missing_id("remove", SchemaStructPatchBuilder::new().drop("file_id"), "file_id")]
#[case::remove_wrong_id_type("remove", SchemaStructPatchBuilder::new()
    .replace("file_id", StructField::nullable("file_id", DataType::LONG)),
    "Unexpected input type at file_id")]
#[case::new_dv_missing_dv("new_dv", SchemaStructPatchBuilder::new().drop("deletionVector"),
    "deletionVector")]
#[case::new_dv_wrong_path_type("new_dv", SchemaStructPatchBuilder::new()
    .replace("path", StructField::nullable("path", DataType::LONG)), "Unexpected input type at path")]
#[case::dv_file_missing_path("dv_file", SchemaStructPatchBuilder::new().drop("path"), "path")]
#[case::dv_file_missing_size("dv_file", SchemaStructPatchBuilder::new().drop("size"), "size")]
fn rejects_missing_or_mistyped_input_columns(
    #[case] input: &str,
    #[case] patch: SchemaStructPatchBuilder,
    #[case] expected_error: &str,
) -> KernelResult<()> {
    let dv_schema = schema_ref! {
        nullable "path": STRING,
        nullable "deletionVector": (DeletionVectorDescriptor::to_schema()),
    };
    let files_schema = schema_ref! {
        nullable "path": STRING,
        nullable "size": LONG,
        nullable "deletionVector": (DeletionVectorDescriptor::to_schema()),
    };
    let schema = match input {
        "add" => {
            fields_input(Some("part"), Some(1), Some(1))?
                .build()?
                .schema
        }
        "remove" => schema_ref! { nullable "file_id": STRING },
        "new_dv" => dv_schema.clone(),
        _ => files_schema.clone(),
    };
    let invalid = RelationRef::new("invalid", Arc::new(patch.build(&schema)?));
    let valid_dvs = RelationRef::new("valid_dvs", dv_schema);
    let valid_files = RelationRef::new("valid_files", files_schema);
    let mut staged = StagedRelations::default();
    match input {
        "add" => staged.adds.push(invalid),
        "remove" => staged.removes.push(invalid),
        "new_dv" => staged.dv_updates.push((invalid, valid_files)),
        _ => staged.dv_updates.push((valid_dvs, invalid)),
    }
    // The stats leaves are read only by the checks that need them, so NumRecordsCheck runs here.
    let checks: CheckList = vec![
        Box::new(AddFileFieldsCheck),
        Box::new(StagedFileFieldsCheck),
        Box::new(NumRecordsCheck),
    ];
    let error = build_plan(&staged.inputs(), &checks, &STATS_SCHEMA).unwrap_err();
    assert!(
        matches!(&error, KernelError::Schema(message) if message.contains(expected_error)),
        "{error:?}"
    );
    Ok(())
}

#[test]
fn scan_row_relation_staged_as_add_fails_on_its_first_unknown_column() -> KernelResult<()> {
    let staged = StagedRelations {
        adds: vec![RelationRef::new("scan_rows", scan_row_schema())],
        ..Default::default()
    };
    let checks: CheckList = vec![Box::new(AddFileFieldsCheck)];
    let error = build_plan(&staged.inputs(), &checks, &STATS_SCHEMA).unwrap_err();
    assert!(matches!(error, KernelError::Schema(_)), "{error}");
    assert!(
        error.to_string().contains("has column 'deletionVector'"),
        "{error}"
    );
    Ok(())
}

#[rstest]
fn empty_inputs(#[values(false, true)] with_source: bool) -> KernelResult<()> {
    let executor = SyncPlanExecutor::default().get_scoped();
    let checks: CheckList = vec![
        Box::new(AddFileFieldsCheck),
        Box::new(StagedFileFieldsCheck),
        Box::new(StagedFileOnceCheck),
    ];
    let mut staged = StagedRelations::default();
    if with_source {
        let schema = fields_input(None, None, None)?.build()?.schema;
        let empty = |schema| -> KernelResult<RelationRef> {
            executor.execute_and_retain("empty", PlanBuilder::values(schema, vec![])?.build()?)
        };
        staged.adds.push(empty(schema)?);
        staged
            .removes
            .push(empty(schema_ref! { nullable "file_id": STRING })?);
    }
    let plan = build_plan(&staged.inputs(), &checks, &STATS_SCHEMA)?;
    let results = executor
        .execute_op(Operation::QueryPlan(plan))?
        .into_data()?;
    validate_result(results, &checks)
}

#[rstest]
#[case::no_batches(&[], false, Some("Expected exactly one pre-commit validation row, but got 0"))]
#[case::empty_batch(&[0], false, Some("Expected exactly one pre-commit validation row, but got 0"))]
#[case::one_row(&[1], false, None)]
#[case::leading_empty_batch(&[0, 1], false, None)]
#[case::trailing_empty_batch(&[1, 0], false, None)]
#[case::surrounding_empty_batches(&[0, 1, 0], false, None)]
#[case::multiple_rows_in_batch(&[2], false,
    Some("Expected exactly one pre-commit validation row, but got 2"))]
#[case::multiple_rows_across_batches(&[1, 1], false,
    Some("Expected exactly one pre-commit validation row, but got 2"))]
#[case::late_stream_error(&[1], true, Some("late stream error"))]
#[case::late_stream_error_after_empty(&[1, 0], true, Some("late stream error"))]
#[case::late_stream_error_after_multiple_rows(&[1, 1], true, Some("late stream error"))]
#[case::first_stream_error(&[], true, Some("late stream error"))]
fn summary_stream_exhaustion(
    #[case] batch_sizes: &[usize],
    #[case] late_error: bool,
    #[case] expected_error: Option<&str>,
    #[values(false, true)] invalid_size: bool,
) -> KernelResult<()> {
    let checks: CheckList = vec![Box::new(AddFileFieldsCheck)];
    let executor = SyncPlanExecutor::default().get_scoped();
    let source = executor.execute_and_retain(
        "adds",
        fields_input(
            Some("part"),
            Some(if invalid_size { -1 } else { 1 }),
            Some(1),
        )?
        .build()?,
    )?;
    let staged = StagedRelations {
        adds: vec![source],
        ..Default::default()
    };
    let plan = build_plan(&staged.inputs(), &checks, &STATS_SCHEMA)?;
    let template = executor
        .execute_op(Operation::QueryPlan(plan))?
        .into_data()?
        .next()
        .unwrap()?
        .try_into_record_batch()?;
    let mut stream: Vec<KernelResult<Box<dyn EngineData>>> = batch_sizes
        .iter()
        .map(|size| {
            let batch = concat_batches(&template.schema(), std::iter::repeat_n(&template, *size))?;
            Ok(Box::new(ArrowEngineData::from(batch)) as Box<dyn EngineData>)
        })
        .collect();
    if late_error {
        stream.push(Err(KernelError::generic("late stream error")));
    }
    let result = validate_result(stream.into_iter(), &checks);
    match expected_error {
        // The injected stream error is generic. Every other expected error is a bad summary.
        Some(message) => {
            let error = result.unwrap_err();
            let error = error.without_backtrace();
            if late_error {
                assert!(matches!(error, KernelError::Generic(_)), "{error}");
            } else {
                assert!(matches!(error, KernelError::InternalError(_)), "{error}");
            }
            assert!(error.to_string().contains(message), "{error}");
        }
        None if invalid_size => assert_result(result, Some("negative size -1"))?,
        None => result?,
    }
    Ok(())
}
