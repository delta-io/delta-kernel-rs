use rstest::rstest;

use super::*;
use crate::EngineData;
use crate::arrow::compute::concat_batches;
use crate::engine::arrow_data::{ArrowEngineData, EngineDataArrowExt};
use crate::engine::sync::plan::SyncPlanExecutor;
use crate::expressions::{MapData, Scalar, col, lit};
use crate::plans::{Operation, PlanExecutor, PlanExecutorExt as _, PlanResult, ScopedPlanExecutor};
use crate::schema::{MapType, SchemaStructPatchBuilder, schema_ref};
use crate::transaction::declarative::test_utils::{
    STATS_SCHEMA, StagedAction, Stats, add, add_input, add_with_partition_values, add_with_stats,
    fields_input, make_ref, remove, remove_with_dv,
};
use crate::unit_test_utils::assert_result_error_with_message;

// Control batch boundaries and late errors while exercising typed execution and validation.
struct StreamPlanExecutor(std::sync::Mutex<Option<PlanResult>>);

impl PlanExecutor for StreamPlanExecutor {
    fn execute_op(&self, _op: Operation) -> KernelResult<PlanResult> {
        Ok(self.0.lock().unwrap().take().unwrap())
    }
}

fn run_checks(checks: CheckList, actions: &[StagedAction]) -> KernelResult<()> {
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut adds = Vec::new();
    let mut removes = Vec::new();
    for action in actions {
        let relation = make_ref(&executor, std::slice::from_ref(action))?;
        match action {
            StagedAction::Add { .. } => adds.push(relation),
            StagedAction::Remove { .. } => removes.push(relation),
        }
    }
    let plan = build_plan(&adds, &removes, &checks, &STATS_SCHEMA)?;
    let summary = executor.execute_plan_into(plan)?;
    validate_result(summary, &checks)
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
#[case::valid(&[add(Some("part"), Some(0), Some(-1))], None)]
#[case::missing_path(&[add(None, Some(1), Some(1))], Some("missing required field 'path'"))]
#[case::all_null(&[add(None, None, None)], Some("missing required field 'path'"))]
#[case::empty_path(&[add(Some(""), Some(1), Some(1))], Some("empty path"))]
#[case::missing_size(&[add(Some("part"), None, Some(1))], Some("missing required field 'size'"))]
#[case::negative_size(&[add(Some("part"), Some(-1), Some(1))], Some("negative size -1"))]
#[case::missing_modified(&[add(Some("part"), Some(1), None)],
    Some("missing required field 'modificationTime'"))]
#[case::ignores_removes(&[remove(None, None)], None)]
#[case::mixed(&[remove(Some("removed"), Some(1)), add(Some("part"), None, Some(1))],
    Some("missing required field 'size'"))]
#[case::first_failure(&[
    add(Some("good"), Some(1), Some(1)), add(Some("missing-size"), None, Some(1)),
    add(Some("negative-size"), Some(-7), Some(1)),
], Some("AddFile for 'missing-size' is missing required field 'size'"))]
#[case::first_failure_all_null(&[
    add(Some("good"), Some(1), Some(1)), add(None, None, None),
    add(Some("negative-size"), Some(-7), Some(1)),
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

#[rstest]
#[case::empty(&[], None)]
#[case::valid(&[remove(Some("part"), Some(0))], None)]
#[case::missing_path(&[remove(None, Some(1))], Some("missing required field 'path'"))]
#[case::all_null(&[remove(None, None)], Some("missing required field 'path'"))]
#[case::empty_path(&[remove(Some(""), Some(1))], Some("empty path"))]
#[case::missing_size(&[remove(Some("part"), None)], Some("missing required field 'size'"))]
#[case::negative_size(&[remove(Some("part"), Some(-1))], Some("negative size -1"))]
#[case::ignores_adds(&[add(None, None, None)], None)]
#[case::mixed(&[add(Some("added"), Some(1), Some(1)), remove(Some("part"), None)],
    Some("missing required field 'size'"))]
fn remove_file_fields(
    #[case] actions: &[StagedAction],
    #[case] error: Option<&str>,
) -> KernelResult<()> {
    assert_result(
        run_checks(vec![Box::new(RemoveFileFieldsCheck)], actions),
        error,
    )
}

#[rstest]
#[case::empty(&[], None)]
#[case::adds(&[add(Some("part"), Some(1), Some(1))], None)]
#[case::ignores_invalid_adds(&[add(None, None, None)], None)]
#[case::removes(&[remove(Some("part"), Some(0))], Some("cannot remove file for 'part'"))]
#[case::missing_path(&[remove(None, None)], Some("cannot remove file with missing path"))]
#[case::mixed(&[add(Some("added"), Some(1), Some(1)), remove(Some("part"), Some(1))],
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
#[case::missing(&[add_with_stats("part", stats(None, None, None, None))], Some("numRecords"))]
#[case::negative(&[add_with_stats("part", stats(Some(-1), None, None, None))],
    Some("AddFile for 'part' has negative numRecords -1"))]
#[case::zero(&[add_with_stats("part", stats(Some(0), None, None, None))], None)]
#[case::positive(&[add_with_stats("part", stats(Some(1), None, None, None))], None)]
#[case::null_parent(&[add_with_stats("part", Stats {
    null_parent: true, ..stats(Some(1), Some(0), Some(1), Some(2))
})], Some("numRecords"))]
#[case::ignores_removes(&[remove(Some("part"), Some(1))], None)]
#[case::mixed(&[remove(Some("removed"), Some(1)),
    add_with_stats("part", stats(None, None, None, None))], Some("numRecords"))]
fn record_count_is_present_and_non_negative(
    #[case] actions: &[StagedAction],
    #[case] error: Option<&str>,
) -> KernelResult<()> {
    assert_result(run_checks(vec![Box::new(NumRecordsCheck)], actions), error)
}

#[rstest]
#[case::empty(&[], None)]
#[case::missing(&[add_with_stats("part", stats(None, None, None, None))],
    Some("[nullCount, minValues, maxValues]"))]
#[case::empty_file(&[add_with_stats("part", stats(Some(0), Some(0), None, None))], None)]
#[case::all_null(&[add_with_stats("part", stats(Some(3), Some(3), None, None))], None)]
#[case::no_record_count(&[add_with_stats("part", stats(None, Some(1), Some(2), Some(4)))], None)]
#[case::no_null_count(&[add_with_stats("part", stats(Some(3), None, Some(2), Some(4)))],
    Some("[nullCount]"))]
#[case::no_min(&[add_with_stats("part", stats(Some(3), Some(1), None, Some(4)))],
    Some("[minValues]"))]
#[case::no_max(&[add_with_stats("part", stats(Some(3), Some(1), Some(2), None))],
    Some("[maxValues]"))]
#[case::present(&[add_with_stats("part", stats(Some(3), Some(1), Some(2), Some(5)))], None)]
#[case::null_parent(&[add_with_stats("part", Stats {
    null_parent: true, ..stats(Some(1), Some(0), Some(1), Some(2))
})], Some("[nullCount, minValues, maxValues]"))]
#[case::ignores_removes(&[remove(Some("part"), Some(1))], None)]
#[case::mixed(&[remove(Some("removed"), Some(1)),
    add_with_stats("part", stats(Some(3), Some(1), None, Some(4)))], Some("[minValues]"))]
fn clustering_statistics(
    #[case] actions: &[StagedAction],
    #[case] error: Option<&str>,
) -> KernelResult<()> {
    let column = ColumnName::new(["physical.id"]);
    let check = ClusteringStatsCheck::new([(column, DataType::LONG)])?;
    assert_eq!(check.name(), "clusteringStats");
    assert_result(run_checks(vec![Box::new(check)], actions), error)
}

#[rstest]
#[case::exact_match(&["p1", "p2"],
    &[add_with_partition_values("part", Some(&[("p1", Some("a")), ("p2", Some("b"))]))], None)]
#[case::reordered_keys(&["p1", "p2"],
    &[add_with_partition_values("part", Some(&[("p2", Some("b")), ("p1", Some("a"))]))], None)]
#[case::null_value_is_present(&["p1", "p2"],
    &[add_with_partition_values("part", Some(&[("p1", Some("a")), ("p2", None)]))], None)]
#[case::missing_key(&["p1", "p2"],
    &[add_with_partition_values("part", Some(&[("p1", Some("a"))]))], Some("columns [p1, p2]"))]
#[case::extra_key(&["p1"],
    &[add_with_partition_values("part", Some(&[("p1", Some("a")), ("p2", Some("b"))]))], Some("columns [p1]"))]
#[case::wrong_key(&["p1", "p2"],
    &[add_with_partition_values("part", Some(&[("p1", Some("a")), ("p3", Some("b"))]))], Some("columns [p1, p2]"))]
#[case::duplicate_key(&["p1", "p2"], &[add_with_partition_values("part",
    Some(&[("p1", Some("a")), ("p1", Some("b")), ("p2", Some("c"))]))], Some("columns [p1, p2]"))]
#[case::null_map(&["p1"], &[add_with_partition_values("part", None)], Some("AddFile for 'part'"))]
#[case::unpartitioned_empty_map(&[], &[add_with_partition_values("part", Some(&[]))], None)]
#[case::unpartitioned_non_empty_map(&[],
    &[add_with_partition_values("part", Some(&[("stray", Some("x"))]))], Some("columns []"))]
#[case::unpartitioned_null_map(&[], &[add_with_partition_values("part", None)], Some("AddFile for 'part'"))]
#[case::ignores_removes(&["p1"], &[remove(Some("part"), Some(1))], None)]
#[case::first_failure(&["p1"], &[
    add_with_partition_values("good", Some(&[("p1", Some("a"))])),
    add_with_partition_values("missing-key", Some(&[])),
    add_with_partition_values("null-map", None),
], Some("AddFile for 'missing-key'"))]
fn partition_values_match_partition_columns(
    #[case] columns: &[&str],
    #[case] actions: &[StagedAction],
    #[case] expected_error: Option<&str>,
) -> KernelResult<()> {
    let check = PartitionValuesCheck::new(columns.iter().map(|column| column.to_string()))?;
    let result = run_checks(vec![Box::new(check)], actions);
    let Some(expected_error) = expected_error else {
        return result;
    };
    let error = result.unwrap_err();
    let is_partition_values_error = matches!(
        error.without_backtrace(),
        KernelError::InvalidPartitionValues(_)
    );
    assert!(is_partition_values_error, "{error}");
    let message = error.to_string();
    assert!(message.contains(expected_error), "{message}");
    Ok(())
}

#[rstest]
#[case::empty(&[], None)]
#[case::many_distinct_actions(&[
    add(Some("a"), Some(1), Some(1)),
    add(Some("b"), Some(1), Some(1)),
    add(Some("c"), Some(1), Some(1)),
    remove(Some("d"), Some(1)),
    remove(Some("e"), Some(1)),
], None)]
#[case::duplicate_adds(&[add(Some("a"), Some(1), Some(1)), add(Some("a"), Some(2), Some(2))],
    Some("Duplicate AddFile for 'a'"))]
#[case::duplicate_removes(&[remove(Some("a"), Some(1)), remove(Some("a"), Some(2))],
    Some("Duplicate RemoveFile for 'a'"))]
#[case::duplicate_removes_with_dvs(&[
    remove_with_dv("a", Some(1), (Some("u"), Some("dv-1"), None)),
    remove_with_dv("a", Some(2), (Some("u"), Some("dv-2"), None)),
], Some("Duplicate RemoveFile for 'a'"))]
#[case::duplicate_removes_with_and_without_dv(&[
    remove(Some("a"), Some(1)),
    remove_with_dv("a", Some(2), (Some("u"), Some("dv-1"), None)),
], Some("Duplicate RemoveFile for 'a'"))]
#[case::unrelated_add_and_remove(&[
    add(Some("a"), Some(1), Some(1)),
    remove(Some("b"), Some(1)),
    add(Some("c"), Some(1), Some(1)),
], None)]
fn file_actions_are_unique(
    #[case] actions: &[StagedAction],
    #[case] expected_error: Option<&str>,
) -> KernelResult<()> {
    assert_result(
        run_checks(vec![Box::new(DuplicateFileActionCheck)], actions),
        expected_error,
    )
}

#[rstest]
#[case::empty(&[], None)]
#[case::add_and_remove_without_dvs(&[add(Some("a"), Some(1), Some(1)), remove(Some("a"), Some(1))],
    Some("AddFile and RemoveFile for 'a' have the same path and deletion vector identity"))]
#[case::add_without_dv_and_remove_with_dv_passes(&[
    add(Some("a"), Some(1), Some(1)),
    remove_with_dv("a", Some(1), (Some("u"), Some("dv-1"), None)),
], None)]
#[case::add_without_dv_and_remove_with_dv_offset_passes(&[
    add(Some("a"), Some(1), Some(1)),
    remove_with_dv("a", Some(1), (Some("u"), Some("dv-1"), Some(0))),
], None)]
#[case::null_storage_type_with_path_counts_as_no_dv(&[
    add(Some("a"), Some(1), Some(1)),
    remove_with_dv("a", Some(1), (None, Some("dv-1"), None)),
], Some("AddFile and RemoveFile for 'a' have the same path and deletion vector identity"))]
#[case::null_storage_type_with_offset_counts_as_no_dv(&[
    add(Some("a"), Some(1), Some(1)),
    remove_with_dv("a", Some(1), (None, None, Some(0))),
], Some("AddFile and RemoveFile for 'a' have the same path and deletion vector identity"))]
#[case::unrelated_add_and_remove(&[
    add(Some("a"), Some(1), Some(1)),
    remove(Some("b"), Some(1)),
    add(Some("c"), Some(1), Some(1)),
], None)]
fn add_and_remove_deletion_vectors(
    #[case] actions: &[StagedAction],
    #[case] expected_error: Option<&str>,
) -> KernelResult<()> {
    assert_result(
        run_checks(vec![Box::new(AddRemoveDeletionVectorCheck)], actions),
        expected_error,
    )
}

#[test]
fn duplicate_adds_in_one_relation_fail() -> KernelResult<()> {
    let executor = SyncPlanExecutor::default().get_scoped();
    let actions = [
        add(Some("a"), Some(1), Some(1)),
        add(Some("a"), Some(2), Some(2)),
    ];
    let adds = vec![make_ref(&executor, &actions)?];
    let checks: CheckList = vec![Box::new(DuplicateFileActionCheck)];
    let plan = build_plan(&adds, &[], &checks, &STATS_SCHEMA)?;
    let summary = executor.execute_plan_into(plan)?;
    assert_result(
        validate_result(summary, &checks),
        Some("Duplicate AddFile for 'a'"),
    )
}

#[rstest]
#[case::fields_first(false, "AddFile for 'dup' has negative size -1")]
#[case::duplicate_first(true, "Duplicate AddFile for 'dup'")]
fn duplicate_check_priority_follows_check_list(
    #[case] reverse: bool,
    #[case] expected_error: &str,
) -> KernelResult<()> {
    let mut checks: CheckList = vec![
        Box::new(AddFileFieldsCheck),
        Box::new(DuplicateFileActionCheck),
    ];
    if reverse {
        checks.reverse();
    }
    assert_result(
        run_checks(
            checks,
            &[
                add(Some("dup"), Some(-1), Some(1)),
                add(Some("dup"), Some(2), Some(2)),
            ],
        ),
        Some(expected_error),
    )
}

#[test]
fn partition_values_check_validates_all_rows_in_a_batch() -> KernelResult<()> {
    let executor = SyncPlanExecutor::default().get_scoped();
    let actions = [
        add_with_partition_values("valid", Some(&[("p1", Some("a"))])),
        add_with_partition_values("invalid", Some(&[])),
    ];
    let adds = vec![make_ref(&executor, &actions)?];
    let checks: CheckList = vec![Box::new(PartitionValuesCheck::new(["p1".to_string()])?)];
    let plan = build_plan(&adds, &[], &checks, &STATS_SCHEMA)?;
    let summary = executor.execute_plan_into(plan)?;
    let error = validate_result(summary, &checks).unwrap_err();
    let is_partition_values_error = matches!(
        error.without_backtrace(),
        KernelError::InvalidPartitionValues(_)
    );
    assert!(is_partition_values_error, "{error}");
    Ok(())
}

#[test]
fn partition_values_accept_non_nullable_map_values() -> KernelResult<()> {
    // GIVEN: an add with a `partitionValues` map that declares non-nullable values.
    let map_type = MapType::new(DataType::STRING, DataType::STRING, false);
    let partition_values = MapData::try_new(map_type.clone(), [("p1", "a")])?;
    let input = add_input(
        STATS_SCHEMA.clone(),
        Some("part"),
        Some(1),
        Some(1),
        Some(&[]),
    )?
    .project_patch(|patch| {
        patch.replace(
            "partitionValues",
            StructField::nullable("partitionValues", map_type),
            lit(Scalar::Map(partition_values)),
        )
    })?;
    let executor = SyncPlanExecutor::default().get_scoped();
    let adds = vec![executor.execute_and_retain("adds", input.build()?)?];
    let checks: CheckList = vec![Box::new(PartitionValuesCheck::new(["p1".to_string()])?)];

    // WHEN: the pre-commit plan is built and executed.
    let plan = build_plan(&adds, &[], &checks, &STATS_SCHEMA)?;
    let results = executor.execute_plan_into(plan)?;

    // THEN: the input is accepted and the add passes the check.
    validate_result(results, &checks)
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
    let id_min = if missing_id_min {
        null_lit(DataType::LONG)
    } else {
        lit(1i64)
    };
    let tag_min = if missing_tag_min {
        null_lit(DataType::STRING)
    } else {
        lit("a")
    };
    let stats = Expression::struct_from([
        lit(3i64),
        Expression::struct_from([lit(0i64), Expression::struct_from([lit(0i64)])]),
        Expression::struct_from([id_min, Expression::struct_from([tag_min])]),
        Expression::struct_from([lit(4i64), Expression::struct_from([lit("z")])]),
    ]);
    let input = add_input(
        stats_schema.clone(),
        Some("part"),
        Some(1),
        Some(1),
        Some(&[]),
    )?
    .project_patch(|patch| patch.replace_expr("stats", stats))?;
    let input = if extra_and_reordered_fields {
        input.project_patch(|patch| {
            patch
                .drop("path")
                .append(
                    StructField::nullable("path", DataType::STRING),
                    col!("path"),
                )
                .prepend(
                    StructField::nullable("unused", DataType::STRING),
                    lit("ignored"),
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
    let plan = build_plan(&[source], &[], &checks, &stats_schema)?;
    assert_eq!(plan.schema, *CheckResults::schema_ref());
    let summary = executor.execute_plan_into(plan)?;
    let result = validate_result(summary, &checks);
    if let Some(column) = expected_column {
        let error = result.unwrap_err();
        assert!(error.to_string().contains("AddFile for 'part'"), "{error}");
        assert!(error.to_string().contains(column), "{error}");
        assert!(error.to_string().contains("[minValues]"), "{error}");
    } else {
        result?;
    }
    Ok(())
}

#[test]
fn build_plan_rejects_unknown_check_name() {
    // GIVEN: a check whose name does not match a derived result field.
    struct UnknownCheck;
    impl DynStagedDataCheck for UnknownCheck {
        fn name(&self) -> &'static str {
            "append_only"
        }

        fn check_plan(&self, _: &PlanBuilder) -> KernelResult<CheckPlan> {
            panic!("unknown checks must be rejected before projection")
        }

        fn error(&self, _: &CheckResults) -> KernelResult<Option<KernelError>> {
            panic!("unknown checks must be rejected before validation")
        }
    }
    let checks: CheckList = vec![Box::new(UnknownCheck)];
    // WHEN: the plan validates its selected checks.
    let result = build_plan(&[], &[], &checks, &STATS_SCHEMA);
    // THEN: the diagnostic identifies the invalid check name.
    assert_result_error_with_message(result, r#"Unknown check: "append_only""#);
}

#[test]
fn common_input_schema_keeps_table_statistics_independently_of_checks() -> KernelResult<()> {
    let stats_schema = schema_ref! {
        nullable "numRecords": LONG,
        nullable "minValues": { nullable "unused_by_checks": DOUBLE },
    };
    let input = build_input(&[], &[], &stats_schema)?.build()?;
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
        let plan = build_plan(&[], &[], &[check], &stats_schema)?;
        assert_eq!(plan.schema, *CheckResults::schema_ref());
    }
    Ok(())
}

#[rstest]
#[case::add_missing_path(true, SchemaStructPatchBuilder::new().drop("path"), "path")]
#[case::add_missing_size(true, SchemaStructPatchBuilder::new().drop("size"), "size")]
#[case::add_missing_time(true, SchemaStructPatchBuilder::new().drop("modificationTime"),
    "modificationTime")]
#[case::add_missing_partition_values(true, SchemaStructPatchBuilder::new().drop("partitionValues"),
    "partitionValues")]
#[case::add_partition_values_wrong_value_type(true, SchemaStructPatchBuilder::new().replace(
    "partitionValues",
    StructField::nullable("partitionValues", MapType::new(DataType::STRING, DataType::INTEGER, true)),
), "Unexpected input type at partitionValues")]
#[case::add_partition_values_wrong_key_type(true, SchemaStructPatchBuilder::new().replace(
    "partitionValues",
    StructField::nullable("partitionValues", MapType::new(DataType::INTEGER, DataType::STRING, true)),
), "Unexpected input type at partitionValues")]
#[case::add_partition_values_not_a_map(true, SchemaStructPatchBuilder::new()
    .replace("partitionValues", StructField::nullable("partitionValues", DataType::STRING)),
    "Unexpected input type at partitionValues")]
#[case::add_missing_stats(true, SchemaStructPatchBuilder::new().drop("stats"), "stats")]
#[case::add_missing_record_count(true,
    SchemaStructPatchBuilder::new().drop_at(["stats"], "numRecords"), "numRecords")]
#[case::add_missing_bound(true,
    SchemaStructPatchBuilder::new().drop_at(["stats", "minValues"], "physical.id"), "physical.id")]
#[case::add_wrong_size_type(true, SchemaStructPatchBuilder::new()
    .replace("size", StructField::nullable("size", DataType::STRING)), "Unexpected input type at size")]
#[case::add_wrong_stat_type(true, SchemaStructPatchBuilder::new()
    .replace_at(["stats"], "numRecords", StructField::nullable("numRecords", DataType::STRING)),
    "Unexpected input type at stats.numRecords")]
#[case::remove_missing_path(false, SchemaStructPatchBuilder::new().drop("path"), "path")]
#[case::remove_missing_size(false, SchemaStructPatchBuilder::new().drop("size"), "size")]
#[case::remove_missing_deletion_vector(false, SchemaStructPatchBuilder::new()
    .drop("deletionVector"), "deletionVector")]
#[case::remove_wrong_size_type(false, SchemaStructPatchBuilder::new()
    .replace("size", StructField::nullable("size", DataType::STRING)), "Unexpected input type at size")]
#[case::remove_wrong_deletion_vector_offset_type(false, SchemaStructPatchBuilder::new()
    .replace_at(["deletionVector"], "offset", StructField::nullable("offset", DataType::STRING)),
    "Unexpected input type at deletionVector.offset")]
fn rejects_missing_or_mistyped_input_columns(
    #[case] is_add: bool,
    #[case] patch: SchemaStructPatchBuilder,
    #[case] expected_error: &str,
) -> KernelResult<()> {
    let schema = if is_add {
        fields_input(Some("part"), Some(1), Some(1))?
            .build()?
            .schema
    } else {
        schema_ref! {
            nullable "path": STRING,
            nullable "size": LONG,
            nullable "deletionVector": {
                nullable "storageType": STRING,
                nullable "pathOrInlineDv": STRING,
                nullable "offset": INTEGER,
            },
        }
    };
    let source = RelationRef::new("invalid", Arc::new(patch.build(&schema)?));
    let checks: CheckList = vec![
        Box::new(AddFileFieldsCheck),
        Box::new(RemoveFileFieldsCheck),
    ];
    let (adds, removes) = if is_add {
        (vec![source], vec![])
    } else {
        (vec![], vec![source])
    };
    let error = build_plan(&adds, &removes, &checks, &STATS_SCHEMA).unwrap_err();
    assert!(error.to_string().contains(expected_error), "{error}");
    Ok(())
}

#[rstest]
fn empty_inputs(#[values(false, true)] with_source: bool) -> KernelResult<()> {
    let executor = SyncPlanExecutor::default().get_scoped();
    let checks: CheckList = vec![
        Box::new(AddFileFieldsCheck),
        Box::new(RemoveFileFieldsCheck),
    ];
    let sources = if with_source {
        let schema = fields_input(None, None, None)?.build()?.schema;
        vec![executor.execute_and_retain("empty", PlanBuilder::values(schema, vec![])?.build()?)?]
    } else {
        vec![]
    };
    let plan = build_plan(&sources, &[], &checks, &STATS_SCHEMA)?;
    let summary = executor.execute_plan_into(plan)?;
    validate_result(summary, &checks)
}

#[rstest]
#[case::no_batches(&[], false, Some("expected exactly one row, found 0 rows"))]
#[case::empty_batch(&[0], false, Some("expected exactly one row, found 0 rows"))]
#[case::one_row(&[1], false, None)]
#[case::leading_empty_batch(&[0, 1], false, None)]
#[case::trailing_empty_batch(&[1, 0], false, None)]
#[case::surrounding_empty_batches(&[0, 1, 0], false, None)]
#[case::multiple_rows_in_batch(&[2], false,
    Some("expected exactly one row, found at least 2 rows"))]
#[case::multiple_rows_across_batches(&[1, 1], false,
    Some("expected exactly one row, found at least 2 rows"))]
#[case::late_stream_error(&[1], true, Some("late stream error"))]
#[case::late_stream_error_after_empty(&[1, 0], true, Some("late stream error"))]
#[case::late_stream_error_after_multiple_rows(&[1, 1], true,
    Some("expected exactly one row, found at least 2 rows"))]
#[case::first_stream_error(&[], true, Some("late stream error"))]
fn summary_stream_cardinality_and_errors(
    #[case] batch_sizes: &[usize],
    #[case] late_error: bool,
    #[case] expected_error: Option<&str>,
    #[values(false, true)] invalid_size: bool,
) -> KernelResult<()> {
    // GIVEN: a valid or failing summary split into batches, with an optional later stream error.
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
    let plan = build_plan(&[source], &[], &checks, &STATS_SCHEMA)?;
    let template = executor
        .execute_plan(plan.clone())?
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
    let executor = StreamPlanExecutor(std::sync::Mutex::new(Some(PlanResult::Data(Box::new(
        stream.into_iter(),
    )))));
    // WHEN: typed collection consumes the stream before domain checks inspect the summary.
    let result = executor
        .execute_plan_into::<CheckResults>(plan)
        .and_then(|summary| validate_result(summary, &checks));
    // THEN: stream and cardinality errors take precedence over the summary's domain failure.
    let expected_error = expected_error.or(invalid_size.then_some("negative size -1"));
    if let Some(message) = expected_error {
        let error = result.unwrap_err();
        assert!(error.to_string().contains(message), "{error}");
    } else {
        result?;
    }
    Ok(())
}

#[rstest]
#[case::add_first(false, "AddFile for 'added' has negative size -1")]
#[case::remove_first(true, "RemoveFile for 'removed' has negative size -1")]
fn check_priority_follows_check_list(
    #[case] reverse: bool,
    #[case] expected_error: &str,
) -> KernelResult<()> {
    let mut checks: CheckList = vec![
        Box::new(AddFileFieldsCheck),
        Box::new(RemoveFileFieldsCheck),
    ];
    if reverse {
        checks.reverse();
    }
    assert_result(
        run_checks(
            checks,
            &[
                add(Some("added"), Some(-1), Some(1)),
                remove(Some("removed"), Some(-1)),
            ],
        ),
        Some(expected_error),
    )
}
