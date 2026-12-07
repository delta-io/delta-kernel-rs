use rstest::rstest;
use serde_json::json;

use super::*;
use crate::EngineData;
use crate::arrow::compute::concat_batches;
use crate::engine::arrow_data::{ArrowEngineData, EngineDataArrowExt};
use crate::engine::sync::plan::SyncPlanExecutor;
use crate::expressions::{MapData, Scalar, col, lit};
use crate::plans::{Operation, PlanExecutor, PlanResult, ScopedPlanExecutor};
use crate::scan::scan_row_schema;
use crate::schema::{MapType, SchemaStructPatchBuilder, schema_ref};
use crate::transaction::declarative::test_utils::{
    STATS_SCHEMA, StagedAction, Stats, add, add_input, add_with_partition_values, add_with_stats,
    fields_input, make_ref, remove, stage_rows,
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
    let plan = build_plan(&adds, &removes, None, &checks, &STATS_SCHEMA, false)?;
    let summary = executor.execute_plan_into(plan.build()?)?;
    validate_result(&summary, &checks)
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
#[case::distinct(&[add(Some("a"), Some(1), Some(1)), remove(Some("b"), Some(1))], None)]
#[case::repeat_add(&[add(Some("a"), Some(1), Some(1)), add(Some("a"), Some(2), Some(2))],
    Some("multiple AddFile actions for path 'a'"))]
#[case::repeat_remove(&[remove(Some("a"), Some(1)), remove(Some("a"), Some(1))],
    Some("multiple RemoveFile actions for path 'a'"))]
#[case::replacement(&[remove(Some("a"), Some(1)), add(Some("a"), Some(2), Some(2))],
    Some("for path 'a' without a deletion vector"))]
fn file_action_uniqueness(
    #[case] actions: &[StagedAction],
    #[case] error: Option<&str>,
) -> KernelResult<()> {
    assert_result(
        run_checks(vec![Box::new(FileActionUniquenessCheck)], actions),
        error,
    )
}

#[rstest]
#[case::valid(Some("old"))]
#[case::missing_path(None)]
fn replace_file_with_existing_deletion_vector(
    #[case] old_dv_path: Option<&str>,
    #[values(false, true)] check_uniqueness: bool,
    #[values(false, true)] dv_update: bool,
) -> KernelResult<()> {
    let executor = SyncPlanExecutor::default().get_scoped();
    // A connector may return null in a required field; allow Arrow to represent the malformed row.
    let scan_schema = SchemaStructPatchBuilder::new()
        .replace_at(
            ["deletionVector"],
            "pathOrInlineDv",
            StructField::nullable("pathOrInlineDv", DataType::STRING),
        )
        .build(&scan_row_schema())?;
    let file = json!({
        "path": "part", "size": 1, "deletionVector": {
            "storageType": "i", "pathOrInlineDv": old_dv_path, "sizeInBytes": 3, "cardinality": 1
        }
    });
    let mut checks: CheckList = vec![Box::new(RemoveFileFieldsCheck)];
    if check_uniqueness {
        checks.push(Box::new(FileActionUniquenessCheck));
    }
    let plan = if dv_update {
        let matches = stage_rows(
            &executor,
            schema_ref! {
                nullable "file": (scan_schema),
                nullable "newDv": { nullable "storageType": STRING },
            },
            [json!({"file": file, "newDv": {"storageType": "i"}})],
        )?;
        build_plan(
            &[],
            &[],
            Some(&PlanBuilder::relation_source(matches)),
            &checks,
            &STATS_SCHEMA,
            false,
        )?
    } else {
        let add = make_ref(&executor, &[add(Some("part"), Some(1), Some(1))])?;
        let remove = stage_rows(&executor, Arc::new(scan_schema), [file])?;
        build_plan(&[add], &[remove], None, &checks, &STATS_SCHEMA, false)?
    };
    let result = validate_result(&executor.execute_plan_into(plan.build()?)?, &checks);
    if old_dv_path.is_none() && check_uniqueness {
        assert_result_error_with_message(result, "missing required field 'pathOrInlineDv'");
        Ok(())
    } else {
        result
    }
}

#[rstest]
#[case::absent(None, false)]
#[case::null(None, true)]
#[case::present(Some("liquid"), true)]
fn clustering_provider(
    #[case] provider: Option<&str>,
    #[case] include_field: bool,
) -> KernelResult<()> {
    let executor = SyncPlanExecutor::default().get_scoped();
    let base = fields_input(Some("a"), Some(1), Some(1))?;
    let input = if include_field {
        base.project_patch(|patch| {
            patch.append(
                StructField::nullable("clusteringProvider", DataType::STRING),
                lit(Scalar::from(provider.map(str::to_owned))),
            )
        })?
    } else {
        base
    };
    let source = executor.execute_and_retain("add", input.build()?)?;
    let checks: CheckList = vec![Box::new(ClusteringProviderCheck)];
    let plan = build_plan(&[source], &[], None, &checks, &STATS_SCHEMA, false)?;
    assert_result(
        validate_result(&executor.execute_plan_into(plan.build()?)?, &checks),
        provider.map(|_| "clusteringProvider requires the 'clustering' writer feature"),
    )
}

#[rstest]
#[case::empty(&[], None)]
#[case::valid(&[add(Some("part"), Some(0), Some(-1))], None)]
#[case::missing_path(&[add(None, Some(1), Some(1))], Some("missing required field 'path'"))]
#[case::all_null(&[add(None, None, None)], Some("missing required field 'path'"))]
#[case::empty_path(&[add(Some(""), Some(1), Some(1))], Some("path must not be empty"))]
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
#[case::empty_path(&[remove(Some(""), Some(1))], Some("path must not be empty"))]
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
#[case::removes(&[remove(Some("part"), Some(0))], Some("Append-only tables cannot remove files"))]
#[case::missing_path(&[remove(None, None)], Some("file with missing path"))]
#[case::mixed(&[add(Some("added"), Some(1), Some(1)), remove(Some("part"), Some(1))],
    Some("Append-only tables cannot remove files"))]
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

#[test]
fn partition_values_check_validates_all_rows_in_a_batch() -> KernelResult<()> {
    let executor = SyncPlanExecutor::default().get_scoped();
    let actions = [
        add_with_partition_values("valid", Some(&[("p1", Some("a"))])),
        add_with_partition_values("invalid", Some(&[])),
    ];
    let adds = vec![make_ref(&executor, &actions)?];
    let checks: CheckList = vec![Box::new(PartitionValuesCheck::new(["p1".to_string()])?)];
    let plan = build_plan(&adds, &[], None, &checks, &STATS_SCHEMA, false)?;
    let summary = executor.execute_plan_into(plan.build()?)?;
    let error = validate_result(&summary, &checks).unwrap_err();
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
    let plan = build_plan(&adds, &[], None, &checks, &STATS_SCHEMA, false)?;
    let results = executor.execute_plan_into(plan.build()?)?;

    // THEN: the input is accepted and the add passes the check.
    validate_result(&results, &checks)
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
    let plan = build_plan(&[source], &[], None, &checks, &stats_schema, false)?;
    assert_eq!(plan.schema(), CheckResults::schema_ref());
    let summary = executor.execute_plan_into(plan.build()?)?;
    let result = validate_result(&summary, &checks);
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

        fn path_aggregates(&self) -> Vec<(&'static str, Agg)> {
            unreachable!()
        }

        fn project_error(&self) -> Expression {
            panic!("unknown checks must be rejected before projection")
        }

        fn error(&self, _: &CheckResults) -> KernelResult<Option<KernelError>> {
            panic!("unknown checks must be rejected before validation")
        }
    }
    let checks: CheckList = vec![Box::new(UnknownCheck)];
    // WHEN: the plan validates its selected checks.
    let result = build_plan(&[], &[], None, &checks, &STATS_SCHEMA, false);
    // THEN: the diagnostic identifies the invalid check name.
    assert_result_error_with_message(result, r#"Unknown check: "append_only""#);
}

#[test]
fn common_input_schema_keeps_table_statistics_independently_of_checks() -> KernelResult<()> {
    let stats_schema = schema_ref! {
        nullable "numRecords": LONG,
        nullable "minValues": { nullable "unused_by_checks": DOUBLE },
    };
    let input = build_input(&[], &[], None, &stats_schema)?.build()?;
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
        let plan = build_plan(&[], &[], None, &[check], &stats_schema, false)?;
        assert_eq!(plan.schema(), CheckResults::schema_ref());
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
#[case::remove_wrong_size_type(false, SchemaStructPatchBuilder::new()
    .replace("size", StructField::nullable("size", DataType::STRING)), "Unexpected input type at size")]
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
        schema_ref! { nullable "path": STRING, nullable "size": LONG }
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
    let error = build_plan(&adds, &removes, None, &checks, &STATS_SCHEMA, false).unwrap_err();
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
    let plan = build_plan(&sources, &[], None, &checks, &STATS_SCHEMA, false)?;
    let summary = executor.execute_plan_into(plan.build()?)?;
    validate_result(&summary, &checks)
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
    let plan = build_plan(&[source], &[], None, &checks, &STATS_SCHEMA, false)?;
    let template = executor
        .execute_plan(plan.build()?)?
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
        .execute_plan_into::<CheckResults>(plan.build()?)
        .and_then(|summary| validate_result(&summary, &checks));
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
