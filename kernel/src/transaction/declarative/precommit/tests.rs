use rstest::rstest;
use serde_json::{Value, json};

use super::*;
use crate::EngineData;
use crate::arrow::array::{Array, AsArray};
use crate::arrow::compute::concat_batches;
use crate::engine::arrow_data::{ArrowEngineData, EngineDataArrowExt};
use crate::engine::sync::plan::SyncPlanExecutor;
use crate::expressions::{MapData, Scalar, col, column_name, lit};
use crate::plans::{Operation, PlanExecutor, PlanResult};
use crate::scan::scan_row_schema;
use crate::schema::compare::schemas_identical;
use crate::schema::{MapType, SchemaStructPatchBuilder, schema_ref};
use crate::transaction::declarative::test_utils::{
    STATS_SCHEMA, StagedAction, Stats, add, add_input, add_schema, add_with_partition_values,
    add_with_stats, fields_input, make_ref, remove, stage_rows,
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
    let executor = SyncPlanExecutor::default();
    let mut adds = Vec::new();
    let mut removes = Vec::new();
    for action in actions {
        let relation = make_ref(&executor, std::slice::from_ref(action))?;
        match action {
            StagedAction::Add { .. } => adds.push(relation),
            StagedAction::Remove { .. } => removes.push(relation),
        }
    }
    let plan = build_plan(&adds, &removes, &checks, &STATS_SCHEMA, None)?;
    let summary = executor.execute_plan_into(plan)?;
    validate_result(summary, &checks)
}

fn assert_result(result: KernelResult<()>, expected_error: Option<&str>) -> KernelResult<()> {
    if let Some(message) = expected_error {
        let error = result.unwrap_err();
        assert!(
            matches!(
                error.without_backtrace(),
                KernelError::InvalidTransactionState(_)
            ),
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
#[case::empty_path("", 1, Some("empty path"))]
#[case::negative_size("part", -1, Some("negative size -1"))]
#[case::valid_fields("part", 1, None)]
fn remove_checks_path_and_size_before_null_file_constants(
    #[case] path: &'static str,
    #[case] size: i64,
    #[case] field_error: Option<&str>,
    #[values(false, true)] row_tracking_enabled: bool,
) -> KernelResult<()> {
    // GIVEN: a scan row with a null fileConstantValues struct.
    let action = remove(Some(path), Some(size));
    let mut checks: CheckList = vec![Box::new(RemoveFileFieldsCheck)];
    if row_tracking_enabled {
        checks.push(Box::new(RemoveRowTrackingCheck));
    }

    // WHEN: the pre-commit plan evaluates the selected checks.
    let result = run_checks(checks, &[action]);

    // THEN: path and size errors take precedence even when both row-tracking fields are missing.
    let tracking_error =
        row_tracking_enabled.then_some("missing required row-tracking field 'baseRowId'");
    assert_result(result, field_error.or(tracking_error))
}

#[test]
fn remove_row_tracking_check_skips_the_remove_in_a_dv_replacement() -> KernelResult<()> {
    // GIVEN: an ordinary removal and a DV replacement whose Add carries the row-tracking fields.
    let executor = SyncPlanExecutor::default();
    let removal = stage_rows(
        &executor,
        scan_row_schema(),
        [json!({"path": "old", "size": 1,
                "fileConstantValues": {"baseRowId": 0, "defaultRowCommitVersion": 1}})],
    )?;
    let updates = stage_rows(
        &executor,
        precommit_input_schema(&STATS_SCHEMA)?,
        [
            json!({"add": {"path": "dv", "baseRowId": 10, "defaultRowCommitVersion": 1},
                   "path": "dv", "replacedDv": {}}),
            json!({"remove": {"path": "dv", "size": 1}, "path": "dv", "replacedDv": {}}),
        ],
    )?;

    // WHEN: both row-tracking checks run in the same plan.
    let checks: CheckList = vec![
        Box::new(RemoveRowTrackingCheck),
        Box::new(DvRowTrackingCheck),
    ];
    let plan = build_plan(&[], &[removal], &checks, &STATS_SCHEMA, Some(&updates))?;

    // THEN: the DV replacement needs no row-tracking fields on its Remove.
    validate_result(executor.execute_plan_into(plan)?, &checks)
}

#[rstest]
#[case::empty(&[], None)]
#[case::adds(&[add(Some("part"), Some(1), Some(1))], None)]
#[case::ignores_invalid_adds(&[add(None, None, None)], None)]
#[case::removes(&[remove(Some("part"), Some(0))], Some("for 'part'"))]
#[case::missing_path(&[remove(None, None)], Some("with missing path"))]
#[case::mixed(&[add(Some("added"), Some(1), Some(1)), remove(Some("part"), Some(1))],
    Some("for 'part'"))]
fn append_only(
    #[case] actions: &[StagedAction],
    #[case] context: Option<&str>,
) -> KernelResult<()> {
    let result = run_checks(vec![Box::new(AppendOnlyCheck)], actions);
    let Some(context) = context else {
        return result;
    };
    let error = result.unwrap_err();
    let KernelError::InvalidTransactionState(message) = error.without_backtrace() else {
        panic!("expected InvalidTransactionState, got {error}");
    };
    let prefix = concat!(
        "Append-only tables cannot remove files or update deletion vectors ",
        "when data_change is true"
    );
    assert_eq!(message, &format!("{prefix}: RemoveFile {context}"));
    Ok(())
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

fn assert_stats_result(result: KernelResult<()>, expected: Option<&str>) -> KernelResult<()> {
    let Some(expected) = expected else {
        return result;
    };
    let error = result.unwrap_err();
    assert!(
        matches!(error.without_backtrace(), KernelError::StatsValidation(message)
        if message.contains(expected)),
        "expected StatsValidation containing {expected:?}, got {error}"
    );
    Ok(())
}

#[rstest]
#[case::empty(&[], None)]
#[case::missing(&[add_with_stats("part", stats(None, None, None, None))],
    Some("'stats.numRecords' is required but missing on AddFile for 'part'"))]
#[case::negative(&[add_with_stats("part", stats(Some(-1), None, None, None))],
    Some("numRecords must be non-negative, found -1: AddFile for 'part'"))]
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
    assert_stats_result(
        run_checks(
            vec![Box::new(NumRecordsCheck {
                include_adds: true,
                include_dvs: false,
            })],
            actions,
        ),
        error,
    )
}

#[rstest]
#[case::neither(false, false, None)]
#[case::adds(true, false, Some("found -1: AddFile for 'fresh'"))]
#[case::dvs(false, true, Some("found -2: AddFile for 'replacement'"))]
#[case::both(true, true, Some("numRecords"))]
fn record_count_check_selects_action_types(
    #[case] include_adds: bool,
    #[case] include_dvs: bool,
    #[case] error: Option<&str>,
) -> KernelResult<()> {
    // GIVEN: both types of Add have invalid counts.
    let executor = SyncPlanExecutor::default();
    let add = make_ref(
        &executor,
        &[add_with_stats("fresh", Stats::with_num_records(-1))],
    )?;
    let updates = stage_rows(
        &executor,
        precommit_input_schema(&STATS_SCHEMA)?,
        [json!({"add": {"path": "replacement", "stats":{"numRecords":-2}}, "replacedDv":{}})],
    )?;
    let checks: CheckList = vec![Box::new(NumRecordsCheck {
        include_adds,
        include_dvs,
    })];
    // WHEN: pre-commit runs with this combination of selected action types.
    let plan = build_plan(&[add], &[], &checks, &STATS_SCHEMA, Some(&updates))?;
    // THEN: only selected action types can produce a record-count error.
    assert_stats_result(
        validate_result(executor.execute_plan_into(plan)?, &checks),
        error,
    )
}

#[rstest]
#[case::all_null(Some(8), None)]
#[case::some_non_null(Some(7), Some("[minValues, maxValues]"))]
#[case::no_null_count(None, Some("[nullCount, minValues, maxValues]"))]
fn boolean_clustering_column_without_bounds(
    #[case] null_count: Option<i64>,
    #[case] expected_error: Option<&str>,
) -> KernelResult<()> {
    // GIVEN: the stats schema includes a null count for the BOOLEAN key but no bounds.
    let stats =
        schema_ref! { nullable "numRecords": LONG, nullable "nullCount": { nullable "key": LONG } };
    let executor = SyncPlanExecutor::default();
    let add = stage_rows(
        &executor,
        add_schema(stats.clone()),
        [json!({
            "path": "part", "stats": {"numRecords": 8, "nullCount": {"key": null_count}}
        })],
    )?;
    let checks: CheckList = vec![Box::new(ClusteringStatsCheck::new([(
        column_name!("key"),
        DataType::BOOLEAN,
    )])?)];

    // WHEN: the plan validates the staged Add.
    let plan = build_plan(&[add], &[], &checks, &stats, /* dv_updates */ None)?;
    let result = validate_result(executor.execute_plan_into(plan)?, &checks);

    // THEN: absent bounds are allowed only if the count proves every row is null.
    assert_result(result, expected_error)
}

#[test]
fn clustering_stats_check_skips_dv_replacements_with_logical_null_counts() -> KernelResult<()> {
    // GIVEN: tight stats describe eight live nulls in a file with ten physical rows.
    let executor = SyncPlanExecutor::default();
    let updates = stage_rows(
        &executor,
        precommit_input_schema(&STATS_SCHEMA)?,
        [json!({
            "add":{"path":"replacement","stats":{"numRecords":10,"nullCount":{"physical.id":8}}},
            "replacedDv":{"cardinality":2}
        })],
    )?;
    let checks: CheckList = vec![Box::new(ClusteringStatsCheck::new([(
        ColumnName::new(["physical.id"]),
        DataType::LONG,
    )])?)];
    // WHEN: the file's stats are carried over to a DV replacement.
    let plan = build_plan(&[], &[], &checks, &STATS_SCHEMA, Some(&updates))?;
    // THEN: missing min/max for this column does not fail the commit.
    validate_result(executor.execute_plan_into(plan)?, &checks)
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
#[case::reordered_bounds(&[add_with_stats("part", stats(Some(3), Some(1), None, Some(4)))
    .with_stats_schema(STATS_SCHEMA.project(&[
        "numRecords", "nullCount", "maxValues", "minValues", "tightBounds",
    ]).unwrap())], Some("[minValues]"))]
#[case::extra_nested_bound(&[add_with_stats("part", stats(Some(3), Some(1), Some(2), Some(4)))
    .with_stats_schema(Arc::new(SchemaStructPatchBuilder::new()
        .prepend_at(["minValues"], StructField::nullable("unused", DataType::LONG))
        .build(&STATS_SCHEMA).unwrap()))], None)]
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
#[case::absent_column(&[add(Some("part"), Some(1), Some(1))], None)]
#[case::null_value(
    &[add(Some("part"), Some(1), Some(1)).with_clustering_provider(None)], None)]
#[case::ignores_removes(&[remove(Some("part"), Some(1))], None)]
#[case::ignores_invalid_add(&[add(None, None, None).with_clustering_provider(None)], None)]
#[case::set_value(
    &[add(Some("part"), Some(1), Some(1)).with_clustering_provider(Some("custom"))],
    Some("'part'"))]
#[case::missing_path(
    &[add(None, None, None).with_clustering_provider(Some("custom"))],
    Some("missing path"))]
#[case::first_failure(&[
    add(Some("good"), Some(1), Some(1)),
    add(Some("bad"), Some(1), Some(1)).with_clustering_provider(Some("custom")),
], Some("'bad'"))]
fn clustering_provider_must_be_null(
    #[case] actions: &[StagedAction],
    #[case] expected_error: Option<&str>,
) -> KernelResult<()> {
    assert_result(
        run_checks(vec![Box::new(NoClusteringProviderCheck)], actions),
        expected_error,
    )
}

#[test]
fn partition_values_check_validates_all_rows_in_a_batch() -> KernelResult<()> {
    let executor = SyncPlanExecutor::default();
    let actions = [
        add_with_partition_values("valid", Some(&[("p1", Some("a"))])),
        add_with_partition_values("invalid", Some(&[])),
    ];
    let adds = vec![make_ref(&executor, &actions)?];
    let checks: CheckList = vec![Box::new(PartitionValuesCheck::new(["p1".to_string()])?)];
    let plan = build_plan(&adds, &[], &checks, &STATS_SCHEMA, None)?;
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
    let executor = SyncPlanExecutor::default();
    let adds = vec![executor.execute_and_retain("adds", input.build()?)?];
    let checks: CheckList = vec![Box::new(PartitionValuesCheck::new(["p1".to_string()])?)];

    // WHEN: the pre-commit plan is built and executed.
    let plan = build_plan(&adds, &[], &checks, &STATS_SCHEMA, None)?;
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
                .drop_at(["stats"], "numRecords")
                .append_at(
                    ["stats"],
                    StructField::nullable("numRecords", DataType::LONG),
                    col!("stats.numRecords"),
                )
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
    let executor = SyncPlanExecutor::default();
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
    let plan = build_plan(&[source], &[], &checks, &stats_schema, None)?;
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

        fn aggregate(&self, _: SchemaRef) -> Option<AggregateBuilder> {
            panic!("unknown checks must be rejected before aggregation")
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
    let result = build_plan(&[], &[], &checks, &STATS_SCHEMA, None);
    // THEN: the diagnostic identifies the invalid check name.
    assert_result_error_with_message(result, r#"Unknown check: "append_only""#);
}

#[rstest]
#[case::table_stats(SchemaStructPatchBuilder::new())]
#[case::extra_stats(SchemaStructPatchBuilder::new()
    .append(StructField::nullable("extension", DataType::STRING)))]
#[case::reordered_stats(SchemaStructPatchBuilder::new()
    .drop("numRecords").append(StructField::nullable("numRecords", DataType::LONG)))]
fn replaced_dv_marks_both_generated_actions(
    #[case] stats_patch: SchemaStructPatchBuilder,
) -> KernelResult<()> {
    // GIVEN: one ordinary Add and Remove, and one DV replacement at a third path.
    let executor = SyncPlanExecutor::default();
    let dv_stats_schema = stats_patch.build(&STATS_SCHEMA)?;
    let add = make_ref(
        &executor,
        &[add_with_stats("new", Stats::with_num_records(7))],
    )?;
    let remove = stage_rows(
        &executor,
        scan_row_schema(),
        [json!({"path": "old", "size": 1, "stats": r#"{"numRecords": 1}"#})],
    )?;
    let dv_updates = stage_rows(
        &executor,
        precommit_input_schema(&dv_stats_schema)?,
        [
            json!({"add": {"path": "dv", "baseRowId": 10, "defaultRowCommitVersion": 3,
                           "stats": {"numRecords": 5}},
                   "path": "dv", "replacedDv": {"cardinality": 2}}),
            json!({"remove": {"path": "dv"}, "path": "dv", "replacedDv": {"cardinality": 2}}),
        ],
    )?;

    // WHEN: pre-commit combines the ordinary actions and the generated pair.
    #[derive(ToSchema, TryFromStructData)]
    struct Row {
        path: String,
        old_cardinality: Option<i64>,
        base_row_id: Option<i64>,
        default_row_commit_version: Option<i64>,
        num_records: Option<i64>,
    }
    let input = build_input(&[add], &[remove], &STATS_SCHEMA, Some(&dv_updates))?;
    assert!(!input.schema().contains(NUM_RECORDS));
    assert!(schemas_identical(
        input.schema(),
        precommit_input_schema(&STATS_SCHEMA)?.as_ref()
    ));
    let input = input
        .project(
            Expression::struct_from([
                col!("path"),
                col!("replacedDv.cardinality"),
                col!("add.baseRowId"),
                col!("add.defaultRowCommitVersion"),
                col!("add.stats.numRecords"),
            ]),
            Row::schema_ref().clone(),
        )?
        .build()?;
    let rows: Vec<Row> = executor.execute_plan_into(input)?;

    // THEN: both sides are marked, and only the replacement Add carries the preserved row IDs.
    let mut actual: Vec<_> = rows
        .iter()
        .map(|r| {
            (
                r.path.as_str(),
                r.old_cardinality,
                r.base_row_id,
                r.default_row_commit_version,
                r.num_records,
            )
        })
        .collect();
    actual.sort_unstable();
    assert_eq!(
        actual,
        [
            ("dv", Some(2), None, None, None),
            ("dv", Some(2), Some(10), Some(3), Some(5)),
            ("new", None, None, None, Some(7)),
            ("old", None, None, None, None),
        ]
    );
    Ok(())
}

#[test]
fn rejects_negative_dv_update_count_in_summary() -> KernelResult<()> {
    let executor = SyncPlanExecutor::default();
    let relation = stage_rows(
        &executor,
        CheckResults::schema_ref().clone(),
        [json!({"numDvUpdates": -1})],
    )?;
    let summary: CheckResults =
        executor.execute_plan_into(PlanBuilder::relation_source(relation).build()?)?;
    assert_result_error_with_message(summary.num_dv_updates(), "Negative DV update count");
    Ok(())
}

#[test]
fn projecting_wider_stats_preserves_parent_nulls() -> KernelResult<()> {
    // GIVEN: Two adds have null statistics leaves, but only one has a null parent.
    let executor = SyncPlanExecutor::default();
    let wider = Arc::new(
        SchemaStructPatchBuilder::new()
            .prepend_at(
                ["minValues"],
                StructField::nullable("extra", DataType::LONG),
            )
            .build(&STATS_SCHEMA)?,
    );
    let null_stats = Stats {
        null_parent: true,
        ..Stats::with_num_records(3)
    };
    let source = make_ref(
        &executor,
        &[
            add_with_stats("null", null_stats).with_stats_schema(wider.clone()),
            add_with_stats("present", Stats::default()).with_stats_schema(wider),
        ],
    )?;

    // WHEN: The pre-commit plan projects away the extra bound.
    let plan = build_input(&[source], &[], &STATS_SCHEMA, None)?.build()?;
    let batch = executor
        .execute_plan(plan)?
        .into_data()?
        .next()
        .unwrap()?
        .try_into_record_batch()?;

    // THEN: The projected stats structs retain their original validity.
    let adds = batch.column_by_name("add").unwrap().as_struct();
    let stats = adds.column_by_name("stats").unwrap();
    assert!(stats.is_null(0));
    assert!(stats.is_valid(1));
    Ok(())
}

#[test]
fn common_input_schema_keeps_table_statistics_independently_of_checks() -> KernelResult<()> {
    let stats_schema = schema_ref! {
        nullable "numRecords": LONG,
        nullable "minValues": { nullable "unused_by_checks": DOUBLE },
    };
    let input = build_input(&[], &[], &stats_schema, None)?.build()?;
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
        let plan = build_plan(&[], &[], &[check], &stats_schema, None)?;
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
#[case::add_wrong_clustering_provider_type(true, SchemaStructPatchBuilder::new()
    .append(StructField::nullable("clusteringProvider", DataType::LONG)),
    "Unexpected input type at clusteringProvider")]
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
    let error = build_plan(&adds, &removes, &checks, &STATS_SCHEMA, None).unwrap_err();
    assert!(error.to_string().contains(expected_error), "{error}");
    Ok(())
}

#[rstest]
fn empty_inputs(#[values(false, true)] with_source: bool) -> KernelResult<()> {
    let executor = SyncPlanExecutor::default();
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
    let plan = build_plan(&sources, &[], &checks, &STATS_SCHEMA, None)?;
    let summary = executor.execute_plan_into(plan)?;
    validate_result(summary, &checks)
}

#[rstest]
#[case::overlap(
    false,
    "overlapping fresh row ID ranges [13..=15] for 'a' and [15..=17] for 'b'"
)]
#[case::late_failure(true, "range stream failed")]
fn fresh_ranges_reject_overlaps_and_errors_after_the_first_batch(
    #[case] late_failure: bool,
    #[case] expected: &str,
) -> KernelResult<()> {
    // GIVEN: The executor returns one valid range, followed by a conflict or a stream error.
    let schema = schema_ref! {
        ..(add_schema(STATS_SCHEMA.clone()).fields()),
        nullable "baseRowId": LONG,
        nullable "defaultRowCommitVersion": LONG,
    };
    let source = RelationRef::new("adds", schema);
    let batch = |path: &str, first: i64| {
        let plan = PlanBuilder::values(
            FreshRowRange::schema_ref().clone(),
            vec![vec![
                path.to_owned().into(),
                first.into(),
                (first + 2).into(),
            ]],
        )?
        .build()?;
        SyncPlanExecutor::default()
            .execute_plan(plan)?
            .into_data()?
            .next()
            .unwrap()
    };
    let first = batch("a", 13)?;
    let second = if late_failure {
        Err(KernelError::generic("range stream failed"))
    } else {
        Ok(batch("b", 15)?)
    };
    let stream = Box::new([Ok(first), second].into_iter());
    let executor = StreamPlanExecutor(std::sync::Mutex::new(Some(PlanResult::Data(stream))));

    // WHEN: Pre-commit validation computes the highest fresh row ID.
    let result = validate_fresh_ranges(&executor, &[source], 1 /* commit_version */);

    // THEN: The first batch alone cannot establish a valid high-water mark.
    assert_result_error_with_message(result, expected);
    Ok(())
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
    let executor = SyncPlanExecutor::default();
    let source = executor.execute_and_retain(
        "adds",
        fields_input(
            Some("part"),
            Some(if invalid_size { -1 } else { 1 }),
            Some(1),
        )?
        .build()?,
    )?;
    let plan = build_plan(&[source], &[], &checks, &STATS_SCHEMA, None)?;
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

#[rstest]
#[case::empty(&[], None)]
#[case::unique_adds(&[add(Some("a"), Some(1), Some(1)), add(Some("b"), Some(1), Some(1))], None)]
#[case::unique_removes(&[remove(Some("a"), Some(1)), remove(Some("b"), Some(1))], None)]
#[case::distinct_actions(&[add(Some("a"), Some(1), Some(1)), remove(Some("b"), Some(1))], None)]
#[case::duplicate_adds(&[add(Some("a"), Some(1), Some(1)), add(Some("a"), Some(2), Some(2))],
    Some("multiple AddFile actions with the same path 'a'"))]
#[case::duplicate_removes(&[remove(Some("a"), Some(1)), remove(Some("a"), Some(2))],
    Some("multiple RemoveFile actions with the same path 'a'"))]
#[case::same_identity(&[add(Some("a"), Some(1), Some(1)), remove(Some("a"), Some(1))],
    Some("AddFile and RemoveFile actions for path 'a' with the same DV identity"))]
#[case::late_duplicate(&[add(Some("a"), Some(1), Some(1)), add(Some("b"), Some(1), Some(1)),
    add(Some("b"), Some(2), Some(2))], Some("multiple AddFile actions with the same path 'b'"))]
fn file_action_paths_are_unique_across_relations(
    #[case] actions: &[StagedAction],
    #[case] error: Option<&str>,
) -> KernelResult<()> {
    assert_result(
        run_checks(vec![Box::new(FileActionUniquenessCheck)], actions),
        error,
    )
}

#[rstest]
fn duplicate_paths_within_relation_are_rejected(
    #[values(false, true)] is_add: bool,
    #[values(false, true)] multiple_batches: bool,
) -> KernelResult<()> {
    let executor = SyncPlanExecutor::default();
    let action = if is_add {
        add(Some("same"), Some(1), Some(1))
    } else {
        remove(Some("same"), Some(1))
    };
    // GIVEN: identical paths in one retained relation, within or across batches.
    let source = if multiple_batches {
        let source = make_ref(&executor, &[action])?;
        let input = PlanBuilder::relation_source(source);
        executor.execute_and_retain(
            "multi-batch",
            PlanBuilder::union_all([input.clone(), input])?.build()?,
        )?
    } else {
        make_ref(&executor, &[action.clone(), action])?
    };
    let (adds, removes) = if is_add {
        (vec![source], vec![])
    } else {
        (vec![], vec![source])
    };
    let checks: CheckList = vec![Box::new(FileActionUniquenessCheck)];
    // WHEN: the pre-commit plan aggregates every batch of the relation.
    let plan = build_plan(&adds, &removes, &checks, &STATS_SCHEMA, None)?;
    // THEN: the repeated path is rejected.
    assert_result(
        validate_result(executor.execute_plan_into(plan)?, &checks),
        Some("with the same path 'same'"),
    )
}

#[rstest]
#[case::absent(Value::Null)]
#[case::inline(dv("i", "inline", None))]
#[case::persisted(dv("u", DV_PATH, Some(1)))]
fn uniqueness_respects_deletion_vectors(
    #[case] descriptor: Value,
    #[values(false, true)] with_opposite_action: bool,
    #[values(false, true)] duplicate: bool,
    #[values(false, true)] is_add: bool,
) -> KernelResult<()> {
    // GIVEN: an action with an optional DV, optionally repeated or paired with a plain action.
    let executor = SyncPlanExecutor::default();
    let schema = file_action_with_dv_schema();
    let row = json!({
        "path": "same", "size": 1, "modificationTime": 1, "partitionValues": {},
        "deletionVector": descriptor,
    });
    let mut actions = vec![stage_rows(&executor, schema.clone(), [row])?];
    if duplicate {
        // A different DV ID still conflicts: paths must be unique within each action type.
        actions.push(stage_rows(
            &executor,
            schema,
            [json!({
                "path": "same", "size": 1, "modificationTime": 1, "partitionValues": {},
                "deletionVector": dv("i", "other", None),
            })],
        )?);
    }
    let opposite = if with_opposite_action {
        let action = if is_add {
            remove(Some("same"), Some(1))
        } else {
            add(Some("same"), Some(1), Some(1))
        };
        vec![make_ref(&executor, &[action])?]
    } else {
        vec![]
    };
    let (adds, removes) = if is_add {
        (actions, opposite)
    } else {
        (opposite, actions)
    };
    let checks: CheckList = vec![
        Box::new(DeletionVectorFieldsCheck),
        Box::new(FileActionUniquenessCheck),
    ];

    // WHEN: the aggregate check evaluates the complete staged transaction.
    let plan = build_plan(&adds, &removes, &checks, &STATS_SCHEMA, None)?;
    let result = validate_result(executor.execute_plan_into(plan)?, &checks);

    // THEN: a DV distinguishes opposite actions, but cannot permit repeated actions of one type.
    let expected = if duplicate {
        Some(if is_add {
            "multiple AddFile actions with the same path 'same'"
        } else {
            "multiple RemoveFile actions with the same path 'same'"
        })
    } else if with_opposite_action && descriptor.is_null() {
        Some("add DV None, remove DV None")
    } else {
        None
    };
    assert_result(result, expected)
}

#[rstest]
#[case::both_absent(Value::Null, Value::Null, Some("add DV None, remove DV None"))]
#[case::one_absent(Value::Null, dv("u", DV_PATH, Some(1)), None)]
#[case::same(
    dv("u", DV_PATH, Some(1)),
    dv("u", DV_PATH, Some(1)),
    Some("same DV identity")
)]
#[case::different_storage(dv("u", DV_PATH, None), dv("i", DV_PATH, None), None)]
#[case::different_path(dv("u", DV_PATH, Some(1)), dv("u", OTHER_DV_PATH, Some(1)), None)]
#[case::different_offset(dv("u", DV_PATH, Some(1)), dv("u", DV_PATH, Some(2)), None)]
#[case::absent_offset(dv("u", DV_PATH, None), dv("u", DV_PATH, Some(0)), None)]
#[case::same_absent_offset(
    dv("i", "inline", None),
    dv("i", "inline", None),
    Some("same DV identity")
)]
#[case::different_metadata(dv("u", DV_PATH, Some(1)),
    json!({"storageType": "u", "pathOrInlineDv": DV_PATH, "offset": 1, "sizeInBytes": 999, "cardinality": 42}),
    Some("size_in_bytes: 999, cardinality: 42"))]
fn uniqueness_compares_dv_identities(
    #[case] add_dv: Value,
    #[case] remove_dv: Value,
    #[case] error: Option<&str>,
    #[values(false, true)] swap_actions: bool,
) -> KernelResult<()> {
    // GIVEN: a valid pair on one path, followed by a pair whose DV identities may conflict.
    let executor = SyncPlanExecutor::default();
    let (add_dv, remove_dv) = if swap_actions {
        (remove_dv, add_dv)
    } else {
        (add_dv, remove_dv)
    };
    let stage = |descriptor, first_dv| {
        stage_rows(
            &executor,
            file_action_with_dv_schema(),
            [
                json!({"path": "good", "size": 1, "modificationTime": 1, "partitionValues": {},
            "deletionVector": first_dv}),
                json!({"path": "same", "size": 1, "modificationTime": 1, "partitionValues": {},
            "deletionVector": descriptor}),
            ],
        )
    };
    let adds = vec![stage(add_dv, dv("u", DV_PATH, None))?];
    let removes = vec![stage(remove_dv, Value::Null)?];
    let checks: CheckList = vec![Box::new(FileActionUniquenessCheck)];

    // WHEN: the check aggregates both descriptors and compares their identities.
    let plan = build_plan(&adds, &removes, &checks, &STATS_SCHEMA, None)?;

    // THEN: only equal identities conflict, including two absent DVs.
    let result = validate_result(executor.execute_plan_into(plan)?, &checks);
    assert_result(result, error)
}

#[rstest]
#[case::null_storage(json!({"storageType": null}), "missing required field 'storageType'")]
#[case::null_path(json!({"pathOrInlineDv": null}), "missing required field 'pathOrInlineDv'")]
#[case::null_size(json!({"sizeInBytes": null}), "missing required field 'sizeInBytes'")]
#[case::null_cardinality(json!({"cardinality": null}), "missing required field 'cardinality'")]
#[case::all_null(json!({"storageType": null, "pathOrInlineDv": null,
    "sizeInBytes": null, "cardinality": null}), "missing required field 'storageType'")]
#[case::unknown_storage(json!({"storageType": "x"}), "unsupported storageType")]
#[case::empty_storage(json!({"storageType": ""}), "unsupported storageType")]
#[case::negative_size(json!({"sizeInBytes": -1}), "size_in_bytes must be non-negative")]
#[case::negative_cardinality(json!({"cardinality": -1}), "cardinality must be non-negative")]
#[case::negative_offset(json!({"offset": -1}), "offset must be non-negative")]
#[case::inline_offset(json!({"storageType": "i", "offset": 0}),
    "inline deletion vectors must not carry an offset")]
#[cfg_attr(
    not(feature = "adaptive-metadata-in-dev"),
    case::unsupported_relative(json!({"storageType": "r"}), "unsupported storageType")
)]
fn invalid_dv_fields_reject_staged_actions(
    #[case] fields: Value,
    #[case] expected_error: &str,
    #[values(false, true)] is_add: bool,
) -> KernelResult<()> {
    // GIVEN: a descriptor rejected by the constructor, after a valid row.
    let executor = SyncPlanExecutor::default();
    let mut descriptor = dv("u", DV_PATH, None);
    descriptor
        .as_object_mut()
        .unwrap()
        .extend(fields.as_object().unwrap().clone());
    assert!(serde_json::from_value::<DeletionVectorDescriptor>(descriptor.clone()).is_err());
    let row = json!({"path": "same", "size": 1, "modificationTime": 1,
        "partitionValues": {}, "deletionVector": descriptor});
    let rows = [
        json!({"path": "good", "size": 1, "modificationTime": 1,
            "partitionValues": {}, "deletionVector": dv("u", DV_PATH, None)}),
        row,
    ];
    // Nullable input fields let malformed descriptors reach the row check instead of failing JSON
    // parsing on the schema's nullability constraints.
    let schema = Arc::new(schema_with_all_fields_nullable(
        &file_action_with_dv_schema(),
    ));
    let source = stage_rows(&executor, schema, rows)?;
    let (adds, removes) = if is_add {
        (vec![source], vec![])
    } else {
        (vec![], vec![source])
    };
    let checks: CheckList = vec![Box::new(DeletionVectorFieldsCheck)];

    // WHEN: the row check validates the staged descriptors.
    let plan = build_plan(&adds, &removes, &checks, &STATS_SCHEMA, None)?;
    let result = validate_result(executor.execute_plan_into(plan)?, &checks);

    // THEN: the row check reports the invalid field with file context.
    assert_result_error_with_message(
        result,
        &format!("DeletionVector for 'same': {expected_error}"),
    );
    Ok(())
}

#[rstest]
#[case::short_relative(
    dv("u", "abc", None),
    "persisted-relative DV path must be at least 20 bytes"
)]
#[case::invalid_z85(
    dv("u", "~~~~~~~~~~~~~~~~~~~~", None),
    "persisted-relative DV path must end with a z85-encoded UUID"
)]
#[case::invalid_absolute(
    dv("p", "relative/path", None),
    "persisted-absolute DV path must parse as a URL"
)]
fn invalid_dv_diagnostic_can_fail_before_row_checks(
    #[case] descriptor: Value,
    #[case] expected_decode_error: &str,
    #[values(false, true)] is_add: bool,
    #[values(false, true)] duplicate: bool,
) -> KernelResult<()> {
    // GIVEN: a negative file size and a malformed DV path, optionally repeated to fail uniqueness.
    let executor = SyncPlanExecutor::default();
    let row = json!({"path": "same", "size": -1, "modificationTime": 1,
        "partitionValues": {}, "deletionVector": descriptor});
    let source = stage_rows(
        &executor,
        file_action_with_dv_schema(),
        vec![row; if duplicate { 2 } else { 1 }],
    )?;
    let (adds, removes) = if is_add {
        (vec![source], vec![])
    } else {
        (vec![], vec![source])
    };
    let checks: CheckList = vec![
        Box::new(AddFileFieldsCheck),
        Box::new(RemoveFileFieldsCheck),
        Box::new(DeletionVectorFieldsCheck),
        Box::new(FileActionUniquenessCheck),
    ];

    // WHEN: the summary is decoded before checks are evaluated in selection order.
    let plan = build_plan(&adds, &removes, &checks, &STATS_SCHEMA, None)?;
    let summary = executor.execute_plan_into::<CheckResults>(plan);

    // THEN: a malformed DV in a duplicate diagnostic rejects the commit during decoding, even
    // though the size check precedes uniqueness. Without duplicates, the size check rejects it.
    if duplicate {
        assert_result_error_with_message(summary, expected_decode_error);
    } else {
        assert_result(validate_result(summary?, &checks), Some("negative size -1"))?;
    }
    Ok(())
}

#[rstest]
#[case::relative("u", DV_PATH, None)]
#[case::relative_zero_offset("u", DV_PATH, Some(0))]
#[case::relative_max_offset("u", DV_PATH, Some(i32::MAX))]
#[case::absolute("p", "s3://bucket/dv", Some(0))]
#[case::inline("i", "inline payload is validated when read", None)]
#[cfg_attr(
    feature = "adaptive-metadata-in-dev",
    case::unencoded_relative("r", "dv/data.bin", Some(0))
)]
fn valid_dv_fields_are_accepted(
    #[case] storage_type: &str,
    #[case] path: &str,
    #[case] offset: Option<i32>,
    #[values(0, i32::MAX)] size: i32,
    #[values(0, i64::MAX)] cardinality: i64,
    #[values(false, true)] is_add: bool,
) -> KernelResult<()> {
    // GIVEN: a constructor-valid descriptor at numeric boundaries, plus absent and null DVs.
    let executor = SyncPlanExecutor::default();
    let mut descriptor = dv(storage_type, path, offset);
    descriptor["sizeInBytes"] = json!(size);
    descriptor["cardinality"] = json!(cardinality);
    serde_json::from_value::<DeletionVectorDescriptor>(descriptor.clone()).unwrap();
    let source = stage_rows(
        &executor,
        file_action_with_dv_schema(),
        [
            json!({"path": "valid", "size": 1, "modificationTime": 1,
                "partitionValues": {}, "deletionVector": descriptor}),
            json!({"path": "absent-dv", "size": 1, "modificationTime": 1,
                "partitionValues": {}}),
            json!({"path": "null-dv", "size": 1, "modificationTime": 1,
                "partitionValues": {}, "deletionVector": null}),
        ],
    )?;
    let (adds, removes) = if is_add {
        (vec![source], vec![])
    } else {
        (vec![], vec![source])
    };
    let checks: CheckList = vec![Box::new(DeletionVectorFieldsCheck)];

    // WHEN: the row check validates the staged descriptor.
    let plan = build_plan(&adds, &removes, &checks, &STATS_SCHEMA, None)?;

    // THEN: valid descriptors and files without DVs pass the field check.
    validate_result(executor.execute_plan_into(plan)?, &checks)
}

const DV_PATH: &str = "00000000000000000000";
const OTHER_DV_PATH: &str = "00000000000000000001";

fn file_action_with_dv_schema() -> SchemaRef {
    schema_ref! {
        ..(add_schema(STATS_SCHEMA.clone()).fields()),
        (scan_row_schema().field("fileConstantValues").unwrap()),
        nullable "deletionVector": (DeletionVectorDescriptor::to_schema()),
    }
}

fn dv(storage_type: &str, path: &str, offset: Option<i32>) -> Value {
    json!({"storageType": storage_type, "pathOrInlineDv": path, "offset": offset,
        "sizeInBytes": 10, "cardinality": 1})
}

#[rstest]
#[case::add_first(false, "negative size -1")]
#[case::uniqueness_first(true, "multiple AddFile actions")]
fn aggregate_and_row_checks_follow_selection_order(
    #[case] aggregate_first: bool,
    #[case] expected_error: &str,
) -> KernelResult<()> {
    let mut checks: CheckList = vec![
        Box::new(AddFileFieldsCheck),
        Box::new(FileActionUniquenessCheck),
    ];
    if aggregate_first {
        checks.reverse();
    }
    assert_result(
        run_checks(
            checks,
            &[
                add(Some("same"), Some(-1), Some(1)),
                add(Some("same"), Some(1), Some(1)),
            ],
        ),
        Some(expected_error),
    )
}

#[test]
fn missing_path_is_reported_before_invalid_dv() -> KernelResult<()> {
    // GIVEN: a remove with both a missing file path and an invalid inline DV offset.
    let executor = SyncPlanExecutor::default();
    let removes = vec![stage_rows(
        &executor,
        file_action_with_dv_schema(),
        [json!({"size": 1, "deletionVector": dv("i", "inline", Some(0))})],
    )?];
    let checks: CheckList = vec![
        Box::new(RemoveFileFieldsCheck),
        Box::new(DeletionVectorFieldsCheck),
        Box::new(FileActionUniquenessCheck),
    ];
    // WHEN: row and aggregate errors are collected into the same typed summary.
    let plan = build_plan(&[], &removes, &checks, &STATS_SCHEMA, None)?;
    // THEN: the nullable aggregate payload preserves the row check's priority.
    assert_result(
        validate_result(executor.execute_plan_into(plan)?, &checks),
        Some("missing required field 'path'"),
    )
}
