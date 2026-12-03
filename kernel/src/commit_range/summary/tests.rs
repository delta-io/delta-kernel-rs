use rstest::rstest;
use test_utils::assert_result_error_with_message;

use super::*;
use crate::commit_range::tests::{
    COMMIT_INFO_NO_ICT, ICT_METADATA_ENABLED, ICT_PROTOCOL_LINE, UNSUPPORTED_PROTOCOL_LINE,
    VALID_METADATA_LINE, VALID_PROTOCOL_LINE, commit_info_with_ict, engine_with_commits,
    mapped_int, stored_as,
};
use crate::commit_range::{CommitOrdering, DeltaAction, SchemaChange};
use crate::engine::arrow_data::{ArrowEngineData, EngineDataArrowExt as _};
use crate::engine::sync::SyncEngine;
use crate::expressions::ColumnName;
use crate::object_store::memory::InMemory;
use crate::schema::StructType;
use crate::snapshot::SnapshotRef;
use crate::unit_test_utils::MockTableConfigurationBuilder;
use crate::{Engine, Operation};

/// Runs `summary_plan` on `engine` and returns its rows.
fn execute_summary_plan(
    summary_plan: &CommitSummaryPlan,
    engine: &dyn Engine,
) -> Vec<KernelResult<Box<dyn EngineData>>> {
    engine
        .require_plan_executor()
        .unwrap()
        .execute_op(Operation::QueryPlan(summary_plan.plan().clone()))
        .unwrap()
        .into_data()
        .unwrap()
        .collect()
}

/// Summarizes the commits of `range`, which apply to `before_start`, by executing the summary
/// plan on `engine`.
fn summarize(
    range: &CommitRange,
    engine: &dyn Engine,
    before_start: Option<TableState>,
) -> Result<Vec<CommitSummary>> {
    let summary_plan = range.get_commit_summary_plan(before_start)?;
    let rows = execute_summary_plan(&summary_plan, engine);
    summary_plan.validate_and_get_commit_summaries(rows)
}

/// The range `[start_version, end_version]` of the table at `table_root`.
fn range_over(
    engine: &dyn Engine,
    table_root: &str,
    start_version: Version,
    end_version: Version,
) -> CommitRange {
    CommitRange::builder_for(table_root, start_version)
        .with_end_version(end_version)
        .build(engine)
        .unwrap()
}

fn snapshot_at(engine: &dyn Engine, table_root: &str, version: Version) -> SnapshotRef {
    Snapshot::builder_for(table_root)
        .at_version(version)
        .build(engine)
        .unwrap()
}

fn state_at(engine: &dyn Engine, table_root: &str, version: Version) -> TableState {
    TableState::from_snapshot(&snapshot_at(engine, table_root, version))
}

/// The state before a range that starts at `start_version`, or `None` for a range that starts
/// at version 0.
fn state_before(
    engine: &dyn Engine,
    table_root: &str,
    start_version: Version,
) -> Option<TableState> {
    let version_before_start = start_version.checked_sub(1)?;
    Some(state_at(engine, table_root, version_before_start))
}

/// The version and timestamp of every commit of `range`, as [`CommitRange::commits`] reports
/// them.
fn imperative_commits(range: &CommitRange, engine: &Arc<dyn Engine>) -> Vec<(Version, i64)> {
    range
        .commits(engine.clone(), None, &[DeltaAction::Add])
        .unwrap()
        .map(|commit| commit.map(|commit| (commit.version(), commit.timestamp())))
        .try_collect()
        .unwrap()
}

/// Builds the range `[start_version, end_version]` over `commits` and summarizes it with the
/// [`state_before`] its start version.
async fn summarize_commits(
    commits: &[(u64, &str)],
    start_version: Version,
    end_version: Version,
) -> Result<Vec<CommitSummary>> {
    let (engine, table_root) = engine_with_commits(commits).await;
    let range = CommitRange::builder_for(table_root, start_version)
        .with_end_version(end_version)
        .build(engine.as_ref())?;
    let before_start = state_before(engine.as_ref(), table_root, start_version);
    summarize(&range, engine.as_ref(), before_start)
}

fn add_line(path: &str, data_change: bool) -> String {
    format!(
        r#"{{"add":{{"path":"{path}","partitionValues":{{}},"size":1,"modificationTime":1,"dataChange":{data_change}}}}}"#
    )
}

fn remove_line(path: &str, data_change: bool) -> String {
    format!(r#"{{"remove":{{"path":"{path}","dataChange":{data_change}}}}}"#)
}

fn commit_info_line(operation: &str, metrics: &[(&str, &str)]) -> String {
    let metrics: serde_json::Map<_, _> = metrics
        .iter()
        .map(|(name, value)| (name.to_string(), (*value).into()))
        .collect();
    serde_json::json!({
        "commitInfo": {"timestamp": 0, "operation": operation, "operationMetrics": metrics}
    })
    .to_string()
}

fn metadata_line(
    schema: &StructType,
    partition_columns: &[&str],
    configuration: &[(&str, &str)],
) -> String {
    let configuration: serde_json::Map<_, _> = configuration
        .iter()
        .map(|(name, value)| (name.to_string(), (*value).into()))
        .collect();
    serde_json::json!({
        "metaData": {
            "id": "00000000-0000-0000-0000-000000000000",
            "format": {"provider": "parquet", "options": {}},
            "schemaString": serde_json::to_string(schema).unwrap(),
            "partitionColumns": partition_columns,
            "configuration": configuration,
            "createdTime": 1000,
        }
    })
    .to_string()
}

const COLUMN_MAPPING_PROTOCOL_LINE: &str =
    r#"{"protocol":{"minReaderVersion":2,"minWriterVersion":5}}"#;

fn column_mapping_metadata_line(schema: &StructType) -> String {
    metadata_line(schema, &[], &[("delta.columnMapping.mode", "name")])
}

fn dropped(name: &str) -> SchemaChange {
    SchemaChange::DropColumn {
        column: ColumnName::new([name]),
    }
}

fn added(field: StructField) -> SchemaChange {
    SchemaChange::AddColumn {
        column: ColumnName::new([field.name()]),
        nullable: field.is_nullable(),
    }
}

/// The file facts of a summary: data change, then added and removed files.
type Facts = (Option<bool>, [Option<i64>; 2]);

fn facts(summary: &CommitSummary) -> Facts {
    (
        summary.has_data_change(),
        [summary.num_added_files(), summary.num_removed_files()],
    )
}

/// Operation metrics by name, sorted.
type Metrics<'a> = Vec<(&'a str, &'a str)>;

/// The operation of a summary and its metrics.
fn operation(summary: &CommitSummary) -> (Option<&str>, Option<Metrics<'_>>) {
    let metrics = summary.operation_metrics().map(|metrics| {
        let metrics = metrics.iter().map(|(name, value)| (&**name, &**value));
        metrics.sorted().collect()
    });
    (summary.operation(), metrics)
}

#[tokio::test]
async fn summarizes_every_commit_of_a_range() {
    let schema = schema! { nullable "id": LONG };
    let commits = [
        [
            VALID_PROTOCOL_LINE.to_string(),
            metadata_line(&schema, &[], &[]),
            commit_info_line("WRITE", &[("numFiles", "2"), ("numOutputRows", "3")]),
            add_line("a", true),
            add_line("b", true),
        ]
        .join("\n"),
        [
            commit_info_line("DELETE", &[("numDeletedRows", "1"), ("numCopiedRows", "2")]),
            remove_line("a", true),
            add_line("c", true),
        ]
        .join("\n"),
        [
            commit_info_line("OPTIMIZE", &[("numAddedFiles", "1")]),
            remove_line("b", false),
            remove_line("c", false),
            add_line("d", false),
        ]
        .join("\n"),
        add_line("e", true),
    ];
    let commits = Vec::from_iter(
        commits
            .iter()
            .enumerate()
            .map(|(v, c)| (v as u64, c.as_str())),
    );
    let (engine, table_root) = engine_with_commits(&commits).await;
    let range = range_over(engine.as_ref(), table_root, 0, 3);

    let before_start = state_before(engine.as_ref(), table_root, 0);
    let summaries = summarize(&range, engine.as_ref(), before_start).unwrap();

    let expected: [Facts; 4] = [
        (Some(true), [Some(2), Some(0)]),
        (Some(true), [Some(1), Some(1)]),
        (Some(false), [Some(1), Some(2)]),
        (Some(true), [Some(1), Some(0)]),
    ];
    assert_eq!(Vec::from_iter(summaries.iter().map(facts)), expected);

    // The operation and its metrics are reported as the writer recorded them.
    let expected = [
        (
            Some("WRITE"),
            Some(vec![("numFiles", "2"), ("numOutputRows", "3")]),
        ),
        (
            Some("DELETE"),
            Some(vec![("numCopiedRows", "2"), ("numDeletedRows", "1")]),
        ),
        (Some("OPTIMIZE"), Some(vec![("numAddedFiles", "1")])),
        (None, None),
    ];
    assert_eq!(Vec::from_iter(summaries.iter().map(operation)), expected);

    // Versions and timestamps match the imperative iterator.
    let declarative = Vec::from_iter(summaries.iter().map(|s| (s.version(), s.timestamp())));
    assert_eq!(declarative, imperative_commits(&range, &engine));

    // The first commit creates the table, and later commits leave its schema unchanged.
    for summary in &summaries {
        assert_eq!(summary.schema().as_ref(), &schema);
        assert!(summary.partition_columns().is_empty());
    }
    let id = StructField::nullable("id", DataType::LONG);
    assert_eq!(summaries[0].schema_changes(), [added(id)]);
    for summary in &summaries[1..] {
        assert!(summary.schema_changes().is_empty());
    }
}

#[rstest]
#[tokio::test]
async fn validation_does_not_depend_on_row_order_or_batching(
    #[values(CommitOrdering::AscendingOrder, CommitOrdering::DescendingOrder)]
    ordering: CommitOrdering,
) {
    let first = [
        VALID_PROTOCOL_LINE,
        VALID_METADATA_LINE,
        &add_line("a", true),
    ]
    .join("\n");
    let second = remove_line("a", true);
    let third = add_line("b", true);
    let (engine, table_root) = engine_with_commits(&[(0, &first), (1, &second), (2, &third)]).await;
    let range = CommitRange::builder_for(table_root, 0)
        .with_end_version(2)
        .with_ordering(ordering)
        .build(engine.as_ref())
        .unwrap();
    let before_start = state_before(engine.as_ref(), table_root, 0);
    let summary_plan = range.get_commit_summary_plan(before_start).unwrap();

    // One single-row batch per commit, in reverse order.
    let mut rows = Vec::new();
    for batch in execute_summary_plan(&summary_plan, engine.as_ref()) {
        let batch = batch.unwrap().try_into_record_batch().unwrap();
        for row in 0..batch.num_rows() {
            let row: Box<dyn EngineData> = Box::new(ArrowEngineData::new(batch.slice(row, 1)));
            rows.push(Ok(row));
        }
    }
    rows.reverse();
    let summaries = summary_plan
        .validate_and_get_commit_summaries(rows)
        .unwrap();

    let mut expected = vec![
        (0, [Some(1), Some(0)]),
        (1, [Some(0), Some(1)]),
        (2, [Some(1), Some(0)]),
    ];
    if ordering == CommitOrdering::DescendingOrder {
        expected.reverse();
    }
    let actual = Vec::from_iter(
        summaries
            .iter()
            .map(|s| (s.version(), [s.num_added_files(), s.num_removed_files()])),
    );
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn operation_without_metrics_reports_no_metrics() {
    let create = [
        VALID_PROTOCOL_LINE,
        VALID_METADATA_LINE,
        r#"{"commitInfo":{"timestamp":0,"operation":"CREATE TABLE"}}"#,
    ];
    let commits = [(0, &*create.join("\n"))];

    let summaries = summarize_commits(&commits, 0, 0).await.unwrap();

    assert_eq!(operation(&summaries[0]), (Some("CREATE TABLE"), None));
    assert_eq!(facts(&summaries[0]), (Some(false), [Some(0), Some(0)]));
}

#[tokio::test]
async fn metrics_recorded_as_numbers_or_booleans_are_reported_as_their_json_text() {
    let write = r#"{"commitInfo":{"timestamp":0,"operation":"WRITE","operationMetrics":{"numFiles":1,"overwrite":true,"note":"x"}}}"#;
    let create = [VALID_PROTOCOL_LINE, VALID_METADATA_LINE, write];
    let commits = [(0, &*create.join("\n"))];

    let summaries = summarize_commits(&commits, 0, 0).await.unwrap();

    let metrics = vec![("note", "x"), ("numFiles", "1"), ("overwrite", "true")];
    assert_eq!(operation(&summaries[0]), (Some("WRITE"), Some(metrics)));
}

#[tokio::test]
async fn null_metric_is_omitted_and_empty_metrics_are_reported_as_empty() {
    let commit_info = |metrics: serde_json::Value| {
        let commit_info = serde_json::json!({
            "commitInfo": {"timestamp": 0, "operation": "WRITE", "operationMetrics": metrics}
        });
        commit_info.to_string()
    };
    let create = [
        VALID_PROTOCOL_LINE,
        VALID_METADATA_LINE,
        &commit_info(serde_json::json!({"numFiles": "1", "numOutputRows": null})),
    ]
    .join("\n");
    let commits = [(0, &*create), (1, &*commit_info(serde_json::json!({})))];

    let summaries = summarize_commits(&commits, 0, 1).await.unwrap();

    let metrics = vec![("numFiles", "1")];
    assert_eq!(operation(&summaries[0]), (Some("WRITE"), Some(metrics)));
    assert_eq!(operation(&summaries[1]), (Some("WRITE"), Some(vec![])));
}

#[tokio::test]
async fn range_without_commit_range_validation_has_no_summary_plan() {
    let create = [VALID_PROTOCOL_LINE, VALID_METADATA_LINE].join("\n");
    let (engine, table_root) = engine_with_commits(&[(0, &create)]).await;
    let range = CommitRange::builder_for(table_root, 0)
        .with_commit_range_validation(false)
        .build(engine.as_ref())
        .unwrap();

    let before_start = state_before(engine.as_ref(), table_root, 0);
    assert_result_error_with_message(
        range.get_commit_summary_plan(before_start),
        "A commit summary plan is not supported for this range",
    );
}

#[tokio::test]
async fn every_commit_reports_the_schema_and_partition_columns_as_of_it() {
    let before = schema! { nullable "id": LONG };
    let after = schema! { nullable "id": LONG, nullable "part": STRING };
    let create = [VALID_PROTOCOL_LINE, &metadata_line(&before, &[], &[])].join("\n");
    let changes_metadata = metadata_line(&after, &["part"], &[]);
    let commits = [
        (0, &*create),
        (1, &*add_line("a", true)),
        (2, &*changes_metadata),
    ];

    let summaries = summarize_commits(&commits, 1, 2).await.unwrap();

    // Version 1 does not set the metadata: its schema comes from the state before the range.
    assert_eq!(summaries[0].schema().as_ref(), &before);
    assert!(summaries[0].partition_columns().is_empty());
    assert!(!summaries[0].partition_columns_changed());
    assert!(summaries[0].schema_changes().is_empty());

    assert_eq!(summaries[1].schema().as_ref(), &after);
    assert_eq!(summaries[1].partition_columns(), ["part"]);
    assert!(summaries[1].partition_columns_changed());
    let part = StructField::nullable("part", DataType::STRING);
    assert_eq!(summaries[1].schema_changes(), [added(part)]);
}

#[tokio::test]
async fn every_commit_reports_whether_row_tracking_is_enabled_as_of_it() {
    let schema = schema! { nullable "id": LONG };
    let row_tracking_protocol = r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":7,"writerFeatures":["rowTracking","domainMetadata"]}}"#;
    let enabled = metadata_line(&schema, &[], &[("delta.enableRowTracking", "true")]);
    let create = [row_tracking_protocol, &enabled].join("\n");
    let commits = [
        (0, &*create),
        (1, &*add_line("a", true)),
        // The table still supports row tracking, but the property is gone.
        (2, &*metadata_line(&schema, &[], &[])),
        (3, &*enabled),
    ];

    let summaries = summarize_commits(&commits, 0, 3).await.unwrap();

    let row_tracking = Vec::from_iter(summaries.iter().map(CommitSummary::is_row_tracking_enabled));
    assert_eq!(row_tracking, [true, true, false, true]);
}

#[tokio::test]
async fn range_applies_to_the_state_of_its_table_at_the_version_before_it() {
    let create = [VALID_PROTOCOL_LINE, VALID_METADATA_LINE].join("\n");
    let commits = [
        (0, &*create),
        (1, &*add_line("a", true)),
        (2, &*add_line("b", true)),
    ];
    let (engine, table_root) = engine_with_commits(&commits).await;
    let state = |version| state_at(engine.as_ref(), table_root, version);
    let range = range_over(engine.as_ref(), table_root, 1, 2);

    assert!(range.get_commit_summary_plan(Some(state(0))).is_ok());
    assert_result_error_with_message(
        range.get_commit_summary_plan(Some(state(1))),
        "table state version 1 does not match the version before start_version (0)",
    );
    // What the first commit of the range changed depends on the state before it.
    assert_result_error_with_message(
        range.get_commit_summary_plan(None),
        "a commit range that starts at version 1 needs the table state at version 0",
    );

    // No version precedes version 0.
    let from_creation = range_over(engine.as_ref(), table_root, 0, 2);
    assert!(from_creation.get_commit_summary_plan(None).is_ok());
    assert_result_error_with_message(
        from_creation.get_commit_summary_plan(Some(state(0))),
        "a commit range that starts at version 0 has no version before it",
    );

    // The state of another table, at the version that the range requires.
    let other_root = "memory:///other/";
    let other_store = Arc::new(InMemory::new());
    test_utils::add_commit(other_root, other_store.as_ref(), 0, create.clone())
        .await
        .unwrap();
    let other_engine = SyncEngine::new_with_store(other_store);
    let other_state = state_at(&other_engine, other_root, 0);
    assert_result_error_with_message(
        range.get_commit_summary_plan(Some(other_state)),
        "does not match commit range table root",
    );
}

#[tokio::test]
async fn column_mapping_reports_a_column_dropped_and_added_back_under_the_same_name() {
    let before = StructType::try_new([mapped_int("id", 1), mapped_int("value", 2)]).unwrap();
    let after = StructType::try_new([mapped_int("id", 1), mapped_int("value", 3)]).unwrap();
    let renamed = StructType::try_new([mapped_int("key", 1), mapped_int("value", 3)]).unwrap();
    let create = [
        COLUMN_MAPPING_PROTOCOL_LINE,
        &column_mapping_metadata_line(&before),
    ]
    .join("\n");
    let commits = [
        (0, &*create),
        (1, &*column_mapping_metadata_line(&after)),
        (2, &*column_mapping_metadata_line(&renamed)),
    ];

    let summaries = summarize_commits(&commits, 0, 2).await.unwrap();

    let names = |summary: &CommitSummary| {
        Vec::from_iter(summary.schema().fields().map(|f| f.name().clone()))
    };
    assert_eq!(names(&summaries[0]), names(&summaries[1]));
    let dropped_and_added = [dropped("value"), added(mapped_int("value", 3))];
    assert_eq!(summaries[1].schema_changes(), dropped_and_added);

    let renamed = SchemaChange::RenameColumn {
        column: ColumnName::new(["id"]),
        new_name: "key".to_string(),
    };
    assert_eq!(summaries[2].schema_changes(), [renamed]);
}

#[tokio::test]
async fn in_commit_timestamps_apply_once_the_table_enables_them() {
    let create = [VALID_PROTOCOL_LINE, VALID_METADATA_LINE].join("\n");
    let enable = [
        commit_info_with_ict(5000),
        ICT_PROTOCOL_LINE.to_string(),
        ICT_METADATA_ENABLED.to_string(),
    ]
    .join("\n");
    let commits = [
        (0, &*create),
        (1, &*enable),
        (2, &*commit_info_with_ict(6000)),
    ];
    let (engine, table_root) = engine_with_commits(&commits).await;
    let range = range_over(engine.as_ref(), table_root, 0, 2);

    let before_start = state_before(engine.as_ref(), table_root, 0);
    let summaries = summarize(&range, engine.as_ref(), before_start).unwrap();

    let declarative = Vec::from_iter(summaries.iter().map(|s| (s.version(), s.timestamp())));
    assert_eq!(declarative, imperative_commits(&range, &engine));
    let timestamps = Vec::from_iter(summaries.iter().map(CommitSummary::timestamp));
    assert_eq!(timestamps[1..], [5000, 6000]);
}

/// A table whose version 1 adds the column `value` and partitions the table by `id`, and whose
/// version 3 adds the column `more`, with the schemas after versions 1 and 3.
async fn table_with_two_added_columns() -> (Arc<dyn Engine>, &'static str, [StructType; 2]) {
    let created = schema! { nullable "id": LONG };
    let altered = schema! { nullable "id": LONG, nullable "value": STRING };
    let altered_again = schema! {
        nullable "id": LONG, nullable "value": STRING, nullable "more": STRING,
    };
    let create = [VALID_PROTOCOL_LINE, &metadata_line(&created, &[], &[])].join("\n");
    let commits = [
        (0, &*create),
        (1, &*metadata_line(&altered, &["id"], &[])),
        (2, &*add_line("a", true)),
        (3, &*metadata_line(&altered_again, &["id"], &[])),
    ];
    let (engine, table_root) = engine_with_commits(&commits).await;
    (engine, table_root, [altered, altered_again])
}

#[tokio::test]
async fn first_commit_of_a_range_reports_what_it_changed_in_the_state_before_it() {
    let (engine, table_root, [altered, _]) = table_with_two_added_columns().await;
    let range = range_over(engine.as_ref(), table_root, 1, 2);
    let before_start = state_at(engine.as_ref(), table_root, 0);

    let summaries = summarize(&range, engine.as_ref(), Some(before_start)).unwrap();

    assert_eq!(summaries[0].schema().as_ref(), &altered);
    let value = StructField::nullable("value", DataType::STRING);
    assert_eq!(summaries[0].schema_changes(), [added(value)]);
    assert!(summaries[0].partition_columns_changed());
    assert!(summaries[1].schema_changes().is_empty());
    assert!(!summaries[1].partition_columns_changed());
}

#[tokio::test]
async fn first_commit_of_a_table_reports_its_whole_schema_and_its_partition_columns() {
    let schema = schema! { nullable "id": LONG, not_null "part": STRING };
    let partitioned = [VALID_PROTOCOL_LINE, &metadata_line(&schema, &["part"], &[])].join("\n");
    let unpartitioned = [VALID_PROTOCOL_LINE, &metadata_line(&schema, &[], &[])].join("\n");
    let id = StructField::nullable("id", DataType::LONG);
    let part = StructField::not_null("part", DataType::STRING);

    // No table precedes version 0, so the commit adds every column of its schema.
    let summaries = summarize_commits(&[(0, &partitioned)], 0, 0).await.unwrap();
    assert_eq!(summaries[0].schema().as_ref(), &schema);
    assert_eq!(
        summaries[0].schema_changes(),
        [added(id.clone()), added(part.clone())]
    );
    assert_eq!(summaries[0].partition_columns(), ["part"]);
    assert!(summaries[0].partition_columns_changed());

    let summaries = summarize_commits(&[(0, &unpartitioned)], 0, 0)
        .await
        .unwrap();
    assert_eq!(summaries[0].schema_changes(), [added(id), added(part)]);
    assert!(!summaries[0].partition_columns_changed());
}

#[rstest]
#[case::no_protocol(SummaryRow { num_metadata_actions: 1, ..Default::default() })]
#[case::no_metadata(SummaryRow { num_protocol_actions: 1, ..Default::default() })]
#[case::neither(SummaryRow::default())]
fn validation_rejects_a_first_commit_that_does_not_create_the_table(#[case] mut row: SummaryRow) {
    let table_config = MockTableConfigurationBuilder::new().build();
    if row.num_metadata_actions == 1 {
        row.metadata = Some(table_config.metadata().clone());
    }
    if row.num_protocol_actions == 1 {
        row.protocol = Some(table_config.protocol().clone());
    }

    let result = summarize_commit(None, table_config.table_root(), 0, 0, row);

    assert_result_error_with_message(
        result,
        "the first commit of a table must hold a protocol and a metaData action",
    );
}

#[tokio::test]
async fn protocol_change_without_metadata_keeps_the_schema() {
    let schema = schema! { nullable "id": LONG };
    let create = [VALID_PROTOCOL_LINE, &metadata_line(&schema, &[], &[])].join("\n");
    let upgrade = r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#;
    let commits = [(0, &*create), (1, upgrade), (2, &*add_line("a", true))];

    let summaries = summarize_commits(&commits, 0, 2).await.unwrap();

    for summary in &summaries {
        assert_eq!(summary.schema().as_ref(), &schema);
    }
    assert!(summaries[1].schema_changes().is_empty());
}

#[tokio::test]
async fn turning_column_mapping_on_keeps_the_columns_and_turning_it_off_replaces_them() {
    let plain = schema! { nullable "id": INTEGER };
    // Turning column mapping on keeps the name of every column as its physical name.
    let mapped = StructType::try_new([stored_as("id", 1, "id")]).unwrap();
    // The table turns column mapping on in version 1 and off again in version 2. Its columns
    // keep their names and types throughout.
    let create = [
        COLUMN_MAPPING_PROTOCOL_LINE,
        &metadata_line(&plain, &[], &[]),
    ]
    .join("\n");
    let commits = [
        (0, &*create),
        (1, &*column_mapping_metadata_line(&mapped)),
        (2, &*metadata_line(&plain, &[], &[])),
    ];

    let summaries = summarize_commits(&commits, 0, 2).await.unwrap();

    assert!(summaries[1].schema_changes().is_empty());
    let id = StructField::nullable("id", DataType::INTEGER);
    assert_eq!(summaries[2].schema_changes(), [dropped("id"), added(id)]);
}

#[tokio::test]
async fn protocol_change_that_puts_column_mapping_into_effect_reports_the_remapped_columns() {
    let schema = StructType::try_new([mapped_int("id", 1)]).unwrap();
    // Reader version 1 does not support column mapping, so the property takes effect only once
    // version 1 raises the protocol, without setting the metadata again. From then on the
    // table's data files store the column `id` under its physical name instead of its name.
    let create = [VALID_PROTOCOL_LINE, &column_mapping_metadata_line(&schema)].join("\n");
    let commits = [(0, &*create), (1, COLUMN_MAPPING_PROTOCOL_LINE)];

    let summaries = summarize_commits(&commits, 0, 1).await.unwrap();

    assert_eq!(
        summaries[1].schema_changes(),
        [dropped("id"), added(mapped_int("id", 1))]
    );
}

#[rstest]
#[case::unsupported_protocol(
    &[UNSUPPORTED_PROTOCOL_LINE],
    "commit v=1: Feature 'futureFeature' is not supported",
)]
#[case::missing_in_commit_timestamp(
    &[ICT_PROTOCOL_LINE, ICT_METADATA_ENABLED, COMMIT_INFO_NO_ICT],
    "in-commit timestamp is enabled but missing ICT timestamp field in commit",
)]
#[case::two_metadata_actions(
    &[VALID_METADATA_LINE, VALID_METADATA_LINE],
    "commit v=1: found 2 metaData actions, but a commit may hold at most one",
)]
#[case::two_commit_info_actions(
    &[COMMIT_INFO_NO_ICT, COMMIT_INFO_NO_ICT],
    "commit v=1: found 2 commitInfo actions, but a commit may hold at most one",
)]
#[case::two_protocol_actions(
    &[VALID_PROTOCOL_LINE, VALID_PROTOCOL_LINE],
    "commit v=1: found 2 protocol actions, but a commit may hold at most one",
)]
#[case::malformed_protocol(
    &[r#"{"protocol":{"minReaderVersion":3,"minWriterVersion":7}}"#],
    "commit v=1: Reader features must be present when minimum reader version = 3",
)]
#[case::add_without_path(
    &[r#"{"add":{"partitionValues":{},"size":1,"modificationTime":1,"dataChange":true}}"#],
    "commit v=1: found an add or remove action without a path",
)]
#[case::remove_without_path(
    &[r#"{"remove":{"dataChange":true}}"#],
    "commit v=1: found an add or remove action without a path",
)]
#[case::add_without_data_change(
    &[r#"{"add":{"path":"a","partitionValues":{},"size":1,"modificationTime":1}}"#],
    "commit v=1: found an add or remove action without dataChange",
)]
#[case::remove_without_data_change(
    &[r#"{"remove":{"path":"a"}}"#],
    "commit v=1: found an add or remove action without dataChange",
)]
#[tokio::test]
async fn validation_rejects_commits_that_kernel_cannot_read(
    #[case] second_commit: &[&str],
    #[case] expected_error: &str,
) {
    let create = [VALID_PROTOCOL_LINE, VALID_METADATA_LINE].join("\n");
    let commits = [(0, &*create), (1, &*second_commit.join("\n"))];

    let result = summarize_commits(&commits, 0, 1).await;

    assert_result_error_with_message(result, expected_error);
}

#[tokio::test]
async fn validation_rejects_rows_that_do_not_match_the_range() {
    let create = [VALID_PROTOCOL_LINE, VALID_METADATA_LINE].join("\n");
    let commits = [(0, &*create), (1, &*add_line("a", true))];
    let (engine, table_root) = engine_with_commits(&commits).await;
    let summary_plan_of = |start_version, end_version| {
        range_over(engine.as_ref(), table_root, start_version, end_version)
            .get_commit_summary_plan(state_before(engine.as_ref(), table_root, start_version))
            .unwrap()
    };
    let both = summary_plan_of(0, 1);
    let rows = || execute_summary_plan(&both, engine.as_ref());
    let validate = |summary_plan: CommitSummaryPlan, rows| {
        summary_plan.validate_and_get_commit_summaries(rows)
    };

    assert_result_error_with_message(
        validate(summary_plan_of(0, 0), rows()),
        "row for version 1, which is not a commit of the range",
    );
    let twice = Vec::from_iter(rows().into_iter().chain(rows()));
    assert_result_error_with_message(
        validate(both.clone(), twice),
        "more than one row for version",
    );
    assert_result_error_with_message(validate(both.clone(), vec![]), "no row for version 0");
}

#[tokio::test]
async fn validation_rejects_a_commit_file_without_actions() {
    let create = [VALID_PROTOCOL_LINE, VALID_METADATA_LINE].join("\n");
    let commits = [(0, &*create), (1, "")];

    let result = summarize_commits(&commits, 0, 1).await;

    assert_result_error_with_message(result, "no row for version 1");
}

/// The row of a commit that sets neither the protocol nor the metadata, adds
/// `num_data_change_files` files that change data, and records `data_change` in its commit info.
fn file_row(data_change: Option<bool>, num_data_change_files: i64) -> SummaryRow {
    SummaryRow {
        data_change,
        num_commit_info_actions: 1,
        num_add_actions: num_data_change_files,
        num_add_paths: num_data_change_files,
        num_data_change_flags: num_data_change_files,
        num_data_change_files,
        ..Default::default()
    }
}

/// The summary of the commit of `row` at version 1 of a table with `table_config`.
fn summary_of(table_config: &TableConfiguration, row: SummaryRow) -> CommitSummary {
    let before = Arc::new(table_config.clone());
    summarize_commit(Some(&before), before.table_root(), 1, 0, row).unwrap()
}

#[rstest]
#[case::protocol(
    SummaryRow { num_protocol_actions: 1, ..Default::default() },
    "found a protocol action without a field that the Delta protocol requires",
)]
#[case::metadata(
    SummaryRow { num_metadata_actions: 1, ..Default::default() },
    "found a metaData action without a field that the Delta protocol requires",
)]
fn validation_rejects_an_action_that_was_read_without_the_field_that_identifies_it(
    #[case] row: SummaryRow,
    #[case] expected_error: &str,
) {
    // Kernel's own JSON reader fails on such an action. An engine whose reader does not enforce
    // that a field is required returns the action without the field, and Kernel would then
    // take the commit for one that does not set the protocol or the metadata.
    let before = Arc::new(MockTableConfigurationBuilder::new().build());

    let result = summarize_commit(Some(&before), before.table_root(), 1, 0, row);

    assert_result_error_with_message(result, expected_error);
}

#[cfg(feature = "adaptive-metadata-in-dev")]
fn adaptive_metadata_protocol() -> Protocol {
    crate::unit_test_utils::MockProtocolBuilder::new()
        .with_features([TableFeature::AdaptiveMetadataPreview])
        .build()
}

#[cfg(feature = "adaptive-metadata-in-dev")]
#[test]
fn adaptive_metadata_commit_records_whether_it_changes_data() {
    let adaptive = MockTableConfigurationBuilder::new()
        .with_protocol(adaptive_metadata_protocol())
        .build();
    assert!(adaptive.is_feature_enabled(&TableFeature::AdaptiveMetadataPreview));
    let has_data_change = |row| summary_of(&adaptive, row).has_data_change();

    // What the commit records wins over its files. If it records nothing, the answer is unknown.
    assert_eq!(has_data_change(file_row(Some(false), 2)), Some(false));
    assert_eq!(has_data_change(file_row(Some(true), 0)), Some(true));
    assert_eq!(has_data_change(file_row(None, 2)), None);

    // A manifest commit whose content root is at its own version, which is 1 here, records its
    // file changes only in the metadata tree.
    let in_tree = SummaryRow {
        content_root_version: Some(1),
        ..file_row(Some(true), 0)
    };
    assert_eq!(
        facts(&summary_of(&adaptive, in_tree)),
        (Some(true), [None, None])
    );
}

#[test]
fn commit_without_adaptive_metadata_changes_data_if_its_files_do() {
    let plain = MockTableConfigurationBuilder::new().build();
    let has_data_change = |row| summary_of(&plain, row).has_data_change();

    assert_eq!(has_data_change(file_row(Some(false), 2)), Some(true));
    assert_eq!(has_data_change(file_row(Some(true), 0)), Some(false));
    assert_eq!(has_data_change(file_row(None, 2)), Some(true));
}

#[tokio::test]
async fn file_counts_are_unknown_for_a_commit_that_records_its_files_in_the_metadata_tree() {
    // Versions 1 and 3 are manifest commits whose content root is at their own version, so
    // their file changes are in the metadata tree. Version 2 carries the pointer to version 1
    // forward, and its commit file holds its file changes.
    let create = [VALID_PROTOCOL_LINE, VALID_METADATA_LINE].join("\n");
    let in_tree = r#"{"commitInfo":{"timestamp":0,"dataChange":true,"lastManifestCommit":{"version":1,"contentRootVersion":1}}}"#;
    let in_commit_file = [
        r#"{"commitInfo":{"timestamp":0,"lastManifestCommit":{"version":1,"contentRootVersion":1}}}"#,
        &add_line("a", true),
    ]
    .join("\n");
    let in_tree_without_data_change = r#"{"commitInfo":{"timestamp":0,"lastManifestCommit":{"version":3,"contentRootVersion":3}}}"#;
    let commits = [
        (0, &*create),
        (1, in_tree),
        (2, &*in_commit_file),
        (3, in_tree_without_data_change),
    ];

    let summaries = summarize_commits(&commits, 0, 3).await.unwrap();

    // The protocol of this table does not list adaptive metadata, so whether a commit changes
    // data follows from its files, which are unknown where the counts are.
    assert_eq!(facts(&summaries[1]), (None, [None, None]));
    assert_eq!(facts(&summaries[2]), (Some(true), [Some(1), Some(0)]));
    assert_eq!(facts(&summaries[3]), (None, [None, None]));
}
