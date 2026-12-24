use rstest::rstest;
use test_utils::assert_result_error_with_message;

use super::*;
use crate::arrow::array::RecordBatch;
use crate::commit_range::tests::{
    COMMIT_INFO_NO_ICT, ICT_METADATA_ENABLED, ICT_PROTOCOL_LINE, UNSUPPORTED_PROTOCOL_LINE,
    VALID_METADATA_LINE, VALID_PROTOCOL_LINE, commit_info_with_ict, engine_with_commits,
    mapped_int, range_over, stored_as,
};
use crate::commit_range::{CommitOrdering, DeltaAction, SchemaChange};
use crate::engine::arrow_data::ArrowEngineData;
use crate::engine::sync::SyncEngine;
use crate::expressions::{ColumnName, TryFromStructRows as _};
use crate::object_store::memory::InMemory;
use crate::schema::{StructType, schema};
use crate::snapshot::SnapshotRef;
use crate::unit_test_utils::MockTableConfigurationBuilder;
use crate::unit_test_utils::plans::execute_plan;
use crate::{EngineData, Error, Snapshot};

/// The batches that the summary plan of `range` produces on `engine`.
fn summary_plan_batches(range: &CommitRange, engine: &dyn Engine) -> Vec<RecordBatch> {
    execute_plan(engine, range.summary_plan().unwrap()).unwrap()
}

/// Summarizes `range`, which starts at version 0, from `batches` as the result of its summary
/// plan.
fn summarize_batches(range: &CommitRange, batches: Vec<RecordBatch>) -> Result<Vec<CommitSummary>> {
    let batches = batches.into_iter().map(|batch| {
        let batch: Box<dyn EngineData> = Box::new(ArrowEngineData::new(batch));
        Ok(batch)
    });
    range.summarize_rows(Vec::<SummaryPlanRow>::collect_batches(batches)?, None)
}

/// Summarizes the commits of `range`, which apply to `state_before_start`.
fn summarize(
    range: &CommitRange,
    engine: &dyn Engine,
    state_before_start: Option<TableState>,
) -> Result<Vec<CommitSummary>> {
    range.commit_summaries(engine, state_before_start.as_ref())
}

fn snapshot_at(engine: &dyn Engine, table_root: &str, version: Version) -> SnapshotRef {
    Snapshot::builder_for(table_root)
        .at_version(version)
        .build(engine)
        .unwrap()
}

fn state_at(engine: &dyn Engine, table_root: &str, version: Version) -> TableState {
    snapshot_at(engine, table_root, version).table_state()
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
    let state_before_start = state_before(engine.as_ref(), table_root, start_version);
    summarize(&range, engine.as_ref(), state_before_start)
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
    // GIVEN: a table that is created with two files, then has a delete, a compaction, and an
    // append without commitInfo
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

    // WHEN: the range over all four commits is summarized
    let state_before_start = state_before(engine.as_ref(), table_root, 0);
    let summaries = summarize(&range, engine.as_ref(), state_before_start).unwrap();

    // THEN: every commit reports its file counts and whether its files change data
    let expected: [Facts; 4] = [
        (Some(true), [Some(2), Some(0)]),
        (Some(true), [Some(1), Some(1)]),
        (Some(false), [Some(1), Some(2)]),
        (Some(true), [Some(1), Some(0)]),
    ];
    assert_eq!(Vec::from_iter(summaries.iter().map(facts)), expected);

    // THEN: the operation and its metrics are reported as the writer recorded them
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

    // THEN: versions and timestamps match the imperative iterator
    let declarative = Vec::from_iter(summaries.iter().map(|s| (s.version(), s.timestamp())));
    assert_eq!(declarative, imperative_commits(&range, &engine));

    // THEN: the first commit creates the table, and later commits leave its schema unchanged
    for summary in &summaries {
        assert_eq!(summary.table_state().schema().as_ref(), &schema);
        assert!(summary.table_state().partition_columns().is_empty());
    }
    let id = StructField::nullable("id", DataType::LONG);
    assert_eq!(summaries[0].schema_changes(), [added(id)]);
    for summary in &summaries[1..] {
        assert!(summary.schema_changes().is_empty());
    }
}

#[rstest]
#[tokio::test]
async fn summaries_do_not_depend_on_row_order_or_batching(
    #[values(CommitOrdering::AscendingOrder, CommitOrdering::DescendingOrder)]
    ordering: CommitOrdering,
) {
    // GIVEN: a range over three commits, and its plan result as one single-row batch per commit
    // in reverse version order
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
    let batches = summary_plan_batches(&range, engine.as_ref());
    let rows = batches
        .iter()
        .flat_map(|batch| (0..batch.num_rows()).map(|row| batch.slice(row, 1)));
    let rows = Vec::from_iter(rows).into_iter().rev().collect();

    // WHEN: the range is summarized from those batches
    let summaries = summarize_batches(&range, rows).unwrap();

    // THEN: every commit gets the summary of its own row, in the range's ordering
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
    let commits: &[(Version, &str)] = &[(0, &create.join("\n"))];

    let summaries = summarize_commits(commits, 0, 0).await.unwrap();

    assert_eq!(operation(&summaries[0]), (Some("CREATE TABLE"), None));
    assert_eq!(facts(&summaries[0]), (Some(false), [Some(0), Some(0)]));
}

#[tokio::test]
async fn metrics_recorded_as_numbers_or_booleans_are_reported_as_their_json_text() {
    let write = r#"{"commitInfo":{"timestamp":0,"operation":"WRITE","operationMetrics":{"numFiles":1,"overwrite":true,"note":"x"}}}"#;
    let create = [VALID_PROTOCOL_LINE, VALID_METADATA_LINE, write];
    let commits: &[(Version, &str)] = &[(0, &create.join("\n"))];

    let summaries = summarize_commits(commits, 0, 0).await.unwrap();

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
    let commits: &[(Version, &str)] = &[(0, &create), (1, &commit_info(serde_json::json!({})))];

    let summaries = summarize_commits(commits, 0, 1).await.unwrap();

    let metrics = vec![("numFiles", "1")];
    assert_eq!(operation(&summaries[0]), (Some("WRITE"), Some(metrics)));
    assert_eq!(operation(&summaries[1]), (Some("WRITE"), Some(vec![])));
}

#[tokio::test]
async fn range_without_commit_range_validation_cannot_be_summarized() {
    let create = [VALID_PROTOCOL_LINE, VALID_METADATA_LINE].join("\n");
    let (engine, table_root) = engine_with_commits(&[(0, &create)]).await;
    let range = CommitRange::builder_for(table_root, 0)
        .with_commit_range_validation(false)
        .build(engine.as_ref())
        .unwrap();

    let state_before_start = state_before(engine.as_ref(), table_root, 0);
    assert_result_error_with_message(
        summarize(&range, engine.as_ref(), state_before_start),
        "Summarizing commits is not supported for this range",
    );
}

#[tokio::test]
async fn every_commit_reports_the_schema_and_partition_columns_as_of_it() {
    // GIVEN: a table whose version 1 adds a file and whose version 2 adds a partition column
    let before = schema! { nullable "id": LONG };
    let after = schema! { nullable "id": LONG, nullable "part": STRING };
    let create = [VALID_PROTOCOL_LINE, &metadata_line(&before, &[], &[])].join("\n");
    let changes_metadata = metadata_line(&after, &["part"], &[]);
    let commits: &[(Version, &str)] = &[
        (0, &create),
        (1, &add_line("a", true)),
        (2, &changes_metadata),
    ];

    // WHEN: the range over versions 1 and 2 is summarized
    let summaries = summarize_commits(commits, 1, 2).await.unwrap();

    // THEN: version 1 does not set the metadata, so its schema comes from the state before the
    // range, and version 2 reports the new schema and partition columns as changes
    assert_eq!(summaries[0].table_state().schema().as_ref(), &before);
    assert!(summaries[0].table_state().partition_columns().is_empty());
    assert!(!summaries[0].partition_columns_changed());
    assert!(summaries[0].schema_changes().is_empty());

    assert_eq!(summaries[1].table_state().schema().as_ref(), &after);
    assert_eq!(summaries[1].table_state().partition_columns(), ["part"]);
    assert!(summaries[1].partition_columns_changed());
    let part = StructField::nullable("part", DataType::STRING);
    assert_eq!(summaries[1].schema_changes(), [added(part)]);
}

#[tokio::test]
async fn every_commit_reports_whether_row_tracking_is_enabled_as_of_it() {
    // GIVEN: a table that is created with row tracking enabled, and whose later commits add a
    // file, drop the property, and set it again
    let schema = schema! { nullable "id": LONG };
    let row_tracking_protocol = r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":7,"writerFeatures":["rowTracking","domainMetadata"]}}"#;
    let enabled = metadata_line(&schema, &[], &[("delta.enableRowTracking", "true")]);
    let create = [row_tracking_protocol, &enabled].join("\n");
    let commits: &[(Version, &str)] = &[
        (0, &create),
        (1, &add_line("a", true)),
        // The table still supports row tracking, but the property is gone.
        (2, &metadata_line(&schema, &[], &[])),
        (3, &enabled),
    ];

    // WHEN: the range over all commits is summarized
    let summaries = summarize_commits(commits, 0, 3).await.unwrap();

    // THEN: each commit reports whether row tracking is enabled as of it
    let row_tracking = Vec::from_iter(
        summaries
            .iter()
            .map(|summary| summary.table_state().is_row_tracking_enabled()),
    );
    assert_eq!(row_tracking, [true, true, false, true]);
}

#[rstest]
#[case::without_format_options(
    r#"{"metaData":{"id":"id","format":{"provider":"parquet"},"schemaString":"{\"type\":\"struct\",\"fields\":[]}","partitionColumns":[],"configuration":{}}}"#,
    "\"options\""
)]
#[case::without_configuration(
    r#"{"metaData":{"id":"id","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[]}","partitionColumns":[]}}"#,
    "\"configuration\""
)]
#[tokio::test]
async fn metadata_without_format_options_or_configuration_is_rejected(
    #[case] metadata: &str,
    #[case] missing_field: &str,
) {
    // GIVEN: a table whose version 1 sets a metaData action without one of the maps that the
    // Delta protocol requires
    let create = [VALID_PROTOCOL_LINE, VALID_METADATA_LINE].join("\n");
    let (engine, table_root) = engine_with_commits(&[(0, &create), (1, metadata)]).await;
    let range = range_over(engine.as_ref(), table_root, 0, 1);

    // WHEN: the range is summarized, and its commits are read through `CommitRange::commits`
    let summary_error = summarize(&range, engine.as_ref(), None)
        .unwrap_err()
        .to_string();
    let commits: Result<Vec<_>> = range
        .commits(engine.clone(), None, &[DeltaAction::Add])
        .unwrap()
        .collect();

    // THEN: the default engine's JSON reader rejects the action on both paths, because the
    // schema of `Metadata` requires both maps. Only the error of `commits` names the commit.
    assert!(summary_error.contains("whilst decoding field 'metaData'"));
    assert!(summary_error.contains(missing_field));
    assert!(!summary_error.contains("commit v=1"));
    assert_result_error_with_message(commits, "commit v=1: Json error");
}

#[tokio::test]
async fn range_applies_to_the_state_of_its_table_at_the_version_before_it() {
    // GIVEN: a table with versions 0 to 2 and the range over versions 1 and 2
    let create = [VALID_PROTOCOL_LINE, VALID_METADATA_LINE].join("\n");
    let commits: &[(Version, &str)] = &[
        (0, &create),
        (1, &add_line("a", true)),
        (2, &add_line("b", true)),
    ];
    let (engine, table_root) = engine_with_commits(commits).await;
    let state = |version| state_at(engine.as_ref(), table_root, version);
    let range = range_over(engine.as_ref(), table_root, 1, 2);
    let summarize =
        |range, state_before_start| summarize(range, engine.as_ref(), state_before_start);

    // WHEN: the range is summarized with the state at version 0, at version 1, or without one
    // THEN: only the state at version 0, the version before the range, is accepted
    assert!(summarize(&range, Some(state(0))).is_ok());
    assert_result_error_with_message(
        summarize(&range, Some(state(1))),
        "table state version 1 does not match the version before start_version (0)",
    );
    assert_result_error_with_message(
        summarize(&range, None),
        "a commit range that starts at version 1 needs the table state at version 0",
    );

    // WHEN: a range that starts at version 0 is summarized with or without a state
    // THEN: it is accepted only without one, because no version precedes version 0
    let from_creation = range_over(engine.as_ref(), table_root, 0, 2);
    assert!(summarize(&from_creation, None).is_ok());
    assert_result_error_with_message(
        summarize(&from_creation, Some(state(0))),
        "a commit range that starts at version 0 has no version before it",
    );

    // WHEN: the range is summarized with the state of another table at version 0
    // THEN: the state is rejected
    let other_root = "memory:///other/";
    let other_store = Arc::new(InMemory::new());
    test_utils::add_commit(other_root, other_store.as_ref(), 0, create.clone())
        .await
        .unwrap();
    let other_engine = SyncEngine::new_with_store(other_store);
    let other_state = state_at(&other_engine, other_root, 0);
    assert_result_error_with_message(
        summarize(&range, Some(other_state)),
        "does not match commit range table root",
    );
}

#[tokio::test]
async fn state_after_a_commit_is_the_state_before_the_next_range() {
    // GIVEN: a table whose version 1 leaves the protocol and the metadata of version 0 as they
    // are, and whose version 2 adds a partition column
    let before = schema! { nullable "id": LONG };
    let after = schema! { nullable "id": LONG, nullable "part": STRING };
    let create = [VALID_PROTOCOL_LINE, &metadata_line(&before, &[], &[])].join("\n");
    let changes_metadata = metadata_line(&after, &["part"], &[]);
    let commits: &[(Version, &str)] = &[
        (0, &create),
        (1, &add_line("a", true)),
        (2, &changes_metadata),
        (3, &add_line("b", true)),
    ];
    let (engine, table_root) = engine_with_commits(commits).await;
    let summaries_of = |start_version, end_version, state_before_start: Option<&TableState>| {
        range_over(engine.as_ref(), table_root, start_version, end_version)
            .commit_summaries(engine.as_ref(), state_before_start)
            .unwrap()
    };

    // WHEN: the range over versions 0 and 1 is summarized, and the state after its last commit
    // is passed to the range over versions 2 and 3
    let first = summaries_of(0, 1, None);
    let state = first[1].table_state();
    let second = summaries_of(2, 3, Some(state));

    // THEN: the state after version 1 is that of version 1, although the configuration is that
    // of version 0, and the second range reports what it reports for the state of the snapshot
    // before it
    assert_eq!(state.version(), 1);
    let from_snapshot = state_at(engine.as_ref(), table_root, 1);
    let expected = summaries_of(2, 3, Some(&from_snapshot));
    let reported = |summaries: &[CommitSummary]| {
        Vec::from_iter(summaries.iter().map(|summary| {
            let state = summary.table_state();
            (
                state.version(),
                state.schema().clone(),
                state.partition_columns().to_vec(),
                summary.schema_changes().to_vec(),
                summary.partition_columns_changed(),
            )
        }))
    };
    assert_eq!(reported(&second), reported(&expected));
    let part = StructField::nullable("part", DataType::STRING);
    assert_eq!(second[0].schema_changes(), [added(part)]);
    assert_eq!(second[1].table_state().version(), 3);
    assert_eq!(second[1].table_state().schema().as_ref(), &after);
}

#[tokio::test]
async fn column_mapping_reports_a_column_dropped_and_added_back_under_the_same_name() {
    // GIVEN: a column-mapped table whose version 1 replaces the column `value` by one with a new
    // column mapping ID, and whose version 2 renames the column `id` to `key`
    let before = StructType::try_new([mapped_int("id", 1), mapped_int("value", 2)]).unwrap();
    let after = StructType::try_new([mapped_int("id", 1), mapped_int("value", 3)]).unwrap();
    let renamed = StructType::try_new([mapped_int("key", 1), mapped_int("value", 3)]).unwrap();
    let create = [
        COLUMN_MAPPING_PROTOCOL_LINE,
        &column_mapping_metadata_line(&before),
    ]
    .join("\n");
    let commits: &[(Version, &str)] = &[
        (0, &create),
        (1, &column_mapping_metadata_line(&after)),
        (2, &column_mapping_metadata_line(&renamed)),
    ];

    // WHEN: the range over all commits is summarized
    let summaries = summarize_commits(commits, 0, 2).await.unwrap();

    // THEN: version 1 keeps the column names but reports `value` as dropped and added, and
    // version 2 reports the rename
    let names = |summary: &CommitSummary| {
        Vec::from_iter(
            summary
                .table_state()
                .schema()
                .fields()
                .map(|f| f.name().clone()),
        )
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
    // GIVEN: a table that enables in-commit timestamps in version 1
    let create = [VALID_PROTOCOL_LINE, VALID_METADATA_LINE].join("\n");
    let enable = [
        commit_info_with_ict(5000),
        ICT_PROTOCOL_LINE.to_string(),
        ICT_METADATA_ENABLED.to_string(),
    ]
    .join("\n");
    let commits: &[(Version, &str)] =
        &[(0, &create), (1, &enable), (2, &commit_info_with_ict(6000))];
    let (engine, table_root) = engine_with_commits(commits).await;
    let range = range_over(engine.as_ref(), table_root, 0, 2);

    // WHEN: the range over all commits is summarized
    let state_before_start = state_before(engine.as_ref(), table_root, 0);
    let summaries = summarize(&range, engine.as_ref(), state_before_start).unwrap();

    // THEN: the timestamps match the imperative iterator, and versions 1 and 2 report their
    // in-commit timestamps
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
    let commits: &[(Version, &str)] = &[
        (0, &create),
        (1, &metadata_line(&altered, &["id"], &[])),
        (2, &add_line("a", true)),
        (3, &metadata_line(&altered_again, &["id"], &[])),
    ];
    let (engine, table_root) = engine_with_commits(commits).await;
    (engine, table_root, [altered, altered_again])
}

#[tokio::test]
async fn first_commit_of_a_range_reports_what_it_changed_in_the_state_before_it() {
    // GIVEN: a table whose version 1 adds a column and partitions the table
    let (engine, table_root, [altered, _]) = table_with_two_added_columns().await;
    let range = range_over(engine.as_ref(), table_root, 1, 2);
    let state_before_start = state_at(engine.as_ref(), table_root, 0);

    // WHEN: the range that starts at version 1 is summarized with the state at version 0
    let summaries = summarize(&range, engine.as_ref(), Some(state_before_start)).unwrap();

    // THEN: version 1 reports its changes relative to version 0, and version 2 reports none
    assert_eq!(summaries[0].table_state().schema().as_ref(), &altered);
    let value = StructField::nullable("value", DataType::STRING);
    assert_eq!(summaries[0].schema_changes(), [added(value)]);
    assert!(summaries[0].partition_columns_changed());
    assert!(summaries[1].schema_changes().is_empty());
    assert!(!summaries[1].partition_columns_changed());
}

#[tokio::test]
async fn first_commit_of_a_table_reports_its_whole_schema_and_its_partition_columns() {
    // GIVEN: the first commit of a partitioned and of an unpartitioned table with the same schema
    let schema = schema! { nullable "id": LONG, not_null "part": STRING };
    let partitioned = [VALID_PROTOCOL_LINE, &metadata_line(&schema, &["part"], &[])].join("\n");
    let unpartitioned = [VALID_PROTOCOL_LINE, &metadata_line(&schema, &[], &[])].join("\n");
    let id = StructField::nullable("id", DataType::LONG);
    let part = StructField::not_null("part", DataType::STRING);

    // WHEN: a table created partitioned is summarized
    let summaries = summarize_commits(&[(0, &partitioned)], 0, 0).await.unwrap();

    // THEN: no table precedes version 0, so the commit adds every column of its schema and
    // changes the partition columns
    assert_eq!(summaries[0].table_state().schema().as_ref(), &schema);
    assert_eq!(
        summaries[0].schema_changes(),
        [added(id.clone()), added(part.clone())]
    );
    assert_eq!(summaries[0].table_state().partition_columns(), ["part"]);
    assert!(summaries[0].partition_columns_changed());

    // WHEN: a table created unpartitioned is summarized
    let summaries = summarize_commits(&[(0, &unpartitioned)], 0, 0)
        .await
        .unwrap();

    // THEN: the commit adds every column, but leaves the partition columns as they were
    assert_eq!(summaries[0].schema_changes(), [added(id), added(part)]);
    assert!(!summaries[0].partition_columns_changed());
}

#[rstest]
#[case::no_protocol(SummaryPlanRow { num_metadata_actions: 1, ..Default::default() })]
#[case::no_metadata(SummaryPlanRow { num_protocol_actions: 1, ..Default::default() })]
#[case::neither(SummaryPlanRow::default())]
fn first_commit_that_does_not_create_the_table_is_rejected(#[case] mut row: SummaryPlanRow) {
    // GIVEN: the row of a first commit that lacks a protocol, a metaData action, or both
    let table_config = MockTableConfigurationBuilder::new().build();
    if row.num_metadata_actions == 1 {
        row.meta_data = Some(Metadata::default());
    }
    if row.num_protocol_actions == 1 {
        row.protocol = Some(table_config.protocol().clone());
    }

    // WHEN: the commit is summarized as the first of its table
    let result = CommitRange::summarize_commit(None, table_config.table_root(), 0, 0, row);

    // THEN: it is rejected
    assert_result_error_with_message(
        result,
        "the first commit of a table must hold a protocol and a metaData action",
    );
}

#[tokio::test]
async fn protocol_change_without_metadata_keeps_the_schema() {
    // GIVEN: a table whose version 1 raises the protocol without setting the metadata
    let schema = schema! { nullable "id": LONG };
    let create = [VALID_PROTOCOL_LINE, &metadata_line(&schema, &[], &[])].join("\n");
    let upgrade = r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#;
    let commits: &[(Version, &str)] = &[(0, &create), (1, upgrade), (2, &add_line("a", true))];

    // WHEN: the range over all commits is summarized
    let summaries = summarize_commits(commits, 0, 2).await.unwrap();

    // THEN: every commit reports the schema of version 0, and version 1 reports no change
    for summary in &summaries {
        assert_eq!(summary.table_state().schema().as_ref(), &schema);
    }
    assert!(summaries[1].schema_changes().is_empty());
}

#[tokio::test]
async fn turning_column_mapping_on_keeps_the_columns_and_turning_it_off_replaces_them() {
    // GIVEN: a table that turns column mapping on in version 1 and off again in version 2,
    // whose columns keep their names and types throughout. Turning column mapping on keeps the
    // name of every column as its physical name.
    let plain = schema! { nullable "id": INTEGER };
    let mapped = StructType::try_new([stored_as("id", 1, "id")]).unwrap();
    let create = [
        COLUMN_MAPPING_PROTOCOL_LINE,
        &metadata_line(&plain, &[], &[]),
    ]
    .join("\n");
    let commits: &[(Version, &str)] = &[
        (0, &create),
        (1, &column_mapping_metadata_line(&mapped)),
        (2, &metadata_line(&plain, &[], &[])),
    ];

    // WHEN: the range over all commits is summarized
    let summaries = summarize_commits(commits, 0, 2).await.unwrap();

    // THEN: turning column mapping on changes no column, and turning it off replaces them
    assert!(summaries[1].schema_changes().is_empty());
    let id = StructField::nullable("id", DataType::INTEGER);
    assert_eq!(summaries[2].schema_changes(), [dropped("id"), added(id)]);
}

#[tokio::test]
async fn protocol_change_that_puts_column_mapping_into_effect_reports_the_remapped_columns() {
    // GIVEN: a table with the column mapping property under reader version 1, which does not
    // support column mapping, so the property takes effect only once version 1 raises the
    // protocol, without setting the metadata again. From then on the table's data files store
    // the column `id` under its physical name instead of its name.
    let schema = StructType::try_new([mapped_int("id", 1)]).unwrap();
    let create = [VALID_PROTOCOL_LINE, &column_mapping_metadata_line(&schema)].join("\n");
    let commits: &[(Version, &str)] = &[(0, &create), (1, COLUMN_MAPPING_PROTOCOL_LINE)];

    // WHEN: the range over both commits is summarized
    let summaries = summarize_commits(commits, 0, 1).await.unwrap();

    // THEN: version 1 reports the column as dropped and added under its physical name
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
    "Reader features must be present when minimum reader version = 3",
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
async fn commits_that_kernel_cannot_read_are_rejected(
    #[case] second_commit: &[&str],
    #[case] expected_error: &str,
) {
    let create = [VALID_PROTOCOL_LINE, VALID_METADATA_LINE].join("\n");
    let commits: &[(Version, &str)] = &[(0, &create), (1, &second_commit.join("\n"))];

    let result = summarize_commits(commits, 0, 1).await;

    assert_result_error_with_message(result, expected_error);
}

#[rstest]
#[case::adds(
    &[
        ADD_A_WITH_DATA_CHANGE,
        r#"{"add":{"path":"a","partitionValues":{},"size":1,"modificationTime":1,"dataChange":false}}"#,
    ],
    "1 of 2",
)]
#[case::removes(
    &[
        r#"{"remove":{"path":"a","dataChange":true}}"#,
        r#"{"remove":{"path":"b","dataChange":true}}"#,
        r#"{"remove":{"path":"c","dataChange":false}}"#,
    ],
    "2 of 3",
)]
#[case::deletion_vector_update(
    &[r#"{"remove":{"path":"a","dataChange":false}}"#, ADD_A_WITH_DATA_CHANGE],
    "1 of 2",
)]
#[case::changing_remove_and_unchanging_add(
    &[
        r#"{"remove":{"path":"a","dataChange":true}}"#,
        r#"{"add":{"path":"b","partitionValues":{},"size":1,"modificationTime":1,"dataChange":false}}"#,
    ],
    "1 of 2",
)]
#[case::across_paths(
    &[
        r#"{"remove":{"path":"b","dataChange":false}}"#,
        ADD_A_WITH_DATA_CHANGE,
    ],
    "1 of 2",
)]
#[tokio::test]
async fn commits_that_mix_data_change_values_are_rejected(
    #[case] second_commit: &[&str],
    #[case] counts: &str,
) {
    let create = [VALID_PROTOCOL_LINE, VALID_METADATA_LINE].join("\n");
    let commits: &[(Version, &str)] = &[(0, &create), (1, &second_commit.join("\n"))];

    let result = summarize_commits(commits, 0, 1).await;

    let Err(Error::Kernel(error)) = &result else {
        panic!("expected a Kernel error, got {result:?}");
    };
    assert!(
        matches!(error.without_backtrace(), KernelError::InvalidProtocol(_)),
        "{error:?}"
    );
    assert_result_error_with_message(result, &format!("commit v=1: found {counts} "));
}

/// An `add` of path `a` that changes data.
const ADD_A_WITH_DATA_CHANGE: &str =
    r#"{"add":{"path":"a","partitionValues":{},"size":1,"modificationTime":1,"dataChange":true}}"#;

#[rstest]
#[tokio::test]
async fn commits_whose_file_actions_agree_on_data_change_are_accepted(
    #[values(false, true)] data_change: bool,
) {
    let create = [VALID_PROTOCOL_LINE, VALID_METADATA_LINE].join("\n");
    let second = [remove_line("a", data_change), add_line("b", data_change)].join("\n");
    let commits: &[(Version, &str)] = &[(0, &create), (1, &second)];

    let summaries = summarize_commits(commits, 0, 1).await.unwrap();

    let expected: Facts = (Some(data_change), [Some(1), Some(1)]);
    assert_eq!(facts(&summaries[1]), expected);
}

#[tokio::test]
async fn plan_result_that_does_not_match_the_range_is_rejected() {
    // GIVEN: a table with two commits and the plan result of the range over both
    let create = [VALID_PROTOCOL_LINE, VALID_METADATA_LINE].join("\n");
    let commits: &[(Version, &str)] = &[(0, &create), (1, &add_line("a", true))];
    let (engine, table_root) = engine_with_commits(commits).await;
    let both = range_over(engine.as_ref(), table_root, 0, 1);
    let rows_of_both = summary_plan_batches(&both, engine.as_ref());

    // WHEN: a range is summarized from rows that repeat a commit, miss one, hold one outside the
    // range, or hold an invalid version
    // THEN: the rows are rejected
    let twice = [rows_of_both.clone(), rows_of_both.clone()].concat();
    assert_result_error_with_message(
        summarize_batches(&both, twice),
        "more than one row for version",
    );
    assert_result_error_with_message(summarize_batches(&both, Vec::new()), "no row for version 0");
    // The rows of both commits for a range that holds only the first one.
    let first = range_over(engine.as_ref(), table_root, 0, 0);
    assert_result_error_with_message(
        summarize_batches(&first, rows_of_both),
        "row for version 1, which is not a commit of the range",
    );
    let negative = SummaryPlanRow {
        version: -1,
        ..Default::default()
    };
    assert_result_error_with_message(
        first.summarize_rows(vec![negative], None),
        "row for the invalid version -1",
    );
}

#[tokio::test]
async fn commit_file_without_actions_is_rejected() {
    let create = [VALID_PROTOCOL_LINE, VALID_METADATA_LINE].join("\n");
    let commits: &[(Version, &str)] = &[(0, &create), (1, "")];

    let result = summarize_commits(commits, 0, 1).await;

    assert_result_error_with_message(result, "no row for version 1");
}

/// The row of a commit that sets neither the protocol nor the metadata, adds
/// `num_data_change_files` files that change data, and records `data_change` in its commit info.
fn file_row(data_change: Option<bool>, num_data_change_files: i64) -> SummaryPlanRow {
    SummaryPlanRow {
        commit_info: Some(SummaryCommitInfo {
            data_change,
            ..Default::default()
        }),
        num_commit_info_actions: 1,
        num_add_actions: num_data_change_files,
        num_add_paths: num_data_change_files,
        num_data_change_flags: num_data_change_files,
        num_data_change_files,
        ..Default::default()
    }
}

/// The summary of the commit of `row` at version 1 of a table with `table_config`.
fn summary_of(table_config: &TableConfiguration, row: SummaryPlanRow) -> CommitSummary {
    let before = TableState {
        version: 0,
        table_config: Arc::new(table_config.clone()),
    };
    CommitRange::summarize_commit(Some(&before), table_config.table_root(), 1, 0, row).unwrap()
}

#[rstest]
#[case::protocol(SummaryPlanRow { num_protocol_actions: 1, ..Default::default() }, "protocol")]
#[case::metadata(SummaryPlanRow { num_metadata_actions: 1, ..Default::default() }, "metaData")]
#[case::commit_info(
    SummaryPlanRow { commit_info: Some(Default::default()), ..Default::default() },
    "commitInfo"
)]
fn row_that_counts_an_action_differently_than_it_holds_it_is_rejected(
    #[case] row: SummaryPlanRow,
    #[case] action: &str,
) {
    // GIVEN: a row that counts no action of a kind but holds one, or counts one and holds none.
    // Such a row comes from an executor whose aggregates disagree. Kernel would otherwise take
    // the commit for one that does not set the protocol or the metadata.
    let before = TableState {
        version: 0,
        table_config: Arc::new(MockTableConfigurationBuilder::new().build()),
    };
    let table_root = before.table_config.table_root().clone();

    // WHEN: the commit of the row is summarized
    let result = CommitRange::summarize_commit(Some(&before), &table_root, 1, 0, row);

    // THEN: the row is rejected
    let expected = format!("{action} actions, which does not match the action that it holds");
    assert_result_error_with_message(result, &expected);
}

#[cfg(feature = "adaptive-metadata-in-dev")]
fn adaptive_metadata_table_config() -> TableConfiguration {
    let protocol = crate::unit_test_utils::MockProtocolBuilder::new()
        .with_features([TableFeature::AdaptiveMetadataPreview])
        .build();
    let table_config = MockTableConfigurationBuilder::new()
        .with_protocol(protocol)
        .build();
    assert!(table_config.is_feature_enabled(&TableFeature::AdaptiveMetadataPreview));
    table_config
}

#[cfg(feature = "adaptive-metadata-in-dev")]
#[test]
fn adaptive_metadata_commit_records_whether_it_changes_data() {
    // GIVEN: a table with adaptive metadata
    let adaptive = adaptive_metadata_table_config();
    let has_data_change = |row| summary_of(&adaptive, row).has_data_change();

    // WHEN: commits that record whether they change data, or not, are summarized
    // THEN: what the commit records wins over its files. If it records nothing, the answer is
    // unknown.
    assert_eq!(has_data_change(file_row(Some(false), 2)), Some(false));
    assert_eq!(has_data_change(file_row(Some(true), 0)), Some(true));
    assert_eq!(has_data_change(file_row(None, 2)), None);
}

#[cfg(feature = "adaptive-metadata-in-dev")]
#[test]
fn file_counts_are_unknown_for_a_commit_that_records_its_files_in_the_metadata_tree() {
    // GIVEN: a table with adaptive metadata, and the rows of commits at version 1 whose
    // `commitInfo` points at a manifest commit with its content root at version 1 or 0
    let adaptive = adaptive_metadata_table_config();
    let pointing_at = |content_root_version, num_files| {
        let mut row = file_row(Some(true), num_files);
        row.commit_info = Some(SummaryCommitInfo {
            data_change: Some(true),
            last_manifest_commit: Some(SummaryManifestCommit {
                content_root_version: Some(content_root_version),
            }),
            ..Default::default()
        });
        row
    };

    // WHEN: the commits are summarized
    let in_tree = summary_of(&adaptive, pointing_at(1, 0));
    let in_commit_file = summary_of(&adaptive, pointing_at(0, 1));

    // THEN: the commit whose content root is at its own version records its file changes only
    // in the metadata tree, so its file counts are unknown. The other commit carries the
    // pointer forward, and its commit file holds its file changes.
    assert_eq!(facts(&in_tree), (Some(true), [None, None]));
    assert_eq!(facts(&in_commit_file), (Some(true), [Some(1), Some(0)]));
}

#[test]
fn commit_without_adaptive_metadata_changes_data_if_its_files_do() {
    // GIVEN: a table without adaptive metadata
    let plain = MockTableConfigurationBuilder::new().build();
    let has_data_change = |row| summary_of(&plain, row).has_data_change();

    // WHEN: commits whose `commitInfo` records whether they change data, or not, are summarized
    // THEN: whether a commit changes data follows from its files alone
    assert_eq!(has_data_change(file_row(Some(false), 2)), Some(true));
    assert_eq!(has_data_change(file_row(Some(true), 0)), Some(false));
    assert_eq!(has_data_change(file_row(None, 2)), Some(true));
}

#[tokio::test]
async fn file_counts_come_from_the_commit_file_on_a_table_without_adaptive_metadata() {
    // GIVEN: a table without adaptive metadata whose versions 1 and 2 carry a manifest commit
    // pointer with the content root at their own version. Version 1 also adds a file.
    let create = [VALID_PROTOCOL_LINE, VALID_METADATA_LINE].join("\n");
    let with_file = [
        r#"{"commitInfo":{"timestamp":0,"dataChange":false,"lastManifestCommit":{"version":1,"contentRootVersion":1}}}"#,
        &add_line("a", true),
    ]
    .join("\n");
    let without_files = r#"{"commitInfo":{"timestamp":0,"dataChange":true,"lastManifestCommit":{"version":2,"contentRootVersion":2}}}"#;
    let commits: &[(Version, &str)] = &[(0, &create), (1, &with_file), (2, without_files)];

    // WHEN: the range over all commits is summarized
    let summaries = summarize_commits(commits, 0, 2).await.unwrap();

    // THEN: `commitInfo` is free-form on such a table, so the file counts and whether a commit
    // changes data come from the actions of its commit file
    assert_eq!(facts(&summaries[1]), (Some(true), [Some(1), Some(0)]));
    assert_eq!(facts(&summaries[2]), (Some(false), [Some(0), Some(0)]));
}

#[tokio::test]
async fn descending_range_applies_to_the_state_at_the_version_before_its_start_version() {
    // GIVEN: a table with versions 0 to 2 and the descending range over versions 1 and 2
    let create = [VALID_PROTOCOL_LINE, VALID_METADATA_LINE].join("\n");
    let commits: &[(Version, &str)] = &[
        (0, &create),
        (1, &add_line("a", true)),
        (2, &add_line("b", true)),
    ];
    let (engine, table_root) = engine_with_commits(commits).await;
    let range = CommitRange::builder_for(table_root, 1)
        .with_end_version(2)
        .with_ordering(CommitOrdering::DescendingOrder)
        .build(engine.as_ref())
        .unwrap();
    let state = |version| Some(state_at(engine.as_ref(), table_root, version));

    // WHEN: the range is summarized with the state at version 0, before its start version
    let summaries = summarize(&range, engine.as_ref(), state(0)).unwrap();

    // THEN: the summaries come in the range's descending order
    let versions = Vec::from_iter(summaries.iter().map(CommitSummary::version));
    assert_eq!(versions, [2, 1]);

    // WHEN: the range is summarized with the state at version 2, where the range begins in its
    // ordering
    // THEN: the state is rejected, because the commits apply to the state before the start
    // version whatever the ordering
    assert_result_error_with_message(
        summarize(&range, engine.as_ref(), state(2)),
        "table state version 2 does not match the version before start_version (0)",
    );
}
