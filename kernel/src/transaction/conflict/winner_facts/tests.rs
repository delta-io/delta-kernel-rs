use rstest::rstest;
use serde_json::{Value, json};

use super::*;
use crate::arrow::error::ArrowError;
use crate::committer::{Committer as _, FileSystemCommitter};
use crate::engine::sync::plan::SyncPlanExecutor;
use crate::plans::PlanExecutorExt as _;
use crate::table_features::TableFeature;
use crate::transaction::conflict::test_utils::{
    TestTable, add, write_commit, write_commit_text, write_staged_winner,
};
use crate::winning_commits::merge_published_and_ratified_commits;
use crate::{KernelError, Result, Version};

impl TestTable {
    /// Writes the winners at versions 1 to n, then runs the facts plan over them. The rows are
    /// sorted by version, because the plan does not order them.
    fn winner_facts(&self, winners: &[Vec<Value>]) -> Result<Vec<WinnerFacts>> {
        for (index, actions) in winners.iter().enumerate() {
            write_commit(&self.log, index as Version + 1, actions)?;
        }
        let winners = FileSystemCommitter::new().get_winning_commits(
            &self.engine,
            &self.url,
            1, /* conflict_version */
        )?;
        let plan = winner_facts_plan(&winners)?.build()?;
        let mut facts = SyncPlanExecutor::default().execute_plan_into::<Vec<WinnerFacts>>(plan)?;
        facts.sort_by_key(|fact| fact.version);
        Ok(facts)
    }
}

fn schema(names: &[&str]) -> Value {
    let fields: Vec<Value> = names
        .iter()
        .map(|name| json!({"name": name, "type": "string", "nullable": true, "metadata": {}}))
        .collect();
    json!({"type": "struct", "fields": fields})
}

fn protocol(min_reader: i32, min_writer: i32) -> Value {
    json!({"protocol": {"minReaderVersion": min_reader, "minWriterVersion": min_writer}})
}

fn metadata(schema: &Value, partitions: &[&str], configuration: &[(&str, &str)]) -> Value {
    let configuration: serde_json::Map<String, Value> = configuration
        .iter()
        .map(|(key, value)| (key.to_string(), json!(value)))
        .collect();
    json!({"metaData": {
        "id": "test-table",
        "format": {"provider": "parquet", "options": {}},
        "schemaString": schema.to_string(),
        "partitionColumns": partitions,
        "configuration": configuration,
        "createdTime": 0,
    }})
}

fn commit_info(fields: Value) -> Value {
    json!({"commitInfo": fields})
}

/// A table with a legacy protocol and two columns, and no partition columns.
fn base() -> Vec<Value> {
    vec![
        protocol(1 /* min_reader */, 2 /* min_writer */),
        metadata(&schema(&["id", "name"]), &[], &[]),
    ]
}

#[test]
fn plan_schema_is_the_winner_facts_schema() -> Result<()> {
    let table = TestTable::new(&base())?;
    write_commit(&table.log, 1 /* version */, &[add("a.parquet")])?;
    let winners = FileSystemCommitter::new().get_winning_commits(
        &table.engine,
        &table.url,
        1, /* conflict_version */
    )?;

    let plan = winner_facts_plan(&winners)?;

    assert_eq!(**plan.schema(), WinnerFacts::to_schema());
    Ok(())
}

#[test]
fn reads_one_row_per_winner() -> Result<()> {
    // GIVEN: Three winners at versions 1 to 3, with different actions.
    let table = TestTable::new(&base())?;

    // WHEN: The facts plan reads the winners.
    let facts = table.winner_facts(&[
        vec![commit_info(json!({"operation": "WRITE"})), add("a.parquet")],
        vec![json!({"txn": {"appId": "app", "version": 1}})],
        vec![commit_info(json!({"operation": "DELETE"}))],
    ])?;

    // THEN: Each winner has one row.
    assert_eq!(
        facts.iter().map(|fact| fact.version).collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    assert_eq!(facts[2].operation.as_deref(), Some("DELETE"));
    Ok(())
}

#[test]
fn facts_plan_reads_a_published_winner_and_a_staged_winner() -> Result<()> {
    // GIVEN: A published winner at version 1, and a staged winner at version 2.
    let table = TestTable::new(&base())?;
    write_commit(
        &table.log,
        1, /* version */
        &[commit_info(json!({"operation": "WRITE"}))],
    )?;
    let staged = write_staged_winner(&table.url, 2 /* version */)?;
    let published = FileSystemCommitter::new().get_winning_commits(
        &table.engine,
        &table.url,
        1, /* conflict_version */
    )?;
    let winners = merge_published_and_ratified_commits(
        &table.url,
        1, /* start_version */
        published.commits(),
        std::slice::from_ref(&staged),
        2, /* max_catalog_version */
    )?;

    // WHEN: The facts plan reads both winners.
    let plan = winner_facts_plan(&winners)?.build()?;
    let mut facts = SyncPlanExecutor::default().execute_plan_into::<Vec<WinnerFacts>>(plan)?;
    facts.sort_by_key(|fact| fact.version);

    // THEN: Each winner has one row, and the staged winner is not malformed.
    assert_eq!(
        facts.iter().map(|fact| fact.version).collect::<Vec<_>>(),
        vec![1, 2]
    );
    assert!(!facts[1].malformed);
    Ok(())
}

#[test]
fn winner_with_only_add_actions_has_default_fields() -> Result<()> {
    let facts = TestTable::new(&base())?.winner_facts(&[vec![add("a.parquet")]])?;

    assert_eq!(
        facts,
        [WinnerFacts {
            version: 1,
            operation: None,
            is_blind_append: false,
            protocol: None,
            metadata: None,
            identity_only: None,
            is_manifest_commit: false,
            malformed: false,
        }]
    );
    Ok(())
}

#[rstest]
#[case::no_commit_info(vec![add("a.parquet")], None, false)]
#[case::blind_append(
    vec![commit_info(json!({"operation": "WRITE", "isBlindAppend": true}))],
    Some("WRITE"),
    true
)]
#[case::not_a_blind_append(
    vec![commit_info(json!({"operation": "WRITE", "isBlindAppend": false}))],
    Some("WRITE"),
    false
)]
#[case::no_operation(vec![commit_info(json!({"isBlindAppend": true}))], None, true)]
fn reads_the_commit_info_fields(
    #[case] actions: Vec<Value>,
    #[case] operation: Option<&str>,
    #[case] is_blind_append: bool,
) -> Result<()> {
    let facts = TestTable::new(&base())?.winner_facts(&[actions])?;

    assert_eq!(facts[0].operation.as_deref(), operation);
    assert_eq!(facts[0].is_blind_append, is_blind_append);
    Ok(())
}

#[rstest]
#[case::checkpoint(json!({"checkpoint": [{"checkpointMetadata": {"version": 1}}]}), true)]
#[case::add(add("a.parquet"), false)]
fn marks_a_manifest_commit(#[case] action: Value, #[case] is_manifest: bool) -> Result<()> {
    let facts = TestTable::new(&base())?.winner_facts(&[vec![action]])?;

    assert_eq!(facts[0].is_manifest_commit, is_manifest);
    Ok(())
}

#[test]
fn reads_the_protocol_and_metadata_values() -> Result<()> {
    // GIVEN: A winner with a protocol action and a metaData action with a partition column.
    // WHEN: The facts plan reads the winner.
    let facts = TestTable::new(&base())?.winner_facts(&[vec![
        protocol(1 /* min_reader */, 2 /* min_writer */),
        metadata(&schema(&["id", "name", "v"]), &["name"], &[("a", "1")]),
    ]])?;

    // THEN: The row holds the protocol and the metadata values of the winner.
    let expected = Protocol::try_new(
        1, /* min_reader_version */
        2, /* min_writer_version */
        /* reader_features */ None::<Vec<TableFeature>>,
        /* writer_features */ None::<Vec<TableFeature>>,
    )?;
    assert_eq!(facts[0].protocol, Some(expected));
    let metadata = facts[0]
        .metadata
        .as_ref()
        .expect("the winner has a metaData action");
    assert_eq!(metadata.id(), "test-table");
    assert_eq!(metadata.partition_columns(), ["name".to_string()]);
    assert_eq!(
        metadata.configuration().get("a").map(String::as_str),
        Some("1")
    );
    Ok(())
}

#[rstest]
#[case::exact_value("true", Some(true))]
#[case::other_case("True", Some(false))]
#[case::other_value("false", Some(false))]
fn identity_only_matches_the_tag_value_exactly(
    #[case] tag: &str,
    #[case] identity_only: Option<bool>,
) -> Result<()> {
    let facts = TestTable::new(&base())?.winner_facts(&[vec![
        commit_info(json!({"operation": "WRITE", "tags": {IDENTITY_TAG: tag}})),
        metadata(&schema(&["id", "name", "v"]), &[], &[]),
    ]])?;

    assert_eq!(facts[0].identity_only, identity_only);
    Ok(())
}

#[test]
fn identity_only_is_null_without_a_metadata_action() -> Result<()> {
    let facts = TestTable::new(&base())?.winner_facts(&[vec![commit_info(
        json!({"operation": "WRITE", "tags": {IDENTITY_TAG: "true"}}),
    )]])?;

    assert_eq!(facts[0].identity_only, None);
    assert!(!facts[0].malformed);
    Ok(())
}

#[test]
fn winner_with_only_an_untracked_action_is_not_malformed() -> Result<()> {
    // GIVEN: A winner whose only line is a cdc action, which the plan does not track.
    let cdc = json!({"cdc": {"path": "c.parquet", "partitionValues": {}, "size": 1}});

    // WHEN: The facts of the winner are read.
    let facts = TestTable::new(&base())?.winner_facts(&[vec![cdc]])?;

    // THEN: The winner has a line, so it is not malformed, and it has no tracked facts.
    assert!(!facts[0].malformed);
    assert_eq!(facts[0].operation, None);
    Ok(())
}

fn is_invalid_protocol(error: &KernelError) -> bool {
    matches!(error, KernelError::InvalidProtocol(_))
}

fn is_arrow_json_error(error: &KernelError) -> bool {
    matches!(error, KernelError::Arrow(ArrowError::JsonError(_)))
}

#[rstest]
#[case::invalid_protocol(
    vec![json!({"protocol": {
        "minReaderVersion": 1,
        "minWriterVersion": 2,
        "readerFeatures": ["deletionVectors"],
    }})],
    is_invalid_protocol,
)]
#[case::incomplete_metadata(
    vec![json!({"metaData": {"id": "test-table"}})],
    is_arrow_json_error,
)]
fn undecodable_protocol_or_metadata_fails_execute_plan_into(
    #[case] actions: Vec<Value>,
    #[case] is_expected_class: fn(&KernelError) -> bool,
) -> Result<()> {
    // GIVEN: A winner whose protocol or metaData action the plan cannot decode.
    let table = TestTable::new(&base())?;
    write_commit(&table.log, 1 /* version */, &actions)?;
    let winners = FileSystemCommitter::new().get_winning_commits(
        &table.engine,
        &table.url,
        1, /* conflict_version */
    )?;
    let plan = winner_facts_plan(&winners)?.build()?;

    // WHEN: The plan reads the winner facts.
    let result = SyncPlanExecutor::default().execute_plan_into::<Vec<WinnerFacts>>(plan);

    // THEN: The plan fails with the error class of the bad action, and no row is returned.
    let error = result.expect_err("expected a decode error");
    assert!(
        is_expected_class(error.without_backtrace()),
        "unexpected error: {error:?}"
    );
    Ok(())
}

#[rstest]
#[case::empty_commit_file(vec![])]
#[case::two_commit_infos(vec![commit_info(json!({})), commit_info(json!({"operation": "DELETE"}))])]
#[case::two_metadata_actions(vec![
    metadata(&schema(&["id"]), &[], &[]),
    metadata(&schema(&["id", "name"]), &[], &[]),
])]
#[case::two_protocol_actions(vec![protocol(1, 2), protocol(1, 3)])]
fn spec_breaking_winner_is_malformed(#[case] actions: Vec<Value>) -> Result<()> {
    let facts = TestTable::new(&base())?.winner_facts(&[actions])?;

    assert_eq!(facts.len(), 1);
    assert!(facts[0].malformed);
    Ok(())
}

#[test]
fn malformed_winner_keeps_its_row_between_valid_winners() -> Result<()> {
    // GIVEN: Valid winners at versions 1 and 3, and an empty commit file at version 2.
    // WHEN: The facts plan reads the winners.
    let facts = TestTable::new(&base())?.winner_facts(&[
        vec![add("a.parquet")],
        vec![],
        vec![add("b.parquet")],
    ])?;

    // THEN: The malformed winner has its own row, and the other winners are not affected.
    assert_eq!(
        facts
            .iter()
            .map(|fact| (fact.version, fact.malformed))
            .collect::<Vec<_>>(),
        vec![(1, false), (2, true), (3, false)]
    );
    Ok(())
}

#[test]
fn fails_for_a_winner_file_that_is_not_json() -> Result<()> {
    // GIVEN: A winner whose commit file is not JSON.
    let table = TestTable::new(&base())?;
    write_commit_text(&table.log, 1 /* version */, "{not json")?;
    let winners = FileSystemCommitter::new().get_winning_commits(
        &table.engine,
        &table.url,
        1, /* conflict_version */
    )?;
    let plan = winner_facts_plan(&winners)?.build()?;

    // WHEN: The plan reads the winner facts.
    let result = SyncPlanExecutor::default().execute_plan_into::<Vec<WinnerFacts>>(plan);

    // THEN: The plan fails with a JSON error.
    let error = result.expect_err("expected a JSON error");
    assert!(
        is_arrow_json_error(error.without_backtrace()),
        "unexpected error: {error:?}"
    );
    Ok(())
}
