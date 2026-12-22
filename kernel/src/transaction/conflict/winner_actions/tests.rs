use serde_json::{Value, json};

use super::*;
use crate::committer::{Committer as _, FileSystemCommitter};
use crate::engine::sync::plan::SyncPlanExecutor;
use crate::plans::PlanExecutorExt as _;
use crate::schema::ToSchema as _;
use crate::transaction::conflict::test_utils::{TestTable, add, write_commit};
use crate::transaction::{ConflictView, UpdateTable};
use crate::winning_commits::WinningCommits;
use crate::{Result, Version};

/// A table at version 0 with a protocol action.
fn new_table() -> Result<TestTable> {
    TestTable::new(&[json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}})])
}

impl TestTable {
    /// Writes the winners at versions 1 to n, then lists them.
    fn winners(&self, commits: &[Vec<Value>]) -> Result<WinningCommits> {
        for (index, actions) in commits.iter().enumerate() {
            write_commit(&self.log, index as Version + 1, actions)?;
        }
        FileSystemCommitter::new().get_winning_commits(
            &self.engine,
            &self.url,
            1, /* conflict_version */
        )
    }
}

fn txn(app_id: &str) -> Value {
    json!({"txn": {"appId": app_id, "version": 1}})
}

fn domain(name: &str, removed: bool) -> Value {
    json!({"domainMetadata": {"domain": name, "configuration": "{}", "removed": removed}})
}

#[test]
fn plan_schemas_are_the_row_struct_schemas() -> Result<()> {
    let table = new_table()?;
    let winners = table.winners(&[vec![txn("app")]])?;

    let txns = winner_txns_plan(&winners)?;
    let domains = winner_domains_plan(&winners)?;

    assert_eq!(txns.schema().as_ref(), &WinnerTxn::to_schema());
    assert_eq!(domains.schema().as_ref(), &WinnerDomain::to_schema());
    let txn_names: Vec<&str> = txns.schema().fields().map(|f| f.name().as_str()).collect();
    assert_eq!(
        txn_names,
        [
            winner_txn_columns::column::VERSION,
            winner_txn_columns::column::APP_ID
        ]
    );
    let domain_names: Vec<&str> = domains
        .schema()
        .fields()
        .map(|f| f.name().as_str())
        .collect();
    assert_eq!(
        domain_names,
        [
            winner_domain_columns::column::VERSION,
            winner_domain_columns::column::DOMAIN,
            winner_domain_columns::column::REMOVED,
        ]
    );
    Ok(())
}

#[test]
fn txn_plan_gives_one_row_per_app_id_in_one_winner() -> Result<()> {
    // GIVEN: Winner 1 with three txn actions and a file, winner 2 with one txn, and winner 3 with
    // only a file.
    let table = new_table()?;
    let winners = table.winners(&[
        vec![txn("a"), txn("b"), txn("c"), add("f.parquet")],
        vec![txn("d")],
        vec![add("g.parquet")],
    ])?;

    // WHEN: The txn plan runs.
    let plan = winner_txns_plan(&winners)?.build()?;
    let mut rows = SyncPlanExecutor::default().execute_plan_into::<Vec<WinnerTxn>>(plan)?;
    rows.sort_by_key(|row| (row.version, row.app_id.clone()));

    // THEN: Each txn action has its own row, and the file-only winner has none.
    assert_eq!(
        rows,
        [
            WinnerTxn {
                version: 1,
                app_id: Some("a".to_string()),
            },
            WinnerTxn {
                version: 1,
                app_id: Some("b".to_string()),
            },
            WinnerTxn {
                version: 1,
                app_id: Some("c".to_string()),
            },
            WinnerTxn {
                version: 2,
                app_id: Some("d".to_string()),
            },
        ]
    );
    Ok(())
}

#[test]
fn domain_plan_gives_one_row_per_domain_with_removed_flags() -> Result<()> {
    // GIVEN: One winner with three domainMetadata actions and a file.
    let table = new_table()?;
    let winners = table.winners(&[vec![
        domain("delta.x", false /* removed */),
        add("f.parquet"),
        domain("user.y", true /* removed */),
        domain("user.z", false /* removed */),
    ]])?;

    // WHEN: The domain plan runs.
    let plan = winner_domains_plan(&winners)?.build()?;
    let mut rows = SyncPlanExecutor::default().execute_plan_into::<Vec<WinnerDomain>>(plan)?;
    rows.sort_by_key(|row| row.domain.clone());

    // THEN: Each domain action has its own row with its removed flag.
    assert_eq!(
        rows,
        [
            WinnerDomain {
                version: 1,
                domain: Some("delta.x".to_string()),
                removed: Some(false),
            },
            WinnerDomain {
                version: 1,
                domain: Some("user.y".to_string()),
                removed: Some(true),
            },
            WinnerDomain {
                version: 1,
                domain: Some("user.z".to_string()),
                removed: Some(false),
            },
        ]
    );
    Ok(())
}

#[test]
fn winner_without_these_actions_has_no_row() -> Result<()> {
    // GIVEN: A winner with only a file action.
    let table = new_table()?;
    let winners = table.winners(&[vec![add("f.parquet")]])?;

    // WHEN: The txn and domain plans run.
    let txns = SyncPlanExecutor::default()
        .execute_plan_into::<Vec<WinnerTxn>>(winner_txns_plan(&winners)?.build()?)?;
    let domains = SyncPlanExecutor::default()
        .execute_plan_into::<Vec<WinnerDomain>>(winner_domains_plan(&winners)?.build()?)?;

    // THEN: Neither plan gives a row.
    assert!(txns.is_empty());
    assert!(domains.is_empty());
    Ok(())
}

#[test]
fn txn_and_domain_plans_give_null_for_missing_fields() -> Result<()> {
    // GIVEN: A winner with a txn without appId, a domainMetadata without removed, and a
    // domainMetadata without domain.
    let table = new_table()?;
    let winners = table.winners(&[vec![
        json!({"txn": {"version": 1}}),
        json!({"domainMetadata": {"domain": "user.x", "configuration": "{}"}}),
        json!({"domainMetadata": {"configuration": "{}", "removed": true}}),
    ]])?;

    // WHEN: The txn and domain plans run.
    let txns = SyncPlanExecutor::default()
        .execute_plan_into::<Vec<WinnerTxn>>(winner_txns_plan(&winners)?.build()?)?;
    let mut domains = SyncPlanExecutor::default()
        .execute_plan_into::<Vec<WinnerDomain>>(winner_domains_plan(&winners)?.build()?)?;
    domains.sort_by_key(|row| row.domain.clone());

    // THEN: Each row keeps its winner version, and each missing field is NULL.
    assert_eq!(
        txns,
        [WinnerTxn {
            version: 1,
            app_id: None,
        }]
    );
    assert_eq!(
        domains,
        [
            WinnerDomain {
                version: 1,
                domain: None,
                removed: Some(true),
            },
            WinnerDomain {
                version: 1,
                domain: Some("user.x".to_string()),
                removed: None,
            },
        ]
    );
    Ok(())
}

#[test]
fn manifest_commit_winner_gives_no_txn_or_domain_rows() -> Result<()> {
    // GIVEN: A manifest-commit winner, with its txn and domain actions inside its checkpoint.
    let table = new_table()?;
    let winners = table.winners(&[vec![json!({"checkpoint": [
        {"checkpointMetadata": {"version": 1}},
        txn("inside"),
        domain("user.inside", false /* removed */),
    ]})]])?;

    // WHEN: The txn and domain plans run.
    let txns = SyncPlanExecutor::default()
        .execute_plan_into::<Vec<WinnerTxn>>(winner_txns_plan(&winners)?.build()?)?;
    let domains = SyncPlanExecutor::default()
        .execute_plan_into::<Vec<WinnerDomain>>(winner_domains_plan(&winners)?.build()?)?;

    // THEN: Neither plan gives a row, because it reads only top-level actions.
    assert!(txns.is_empty());
    assert!(domains.is_empty());
    Ok(())
}

#[test]
fn conflict_view_gives_the_txn_and_domain_rows_of_its_winners() -> Result<()> {
    // GIVEN: A conflict view over winner 1, with a txn action and a removed domain.
    let table = new_table()?;
    let winners = table.winners(&[vec![txn("a"), domain("user.d", true /* removed */)]])?;
    let view = ConflictView::<UpdateTable>::new(winners, /* read_snapshot */ None);

    // WHEN: The txn and domain plans of the view run.
    let txns = SyncPlanExecutor::default()
        .execute_plan_into::<Vec<WinnerTxn>>(view.winner_txns()?.build()?)?;
    let domains = SyncPlanExecutor::default()
        .execute_plan_into::<Vec<WinnerDomain>>(view.winner_domains()?.build()?)?;

    // THEN: Each plan gives its row for winner 1.
    assert_eq!(
        txns,
        [WinnerTxn {
            version: 1,
            app_id: Some("a".to_string()),
        }]
    );
    assert_eq!(
        domains,
        [WinnerDomain {
            version: 1,
            domain: Some("user.d".to_string()),
            removed: Some(true),
        }]
    );
    Ok(())
}
