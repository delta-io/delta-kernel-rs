use rstest::rstest;
use serde_json::Value;
use url::Url;

use super::*;
use crate::engine::sync::SyncEngine;
use crate::engine::sync::plan::SyncPlanExecutor;
use crate::expressions::{MapData, lit};
use crate::plans::Operation;
use crate::schema::{DataType, MapType};
use crate::transaction::declarative::test_utils::{
    assert_no_version_written, commit_actions, create_test_table, declarative_append,
    imperative_append, stage_add,
};
use crate::{EngineData, Result};

// === Fixtures ===

/// The commitInfo of version 1 without the fields that differ between commits.
fn commit_info_without_per_commit_fields(url: &Url) -> KernelResult<Vec<Value>> {
    let commit_infos = commit_actions(url, 1, "commitInfo")?;
    Ok(commit_infos
        .into_iter()
        .map(|mut info| {
            if let Value::Object(fields) = &mut info {
                for key in ["timestamp", "inCommitTimestamp", "txnId"] {
                    fields.remove(key);
                }
            }
            info
        })
        .collect())
}

/// The batches of `relation` as engine data, so that the imperative path stages the same rows.
fn relation_batches(
    executor: &dyn ScopedPlanExecutor,
    relation: &RelationRef,
) -> KernelResult<Vec<Box<dyn EngineData>>> {
    let plan = PlanBuilder::relation_source(relation.clone()).build()?;
    executor
        .execute_op(Operation::QueryPlan(plan))?
        .into_data()?
        .collect::<KernelResult<Vec<_>>>()
}

// === Commit behaviour ===

#[test]
fn staged_add_tags_are_committed() -> Result<()> {
    let (url, _dir) = create_test_table(&[])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut txn = declarative_append(&url, &engine)?;
    let stats_schema = txn.stats_schema()?;
    let add = stage_add(&executor, &stats_schema, "a.parquet", 10, Some(1))?;
    let tags = Scalar::Map(MapData::try_new(
        MapType::new(DataType::STRING, DataType::STRING, true),
        vec![("k", "v")],
    )?);
    let tagged = PlanBuilder::relation_source(add)
        .project_patch(|patch| {
            patch.append(
                StructField::nullable("tags", tags.data_type()),
                lit(tags.clone()),
            )
        })?
        .build()?;
    txn.add_files_ref(executor.execute_and_retain("tagged_adds", tagged)?);
    txn.commit_declarative(&engine, &executor)?
        .unwrap_committed();

    let adds = commit_actions(&url, 1, "add")?;
    assert_eq!(adds[0]["tags"], serde_json::json!({"k": "v"}));
    Ok(())
}

#[rstest]
fn blind_append_writes_the_actions_of_the_imperative_append(
    #[values(false, true)] in_commit_timestamps: bool,
) -> Result<()> {
    let properties: &[(&str, &str)] = if in_commit_timestamps {
        &[("delta.enableInCommitTimestamps", "true")]
    } else {
        &[]
    };
    let (declarative_url, _declarative_dir) = create_test_table(properties)?;
    let (imperative_url, _imperative_dir) = create_test_table(properties)?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();

    let mut declarative = declarative_append(&declarative_url, &engine)?;
    let stats_schema = declarative.stats_schema()?;
    let add = stage_add(&executor, &stats_schema, "part-0.parquet", 10, Some(1))?;
    declarative.add_files_ref(add.clone());
    let committed = declarative
        .commit_declarative(&engine, &executor)?
        .unwrap_committed();
    assert_eq!(committed.commit_version(), 1);
    assert_eq!(
        committed
            .post_commit_snapshot()
            .map(|snapshot| snapshot.version()),
        Some(1)
    );

    let mut imperative = imperative_append(&imperative_url, &engine)?;
    for batch in relation_batches(&executor, &add)? {
        imperative.add_files(batch);
    }
    imperative.commit(&engine)?.unwrap_committed();

    // The whole add action must match, so a field that the add schema gains fails this check.
    assert_eq!(
        commit_actions(&declarative_url, 1, "add")?,
        commit_actions(&imperative_url, 1, "add")?
    );
    assert_eq!(
        commit_info_without_per_commit_fields(&declarative_url)?,
        commit_info_without_per_commit_fields(&imperative_url)?
    );
    Ok(())
}

#[test]
fn row_tracked_table_commit_is_unsupported_before_any_write() -> Result<()> {
    let (url, _dir) = create_test_table(&[("delta.enableRowTracking", "true")])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut txn = declarative_append(&url, &engine)?;
    let stats_schema = txn.stats_schema()?;
    txn.add_files_ref(stage_add(
        &executor,
        &stats_schema,
        "a.parquet",
        10,
        Some(1),
    )?);

    let result = txn.commit_declarative(&engine, &executor);
    assert!(
        matches!(
            &result,
            Err(crate::Error::Kernel(KernelError::Unsupported(message)))
                if message.contains("row ID")
        ),
        "Expected Unsupported naming row ID assignment, got {result:?}"
    );
    assert_no_version_written(&url, 1)
}
