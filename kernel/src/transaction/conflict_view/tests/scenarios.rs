//! Tests of the conflict view with a transaction that updates the deletion vector of a file it
//! reads.
//!
//! The base table has files `f` and `g`, and `f` has a deletion vector. T reads version 2, so the
//! first winner is version 3. The winners are commit files that each test writes.

use super::*;
use crate::actions::deletion_vector::DeletionVectorStorageType;
use crate::snapshot::SnapshotRef;

mod connector_loop;

/// The version of the first winner's conflict in the base table. T reads version 2.
const CONFLICT_VERSION: Version = 3;

/// Creates the base table at version 2. Version 1 adds `f` and `g`, and version 2 gives `f` the
/// deletion vector {2}.
fn base_table(engine: &SyncEngine, executor: &ScopedSyncPlanExecutor) -> Result<(Url, TempDir)> {
    let (url, dir) = create_test_table(&[
        ("delta.enableDeletionVectors", "true"),
        ("delta.enableRowTracking", "true"),
    ])?;
    let mut add = declarative_append(&url, engine)?;
    let stats_schema = add.stats_schema()?;
    add.add_files_ref(stage_add(executor, &stats_schema, "f", 10, Some(10))?);
    add.add_files_ref(stage_add(executor, &stats_schema, "g", 10, Some(10))?);
    add.commit_declarative(engine, executor)?.unwrap_committed();

    let snapshot = Snapshot::builder_for(url.clone()).build(engine)?;
    let mut dv = declarative_append(&url, engine)?;
    dv.ack_row_tracking_preservation();
    dv.update_deletion_vectors_ref(
        stage_new_dv(executor, "f", &inline_dv(&[2])?)?,
        stage_scan_rows(executor, engine, &snapshot)?,
    );
    dv.commit_declarative(engine, executor)?.unwrap_committed();
    Ok((url, dir))
}

/// Stages T on the table at `url`. T updates the deletion vector of `f` from {2} to {2, 5, 7},
/// and reads `id IN (5, 7)` from `f`.
fn stage_t(
    url: &Url,
    engine: &SyncEngine,
    executor: &ScopedSyncPlanExecutor,
) -> Result<Transaction<UpdateTable, Declarative>> {
    let read_snapshot = Snapshot::builder_for(url.clone()).build(engine)?;
    let mut txn = declarative_append(url, engine)?;
    txn.ack_row_tracking_preservation();
    stage_t_changes(&mut txn, engine, executor, &read_snapshot)?;
    Ok(txn)
}

/// Stages T's changes on `txn`, as [`stage_t`] does. `read_snapshot` is the snapshot that T
/// reads. A connector loop stages T again on its rebased transaction with the same snapshot.
fn stage_t_changes(
    txn: &mut Transaction<UpdateTable, Declarative>,
    engine: &SyncEngine,
    executor: &ScopedSyncPlanExecutor,
    read_snapshot: &SnapshotRef,
) -> Result<()> {
    txn.update_deletion_vectors_ref(
        stage_new_dv(executor, "f", &inline_dv(&[2, 5, 7])?)?,
        stage_scan_rows(executor, engine, read_snapshot)?,
    );
    let read_files =
        PlanBuilder::values(FILE_ID_SCHEMA.clone(), vec![vec!["f".into()]])?.build()?;
    let id_in_5_or_7 = Predicate::or(
        Predicate::eq(col!("id"), lit(5i64)),
        Predicate::eq(col!("id"), lit(7i64)),
    );
    txn.reads(Reads {
        predicate: Some(id_in_5_or_7.into()),
        files: Some(executor.execute_and_retain("read_files", read_files)?),
        ..Default::default()
    });
    Ok(())
}

/// The actions of a winner that removes `g` and adds it with a deletion vector. The vector
/// declares one row, but it holds two positions. OCC does not read deletion vectors, so it does
/// not find the mismatch.
fn winner_with_mismatched_dv() -> Result<Vec<Value>> {
    let valid = inline_dv(&[0, 1])?;
    let mismatched = DeletionVectorDescriptor::try_new(
        DeletionVectorStorageType::Inline,
        valid.path_or_inline_dv,
        None,
        valid.size_in_bytes,
        1,
    )?;
    Ok(vec![
        commit_info(None),
        remove_json("g", None, true),
        add_json("g", Some(&mismatched), true),
    ])
}

/// The version, operation and kind of a conflict, for comparison.
type ConflictSummary = (Version, Option<String>, ConflictKind);

fn conflict_summary(conflict: Option<Conflict>) -> Option<ConflictSummary> {
    conflict.map(|conflict| {
        (
            conflict.version(),
            conflict.operation().map(str::to_string),
            conflict.kind(),
        )
    })
}

/// A DELETE winner that changes the deletion vector of `path` from `before` to `after`.
fn delete_winner(path: &str, before: Option<&[u64]>, after: &[u64]) -> Result<Vec<Value>> {
    let before = before.map(inline_dv).transpose()?;
    Ok(vec![
        json!({"commitInfo": {"operation": "DELETE", "tags": {"noRowsCopied": "true"}}}),
        remove_json(path, before.as_ref(), true),
        add_json(path, Some(&inline_dv(after)?), true),
    ])
}

/// Commits version 1 of the table at `url`, which adds `a.parquet` and `b.parquet`.
fn add_a_and_b(url: &Url, engine: &SyncEngine, executor: &ScopedSyncPlanExecutor) -> Result<()> {
    let mut setup = declarative_append(url, engine)?;
    let stats_schema = setup.stats_schema()?;
    setup.add_files_ref(stage_add(
        executor,
        &stats_schema,
        "a.parquet",
        10,
        Some(10),
    )?);
    setup.add_files_ref(stage_add(
        executor,
        &stats_schema,
        "b.parquet",
        10,
        Some(10),
    )?);
    setup
        .commit_declarative(engine, executor)?
        .unwrap_committed();
    Ok(())
}

/// A DV-update T of `b.parquet` that reads `reads`, with the scan rows of version 1.
fn dv_update_txn_of_b(
    url: &Url,
    engine: &SyncEngine,
    executor: &ScopedSyncPlanExecutor,
    reads: &str,
) -> Result<Transaction<UpdateTable, Declarative>> {
    let read_snapshot = Snapshot::builder_for(url.clone()).build(engine)?;
    let mut txn = declarative_append(url, engine)?;
    let read_files = executor.execute_and_retain(
        "read_files",
        PlanBuilder::values(FILE_ID_SCHEMA.clone(), vec![vec![reads.into()]])?.build()?,
    )?;
    txn.reads(Reads {
        files: Some(read_files),
        ..Default::default()
    });
    txn.update_deletion_vectors_ref(
        stage_new_dv(executor, "b.parquet", &inline_dv(&[1, 4])?)?,
        stage_scan_rows(executor, engine, &read_snapshot)?,
    );
    Ok(txn)
}

/// A winner that re-adds `a.parquet` with a deletion vector that T's deletion-vector update
/// read. The winner's add is a read-append conflict for T.
#[test]
fn dv_update_winner_reports_a_read_append_conflict() -> Result<()> {
    let (url, _dir) = create_test_table(&[("delta.enableDeletionVectors", "true")])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    // Version 1 adds `a.parquet`, and T reads version 1.
    let mut setup = declarative_append(&url, &engine)?;
    let stats_schema = setup.stats_schema()?;
    setup.add_files_ref(stage_add(
        &executor,
        &stats_schema,
        "a.parquet",
        10,
        Some(10),
    )?);
    setup
        .commit_declarative(&engine, &executor)?
        .unwrap_committed();

    let read_snapshot = Snapshot::builder_for(url.clone()).build(&engine)?;
    let mut txn = declarative_append(&url, &engine)?;
    let read_files = executor.execute_and_retain(
        "read_files",
        PlanBuilder::values(FILE_ID_SCHEMA.clone(), vec![vec!["a.parquet".into()]])?.build()?,
    )?;
    txn.reads(Reads {
        files: Some(read_files),
        ..Default::default()
    });
    txn.update_deletion_vectors_ref(
        stage_new_dv(&executor, "a.parquet", &inline_dv(&[5, 7])?)?,
        stage_scan_rows(&executor, &engine, &read_snapshot)?,
    );
    let winners = [(2, delete_winner("a.parquet", None, &[2, 3, 8])?)];
    let conflicted = conflict_with_winners(&url, &engine, &executor, txn, &winners)?;

    let detected = conflict_summary(base_occ(&conflicted, &executor)?);
    let expected = (
        2,
        Some("DELETE".to_string()),
        ConflictKind::Occ(OccCheck::ReadAppend),
    );
    assert_eq!(detected, Some(expected));
    Ok(())
}

/// A winner that changes the table metadata breaks the metadata rule.
#[test]
fn metadata_winner_reports_a_metadata_conflict() -> Result<()> {
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let (url, _dir) = base_table(&engine, &executor)?;
    let txn = stage_t(&url, &engine, &executor)?;
    let metadata = metadata_action("test-table", &schema_ref! { nullable "id": LONG }, 0);
    let winners = [(
        CONFLICT_VERSION,
        vec![commit_info(None), serde_json::to_value(metadata).unwrap()],
    )];
    let conflicted = conflict_with_winners(&url, &engine, &executor, txn, &winners)?;

    let detected = conflict_summary(base_occ(&conflicted, &executor)?);
    let expected = (
        CONFLICT_VERSION,
        Some("WRITE".to_string()),
        ConflictKind::Winner(WinnerRule::MetadataChanged),
    );
    assert_eq!(detected, Some(expected));
    Ok(())
}

/// Under WriteSerializable, a blind-append winner gives no conflict when T changes no metadata.
/// T reads `f` with a predicate, so read-append would find the winner's add without the skip.
#[test]
fn blind_append_winner_under_write_serializable_gives_no_conflict() -> Result<()> {
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let (url, _dir) = base_table(&engine, &executor)?;
    // The base table ends at version 2, so the isolation level is version 3, which T reads.
    write_isolation_level(&url, 3, Some("WriteSerializable"))?;
    let txn = stage_t(&url, &engine, &executor)?;
    let blind_append = json!({"commitInfo": {"operation": "WRITE", "isBlindAppend": true}});
    let winners = [(4, vec![blind_append, add_json("h", None, true)])];
    let conflicted = conflict_with_winners(&url, &engine, &executor, txn, &winners)?;

    let detected = conflict_summary(base_occ(&conflicted, &executor)?);
    assert_eq!(detected, None);
    Ok(())
}

/// Two DELETE winners change the deletion vector of `a.parquet` in turn. T reads and changes
/// only `b.parquet`, but read-append checks every winner add, so the first winner conflicts.
#[test]
fn dv_update_winners_of_a_file_that_t_does_not_read_conflict_as_read_append() -> Result<()> {
    let (url, _dir) = create_test_table(&[("delta.enableDeletionVectors", "true")])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    add_a_and_b(&url, &engine, &executor)?;
    let txn = dv_update_txn_of_b(&url, &engine, &executor, "b.parquet")?;
    let winners = [
        (2, delete_winner("a.parquet", None, &[2, 3, 8])?),
        (
            3,
            delete_winner("a.parquet", Some(&[2, 3, 8]), &[2, 3, 4, 8])?,
        ),
    ];
    let conflicted = conflict_with_winners(&url, &engine, &executor, txn, &winners)?;

    let relation = conflicted.winner_file_changes(&executor)?;
    let rows = file_change_rows(&executor, PlanBuilder::relation_source(relation).build()?)?;
    let dv_update_row = |version: i64| FileChangeRow {
        version,
        file_id: "a.parquet".to_string(),
        change_kind: "dv_update".to_string(),
        data_change: true,
        no_rows_copied: Some(true),
    };
    assert_eq!(rows, vec![dv_update_row(2), dv_update_row(3)]);
    let detected = conflict_summary(base_occ(&conflicted, &executor)?);
    let expected = (
        2,
        Some("DELETE".to_string()),
        ConflictKind::Occ(OccCheck::ReadAppend),
    );
    assert_eq!(detected, Some(expected));
    Ok(())
}

/// A winner that removes `a.parquet`, which T reads, is a read-delete conflict.
#[test]
fn winner_that_removes_a_file_that_t_reads_is_a_read_delete_conflict() -> Result<()> {
    let (url, _dir) = create_test_table(&[("delta.enableDeletionVectors", "true")])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    add_a_and_b(&url, &engine, &executor)?;
    let txn = dv_update_txn_of_b(&url, &engine, &executor, "a.parquet")?;
    let winners = [(
        2,
        vec![
            json!({"commitInfo": {"operation": "DELETE"}}),
            remove_json("a.parquet", None, true),
        ],
    )];
    let conflicted = conflict_with_winners(&url, &engine, &executor, txn, &winners)?;

    let relation = conflicted.winner_file_changes(&executor)?;
    let rows = file_change_rows(&executor, PlanBuilder::relation_source(relation).build()?)?;
    let remove_row = FileChangeRow {
        version: 2,
        file_id: "a.parquet".to_string(),
        change_kind: "remove".to_string(),
        data_change: true,
        no_rows_copied: None,
    };
    assert_eq!(rows, vec![remove_row]);
    let detected = conflict_summary(base_occ(&conflicted, &executor)?);
    let expected = (
        2,
        Some("DELETE".to_string()),
        ConflictKind::Occ(OccCheck::ReadDelete),
    );
    assert_eq!(detected, Some(expected));
    Ok(())
}

/// Winner 3 changes the table metadata. Winner 4 has the mismatched deletion vector of
/// `winner_with_mismatched_dv`. OCC does not read deletion vectors, so the metadata conflict at
/// winner 3 is the verdict.
#[test]
fn metadata_conflict_comes_before_a_later_winner_file_change() -> Result<()> {
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let (url, _dir) = base_table(&engine, &executor)?;
    let txn = stage_t(&url, &engine, &executor)?;
    let metadata = metadata_action("test-table", &schema_ref! { nullable "id": LONG }, 0);
    let metadata = serde_json::to_value(metadata).unwrap();
    write_winners(
        &url,
        &[
            (CONFLICT_VERSION, vec![commit_info(None), metadata]),
            (CONFLICT_VERSION + 1, winner_with_mismatched_dv()?),
        ],
    );
    let conflicted = into_conflicted(txn.commit_declarative(&engine, &executor)?)?;
    let detected = conflict_summary(base_occ(&conflicted, &executor)?);
    let expected = (
        CONFLICT_VERSION,
        Some("WRITE".to_string()),
        ConflictKind::Winner(WinnerRule::MetadataChanged),
    );
    assert_eq!(detected, Some(expected));
    Ok(())
}

/// Under SnapshotIsolation, `base_occ` returns `Unsupported` before it checks the
/// winners. Winner 4 has the mismatched deletion vector of `winner_with_mismatched_dv`.
#[test]
fn snapshot_isolation_is_unsupported_before_a_later_winner_file_change() -> Result<()> {
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let (url, _dir) = base_table(&engine, &executor)?;
    // The base table ends at version 2, so the isolation level is set at version 3.
    write_isolation_level(&url, 3, Some("SnapshotIsolation"))?;
    let txn = stage_t(&url, &engine, &executor)?;
    write_winners(&url, &[(4, winner_with_mismatched_dv()?)]);
    let conflicted = into_conflicted(txn.commit_declarative(&engine, &executor)?)?;
    let err = base_occ(&conflicted, &executor).unwrap_err();
    assert!(
        matches!(err.without_backtrace(), KernelError::Unsupported(_)),
        "unexpected error: {err}"
    );
    Ok(())
}
