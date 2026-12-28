use super::*;

#[tokio::test]
async fn many_retained_transactions_do_not_force_full_replay() -> crate::Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let mut actions = vec![
        create_metadata_action(),
        create_v2_checkpoint_protocol_action(),
        create_add_action("A"),
    ];
    // One sidecar, but enough distinct application IDs to exceed the former root row limit.
    let transactions = 10_001;
    actions.extend(
        (0..transactions).map(|i| Action::Txn(SetTransaction::new(format!("app-{i}"), 0, None))),
    );
    write_commit_to_store(&store, actions, 0).await?;
    Snapshot::builder_for("memory:///")
        .build(&engine)?
        .checkpoint(&engine, &sidecar_spec(CheckpointMode::Full, Some(1)))?;
    let (base, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&base);
    assert_eq!(inherited.len(), 1);
    write_commit_to_store(&store, vec![create_add_action("B")], 1).await?;
    let guarded = guarded_engine(store.clone(), &inherited);
    let result = latest_with_crc(&store, 2).await?.checkpoint(
        &guarded,
        &sidecar_spec(CheckpointMode::PreferIncremental, None),
    )?;
    assert_eq!(result.report.fallback, None);
    let stats = result.report.completed.unwrap();
    assert_eq!((stats.num_add_files, stats.num_reused_sidecars), (2, 1));
    let (root, _) = checkpoint_rows(&store, 1).await;
    assert!(inherited.is_subset(&sidecars(&root)));
    let app_ids: HashSet<_> = root
        .iter()
        .filter_map(|row| row["txn"]["appId"].as_str())
        .collect();
    assert_eq!(app_ids.len(), transactions);
    assert_hint_counts(&store, 1).await;
    Ok(())
}
