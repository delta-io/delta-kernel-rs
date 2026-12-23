use super::*;

#[rstest]
#[case::reuse(false, false)]
#[case::missing_summary_fallback(true, false)]
#[case::inherited_removes(false, true)]
#[case::inherited_removes_fallback(true, true)]
#[tokio::test(flavor = "multi_thread")]
async fn reuse_checkpoint_metrics_count_input_work_and_published_rows(
    #[case] missing_summary: bool,
    #[case] inherited_removes: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let mut base_actions = vec![
        create_metadata_action(),
        create_v2_checkpoint_protocol_action(),
        create_add_action("A"),
        create_add_action("B"),
    ];
    if inherited_removes {
        base_actions.extend([create_remove_action("old-1"), create_remove_action("old-2")]);
    }
    write_commit_to_store(&store, base_actions, 0).await?;
    Snapshot::builder_for("memory:///")
        .build(&engine)?
        .checkpoint(&engine, &sidecar_spec(CheckpointMode::Full, Some(1)))?;
    let (mut base_root, base_leaves) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&base_root);
    assert!(!inherited.is_empty());
    assert_eq!(base_leaves.len(), if inherited_removes { 4 } else { 2 });
    let root_rows = base_root.len() as u64;
    let sidecar_rows = base_leaves.len() as u64;
    if missing_summary {
        base_root
            .iter_mut()
            .find_map(|row| row.get_mut("checkpointMetadata"))
            .unwrap()["tags"]
            .as_object_mut()
            .unwrap()
            .remove("sidecarNumActions");
        replace_base_root_with_json(&store, &base_root).await;
    }
    write_commit_to_store(&store, vec![txn(1)], 1).await?;
    let reporter = Arc::new(CapturingReporter::default());
    let event = {
        let _guard = install_thread_local_metrics_reporter(reporter.clone());
        let target = latest_with_crc(&store, 2).await?;
        let result = target.checkpoint(
            &engine,
            &sidecar_spec(CheckpointMode::PreferIncremental, Some(1)),
        )?;
        let event = single_checkpoint_success(&reporter);
        assert_eq!(event.fallback, result.report.fallback);
        event
    };
    assert_eq!(
        event.fallback,
        missing_summary.then_some(CheckpointIneligibility::IncompleteSummary)
    );
    let (root, leaves) = checkpoint_rows(&store, 1).await;
    let final_sidecars = sidecars(&root);
    let reused = inherited.intersection(&final_sidecars).count() as u64;
    assert_eq!(
        reused,
        if missing_summary {
            0
        } else {
            inherited.len() as u64
        }
    );
    assert_eq!(event.mode, CheckpointWriteMode::V2ReusingEligibleSidecars);
    assert_eq!(event.version, 1);
    let CheckpointWriteOutcome::Written { stats } = event.outcome else {
        panic!("expected a written checkpoint");
    };
    assert_eq!(stats.num_reused_sidecars, reused);
    assert_eq!(stats.num_sidecars, final_sidecars.len() as u64);
    assert_eq!(stats.num_add_files, 2);
    assert_eq!(
        stats.num_remove_files,
        if inherited_removes { 2 } else { 0 }
    );
    assert_eq!(stats.num_actions, (root.len() + leaves.len()) as u64);
    assert_eq!(event.processing_stats.num_actions_from_log_tail, 2);
    // Fallback reads the root during preflight, then reads it and its sidecars again.
    assert_eq!(
        event.processing_stats.num_actions_from_checkpoint,
        if missing_summary {
            2 * root_rows + sidecar_rows
        } else {
            root_rows
        }
    );
    assert_eq!(
        event.output_stats.num_sidecars_written,
        if missing_summary {
            final_sidecars.len() as u64
        } else {
            0
        }
    );
    assert_hint_counts(&store, 1).await;
    Ok(())
}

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
    let guarded = guarded_engine(store.clone(), &inherited)?;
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
