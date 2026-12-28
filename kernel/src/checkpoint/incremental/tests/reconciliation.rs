use super::*;

#[tokio::test]
async fn successive_compactions_preserve_an_unversioned_tombstone() -> crate::Result<()> {
    // GIVEN: A legacy tombstone without a row commit version.
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let original = crate::utils::current_time_ms()? - 3_600_000;
    let remove = |path: &str, timestamp, origin| {
        Action::Remove(crate::actions::Remove {
            path: path.into(),
            deletion_timestamp: Some(timestamp),
            default_row_commit_version: origin,
            data_change: false,
            ..Default::default()
        })
    };
    write_actions_to_store(
        &store,
        vec![
            create_metadata_action(),
            create_v2_checkpoint_protocol_action(),
            create_add_action("A"),
            remove("old", original, None),
        ],
        0,
    )
    .await?;
    Snapshot::builder_for("memory:///")
        .build(&engine)?
        .checkpoint(&engine, &sidecar_spec(CheckpointMode::Full, Some(1)))?;
    let (mut previous_root, _) = checkpoint_rows(&store, 0).await;
    let mut expected = vec![("old".to_owned(), Some(original))];
    // WHEN: Two successive compactions remove only files added after their respective bases.
    for (generation, path) in ["tail-1", "tail-2"].into_iter().enumerate() {
        let timestamp = original + generation as i64 + 1;
        let version = 2 * (generation as u64 + 1);
        write_commit_to_store(&store, vec![create_add_action(path)], version - 1).await?;
        write_commit_to_store(
            &store,
            vec![
                remove(path, timestamp, Some(version as i64 - 1)),
                commit_info(Some("OPTIMIZE")),
            ],
            version,
        )
        .await?;
        let inherited = sidecars(&previous_root);
        let target = Snapshot::builder_for("memory:///").build(&engine)?;
        let result = target.checkpoint(
            &guarded_engine(store.clone(), &inherited),
            &sidecar_spec(CheckpointMode::PreferIncremental, Some(1)),
        )?;

        // THEN: Each checkpoint retains every earlier sidecar and adds exactly one Remove.
        let stats = result.report.completed.unwrap();
        let (root, leaves) = checkpoint_rows(&store, version).await;
        assert!(inherited.is_subset(&sidecars(&root)));
        assert_eq!(stats.num_reused_sidecars, inherited.len() as u64);
        assert_eq!(sidecars(&root).len(), inherited.len() + 1);
        expected.push((path.to_owned(), Some(timestamp)));
        expected.sort_unstable();
        let mut actual: Vec<_> = leaves
            .iter()
            .filter_map(|row| {
                row["remove"]["path"]
                    .as_str()
                    .map(|path| (path.to_owned(), row["remove"]["deletionTimestamp"].as_i64()))
            })
            .collect();
        actual.sort_unstable();
        assert_eq!(actual, expected);
        assert_eq!(active_paths(&leaves), ["A"]);
        let old = leaves
            .iter()
            .find(|row| row["remove"]["path"] == "old")
            .unwrap();
        assert!(old["remove"]["defaultRowCommitVersion"].is_null());
        let tags = &root
            .iter()
            .find_map(|row| row.get("checkpointMetadata"))
            .unwrap()["tags"];
        assert_eq!(tags["numOfAddFiles"], "1");
        assert_eq!(tags["sidecarNumActions"], (1 + expected.len()).to_string());
        assert_eq!(stats.num_remove_files, expected.len() as u64);
        assert_eq!(stats.num_actions, (root.len() + leaves.len()) as u64);
        assert_hint_counts(&store, version).await;
        previous_root = root;
    }
    Ok(())
}

#[tokio::test]
async fn tail_compaction_matches_full_checkpoint() -> crate::Result<()> {
    let Action::Metadata(metadata) = create_metadata_action() else {
        panic!("expected metadata");
    };
    let mut results = Vec::new();
    for incremental in [false, true] {
        let (store, _) = new_in_memory_store();
        let engine = SyncEngine::new_with_store(store.clone());
        write_commit_to_store(
            &store,
            vec![
                Action::Metadata(metadata.clone()),
                create_v2_checkpoint_protocol_action(),
                create_add_action("A"),
                create_remove_action("old"),
                txn(0),
            ],
            0,
        )
        .await?;
        Snapshot::builder_for("memory:///")
            .build(&engine)?
            .checkpoint(&engine, &sidecar_spec(CheckpointMode::Full, None))?;
        let (base, _) = checkpoint_rows(&store, 0).await;
        write_commit_to_store(&store, vec![create_add_action("D"), txn(1)], 1).await?;
        let remove = Action::Remove(Remove {
            path: "D".into(),
            data_change: false,
            deletion_timestamp: Some(i64::MAX),
            default_row_commit_version: Some(1),
            ..Default::default()
        });
        let replacement = Action::Add(Add {
            path: "E".into(),
            data_change: false,
            ..Default::default()
        });
        write_commit_to_store(
            &store,
            vec![remove, replacement, txn(2), commit_info(Some("OPTIMIZE"))],
            2,
        )
        .await?;
        let target = Snapshot::builder_for("memory:///").build(&engine)?;
        if incremental {
            let guard = guarded_engine(store.clone(), &sidecars(&base));
            let result = target.checkpoint(
                &guard,
                &sidecar_spec(CheckpointMode::PreferIncremental, None),
            )?;
            let stats = result.report.completed.unwrap();
            assert_eq!(stats.num_reused_sidecars, 1);
            assert_eq!((stats.num_add_files, stats.num_remove_files), (2, 2));
        } else {
            let outcome = target
                .checkpoint(&engine, &sidecar_spec(CheckpointMode::Full, None))?
                .outcome;
            assert_eq!(outcome, CheckpointOutcome::Written);
        }
        assert_hint_counts(&store, 2).await;
        let (root, mut actions) = checkpoint_rows(&store, 2).await;
        actions.extend(
            root.into_iter()
                .filter(|row| row["sidecar"].is_null() && row["checkpointMetadata"].is_null()),
        );
        actions.sort_by_cached_key(Value::to_string);
        results.push(actions);
    }
    assert_eq!(results[0], results[1]);
    Ok(())
}

#[rstest]
#[tokio::test]
async fn expired_inherited_removes_are_retained_only_on_reuse(
    #[values(false, true)] incremental: bool,
) -> crate::Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let timestamp = crate::utils::current_time_ms()? - 3_600_000;
    write_commit_to_store(
        &store,
        vec![
            create_metadata_action(),
            create_v2_checkpoint_protocol_action(),
            create_add_action("A"),
            Action::Remove(Remove {
                path: "old".into(),
                deletion_timestamp: Some(timestamp),
                ..Default::default()
            }),
        ],
        0,
    )
    .await?;
    Snapshot::builder_for("memory:///")
        .build(&engine)?
        .checkpoint(&engine, &sidecar_spec(CheckpointMode::Full, None))?;
    let (base, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&base);
    let metadata = create_metadata_action_with_config(HashMap::from([
        ("delta.enableRowTracking".into(), "true".into()),
        ("delta.checkpointPolicy".into(), "v2".into()),
        (
            "delta.deletedFileRetentionDuration".into(),
            "interval 1 minute".into(),
        ),
    ]));
    write_commit_to_store(&store, vec![metadata, create_add_action("B")], 1).await?;
    let snapshot = Snapshot::builder_for("memory:///").build(&engine)?;
    let guarded = guarded_engine(store.clone(), &inherited);
    if incremental {
        let result = snapshot.checkpoint(
            &guarded,
            &sidecar_spec(CheckpointMode::PreferIncremental, None),
        )?;
        let stats = result.report.completed.unwrap();
        assert_eq!(stats.num_remove_files, 1);
        assert_eq!(stats.num_add_files, 2);
    } else {
        snapshot.checkpoint(&engine, &sidecar_spec(CheckpointMode::Full, None))?;
    }
    let (root, leaves) = checkpoint_rows(&store, 1).await;
    assert_eq!(inherited.is_subset(&sidecars(&root)), incremental);
    let removes: Vec<_> = leaves.iter().filter_map(|row| row.get("remove")).collect();
    assert_eq!(removes.len(), usize::from(incremental));
    if incremental {
        assert_eq!(removes[0]["deletionTimestamp"], timestamp);
    }
    let fresh = Snapshot::builder_for("memory:///").build(&engine)?;
    let info = fresh
        .reader()
        .get_checkpoint_info(&guarded.without_plan_executor())?
        .unwrap();
    assert_eq!(info.num_remove_files(), Some(u64::from(incremental)));
    assert_eq!(info.num_add_files(), Some(2));
    assert_hint_counts(&store, 1).await;
    Ok(())
}

#[rstest]
#[tokio::test]
async fn inherited_remove_and_live_add_with_different_dvs_keep_both_identities(
    #[values(false, true)] reuse: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let dv = |id| {
        serde_json::from_value(json!({
            "storageType": "i", "pathOrInlineDv": id, "sizeInBytes": 1, "cardinality": 1,
        }))
        .unwrap()
    };
    write_commit_to_store(
        &store,
        vec![
            create_metadata_action(),
            Action::Protocol(crate::actions::Protocol::try_new_modern(
                ["v2Checkpoint", "deletionVectors"],
                [
                    "v2Checkpoint",
                    "deletionVectors",
                    "domainMetadata",
                    "rowTracking",
                ],
            )?),
            Action::Add(Add {
                path: "same-path".into(),
                deletion_vector: Some(dv("new-dv")),
                ..Default::default()
            }),
            Action::Remove(crate::actions::Remove {
                path: "same-path".into(),
                deletion_vector: Some(dv("old-dv")),
                deletion_timestamp: Some(i64::MAX),
                ..Default::default()
            }),
        ],
        0,
    )
    .await?;
    Snapshot::builder_for("memory:///")
        .build(&engine)?
        .checkpoint(&engine, &sidecar_spec(CheckpointMode::Full, Some(1)))?;
    let (base_root, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&base_root);
    write_commit_to_store(&store, vec![txn(1)], 1).await?;
    let target = latest_with_crc(&store, 1).await?;
    if reuse {
        target.checkpoint(
            &guarded_engine(store.clone(), &inherited),
            &sidecar_spec(CheckpointMode::PreferIncremental, Some(1)),
        )?;
    } else {
        target.checkpoint(&engine, &sidecar_spec(CheckpointMode::Full, Some(1)))?;
    }
    let (root, leaves) = checkpoint_rows(&store, 1).await;
    assert_eq!(inherited.is_subset(&sidecars(&root)), reuse);
    let adds: Vec<_> = leaves.iter().filter_map(|row| row.get("add")).collect();
    let removes: Vec<_> = leaves.iter().filter_map(|row| row.get("remove")).collect();
    assert_eq!(adds.len(), 1);
    assert_eq!(removes.len(), 1);
    assert_eq!(adds[0]["path"], "same-path");
    assert_eq!(removes[0]["path"], "same-path");
    assert_eq!(adds[0]["deletionVector"]["pathOrInlineDv"], "new-dv");
    assert_eq!(removes[0]["deletionVector"]["pathOrInlineDv"], "old-dv");
    assert_eq!(removes[0]["deletionTimestamp"], i64::MAX);
    assert_hint_counts(&store, 1).await;
    Ok(())
}
