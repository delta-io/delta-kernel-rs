use super::*;

#[rstest]
#[case::append(vec![create_add_action("D")], true, false, vec!["A", "B", "D"], vec![])]
#[case::inherited_remove(
    vec![create_remove_action("A"), create_add_action("D")],
    false,
    false,
    vec!["B", "D"],
    vec![("A", Some(i64::MAX))]
)]
#[case::expired_inherited_remove(
    vec![Action::Remove(crate::actions::Remove {
        path: "A".into(), deletion_timestamp: Some(0), ..Default::default()
    })], false, false, vec!["B"], vec![]
)]
#[case::metadata_readd(
    vec![stats_only_add_a()],
    false,
    false,
    vec!["A", "B"],
    vec![]
)]
#[case::inherited_tombstone_readd(
    vec![Action::Add(Add {
        path: "old".into(), default_row_commit_version: Some(0), ..Default::default()
    }), commit_info(Some("RESTORE"))],
    false,
    true,
    vec!["A", "B", "old"],
    vec![]
)]
#[case::protocol_with_fresh_add(
    vec![create_v2_checkpoint_protocol_action(), create_add_action("D")],
    false, false, vec!["A", "B", "D"], vec![]
)]
#[case::metadata_change(vec![create_metadata_action()], true, false, vec!["A", "B"], vec![])]
#[case::txn_only(vec![txn(1)], true, false, vec!["A", "B"], vec![])]
#[case::base_tombstone(
    vec![txn(1)], true, true, vec!["A", "B"], vec![("old", Some(i64::MAX))]
)]
#[tokio::test]
async fn all_or_nothing_reuses_only_unchanged_base(
    #[case] tail: Vec<Action>,
    #[case] expect_reuse: bool,
    #[case] base_tombstone: bool,
    #[case] expected_active: Vec<&str>,
    #[case] expected_removed: Vec<(&str, Option<i64>)>,
) -> Result<(), Box<dyn std::error::Error>> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let mut base_actions = vec![
        create_metadata_action(),
        create_v2_checkpoint_protocol_action(),
        create_add_action("A"),
        create_add_action("B"),
    ];
    if base_tombstone {
        base_actions.push(create_remove_action("old"));
    }
    write_commit_to_store(&store, base_actions, 0).await?;
    let base = Snapshot::builder_for("memory:///").build(&engine)?;
    base.checkpoint(&engine, &sidecar_spec(CheckpointMode::Full, Some(1)))?;
    let (root, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&root);
    write_commit_to_store(&store, tail, 1).await?;
    let target = latest_with_crc(&store, expected_active.len()).await?;
    let guarded = guarded_engine(store.clone(), &inherited)?;
    let writer: &dyn Engine = if expect_reuse { &guarded } else { &engine };
    target.checkpoint(
        writer,
        &sidecar_spec(CheckpointMode::PreferIncremental, Some(1)),
    )?;
    let (root, leaves) = checkpoint_rows(&store, 1).await;
    let reused = inherited.intersection(&sidecars(&root)).count();
    assert_eq!(reused, if expect_reuse { inherited.len() } else { 0 });
    assert_eq!(active_paths(&leaves), expected_active);
    let mut removed: Vec<_> = leaves
        .iter()
        .filter_map(|row| {
            row["remove"]["path"]
                .as_str()
                .map(|path| (path, row["remove"]["deletionTimestamp"].as_i64()))
        })
        .collect();
    removed.sort_unstable();
    assert_eq!(removed, expected_removed);
    assert_hint_counts(&store, 1).await;
    let fresh = Snapshot::builder_for("memory:///").build(&engine)?;
    assert_eq!(fresh.log_segment().checkpoint_version, Some(1));
    Ok(())
}

#[rstest]
#[tokio::test]
async fn successive_compactions_merge_inherited_and_tail_remove_summaries(
    #[values(false, true)] tail_is_older: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let original = crate::utils::current_time_ms()? - 3_600_000;
    let first = if tail_is_older {
        original - 20
    } else {
        original + 20
    };
    let remove = |path: &str, timestamp, origin| {
        Action::Remove(crate::actions::Remove {
            path: path.into(),
            deletion_timestamp: Some(timestamp),
            default_row_commit_version: Some(origin),
            data_change: false,
            ..Default::default()
        })
    };
    let mut actions = vec![
        create_metadata_action(),
        create_v2_checkpoint_protocol_action(),
        remove("old", original, 0),
    ];
    actions.extend(["A", "B", "C", "D"].map(create_add_action));
    write_commit_to_store(&store, actions, 0).await?;
    Snapshot::builder_for("memory:///")
        .build(&engine)?
        .checkpoint(&engine, &sidecar_spec(CheckpointMode::Full, Some(1)))?;
    let (mut previous_root, _) = checkpoint_rows(&store, 0).await;
    let mut expected = vec![("old".to_owned(), Some(original))];
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    for (generation, (path, timestamp)) in [("tail-1", first), ("tail-2", original - 30)]
        .into_iter()
        .enumerate()
    {
        let version = 2 * (generation as u64 + 1);
        write_commit_to_store(&store, vec![create_add_action(path)], version - 1).await?;
        write_commit_to_store(
            &store,
            vec![
                remove(path, timestamp, version as i64 - 1),
                commit_info(Some("OPTIMIZE")),
            ],
            version,
        )
        .await?;
        let inherited = sidecars(&previous_root);
        let target = latest_with_crc(&store, 4).await?;
        target.checkpoint(
            &guarded_engine(store.clone(), &inherited)?,
            &sidecar_spec(CheckpointMode::PreferIncremental, Some(1)),
        )?;
        let events: Vec<_> = reporter
            .events()
            .into_iter()
            .filter_map(|event| match event {
                MetricEvent::CheckpointWriteSuccess(event) if event.version == version => {
                    Some(event)
                }
                _ => None,
            })
            .collect();
        let [event] = events.as_slice() else {
            panic!("expected one checkpoint success for version {version}, got {events:?}");
        };
        let CheckpointWriteOutcome::Written { stats } = &event.outcome else {
            panic!("expected a written checkpoint");
        };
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
        let mut adds: Vec<_> = leaves
            .iter()
            .filter_map(|row| row["add"]["path"].as_str())
            .collect();
        adds.sort_unstable();
        assert_eq!(adds, ["A", "B", "C", "D"]);
        let tags = &root
            .iter()
            .find_map(|row| row.get("checkpointMetadata"))
            .unwrap()["tags"];
        assert_eq!(tags["numOfAddFiles"], "4");
        assert_eq!(tags["sidecarNumActions"], (4 + expected.len()).to_string());
        assert_eq!(stats.num_remove_files, expected.len() as u64);
        assert_eq!(stats.num_actions, (root.len() + leaves.len()) as u64);
        assert_hint_counts(&store, version).await;
        previous_root = root;
    }
    Ok(())
}

#[tokio::test]
async fn unrelated_appends_reuse_unversioned_tombstones() -> crate::Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let original_timestamp = crate::utils::current_time_ms()? - 3_600_000;
    let actions = vec![
        create_metadata_action(),
        create_v2_checkpoint_protocol_action(),
        Action::Remove(Remove {
            path: "old".into(),
            deletion_timestamp: Some(original_timestamp),
            ..Default::default()
        }),
    ];
    write_actions_to_store(&store, actions, 0).await?;
    Snapshot::builder_for("memory:///")
        .build(&engine)?
        .checkpoint(&engine, &sidecar_spec(CheckpointMode::Full, Some(1)))?;
    let (mut previous_root, _) = checkpoint_rows(&store, 0).await;
    for (version, path) in [(1, "A"), (2, "B")] {
        let previous = sidecars(&previous_root);
        write_commit_to_store(&store, vec![create_add_action(path)], version).await?;
        let target = Snapshot::builder_for("memory:///").build(&engine)?;
        let result = target.checkpoint(
            &guarded_engine(store.clone(), &previous)?,
            &sidecar_spec(CheckpointMode::PreferIncremental, None),
        )?;
        let stats = result.report.completed.unwrap();
        assert_eq!(stats.num_reused_sidecars, previous.len() as u64);
        assert_eq!(stats.num_add_files, version);
        assert_eq!(stats.num_remove_files, 1);
        let (root, leaves) = checkpoint_rows(&store, version).await;
        assert!(previous.is_subset(&sidecars(&root)));
        let removed: Vec<_> = leaves.iter().filter_map(|row| row.get("remove")).collect();
        assert_eq!(removed.len(), 1);
        assert_eq!(removed[0]["path"], "old");
        assert_eq!(removed[0]["deletionTimestamp"], original_timestamp);
        assert!(removed[0]["defaultRowCommitVersion"].is_null());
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
            let guard = guarded_engine(store.clone(), &sidecars(&base))?;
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
    let guarded = guarded_engine(store.clone(), &inherited)?;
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
            &guarded_engine(store.clone(), &inherited)?,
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
