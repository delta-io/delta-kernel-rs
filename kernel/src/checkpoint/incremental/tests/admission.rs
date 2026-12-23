use super::*;

#[tokio::test]
async fn blind_append_with_row_tracking_supported_but_disabled_falls_back() -> crate::Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let metadata = create_metadata_action_with_config(HashMap::from([
        ("delta.enableRowTracking".into(), "false".into()),
        ("delta.checkpointPolicy".into(), "v2".into()),
    ]));
    write_commit_to_store(
        &store,
        vec![
            metadata,
            create_v2_checkpoint_protocol_action(),
            create_add_action("A"),
        ],
        0,
    )
    .await?;
    Snapshot::builder_for("memory:///")
        .build(&engine)?
        .checkpoint(&engine, &sidecar_spec(CheckpointMode::Full, Some(1)))?;
    let (base, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&base);
    assert_eq!(inherited.len(), 1);

    // Even a fresh file version and an explicit blind append cannot replace enablement.
    let append = CommitInfo::new(1, None, Some("WRITE".into()), None, true);
    write_commit_to_store(
        &store,
        vec![Action::CommitInfo(append), create_add_action("B")],
        1,
    )
    .await?;
    let result = latest_with_crc(&store, 2).await?.checkpoint(
        &engine,
        &sidecar_spec(CheckpointMode::PreferIncremental, None),
    )?;
    assert_eq!(result.outcome, CheckpointOutcome::Written);
    assert_eq!(
        result.report.fallback,
        Some(CheckpointIneligibility::RowTracking)
    );
    let stats = result.report.completed.unwrap();
    assert_eq!(stats.num_add_files, 2);
    assert_eq!(stats.num_reused_sidecars, 0);
    let (root, _) = checkpoint_rows(&store, 1).await;
    assert!(inherited.is_disjoint(&sidecars(&root)));
    Ok(())
}

#[rstest]
#[case::unknown_policy("other")]
#[case::v2_without_support("v2")]
#[tokio::test(flavor = "multi_thread")]
async fn policy_cannot_grant_v2_support(#[case] policy: &str) -> crate::Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let metadata = create_metadata_action_with_config(HashMap::from([(
        "delta.checkpointPolicy".into(),
        policy.into(),
    )]));
    let protocol = Action::Protocol(Protocol::try_new_legacy(1, 2)?);
    write_commit_to_store(&store, vec![metadata, protocol], 0).await?;
    let snapshot = Snapshot::builder_for("memory:///").build(&engine)?;
    let result = snapshot.checkpoint(
        &engine,
        &sidecar_spec(CheckpointMode::PreferIncremental, None),
    )?;
    assert_eq!(result.outcome, CheckpointOutcome::Written);
    assert_eq!(
        result.report.completed_mode(),
        Some(CheckpointWriteMode::V1)
    );
    assert_eq!(result.report.fallback, None);
    assert_eq!(result.report.output.num_sidecars_written, 0);
    Ok(())
}

#[tokio::test]
async fn duplicate_checkpoint_skips_all_io_for_every_request() -> crate::Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_base_checkpoint(&store, &engine, &["A"]).await?;
    let snapshot = Snapshot::builder_for("memory:///").build(&engine)?;
    let engine = crate::engine::CountingEngine::new_no_io(Arc::new(SyncEngine::new()));
    for mode in [
        CheckpointMode::Full,
        CheckpointMode::IncrementalOnly,
        CheckpointMode::PreferIncremental,
    ] {
        let result = snapshot.checkpoint(&engine, &sidecar_spec(mode, Some(1)))?;
        assert_eq!(result.outcome, CheckpointOutcome::AlreadyExists);
        assert!(Arc::ptr_eq(&result.snapshot, &snapshot));
        assert_eq!(result.report.format, None);
        assert_eq!(result.report.completed_mode(), None);
        assert!(result.report.completed.is_none());
        assert!(result.report.fallback.is_none());
        assert_eq!(result.report.processing, Default::default());
        assert_eq!(result.report.output, Default::default());
    }
    Ok(())
}

#[tokio::test]
async fn unrelated_tail_protocol_upgrade_forces_full_checkpoint() -> crate::Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_base_checkpoint(&store, &engine, &["A"]).await?;
    let (base, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&base);
    assert_eq!(inherited.len(), 1);

    // Adding support for appendOnly leaves Row Tracking enabled.
    let protocol = Protocol::try_new_modern(
        ["v2Checkpoint"],
        [
            "v2Checkpoint",
            "domainMetadata",
            "rowTracking",
            "appendOnly",
        ],
    )?;
    write_commit_to_store(&store, vec![Action::Protocol(protocol)], 1).await?;
    write_commit_to_store(&store, vec![create_add_action("B")], 2).await?;
    let result = latest_with_crc(&store, 2).await?.checkpoint(
        &engine,
        &sidecar_spec(CheckpointMode::PreferIncremental, None),
    )?;
    assert_eq!(result.outcome, CheckpointOutcome::Written);
    assert_eq!(
        result.report.fallback,
        Some(CheckpointIneligibility::IncompatibleBase)
    );
    let stats = result.report.completed.unwrap();
    assert_eq!(stats.num_add_files, 2);
    assert_eq!(stats.num_reused_sidecars, 0);
    let (root, _) = checkpoint_rows(&store, 2).await;
    assert!(inherited.is_disjoint(&sidecars(&root)));
    assert_hint_counts(&store, 2).await;
    Ok(())
}

#[tokio::test]
async fn restore_repeating_protocol_blocks_reuse_of_legacy_tombstone() -> crate::Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_actions_to_store(
        &store,
        vec![
            create_metadata_action(),
            create_v2_checkpoint_protocol_action(),
            Action::Remove(Remove {
                path: "old".into(),
                deletion_timestamp: Some(i64::MAX),
                ..Default::default()
            }),
        ],
        0,
    )
    .await?;
    Snapshot::builder_for("memory:///")
        .build(&engine)?
        .checkpoint(&engine, &sidecar_spec(CheckpointMode::Full, None))?;
    // The restored Add gets the current version. Only the repeated protocol disqualifies it.
    write_commit_to_store(
        &store,
        vec![
            commit_info(Some("RESTORE")),
            create_add_action("old"),
            create_v2_checkpoint_protocol_action(),
        ],
        1,
    )
    .await?;
    let snapshot = Snapshot::builder_for("memory:///").build(&engine)?;
    let result = snapshot.checkpoint(
        &engine,
        &sidecar_spec(CheckpointMode::PreferIncremental, None),
    )?;
    assert_eq!(result.outcome, CheckpointOutcome::Written);
    assert_eq!(result.report.selected_tail_actions, Some(2));
    assert_eq!(result.report.output.num_sidecars_written, 1);
    assert_eq!(
        result.report.fallback,
        Some(CheckpointIneligibility::ProtocolChange)
    );
    let stats = result.report.completed.unwrap();
    assert_eq!(
        (
            stats.num_add_files,
            stats.num_remove_files,
            stats.num_reused_sidecars
        ),
        (1, 0, 0)
    );
    let (_, leaves) = checkpoint_rows(&store, 1).await;
    assert_eq!(leaves.len(), 1);
    assert_eq!(leaves[0]["add"]["path"], "old");
    assert_eq!(leaves[0]["add"]["defaultRowCommitVersion"], 1);
    assert_hint_counts(&store, 1).await;
    Ok(())
}

#[rstest]
#[case::backfill(false, CheckpointIneligibility::MetadataTransition)]
#[case::protocol(true, CheckpointIneligibility::IncompatibleBase)]
#[tokio::test]
async fn target_tracking_cannot_prove_base_tracking(
    #[case] change_protocol: bool,
    #[case] reason: CheckpointIneligibility,
) -> crate::Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_base_checkpoint(&store, &engine, &["A"]).await?;
    let (mut base, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&base);
    let original = Snapshot::builder_for("memory:///").build(&engine)?;
    let updated = Action::Metadata(original.table_configuration().metadata().clone());
    write_commit_to_store(&store, vec![updated, create_add_action("A")], 1).await?;
    let latest = Snapshot::builder_for("memory:///").build(&engine)?;
    write_crc_to_store(&store, &latest, 1).await?;
    if change_protocol {
        base.iter_mut()
            .find_map(|row| row.get_mut("protocol"))
            .unwrap()["writerFeatures"] = json!(["v2Checkpoint", "domainMetadata"]);
    } else {
        base.iter_mut()
            .find_map(|row| row.get_mut("metaData"))
            .unwrap()["configuration"]["delta.enableRowTracking"] = json!("false");
    }
    replace_base_root_with_json(&store, &base).await;
    let target = Snapshot::builder_for("memory:///").build(&engine)?;
    let result = target.checkpoint(
        &engine,
        &sidecar_spec(CheckpointMode::PreferIncremental, None),
    )?;
    assert_eq!(result.outcome, CheckpointOutcome::Written);
    assert_eq!(result.report.fallback, Some(reason));
    assert_eq!(result.report.completed.unwrap().num_reused_sidecars, 0);
    let (root, _) = checkpoint_rows(&store, 1).await;
    assert!(inherited.is_disjoint(&sidecars(&root)));
    Ok(())
}

#[rstest]
#[case::default_expires(30, None, false)]
#[case::extended_reuses(30, Some(36), true)]
#[case::shorter_expires(2, Some(1), false)]
#[case::capped_reuses(41, Some(100), true)]
#[case::capped_expires(43, Some(100), false)]
#[case::zero_rejected(0, Some(0), false)]
#[tokio::test]
async fn configured_sidecar_age_controls_reuse(
    #[case] age_hours: i64,
    #[case] requested_hours: Option<u64>,
    #[case] eligible: bool,
    #[values(
        CheckpointMode::Full,
        CheckpointMode::PreferIncremental,
        CheckpointMode::IncrementalOnly
    )]
    mode: CheckpointMode,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: A base with known sidecar ages and a tail with no inherited-file updates.
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_base_checkpoint(&store, &engine, &["A"]).await?;
    let (mut root, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&root);
    let original_time = crate::utils::current_time_ms()? - age_hours * 3_600_000;
    for row in &mut root {
        if row["sidecar"].is_object() {
            row["sidecar"]["modificationTime"] = json!(original_time);
        }
    }
    replace_base_root_with_json(&store, &root).await;
    write_commit_to_store(&store, vec![txn(1)], 1).await?;
    let target = latest_with_crc(&store, 1).await?;
    let guarded = guarded_engine(store.clone(), &inherited)?;
    let write_engine: &dyn Engine =
        if mode != CheckpointMode::Full && (eligible || mode == CheckpointMode::IncrementalOnly) {
            &guarded
        } else {
            &engine
        };
    let mut options = V2CheckpointOptions::with_sidecars(NonZeroUsize::new(1));
    options.mode = mode;
    options.sidecars.as_mut().unwrap().max_sidecar_age =
        requested_hours.map(|hours| Duration::from_secs(hours * 3600));

    // WHEN: The connector supplies its maximum age with the selected construction mode.
    let result = target.checkpoint(
        write_engine,
        &crate::checkpoint::CheckpointSpec::UseCheckpointPolicy(options),
    );

    // THEN: Full ignores the option, strict skips expired bases, and preferred falls back.
    if requested_hours == Some(0) && mode != CheckpointMode::Full {
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("max_sidecar_age must be positive")
        );
        return Ok(());
    }
    let result = result?;
    if !eligible && mode == CheckpointMode::IncrementalOnly {
        assert_eq!(
            result.outcome,
            CheckpointOutcome::Skipped(CheckpointIneligibility::SidecarAge)
        );
        return Ok(());
    }
    assert_eq!(result.outcome, CheckpointOutcome::Written);
    let reused = eligible && mode != CheckpointMode::Full;
    assert_eq!(
        result.report.completed.unwrap().num_reused_sidecars,
        u64::from(reused)
    );
    if !eligible && mode == CheckpointMode::PreferIncremental {
        assert_eq!(
            result.report.fallback,
            Some(CheckpointIneligibility::SidecarAge)
        );
    }
    assert_hint_counts(&store, 1).await;
    Ok(())
}

#[rstest]
#[case::inside_window(Some(86_401_001), true)]
#[case::at_expiry(Some(86_401_000), false)]
#[case::missing(None, false)]
#[case::zero(Some(0), false)]
#[case::negative(Some(-1), false)]
#[case::future(Some(172_801_001), false)]
#[tokio::test]
async fn base_gate_uses_original_sidecar_timestamps_without_sidecar_reads(
    #[case] modification_time: Option<i64>,
    #[case] eligible: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_base_checkpoint(&store, &engine, &["A"]).await?;
    let (mut root, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&root);
    for row in &mut root {
        if row["sidecar"].is_object() {
            row["sidecar"]["modificationTime"] = json!(modification_time);
        }
    }
    replace_base_root_with_json(&store, &root).await;
    write_commit_to_store(&store, vec![txn(1)], 1).await?;
    let writer = latest_with_crc(&store, 1)
        .await?
        .create_checkpoint_writer(&engine)?;
    let guarded = guarded_engine(store, &inherited)?;
    let reusable = writer.read_reusable_base(
        &guarded,
        &super::super::CheckpointMetrics::disabled(),
        || Ok(172_801_000),
        SIDECAR_REUSE_WINDOW_MS,
    );
    if modification_time.is_none() {
        // The protocol requires this field; malformed sidecar actions fail decoding.
        assert!(
            reusable
                .err()
                .expect("missing sidecar timestamp must fail decoding")
                .to_string()
                .contains("modificationTime")
        );
    } else {
        assert_eq!(reusable?.is_ok(), eligible);
    }
    Ok(())
}

#[rstest]
#[tokio::test]
async fn nested_reuse_preserves_sidecar_age(
    #[values(false, true)] long_retention: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_base_checkpoint(&store, &engine, &["A"]).await?;
    let (mut root, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&root);
    let original_time = crate::utils::current_time_ms()? - 23 * 60 * 60 * 1_000;
    for row in &mut root {
        if row["sidecar"].is_object() {
            row["sidecar"]["modificationTime"] = json!(original_time);
        }
        if long_retention && row["metaData"].is_object() {
            let config = &mut row["metaData"]["configuration"];
            config["delta.checkpointRetentionDuration"] = json!("interval 7 days");
            config["delta.logRetentionDuration"] = json!("interval 30 days");
        }
    }
    replace_base_root_with_json(&store, &root).await;
    write_commit_to_store(&store, vec![txn(1)], 1).await?;
    let guarded = guarded_engine(store.clone(), &inherited)?;
    latest_with_crc(&store, 1).await?.checkpoint(
        &guarded,
        &sidecar_spec(CheckpointMode::PreferIncremental, Some(1)),
    )?;
    let (root, _) = checkpoint_rows(&store, 1).await;
    assert_eq!(sidecars(&root), inherited);
    assert!(
        root.iter()
            .filter(|row| row["sidecar"].is_object())
            .all(|row| row["sidecar"]["modificationTime"] == original_time)
    );
    write_commit_to_store(&store, vec![txn(2)], 2).await?;
    let writer = latest_with_crc(&store, 1)
        .await?
        .create_checkpoint_writer(&engine)?;
    // Longer cleanup retention must not extend the 24-hour window.
    let result = writer.read_reusable_base(
        &guarded,
        &super::super::CheckpointMetrics::disabled(),
        || Ok(original_time + 24 * 60 * 60 * 1_000),
        SIDECAR_REUSE_WINDOW_MS,
    )?;
    assert!(matches!(result, Err(CheckpointIneligibility::SidecarAge)));
    Ok(())
}

#[derive(Clone, Copy, Debug)]
enum Admission {
    MissingCrc,
    StaleCrc,
    IndeterminateCrc,
    UnrelatedCrcCount,
    ExplicitVersion,
}

#[rstest]
#[case::missing_crc(Admission::MissingCrc, true)]
#[case::stale_crc(Admission::StaleCrc, true)]
#[case::indeterminate_crc(Admission::IndeterminateCrc, true)]
#[case::unrelated_crc_count(Admission::UnrelatedCrcCount, true)]
#[case::explicit_at_latest_version(Admission::ExplicitVersion, false)]
#[tokio::test]
async fn reuse_admission_requires_latest_snapshot_but_not_crc_statistics(
    #[case] admission: Admission,
    #[case] expect_reuse: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_commit_to_store(
        &store,
        vec![
            create_metadata_action(),
            create_v2_checkpoint_protocol_action(),
            create_add_action("A"),
        ],
        0,
    )
    .await?;
    let base = Snapshot::builder_for("memory:///").build(&engine)?;
    base.checkpoint(&engine, &sidecar_spec(CheckpointMode::Full, Some(1)))?;
    if matches!(admission, Admission::StaleCrc | Admission::IndeterminateCrc) {
        write_crc_to_store(&store, &base, 1).await?;
    }
    let mut tail = vec![create_add_action("B")];
    if matches!(admission, Admission::IndeterminateCrc) {
        tail.push(create_add_action("D"));
    }
    write_commit_to_store(&store, tail, 1).await?;
    let target_version = if matches!(admission, Admission::IndeterminateCrc) {
        // Remove.size is optional; CRC replay cannot count its bytes, but reuse can prove locality.
        write_commit_to_store(
            &store,
            vec![Action::Remove(Remove {
                path: "D".into(),
                default_row_commit_version: Some(1),
                deletion_timestamp: Some(i64::MAX),
                ..Default::default()
            })],
            2,
        )
        .await?;
        2
    } else {
        1
    };
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let target = match admission {
        Admission::ExplicitVersion => {
            latest_with_crc(&store, 2).await?;
            let target = Snapshot::builder_for("memory:///")
                .at_version(1)
                .build(&engine)?;
            assert!(!target.is_built_as_latest());
            assert!(target.crc_at_version().unwrap().file_stats().is_some());
            target
        }
        Admission::IndeterminateCrc => {
            let target = Snapshot::builder_for("memory:///")
                .with_incremental_crc_replay(crate::snapshot::IncrementalReplay::Unlimited)
                .build(&engine)?;
            assert!(target.crc_at_version().unwrap().file_stats().is_none());
            target
        }
        Admission::UnrelatedCrcCount => latest_with_crc(&store, 0).await?,
        Admission::MissingCrc | Admission::StaleCrc => {
            let target = Snapshot::builder_for("memory:///").build(&engine)?;
            assert!(target.crc_at_version().is_none());
            assert_eq!(
                target.base_crc().is_some(),
                matches!(admission, Admission::StaleCrc)
            );
            target
        }
    };
    let (base_root, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&base_root);
    let guarded;
    let output_engine: &dyn Engine = if expect_reuse {
        guarded = guarded_engine(store.clone(), &inherited)?;
        &guarded
    } else {
        &engine
    };
    let result = target.checkpoint(
        output_engine,
        &sidecar_spec(CheckpointMode::PreferIncremental, Some(1)),
    )?;
    assert_eq!(
        result.report.fallback,
        matches!(admission, Admission::ExplicitVersion)
            .then_some(CheckpointIneligibility::HistoricalSnapshot)
    );
    let event = single_checkpoint_success(&reporter);
    assert_eq!(event.fallback, result.report.fallback);
    let CheckpointWriteOutcome::Written { stats } = event.outcome else {
        panic!("expected a written checkpoint");
    };
    assert_eq!(
        stats.num_reused_sidecars,
        if expect_reuse {
            inherited.len() as u64
        } else {
            0
        }
    );
    let (root, leaves) = checkpoint_rows(&store, target_version).await;
    assert_eq!(
        inherited.intersection(&sidecars(&root)).count(),
        if expect_reuse { inherited.len() } else { 0 }
    );
    assert_eq!(active_paths(&leaves), ["A", "B"]);
    assert_hint_counts(&store, target_version).await;
    Ok(())
}
