use super::*;

fn output_schema(writer: &super::super::CheckpointWriter) -> KernelResult<SchemaRef> {
    let context = &writer.schema_context;
    crate::action_reconciliation::file_metadata::build_checkpoint_transform(
        &context.stats_config,
        &writer.read_schema,
        &context.stats_schema,
        context.partition_schema.as_ref(),
    )
    .map(|(schema, _)| schema)
}

#[tokio::test(flavor = "multi_thread")]
async fn stats_schema_change_falls_back_and_updates_both_snapshot_views() -> crate::Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let add_with_stats = |path: &str, value: i32| {
        Action::Add(Add {
            path: path.into(),
            data_change: true,
            stats: Some(
                json!({
                    "numRecords": 1,
                    "minValues": { "value": value },
                    "maxValues": { "value": value },
                    "nullCount": { "value": 0 },
                })
                .to_string(),
            ),
            ..Default::default()
        })
    };
    write_commit_to_store(
        &store,
        vec![
            create_metadata_action(),
            create_v2_checkpoint_protocol_action(),
            add_with_stats("A", 7),
        ],
        0,
    )
    .await?;
    Snapshot::builder_for("memory:///")
        .build(&engine)?
        .checkpoint(&engine, &sidecar_spec(CheckpointMode::Full, Some(1)))?;
    let (base_root, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&base_root);
    let base = Snapshot::builder_for("memory:///").build(&engine)?;
    let metadata = base
        .table_configuration()
        .metadata()
        .clone()
        .with_configuration_entry("delta.checkpoint.writeStatsAsStruct", "true");
    write_commit_to_store(
        &store,
        vec![Action::Metadata(metadata), add_with_stats("B", 11)],
        1,
    )
    .await?;
    let target = Snapshot::builder_for("memory:///").build(&engine)?;
    let expected = output_schema(&target.clone().create_checkpoint_writer(&engine)?)?
        .project(&["add", "remove"])?;
    let state = Arc::new(Mutex::new(TailReadAndSidecarWrites::default()));
    let tracked = DelegatingEngine::new(Arc::new(SyncEngine::new_with_store(store.clone())))
        .with_parquet_handler(Arc::new(TrackSidecarWrites {
            inner: engine.parquet_handler(),
            state: state.clone(),
        }));
    let result = target.checkpoint(
        &tracked,
        &sidecar_spec(CheckpointMode::PreferIncremental, Some(1)),
    )?;
    assert_eq!(
        result.report.fallback,
        Some(CheckpointIneligibility::SchemaMismatch)
    );
    assert_eq!(result.report.completed.unwrap().num_reused_sidecars, 0);
    let (root, leaves) = checkpoint_rows(&store, 1).await;
    assert!(inherited.is_disjoint(&sidecars(&root)));
    let mut paths: Vec<_> = leaves
        .iter()
        .filter_map(|row| row["add"]["path"].as_str())
        .collect();
    paths.sort_unstable();
    assert_eq!(paths, ["A", "B"]);
    for (path, value) in [("A", 7), ("B", 11)] {
        let add = &leaves
            .iter()
            .find(|row| row["add"]["path"] == path)
            .unwrap()["add"];
        assert_eq!(add["stats_parsed"]["numRecords"], 1);
        assert_eq!(add["stats_parsed"]["minValues"]["value"], value);
        assert_eq!(add["stats_parsed"]["maxValues"]["value"], value);
        assert_eq!(add["stats_parsed"]["nullCount"]["value"], 0);
    }
    let observed = state.lock().unwrap().clone();
    let references = sidecars(&root);
    assert_eq!(observed.written_sidecars.len(), 2);
    for location in observed.written_sidecars {
        let location = Url::parse(&location).unwrap();
        assert!(references.contains(location.path().rsplit('/').next().unwrap()));
    }
    let fresh = Snapshot::builder_for("memory:///").build(&engine)?;
    for view in [&result.snapshot, &fresh] {
        assert_eq!(view.log_segment().checkpoint_version, Some(1));
        assert!(view.log_segment().listed.ascending_commit_files.is_empty());
        let info = view.reader().get_checkpoint_info(&engine)?.unwrap();
        assert_eq!(info.leaf_schema(), &expected);
        assert_eq!(info.num_add_files(), Some(2));
    }
    assert_hint_counts(&store, 1).await;
    Ok(())
}
