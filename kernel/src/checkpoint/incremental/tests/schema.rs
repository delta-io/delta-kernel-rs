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

#[rstest]
#[case::clustered("clustering", Some(true))]
#[case::collations_default("collations", None)]
#[case::preview_json("collations-preview", Some(false))]
#[case::collations_struct("collations", Some(true))]
#[case::preview_struct("collations-preview", Some(true))]
#[tokio::test]
async fn reuse_preserves_clustering_and_collation_bounds(
    #[case] feature: &str,
    #[case] structured: Option<bool>,
) -> crate::Result<()> {
    use crate::actions::Metadata;
    use crate::schema::{ColumnMetadataKey, DataType, MetadataValue, StructField, schema_ref};

    // GIVEN: a clustered or collated string column outside the normal stats projection.
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let clustered = feature == "clustering";
    let mut field = StructField::not_null("name", DataType::STRING);
    let bounds = json!({"minValues":{"name":"A"}, "maxValues":{"name":"Z"}});
    let mut stats = json!({"numRecords":2, "nullCount":{"name":0}});
    if clustered {
        stats["minValues"] = bounds["minValues"].clone();
        stats["maxValues"] = bounds["maxValues"].clone();
    } else {
        field = field.with_metadata([(
            ColumnMetadataKey::Collations.as_ref(),
            MetadataValue::Other(json!({"name":"ICU.en_US"})),
        )]);
        stats["statsWithCollation"] = json!({"ICU.en_US.72":bounds});
    }
    let mut configuration = HashMap::from([
        ("delta.enableRowTracking".into(), "true".into()),
        ("delta.checkpointPolicy".into(), "v2".into()),
        ("delta.dataSkippingNumIndexedCols".into(), "0".into()),
    ]);
    if let Some(value) = structured {
        configuration.insert(
            "delta.checkpoint.writeStatsAsStruct".into(),
            value.to_string(),
        );
    }
    let metadata = Metadata::try_new(
        None,
        None,
        schema_ref! { (field) },
        vec![],
        0,
        configuration,
    )?;
    let protocol = Protocol::try_new_modern(
        ["v2Checkpoint"],
        ["v2Checkpoint", "domainMetadata", "rowTracking", feature],
    )?;
    let add = |path: &str, id| {
        Action::Add(Add {
            path: path.into(),
            data_change: true,
            base_row_id: Some(id),
            stats: Some(stats.to_string()),
            ..Default::default()
        })
    };
    let mut base = vec![
        Action::Protocol(protocol),
        Action::Metadata(metadata),
        add("A", 0),
    ];
    if clustered {
        base.push(Action::DomainMetadata(DomainMetadata::new(
            "delta.clustering".into(),
            json!({"clusteringColumns":[["name"]]}).to_string(),
        )));
    }
    write_commit_to_store(&store, base, 0).await?;
    Snapshot::builder_for("memory:///")
        .build(&engine)?
        .checkpoint(&engine, &sidecar_spec(CheckpointMode::Full, Some(1)))?;
    let inherited = sidecars(&checkpoint_rows(&store, 0).await.0);
    assert_eq!(inherited.len(), 1);

    // WHEN: append a file with the same stats and forbid inherited I/O on eligible paths.
    write_commit_to_store(&store, vec![add("D", 2)], 1).await?;
    let target = Snapshot::builder_for("memory:///").build(&engine)?;
    let guarded = guarded_engine(store.clone(), &inherited)?;
    let result = target.checkpoint(
        &guarded,
        &sidecar_spec(CheckpointMode::PreferIncremental, Some(1)),
    )?;

    // THEN: both files keep their bounds without opening the inherited sidecar.
    assert_eq!(result.report.fallback, None);
    let (root, rows) = checkpoint_rows(&store, 1).await;
    assert!(inherited.is_subset(&sidecars(&root)));
    assert_eq!(rows.len(), 2);
    for row in rows {
        let add = &row["add"];
        assert_eq!(
            serde_json::from_str::<Value>(add["stats"].as_str().unwrap()).unwrap(),
            stats
        );
        let parsed = &add["stats_parsed"];
        if clustered {
            assert_eq!(parsed["minValues"]["name"], "A");
        } else if structured == Some(true) {
            assert_eq!(parsed["statsWithCollation"]["ICU.en_US.72"], bounds);
        } else {
            assert!(parsed.is_null());
        }
    }
    assert_hint_counts(&store, 1).await;
    Ok(())
}

#[rstest]
#[case::no_tail_add("txn", None)]
#[case::same_version("same", None)]
#[case::different_version("append", Some(CheckpointIneligibility::SchemaMismatch))]
#[case::late_fallback("remove", Some(CheckpointIneligibility::InheritedFile))]
#[case::missing_tag("missing", Some(CheckpointIneligibility::SchemaMismatch))]
#[case::unversioned_id("invalid", Some(CheckpointIneligibility::SchemaSampling))]
#[case::changed_projection("change", Some(CheckpointIneligibility::SchemaMismatch))]
#[tokio::test]
async fn incremental_collation_versions(
    #[case] scenario: &str,
    #[case] fallback: Option<CheckpointIneligibility>,
    #[values(true, false)] write_json: bool,
    #[values(CheckpointMode::PreferIncremental, CheckpointMode::IncrementalOnly)]
    mode: CheckpointMode,
) -> Result<(), Box<dyn std::error::Error>> {
    use crate::actions::Metadata;
    use crate::schema::{ColumnMetadataKey, DataType, MetadataValue, StructField, schema_ref};

    // GIVEN: the base has version 72.1 bounds in a structured field.
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let field = StructField::nullable("name", DataType::STRING).with_metadata([(
        ColumnMetadataKey::Collations.as_ref(),
        MetadataValue::Other(json!({"name":"ICU.en_US"})),
    )]);
    let metadata = Metadata::try_new(
        None,
        None,
        schema_ref! { (field) },
        vec![],
        0,
        HashMap::from([
            ("delta.enableRowTracking".into(), "true".into()),
            ("delta.checkpointPolicy".into(), "v2".into()),
            ("delta.checkpoint.writeStatsAsStruct".into(), "true".into()),
            (
                "delta.checkpoint.writeStatsAsJson".into(),
                write_json.to_string(),
            ),
        ]),
    )?;
    let protocol = Protocol::try_new_modern(
        ["v2Checkpoint"],
        [
            "v2Checkpoint",
            "domainMetadata",
            "rowTracking",
            "collations",
        ],
    )?;
    let add = |path: &str, id, version: &str| {
        let stats = json!({
            "numRecords":1, "nullCount":{"name":0},
            "statsWithCollation":{(version):{"minValues":{"name":path},"maxValues":{"name":path}}}
        });
        Action::Add(Add {
            path: path.into(),
            data_change: true,
            base_row_id: Some(id),
            stats: Some(stats.to_string()),
            ..Default::default()
        })
    };
    let base = vec![
        Action::Protocol(protocol),
        Action::Metadata(metadata.clone()),
        add("A", 0, "ICU.en_US.72.1"),
    ];
    write_commit_to_store(&store, base, 0).await?;
    Snapshot::builder_for("memory:///")
        .build(&engine)?
        .checkpoint(&engine, &sidecar_spec(CheckpointMode::Full, Some(1)))?;
    let (mut root, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&root);
    let schema_tag = |rows: &[Value]| {
        rows.iter()
            .find_map(|row| row["checkpointMetadata"]["tags"]["sidecarFileSchema"].as_str())
            .unwrap()
            .to_owned()
    };
    let original = schema_tag(&root);
    assert!(original.contains("ICU.en_US.72.1"));
    if matches!(scenario, "missing" | "invalid") {
        let row = root
            .iter_mut()
            .find(|row| row["checkpointMetadata"].is_object())
            .unwrap();
        let tags = row["checkpointMetadata"]["tags"].as_object_mut().unwrap();
        if scenario == "missing" {
            tags.remove("sidecarFileSchema");
        } else {
            tags.insert(
                "sidecarFileSchema".into(),
                json!(original.replace("ICU.en_US.72.1", "ICU.en_US")),
            );
        }
        replace_base_root_with_json(&store, &root).await;
    }

    // WHEN: the tail carries progress, matching collation bounds, or a different version.
    let tail_version = if matches!(scenario, "same" | "remove") {
        "ICU.en_US.72.1"
    } else {
        "ICU.en_US.73"
    };
    let mut tail = vec![txn(1)];
    if scenario != "txn" {
        tail.push(add("B", 1, tail_version));
    }
    if scenario == "remove" {
        tail.push(create_remove_action("A"));
    }
    if scenario == "change" {
        tail.push(Action::Metadata(metadata.with_configuration_entry(
            "delta.checkpoint.writeStatsAsJson",
            (!write_json).to_string(),
        )));
    }
    write_commit_to_store(&store, tail, 1).await?;
    let target = Snapshot::builder_for("memory:///").build(&engine)?;
    let guarded = guarded_engine(store.clone(), &inherited)?;
    let writer: &dyn Engine = if fallback.is_none() || mode == CheckpointMode::IncrementalOnly {
        &guarded
    } else {
        &engine
    };
    let result = target.checkpoint(writer, &sidecar_spec(mode, Some(1)))?;

    // THEN: strict ineligibility publishes nothing and never reads inherited sidecars.
    if mode == CheckpointMode::IncrementalOnly
        && let Some(reason) = fallback
    {
        assert_eq!(result.outcome, CheckpointOutcome::Skipped(reason));
        assert_eq!(result.report.fallback, None);
        assert_eq!(result.report.output.bytes_written, 0);
        assert!(
            store
                .head(&Path::from(
                    "_delta_log/00000000000000000001.checkpoint.parquet"
                ))
                .await
                .is_err()
        );
        let hint: Value = serde_json::from_slice(
            &store
                .get(&Path::from("_delta_log/_last_checkpoint"))
                .await?
                .bytes()
                .await?,
        )?;
        assert_eq!(hint["version"], 0);
        return Ok(());
    }

    // THEN: differing schemas force full replay; matching schemas preserve inherited files.
    assert_eq!(result.outcome, CheckpointOutcome::Written);
    assert_eq!(result.report.fallback, fallback);
    if fallback.is_none() {
        assert_eq!(
            result.report.processing.num_actions_from_checkpoint,
            root.len() as u64
        );
    }
    let (root, rows) = checkpoint_rows(&store, 1).await;
    assert_eq!(
        sidecars(&root).intersection(&inherited).count(),
        usize::from(fallback.is_none())
    );
    assert!(root.iter().any(|r| r["txn"]["version"] == 1));
    let pinned = matches!(scenario, "txn" | "same" | "remove");
    let schema = schema_tag(&root);
    assert_eq!(schema.contains("ICU.en_US.73"), !pinned);
    if pinned {
        assert_eq!(schema, original);
    }
    let mut paths = Vec::new();
    for row in rows {
        let Some(add) = row.get("add") else {
            assert_eq!(scenario, "remove");
            assert_eq!(row["remove"]["path"], "A");
            continue;
        };
        let path = add["path"].as_str().unwrap();
        paths.push(path.to_owned());
        let id = if path == "A" {
            "ICU.en_US.72.1"
        } else {
            tail_version
        };
        let typed = &add["stats_parsed"]["statsWithCollation"];
        if schema.contains(id) {
            assert_eq!(typed[id]["minValues"]["name"], path);
        } else {
            assert!(typed["ICU.en_US.72.1"].is_null() && typed["ICU.en_US.73"].is_null());
        }
        if write_json != (scenario == "change") {
            let stats: Value = serde_json::from_str(add["stats"].as_str().unwrap())?;
            assert_eq!(stats["statsWithCollation"][id]["maxValues"]["name"], path);
        } else {
            assert!(add["stats"].is_null());
        }
    }
    paths.sort();
    match scenario {
        "txn" => assert_eq!(paths, ["A"]),
        "remove" => assert_eq!(paths, ["B"]),
        _ => assert_eq!(paths, ["A", "B"]),
    }
    assert_hint_counts(&store, 1).await;
    Ok(())
}
