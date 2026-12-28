use super::*;
use crate::arrow::array::{Array, AsArray};
use crate::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

async fn sidecar_tags_in_root(
    store: &InMemory,
    version: u64,
) -> Vec<HashMap<String, Option<String>>> {
    let bytes = store
        .get(&Path::from(format!(
            "_delta_log/{version:020}.checkpoint.parquet"
        )))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    // JSON conversion can drop null map values. Inspect the physical entries directly.
    let batches = ParquetRecordBatchReaderBuilder::try_new(bytes)
        .unwrap()
        .build()
        .unwrap();
    let mut result = Vec::new();
    for batch in batches {
        let batch = batch.unwrap();
        let sidecars = batch.column_by_name("sidecar").unwrap().as_struct();
        let tags = sidecars.column_by_name("tags").unwrap().as_map();
        for row in 0..batch.num_rows() {
            if sidecars.is_valid(row) {
                let entries = tags.value(row);
                let keys = entries.column_by_name("key").unwrap().as_string::<i32>();
                let values = entries.column_by_name("value").unwrap().as_string::<i32>();
                result.push(
                    keys.iter()
                        .zip(values.iter())
                        .map(|(key, value)| (key.unwrap().to_owned(), value.map(str::to_owned)))
                        .collect(),
                );
            }
        }
    }
    result
}

#[rstest]
#[case::null_tags(None, None)]
#[case::missing_action_count(Some("sidecarNumActions"), None)]
#[case::inconsistent_add_count(Some("numOfAddFiles"), Some("999"))]
#[case::malformed_action_count(Some("sidecarNumActions"), Some("not-a-number"))]
#[case::inconsistent_size(Some("sidecarSizeInBytes"), Some("999"))]
#[case::incompatible_schema(Some("sidecarFileSchema"), Some("{}"))]
#[tokio::test]
async fn invalid_base_proof_falls_back_to_full_checkpoint(
    #[case] tag: Option<&str>,
    #[case] replacement: Option<&str>,
) -> Result<(), Box<dyn std::error::Error>> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_base_checkpoint(&store, &engine, &["A"]).await?;
    let (mut root, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&root);
    let tags = &mut root
        .iter_mut()
        .find_map(|row| row.get_mut("checkpointMetadata"))
        .unwrap()["tags"];
    match (tag, replacement) {
        (None, _) => *tags = Value::Null,
        (Some(key), None) => {
            tags.as_object_mut().unwrap().remove(key);
        }
        (Some(key), Some(value)) => tags[key] = json!(value),
    }
    replace_base_root_with_json(&store, &root).await;
    write_commit_to_store(&store, vec![txn(1)], 1).await?;
    latest_with_crc(&store, 1).await?.checkpoint(
        &engine,
        &sidecar_spec(CheckpointMode::PreferIncremental, Some(1)),
    )?;
    let (new_root, leaves) = checkpoint_rows(&store, 1).await;
    assert_eq!(inherited.intersection(&sidecars(&new_root)).count(), 0);
    assert_eq!(active_paths(&leaves), ["A"]);
    assert_hint_counts(&store, 1).await;
    Ok(())
}

#[rstest]
#[case::first_checkpoint(false)]
#[case::inline_no_sidecar_base(true)]
#[tokio::test(flavor = "multi_thread")]
async fn missing_or_inline_base_writes_full_sidecar_checkpoint(
    #[case] inline_base: bool,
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
    if inline_base {
        Snapshot::builder_for("memory:///")
            .build(&engine)?
            .checkpoint(&engine, &Default::default())?;
        let (base_root, _) = checkpoint_rows(&store, 0).await;
        assert!(sidecars(&base_root).is_empty());
        assert!(base_root.iter().any(|row| row["add"]["path"] == "A"));
        write_commit_to_store(&store, vec![txn(1)], 1).await?;
    }
    let version = u64::from(inline_base);
    latest_with_crc(&store, 1).await?.checkpoint(
        &engine,
        &sidecar_spec(CheckpointMode::PreferIncremental, Some(1)),
    )?;
    let (root, leaves) = checkpoint_rows(&store, version).await;
    assert_eq!(sidecars(&root).len(), 1);
    assert!(root.iter().all(|row| row["add"]["path"].is_null()));
    assert_eq!(active_paths(&leaves), ["A"]);
    assert_hint_counts(&store, version).await;
    Ok(())
}

#[derive(Clone, Copy)]
enum RootEdit {
    MissingCheckpointMetadata,
    WrongCheckpointVersion,
    DuplicateSidecar,
    MissingModificationTime,
}

#[rstest]
#[case::missing_checkpoint_metadata(RootEdit::MissingCheckpointMetadata)]
#[case::wrong_checkpoint_version(RootEdit::WrongCheckpointVersion)]
#[case::missing_timestamp(RootEdit::MissingModificationTime)]
#[case::duplicate_sidecar(RootEdit::DuplicateSidecar)]
#[tokio::test(flavor = "multi_thread")]
async fn malformed_base_root_errors_before_publication(
    #[case] edit: RootEdit,
) -> Result<(), Box<dyn std::error::Error>> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_base_checkpoint(&store, &engine, &["A"]).await?;
    let (mut root, _) = checkpoint_rows(&store, 0).await;
    match edit {
        RootEdit::MissingCheckpointMetadata => {
            root.retain(|row| row["checkpointMetadata"].is_null());
        }
        RootEdit::WrongCheckpointVersion => {
            root.iter_mut()
                .find_map(|row| row.get_mut("checkpointMetadata"))
                .unwrap()["version"] = json!(99);
        }
        RootEdit::MissingModificationTime => {
            root.iter_mut()
                .find_map(|row| row.get_mut("sidecar"))
                .unwrap()["modificationTime"] = Value::Null;
        }
        RootEdit::DuplicateSidecar => {
            root.push(
                root.iter()
                    .find(|row| row["sidecar"]["path"].is_string())
                    .unwrap()
                    .clone(),
            );
        }
    }
    replace_base_root_with_json(&store, &root).await;
    write_commit_to_store(&store, vec![txn(1)], 1).await?;
    let target = latest_with_crc(&store, 1).await?;
    let result = target.checkpoint(
        &engine,
        &sidecar_spec(CheckpointMode::PreferIncremental, Some(1)),
    );
    if matches!(edit, RootEdit::MissingModificationTime) {
        assert!(result.unwrap_err().to_string().contains("modificationTime"));
    } else {
        assert!(matches!(
            result,
            Err(Error::Kernel(KernelError::InvalidCheckpoint(_)))
        ));
    }
    assert_unpublished(&store, 1, 0).await;
    Ok(())
}

#[tokio::test]
async fn ordinary_reuse_preserves_nullable_sidecar_tags_without_reading_sidecars()
-> Result<(), Box<dyn std::error::Error>> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_base_checkpoint(&store, &engine, &["A"]).await?;
    let (mut root, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&root);
    for row in &mut root {
        if row["sidecar"]["path"].is_string() {
            row["sidecar"]["tags"] = json!({"keep": "value", "nullable": null});
        }
    }
    replace_base_root_with_json(&store, &root).await;
    write_commit_to_store(&store, vec![txn(1)], 1).await?;
    let target = latest_with_crc(&store, 1).await?;
    target.checkpoint(
        &guarded_engine(store.clone(), &inherited),
        &sidecar_spec(CheckpointMode::PreferIncremental, Some(1)),
    )?;
    let (new_root, _) = checkpoint_rows(&store, 1).await;
    assert_eq!(sidecars(&new_root), inherited);
    assert_eq!(
        sidecar_tags_in_root(&store, 1).await,
        vec![HashMap::from([
            ("keep".into(), Some("value".into())),
            ("nullable".into(), None)
        ])]
    );
    assert_hint_counts(&store, 1).await;
    Ok(())
}

#[rstest]
#[tokio::test]
async fn checkpoint_summary_skips_commits_and_sidecars(
    #[values(false, true)] missing_adds: bool,
    #[values(false, true)] missing_total: bool,
    #[values(false, true)] missing_schema: bool,
) -> crate::Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_base_checkpoint(&store, &engine, &["A", "B"]).await?;
    let (mut base, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&base);
    if missing_adds || missing_total || missing_schema {
        let tags = base
            .iter_mut()
            .find_map(|row| row.get_mut("checkpointMetadata"))
            .unwrap()["tags"]
            .as_object_mut()
            .unwrap();
        if missing_adds {
            assert!(tags.remove("numOfAddFiles").is_some());
            // A retained hint could independently supply the Add count.
            store
                .delete(&Path::from("_delta_log/_last_checkpoint"))
                .await
                .unwrap();
        }
        if missing_total {
            assert!(tags.remove("sidecarNumActions").is_some());
        }
        if missing_schema {
            tags.remove("sidecarFileSchema");
        }
        replace_base_root_with_json(&store, &base).await;
    }
    write_commit_to_store(&store, vec![create_add_action("C")], 1).await?;
    let snapshot = Snapshot::builder_for("memory:///").build(&engine)?;
    store
        .delete(&Path::from("_delta_log/00000000000000000001.json"))
        .await
        .unwrap();
    let guarded = guarded_engine(store.clone(), &inherited).without_plan_executor();
    let summary = snapshot.reader().get_checkpoint_summary(&guarded)?.unwrap();
    assert_eq!(snapshot.version(), 1);
    assert_eq!(summary.version(), 0);
    assert_eq!(summary.num_add_files(), (!missing_adds).then_some(2));
    let counts_known = !missing_adds && !missing_total;
    assert_eq!(summary.num_remove_files(), counts_known.then_some(0));
    assert_eq!(
        summary.average_file_actions_per_sidecar(),
        counts_known.then_some(2.0)
    );
    assert_eq!(summary.num_sidecars(), 1);
    let sidecar = base.iter().find_map(|row| row.get("sidecar")).unwrap();
    assert_eq!(
        summary.sidecar_size_in_bytes(),
        sidecar["sizeInBytes"].as_u64().unwrap()
    );
    assert_eq!(
        summary.oldest_sidecar_modification_time(),
        sidecar["modificationTime"].as_i64()
    );
    if missing_schema {
        assert!(snapshot.cached_checkpoint_info().is_none());
        return Ok(());
    }
    let info = snapshot.reader().get_checkpoint_info(&guarded)?.unwrap();
    assert!(Arc::ptr_eq(info.summary(), &summary));
    let cached = snapshot
        .reader()
        .get_checkpoint_info(&crate::engine::CountingEngine::new_no_io(Arc::new(
            SyncEngine::new(),
        )))?
        .unwrap();
    assert!(Arc::ptr_eq(&info, &cached));
    Ok(())
}

#[tokio::test]
async fn cached_summary_does_not_mask_a_missing_root() -> crate::Result<()> {
    // GIVEN: The connector has already requested a summary.
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_base_checkpoint(&store, &engine, &["A"]).await?;
    write_commit_to_store(&store, vec![txn(1)], 1).await?;
    let target = latest_with_crc(&store, 1).await?;
    let summary = target.reader().get_checkpoint_summary(&engine)?.unwrap();

    // WHEN: Cleanup removes the root between discovery and the write.
    store
        .delete(&Path::from(
            "_delta_log/00000000000000000000.checkpoint.parquet",
        ))
        .await
        .unwrap();
    assert!(Arc::ptr_eq(
        &summary,
        &target.reader().get_checkpoint_summary(&engine)?.unwrap()
    ));
    let result = target.checkpoint(
        &engine,
        &sidecar_spec(CheckpointMode::PreferIncremental, None),
    );

    // THEN: The writer still needs the root and propagates the read error.
    assert!(result.is_err());
    assert_unpublished(&store, 1, 0).await;
    Ok(())
}
