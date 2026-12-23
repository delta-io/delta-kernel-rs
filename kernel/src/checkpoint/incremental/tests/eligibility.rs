use super::*;

#[rstest]
#[case::short_checkpoint("delta.checkpointRetentionDuration", "interval 47 hours", false)]
#[case::short_log("delta.logRetentionDuration", "interval 1 day", false)]
#[case::exact_boundary("delta.logRetentionDuration", "interval 48 hours", true)]
#[case::malformed("delta.logRetentionDuration", "interval 2 days -1 hour", false)]
#[case::overflow(
    "delta.checkpointRetentionDuration",
    "interval 9223372036854775807 days",
    false
)]
fn retention_is_conservative(#[case] key: &str, #[case] value: &str, #[case] allowed: bool) {
    assert_eq!(
        super::super::cleanup_retention_allows_reuse(&HashMap::from([(
            key.to_owned(),
            value.to_owned()
        )])),
        allowed
    );
}

#[rstest]
#[case::new(Some(1), true)]
#[case::base(Some(0), false)]
#[case::negative(Some(-1), false)]
#[case::missing(None, false)]
#[tokio::test]
async fn versions_checked_before_suppression_and_expiry(
    #[case] origin: Option<i64>,
    #[case] eligible: bool,
    #[values("add", "remove")] action: &str,
    #[values(1, 10)] batch: usize,
) -> KernelResult<()> {
    let older = vec![
        json!({(action): {"path":"same", "defaultRowCommitVersion":origin, "deletionTimestamp":0,
            "dataChange":true, "modificationTime":1, "size":1, "partitionValues":{}}}),
        json!({"commitInfo":{"operation":"UNRECOGNIZED"}}),
    ];
    let newer = vec![json!({"add":{"path":"same", "defaultRowCommitVersion":1,
        "dataChange":true, "modificationTime":1, "size":1, "partitionValues":{}}})];
    assert_eq!(
        classify_tail(vec![older, newer], batch, false).await?,
        eligible
    );
    Ok(())
}

#[rstest]
#[case::enabled("true", "false", true)]
#[case::disabled("false", "false", false)]
#[case::suspended("false", "true", false)]
#[case::ambiguous("true", "true", false)]
#[tokio::test]
async fn intermediate_metadata_cannot_be_hidden_by_reenablement(
    #[case] enabled: &str,
    #[case] suspended: &str,
    #[case] eligible: bool,
) -> KernelResult<()> {
    let new = json!(create_metadata_action());
    let mut old = new.clone();
    old["metaData"]["configuration"]["delta.enableRowTracking"] = json!(enabled);
    old["metaData"]["configuration"]["delta.rowTrackingSuspended"] = json!(suspended);
    assert_eq!(
        classify_tail(vec![vec![old], vec![new]], 1, true).await?,
        eligible
    );
    Ok(())
}

async fn classify_tail(
    commits: Vec<Vec<Value>>,
    rows_per_batch: usize,
    staged: bool,
) -> KernelResult<bool> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let table_root = Url::parse("memory:///")?;
    let paths: Vec<_> = (1..=commits.len() as u64)
        .map(|version| {
            if staged {
                ParsedLogPath::create_parsed_staged_commit(&table_root, version)
            } else {
                ParsedLogPath::create_parsed_published_commit(&table_root, version)
            }
        })
        .collect();
    for (path, rows) in paths.iter().zip(commits) {
        let contents = rows
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n");
        store
            .put(
                &Path::from(path.location.location.path().trim_start_matches('/')),
                contents.into(),
            )
            .await?;
    }
    let mut tail = SidecarReuseTailValidator::new(0);
    let files: Vec<_> = paths
        .iter()
        .rev()
        .map(|path| path.location.clone())
        .collect();
    for batch in engine.json_handler().read_json_files(
        &files,
        crate::checkpoint::CHECKPOINT_ACTIONS_SCHEMA_V2.clone(),
        None,
    )? {
        let batch = ArrowEngineData::try_from_engine_data(batch?)?;
        let batch = batch.record_batch();
        for start in (0..batch.num_rows()).step_by(rows_per_batch) {
            let slice = batch.slice(start, rows_per_batch.min(batch.num_rows() - start));
            tail.process_batch(ActionsBatch::new(
                Box::new(ArrowEngineData::new(slice)),
                true,
            ))?;
        }
    }
    Ok(tail.rejection.is_none())
}

#[rstest]
#[case::recent(100_000, 100_001, true)]
#[case::exactly_now(100_000, 100_000, true)]
#[case::just_inside(1, SIDECAR_REUSE_WINDOW_MS, true)]
#[case::boundary(1, SIDECAR_REUSE_WINDOW_MS + 1, false)]
#[case::old(1, SIDECAR_REUSE_WINDOW_MS + 2, false)]
#[case::zero(0, 100_000, false)]
#[case::negative(-1, 100_000, false)]
#[case::future(100_001, 100_000, false)]
#[case::overflow(i64::MAX, i64::MIN, false)]
fn sidecar_age_is_measured_from_original_modification_time(
    #[case] modification_time: i64,
    #[case] now: i64,
    #[case] eligible: bool,
) {
    assert_eq!(
        super::super::sidecar_is_recent(modification_time, now, SIDECAR_REUSE_WINDOW_MS),
        eligible
    );
}

#[rstest]
#[case::default(48, 720, None, 24)]
#[case::shorter(48, 720, Some(1), 1)]
#[case::extended(48, 720, Some(36), 36)]
#[case::checkpoint_cap(48, 720, Some(100), 42)]
#[case::log_cap(168, 48, Some(100), 42)]
#[case::long_retention(168, 720, Some(200), 162)]
fn reuse_window_respects_requested_age_and_both_retentions(
    #[case] checkpoint_hours: u64,
    #[case] log_hours: u64,
    #[case] requested_hours: Option<u64>,
    #[case] expected_hours: u64,
) {
    let config = HashMap::from([
        (
            "delta.checkpointRetentionDuration".into(),
            format!("interval {checkpoint_hours} hours"),
        ),
        (
            "delta.logRetentionDuration".into(),
            format!("interval {log_hours} hours"),
        ),
    ]);
    let retention = super::super::cleanup_retention(&config).unwrap();
    let requested = requested_hours.map(|hours| Duration::from_secs(hours * 3600));
    let window = super::super::effective_reuse_window(retention, requested);
    assert_eq!(window, (expected_hours * 3_600_000) as i64);
}
