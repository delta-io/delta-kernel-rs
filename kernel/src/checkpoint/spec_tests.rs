//! Checkpoint type classification against real checkpoint files.
//!
//! Each case writes a table at version 2 to an in-memory store: two commits plus a checkpoint
//! whose naming, contents, and table protocol vary.

use std::sync::Arc;

use rstest::rstest;
use test_utils::LoggingTest;

use crate::actions::{LOG_ADD_SCHEMA, MAX_VALUES};
use crate::arrow::array::StringArray;
use crate::checkpoint::SelectedCheckpointType::{self, V1, V2};
use crate::engine::arrow_data::ArrowEngineData;
use crate::engine::sync::SyncEngine;
use crate::engine::sync::json::SyncJsonHandler;
use crate::engine::{CountingEngine, DelegatingEngine};
use crate::log_segment::CheckpointReadOptions;
use crate::object_store::ObjectStoreExt as _;
use crate::object_store::memory::InMemory;
use crate::object_store::path::Path;
use crate::parquet::arrow::ArrowWriter;
use crate::scan::StatsOptions;
use crate::schema::schema;
use crate::snapshot::SnapshotRef;
use crate::unit_test_utils::string_array_to_engine_data;
use crate::{JsonHandler as _, KernelError, Snapshot};

const ROOT: &str = "memory:///";
const UUID: &str = "550e8400-e29b-41d4-a716-446655440000";
const PROTOCOL_V1: &str = r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#;
const PROTOCOL_V2: &str = r#"{"protocol":{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":["v2Checkpoint"],"writerFeatures":["v2Checkpoint"]}}"#;
const METADATA: &str = r#"{"metaData":{"id":"t","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}}]}","partitionColumns":[],"configuration":{},"createdTime":0}}"#;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Naming {
    Classic,
    MultiPart,
    UuidParquet,
    UuidJson,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Contents {
    /// File actions only.
    V1,
    /// File actions only, with null `checkpointMetadata` and `sidecar` columns.
    V1WithNullV2Columns,
    /// `checkpointMetadata` and inline file actions.
    V2Inline,
    /// `checkpointMetadata` and a sidecar holding the file actions.
    V2Sidecars,
    /// A sidecar but no `checkpointMetadata`.
    SidecarsWithoutMetadata,
    /// `checkpointMetadata` for a different version.
    MetadataVersionMismatch,
    /// Two `checkpointMetadata` actions.
    DuplicateMetadata,
    /// One row populated with both a sidecar and checkpoint metadata.
    MultipleActions,
    /// A present action with a missing required field.
    MissingField(&'static str),
}

fn add(path: &str) -> String {
    format!(
        r#"{{"add":{{"path":"{path}","partitionValues":{{}},"size":1,"modificationTime":0,"dataChange":false}}}}"#
    )
}

fn checkpoint_metadata(version: u64) -> String {
    format!(r#"{{"checkpointMetadata":{{"version":{version}}}}}"#)
}

fn put(store: &InMemory, path: &str, bytes: Vec<u8>) {
    futures::executor::block_on(store.put(&Path::from(path), bytes.into())).unwrap();
}

/// Writes JSON action lines as Parquet with the all-actions schema projected to `fields`.
fn write_parquet(store: &InMemory, path: &str, lines: &[String], fields: &[&str]) -> u64 {
    let schema = crate::actions::get_all_actions_schema()
        .project(fields)
        .unwrap();
    let data = SyncJsonHandler::new(None)
        .parse_json(
            string_array_to_engine_data(StringArray::from(lines.to_vec())),
            schema,
        )
        .unwrap();
    let batch = ArrowEngineData::try_from_engine_data(data).unwrap();
    let mut buffer = vec![];
    let mut writer =
        ArrowWriter::try_new(&mut buffer, batch.record_batch().schema(), None).unwrap();
    writer.write(batch.record_batch()).unwrap();
    writer.close().unwrap();
    let size = buffer.len() as u64;
    put(store, path, buffer);
    size
}

/// Writes the table and returns its store. `stale_last_checkpoint` writes a `_last_checkpoint`
/// whose schema omits `checkpointMetadata` and `sidecar`, as an earlier V1 file would have had.
fn write_table(
    v2_feature: bool,
    naming: Naming,
    contents: Contents,
    stale_last_checkpoint: bool,
) -> Arc<InMemory> {
    let store = Arc::new(InMemory::new());
    let protocol = if v2_feature { PROTOCOL_V2 } else { PROTOCOL_V1 };
    put(
        &store,
        "_delta_log/00000000000000000000.json",
        format!("{protocol}\n{METADATA}\n").into_bytes(),
    );
    for (version, file) in [(1, "a.parquet"), (2, "b.parquet")] {
        put(
            &store,
            &format!("_delta_log/{version:020}.json"),
            format!("{}\n", add(file)).into_bytes(),
        );
    }

    let adds = vec![add("a.parquet"), add("b.parquet")];
    let mut lines = vec![protocol.to_string(), METADATA.to_string()];
    match contents {
        Contents::V1 | Contents::V1WithNullV2Columns => lines.extend(adds.clone()),
        Contents::V2Inline => {
            lines.push(checkpoint_metadata(2));
            lines.extend(adds.clone());
        }
        Contents::MetadataVersionMismatch => {
            lines.push(checkpoint_metadata(1));
            lines.extend(adds.clone());
        }
        Contents::MissingField(action) => lines.push(action.to_owned()),
        Contents::MultipleActions => {
            lines.push(
                serde_json::json!({
                    "checkpointMetadata": {"version": 2},
                    "sidecar": {"path": "s1.parquet", "sizeInBytes": 1, "modificationTime": 0},
                })
                .to_string(),
            );
        }
        Contents::DuplicateMetadata => {
            lines.push(checkpoint_metadata(2));
            lines.push(checkpoint_metadata(2));
            lines.extend(adds.clone());
        }
        Contents::V2Sidecars | Contents::SidecarsWithoutMetadata => {
            let size = write_parquet(&store, "_delta_log/_sidecars/s1.parquet", &adds, &["add"]);
            if contents == Contents::V2Sidecars {
                lines.push(
                    serde_json::json!({
                        "checkpointMetadata": {
                            "version": 2,
                            "tags": {"numOfAddFiles": "2", "sidecarNumActions": "2"}
                        }
                    })
                    .to_string(),
                );
            }
            lines.push(format!(
                r#"{{"sidecar":{{"path":"s1.parquet","sizeInBytes":{size},"modificationTime":0}}}}"#
            ));
        }
    }
    let mut fields = vec!["protocol", "metaData", "add"];
    let all_columns = contents == Contents::V1WithNullV2Columns;
    if all_columns || lines.iter().any(|line| line.contains("checkpointMetadata")) {
        fields.push("checkpointMetadata");
    }
    if all_columns || lines.iter().any(|line| line.contains("\"sidecar\"")) {
        fields.push("sidecar");
    }

    let mut last_checkpoint = serde_json::json!({ "version": 2, "size": lines.len() });
    match naming {
        Naming::Classic => {
            write_parquet(
                &store,
                "_delta_log/00000000000000000002.checkpoint.parquet",
                &lines,
                &fields,
            );
        }
        Naming::MultiPart => {
            let (first, second) = lines.split_at(lines.len() - 1);
            for (part, part_lines) in [(1, first), (2, second)] {
                write_parquet(
                    &store,
                    &format!(
                        "_delta_log/00000000000000000002.checkpoint.{part:010}.0000000002.parquet"
                    ),
                    part_lines,
                    &fields,
                );
            }
            last_checkpoint["parts"] = 2.into();
        }
        Naming::UuidParquet | Naming::UuidJson => {
            let extension = if naming == Naming::UuidJson {
                "json"
            } else {
                "parquet"
            };
            let name = format!("00000000000000000002.checkpoint.{UUID}.{extension}");
            if naming == Naming::UuidJson {
                put(
                    &store,
                    &format!("_delta_log/{name}"),
                    (lines.join("\n") + "\n").into_bytes(),
                );
            } else {
                write_parquet(&store, &format!("_delta_log/{name}"), &lines, &fields);
            }
            last_checkpoint["v2Checkpoint"] = serde_json::json!({ "path": name });
        }
    }
    if stale_last_checkpoint {
        let stale = crate::actions::get_all_actions_schema()
            .project(&["protocol", "metaData", "add"])
            .unwrap();
        last_checkpoint["checkpointSchema"] = serde_json::to_value(stale.as_ref()).unwrap();
    }
    put(
        &store,
        "_delta_log/_last_checkpoint",
        last_checkpoint.to_string().into_bytes(),
    );
    store
}

fn load(store: &Arc<InMemory>) -> (SyncEngine, SnapshotRef) {
    let engine = SyncEngine::new_with_store(store.clone());
    let snapshot = Snapshot::builder_for(ROOT).build(&engine).unwrap();
    (engine, snapshot)
}

fn scanned_files(snapshot: &SnapshotRef, engine: &SyncEngine) -> usize {
    let scan = snapshot.clone().scan_builder().build().unwrap();
    scan.scan_metadata(engine)
        .unwrap()
        .map(|data| {
            let data = data.unwrap();
            data.scan_files
                .selection_vector()
                .iter()
                .filter(|s| **s)
                .count()
        })
        .sum()
}

#[rstest]
#[case::classic_v1(false, Naming::Classic, Contents::V1, V1)]
#[case::classic_v1_on_v2_table(true, Naming::Classic, Contents::V1, V1)]
#[case::classic_v1_with_null_v2_columns(true, Naming::Classic, Contents::V1WithNullV2Columns, V1)]
#[case::classic_v2_inline(true, Naming::Classic, Contents::V2Inline, V2)]
#[case::classic_v2_sidecars(true, Naming::Classic, Contents::V2Sidecars, V2)]
#[case::multi_part_v1(false, Naming::MultiPart, Contents::V1, V1)]
#[case::uuid_parquet_inline(true, Naming::UuidParquet, Contents::V2Inline, V2)]
#[case::uuid_parquet_sidecars(true, Naming::UuidParquet, Contents::V2Sidecars, V2)]
#[case::uuid_json_inline(true, Naming::UuidJson, Contents::V2Inline, V2)]
#[case::uuid_json_sidecars(true, Naming::UuidJson, Contents::V2Sidecars, V2)]
fn valid_checkpoint_is_classified_by_its_contents(
    #[case] v2_feature: bool,
    #[case] naming: Naming,
    #[case] contents: Contents,
    #[case] expected: SelectedCheckpointType,
) {
    // Given a valid checkpoint.
    let store = write_table(v2_feature, naming, contents, false);
    let (engine, snapshot) = load(&store);
    // When discovery reads it.
    let info = snapshot
        .reader()
        .get_checkpoint_info(&engine)
        .unwrap()
        .unwrap();
    // Then it is classified by its contents, and scans still see every file.
    let no_io = CountingEngine::new_no_io(Arc::new(SyncEngine::new()));
    assert_eq!(info.checkpoint_type(), expected);
    let has_sidecars = contents == Contents::V2Sidecars;
    let summary = info.summary();
    assert_eq!(summary.version(), 2);
    assert_eq!(summary.num_sidecars(), usize::from(has_sidecars));
    assert_eq!(summary.num_add_files(), has_sidecars.then_some(2));
    assert_eq!(summary.num_remove_files(), has_sidecars.then_some(0));
    assert_eq!(
        summary.average_file_actions_per_sidecar(),
        has_sidecars.then_some(2.0)
    );
    assert_eq!(
        summary.oldest_sidecar_modification_time(),
        has_sidecars.then_some(0)
    );
    assert_eq!(summary.sidecar_size_in_bytes() > 0, has_sidecars);
    assert!(info.size_in_bytes() > summary.sidecar_size_in_bytes());
    assert_eq!(
        snapshot.reader().get_checkpoint_type(&no_io).unwrap(),
        Some(expected)
    );
    assert_eq!(scanned_files(&snapshot, &engine), 2);
}

#[rstest]
#[case::classic_v1(Naming::Classic, Contents::V1, "classic", "v1", "inline")]
#[case::classic_nullable_metadata(
    Naming::Classic,
    Contents::V1WithNullV2Columns,
    "classic",
    "unknown",
    "inline"
)]
#[case::classic_inline(Naming::Classic, Contents::V2Inline, "classic", "unknown", "inline")]
#[case::classic_sidecars(
    Naming::Classic,
    Contents::V2Sidecars,
    "classic",
    "unknown",
    "sidecars"
)]
#[case::classic_sidecars_without_metadata(
    Naming::Classic,
    Contents::SidecarsWithoutMetadata,
    "classic",
    "unknown",
    "sidecars"
)]
#[case::multipart(Naming::MultiPart, Contents::V1, "multipart", "v1", "multipart")]
#[case::uuid_parquet_inline(Naming::UuidParquet, Contents::V2Inline, "uuid", "v2", "inline")]
#[case::uuid_parquet_sidecars(Naming::UuidParquet, Contents::V2Sidecars, "uuid", "v2", "sidecars")]
#[case::uuid_json_inline(Naming::UuidJson, Contents::V2Inline, "uuid", "v2", "inline")]
#[case::uuid_json_sidecars(Naming::UuidJson, Contents::V2Sidecars, "uuid", "v2", "sidecars")]
fn checkpoint_stats_diagnostic_reports_shape_without_extra_reads(
    #[case] naming: Naming,
    #[case] contents: Contents,
    #[case] expected_naming: &str,
    #[case] expected_spec: &str,
    #[case] layout: &str,
    #[values(false, true)] discover_first: bool,
) {
    // GIVEN: a checkpoint with this naming and contents. The run optionally performs discovery
    // first, and a classic root can carry a stale V1 schema in _last_checkpoint.
    let store = write_table(
        naming != Naming::MultiPart,
        naming,
        contents,
        naming == Naming::Classic,
    );
    let run = || {
        let (engine, snapshot) = load(&store);
        if discover_first {
            snapshot
                .reader()
                .get_checkpoint_info(&engine)
                .unwrap()
                .unwrap();
        }
        let scan = snapshot
            .scan_builder()
            .with_stats(StatsOptions::all_struct())
            .build()
            .unwrap();
        let engine = CountingEngine::new(Arc::new(engine));
        let files: usize = scan
            .scan_metadata(&engine)
            .unwrap()
            .map(|batch| batch.unwrap().visit_scan_files(0, |n, _| *n += 1).unwrap())
            .sum();
        assert_eq!(files, 2);
        (
            engine.storage.op_count(),
            engine.parquet.op_count(),
            engine.json.op_count(),
            engine.plan_op_count(),
        )
    };
    // WHEN: the scan runs once without a subscriber and once with DEBUG event capture.
    let baseline =
        tracing::subscriber::with_default(tracing::subscriber::NoSubscriber::default(), run);
    let capture = LoggingTest::new();
    // THEN: tracing adds no reads, and one event reports the checkpoint and projection shape.
    assert_eq!(run(), baseline);

    let logs = capture.logs();
    let mut events = logs
        .lines()
        .filter(|line| line.contains("Checkpoint stats projection"));
    let event = events.next().unwrap();
    let encoding = if naming == Naming::UuidJson {
        "json"
    } else {
        "parquet"
    };
    let expected_source = match (naming, expected_spec) {
        (Naming::Classic, "v1") => "checkpoint_footer",
        (Naming::Classic, _) => "unavailable",
        _ => "filename",
    };
    for (key, value) in [
        ("checkpoint_naming", expected_naming),
        ("checkpoint_encoding", encoding),
        ("checkpoint_spec", expected_spec),
        ("checkpoint_spec_source", expected_source),
        ("file_action_layout", layout),
    ] {
        assert!(event.contains(&format!("{key}={value:?}")), "{event}");
    }
    if naming == Naming::UuidJson && layout == "inline" {
        // An inline JSON checkpoint has no file-action footer to inspect.
        for field in [
            "stats_source=\"json\"",
            "num_records=\"unknown\"",
            "tight_bounds=\"unknown\"",
            "requested_paths=1",
            "stats_coverage=\"unknown\"",
            "missing_stats=[]",
            "physical_paths=[]",
        ] {
            assert!(event.contains(field), "{event}");
        }
        assert!(!event.contains("fully_covered_paths="), "{event}");
    }
    assert!(events.next().is_none());
}

#[test]
fn checkpoint_stats_diagnostic_is_opt_in_for_projected_reads() {
    // GIVEN: a generic checkpoint read requests only one side of the typed bounds projection.
    let store = write_table(false, Naming::Classic, Contents::V1, false);
    let (engine, snapshot) = load(&store);
    let max_only = schema! { nullable MAX_VALUES: { nullable "id": LONG } };
    let read = |trace_stats_projection| {
        snapshot
            .log_segment()
            .read_actions_with_projected_checkpoint_actions(
                &engine,
                LOG_ADD_SCHEMA.clone(),
                LOG_ADD_SCHEMA.clone(),
                CheckpointReadOptions {
                    stats_schema: Some(&max_only),
                    trace_stats_projection,
                    ..Default::default()
                },
                false,
            )
            .unwrap()
    };

    // WHEN: the generic read does not opt into the scan diagnostic.
    {
        let capture = LoggingTest::new();
        let _actions = read(false);
        // THEN: replay emits no checkpoint stats projection event.
        assert!(!capture.logs().contains("Checkpoint stats projection"));
    }

    // WHEN: the same read opts into the diagnostic.
    let capture = LoggingTest::new();
    let _actions = read(true);
    // THEN: the event counts and reports the requested maximum-only path.
    let logs = capture.logs();
    let event = logs
        .lines()
        .find(|line| line.contains("Checkpoint stats projection"))
        .unwrap();
    for field in [
        "requested_paths=1",
        "fully_covered_paths=0",
        "num_records=\"not_requested\"",
        "tight_bounds=\"not_requested\"",
        "stats_coverage=\"incomplete\"",
        "missing_stats=[(None, Some(false), None)]",
        "physical_paths=[[\"id\"]]",
    ] {
        assert!(event.contains(field), "{event}");
    }
}

#[rstest]
#[case::footer_rules_out_v2(Contents::V2Inline, false, "v1", "checkpoint_footer")]
#[case::cached_sidecars_disagree(Contents::V2Sidecars, true, "unknown", "unavailable")]
#[case::cached_inline_same_layout(Contents::V2Inline, true, "unknown", "unavailable")]
fn checkpoint_stats_diagnostic_after_classic_root_overwrite(
    #[case] original: Contents,
    #[case] nullable_metadata: bool,
    #[case] expected_spec: &str,
    #[case] expected_source: &str,
) {
    // GIVEN: checkpoint discovery caches the original V2 classic checkpoint.
    let store = write_table(true, Naming::Classic, original, false);
    let (engine, snapshot) = load(&store);
    let cached = snapshot
        .reader()
        .get_checkpoint_info(&engine)
        .unwrap()
        .unwrap();
    assert_eq!(cached.checkpoint_type(), V2);

    // WHEN: the root is overwritten at the same version and the cached snapshot scans it.
    let mut fields = vec!["protocol", "metaData", "add"];
    if nullable_metadata {
        fields.push("checkpointMetadata");
    }
    write_parquet(
        &store,
        "_delta_log/00000000000000000002.checkpoint.parquet",
        &[
            PROTOCOL_V2.into(),
            METADATA.into(),
            add("a.parquet"),
            add("b.parquet"),
        ],
        &fields,
    );
    let scan = snapshot
        .scan_builder()
        .with_stats(StatsOptions::all_struct())
        .build()
        .unwrap();
    let capture = LoggingTest::new();
    let _metadata = scan.scan_metadata(&engine).unwrap();
    // THEN: the event reports only the spec that evidence from the current replay establishes.
    let logs = capture.logs();
    let event = logs
        .lines()
        .find(|line| line.contains("Checkpoint stats projection"))
        .unwrap();
    assert!(
        event.contains(&format!("checkpoint_spec={expected_spec:?}")),
        "{event}"
    );
    assert!(
        event.contains(&format!("checkpoint_spec_source={expected_source:?}")),
        "{event}"
    );
    assert!(event.contains(r#"file_action_layout="inline""#), "{event}");
}

#[rstest]
#[case::uuid_parquet_without_metadata(true, Naming::UuidParquet, Contents::V1, Some(V2), V2)]
#[case::uuid_json_without_metadata(true, Naming::UuidJson, Contents::V1, Some(V2), V2)]
#[case::multi_part_with_metadata(true, Naming::MultiPart, Contents::V2Inline, Some(V1), V1)]
#[case::classic_v2_without_feature(false, Naming::Classic, Contents::V2Inline, Some(V1), V2)]
#[case::uuid_v2_without_feature(false, Naming::UuidParquet, Contents::V2Inline, Some(V2), V2)]
#[case::sidecars_without_metadata(
    true,
    Naming::Classic,
    Contents::SidecarsWithoutMetadata,
    None,
    V1
)]
fn checkpoint_breaking_a_writer_rule_is_read_without_error(
    #[case] v2_feature: bool,
    #[case] naming: Naming,
    #[case] contents: Contents,
    #[case] known_without_io: Option<SelectedCheckpointType>,
    #[case] discovered: SelectedCheckpointType,
) {
    // Given a checkpoint that breaks a writer requirement but can still be read correctly.
    let store = write_table(v2_feature, naming, contents, false);
    let (engine, snapshot) = load(&store);
    // When the type is looked up without I/O, naming and protocol decide where they can.
    assert_eq!(snapshot.known_checkpoint_type(), known_without_io);
    // When discovery reads it, there is no error, and the contents decide a classic-named type.
    let info = snapshot
        .reader()
        .get_checkpoint_info(&engine)
        .unwrap()
        .unwrap();
    let no_io = CountingEngine::new_no_io(Arc::new(SyncEngine::new()));
    assert_eq!(info.checkpoint_type(), discovered);
    assert_eq!(
        snapshot.reader().get_checkpoint_type(&no_io).unwrap(),
        Some(discovered)
    );
    assert_eq!(scanned_files(&snapshot, &engine), 2);
}

#[rstest]
#[case::empty_sidecar(
    Contents::MissingField(r#"{"sidecar":{}}"#),
    r#"non-nullable field "path""#
)]
#[case::null_version(
    Contents::MissingField(r#"{"checkpointMetadata":{"version":null}}"#),
    r#"non-nullable field "version""#
)]
#[case::metadata_version_mismatch(Contents::MetadataVersionMismatch, "version mismatch")]
#[case::duplicate_metadata(Contents::DuplicateMetadata, "at most one row")]
#[case::multiple_actions(Contents::MultipleActions, "exactly one non-null variant")]
fn checkpoint_kernel_cannot_read_correctly_fails_discovery(
    #[case] contents: Contents,
    #[case] message: &str,
) {
    // GIVEN: JSON preserves malformed values that a Parquet writer may reject.
    let naming = if matches!(contents, Contents::MissingField(_)) {
        Naming::UuidJson
    } else {
        Naming::Classic
    };
    let store = write_table(true, naming, contents, false);
    let (engine, snapshot) = load(&store);
    let engine = DelegatingEngine::new(Arc::new(engine)).without_plan_executor();
    // WHEN: discovery reads the checkpoint through the native file handlers.
    let error = snapshot.reader().get_checkpoint_info(&engine).unwrap_err();
    // THEN: discovery reports the error and the snapshot caches nothing.
    assert!(
        matches!(error.without_backtrace(), KernelError::InvalidCheckpoint(m) if m.contains(message)),
        "{error}"
    );
    assert!(snapshot.cached_checkpoint_info().is_none());
}

#[rstest]
#[case::sidecars(Contents::V2Sidecars)]
#[case::inline(Contents::V2Inline)]
fn classic_v2_checkpoint_with_stale_v1_schema_scans_all_files(#[case] contents: Contents) {
    // GIVEN: Two live files and a V1 hint for the same version and filename as the V2 checkpoint.
    let store = write_table(true, Naming::Classic, contents, true);
    let (engine, snapshot) = load(&store);
    // WHEN: An ordinary scan runs before checkpoint type discovery.
    let files = scanned_files(&snapshot, &engine);
    let checkpoint_type = snapshot.reader().get_checkpoint_type(&engine).unwrap();
    // THEN: Replay finds both files and discovery recognizes the V2 layout.
    assert_eq!(files, 2);
    assert_eq!(checkpoint_type, Some(V2));
}

#[test]
fn snapshot_hint_type_is_used_until_the_checkpoint_is_read() {
    // Given a classic-named V2 checkpoint, rebuilt from a snapshot hint that claims V1.
    let store = write_table(true, Naming::Classic, Contents::V2Inline, false);
    let (engine, snapshot) = load(&store);
    let hint = snapshot
        .to_snapshot_hint()
        .unwrap()
        .with_checkpoint_type(Some(V1));
    let no_io = CountingEngine::new_no_io(Arc::new(SyncEngine::new()));
    let hinted = Snapshot::builder_for(ROOT)
        .with_snapshot_hint(hint)
        .build(&no_io)
        .unwrap();
    // When the type is looked up before anything reads the checkpoint, the snapshot hint's
    // type is reported without I/O.
    assert_eq!(
        hinted.reader().get_checkpoint_type(&no_io).unwrap(),
        Some(V1)
    );
    // When discovery reads the checkpoint, its contents win without an error.
    let info = hinted
        .reader()
        .get_checkpoint_info(&engine)
        .unwrap()
        .unwrap();
    assert_eq!(info.checkpoint_type(), V2);
    assert_eq!(
        hinted.reader().get_checkpoint_type(&no_io).unwrap(),
        Some(V2)
    );
}

#[rstest]
#[case::multi_part_ignores_hint(Naming::MultiPart, Contents::V1, false, V2, V1)]
#[case::uuid_ignores_hint(Naming::UuidParquet, Contents::V2Inline, true, V1, V2)]
#[case::protocol_ignores_hint(Naming::Classic, Contents::V1, false, V2, V1)]
fn snapshot_hint_type_is_ignored_when_naming_or_protocol_decide(
    #[case] naming: Naming,
    #[case] contents: Contents,
    #[case] v2_feature: bool,
    #[case] hinted_type: SelectedCheckpointType,
    #[case] expected: SelectedCheckpointType,
) {
    // Given a snapshot hint whose type disagrees with the checkpoint's naming or table protocol.
    let store = write_table(v2_feature, naming, contents, false);
    let (_engine, snapshot) = load(&store);
    let hint = snapshot
        .to_snapshot_hint()
        .unwrap()
        .with_checkpoint_type(Some(hinted_type));
    // When the snapshot is built from it.
    let no_io = CountingEngine::new_no_io(Arc::new(SyncEngine::new()));
    let hinted = Snapshot::builder_for(ROOT)
        .with_snapshot_hint(hint)
        .build(&no_io)
        .unwrap();
    // Then naming and protocol decide, without I/O or an error.
    assert_eq!(
        hinted.reader().get_checkpoint_type(&no_io).unwrap(),
        Some(expected)
    );
}
