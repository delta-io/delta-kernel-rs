use rstest::rstest;
use serde_json::{Value, json};

use super::*;
use crate::Error;
use crate::committer::{Committer as _, FileSystemCommitter};
use crate::engine::sync::SyncEngine;
use crate::snapshot::SnapshotRef;

type Result<T> = crate::Result<T>;

/// A table at version 0 with the given actions, and winners written after it.
struct TestTable {
    engine: SyncEngine,
    url: url::Url,
    log: std::path::PathBuf,
    snapshot: SnapshotRef,
    _dir: tempfile::TempDir,
}

impl TestTable {
    fn new(base: &[Value]) -> Result<Self> {
        let dir = tempfile::tempdir().map_err(KernelError::from)?;
        let url = url::Url::from_directory_path(dir.path()).unwrap();
        let log = dir.path().join("_delta_log");
        std::fs::create_dir(&log).map_err(KernelError::from)?;
        write_commit(&log, 0, base)?;
        let engine = SyncEngine::new();
        let snapshot = Snapshot::builder_for(url.as_str()).build(&engine)?;
        Ok(Self {
            engine,
            url,
            log,
            snapshot,
            _dir: dir,
        })
    }

    /// Writes the winners at versions 1 to n, then reads their facts.
    fn winner_facts(&self, winners: &[Vec<Value>]) -> Result<Vec<WinnerFacts>> {
        for (index, actions) in winners.iter().enumerate() {
            write_commit(&self.log, index as Version + 1, actions)?;
        }
        let winners = FileSystemCommitter::new().get_winning_commits(&self.engine, &self.url, 1)?;
        Ok(read_winner_facts(&self.engine, &self.snapshot, &winners)?)
    }
}

fn write_commit(log: &std::path::Path, version: Version, actions: &[Value]) -> Result<()> {
    let lines: Vec<String> = actions.iter().map(Value::to_string).collect();
    std::fs::write(log.join(format!("{version:020}.json")), lines.join("\n"))
        .map_err(KernelError::from)?;
    Ok(())
}

fn schema(names: &[&str]) -> Value {
    let fields: Vec<Value> = names
        .iter()
        .map(|name| json!({"name": name, "type": "string", "nullable": true, "metadata": {}}))
        .collect();
    json!({"type": "struct", "fields": fields})
}

fn protocol(min_reader: i32, min_writer: i32) -> Value {
    json!({"protocol": {"minReaderVersion": min_reader, "minWriterVersion": min_writer}})
}

fn features(reader: &[&str], writer: &[&str]) -> Value {
    json!({"protocol": {
        "minReaderVersion": 3, "minWriterVersion": 7,
        "readerFeatures": reader, "writerFeatures": writer,
    }})
}

fn metadata(schema: &Value, partitions: &[&str], configuration: &[(&str, &str)]) -> Value {
    let configuration: serde_json::Map<String, Value> = configuration
        .iter()
        .map(|(key, value)| (key.to_string(), json!(value)))
        .collect();
    json!({"metaData": {
        "id": "test-table",
        "format": {"provider": "parquet", "options": {}},
        "schemaString": schema.to_string(),
        "partitionColumns": partitions,
        "configuration": configuration,
        "createdTime": 0,
    }})
}

fn commit_info(fields: Value) -> Value {
    json!({"commitInfo": fields})
}

fn add(path: &str) -> Value {
    json!({"add": {"path": path, "partitionValues": {}, "dataChange": true}})
}

fn txn(app_id: &str) -> Value {
    json!({"txn": {"appId": app_id, "version": 1}})
}

fn domain(name: &str, removed: bool) -> Value {
    json!({"domainMetadata": {"domain": name, "configuration": "{}", "removed": removed}})
}

/// A table with a legacy protocol and two columns, and no partition columns.
fn base() -> Vec<Value> {
    vec![protocol(1, 2), metadata(&schema(&["id", "name"]), &[], &[])]
}

#[test]
fn reads_one_entry_per_winner_in_version_order() -> Result<()> {
    let table = TestTable::new(&base())?;

    let facts = table.winner_facts(&[
        vec![commit_info(json!({"operation": "WRITE"})), add("a.parquet")],
        vec![txn("app")],
        vec![commit_info(json!({"operation": "DELETE"}))],
    ])?;

    assert_eq!(
        facts.iter().map(|fact| fact.version).collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    assert_eq!(facts[2].operation.as_deref(), Some("DELETE"));
    Ok(())
}

#[rstest]
#[case::no_commit_info(vec![add("a.parquet")], None, false)]
#[case::blind_append(
    vec![commit_info(json!({"operation": "WRITE", "isBlindAppend": true}))],
    Some("WRITE"),
    true
)]
#[case::not_a_blind_append(
    vec![commit_info(json!({"operation": "WRITE", "isBlindAppend": false}))],
    Some("WRITE"),
    false
)]
#[case::no_operation(vec![commit_info(json!({"isBlindAppend": true}))], None, true)]
fn reads_the_commit_info_fields(
    #[case] actions: Vec<Value>,
    #[case] operation: Option<&str>,
    #[case] is_blind_append: bool,
) -> Result<()> {
    let facts = TestTable::new(&base())?.winner_facts(&[actions])?;

    assert_eq!(facts[0].operation.as_deref(), operation);
    assert_eq!(facts[0].is_blind_append, is_blind_append);
    Ok(())
}

#[rstest]
fn marks_a_manifest_commit(#[values(true, false)] has_checkpoint: bool) -> Result<()> {
    let checkpoint = json!({"checkpoint": [{"checkpointMetadata": {"version": 1}}]});
    let action = if has_checkpoint {
        checkpoint
    } else {
        add("a.parquet")
    };

    let facts = TestTable::new(&base())?.winner_facts(&[vec![action]])?;

    assert_eq!(facts[0].is_manifest_commit, has_checkpoint);
    Ok(())
}

#[test]
fn reads_app_ids_and_domains_in_file_order() -> Result<()> {
    let facts = TestTable::new(&base())?.winner_facts(&[vec![
        txn("b"),
        domain("y.config", false),
        txn("a"),
        domain("x.config", true),
    ]])?;

    assert_eq!(facts[0].app_ids, ["b", "a"]);
    assert_eq!(
        facts[0].domains,
        [
            DomainChange {
                domain: "y.config".to_string(),
                removed: false,
            },
            DomainChange {
                domain: "x.config".to_string(),
                removed: true,
            },
        ]
    );
    Ok(())
}

#[test]
fn a_winner_without_protocol_or_metadata_has_no_change() -> Result<()> {
    let facts = TestTable::new(&base())?.winner_facts(&[vec![add("a.parquet")]])?;

    assert_eq!(facts[0].protocol, None);
    assert_eq!(facts[0].metadata, None);
    Ok(())
}

#[test]
fn protocol_change_reports_a_feature_removed_then_added_again() -> Result<()> {
    let table = TestTable::new(&[
        features(&[], &["appendOnly", "domainMetadata"]),
        metadata(&schema(&["id", "name"]), &[], &[]),
    ])?;

    let facts = table.winner_facts(&[
        vec![features(&[], &["domainMetadata"])],
        vec![features(&[], &["appendOnly", "domainMetadata"])],
    ])?;

    assert_eq!(
        facts[0].protocol,
        Some(ProtocolChange {
            added_features: vec![],
            removed_features: vec!["appendOnly".to_string()],
        })
    );
    assert_eq!(
        facts[1].protocol,
        Some(ProtocolChange {
            added_features: vec!["appendOnly".to_string()],
            removed_features: vec![],
        })
    );
    Ok(())
}

#[test]
fn protocol_change_from_a_legacy_protocol_counts_the_implied_features() -> Result<()> {
    // A legacy writer version 2 implies `appendOnly` and `invariants`.
    let facts = TestTable::new(&base())?.winner_facts(&[
        vec![features(&[], &["appendOnly", "invariants"])],
        vec![features(
            &[],
            &["appendOnly", "invariants", "domainMetadata"],
        )],
    ])?;

    assert_eq!(
        facts[0].protocol,
        Some(ProtocolChange {
            added_features: vec![],
            removed_features: vec![],
        })
    );
    assert_eq!(
        facts[1].protocol,
        Some(ProtocolChange {
            added_features: vec!["domainMetadata".to_string()],
            removed_features: vec![],
        })
    );
    Ok(())
}

#[rstest]
#[case::new_schema(&["id", "name", "v"], &[], true, false)]
#[case::new_partition_columns(&["id", "name"], &["name"], false, true)]
#[case::unchanged_metadata(&["id", "name"], &[], false, false)]
fn metadata_change_flags_the_changed_parts(
    #[case] columns: &[&str],
    #[case] partitions: &[&str],
    #[case] schema_changed: bool,
    #[case] partition_columns_changed: bool,
) -> Result<()> {
    let facts = TestTable::new(&base())?.winner_facts(&[vec![metadata(
        &schema(columns),
        partitions,
        &[],
    )]])?;

    assert_eq!(
        facts[0].metadata,
        Some(MetadataChange {
            schema_changed,
            partition_columns_changed,
            changed_property_keys: vec![],
            identity_only: false,
        })
    );
    Ok(())
}

#[test]
fn metadata_change_lists_added_removed_and_changed_keys_sorted() -> Result<()> {
    let table = TestTable::new(&[
        protocol(1, 2),
        metadata(
            &schema(&["id", "name"]),
            &[],
            &[("a", "1"), ("b", "2"), ("c", "3")],
        ),
    ])?;

    let facts = table.winner_facts(&[vec![metadata(
        &schema(&["id", "name"]),
        &[],
        &[("d", "4"), ("b", "9"), ("a", "1")],
    )]])?;

    assert_eq!(
        facts[0]
            .metadata
            .as_ref()
            .map(|m| m.changed_property_keys.clone()),
        Some(vec!["b".to_string(), "c".to_string(), "d".to_string()])
    );
    Ok(())
}

#[rstest]
#[case::exact_value("true", true)]
#[case::other_case("True", false)]
#[case::other_value("false", false)]
fn identity_only_matches_the_tag_value_exactly(
    #[case] tag: &str,
    #[case] identity_only: bool,
) -> Result<()> {
    let facts = TestTable::new(&base())?.winner_facts(&[vec![
        commit_info(json!({"operation": "WRITE", "tags": {IDENTITY_TAG: tag}})),
        metadata(&schema(&["id", "name", "v"]), &[], &[]),
    ]])?;

    assert_eq!(
        facts[0].metadata.as_ref().map(|m| m.identity_only),
        Some(identity_only)
    );
    Ok(())
}

#[test]
fn identity_tag_without_a_metadata_action_gives_no_metadata_change() -> Result<()> {
    let facts = TestTable::new(&base())?.winner_facts(&[vec![commit_info(
        json!({"operation": "WRITE", "tags": {IDENTITY_TAG: "true"}}),
    )]])?;

    assert_eq!(facts[0].metadata, None);
    Ok(())
}

#[rstest]
#[case::no_action(vec![], "it has no action")]
#[case::only_an_unknown_action(
    vec![json!({"sidecar": {"path": "s.parquet"}})],
    "it has no action"
)]
#[case::two_commit_infos(
    vec![commit_info(json!({})), commit_info(json!({"operation": "DELETE"}))],
    "more than one commitInfo action"
)]
#[case::domain_without_name(
    vec![json!({"domainMetadata": {"removed": false}})],
    "domainMetadata.domain"
)]
#[case::domain_without_removed_flag(
    vec![json!({"domainMetadata": {"domain": "app.d"}})],
    "domainMetadata.removed"
)]
#[case::txn_without_app_id(vec![json!({"txn": {"version": 1}})], "txn.appId")]
#[case::metadata_without_id(vec![json!({"metaData": {}})], "its metaData action has no id")]
#[case::schema_that_does_not_parse(
    vec![json!({"metaData": {
        "id": "t", "format": {"provider": "parquet", "options": {}},
        "schemaString": "not json", "partitionColumns": [], "configuration": {},
    }})],
    "its schema doesn't parse"
)]
#[case::protocol_without_min_reader_version(
    vec![json!({"protocol": {"minWriterVersion": 2}})],
    "its protocol action has no minReaderVersion"
)]
#[case::invalid_protocol_version(vec![protocol(0, 2)], "min_reader_version must be >= 1")]
fn fails_for_a_malformed_winner(#[case] actions: Vec<Value>, #[case] detail: &str) -> Result<()> {
    let table = TestTable::new(&base())?;

    let error = table.winner_facts(&[actions]).unwrap_err();

    assert!(
        matches!(&error, Error::Kernel(KernelError::InvalidLogSegment(message))
            if message.contains("version 1") && message.contains(detail)),
        "unexpected error: {error}"
    );
    Ok(())
}

#[test]
fn fails_for_a_winner_file_that_is_not_json() -> Result<()> {
    let table = TestTable::new(&base())?;
    std::fs::write(table.log.join(format!("{:020}.json", 1)), "{not json")
        .map_err(KernelError::from)?;
    let winners = FileSystemCommitter::new().get_winning_commits(&table.engine, &table.url, 1)?;

    let result = read_winner_facts(&table.engine, &table.snapshot, &winners);

    let Err(error) = result else {
        panic!("expected a JSON error, got {result:?}")
    };
    let message = error.to_string();
    assert!(message.contains("winning commit at version 1"), "{message}");
    assert!(message.contains("Json error"), "{message}");
    Ok(())
}

#[test]
fn visitor_getter_groups_match_the_read_leaves() {
    // The visitor reads its getters by position: protocol [..4], metadata [4..13], and the
    // txn, domain and commit fields [13..].
    let leaves = READ_LEAVES.as_ref().0;
    let names: Vec<String> = leaves.iter().map(|name| name.path().join(".")).collect();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    assert_eq!(names.len(), 19);
    assert_eq!(
        names[..4],
        [
            "protocol.minReaderVersion",
            "protocol.minWriterVersion",
            "protocol.readerFeatures",
            "protocol.writerFeatures",
        ]
    );
    assert_eq!(names[4], "metaData.id");
    assert_eq!(names[12], "metaData.configuration");
    assert_eq!(
        names[13..],
        [
            "txn.appId",
            "domainMetadata.domain",
            "domainMetadata.removed",
            "commitInfo.operation",
            "commitInfo.isBlindAppend",
            "commitInfo.tags.delta.identity.schemaUpdate",
        ]
    );
}
