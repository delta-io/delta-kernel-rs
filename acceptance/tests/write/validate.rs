//! Compare replayed snapshots using DAT's portable writer rules. Table IDs, creation times
//! and column mapping IDs and physical names differ between independently created tables.

use std::collections::BTreeMap;
use std::sync::Arc;

use acceptance::acceptance_workloads::TestCase;
use acceptance::acceptance_workloads::validation::validate_read_result_with;
use acceptance::acceptance_workloads::workload::{
    SnapshotResult, execute_read_workload, execute_snapshot_workload,
};
use datatest_stable::Result;
use delta_kernel::Engine;
use delta_kernel_workloads::models::{SnapshotExpected, SnapshotExpectedSuccess, Spec};
use serde_json::Value;
use url::Url;

use super::data::open_parquet;
use super::{Operation, WriteSpec};

pub(super) fn actions(
    op: &Operation,
    snapshot: &delta_kernel::SnapshotRef,
    engine: &dyn Engine,
) -> Result<()> {
    if let Operation::Commit {
        txn,
        add_domain_metadata,
        remove_domain_metadata,
        ..
    } = op
    {
        let reader = snapshot.reader();
        if let Some(txn) = txn {
            assert_eq!(
                reader.get_app_id_version(&txn.app_id, engine)?,
                Some(txn.version)
            );
        }
        for domain in add_domain_metadata {
            assert_eq!(
                reader.get_domain_metadata(&domain.domain, engine)?.as_ref(),
                Some(&domain.configuration)
            );
        }
        for domain in remove_domain_metadata {
            assert_eq!(reader.get_domain_metadata(domain, engine)?, None);
        }
    }
    Ok(())
}

pub(super) fn validate(
    spec: &WriteSpec,
    cases: &[TestCase],
    engine: Arc<dyn Engine>,
    root: &Url,
) -> Result<()> {
    for case in cases {
        match &case.spec {
            Spec::Read(read) => {
                let result = execute_read_workload(engine.clone(), root, read);
                validate_read_result_with(
                    result,
                    &case.expected_dir(),
                    read.expected.as_ref().ok_or("missing read expectation")?,
                    open_parquet,
                )
                .map_err(|e| format!("{}: {e}", case.workload_name))?;
            }
            Spec::SnapshotConstruction(snapshot) => {
                let result = execute_snapshot_workload(engine.clone(), root, snapshot)?;
                let Some(SnapshotExpected::Success { expected }) = &snapshot.expected else {
                    return Err("expected a successful write snapshot".into());
                };
                let version = match &snapshot.time_travel {
                    Some(t) => t.as_version()?,
                    None => spec.commits.len() as u64 - 1,
                };
                assert_eq!(result.version, version);
                let commits = spec
                    .commits
                    .get(..=version as usize)
                    .ok_or("invalid snapshot version")?;
                validate_snapshot(&result, expected, commits)?;
            }
        }
    }
    Ok(())
}

fn validate_snapshot(
    result: &SnapshotResult,
    expected: &SnapshotExpectedSuccess,
    commits: &[Operation],
) -> Result<()> {
    let protocol = &result.protocol;
    let required = &expected.protocol;
    assert!(protocol.min_reader_version() >= required.min_reader_version());
    assert!(protocol.min_writer_version() >= required.min_writer_version());
    for (actual, expected) in [
        (protocol.reader_features(), required.reader_features()),
        (protocol.writer_features(), required.writer_features()),
    ] {
        for feature in expected.unwrap_or_default() {
            assert!(
                actual.unwrap_or_default().contains(feature),
                "missing {feature:?} in {protocol:?}"
            );
        }
    }
    let metadata = &result.metadata;
    let reference = &expected.metadata;
    assert_eq!(metadata.format_provider(), reference.format_provider());
    assert_eq!(metadata.format_options(), reference.format_options());
    assert_eq!(metadata.partition_columns(), reference.partition_columns());
    assert_eq!(
        logical_schema(metadata.schema_string())?,
        logical_schema(reference.schema_string())?
    );

    // Only properties named by the recipe are portable across writers.
    let mut declared = BTreeMap::new();
    for commit in commits {
        match commit {
            Operation::CreateTable { properties, .. }
            | Operation::Commit {
                table_properties: properties,
                ..
            } => {
                declared.extend(properties.iter().map(|(k, v)| (k, Some(v))));
            }
            Operation::UpdateProperties { set, remove } => {
                declared.extend(set.iter().map(|(k, v)| (k, Some(v))));
                declared.extend(remove.iter().map(|k| (k, None)));
            }
            _ => {}
        }
    }
    for (key, value) in declared {
        if !key.starts_with("delta.feature.") {
            assert_eq!(metadata.configuration().get(key), value, "property {key}");
        }
    }
    Ok(())
}

fn logical_schema(schema: &str) -> Result<Value> {
    fn normalize(value: &mut Value) {
        match value {
            Value::Object(map) => {
                if let Some(Value::Object(md)) = map.get_mut("metadata") {
                    md.remove("delta.columnMapping.id");
                    md.remove("delta.columnMapping.physicalName");
                }
                map.values_mut().for_each(normalize);
            }
            Value::Array(values) => values.iter_mut().for_each(normalize),
            _ => {}
        }
    }
    let mut schema = serde_json::from_str(schema)?;
    normalize(&mut schema);
    Ok(schema)
}
