//! Observes raw atomic commit history without reconciling actions across versions.

use delta_kernel::commit_range::{CommitOrdering, CommitRange, DeltaAction};
use delta_kernel::engine::to_json_bytes;
use delta_kernel::engine_data::FilteredEngineData;
use delta_kernel::{Engine, Snapshot};
use serde_json::{Value, json};

use super::{ObserverResult, compaction, error_observation, json_rows};

/// Records requested versions, action batches, timestamps, and actual range-read inputs.
pub(super) fn observe(
    request: &Value,
    table_root: &str,
    engine: &dyn Engine,
) -> ObserverResult<Vec<Value>> {
    let Some(queries) = request.get("commitRanges").and_then(Value::as_array) else {
        return Ok(Vec::new());
    };
    let shared = compaction::shared_engine(engine);
    queries
        .iter()
        .map(|query| {
            let start = query["startVersion"]
                .as_u64()
                .ok_or("missing range start")?;
            let end = query.get("endVersion").and_then(Value::as_u64);
            let descending = query.get("descending").and_then(Value::as_bool) == Some(true);
            let kinds = query["actions"]
                .as_array()
                .ok_or("missing action selection")?
                .iter()
                .map(action_kind)
                .collect::<ObserverResult<Vec<_>>>()?;
            let attempt = (|| -> ObserverResult<Value> {
                let mut builder =
                    if let Some(version) = query.get("snapshotVersion").and_then(Value::as_u64) {
                        let snapshot = Snapshot::builder_for(table_root)
                            .at_version(version)
                            .build(engine)?;
                        CommitRange::builder_from(snapshot, start)
                    } else {
                        CommitRange::builder_for(table_root, start)
                    };
                if let Some(end) = end {
                    builder = builder.with_end_version(end);
                }
                if descending {
                    builder = builder.with_ordering(CommitOrdering::DescendingOrder);
                }
                let range = builder.build(engine)?;
                let anchor = if descending {
                    range.end_version()
                } else {
                    range.start_version()
                };
                let seed = if query.get("seed").and_then(Value::as_bool) == Some(true) {
                    Some(
                        Snapshot::builder_for(table_root)
                            .at_version(anchor)
                            .build(engine)?,
                    )
                } else {
                    None
                };
                compaction::take_reads(engine)?;
                let mut commits = Vec::new();
                for commit in range.commits(shared.clone(), seed, &kinds)? {
                    let commit = commit?;
                    let actions =
                        json_rows(&to_json_bytes(commit.get_actions(engine)?.map(|batch| {
                            batch.map(FilteredEngineData::with_all_rows_selected)
                        }))?)?;
                    commits.push(
                        json!({"version": commit.version(), "timestamp": commit.timestamp(),
                    "actions": actions.into_iter().filter(|row| row.as_object()
                        .is_some_and(|fields| fields.values().any(|value| !value.is_null())))
                        .collect::<Vec<_>>()}),
                    );
                }
                Ok(
                    json!({"startVersion": range.start_version(), "endVersion": range.end_version(),
                "commits": commits}),
                )
            })();
            let mut observed = match attempt {
                Ok(value) => value,
                Err(error) => json!({"error": error_observation(error.as_ref())}),
            };
            observed["query"] = query.clone();
            observed["jsonReads"] = json!(compaction::take_reads(engine)?);
            Ok(observed)
        })
        .collect()
}

fn action_kind(value: &Value) -> ObserverResult<DeltaAction> {
    Ok(match value.as_str().ok_or("invalid action kind")? {
        "add" => DeltaAction::Add,
        "remove" => DeltaAction::Remove,
        "protocol" => DeltaAction::Protocol,
        "metaData" => DeltaAction::Metadata,
        "commitInfo" => DeltaAction::CommitInfo,
        "txn" => DeltaAction::SetTxn,
        "domainMetadata" => DeltaAction::DomainMetadata,
        "cdc" => DeltaAction::Cdc,
        _ => return Err("unsupported action kind".into()),
    })
}
