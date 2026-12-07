use std::collections::BTreeMap;

use bytes::Bytes;
use delta_kernel::arrow::array::{Array, RecordBatch};
use parquet::arrow::arrow_reader::{ArrowReaderOptions, ParquetRecordBatchReaderBuilder};

use super::{Action, Artifact, Decoded, Issue};
use crate::lint::metadata::Node;
use crate::lint::{Fact, PathSegment, RawCommit, Source, Subject};

pub(in crate::lint) fn decode(index: usize, artifact: &Artifact) -> Decoded {
    let mut result = Decoded {
        artifact: index,
        actions: Vec::new(),
        batches: Vec::new(),
        complete: true,
        unsupported: false,
        issues: Vec::new(),
        sources: Vec::new(),
    };
    let Some(bytes) = &artifact.bytes else {
        result.complete = false;
        let mut issue = Issue::violation(
            "checkpoint.container",
            artifact.origin(),
            "readable original artifact",
            artifact
                .read_error
                .clone()
                .unwrap_or_else(|| "original bytes unavailable".into()),
        );
        issue.blocked = true;
        result.issues.push(issue);
        return result;
    };
    result.complete &= artifact.read_error.is_none();
    if artifact.source.ends_with(".json") {
        json(artifact, bytes, &mut result);
    } else {
        parquet(artifact, bytes.clone(), &mut result);
    }
    result
}

/// Finds a cached decoder result in the original-artifact index order produced by acquisition.
pub(in crate::lint) fn find(decoded: &[Decoded], artifact: usize) -> Option<&Decoded> {
    decoded
        .binary_search_by_key(&artifact, |d| d.artifact)
        .ok()
        .map(|index| &decoded[index])
}

fn json(artifact: &Artifact, bytes: &[u8], result: &mut Decoded) {
    let raw = RawCommit {
        version: artifact.version.unwrap_or(0),
        source: artifact.source.clone(),
        bytes: bytes.to_vec(),
        last_modified: Some(artifact.file.last_modified),
    };
    let parsed = crate::lint::facts::prepare(std::slice::from_ref(&raw), raw.version);
    result.sources = parsed.sources;
    result.sources.push(Source {
        id: artifact.origin().source,
        bytes: bytes.to_vec(),
    });
    let schema = crate::lint::structure::action_schema();
    for commit in parsed.commits {
        let unsupported =
            commit
                .sources
                .iter()
                .flat_map(|source| &source.parsed)
                .any(|(_, value)| {
                    matches!(value, crate::lint::RawValue::Object(fields) if fields.iter()
                .any(|(key, _)| key == "contentRoot" || key == "checkpoint"))
                });
        if unsupported {
            result.unsupported = true;
            result.complete = false;
            let mut issue = Issue::violation(
                "checkpoint.container",
                artifact.origin(),
                "supported V1/V2 checkpoint",
                "AMT checkpoint is outside this inspection slice",
            );
            issue.blocked = true;
            result.issues.push(issue);
            return;
        }
        for source in &commit.sources {
            for (origin, reason) in &source.unclassified {
                if reason == "multiple known actions in one original line" {
                    continue;
                }
                result.complete = false;
                result.issues.push(Issue::violation(
                    "checkpoint.actions",
                    origin.clone(),
                    "one valid JSON action per line",
                    reason,
                ));
            }
        }
        let mut lines = BTreeMap::<_, Vec<_>>::new();
        for action in &commit.actions {
            lines
                .entry(action.origin.source.clone())
                .or_default()
                .push(action);
        }
        for (id, actions) in lines {
            let source = result.sources.iter().find(|source| source.id == id);
            let typed = schema
                .as_ref()
                .map_err(ToString::to_string)
                .and_then(|schema| {
                    crate::lint::structure::read_line(
                        source.map_or(&[][..], |s| s.bytes.as_slice()),
                        schema.clone(),
                    )
                    .map_err(|error| error.to_string())
                });
            let populated: Vec<_> = actions
                .iter()
                .filter(|action| action.value != crate::lint::RawValue::Null)
                .collect();
            if populated.len() != 1 {
                result.issues.push(Issue::violation(
                    "checkpoint.actions",
                    actions[0].origin.clone(),
                    "exactly one populated action per row",
                    format!("{} actions", populated.len()),
                ));
                result.complete = false;
            }
            for action in actions {
                if action.value == crate::lint::RawValue::Null {
                    continue;
                }
                if action.name == "remove"
                    && let crate::lint::RawValue::Object(fields) = &action.value
                {
                    for (key, value) in fields {
                        if matches!(key.as_str(), "stats" | "tags")
                            && *value != crate::lint::RawValue::Null
                        {
                            let mut origin = action.origin.clone();
                            origin.path.push(PathSegment::Key(key.clone()));
                            origin.unique &=
                                fields.iter().filter(|(name, _)| name == key).count() == 1;
                            origin.span = None;
                            result.issues.push(Issue::violation(
                                "checkpoint.fields",
                                origin,
                                "checkpoint removes omit non-null stats and tags",
                                key,
                            ));
                        }
                    }
                }
                if action.name == "protocol" {
                    result.issues.extend(
                        super::claims::feature_issues(
                            &action.value,
                            &action.origin,
                            action.ordinal,
                        )
                        .into_iter()
                        .map(|issue| Issue {
                            rule: "checkpoint.fields",
                            origin: issue.origin,
                            subject: issue.subject,
                            expected: issue.expected,
                            observed: issue.observed,
                            blocked: false,
                        }),
                    );
                }
                for issue in super::claims::action_issues(
                    &action.name,
                    &action.value,
                    action.origin.clone(),
                    action.ordinal,
                ) {
                    result.issues.push(Issue {
                        rule: "checkpoint.schema",
                        origin: issue.origin,
                        subject: issue.subject,
                        expected: issue.expected,
                        observed: issue.observed,
                        blocked: issue.kind == crate::lint::DiagnosticKind::Blocked,
                    });
                }
                let node = typed
                    .as_ref()
                    .ok()
                    .and_then(|batch| batch.column_by_name(&action.name))
                    .and_then(|array| Node::from_original(array.clone(), 0, action))
                    .or_else(|| {
                        if !matches!(action.name.as_str(), "metaData" | "protocol") {
                            return None;
                        }
                        let array = crate::lint::metadata::prepare::metadata_projection(
                            source?.bytes.as_slice(),
                            &action.name,
                            schema.as_ref().ok()?,
                        )
                        .ok()?;
                        Node::from_original(array, 0, action)
                    });
                if let Some(node) = node {
                    let node = if action.name == "metaData" {
                        crate::lint::metadata::prepare::metadata_documents(node)
                    } else {
                        node
                    };
                    result.actions.push(Action {
                        name: action.name.clone(),
                        node,
                    });
                } else {
                    result.complete = false;
                    result.actions.push(Action {
                        name: action.name.clone(),
                        node: source
                            .and_then(|source| {
                                crate::lint::visit::canonical::checkpoint_version_projection(
                                    &source.bytes,
                                    action,
                                )
                            })
                            .unwrap_or_else(|| Node {
                                fact: crate::lint::Fact::Unavailable {
                                    reason: "canonical typed action unavailable".into(),
                                    origins: vec![action.origin.clone()],
                                },
                                subject: crate::lint::Subject::Occurrence(
                                    crate::lint::EvidenceRef {
                                        origin: action.origin.clone(),
                                        ordinals: vec![action.ordinal],
                                    },
                                ),
                            }),
                    });
                    let mut issue = Issue::violation(
                        "checkpoint.schema",
                        action.origin.clone(),
                        "canonical typed action",
                        typed
                            .as_ref()
                            .err()
                            .cloned()
                            .unwrap_or_else(|| "typed action unavailable".into()),
                    );
                    issue.blocked = true;
                    result.issues.push(issue);
                }
            }
            if let Ok(batch) = typed {
                result.batches.push(batch);
            }
        }
    }
}

fn parquet(artifact: &Artifact, bytes: Bytes, result: &mut Decoded) {
    result.sources.push(Source {
        id: artifact.origin().source,
        bytes: bytes.to_vec(),
    });
    let builder = match ParquetRecordBatchReaderBuilder::try_new_with_options(
        bytes.clone(),
        ArrowReaderOptions::new().with_skip_arrow_metadata(true),
    ) {
        Ok(builder) => builder,
        Err(error) => {
            parquet_error(artifact, result, error);
            return;
        }
    };
    let metadata = builder.metadata();
    let file_rows = metadata.file_metadata().num_rows();
    let mut rows = Some(0_i64);
    let mut unsafe_metadata = file_rows < 0;
    let mut unsupported_columns = false;
    for group in metadata.row_groups() {
        rows = rows.and_then(|rows| rows.checked_add(group.num_rows()));
        unsafe_metadata |= group.num_rows() < 0;
        for column in group.columns() {
            let start = column
                .dictionary_page_offset()
                .unwrap_or(column.data_page_offset());
            let size = column.compressed_size();
            let end = start.checked_add(size);
            let external = column.file_path().is_some_and(|path| !path.is_empty());
            unsafe_metadata |= start < 0
                || size < 0
                || column.num_values() < 0
                || end.is_none_or(|end| !external && end > bytes.len() as i64);
            if external {
                let mut issue = Issue::violation(
                    "checkpoint.container",
                    artifact.origin(),
                    "in-object checkpoint column chunks",
                    "external column chunk is unsupported",
                );
                issue.blocked = true;
                result.issues.push(issue);
                unsupported_columns = true;
            }
        }
    }
    if unsafe_metadata || rows != Some(file_rows) {
        container_error(
            artifact,
            result,
            "invalid signed footer counts, column ranges, or row-group totals".into(),
        );
        return;
    }
    let declaration = RecordBatch::new_empty(builder.schema().clone());
    prepare_batch(&declaration, artifact, 0, result);
    if unsupported_columns {
        result.complete = false;
        return;
    }
    let mut reader = match builder.with_batch_size(1024).build() {
        Ok(reader) => reader,
        Err(error) => {
            parquet_error(artifact, result, error);
            return;
        }
    };
    let mut decoded_rows = 0_u64;
    for batch in &mut reader {
        match batch {
            Ok(batch) => {
                prepare_batch(&batch, artifact, decoded_rows as usize, result);
                decoded_rows += batch.num_rows() as u64;
                result.batches.push(batch);
            }
            Err(error) => container_error(artifact, result, error.to_string()),
        }
    }
    if result.complete && decoded_rows != file_rows as u64 {
        container_error(
            artifact,
            result,
            format!("footer rows {file_rows}, decoded rows {decoded_rows}"),
        );
    }
}

fn prepare_batch(batch: &RecordBatch, artifact: &Artifact, offset: usize, result: &mut Decoded) {
    if batch
        .schema()
        .fields()
        .iter()
        .enumerate()
        .any(|(index, field)| {
            matches!(field.name().as_str(), "contentRoot" | "checkpoint")
                && (0..batch.num_rows()).any(|row| !batch.column(index).is_null(row))
        })
    {
        result.unsupported = true;
        result.complete = false;
        return;
    }
    for issue in crate::lint::structure::artifact_issues(batch, &artifact.origin(), offset) {
        result.issues.push(Issue {
            rule: "checkpoint.schema",
            origin: issue.origin,
            subject: issue.subject,
            expected: issue.expected,
            observed: issue.observed,
            blocked: issue.kind == crate::lint::DiagnosticKind::Blocked,
        });
    }

    let schema = batch.schema();
    let mut names = BTreeMap::new();
    for field in schema.fields() {
        *names.entry(field.name()).or_insert(0) += 1;
    }
    for row in 0..batch.num_rows() {
        let first_action = result.actions.len();
        let mut populated = 0;
        for (column, field) in schema.fields().iter().enumerate() {
            if batch.column(column).is_null(row) {
                continue;
            }
            populated += 1;
            let mut origin = artifact.origin();
            origin.path = vec![
                PathSegment::Index(offset + row),
                PathSegment::Key(field.name().clone()),
            ];
            origin.unique = names.get(field.name()) == Some(&1);
            if let Some(mut node) = Node::from_arrow(batch.column(column).clone(), row, origin) {
                if let Subject::Occurrence(evidence) = &mut node.subject {
                    evidence.ordinals.push(column);
                }
                if field.name() == "metaData" {
                    node = crate::lint::metadata::prepare::metadata_documents(node);
                }
                if field.name() == "protocol" {
                    let mut issues = super::claims::typed_feature_issues(&node);
                    super::claims::prefix_ordinals(&mut issues, &[column]);
                    result.issues.extend(issues.into_iter().map(|issue| Issue {
                        rule: "checkpoint.fields",
                        origin: issue.origin,
                        subject: issue.subject,
                        expected: issue.expected,
                        observed: issue.observed,
                        blocked: false,
                    }));
                }
                result.actions.push(Action {
                    name: field.name().clone(),
                    node,
                });
            }
        }
        let actions = &mut result.actions[first_action..];
        let version_origins = actions
            .iter()
            .filter(|action| {
                action.name == "checkpointMetadata"
                    && action.node.origins().iter().any(|origin| !origin.unique)
            })
            .flat_map(|action| action.node.members())
            .filter(|(name, _)| name == "version")
            .flat_map(|(_, version)| version.origins().to_vec())
            .collect::<Vec<_>>();
        for action in actions {
            if action.node.origins().iter().all(|origin| origin.unique) {
                continue;
            }
            let mut origins = action.node.origins().to_vec();
            // The narrow header cache needs observed leaf anchors after parent qualification.
            if action.name == "checkpointMetadata" {
                origins.extend_from_slice(&version_origins);
            }
            action.node.fact = Fact::Ambiguous { origins };
        }
        if populated != 1 {
            let mut origin = artifact.origin();
            origin.path = vec![PathSegment::Index(offset + row)];
            result.issues.push(Issue::violation(
                "checkpoint.actions",
                origin,
                "exactly one populated action per row",
                format!("{populated} actions"),
            ));
            result.complete = false;
        }
    }
}

fn container_error(artifact: &Artifact, result: &mut Decoded, observed: String) {
    result.complete = false;
    result.issues.push(Issue::violation(
        "checkpoint.container",
        artifact.origin(),
        "valid complete Parquet container and all present page checksums",
        observed,
    ));
}

fn parquet_error(artifact: &Artifact, result: &mut Decoded, error: parquet::errors::ParquetError) {
    if matches!(error, parquet::errors::ParquetError::NYI(_)) {
        result.complete = false;
        let mut issue = Issue::violation(
            "checkpoint.container",
            artifact.origin(),
            "supported Parquet decoding",
            error.to_string(),
        );
        issue.blocked = true;
        result.issues.push(issue);
    } else {
        container_error(artifact, result, error.to_string());
    }
}
