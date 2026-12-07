//! Prepares whole checkpoint instances and qualified operands for typed assertions.

use crate::lint::visit::typed::Diagnostics;
use std::collections::{BTreeMap, BTreeSet};

pub(in crate::lint) use super::Checkpoint;
use super::actions::file_key;
use super::{Artifact, Decoded};
use crate::lint::metadata::Kind;
use crate::lint::rules::RuleRun;
use crate::lint::{Disposition, Subject};

/// Groups original roots and referenced sidecars into complete logical instances.
pub(in crate::lint) fn prepare(artifacts: &[Artifact], decoded: &[Decoded]) -> Vec<Checkpoint> {
    let locations: BTreeMap<_, _> = artifacts
        .iter()
        .enumerate()
        .map(|(index, artifact)| (&artifact.file.location, index))
        .collect();
    let mut instances = BTreeMap::<(u64, String), Vec<usize>>::new();
    for (index, artifact) in artifacts
        .iter()
        .enumerate()
        .filter(|(_, a)| a.kind == "checkpoint")
    {
        if let Some(version) = artifact.version {
            let name = artifact
                .file
                .location
                .path()
                .rsplit('/')
                .next()
                .unwrap_or("");
            let segments: Vec<_> = name.split('.').collect();
            let key = if segments.len() == 5 && segments[2].len() == 10 && segments[3].len() == 10 {
                format!("multipart:{}", segments[3])
            } else {
                artifact.source.clone()
            };
            instances.entry((version, key)).or_default().push(index);
        }
    }
    instances
        .into_iter()
        .map(|((version, key), roots)| {
            let mut actions = Vec::new();
            let mut complete = true;
            for index in &roots {
                if let Some(d) = super::decode::find(decoded, *index) {
                    actions.extend(d.actions.clone());
                    complete &= d.complete;
                } else {
                    complete = false;
                }
            }
            if let Some(total) = key
                .strip_prefix("multipart:")
                .and_then(|n| n.parse::<u64>().ok())
            {
                let parts: BTreeSet<_> = roots
                    .iter()
                    .filter_map(|i| {
                        artifacts[*i]
                            .file
                            .location
                            .path()
                            .rsplit('/')
                            .next()?
                            .split('.')
                            .nth(2)?
                            .parse::<u64>()
                            .ok()
                    })
                    .collect();
                complete &= total > 1
                    && parts.len() as u64 == total
                    && parts.first() == Some(&1)
                    && parts.last() == Some(&total);
            }
            let roots_complete = complete;
            let v2 = actions
                .iter()
                .any(|a| a.name == "checkpointMetadata" || a.name == "sidecar")
                || roots.iter().any(|i| {
                    let name = artifacts[*i]
                        .file
                        .location
                        .path()
                        .rsplit('/')
                        .next()
                        .unwrap_or("");
                    name.ends_with(".json") || name.split('.').count() == 4
                });
            let mut sidecars = Vec::new();
            for action in &actions {
                if action.name != "sidecar" {
                    continue;
                }
                let Some(path) = action.node.field("path").string().map(str::to_owned) else {
                    complete = false;
                    continue;
                };
                let Some(root) = roots
                    .first()
                    .and_then(|i| artifacts[*i].file.location.join(".").ok())
                else {
                    continue;
                };
                match resolve_sidecar(&root, &path) {
                    Ok(location) => {
                        if let Some(index) = locations.get(&location).copied() {
                            sidecars.push(index);
                            complete &=
                                super::decode::find(decoded, index).is_some_and(|d| d.complete);
                        } else {
                            complete = false;
                        }
                    }
                    Err(_) => complete = false,
                }
            }
            let root_action_count = actions.len();
            for index in &sidecars {
                if let Some(d) = super::decode::find(decoded, *index) {
                    actions.extend(
                        d.actions
                            .iter()
                            .filter(|a| a.name == "add" || a.name == "remove")
                            .cloned(),
                    );
                }
            }
            let origin = artifacts[roots[0]].origin();
            Checkpoint {
                version,
                roots,
                sidecars,
                actions,
                complete,
                v2,
                roots_complete,
                root_action_count,
                origin,
            }
        })
        .collect()
}

/// Resolves a sidecar within the original table log namespace.
pub(in crate::lint) fn resolve_sidecar(
    log_root: &url::Url,
    path: &str,
) -> Result<url::Url, String> {
    let base = log_root.join("_sidecars/").map_err(|e| e.to_string())?;
    let url = base.join(path).map_err(|e| e.to_string())?;
    let decoded = percent_encoding::percent_decode_str(url.path()).collect::<Vec<_>>();
    let prefix = percent_encoding::percent_decode_str(base.path()).collect::<Vec<_>>();
    if url.scheme() != base.scheme()
        || url.host_str() != base.host_str()
        || url.port() != base.port()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || !decoded.starts_with(&prefix)
        || !url.path().ends_with(".parquet")
        || decoded
            .split(|b| *b == b'/')
            .any(|segment| segment == b".." || segment == b".")
    {
        return Err(
            "sidecar must resolve to a Parquet object within this table's _delta_log/_sidecars/"
                .into(),
        );
    }
    Ok(url)
}

/// Whether observed root evidence identifies an unsupported AMT checkpoint.
pub(in crate::lint) fn unsupported(checkpoint: &Checkpoint, decoded: &[Decoded]) -> bool {
    checkpoint
        .roots
        .iter()
        .any(|root| super::decode::find(decoded, *root).is_some_and(|d| d.unsupported))
        || checkpoint
            .root_actions()
            .iter()
            .filter(|action| action.name == "protocol")
            .any(|action| {
                action
                    .node
                    .field("writerFeatures")
                    .elements()
                    .iter()
                    .any(|feature| feature.string() == Some("adaptiveMetadata-preview"))
            })
}

/// Emits cached source issues for this requirement and retains unsupported-scope gaps.
pub(in crate::lint) fn begin(
    decoded: &[Decoded],
    checkpoint: &Checkpoint,
    run: &mut RuleRun<'_>,
) -> bool {
    for index in checkpoint.roots.iter().chain(&checkpoint.sidecars) {
        if let Some(d) = super::decode::find(decoded, *index) {
            for issue in &d.issues {
                if issue.rule == run.id {
                    issue.emit(run);
                }
            }
        }
    }
    if unsupported(checkpoint, decoded) {
        run.block(
            Subject::Artifact(checkpoint.origin.source.source.clone()),
            std::slice::from_ref(&checkpoint.origin),
            "AMT checkpoint is outside this inspection slice",
        );
        return false;
    }
    true
}

/// Closes only the measured whole-instance population for this requirement.
pub(in crate::lint) fn finish(checkpoint: &Checkpoint, run: &mut RuleRun<'_>) {
    let subject = Subject::Artifact(checkpoint.origin.source.source.clone());
    if !checkpoint.complete {
        run.block(
            subject,
            std::slice::from_ref(&checkpoint.origin),
            "checkpoint instance or action population is incomplete",
        );
    } else {
        run.finish_subject(subject, Disposition::Evaluated);
    }
}

/// Projects filename layout facts once for the instance's structural checks.
pub(in crate::lint) fn layout_parts(
    artifacts: &[Artifact],
    checkpoint: &Checkpoint,
) -> Vec<(crate::lint::Location, bool, Option<u64>, String)> {
    checkpoint
        .roots
        .iter()
        .map(|index| {
            let artifact = &artifacts[*index];
            let parts: Vec<_> = artifact
                .file
                .location
                .path()
                .rsplit('/')
                .next()
                .unwrap_or("")
                .split('.')
                .collect();
            (
                artifact.origin(),
                parts.len() == 5,
                if parts.len() == 5 {
                    parts[3].parse().ok()
                } else {
                    None
                },
                if parts.len() == 5 {
                    parts[3].to_owned()
                } else {
                    String::new()
                },
            )
        })
        .collect()
}

/// Visits independently qualified protocol leaves without requiring a whole Protocol constructor.
pub(in crate::lint) fn protocol_operands(
    checkpoint: &Checkpoint,
    feature: &str,
    run: &mut RuleRun<'_>,
    versions: impl Fn(&str, i64, &mut Diagnostics<'_, '_>),
    features: impl Fn(bool, bool, &mut Diagnostics<'_, '_>),
) {
    let protocols: Vec<_> = checkpoint
        .root_actions()
        .iter()
        .filter(|a| a.name == "protocol")
        .collect();
    let [protocol] = protocols.as_slice() else {
        run.block(
            Subject::Artifact(checkpoint.origin.source.source.clone()),
            std::slice::from_ref(&checkpoint.origin),
            "V2 eligibility needs one qualified root protocol",
        );
        return;
    };
    let protocol = &protocol.node;
    for field in ["minReaderVersion", "minWriterVersion"] {
        let node = protocol.field(field);
        if let Some(value) = node.integer() {
            versions(
                field,
                value,
                &mut Diagnostics::from_prepared(&node, protocol, run),
            );
        } else {
            node.block(run, "V2 protocol version is unavailable");
        }
    }
    for field in ["readerFeatures", "writerFeatures"] {
        let node = protocol.field(field);
        if node.absent() || node.null() {
            features(
                false,
                true,
                &mut Diagnostics::from_prepared(&node, protocol, run),
            );
        } else if node.kind(Kind::Array) {
            let entries = node.elements();
            let found = entries.iter().any(|n| n.string() == Some(feature));
            if found || entries.iter().all(|n| n.string().is_some()) {
                features(
                    found,
                    false,
                    &mut Diagnostics::from_prepared(&node, protocol, run),
                );
            } else {
                node.block(run, "V2 feature list contains unavailable entries");
            }
        } else {
            node.block(run, "V2 feature list is unavailable");
        }
    }
}

/// Visits qualified file identities in original occurrence order with explicit local scratch.
pub(in crate::lint) fn file_identities<S>(
    checkpoint: &Checkpoint,
    scratch: &mut S,
    run: &mut RuleRun<'_>,
    path_check: impl Fn(&str, &mut S, &mut Diagnostics<'_, '_>),
    key_check: impl Fn(&str, super::actions::FileKey, &mut S, &mut Diagnostics<'_, '_>),
) {
    for action in &checkpoint.actions {
        if action.name == "add"
            && let Some(path) = action.node.field("path").string()
        {
            path_check(
                path,
                scratch,
                &mut Diagnostics::from_prepared(&action.node, &action.node, run),
            );
        }
        if (action.name == "add" || action.name == "remove")
            && let Some(key) = file_key(&action.node)
        {
            key_check(
                &action.name,
                key,
                scratch,
                &mut Diagnostics::from_prepared(&action.node, &action.node, run),
            );
        }
    }
}

/// Visits original action kinds, with source qualification and field mechanics kept internal.
pub(in crate::lint) fn action_fields(
    checkpoint: &Checkpoint,
    decoded: &[Decoded],
    artifacts: &[Artifact],
    run: &mut RuleRun<'_>,
    kind: impl Fn(&str, &mut Diagnostics<'_, '_>),
    omitted: impl Fn(&str, &mut Diagnostics<'_, '_>),
    domain_and_tags: (
        impl Fn(bool, &mut Diagnostics<'_, '_>),
        impl Fn(u64, u64, &mut Diagnostics<'_, '_>),
    ),
) {
    let (removed_domain, tags) = domain_and_tags;
    for action in &checkpoint.actions {
        let node = &action.node;
        if action.name == "remove"
            && node
                .origins()
                .first()
                .is_some_and(|o| o.source.first_line == 0)
        {
            for key in ["stats", "tags"] {
                let field = node.field(key);
                if !field.absent() && !field.null() {
                    omitted(key, &mut Diagnostics::from_prepared(&field, node, run));
                }
            }
        }
        if action.name == "checkpointMetadata" {
            header_tags(node, checkpoint, decoded, artifacts, run, &tags);
        }
        kind(
            &action.name,
            &mut Diagnostics::from_prepared(node, node, run),
        );
        if action.name == "domainMetadata"
            && let Some(value) = node.field("removed").boolean()
        {
            let field = node.field("removed");
            removed_domain(value, &mut Diagnostics::from_prepared(&field, node, run));
        }
    }
}

/// Resolves sidecar paths and qualified leaf measurements once for their typed assertions.
pub(in crate::lint) fn sidecar_operands(
    artifacts: &[Artifact],
    decoded: &[Decoded],
    checkpoint: &Checkpoint,
    run: &mut RuleRun<'_>,
    path_check: impl Fn(std::result::Result<&url::Url, &str>, bool, &mut Diagnostics<'_, '_>),
    size_check: impl Fn(i64, u64, &mut Diagnostics<'_, '_>),
    action_check: impl Fn(&str, &mut Diagnostics<'_, '_>),
) {
    let locations: BTreeMap<_, _> = checkpoint
        .sidecars
        .iter()
        .map(|i| (&artifacts[*i].file.location, &artifacts[*i]))
        .collect();
    let mut seen = BTreeSet::new();
    for action in checkpoint
        .root_actions()
        .iter()
        .filter(|a| a.name == "sidecar")
    {
        let node = &action.node;
        let path = node.field("path");
        if !path.require(Kind::String, true, run) {
            continue;
        }
        let resolved = artifacts[checkpoint.roots[0]]
            .file
            .location
            .join(".")
            .map_err(|e| e.to_string())
            .and_then(|base| resolve_sidecar(&base, path.string().unwrap_or("")));
        match resolved {
            Err(error) => path_check(
                Err(&error),
                false,
                &mut Diagnostics::from_prepared(&path, node, run),
            ),
            Ok(url) => {
                let repeated = !seen.insert(url.clone());
                path_check(
                    Ok(&url),
                    repeated,
                    &mut Diagnostics::from_prepared(&path, node, run),
                );
                if let Some(artifact) = locations.get(&url) {
                    let size = node.field("sizeInBytes");
                    if size.require(Kind::Integer, true, run)
                        && let (Some(value), Some(bytes)) = (size.integer(), &artifact.bytes)
                    {
                        size_check(
                            value,
                            bytes.len() as u64,
                            &mut Diagnostics::from_prepared(&size, node, run),
                        );
                    }
                }
            }
        }
        node.field("modificationTime")
            .require(Kind::Integer, true, run);
    }
    for index in &checkpoint.sidecars {
        if let Some(source) = super::decode::find(decoded, *index) {
            for action in &source.actions {
                action_check(
                    &action.name,
                    &mut Diagnostics::from_prepared(&action.node, &action.node, run),
                );
            }
        }
    }
}

/// Supplies prepared filename operands at the original component anchor.
pub(in crate::lint) fn layout_operands(
    checkpoint: &Checkpoint,
    parts: &[(crate::lint::Location, bool, Option<u64>, String)],
    run: &mut RuleRun<'_>,
    check: impl Fn(bool, Option<u64>, &str, &mut Diagnostics<'_, '_>),
) {
    for (origin, multipart, total, token) in parts {
        let node = crate::lint::metadata::Node {
            subject: Subject::Artifact(checkpoint.origin.source.source.clone()),
            fact: crate::lint::Fact::Absent {
                origins: vec![origin.clone()],
            },
        };
        check(
            *multipart,
            *total,
            token,
            &mut Diagnostics::from_prepared(&node, &node, run),
        );
    }
}

fn header_tags(
    header: &crate::lint::metadata::Node,
    checkpoint: &Checkpoint,
    decoded: &[Decoded],
    artifacts: &[Artifact],
    run: &mut RuleRun<'_>,
    compare: &impl Fn(u64, u64, &mut Diagnostics<'_, '_>),
) {
    let tags = header.field("tags");
    if tags.absent() || tags.null() {
        return;
    }
    if !tags.kind(Kind::Object) {
        tags.block(run, "checkpoint header tags are unavailable");
        return;
    }
    let sidecar_rows = checkpoint
        .complete
        .then(|| {
            checkpoint.sidecars.iter().try_fold(0_u64, |sum, index| {
                let source = super::decode::find(decoded, *index)?;
                source
                    .batches
                    .iter()
                    .try_fold(sum, |sum, batch| sum.checked_add(batch.num_rows() as u64))
            })
        })
        .flatten();
    let sidecar_bytes = checkpoint
        .complete
        .then(|| {
            checkpoint.sidecars.iter().try_fold(0_u64, |sum, index| {
                sum.checked_add(artifacts[*index].bytes.as_ref()?.len() as u64)
            })
        })
        .flatten();
    let add_count = checkpoint.complete.then(|| {
        checkpoint
            .actions
            .iter()
            .filter(|a| a.name == "add")
            .count() as u64
    });
    for (key, expected) in [
        ("sidecarNumActions", sidecar_rows),
        ("sidecarSizeInBytes", sidecar_bytes),
        ("numOfAddFiles", add_count),
    ] {
        let claim = tags.field(key);
        if claim.absent() {
            continue;
        }
        if claim.uncertain() {
            claim.block(run, "checkpoint aggregate tag is ambiguous or unavailable");
            continue;
        }
        let value = claim
            .string()
            .and_then(|s| s.parse::<i64>().ok())
            .and_then(|n| u64::try_from(n).ok());
        match (value, expected) {
            (None, _) => claim.violation(
                run,
                "nonnegative Long encoded as a tag string",
                "invalid count or byte tag",
            ),
            (Some(value), Some(expected)) => compare(
                value,
                expected,
                &mut Diagnostics::from_prepared(&claim, header, run),
            ),
            (Some(_), None) => claim.block(
                run,
                "checkpoint population or checked aggregate is unavailable",
            ),
        }
    }
    let schema = tags.field("sidecarFileSchema");
    if !schema.absent() {
        schema.block(
            run,
            "sidecarFileSchema tag comparison with every original footer is not implemented",
        );
    }
}
