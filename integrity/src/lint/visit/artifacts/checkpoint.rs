//! Finished checks over whole checkpoint instances and independently replayed state.

use crate::lint::artifacts::actions::FileKey;
use std::collections::BTreeSet;
use std::sync::LazyLock;

use super::{CheckpointFrame, CheckpointRoot, visit_checkpoints};
use crate::lint::artifacts::{checkpoint, compare, replay};
use crate::lint::visit::typed::{Diagnostics, Finished, Provider, State};

/// Requests the already prepared whole-instance source and population analyses.
pub(in crate::lint) struct CheckpointEvidence;
impl Provider<CheckpointRoot> for CheckpointEvidence {
    type Value<'a> = &'a CheckpointFrame<'a>;
    fn get<'a>(frame: &'a CheckpointFrame<'_>) -> Result<Self::Value<'a>, String> {
        Ok(frame)
    }
}

/// Requests independently replayed state at this checkpoint's exact version.
pub(in crate::lint) struct ExpectedCheckpoint;
impl Provider<CheckpointRoot> for ExpectedCheckpoint {
    type Value<'a> = (&'a replay::State, &'a CheckpointFrame<'a>);
    fn get<'a>(frame: &'a CheckpointFrame<'_>) -> Result<Self::Value<'a>, String> {
        if frame.expected.and_then(|s| s.version) != Some(frame.checkpoint.version) {
            return Err("original state at checkpoint version unavailable".into());
        }
        Ok((
            frame
                .expected
                .ok_or("original state at checkpoint version unavailable")?,
            frame,
        ))
    }
}

/// Finishes the existing checkpoint container requirement.
pub(in crate::lint) fn container() -> &'static dyn Finished<CheckpointRoot> {
    static CHECK: LazyLock<Box<dyn Finished<CheckpointRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_checkpoints()
                .with_state(CheckpointEvidence)
                .assert_checkpoint(cached_source),
        )
    });
    CHECK.as_ref()
}

/// Finishes the existing checkpoint actions requirement.
pub(in crate::lint) fn actions() -> &'static dyn Finished<CheckpointRoot> {
    static CHECK: LazyLock<Box<dyn Finished<CheckpointRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_checkpoints()
                .with_state(CheckpointEvidence)
                .assert_checkpoint(cached_source),
        )
    });
    CHECK.as_ref()
}

/// Finishes the existing checkpoint schema requirement.
pub(in crate::lint) fn schema() -> &'static dyn Finished<CheckpointRoot> {
    static CHECK: LazyLock<Box<dyn Finished<CheckpointRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_checkpoints()
                .with_state(CheckpointEvidence)
                .assert_checkpoint(cached_source),
        )
    });
    CHECK.as_ref()
}

/// Finishes the existing checkpoint layout requirement.
pub(in crate::lint) fn layout() -> &'static dyn Finished<CheckpointRoot> {
    static CHECK: LazyLock<Box<dyn Finished<CheckpointRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_checkpoints()
                .with_state(CheckpointEvidence)
                .assert_checkpoint(check_layout),
        )
    });
    CHECK.as_ref()
}

/// Finishes the existing checkpoint sidecar requirement.
pub(in crate::lint) fn sidecar() -> &'static dyn Finished<CheckpointRoot> {
    static CHECK: LazyLock<Box<dyn Finished<CheckpointRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_checkpoints()
                .with_state(CheckpointEvidence)
                .assert_checkpoint(check_sidecar),
        )
    });
    CHECK.as_ref()
}

/// Finishes the existing checkpoint unique requirement.
pub(in crate::lint) fn unique() -> &'static dyn Finished<CheckpointRoot> {
    static CHECK: LazyLock<Box<dyn Finished<CheckpointRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_checkpoints()
                .with_state(CheckpointEvidence)
                .assert_checkpoint(check_unique),
        )
    });
    CHECK.as_ref()
}

/// Finishes the existing checkpoint fields requirement.
pub(in crate::lint) fn fields() -> &'static dyn Finished<CheckpointRoot> {
    static CHECK: LazyLock<Box<dyn Finished<CheckpointRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_checkpoints()
                .with_state(CheckpointEvidence)
                .assert_checkpoint(check_fields),
        )
    });
    CHECK.as_ref()
}

/// Finishes the existing checkpoint protocol requirement.
pub(in crate::lint) fn protocol() -> &'static dyn Finished<CheckpointRoot> {
    static CHECK: LazyLock<Box<dyn Finished<CheckpointRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_checkpoints()
                .with_state(CheckpointEvidence)
                .assert_checkpoint(check_protocol),
        )
    });
    CHECK.as_ref()
}

/// Finishes the independently expected checkpoint adds requirement.
pub(in crate::lint) fn state_adds() -> &'static dyn Finished<CheckpointRoot> {
    static CHECK: LazyLock<Box<dyn Finished<CheckpointRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_checkpoints()
                .with_state(ExpectedCheckpoint)
                .assert_checkpoint(check_adds_state),
        )
    });
    CHECK.as_ref()
}

/// Finishes the independently expected checkpoint removes requirement.
pub(in crate::lint) fn state_removes() -> &'static dyn Finished<CheckpointRoot> {
    static CHECK: LazyLock<Box<dyn Finished<CheckpointRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_checkpoints()
                .with_state(ExpectedCheckpoint)
                .assert_checkpoint(check_removes_state),
        )
    });
    CHECK.as_ref()
}

/// Finishes the independently expected checkpoint protocol requirement.
pub(in crate::lint) fn state_protocol() -> &'static dyn Finished<CheckpointRoot> {
    static CHECK: LazyLock<Box<dyn Finished<CheckpointRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_checkpoints()
                .with_state(ExpectedCheckpoint)
                .assert_checkpoint(check_protocol_state),
        )
    });
    CHECK.as_ref()
}

/// Finishes the independently expected checkpoint metadata requirement.
pub(in crate::lint) fn state_metadata() -> &'static dyn Finished<CheckpointRoot> {
    static CHECK: LazyLock<Box<dyn Finished<CheckpointRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_checkpoints()
                .with_state(ExpectedCheckpoint)
                .assert_checkpoint(check_metadata_state),
        )
    });
    CHECK.as_ref()
}

/// Finishes the independently expected checkpoint domains requirement.
pub(in crate::lint) fn state_domains() -> &'static dyn Finished<CheckpointRoot> {
    static CHECK: LazyLock<Box<dyn Finished<CheckpointRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_checkpoints()
                .with_state(ExpectedCheckpoint)
                .assert_checkpoint(check_domains_state),
        )
    });
    CHECK.as_ref()
}

/// Finishes the independently expected checkpoint transactions requirement.
pub(in crate::lint) fn state_transactions() -> &'static dyn Finished<CheckpointRoot> {
    static CHECK: LazyLock<Box<dyn Finished<CheckpointRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_checkpoints()
                .with_state(ExpectedCheckpoint)
                .assert_checkpoint(check_transactions_state),
        )
    });
    CHECK.as_ref()
}

/// Finishes the independently expected checkpoint payload requirement.
pub(in crate::lint) fn state_payload() -> &'static dyn Finished<CheckpointRoot> {
    static CHECK: LazyLock<Box<dyn Finished<CheckpointRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_checkpoints()
                .with_state(ExpectedCheckpoint)
                .assert_checkpoint(check_payload_state),
        )
    });
    CHECK.as_ref()
}

fn check_layout(
    state: &State<'_, CheckpointEvidence, CheckpointRoot>,
    d: &mut Diagnostics<'_, '_>,
) {
    let frame = state.value;
    checkpoint::layout_operands(
        frame.checkpoint,
        &frame.layout_parts,
        d.run,
        |multipart, total, token, d| {
            if multipart && frame.checkpoint.v2 {
                d.violation_here(
                    "multipart checkpoints contain only V1 checkpoint state",
                    "V2 checkpoint actions in a multipart instance",
                );
            }
            if total.is_some_and(|n| n <= 1) {
                d.violation_here(
                    "multipart checkpoint total part count greater than one",
                    format!("advertised total {token}"),
                );
            }
        },
    );
    let inline = frame
        .checkpoint
        .root_actions()
        .iter()
        .any(|a| a.name == "add" || a.name == "remove");
    let references = frame
        .checkpoint
        .root_actions()
        .iter()
        .any(|a| a.name == "sidecar");
    if inline && references {
        d.violation_here(
            "V2 file actions all inline or all in sidecars",
            "mixed inline and sidecar file actions",
        );
    }
    checkpoint::finish(frame.checkpoint, d.run);
}

fn check_sidecar(
    state: &State<'_, CheckpointEvidence, CheckpointRoot>,
    d: &mut Diagnostics<'_, '_>,
) {
    let frame = state.value;
    checkpoint::sidecar_operands(
        frame.artifacts,
        frame.decoded,
        frame.checkpoint,
        d.run,
        |resolved, repeated, d| {
            if let Err(error) = resolved {
                d.violation_here("contained sidecar path", error);
            } else if repeated {
                d.violation_here("unique sidecar reference", "repeated resolved sidecar");
            }
        },
        |claimed, bytes, d| {
            if u64::try_from(claimed).ok() != Some(bytes) {
                d.violation_here(
                    "sidecar sizeInBytes equals actual length",
                    bytes.to_string(),
                );
            }
        },
        |kind, d| {
            if kind != "add" && kind != "remove" {
                d.violation_here("only add/remove actions in sidecars", kind);
            }
        },
    );
    checkpoint::finish(frame.checkpoint, d.run);
}

fn check_unique(
    state: &State<'_, CheckpointEvidence, CheckpointRoot>,
    d: &mut Diagnostics<'_, '_>,
) {
    let frame = state.value;
    let mut keys = (BTreeSet::<String>::new(), BTreeSet::<FileKey>::new());
    checkpoint::file_identities(
        frame.checkpoint,
        &mut keys,
        d.run,
        |path, keys, d| {
            if !keys.0.insert(path.to_owned()) {
                d.violation_here("active adds unique by path", path);
            }
        },
        |kind, key, keys, d| {
            if kind == "remove" && !keys.1.insert(key) {
                d.violation_here("remove identity occurs once", "duplicate remove");
            }
        },
    );
    checkpoint::file_identities(
        frame.checkpoint,
        &mut keys.1,
        d.run,
        |_, _, _| {},
        |kind, key, removed, d| {
            if kind == "add" && removed.contains(&key) {
                d.violation_here("disjoint add/remove identities", "live add also tombstoned");
            }
        },
    );
    checkpoint::finish(frame.checkpoint, d.run);
}

fn check_fields(
    state: &State<'_, CheckpointEvidence, CheckpointRoot>,
    d: &mut Diagnostics<'_, '_>,
) {
    let f = state.value;
    checkpoint::action_fields(
        f.checkpoint,
        f.decoded,
        f.artifacts,
        d.run,
        |kind, d| {
            if kind == "commitInfo" || kind == "cdc" {
                d.violation_here("checkpoint state actions exclude commitInfo and CDC", kind);
            }
        },
        |field, d| d.violation_here("checkpoint removes omit non-null stats and tags", field),
        (
            |removed, d| {
                if removed {
                    d.violation_here(
                        "only live domain metadata in checkpoint",
                        "domain tombstone",
                    );
                }
            },
            |claimed, measured, d| {
                if claimed != measured {
                    d.violation_here(
                        "tag equals independently measured original checkpoint population",
                        format!("claimed {claimed}, measured {measured}"),
                    );
                } else {
                    d.evaluated_here();
                }
            },
        ),
    );
    checkpoint::finish(f.checkpoint, d.run);
}

fn check_protocol(
    state: &State<'_, CheckpointEvidence, CheckpointRoot>,
    d: &mut Diagnostics<'_, '_>,
) {
    let frame = state.value;
    if !frame.checkpoint.v2 {
        d.inapplicable_here();
        return;
    }
    checkpoint::protocol_operands(
        frame.checkpoint,
        "v2Checkpoint",
        d.run,
        check_protocol_version,
        check_protocol_feature,
    );
    checkpoint::finish(frame.checkpoint, d.run);
}

fn check_protocol_version(field: &str, value: i64, d: &mut Diagnostics<'_, '_>) {
    let expected = if field == "minReaderVersion" { 3 } else { 7 };
    if value != expected {
        d.violation_here(
            "V2 checkpoint requires Reader 3 and Writer 7",
            value.to_string(),
        );
    }
}

fn check_protocol_feature(found: bool, absent: bool, d: &mut Diagnostics<'_, '_>) {
    if !found {
        d.violation_here(
            "V2 checkpoint requires v2Checkpoint in both feature lists",
            if absent {
                "feature list absent"
            } else {
                "v2Checkpoint absent"
            },
        );
    }
}

fn cached_source(
    state: &State<'_, CheckpointEvidence, CheckpointRoot>,
    d: &mut Diagnostics<'_, '_>,
) {
    checkpoint::finish(state.value.checkpoint, d.run);
}

fn check_adds_state(
    state: &State<'_, ExpectedCheckpoint, CheckpointRoot>,
    d: &mut Diagnostics<'_, '_>,
) {
    let (original, frame) = state.value;
    compare::file_membership(
        frame.checkpoint,
        (
            "add",
            &original.files,
            &original.removes,
            original.files_closed,
        ),
        d.run,
        |key, removed, closed, d| {
            if removed {
                d.violation_here(
                    "no live add for an independently removed identity",
                    format!("add cancelled by original remove for {}", key.path),
                );
            } else if closed {
                d.violation_here(
                    "add present in independently replayed live state",
                    format!("unexpected add identity {}", key.path),
                );
            } else {
                d.gap_here("original history cannot establish absence of this file identity");
            }
        },
        |closed| {
            if closed {
                Ok("every independently live add retained exactly once")
            } else {
                Err("checkpoint file enumeration is incomplete")
            }
        },
    );
}

fn check_removes_state(
    state: &State<'_, ExpectedCheckpoint, CheckpointRoot>,
    d: &mut Diagnostics<'_, '_>,
) {
    let (original, frame) = state.value;
    compare::file_membership(
        frame.checkpoint,
        (
            "remove",
            &original.removes,
            &original.files,
            original.removes_closed,
        ),
        d.run,
        |key, live, closed, d| {
            if live {
                d.violation_here(
                    "no tombstone for an independently live re-added identity",
                    format!("remove cancelled by original add for {}", key.path),
                );
            } else if closed {
                d.violation_here(
                    "remove justified by latest original remove",
                    format!("unexpected remove identity {}", key.path),
                );
            } else {
                d.gap_here("original history cannot establish absence of this file identity");
            }
        },
        |_| Err("missing tombstone may be legally expired; materialization cutoff unavailable"),
    );
}

fn check_protocol_state(
    state: &State<'_, ExpectedCheckpoint, CheckpointRoot>,
    d: &mut Diagnostics<'_, '_>,
) {
    let (original, frame) = state.value;
    if frame.checkpoint.roots_complete {
        d.run.close_enumeration();
    }
    compare::singleton(&original.protocol, frame.checkpoint, "protocol", d.run);
}

fn check_metadata_state(
    state: &State<'_, ExpectedCheckpoint, CheckpointRoot>,
    d: &mut Diagnostics<'_, '_>,
) {
    let (original, frame) = state.value;
    if frame.checkpoint.roots_complete {
        d.run.close_enumeration();
    }
    compare::singleton(&original.metadata, frame.checkpoint, "metaData", d.run);
}

fn check_domains_state(
    state: &State<'_, ExpectedCheckpoint, CheckpointRoot>,
    d: &mut Diagnostics<'_, '_>,
) {
    let (original, frame) = state.value;
    if frame.checkpoint.roots_complete {
        d.run.close_enumeration();
    }
    compare::keyed_population(
        frame.checkpoint,
        (
            "domainMetadata",
            "domain",
            &original.domains,
            original.domains_closed,
        ),
        d.run,
        |key, removed, d| {
            if removed {
                d.violation_here(
                    "domain tombstones excluded from checkpoint live state",
                    format!("resurrected domain {key}"),
                );
            }
            !removed
        },
        |usable, removed, closed| {
            if removed == Some(true) {
                None
            } else if !usable || removed.is_none() {
                Some(Err("latest original keyed action is unavailable"))
            } else if !closed {
                Some(Err("checkpoint keyed action enumeration is incomplete"))
            } else {
                Some(Ok("latest live keyed state retained"))
            }
        },
    );
}

fn check_transactions_state(
    state: &State<'_, ExpectedCheckpoint, CheckpointRoot>,
    d: &mut Diagnostics<'_, '_>,
) {
    let (original, frame) = state.value;
    if frame.checkpoint.roots_complete {
        d.run.close_enumeration();
    }
    let omission_known = compare::transaction_omission_known(original);
    compare::keyed_population(
        frame.checkpoint,
        ("txn", "appId", &original.txns, original.txns_closed),
        d.run,
        |_, _, _| true,
        |usable, _, closed| {
            Some(if !usable {
                Err("latest original keyed action is unavailable")
            } else if !closed {
                Err("checkpoint keyed action enumeration is incomplete")
            } else if !omission_known {
                Err("transaction expiry cutoff is unavailable")
            } else {
                Ok("latest live keyed state retained")
            })
        },
    );
}

fn check_payload_state(
    state: &State<'_, ExpectedCheckpoint, CheckpointRoot>,
    d: &mut Diagnostics<'_, '_>,
) {
    let (original, frame) = state.value;
    compare::file_pairs(
        original,
        frame.checkpoint,
        d.run,
        compare::compare_action,
        compare::parsed_projections,
    );
}
