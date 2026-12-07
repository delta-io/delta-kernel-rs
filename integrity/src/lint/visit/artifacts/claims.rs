//! Hint, CRC and acquisition observations share the finished end-assertion machinery.

use std::marker::PhantomData;
use std::sync::LazyLock;

use crate::lint::actions::Action;
use crate::lint::artifacts::compare;
use crate::lint::artifacts::{Artifact, Checkpoint, Decoded, claims, crc, hint, replay};
use crate::lint::metadata::Node;
use crate::lint::visit::CommitVisitor;
use crate::lint::visit::typed::{Diagnostics, EndAssertion, Finished, Provider, Root, State};
use crate::lint::{Disposition, Fact, Subject};

/// A hint observes the exact instance named by its original fields.
pub(in crate::lint) struct HintRoot;
/// One hint and the available checkpoint instances, without synthesized expected history.
pub(in crate::lint) struct HintFrame<'a> {
    hint: &'a hint::Hint,
    checkpoints: &'a [Checkpoint],
    artifacts: &'a [Artifact],
    decoded: &'a [Decoded],
    anchor: Node,
}
impl<'a> HintFrame<'a> {
    /// Borrows the original hint and available exact-instance candidates.
    pub fn new(
        hint: &'a hint::Hint,
        checkpoints: &'a [Checkpoint],
        artifacts: &'a [Artifact],
        decoded: &'a [Decoded],
    ) -> Self {
        Self {
            hint,
            checkpoints,
            artifacts,
            decoded,
            anchor: anchor(&hint.origin),
        }
    }
}
/// A CRC's own claims remain checkable when the independent state is unavailable.
pub(in crate::lint) struct CrcRoot;
/// A source CRC and an optional independently replayed same-version association.
pub(in crate::lint) struct CrcFrame<'a> {
    crc: &'a crc::Crc,
    expected: Option<(&'a replay::State, &'a replay::Summary)>,
    anchor: Node,
}
impl<'a> CrcFrame<'a> {
    /// Borrows source claims and only the independent state supplied at this artifact version.
    pub fn new(
        crc: &'a crc::Crc,
        expected: Option<(&'a replay::State, &'a replay::Summary)>,
    ) -> Self {
        Self {
            crc,
            expected,
            anchor: anchor(&crc.origin),
        }
    }
}
/// The acquisition evidence set is distinct from a reconstructed table state.
pub(in crate::lint) struct ArtifactRoot;
/// Borrowed acquisition and optional-claim observations, prepared once for this inspection.
pub(in crate::lint) struct ArtifactFrame<'a> {
    prepared: &'a claims::Prepared,
    artifacts: &'a [Artifact],
    decoded: &'a [Decoded],
    listing: Option<bool>,
    selected: u64,
    anchor: Node,
}
impl<'a> ArtifactFrame<'a> {
    /// Borrows acquisition observations and the explicit selected-version boundary.
    pub fn new(
        prepared: &'a claims::Prepared,
        artifacts: &'a [Artifact],
        decoded: &'a [Decoded],
        listing: Option<bool>,
        selected: u64,
    ) -> Self {
        Self {
            prepared,
            artifacts,
            decoded,
            listing,
            selected,
            anchor: Node {
                subject: Subject::Commit,
                fact: Fact::Absent {
                    origins: Vec::new(),
                },
            },
        }
    }
}

macro_rules! root {
    ($root:ty, $frame:ident) => {
        impl Root for $root {
            type Frame<'a> = $frame<'a>;
            fn actions<'a>(_: &'a Self::Frame<'_>) -> &'a [Action] {
                &[]
            }
            fn anchor<'a>(frame: &'a Self::Frame<'_>) -> &'a Node {
                &frame.anchor
            }
            fn closed(_: &Self::Frame<'_>) -> bool {
                true
            }
        }
    };
}
root!(HintRoot, HintFrame);
root!(CrcRoot, CrcFrame);
impl Root for ArtifactRoot {
    type Frame<'a> = ArtifactFrame<'a>;
    fn actions<'a>(_: &'a Self::Frame<'_>) -> &'a [Action] {
        &[]
    }
    fn anchor<'a>(frame: &'a Self::Frame<'_>) -> &'a Node {
        &frame.anchor
    }
    fn closed(frame: &Self::Frame<'_>) -> bool {
        frame.listing != Some(false)
    }
}

/// Requests this root's already prepared source and association evidence.
pub(in crate::lint) struct ClaimEvidence;
macro_rules! provider {
    ($root:ty, $frame:ident) => {
        impl Provider<$root> for ClaimEvidence {
            type Value<'a> = &'a $frame<'a>;
            fn get<'a>(frame: &'a $frame<'_>) -> Result<Self::Value<'a>, String> {
                Ok(frame)
            }
        }
    };
}
provider!(HintRoot, HintFrame);
provider!(CrcRoot, CrcFrame);
provider!(ArtifactRoot, ArtifactFrame);

impl State<'_, ClaimEvidence, HintRoot> {
    /// Visits qualified claimed and independently computed MD5 strings at their original anchor.
    pub(in crate::lint) fn hint_checksum(
        &self,
        d: &mut Diagnostics<'_, '_>,
        check: impl Fn(&str, &str, &mut Diagnostics<'_, '_>),
    ) {
        hint::checksum_operands(self.value.hint, d.run, check);
    }
}
impl State<'_, ClaimEvidence, CrcRoot> {
    /// Visits qualified scalar claims paired with independent same-version numeric state.
    pub(in crate::lint) fn crc_numbers(
        &self,
        d: &mut Diagnostics<'_, '_>,
        check: impl Fn(&str, u64, u64, &mut Diagnostics<'_, '_>),
    ) {
        let f = self.value;
        let Some((original, summary)) = f.expected else {
            d.gap_here("independent CRC association was not supplied");
            return;
        };
        if crc::at_version(f.crc, original, d.run) {
            crc::number_claims(f.crc, summary, d.run, check);
        }
    }
}

macro_rules! terminal {
    ($root:ty, $name:ident) => {
        impl<P: Provider<$root>> CommitVisitor<P, (), (), (), (), (), $root> {
            /// Finishes one assertion over the declared artifact evidence.
            pub(in crate::lint) fn $name<F>(self, check: F) -> EndAssertion<P, F, $root>
            where
                F: Fn(&State<'_, P, $root>, &mut Diagnostics<'_, '_>) + Sync,
            {
                EndAssertion::new(check)
            }
        }
    };
}
terminal!(HintRoot, assert_hint);
terminal!(CrcRoot, assert_crc);
terminal!(ArtifactRoot, assert_artifacts);

/// Starts an observation of one original last-checkpoint hint.
pub(in crate::lint) fn visit_hints() -> CommitVisitor<(), (), (), (), (), (), HintRoot> {
    CommitVisitor {
        init: (),
        adds: (),
        removes: (),
        commits: (),
        marker: PhantomData,
        root: PhantomData,
    }
}

/// Starts an observation of one original versioned CRC.
pub(in crate::lint) fn visit_crcs() -> CommitVisitor<(), (), (), (), (), (), CrcRoot> {
    CommitVisitor {
        init: (),
        adds: (),
        removes: (),
        commits: (),
        marker: PhantomData,
        root: PhantomData,
    }
}

/// Starts an observation of the original acquisition evidence set.
pub(in crate::lint) fn visit_artifacts() -> CommitVisitor<(), (), (), (), (), (), ArtifactRoot> {
    CommitVisitor {
        init: (),
        adds: (),
        removes: (),
        commits: (),
        marker: PhantomData,
        root: PhantomData,
    }
}

/// Finishes the existing hint fields requirement.
pub(in crate::lint) fn hint_fields() -> &'static dyn Finished<HintRoot> {
    static CHECK: LazyLock<Box<dyn Finished<HintRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_hints()
                .with_state(ClaimEvidence)
                .assert_hint(check_hint_fields),
        )
    });
    CHECK.as_ref()
}

/// Finishes the existing hint checksum requirement.
pub(in crate::lint) fn hint_checksum() -> &'static dyn Finished<HintRoot> {
    static CHECK: LazyLock<Box<dyn Finished<HintRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_hints()
                .with_state(ClaimEvidence)
                .assert_hint(check_hint_checksum),
        )
    });
    CHECK.as_ref()
}

/// Finishes the existing hint reference requirement.
pub(in crate::lint) fn hint_reference() -> &'static dyn Finished<HintRoot> {
    static CHECK: LazyLock<Box<dyn Finished<HintRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_hints()
                .with_state(ClaimEvidence)
                .assert_hint(check_hint_reference),
        )
    });
    CHECK.as_ref()
}

/// Finishes the existing crc fields requirement.
pub(in crate::lint) fn crc_fields() -> &'static dyn Finished<CrcRoot> {
    static CHECK: LazyLock<Box<dyn Finished<CrcRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_crcs()
                .with_state(ClaimEvidence)
                .assert_crc(check_crc_fields),
        )
    });
    CHECK.as_ref()
}

/// Finishes the existing crc state requirement.
pub(in crate::lint) fn crc_state() -> &'static dyn Finished<CrcRoot> {
    static CHECK: LazyLock<Box<dyn Finished<CrcRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_crcs()
                .with_state(ClaimEvidence)
                .assert_crc(check_crc_state),
        )
    });
    CHECK.as_ref()
}

/// Finishes the existing crc histogram requirement.
pub(in crate::lint) fn crc_histogram() -> &'static dyn Finished<CrcRoot> {
    static CHECK: LazyLock<Box<dyn Finished<CrcRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_crcs()
                .with_state(ClaimEvidence)
                .assert_crc(check_crc_histogram),
        )
    });
    CHECK.as_ref()
}

/// Finishes the existing crc collections requirement.
pub(in crate::lint) fn crc_collections() -> &'static dyn Finished<CrcRoot> {
    static CHECK: LazyLock<Box<dyn Finished<CrcRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_crcs()
                .with_state(ClaimEvidence)
                .assert_crc(check_crc_collections),
        )
    });
    CHECK.as_ref()
}

/// Finishes the existing optional requirement.
pub(in crate::lint) fn optional() -> &'static dyn Finished<ArtifactRoot> {
    static CHECK: LazyLock<Box<dyn Finished<ArtifactRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_artifacts()
                .with_state(ClaimEvidence)
                .assert_artifacts(check_optional),
        )
    });
    CHECK.as_ref()
}

/// Finishes the existing evidence requirement.
pub(in crate::lint) fn evidence() -> &'static dyn Finished<ArtifactRoot> {
    static CHECK: LazyLock<Box<dyn Finished<ArtifactRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_artifacts()
                .with_state(ClaimEvidence)
                .assert_artifacts(check_evidence),
        )
    });
    CHECK.as_ref()
}

fn anchor(origin: &crate::lint::Location) -> Node {
    Node {
        subject: claims::subject(origin, &[]),
        fact: Fact::Absent {
            origins: vec![origin.clone()],
        },
    }
}

fn check_hint_fields(state: &State<'_, ClaimEvidence, HintRoot>, d: &mut Diagnostics<'_, '_>) {
    let hint = state.value.hint;
    claims::emit(&hint.issues, &hint.origin, d.run);
    if hint.amt {
        d.gap_here("AMT checkpoint hint semantics are outside this inspection scope");
    }
}

fn check_hint_checksum(state: &State<'_, ClaimEvidence, HintRoot>, d: &mut Diagnostics<'_, '_>) {
    state.hint_checksum(d, |claimed, computed, d| {
        if !claimed.eq_ignore_ascii_case(computed) {
            d.violation_here("MD5 of canonical original hint", computed);
        }
    });
}

fn check_hint_reference(state: &State<'_, ClaimEvidence, HintRoot>, d: &mut Diagnostics<'_, '_>) {
    let f = state.value;
    let hint = f.hint;
    let Some(cp) = hint::resolve_reference(hint, f.checkpoints, f.artifacts, f.decoded, d.run)
    else {
        return;
    };
    if let Some(index) = cp.roots.first() {
        hint::compare_number(
            &hint.v2_modified,
            u64::try_from(f.artifacts[*index].file.last_modified).ok(),
            hint,
            "v2Checkpoint.modificationTime",
            d.run,
        );
    }
    hint::compare_schema(hint, cp, f.artifacts, f.decoded, d.run);
    hint::compare_embedded(hint, cp, d.run);
    let components: Vec<_> = cp.roots.iter().chain(&cp.sidecars).copied().collect();
    let bytes = components.iter().try_fold(0u64, |sum, index| {
        sum.checked_add(u64::try_from(f.artifacts[*index].bytes.as_ref()?.len()).ok()?)
    });
    hint::compare_number(&hint.size_in_bytes, bytes, hint, "sizeInBytes", d.run);
    if let Some(index) = cp.roots.first() {
        hint::compare_number(
            &hint.v2_size,
            f.artifacts[*index]
                .bytes
                .as_ref()
                .and_then(|b| u64::try_from(b.len()).ok()),
            hint,
            "v2Checkpoint.sizeInBytes",
            d.run,
        );
    }
    let rows = cp
        .complete
        .then(|| {
            components.iter().try_fold(0u64, |sum, index| {
                let source = f
                    .decoded
                    .iter()
                    .find(|decoded| decoded.artifact == *index)?;
                let rows = source.batches.iter().try_fold(0u64, |sum, batch| {
                    sum.checked_add(u64::try_from(batch.num_rows()).ok()?)
                })?;
                sum.checked_add(rows)
            })
        })
        .flatten();
    hint::compare_number(&hint.size, rows, hint, "size", d.run);
    let adds = cp
        .complete
        .then(|| cp.actions.iter().filter(|a| a.name == "add").count())
        .and_then(|n| u64::try_from(n).ok());
    hint::compare_number(&hint.num_add_files, adds, hint, "numOfAddFiles", d.run);
}

fn check_crc_fields(state: &State<'_, ClaimEvidence, CrcRoot>, d: &mut Diagnostics<'_, '_>) {
    let crc = state.value.crc;
    claims::emit(&crc.issues, &crc.origin, d.run);
}

fn check_crc_state(state: &State<'_, ClaimEvidence, CrcRoot>, d: &mut Diagnostics<'_, '_>) {
    let f = state.value;
    let Some((original, _summary)) = f.expected else {
        d.gap_here("independent CRC association was not supplied");
        return;
    };
    if !crc::at_version(f.crc, original, d.run) {
        return;
    }
    state.crc_numbers(d, |field, claimed, expected, d| {
        if claimed != expected {
            d.violation_here(
                "claim equals independently replayed original state",
                format!("{field}: claimed {claimed:?}, replayed {expected:?}"),
            );
        }
    });
    crc::governing_pairs(f.crc, original, d.run, compare::compare_action);
    crc::transaction_id(f.crc, original, d.run);
    crc::ict_operands(
        f.crc,
        original,
        d.run,
        |enabled, present, d| match (enabled, present) {
            (false, false) => d.inapplicable_here(),
            (false, true) => d.violation_here(
                "ICT field absent when ICT is disabled",
                "inCommitTimestampOpt is present",
            ),
            (true, false) => d.violation_here(
                "ICT field present when ICT is enabled",
                "inCommitTimestampOpt is absent",
            ),
            (true, true) => {}
        },
        |claimed, expected, d| {
            if claimed != expected {
                d.violation_here(
                    "claim equals independently replayed original state",
                    format!("inCommitTimestampOpt: claimed {claimed:?}, replayed {expected:?}"),
                );
            }
        },
    );
}

fn check_crc_histogram(state: &State<'_, ClaimEvidence, CrcRoot>, d: &mut Diagnostics<'_, '_>) {
    let f = state.value;
    crc::histogram_totals(f.crc, d.run);
    if !crc::has_histograms(f.crc) {
        d.run.finish_subject(
            Subject::Artifact(f.crc.origin.source.source.clone()),
            Disposition::Inapplicable,
        );
        return;
    }
    let Some((original, summary)) = f.expected else {
        d.gap_here("independent CRC association was not supplied");
        return;
    };
    if crc::at_version(f.crc, original, d.run) {
        crc::histograms(f.crc, summary, d.run);
    }
}

fn check_crc_collections(state: &State<'_, ClaimEvidence, CrcRoot>, d: &mut Diagnostics<'_, '_>) {
    let f = state.value;
    if !crc::has_collections(f.crc) {
        d.run.finish_subject(
            Subject::Artifact(f.crc.origin.source.source.clone()),
            Disposition::Inapplicable,
        );
        return;
    }
    let Some((original, _)) = f.expected else {
        d.gap_here("independent CRC association was not supplied");
        return;
    };
    if !crc::at_version(f.crc, original, d.run) {
        return;
    }
    crc::files(f.crc, original, d.run);
    crc::keyed_collection(
        f.crc,
        "domainMetadata",
        "domainMetadata",
        "domain",
        (&original.domains, original.domains_closed),
        true,
        d.run,
    );
    crc::keyed_collection(
        f.crc,
        "setTransactions",
        "txn",
        "appId",
        (&original.txns, original.txns_closed),
        crc::transaction_omission_known(original),
        d.run,
    );
}

fn check_optional(state: &State<'_, ClaimEvidence, ArtifactRoot>, d: &mut Diagnostics<'_, '_>) {
    let f = state.value;
    let run = &mut *d.run;

    run.closed = true;
    if f.listing == Some(true) {
        let version = f.selected;
        if !f
            .artifacts
            .iter()
            .any(|a| a.kind == "checksum" && a.version == Some(version))
        {
            run.builder.diagnostic(
                run.id,
                crate::lint::Subject::Commit,
                crate::lint::DiagnosticKind::Advice,
                &[],
                (
                    "optional selected-version CRC evidence recommended",
                    "no CRC artifact was listed at the selected version",
                ),
                Vec::new(),
            );
        }
    }
    for (_, crc) in &f.prepared.crcs {
        for key in &crc.absent_optional {
            claims::advice(&crc.origin, key, run);
        }
    }
}

fn check_evidence(state: &State<'_, ClaimEvidence, ArtifactRoot>, d: &mut Diagnostics<'_, '_>) {
    let f = state.value;
    let run = &mut *d.run;

    if f.artifacts.is_empty() {
        run.finish_subject(
            crate::lint::Subject::Commit,
            crate::lint::Disposition::Inapplicable,
        );
    }
    for (index, artifact) in f.artifacts.iter().enumerate() {
        let subject = crate::lint::Subject::Artifact(artifact.source.clone());
        if artifact.kind == "sidecar"
            && crate::lint::artifacts::decode::find(f.decoded, index).is_none()
        {
            run.finish_subject(subject, crate::lint::Disposition::Inapplicable);
        } else if let Some(reason) = &artifact.read_error {
            run.block(subject, &[artifact.origin()], reason);
        } else if crate::lint::artifacts::decode::find(f.decoded, index)
            .is_some_and(|d| !d.complete)
        {
            run.block(
                subject,
                &[artifact.origin()],
                "artifact has incomplete or unsupported action decoding",
            );
        } else {
            run.finish_subject(subject, crate::lint::Disposition::Evaluated);
        }
    }
}
