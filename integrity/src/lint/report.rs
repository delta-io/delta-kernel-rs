use std::borrow::Cow;
use std::cell::OnceCell;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use serde::Serialize;

use super::{Basis, Config, Severity};

/// Stable identity of an original evidence block, independent of report buffer positions.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct SourceId {
    /// Original version for versioned evidence; zero for unversioned artifact metadata.
    pub version: u64,
    /// Original filename or caller-provided identity.
    pub source: String,
    /// Stable ordinal for conflicting caller-supplied sources at the same version.
    pub occurrence: usize,
    /// One-based first line for line evidence; zero for an artifact container or binary fragment.
    pub first_line: usize,
    /// Original byte offset, including preceding line terminators.
    pub byte_offset: usize,
}

/// Original evidence bytes, including JSON line terminators, complete artifacts or binary
/// fragments.
///
/// Binary blocks use a zero `first_line`; `byte_offset` identifies the fragment's actual position
/// in its source object. Location spans are relative to these retained bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Source {
    /// Original evidence identity.
    pub id: SourceId,
    /// Original bytes, serialized as a lossless JSON byte array.
    pub bytes: Vec<u8>,
}

/// A literal structured location segment; keys containing dots or slashes stay one key.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum PathSegment {
    /// An object key, without dot or slash splitting.
    Key(String),
    /// An array element.
    Index(usize),
    /// Boundary into a decoded embedded document; it does not imply an original byte span.
    Embedded,
}

/// Verified half-open offsets within a retained original source block.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct ByteSpan {
    /// Inclusive start offset.
    pub start: usize,
    /// Exclusive end offset.
    pub end: usize,
}

/// A structured origin, with an optional verified original-byte annotation.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct Location {
    /// Original source identity.
    pub source: SourceId,
    /// Literal segments, embedded-document boundaries, or columnar row and field positions.
    pub path: Vec<PathSegment>,
    /// Whether this path uniquely identifies its occurrence in the original document.
    pub unique: bool,
    /// A verified span within the retained original bytes, when available.
    pub span: Option<ByteSpan>,
}

/// The reason a finding exists, separately from effective severity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DiagnosticKind {
    /// Original evidence contradicts an established integrity requirement.
    Violation,
    /// A recommendation about observed fields or optional evidence.
    Advice,
    /// An enabled obligation could not be completed.
    Blocked,
}

/// An independently identified fact or implementation limitation shared by affected lints.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct Cause {
    /// Stable inspection-local identity, independent of presentation severity.
    pub id: String,
    /// Explanation of the unavailable fact or semantics.
    pub message: String,
    /// Original observations establishing the cause.
    pub origins: Vec<Location>,
}

/// A target subject retained independently of its supporting evidence version.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(tag = "kind", content = "name", rename_all = "snake_case")]
pub enum Subject {
    /// The selected commit and its resulting state.
    Commit,
    /// One field of the effective protocol.
    ProtocolField(String),
    /// A metadata field whose source is absent or unavailable, using literal segments.
    MetadataField(Vec<PathSegment>),
    /// One original protocol field occurrence, distinct even when repeated in an action.
    ProtocolOccurrence {
        /// Original action, with a nonunique parent path for duplicate keys.
        origin: Location,
        /// Zero-based action member ordinal within its original JSONL line.
        action_ordinal: usize,
        /// Literal protocol field name.
        field: String,
        /// Zero-based field occurrence; absent when this subject represents an unresolved field.
        occurrence: Option<usize>,
    },
    /// One original observation, including repeated members at a nonunique location.
    Occurrence(EvidenceRef),
    /// A field obligation relative to observed evidence, including fields that are absent.
    ActionField {
        /// Original observation establishing the field's containing document.
        action: EvidenceRef,
        /// Literal field path relative to the observation, including embedded boundaries.
        path: Vec<PathSegment>,
    },
    /// A relationship between original observations, which can come from different versions.
    Relation {
        /// First original observation in the relationship.
        left: EvidenceRef,
        /// Second original observation in the relationship.
        right: EvidenceRef,
    },
    /// A visible original log artifact.
    Artifact(String),
}

/// Original evidence identity, including occurrence indexes when its path alone is not unique.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct EvidenceRef {
    /// Literal source path, including embedded-document boundaries where applicable.
    pub origin: Location,
    /// Member occurrence indexes along the path; empty when the location is unambiguous.
    pub ordinals: Vec<usize>,
}

/// A diagnostic over original evidence.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct Diagnostic {
    /// Evaluation version, which can differ from evidence origin versions.
    pub target: u64,
    /// Stable lint identifier.
    pub rule: String,
    /// Subject assessed at the evaluation version.
    pub subject: Subject,
    /// Original evidence, with additional supporting origins below.
    pub primary: Option<Location>,
    /// Other original observations relevant to the relationship.
    pub related: Vec<Location>,
    /// Contradiction, advice, or unavailable checking coverage.
    pub kind: DiagnosticKind,
    /// Protocol, consistency, or recommendation basis from the catalog.
    pub basis: Basis,
    /// Final warning or error severity.
    pub severity: Severity,
    /// Intended relationship or required evidence.
    pub expected: String,
    /// Observed relationship or unavailable fact.
    pub observed: String,
    /// Shared fact/coverage cause identities.
    pub causes: Vec<String>,
    /// Actionable additional context.
    pub notes: Vec<String>,
    /// Authoritative rule reference.
    pub documentation: String,
}

/// Disposition of a requested target/rule/subject obligation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Disposition {
    /// The entire subject obligation was assessed, regardless of findings.
    Evaluated,
    /// Closed evidence establishes that the rule does not apply.
    Inapplicable,
    /// Required evidence or checking work is unavailable.
    Blocked,
    /// The known obligation has not yet been migrated.
    Unimplemented,
    /// Initialized work not yet dispatched; finalization always accounts for it.
    Pending,
}

/// Explicit coverage of a subject, including open enumeration and causes.
///
/// Completing one comparison does not resolve other blocked or open work for that subject.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct CoverageEntry {
    /// Requested evaluation version.
    pub target: u64,
    /// Stable lint identifier.
    pub rule: String,
    /// Assessed subject.
    pub subject: Subject,
    /// Completed or outstanding work.
    pub disposition: Disposition,
    /// Whether all subjects of this obligation were enumerated.
    pub enumeration_closed: bool,
    /// Causes of incomplete work.
    pub causes: Vec<String>,
}

/// A lint outside the selected checking groups; it establishes no verification claim.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Exclusion {
    /// Requested version, retained even when no target was discovered.
    pub target: u64,
    /// Stable lint identifier.
    pub rule: String,
}

/// Requested scope, resolved targets, and witnesses are separate facts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Scope {
    /// Explicit selected-version request; temporal defaults are not supported here.
    pub selected_version: u64,
    /// Targets actually available for evaluation; empty for no-op and failed discovery.
    pub resolved_targets: Vec<u64>,
    /// Earlier supplied/acquired versions used solely as witnesses.
    pub prerequisite_versions: Vec<u64>,
    /// Whether supplied or listed original evidence was fully enumerated; false for no-op.
    pub evidence_enumeration_closed: bool,
}

/// An operational error that cannot be suppressed by checking-group selection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ExecutionError {
    /// Failed operation, such as listing or reading original bytes.
    pub operation: String,
    /// Original file or directory identity, when known.
    pub source: Option<String>,
    /// Underlying operational failure.
    pub message: String,
}

/// Whether acquisition and requested dispatch finished normally.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "status", content = "errors", rename_all = "snake_case")]
pub enum Execution {
    /// Acquisition and dispatch finished, including intentional no-op execution.
    Finished,
    /// An operational failure interrupted the inspection; findings remain usable.
    Failed(Vec<ExecutionError>),
}

/// Process-compatible inspection outcome, independent of coverage completeness.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    /// Finished execution without effective error diagnostics.
    Success,
    /// Finished execution with effective error diagnostics.
    LintFailure,
    /// Acquisition or processing failed operationally.
    OperationalFailure,
}

/// An owned, immutable finalized inspection document shared by text and schema-version-2 JSON.
#[derive(Debug, Clone, Serialize)]
pub struct Report {
    schema_version: u32,
    inventory_revision: &'static str,
    protocol_baseline: &'static str,
    scope: Scope,
    config: Config,
    findings: Vec<Diagnostic>,
    causes: Vec<Cause>,
    coverage: Vec<CoverageEntry>,
    exclusions: Vec<Exclusion>,
    execution: Execution,
    outcome: Outcome,
    sources: Vec<Source>,
}

impl Report {
    /// Whether execution finished without effective error diagnostics; it does not certify a table.
    pub fn is_success(&self) -> bool {
        self.outcome == Outcome::Success
    }
    /// Whether evidence establishes a contradiction, regardless of lint severity.
    pub fn has_violations(&self) -> bool {
        self.findings
            .iter()
            .any(|f| f.kind == DiagnosticKind::Violation)
    }
    /// Whether a resolved target's enabled obligations finished with closed evidence enumeration.
    ///
    /// Completeness is relative to this inventory and checking-group exclusions. A no-op leaves its
    /// target unresolved and is incomplete, independently of its successful execution outcome.
    pub fn is_complete(&self) -> bool {
        self.execution == Execution::Finished
            && self.scope.evidence_enumeration_closed
            && self
                .scope
                .resolved_targets
                .contains(&self.scope.selected_version)
            && self.coverage.iter().all(|c| {
                c.enumeration_closed
                    && matches!(
                        c.disposition,
                        Disposition::Evaluated | Disposition::Inapplicable
                    )
            })
    }
    /// Process exit: success 0, lint failure 1, operational failure 2.
    pub fn exit_code(&self) -> u8 {
        match self.outcome {
            Outcome::Success => 0,
            Outcome::LintFailure => 1,
            Outcome::OperationalFailure => 2,
        }
    }
    /// Deterministically ordered diagnostics.
    pub fn findings(&self) -> &[Diagnostic] {
        &self.findings
    }
    /// Shared causes, separate from each obligation's severity.
    pub fn causes(&self) -> &[Cause] {
        &self.causes
    }
    /// Every initialized rule/subject disposition.
    pub fn coverage(&self) -> &[CoverageEntry] {
        &self.coverage
    }
    /// Lints outside the selected checking groups, skipped without verification.
    pub fn exclusions(&self) -> &[Exclusion] {
        &self.exclusions
    }
    /// Referenced original evidence, retained once per block after inputs drop.
    pub fn sources(&self) -> &[Source] {
        &self.sources
    }
    /// Requested selection, resolved targets, and prerequisite witnesses.
    pub fn scope(&self) -> &Scope {
        &self.scope
    }
    /// Checking groups and warning promotion used by this inspection.
    pub fn config(&self) -> &Config {
        &self.config
    }
    /// Acquisition and dispatch status, independent of lint findings.
    pub fn execution(&self) -> &Execution {
        &self.execution
    }
    /// The same outcome used by every renderer and the CLI.
    pub fn outcome(&self) -> Outcome {
        self.outcome
    }
    /// Renders deterministic schema-version-2 JSON without ANSI escapes.
    pub fn to_json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string_pretty(self)
    }
    /// Renders deterministic plain text from this finalized report.
    pub fn to_text(&self) -> String {
        super::render::text(self)
    }
}

/// Shared reconstruction parents are reporting evidence, never semantic provider inputs.
pub(in crate::lint) struct Trace {
    pub parents: Vec<Arc<Trace>>,
    pub origins: Vec<Location>,
}

impl Trace {
    fn witnesses(&self) -> Vec<Location> {
        let mut stack = vec![self];
        let mut visited = BTreeSet::new();
        let mut origins = Vec::new();
        let mut known = BTreeSet::new();
        while let Some(trace) = stack.pop() {
            if !visited.insert(std::ptr::from_ref(trace)) {
                continue;
            }
            #[cfg(test)]
            provenance_work(trace.origins.len());
            for origin in &trace.origins {
                if known.insert(origin.clone()) {
                    origins.push(origin.clone());
                }
            }
            stack.extend(trace.parents.iter().map(Arc::as_ref));
        }
        origins
    }
}

#[cfg(test)]
thread_local! {
    static PROVENANCE_WORK: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(in crate::lint) fn provenance_work(count: usize) {
    PROVENANCE_WORK.with(|work| work.set(work.get() + count));
}

#[cfg(test)]
pub(in crate::lint) fn take_provenance_work() -> usize {
    PROVENANCE_WORK.with(|work| work.replace(0))
}

pub(super) struct Builder {
    pub table_root: Option<url::Url>,
    pub canonical: super::visit::canonical::Cache,
    pub report: Report,
    pub sources: Vec<Source>,
    coverage_index: BTreeMap<(String, Subject), usize>,
    fact_causes: BTreeMap<(Subject, String, Vec<Location>), String>,
    history_origins: Option<Arc<Trace>>,
    history_cache: OnceCell<Vec<Location>>,
}

impl Builder {
    pub fn new(target: u64, config: &Config) -> Self {
        let mut exclusions = Vec::new();
        let mut coverage = Vec::new();
        for rule in super::inventory() {
            if !config.selects(rule.group) {
                exclusions.push(Exclusion {
                    target,
                    rule: rule.id.into(),
                });
            } else {
                coverage.push(CoverageEntry {
                    target,
                    rule: rule.id.into(),
                    subject: Subject::Commit,
                    disposition: Disposition::Pending,
                    enumeration_closed: false,
                    causes: Vec::new(),
                });
            }
        }
        let coverage_index = coverage
            .iter()
            .enumerate()
            .map(|(index, entry)| ((entry.rule.clone(), entry.subject.clone()), index))
            .collect();
        Self {
            table_root: None,
            canonical: super::visit::canonical::Cache::default(),
            coverage_index,
            fact_causes: BTreeMap::new(),
            history_origins: None,
            history_cache: OnceCell::new(),
            report: Report {
                schema_version: 2,
                inventory_revision: super::rules::INVENTORY_REVISION,
                protocol_baseline: super::rules::PROTOCOL_BASELINE,
                scope: Scope {
                    selected_version: target,
                    resolved_targets: Vec::new(),
                    prerequisite_versions: Vec::new(),
                    evidence_enumeration_closed: false,
                },
                config: *config,
                findings: Vec::new(),
                causes: Vec::new(),
                coverage,
                exclusions,
                execution: Execution::Finished,
                outcome: Outcome::Success,
                sources: Vec::new(),
            },
            sources: Vec::new(),
        }
    }

    pub fn scope(&mut self, targets: Vec<u64>, witnesses: Vec<u64>) {
        self.report.scope.resolved_targets = targets;
        self.report.scope.prerequisite_versions = witnesses;
    }

    pub fn enumeration_closed(&mut self, closed: bool) {
        self.report.scope.evidence_enumeration_closed = closed;
    }

    pub fn fail(&mut self, mut errors: Vec<ExecutionError>) {
        if errors.is_empty() {
            return;
        }
        if let Execution::Failed(previous) = &mut self.report.execution {
            previous.append(&mut errors);
            errors = std::mem::take(previous);
        }
        errors.sort_by(|a, b| {
            (&a.operation, &a.source, &a.message).cmp(&(&b.operation, &b.source, &b.message))
        });
        errors.dedup();
        self.report.execution = Execution::Failed(errors);
    }

    /// Adds derivation witnesses only while history infrastructure invokes a checking frame.
    #[cfg(test)]
    pub fn with_history_origins<T>(
        &mut self,
        origins: &[Location],
        check: impl FnOnce(&mut Self) -> T,
    ) -> T {
        self.with_history_trace(
            Some(Arc::new(Trace {
                parents: Vec::new(),
                origins: origins.to_vec(),
            })),
            check,
        )
    }

    /// Retains shared derivation storage until a finding or cause needs its witnesses.
    pub fn with_history_trace<T>(
        &mut self,
        trace: Option<Arc<Trace>>,
        check: impl FnOnce(&mut Self) -> T,
    ) -> T {
        let scope = match (self.history_origins.as_ref(), trace) {
            (Some(parent), Some(trace)) => Some(Arc::new(Trace {
                parents: vec![trace, parent.clone()],
                origins: Vec::new(),
            })),
            (Some(parent), None) => Some(parent.clone()),
            (None, trace) => trace,
        };
        let previous = std::mem::replace(&mut self.history_origins, scope);
        let cache = std::mem::take(&mut self.history_cache);
        let result = check(self);
        self.history_origins = previous;
        self.history_cache = cache;
        result
    }

    pub fn cause(&mut self, cause: Cause) -> String {
        let id = cause.id.clone();
        if !self.report.causes.iter().any(|c| c.id == id) {
            self.report.causes.push(cause);
        }
        id
    }

    pub fn fact_cause(
        &mut self,
        subject: &Subject,
        message: String,
        origins: &[Location],
    ) -> String {
        let origins = self.history_origins(origins);
        let origins = origins.as_ref();
        let key = (subject.clone(), message.clone(), origins.to_vec());
        if let Some(id) = self.fact_causes.get(&key) {
            return id.clone();
        }
        // Locations retain source URLs; inspection-local IDs must not embed environmental paths.
        let id = format!(
            "fact:{}:{}",
            self.report.scope.selected_version,
            self.fact_causes.len()
        );
        self.fact_causes.insert(key, id.clone());
        self.cause(Cause {
            id,
            message,
            origins: origins.into(),
        })
    }

    pub fn coverage(
        &mut self,
        rule: &str,
        subject: Subject,
        disposition: Disposition,
        closed: bool,
        causes: Vec<String>,
    ) {
        let entry = CoverageEntry {
            target: self.report.scope.selected_version,
            rule: rule.into(),
            subject,
            disposition,
            enumeration_closed: closed,
            causes,
        };
        let key = (entry.rule.clone(), entry.subject.clone());
        if let Some(&index) = self.coverage_index.get(&key) {
            let old = &mut self.report.coverage[index];
            // Pending initializes an obligation; repeating initialization cannot reopen it.
            if entry.disposition == Disposition::Pending {
                return;
            }
            if old.disposition == Disposition::Pending {
                *old = entry;
            } else {
                old.enumeration_closed &= entry.enumeration_closed;
                old.causes.extend(entry.causes);
                old.causes.sort();
                old.causes.dedup();
                old.disposition = match (old.disposition, entry.disposition) {
                    (Disposition::Unimplemented, _) | (_, Disposition::Unimplemented) => {
                        Disposition::Unimplemented
                    }
                    (Disposition::Blocked, _) | (_, Disposition::Blocked) => Disposition::Blocked,
                    (Disposition::Evaluated, _) | (_, Disposition::Evaluated) => {
                        Disposition::Evaluated
                    }
                    _ => Disposition::Inapplicable,
                };
            }
        } else {
            self.coverage_index.insert(key, self.report.coverage.len());
            self.report.coverage.push(entry);
        }
    }

    pub fn diagnostic(
        &mut self,
        rule: &str,
        subject: Subject,
        kind: DiagnosticKind,
        origins: &[Location],
        relationship: (impl Into<String>, impl Into<String>),
        causes: Vec<String>,
    ) {
        let origins = self.history_origins(origins);
        let origins = origins.as_ref();
        if let Some(descriptor) = super::rules::descriptor(rule)
            && self.report.config.selects(descriptor.group)
        {
            let severity = if descriptor.severity == Severity::Warning
                && self.report.config.warnings_as_errors
            {
                Severity::Error
            } else {
                descriptor.severity
            };
            self.report.findings.push(Diagnostic {
                target: self.report.scope.selected_version,
                rule: rule.into(),
                subject,
                primary: origins.first().cloned(),
                related: origins.iter().skip(1).cloned().collect(),
                kind,
                basis: descriptor.basis,
                severity,
                expected: relationship.0.into(),
                observed: relationship.1.into(),
                causes,
                notes: Vec::new(),
                documentation: descriptor.documentation.into(),
            });
        }
    }

    pub fn finish(mut self) -> Report {
        let pending: Vec<_> = self
            .report
            .coverage
            .iter()
            .filter(|c| c.disposition == Disposition::Pending)
            .map(|c| (c.rule.clone(), c.subject.clone()))
            .collect();
        for (rule, subject) in pending {
            let origins: Vec<_> = subject_origins(&subject).cloned().collect();
            let id = if subject == Subject::Commit {
                self.cause(Cause {
                    id: format!("interrupted:{}:{rule}", self.report.scope.selected_version),
                    message: "requested obligation was not completed".into(),
                    origins: Vec::new(),
                })
            } else {
                self.fact_cause(
                    &subject,
                    "requested obligation was not completed".into(),
                    &origins,
                )
            };
            self.coverage(
                &rule,
                subject.clone(),
                Disposition::Blocked,
                false,
                vec![id.clone()],
            );
            self.diagnostic(
                &rule,
                subject,
                DiagnosticKind::Blocked,
                &origins,
                (
                    "completed requested check",
                    "execution interrupted or phase omitted",
                ),
                vec![id],
            );
        }
        self.report.findings.sort_by(|a, b| {
            (
                &a.target, &a.rule, &a.subject, &a.primary, &a.related, &a.kind, &a.causes,
            )
                .cmp(&(
                    &b.target, &b.rule, &b.subject, &b.primary, &b.related, &b.kind, &b.causes,
                ))
                // Shared subjects and evidence can establish distinct requirements.
                .then_with(|| a.cmp(b))
        });
        self.report.findings.dedup();
        self.report.coverage.sort();
        self.report.causes.sort();
        self.report
            .exclusions
            .sort_by(|a, b| (&a.target, &a.rule).cmp(&(&b.target, &b.rule)));
        let referenced: BTreeSet<_> = self
            .report
            .findings
            .iter()
            .flat_map(|d| d.primary.iter().chain(&d.related))
            .chain(self.report.causes.iter().flat_map(|c| &c.origins))
            .chain(
                self.report
                    .findings
                    .iter()
                    .flat_map(|d| subject_origins(&d.subject)),
            )
            .chain(
                self.report
                    .coverage
                    .iter()
                    .flat_map(|c| subject_origins(&c.subject)),
            )
            .map(|l| l.source.clone())
            .collect();
        self.sources.sort_by(|a, b| a.id.cmp(&b.id));
        self.sources.dedup_by(|a, b| a.id == b.id);
        self.report.sources = self
            .sources
            .into_iter()
            .filter(|s| referenced.contains(&s.id))
            .collect();
        self.report.outcome = if self.report.execution != Execution::Finished {
            Outcome::OperationalFailure
        } else if self
            .report
            .findings
            .iter()
            .any(|f| f.severity == Severity::Error)
        {
            Outcome::LintFailure
        } else {
            Outcome::Success
        };
        self.report
    }
    fn history_origins<'a>(&self, origins: &'a [Location]) -> Cow<'a, [Location]> {
        let Some(trace) = self.history_origins.as_ref() else {
            return Cow::Borrowed(origins);
        };
        let witnesses = self.history_cache.get_or_init(|| trace.witnesses());
        let mut result = origins.to_vec();
        let mut known: BTreeSet<_> = result.iter().cloned().collect();
        for origin in witnesses {
            if known.insert(origin.clone()) {
                result.push(origin.clone());
            }
        }
        Cow::Owned(result)
    }
}

fn subject_origins(subject: &Subject) -> impl Iterator<Item = &Location> {
    let origins = match subject {
        Subject::ProtocolOccurrence { origin, .. } => [Some(origin), None],
        Subject::Occurrence(evidence) => [Some(&evidence.origin), None],
        Subject::ActionField { action, .. } => [Some(&action.origin), None],
        Subject::Relation { left, right } => [Some(&left.origin), Some(&right.origin)],
        _ => [None, None],
    };
    origins.into_iter().flatten()
}

#[cfg(test)]
mod tests {
    use super::{
        Builder, DiagnosticKind, Disposition, EvidenceRef, Execution, ExecutionError, PathSegment,
        Subject,
    };
    use crate::lint::{Config, Group, RawCommit, inspect_commits};

    #[test]
    fn independent_operational_errors_are_merged_sorted_and_deduplicated() {
        // GIVEN: independent failures vary across every part of the public ordering key.
        let mut builder = Builder::new(0, &Config::default());
        let expected = [
            ("a", None, "z"),
            ("a", Some("a"), "a"),
            ("a", Some("a"), "z"),
            ("a", Some("z"), "a"),
            ("z", None, "a"),
        ]
        .map(|(operation, source, message)| ExecutionError {
            operation: operation.into(),
            source: source.map(String::from),
            message: message.into(),
        });
        // WHEN: separate callers report unsorted batches, duplicates and an empty batch.
        builder.fail(vec![
            expected[4].clone(),
            expected[1].clone(),
            expected[1].clone(),
        ]);
        builder.fail(vec![
            expected[3].clone(),
            expected[2].clone(),
            expected[0].clone(),
        ]);
        builder.fail(vec![expected[4].clone()]);
        builder.fail(vec![]);
        let report = builder.finish();
        // THEN: finalization retains the complete union exactly once and reports exit 2.
        assert_eq!(report.execution(), &Execution::Failed(expected.to_vec()));
        assert_eq!(report.exit_code(), 2);
    }

    #[test]
    fn empty_operational_errors_preserve_finished_execution() {
        let mut builder = Builder::new(0, &Config::default());
        builder.fail(vec![]);
        let report = builder.finish();
        assert_eq!(report.execution(), &Execution::Finished);
        assert_ne!(report.exit_code(), 2);
    }

    fn fixture() -> (Builder, [EvidenceRef; 2]) {
        let config = Config {
            warnings_as_errors: false,
            ..Default::default()
        };
        let mut builder = Builder::new(1, &config);
        for rule in super::super::inventory()
            .into_iter()
            .filter(|r| r.group != Group::Content && r.id != "log.commitInfo.presence")
        {
            builder.coverage(
                rule.id,
                Subject::Commit,
                Disposition::Inapplicable,
                true,
                vec![],
            );
        }
        builder.scope(vec![1], vec![0]);
        builder.enumeration_closed(true);
        let endpoints = [0, 1].map(|version| {
            let seed = inspect_commits(
                &[RawCommit::new(
                    version,
                    concat!(
                        r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2,"#,
                        r#""embedded":"{\"literal.dot/slash\":1}"}}"#,
                        "\r\n"
                    ),
                )],
                version,
                &config,
            )
            .unwrap();
            let mut origin = seed
                .coverage()
                .iter()
                .find_map(|c| match &c.subject {
                    Subject::ProtocolOccurrence { origin, .. } => Some(origin.clone()),
                    _ => None,
                })
                .unwrap();
            origin.path.extend([
                PathSegment::Key("embedded".into()),
                PathSegment::Embedded,
                PathSegment::Key("literal.dot/slash".into()),
            ]);
            origin.span = None;
            builder.sources.extend_from_slice(seed.sources());
            EvidenceRef {
                origin,
                ordinals: vec![0],
            }
        });
        (builder, endpoints)
    }

    #[rstest::rstest]
    #[case::evaluated(Disposition::Evaluated)]
    #[case::inapplicable(Disposition::Inapplicable)]
    fn partial_coverage_keeps_all_causes_after_later_completion(#[case] completion: Disposition) {
        // GIVEN: owned original evidence and a configuration that permits catalog warnings.
        let (mut builder, [_, endpoint]) = fixture();
        let subject = Subject::Occurrence(endpoint);
        // WHEN: independent missing facts block a subject before another comparison finishes.
        for message in ["missing predecessor clock", "ambiguous metadata"] {
            let cause = builder.fact_cause(&subject, message.into(), &[]);
            builder.coverage(
                "log.commitInfo.presence",
                subject.clone(),
                Disposition::Blocked,
                false,
                vec![cause.clone()],
            );
            builder.diagnostic(
                "log.commitInfo.presence",
                subject.clone(),
                DiagnosticKind::Blocked,
                &[],
                ("usable evidence", message),
                vec![cause],
            );
        }
        builder.coverage(
            "log.commitInfo.presence",
            subject.clone(),
            completion,
            true,
            vec![],
        );
        builder.coverage(
            "log.commitInfo.presence",
            Subject::Commit,
            Disposition::Evaluated,
            true,
            vec![],
        );
        let report = builder.finish();
        // THEN: public coverage keeps both causes and partial closure independently of success.
        let entry = report
            .coverage()
            .iter()
            .find(|c| c.subject == subject)
            .unwrap();
        assert_eq!(entry.disposition, Disposition::Blocked);
        assert!(!entry.enumeration_closed);
        assert_eq!(entry.causes.len(), 2);
        assert!(report.is_success());
        assert!(!report.is_complete());
        assert_eq!(report.sources().len(), 1);
        assert_eq!(report.sources()[0].id.version, 1);
        assert_eq!(report.findings().len(), 2);
    }

    #[rstest::rstest]
    #[case::evaluated(Disposition::Evaluated, true)]
    #[case::unfinished(Disposition::Pending, false)]
    fn relation_coverage_owns_both_original_sources(
        #[case] disposition: Disposition,
        #[case] complete: bool,
    ) {
        // GIVEN: two original versions whose embedded observations participate in one relation.
        let (mut builder, [left, right]) = fixture();
        let subject = Subject::Relation { left, right };
        // WHEN: the relation has completed or remains undisposed when its phase finishes.
        builder.coverage(
            "log.commitInfo.presence",
            subject,
            disposition,
            complete,
            vec![],
        );
        builder.coverage(
            "log.commitInfo.presence",
            Subject::Commit,
            Disposition::Evaluated,
            true,
            vec![],
        );
        let report = builder.finish();
        // THEN: every endpoint remains owned and paths retain literal keys/embedded boundaries.
        assert!(report.is_success());
        assert_eq!(report.is_complete(), complete);
        assert_eq!(report.findings().is_empty(), complete);
        assert_eq!(
            report
                .sources()
                .iter()
                .map(|s| s.id.version)
                .collect::<Vec<_>>(),
            [0, 1]
        );
        let json: serde_json::Value = serde_json::from_str(&report.to_json().unwrap()).unwrap();
        let relation = json["coverage"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["subject"]["kind"] == "relation")
            .unwrap();
        let endpoints = &relation["subject"]["name"];
        assert_eq!(endpoints["left"]["origin"]["source"]["version"], 0);
        assert_eq!(endpoints["right"]["origin"]["source"]["version"], 1);
        assert_eq!(endpoints["left"]["origin"]["path"][2]["kind"], "embedded");
        assert_eq!(
            endpoints["right"]["origin"]["path"][3]["value"],
            "literal.dot/slash"
        );
        assert!(report.to_text().contains(if complete {
            "coverage: complete for enabled inventory"
        } else {
            "coverage: incomplete"
        }));
    }

    #[rstest::rstest]
    #[case::inapplicable(Disposition::Inapplicable, true, true)]
    #[case::unknown(Disposition::Blocked, false, false)]
    #[case::unfinished(Disposition::Pending, false, false)]
    fn coverage_distinguishes_closed_inapplicability_unknown_and_unfinished_work(
        #[case] disposition: Disposition,
        #[case] closed: bool,
        #[case] complete: bool,
    ) {
        // GIVEN: one enabled warning obligation whose applicability has separate outcomes.
        let (mut builder, _) = fixture();
        // WHEN: finalization receives established inapplicability, a gap, or undispatched work.
        if disposition != Disposition::Pending {
            let causes = if disposition == Disposition::Blocked {
                let cause =
                    builder.fact_cause(&Subject::Commit, "unknown applicability".into(), &[]);
                builder.diagnostic(
                    "log.commitInfo.presence",
                    Subject::Commit,
                    DiagnosticKind::Blocked,
                    &[],
                    ("known applicability", "unknown applicability"),
                    vec![cause.clone()],
                );
                vec![cause]
            } else {
                vec![]
            };
            builder.coverage(
                "log.commitInfo.presence",
                Subject::Commit,
                disposition,
                closed,
                causes,
            );
        }
        let report = builder.finish();
        // THEN: success never converts missing work into a complete or inapplicable obligation.
        assert!(report.is_success());
        assert_eq!(report.is_complete(), complete);
        assert_eq!(
            report
                .coverage()
                .iter()
                .find(|entry| entry.rule == "log.commitInfo.presence"
                    && entry.subject == Subject::Commit)
                .unwrap()
                .disposition,
            if complete {
                Disposition::Inapplicable
            } else {
                Disposition::Blocked
            }
        );
        assert_eq!(report.findings().is_empty(), complete);
        assert_eq!(report.causes().is_empty(), complete);
    }

    #[test]
    fn undisposed_occurrences_retain_independent_located_causes() {
        // GIVEN: two independently initialized original occurrences in a completed phase.
        let (mut builder, endpoints) = fixture();
        for endpoint in endpoints {
            builder.coverage(
                "log.commitInfo.presence",
                Subject::Occurrence(endpoint),
                Disposition::Pending,
                false,
                vec![],
            );
        }
        builder.coverage(
            "log.commitInfo.presence",
            Subject::Commit,
            Disposition::Evaluated,
            true,
            vec![],
        );
        // WHEN: finalization discovers the undisposed subjects after the phase has returned.
        let report = builder.finish();
        // THEN: neither omission hides the other or loses its original source association.
        assert!(report.is_success());
        assert!(!report.is_complete());
        assert_eq!(report.causes().len(), 2);
        assert_eq!(report.findings().len(), 2);
        assert!(report.findings().iter().all(|f| f.primary.is_some()));
        assert_ne!(report.findings()[0].causes, report.findings()[1].causes);
        assert_eq!(report.sources().len(), 2);
    }
}
