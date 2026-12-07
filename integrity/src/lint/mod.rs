//! Configurable selected-version lints over original log evidence.
//!
//! Metadata checks cover protocol/features, schemas/expressions, properties, domains and
//! transactions. Original JSON has a separate source pass; standard Arrow readers and declarative
//! plans feed shared structural and typed semantic checks. [`inspect_arrow`] and [`inspect_plan`]
//! accept one commit without original-source or preceding-state evidence. Shared log syntax checks
//! run when either checking group is enabled.
//! Content checks relate commit intent to actions, validate prepared statistics and partition
//! representations, and inspect referenced object availability, lengths and Parquet footer
//! metadata. Supported portable deletion vectors are decoded to check framing, cardinality and
//! row-index bounds against qualified footer counts. Data rows are not decoded. Unsupported
//! obligations retain explicit coverage gaps.
//! Select a version explicitly; no latest or history default is provided. Warn is promoted by
//! default. Success describes the configured lint run, while coverage and exclusions describe its
//! limits.

mod config;
pub use config::{Basis, Config, Group, RuleDescriptor, Severity};

mod acquire;
mod actions;
mod artifacts;
mod content;
mod facts;
mod local;
mod log;
mod metadata;
mod physical;
mod render;
mod report;
mod rules;
mod stats;
mod structure;
mod syntax;
mod visit;
pub use structure::{inspect_arrow, inspect_plan};

use delta_kernel::engine::plans::PlanBasedEngine;
use url::Url;

pub use facts::{
    ActionOccurrence, Fact, PrecedingState, ProtocolMetadata, RawValue, VersionEnvironment,
};
pub use local::inspect_local;
pub use report::{
    ByteSpan, Cause, CoverageEntry, Diagnostic, DiagnosticKind, Disposition, EvidenceRef,
    Exclusion, Execution, ExecutionError, Location, Outcome, PathSegment, Report, Scope, Source,
    SourceId, Subject,
};
pub use rules::inventory;

/// Original commit bytes; UTF-8 decoding and JSON interpretation belong to inspection facts.
#[derive(Debug, Clone)]
pub struct RawCommit {
    /// Original table version.
    pub version: u64,
    /// Filename or caller-established source identity.
    pub source: String,
    /// Original unprojected bytes, including line endings and duplicate members.
    pub bytes: Vec<u8>,
    /// Observed storage modification time, when available.
    pub last_modified: Option<i64>,
}

impl RawCommit {
    /// Creates raw evidence with its canonical versioned JSON filename.
    pub fn new(version: u64, bytes: impl Into<Vec<u8>>) -> Self {
        Self {
            version,
            source: format!("{version:020}.json"),
            bytes: bytes.into(),
            last_modified: None,
        }
    }
}

/// Operational failure with an owned report and configuration supplied by the caller.
#[derive(Debug, Clone)]
pub enum InspectionFailure {
    /// Unconfigurable acquisition or processing errors, retaining finalized partial evidence.
    Operational {
        /// All observed operational errors.
        errors: Vec<ExecutionError>,
        /// Finalized report remains usable after inputs and executor resources drop.
        partial: Box<Report>,
    },
}

impl InspectionFailure {
    /// Returns the finalized partial report, including process exit 2.
    pub fn partial_report(&self) -> &Report {
        match self {
            Self::Operational { partial, .. } => partial,
        }
    }
}
impl std::fmt::Display for InspectionFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Operational { errors, .. } => {
                write!(f, "inspection failed operationally: {errors:?}")
            }
        }
    }
}
impl std::error::Error for InspectionFailure {}

/// Inspects the selected version; earlier commits supply prerequisite witnesses.
///
/// [`Config`] selects checking groups and warning promotion; [`inventory`] describes fixed lint
/// severities and their protocol or recommendation basis. Whole-commit P&M governs metadata,
/// with distinct preceding state for transitions. Unsupported semantics retain coverage gaps.
/// Both groups disabled returns exclusions without resolving or certifying a table version.
///
/// ```
/// use delta_integrity::lint::{self, Config, RawCommit};
///
/// let commit = RawCommit::new(0, concat!(
///     r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#, "\n",
///     r#"{"metaData":{"id":"12345678-1234-1234-1234-123456789abc","#,
///     r#""format":{"provider":"parquet","options":{}},"#,
///     r#""schemaString":"{\"type\":\"struct\",\"fields\":[]}","#,
///     r#""partitionColumns":[],"configuration":{}}}"#, "\n",
///     r#"{"commitInfo":{}}"#, "\n",
/// ));
/// let report = lint::inspect_commits(&[commit], 0, &Config::default())?;
/// assert!(report.is_success());
/// assert!(report.is_complete());
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub fn inspect_commits(
    commits: &[RawCommit],
    version: u64,
    config: &Config,
) -> Result<Report, InspectionFailure> {
    inspect_acquired(
        commits,
        version,
        config,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        None,
    )
}

/// Acquires original evidence through a [`PlanBasedEngine`]'s declarative plan executor.
///
/// Wrap a custom [`PlanExecutor`](delta_kernel::plans::PlanExecutor) with [`PlanBasedEngine::new`]
/// to supply evidence I/O. Listing and original-byte reads use executor operations directly.
/// The explicit selected target is pinned without falling back to another commit. Metadata-only
/// inspection reads original log evidence. With content enabled, referenced data and external DV
/// objects are read for existence, lengths, Parquet footer metadata and supported portable DV
/// payloads. DV framing, cardinality and row-index bounds are checked without decoding data rows.
/// Full object bytes are released after each object's checks; reports retain original footer and
/// DV fragments. Storage mtimes alone establish neither logical creation time nor generation.
/// Disabling both groups returns before Engine lookup or table URL validation.
pub fn inspect_table(
    engine: &PlanBasedEngine,
    root: &Url,
    version: u64,
    config: &Config,
) -> Result<Report, InspectionFailure> {
    if !config.has_enabled() {
        return inspect_commits(&[], version, config);
    }
    let acquired = acquire::acquire(engine, root, version);
    inspect_acquired(
        &acquired.commits,
        version,
        config,
        acquired.failures,
        acquired.artifacts,
        acquired.decoded,
        Some((engine, root, acquired.listing_closed)),
    )
}

pub(super) fn operational_failure(
    version: u64,
    config: &Config,
    error: ExecutionError,
) -> InspectionFailure {
    let mut builder = report::Builder::new(version, config);
    builder.fail(vec![error.clone()]);
    InspectionFailure::Operational {
        errors: vec![error],
        partial: Box::new(builder.finish()),
    }
}

fn inspect_acquired(
    commits: &[RawCommit],
    version: u64,
    config: &Config,
    mut errors: Vec<ExecutionError>,
    artifacts: Vec<acquire::Artifact>,
    decoded: Vec<artifacts::Decoded>,
    acquisition: Option<(&PlanBasedEngine, &Url, bool)>,
) -> Result<Report, InspectionFailure> {
    let directory_listing = acquisition.map(|(_, _, listing)| listing);
    let mut builder = report::Builder::new(version, config);
    builder.table_root = acquisition.map(|(_, root, _)| root.clone());
    if !config.has_enabled() {
        return Ok(builder.finish());
    }
    builder.enumeration_closed(directory_listing.unwrap_or(true));
    let prepared = facts::prepare(commits, version);
    builder.sources = prepared.sources;
    builder
        .sources
        .extend(decoded.iter().flat_map(|d| d.sources.clone()));
    for artifact in artifacts
        .iter()
        .filter(|a| a.kind == "hint" || a.kind == "checksum")
    {
        if let Some(bytes) = &artifact.bytes {
            let mut id = artifact.origin().source;
            builder.sources.push(Source {
                id: id.clone(),
                bytes: bytes.to_vec(),
            });
            id.first_line = 1;
            builder.sources.push(Source {
                id,
                bytes: bytes.to_vec(),
            });
        }
    }
    if let Some(commit) = prepared.commits.last().filter(|c| c.version == version) {
        let environment = commit.environment();
        builder.scope(
            vec![version],
            prepared
                .commits
                .iter()
                .filter(|c| c.version < version)
                .map(|c| c.version)
                .collect(),
        );
        let state = rules::dispatch(
            &environment,
            &prepared.commits,
            &artifacts,
            &decoded,
            directory_listing,
            &mut builder,
        );
        errors.extend(physical::inspect(
            state.as_ref(),
            acquisition.map(|(engine, root, _)| (engine, root)),
            &mut builder,
        ));
    } else {
        errors.push(ExecutionError {
            operation: "selected target".into(),
            source: Some(format!("{version:020}.json")),
            message: "requested commit is unavailable; no fallback target was selected".into(),
        });
    }
    builder.fail(errors);
    let report = builder.finish();
    if let Execution::Failed(errors) = report.execution() {
        Err(InspectionFailure::Operational {
            errors: errors.clone(),
            partial: Box::new(report),
        })
    } else {
        Ok(report)
    }
}
