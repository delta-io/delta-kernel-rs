use std::slice;
use std::sync::{LazyLock, Mutex, MutexGuard};

use url::Url;

use crate::actions::visitors::InCommitTimestampVisitor;
use crate::actions::{COMMIT_INFO_FIELD, METADATA_FIELD, Metadata, PROTOCOL_FIELD, Protocol};
use crate::commit_range::with_version_context;
use crate::engine_data::RowVisitor as _;
use crate::path::ParsedLogPath;
use crate::schema::{SchemaRef, lazy_schema_ref};
use crate::table_configuration::{InCommitTimestampEnablement, TableConfiguration};
use crate::table_features::{Operation, ensure_table_can_be_read};
use crate::{Engine, FileDataReadResultIterator, KernelError, KernelResult, Result, Version};

/// A Delta log action kind.
///
/// Callers that need to read multiple action types pass a slice
/// (e.g. `&[DeltaAction::Add, DeltaAction::Remove]`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DeltaAction {
    Add,
    Remove,
    Metadata,
    Protocol,
    CommitInfo,
    Cdc,
    DomainMetadata,
    SetTxn,
    CheckpointMetadata,
    Sidecar,
}

/// The effective `(Protocol, Metadata)` a commit range has observed so far.
///
/// [`super::CommitRange::commits`] seeds it from the start snapshot, or leaves both halves `None`
/// when validation is purely commit-driven. The range iterator and the commits it yields share
/// one instance: each commit overlays the protocol and metadata it carries, and the next commit
/// is validated against the result. A `None` half means "not observed yet", never "cleared".
#[derive(Clone, Debug, Default)]
pub(crate) struct TrackedState {
    pub(crate) protocol: Option<Protocol>,
    pub(crate) metadata: Option<Metadata>,
}

impl TrackedState {
    /// Overlays the protocol and metadata a commit carries; a `None` half keeps the inherited
    /// value.
    fn overlay(&mut self, protocol: Option<Protocol>, metadata: Option<Metadata>) {
        if protocol.is_some() {
            self.protocol = protocol;
        }
        if metadata.is_some() {
            self.metadata = metadata;
        }
    }

    /// The effective table configuration at `version`, or `None` while either half is unknown.
    fn table_configuration(
        &self,
        table_root: &Url,
        version: Version,
    ) -> Result<Option<TableConfiguration>> {
        match (&self.protocol, &self.metadata) {
            (Some(protocol), Some(metadata)) => Ok(Some(TableConfiguration::try_new(
                metadata.clone(),
                protocol.clone(),
                table_root.clone(),
                version,
            )?)),
            _ => Ok(None),
        }
    }

    /// Validates the overlaid state and, when it is readable, returns the effective table
    /// configuration at `version`.
    fn validate_at(
        &self,
        table_root: &Url,
        version: Version,
    ) -> Result<Option<TableConfiguration>> {
        let table_config = self.table_configuration(table_root, version)?;
        ensure_commit_readable(table_config.as_ref(), self.protocol.as_ref())?;
        Ok(table_config)
    }
}

/// Locks the tracked state shared by a commit range iterator and its commits.
pub(crate) fn lock_tracked(
    tracked: &Mutex<TrackedState>,
) -> KernelResult<MutexGuard<'_, TrackedState>> {
    tracked
        .lock()
        .map_err(|_| KernelError::internal_error("commit range tracked state mutex poisoned"))
}

/// Read schema for the per-commit header: protocol + metadata (for validation and the effective
/// table configuration) plus commitInfo (for the in-commit timestamp).
static HEADER_READ_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    (&PROTOCOL_FIELD),
    (&METADATA_FIELD),
    (&COMMIT_INFO_FIELD),
};

/// Per-commit handle returned by [`super::CommitRange::commits`].
///
/// Carries the commit's version and timestamp. Building it validates the commit against the
/// iterator's tracked `Protocol` / `Metadata` and overlays what the commit carries onto that
/// state. Reading the commit's action batches is lazy and re-buildable via
/// [`Self::get_actions`], which issues a fresh JSON read on every call.
pub struct CommitAction {
    log_path: ParsedLogPath,
    read_schema: SchemaRef,
    /// Resolved commit timestamp (in-commit timestamp or file `last_modified`).
    timestamp: i64,
}

impl CommitAction {
    /// Construct and fully initialize a [`CommitAction`] for one commit JSON file.
    ///
    /// `tracked` carries the effective `(Protocol, Metadata)` inherited from prior commits (or
    /// from a start snapshot). This reads the commit's header (`[protocol, metadata,
    /// commitInfo]`), overlays any `Protocol` / `Metadata` the commit carries onto a copy of the
    /// tracked state, validates that the kernel can read the resulting configuration, resolves
    /// the commit timestamp, and only then publishes the overlaid state back into `tracked`, so
    /// a rejected commit leaves the tracked state untouched.
    pub(crate) fn try_new(
        engine: &dyn Engine,
        table_root: Url,
        log_path: ParsedLogPath,
        read_schema: SchemaRef,
        tracked: &Mutex<TrackedState>,
    ) -> Result<Self> {
        let header = read_commit_header(engine, &log_path)?;
        let mut guard = lock_tracked(tracked)?;
        let mut effective = guard.clone();
        effective.overlay(header.protocol, header.metadata);
        // Build the effective table configuration once (when both protocol and metadata are
        // known) and reuse it for both validation and timestamp resolution.
        let table_config = effective.validate_at(&table_root, log_path.version)?;
        let timestamp = resolve_commit_timestamp(
            log_path.version,
            log_path.location.last_modified,
            table_config.as_ref(),
            header.in_commit_timestamp,
        )?;
        *guard = effective;
        Ok(Self {
            log_path,
            read_schema,
            timestamp,
        })
    }

    /// Commit version of this commit.
    pub fn version(&self) -> Version {
        self.log_path.version
    }

    /// Commit timestamp in milliseconds since epoch.
    ///
    /// For tables with in-commit timestamps enabled, this is the commit's
    /// `commitInfo.inCommitTimestamp` (for versions at or after the enablement version);
    /// otherwise it is the commit file's `last_modified` time. When the effective table
    /// configuration cannot be determined (e.g. a snapshot-less range that has not yet observed
    /// a `Metadata` action), the timestamp is best-effort: the in-commit timestamp if physically
    /// present, else `last_modified`. The value is not guaranteed monotonic across the
    /// enablement boundary or in such best-effort ranges.
    pub fn timestamp(&self) -> i64 {
        self.timestamp
    }

    /// Return an iterator over the commit's action batches projected to the
    /// caller-requested `read_schema`.
    ///
    /// Batches contain raw actions exactly as recorded in the commit JSON; no column-mapping
    /// translation is applied.
    pub fn get_actions(&self, engine: &dyn Engine) -> KernelResult<FileDataReadResultIterator> {
        engine.json_handler().read_json_files(
            slice::from_ref(&self.log_path.location),
            self.read_schema.clone(),
            None,
        )
    }
}

/// What a commit's header read extracted: the `Protocol` / `Metadata` the commit carries, if
/// any, and its `inCommitTimestamp`, if present.
struct CommitHeader {
    protocol: Option<Protocol>,
    metadata: Option<Metadata>,
    in_commit_timestamp: Option<i64>,
}

/// Reads the commit at `log_path` projected to `[protocol, metadata, commitInfo]`, stopping once
/// both a protocol and a metadata action have been found.
fn read_commit_header(engine: &dyn Engine, log_path: &ParsedLogPath) -> KernelResult<CommitHeader> {
    let json_iter = engine.json_handler().read_json_files(
        slice::from_ref(&log_path.location),
        HEADER_READ_SCHEMA.clone(),
        None,
    )?;

    let mut header = CommitHeader {
        protocol: None,
        metadata: None,
        in_commit_timestamp: None,
    };
    for (batch_index, batch_res) in json_iter.enumerate() {
        let batch = batch_res?;
        // The protocol requires commitInfo to be the first action when in-commit timestamps
        // are enabled, so it lives in the first batch (the visitor inspects only its first
        // row). Visiting only that batch matches the `table_changes` reference behavior.
        if batch_index == 0 {
            let mut ict_visitor = InCommitTimestampVisitor::default();
            ict_visitor.visit_rows_of(batch.as_ref())?;
            header.in_commit_timestamp = ict_visitor.in_commit_timestamp;
        }
        if header.protocol.is_none() {
            header.protocol = Protocol::try_new_from_data(batch.as_ref())?;
        }
        if header.metadata.is_none() {
            header.metadata = Metadata::try_new_from_data(batch.as_ref())?;
        }
        if header.protocol.is_some() && header.metadata.is_some() {
            break;
        }
    }
    Ok(header)
}

/// Resolves a commit's timestamp from the effective table configuration and the commit's
/// in-commit timestamp, following the in-commit timestamp protocol rules.
///
/// When the configuration is known and ICT is enabled, commits at or after the enablement
/// version use the in-commit timestamp (erroring if absent, which the protocol forbids);
/// commits before it use `last_modified`. When the configuration is unknown (protocol or
/// metadata not yet observed), this is best-effort: the in-commit timestamp if present, else
/// `last_modified`.
pub(super) fn resolve_commit_timestamp(
    version: Version,
    last_modified: i64,
    table_config: Option<&TableConfiguration>,
    extracted_ict: Option<i64>,
) -> KernelResult<i64> {
    let Some(table_config) = table_config else {
        return Ok(extracted_ict.unwrap_or(last_modified));
    };
    let ict_applies = match table_config.in_commit_timestamp_enablement()? {
        InCommitTimestampEnablement::NotEnabled => false,
        InCommitTimestampEnablement::Enabled { enablement: None } => true,
        InCommitTimestampEnablement::Enabled {
            enablement: Some((enablement_version, _)),
        } => version >= enablement_version,
    };
    if !ict_applies {
        return Ok(last_modified);
    }
    extracted_ict.ok_or_else(|| {
        with_version_context(
            version,
            KernelError::generic(
                "in-commit timestamp is enabled but missing ICT timestamp field in commit",
            ),
        )
    })
}

/// Validates that the kernel can read a commit, given its effective `table_config` (present iff
/// both protocol and metadata are known at the commit) and effective `protocol`.
pub(super) fn ensure_commit_readable(
    table_config: Option<&TableConfiguration>,
    protocol: Option<&Protocol>,
) -> Result<()> {
    match (table_config, protocol) {
        (Some(table_config), _) => table_config.ensure_operation_supported(Operation::Scan),
        (None, Some(protocol)) => Ok(ensure_table_can_be_read(protocol)?),
        (None, None) => Ok(()),
    }
}
