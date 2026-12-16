use std::iter::Peekable;
use std::slice;
use std::sync::{Arc, Mutex, MutexGuard};

use url::Url;

use crate::actions::visitors::InCommitTimestampVisitor;
use crate::actions::{COMMIT_INFO_FIELD, METADATA_FIELD, Metadata, PROTOCOL_FIELD, Protocol};
use crate::commit_range::with_version_context;
use crate::engine_data::RowVisitor as _;
use crate::expressions::Expression;
use crate::path::ParsedLogPath;
use crate::schema::{SchemaRef, StructType};
use crate::table_configuration::{InCommitTimestampEnablement, TableConfiguration};
use crate::table_features::{Operation, ensure_table_can_be_read};
use crate::{
    Engine, EngineData, Error, FileDataReadResultIterator, KernelError, KernelResult, Result,
    Version,
};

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

/// Locks state shared between a commit range iterator and its commits.
pub(crate) fn lock_shared<T>(mutex: &Mutex<T>) -> KernelResult<MutexGuard<'_, T>> {
    mutex
        .lock()
        .map_err(|_| KernelError::internal_error("commit range shared state mutex poisoned"))
}

/// Folds the protocol and metadata that `batch` carries into `target`, validating the result
/// before publishing it, so a rejected batch leaves `target` untouched. Returns the effective
/// table configuration when the batch changed the state and both halves are known. A batch
/// that carries neither action is a no-op.
fn observe(
    target: &Mutex<TrackedState>,
    table_root: &Url,
    version: Version,
    batch: &dyn EngineData,
) -> Result<Option<TableConfiguration>> {
    let protocol = Protocol::try_new_from_data(batch)?;
    let metadata = Metadata::try_new_from_data(batch)?;
    if protocol.is_none() && metadata.is_none() {
        return Ok(None);
    }
    let mut guard = lock_shared(target)?;
    let mut effective = guard.clone();
    effective.overlay(protocol, metadata);
    let table_config = effective.validate_at(table_root, version)?;
    *guard = effective;
    Ok(table_config)
}

/// The schemas a commit range reads its commits with.
#[derive(Clone, Debug)]
pub(crate) struct ActionSchemas {
    /// The caller's columns, one per requested [`DeltaAction`].
    pub(crate) read: SchemaRef,
    /// `read` plus whichever of `protocol`, `metadata` and `commitInfo` it lacks, so one read of
    /// a commit serves both the caller's actions and the header the kernel tracks.
    union: SchemaRef,
    /// Whether `union` differs from `read`, in which case batches read with it are projected
    /// back before they reach the caller.
    needs_projection: bool,
}

impl ActionSchemas {
    /// Derives the union read schema from the caller's `read` schema.
    pub(crate) fn new(read: SchemaRef) -> KernelResult<Self> {
        let missing: Vec<_> = [&*PROTOCOL_FIELD, &*METADATA_FIELD, &*COMMIT_INFO_FIELD]
            .into_iter()
            .filter(|field| !read.contains(field.name()))
            .cloned()
            .collect();
        if missing.is_empty() {
            return Ok(Self {
                union: read.clone(),
                read,
                needs_projection: false,
            });
        }
        let union = Arc::new(StructType::try_new(read.fields().cloned().chain(missing))?);
        Ok(Self {
            read,
            union,
            needs_projection: true,
        })
    }
}

/// Narrows a batch read with the header fields back to the caller's `read_schema`, keeping the
/// caller's column order.
fn projection_to(read_schema: &SchemaRef) -> Expression {
    Expression::struct_from(
        read_schema
            .fields()
            .map(|field| Expression::column([field.name()])),
    )
}

/// Converts an error raised while streaming a commit's batches into the [`KernelError`] the
/// batch iterator yields, adding commit-version context. The iterator's item type is fixed by
/// [`FileDataReadResultIterator`], so a Delta error cannot be preserved as is.
fn into_batch_error(version: Version, error: Error) -> KernelError {
    match error {
        Error::Kernel(error) => with_version_context(version, error),
        Error::Delta(error) => KernelError::generic(format!("commit v={version}: {error}")),
    }
}

/// Per-commit handle returned by [`super::CommitRange::commits`].
///
/// Carries the commit's version and timestamp. Building it opens the commit file once, reading
/// the caller's actions together with the `protocol`, `metadata` and `commitInfo` the kernel
/// tracks, and validates the first batch against the iterator's tracked state. The first
/// [`Self::get_actions`] call continues that same read; later batches that carry a protocol or
/// metadata action are validated as they stream. A second call re-reads the file.
pub struct CommitAction {
    table_root: Url,
    log_path: ParsedLogPath,
    schemas: ActionSchemas,
    /// Where the first pass over this commit publishes the protocol and metadata it observes:
    /// the range's tracked state in ascending order, or a commit-local copy in descending order,
    /// where nothing flows to the next commit.
    target: Arc<Mutex<TrackedState>>,
    /// The tracked state before this commit. A re-read validates against a copy of it.
    seed: TrackedState,
    /// Resolved commit timestamp (in-commit timestamp or file `last_modified`).
    timestamp: i64,
    /// The read opened when the commit was built, taken by the first `get_actions` call.
    stream: Mutex<Option<Peekable<FileDataReadResultIterator>>>,
}

impl CommitAction {
    /// Construct and fully initialize a [`CommitAction`] for one commit JSON file.
    ///
    /// `tracked` carries the effective `(Protocol, Metadata)` inherited from prior commits (or
    /// from a start snapshot). This opens the commit with the union schema, peeks its first batch,
    /// overlays any `Protocol` / `Metadata` that batch carries onto the tracked state (or onto a
    /// commit-local copy when `publish` is false), validates that the kernel can read the
    /// resulting configuration, and resolves the commit timestamp. A rejected commit leaves the
    /// tracked state untouched.
    pub(crate) fn try_new(
        engine: &dyn Engine,
        table_root: Url,
        log_path: ParsedLogPath,
        schemas: ActionSchemas,
        tracked: &Arc<Mutex<TrackedState>>,
        publish: bool,
    ) -> Result<Self> {
        let version = log_path.version;
        let seed = lock_shared(tracked)?.clone();
        let target = if publish {
            tracked.clone()
        } else {
            Arc::new(Mutex::new(seed.clone()))
        };
        let mut stream = engine
            .json_handler()
            .read_json_files(
                slice::from_ref(&log_path.location),
                schemas.union.clone(),
                None,
            )?
            .peekable();

        // The protocol requires commitInfo to be the first action when in-commit timestamps are
        // enabled, so it lives in the first batch (the visitor inspects only its first row).
        // Visiting only that batch matches the `table_changes` reference behavior.
        let mut in_commit_timestamp = None;
        let mut table_config = None;
        match stream.peek() {
            Some(Ok(first)) => {
                let mut ict_visitor = InCommitTimestampVisitor::default();
                ict_visitor.visit_rows_of(first.as_ref())?;
                in_commit_timestamp = ict_visitor.in_commit_timestamp;
                table_config = observe(&target, &table_root, version, first.as_ref())?;
            }
            // Surface a failed read while building the commit, where it gets version context.
            Some(Err(_)) => {
                if let Some(Err(error)) = stream.next() {
                    return Err(error.into());
                }
            }
            // An empty commit file: nothing to validate; the timestamp is `last_modified`.
            None => {}
        }
        if table_config.is_none() {
            table_config = lock_shared(&target)?.table_configuration(&table_root, version)?;
        }
        let timestamp = resolve_commit_timestamp(
            version,
            log_path.location.last_modified,
            table_config.as_ref(),
            in_commit_timestamp,
        )?;
        Ok(Self {
            table_root,
            log_path,
            schemas,
            target,
            seed,
            timestamp,
            stream: Mutex::new(Some(stream)),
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
    ///
    /// The effective configuration is the tracked state overlaid with the protocol and metadata
    /// found in the commit's first batch, which is where writers place them.
    pub fn timestamp(&self) -> i64 {
        self.timestamp
    }

    /// Return an iterator over the commit's action batches projected to the
    /// caller-requested `read_schema`.
    ///
    /// The first call continues the read opened when the commit was built, so a commit that is
    /// read once costs one JSON read. Later calls re-read the file and yield the same content.
    /// Either way, a batch that carries a protocol or metadata action is validated before it is
    /// yielded, and an unreadable configuration ends the iterator with an error carrying the
    /// commit version.
    ///
    /// Batches contain raw actions exactly as recorded in the commit JSON; no column-mapping
    /// translation is applied.
    pub fn get_actions(&self, engine: &dyn Engine) -> KernelResult<FileDataReadResultIterator> {
        match lock_shared(&self.stream)?.take() {
            // First call: the first batch was already observed when the commit was built.
            Some(stream) => self.stream_batches(engine, Box::new(stream), self.target.clone(), 1),
            // Later calls: re-read with the same schema and re-validate against a copy of the
            // state this commit started from, so nothing flows back to the range iterator.
            None => {
                let stream = engine.json_handler().read_json_files(
                    slice::from_ref(&self.log_path.location),
                    self.schemas.union.clone(),
                    None,
                )?;
                let local = Arc::new(Mutex::new(self.seed.clone()));
                self.stream_batches(engine, stream, local, 0)
            }
        }
    }

    /// Observes protocol and metadata on each batch of `stream` after the first
    /// `already_observed` ones, publishing into `target`, then narrows the batch to the
    /// caller's schema.
    fn stream_batches(
        &self,
        engine: &dyn Engine,
        stream: FileDataReadResultIterator,
        target: Arc<Mutex<TrackedState>>,
        mut already_observed: usize,
    ) -> KernelResult<FileDataReadResultIterator> {
        let project = match self.schemas.needs_projection {
            true => Some(engine.evaluation_handler().new_expression_evaluator(
                self.schemas.union.clone(),
                Arc::new(projection_to(&self.schemas.read)),
                self.schemas.read.clone().into(),
            )?),
            false => None,
        };
        let table_root = self.table_root.clone();
        let version = self.version();
        Ok(Box::new(stream.map(move |batch| {
            let batch = batch?;
            if already_observed > 0 {
                already_observed -= 1;
            } else {
                observe(&target, &table_root, version, batch.as_ref())
                    .map_err(|error| into_batch_error(version, error))?;
            }
            match &project {
                Some(project) => project.evaluate(batch.as_ref()),
                None => Ok(batch),
            }
        })))
    }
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
