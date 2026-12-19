use std::slice;
use std::sync::LazyLock;

use url::Url;

use crate::actions::visitors::{InCommitTimestampVisitor, ManifestContentRootVersionVisitor};
use crate::actions::{
    COMMIT_INFO_NAME, METADATA_FIELD, Metadata, PROTOCOL_FIELD, Protocol,
    file_actions_only_in_tree_error, schema_contains_file_actions,
};
use crate::commit_range::with_version_context;
use crate::engine_data::RowVisitor as _;
use crate::path::ParsedLogPath;
use crate::schema::{SchemaRef, lazy_schema_ref};
use crate::table_configuration::{InCommitTimestampEnablement, TableConfiguration};
use crate::table_features::{Operation, TableFeature, ensure_table_can_be_read};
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

/// Read schema for the per-commit header: protocol + metadata (for validation and the effective
/// table configuration) plus commitInfo (for the in-commit timestamp).
static HEADER_READ_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    (&PROTOCOL_FIELD),
    (&METADATA_FIELD),
    nullable COMMIT_INFO_NAME: {
        nullable "inCommitTimestamp": LONG,
        nullable "lastManifestCommit": {
            nullable "contentRootVersion": LONG,
        },
    },
};

/// Per-commit handle returned by [`super::CommitRange::commits`].
///
/// Carries the commit's version, timestamp, and effective `Protocol` / `Metadata`.
/// Each successful call to [`Self::get_actions`] returns a fresh iterator.
pub struct CommitAction {
    table_root: Url,
    log_path: ParsedLogPath,
    read_schema: SchemaRef,
    protocol: Option<Protocol>,
    metadata: Option<Metadata>,
    is_tree_only: bool,
    /// Resolved commit timestamp (in-commit timestamp or file `last_modified`).
    timestamp: i64,
}

impl CommitAction {
    /// Construct and fully initialize a [`CommitAction`] for one commit JSON file.
    ///
    /// `seed_protocol` / `seed_metadata` carry the effective `(Protocol, Metadata)` inherited
    /// from prior commits (or from a start snapshot). This reads the commit's header
    /// (`[protocol, metadata, commitInfo]`), overlays any `Protocol` / `Metadata` the commit
    /// carries onto the seed, validates that the kernel can read the resulting configuration,
    /// and resolves the commit timestamp.
    pub(crate) fn try_new(
        engine: &dyn Engine,
        table_root: Url,
        log_path: ParsedLogPath,
        read_schema: SchemaRef,
        seed_protocol: Option<Protocol>,
        seed_metadata: Option<Metadata>,
    ) -> Result<Self> {
        let timestamp = log_path.location.last_modified;
        let mut this = Self {
            table_root,
            log_path,
            read_schema,
            protocol: seed_protocol,
            metadata: seed_metadata,
            is_tree_only: false,
            timestamp,
        };
        let extracted_ict = this.read_commit_header(engine)?;
        // Build the effective table configuration once (when both protocol and metadata are
        // known) and reuse it for both validation and timestamp resolution.
        let table_config = match (&this.protocol, &this.metadata) {
            (Some(protocol), Some(metadata)) => Some(TableConfiguration::try_new(
                metadata.clone(),
                protocol.clone(),
                this.table_root.clone(),
                this.version(),
            )?),
            (None, Some(metadata)) => {
                // Partial ranges and descending iteration may not have a protocol.
                // Still reject invalid retention properties before exposing the commit.
                metadata.parse_table_properties()?;
                None
            }
            _ => None,
        };
        this.protocol_validation(&table_config)?;
        this.resolve_timestamp(&table_config, extracted_ict)?;
        Ok(this)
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

    pub(crate) fn protocol(&self) -> Option<&Protocol> {
        self.protocol.as_ref()
    }

    pub(crate) fn metadata(&self) -> Option<&Metadata> {
        self.metadata.as_ref()
    }

    /// Read the commit header projected to `[protocol, metadata, commitInfo]`, overlay any
    /// `Protocol` / `Metadata` the commit carries onto `self` (a `None` extraction does NOT clear
    /// the inherited value), and return the commit's `inCommitTimestamp` if present.
    fn read_commit_header(&mut self, engine: &dyn Engine) -> KernelResult<Option<i64>> {
        let json_iter = engine.json_handler().read_json_files(
            slice::from_ref(&self.log_path.location),
            HEADER_READ_SCHEMA.clone(),
            None,
        )?;

        let reads_file_actions = schema_contains_file_actions(&self.read_schema);
        let mut extracted_protocol: Option<Protocol> = None;
        let mut extracted_metadata: Option<Metadata> = None;
        let mut ict_visitor = InCommitTimestampVisitor::default();
        let mut root_visitor = ManifestContentRootVersionVisitor::default();
        for (batch_index, batch_res) in json_iter.enumerate() {
            let batch = batch_res?;
            root_visitor.visit_rows_of(batch.as_ref())?;
            // When ICT is enabled, commitInfo is first, so its batch has already been visited.
            if batch_index == 0 {
                ict_visitor.visit_rows_of(batch.as_ref())?;
            }
            if extracted_protocol.is_none() {
                extracted_protocol = Protocol::try_new_from_data(batch.as_ref())?;
            }
            if extracted_metadata.is_none() {
                extracted_metadata = Metadata::try_new_from_data(batch.as_ref())?;
            }
            let effective_protocol = extracted_protocol.as_ref().or(self.protocol.as_ref());
            let needs_pointer = reads_file_actions
                && effective_protocol.is_none_or(|protocol| {
                    protocol.has_table_feature(&TableFeature::AdaptiveMetadataPreview)
                });
            let pointer_resolved = !needs_pointer || root_visitor.points_at(self.version());
            if extracted_protocol.is_some() && extracted_metadata.is_some() && pointer_resolved {
                break;
            }
        }

        if extracted_protocol.is_some() {
            self.protocol = extracted_protocol;
        }
        if extracted_metadata.is_some() {
            self.metadata = extracted_metadata;
        }
        self.is_tree_only = self.protocol.as_ref().is_none_or(|protocol| {
            protocol.has_table_feature(&TableFeature::AdaptiveMetadataPreview)
        }) && root_visitor.points_at(self.version());
        Ok(ict_visitor.in_commit_timestamp)
    }

    /// Resolve and store the effective commit timestamp. See [`resolve_commit_timestamp`].
    fn resolve_timestamp(
        &mut self,
        table_config: &Option<TableConfiguration>,
        extracted_ict: Option<i64>,
    ) -> KernelResult<()> {
        self.timestamp = resolve_commit_timestamp(
            self.version(),
            self.log_path.location.last_modified,
            table_config.as_ref(),
            extracted_ict,
        )?;
        Ok(())
    }

    /// Validate that the kernel can read this commit. See [`ensure_commit_readable`].
    fn protocol_validation(&self, table_config: &Option<TableConfiguration>) -> Result<()> {
        ensure_commit_readable(table_config.as_ref(), self.protocol.as_ref())
    }

    /// Returns the commit's action batches projected to the caller-requested `read_schema`.
    ///
    /// Returns [`KernelError::Unsupported`] before yielding any batches if the request includes
    /// [`DeltaAction::Add`] or [`DeltaAction::Remove`] and the commit stores its file actions only
    /// in the adaptiveMetadata tree. To read other actions from that commit, omit `Add` and
    /// `Remove` from the request. When no snapshot or protocol action resolves the protocol, a
    /// matching content-root pointer is treated cautiously and rejected as tree-only.
    ///
    /// Batches contain raw actions exactly as recorded in the commit JSON; no column-mapping
    /// translation is applied.
    pub fn get_actions(&self, engine: &dyn Engine) -> KernelResult<FileDataReadResultIterator> {
        if self.is_tree_only && schema_contains_file_actions(&self.read_schema) {
            return Err(file_actions_only_in_tree_error(
                self.version(),
                "file action reads",
            ));
        }
        engine.json_handler().read_json_files(
            slice::from_ref(&self.log_path.location),
            self.read_schema.clone(),
            None,
        )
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
