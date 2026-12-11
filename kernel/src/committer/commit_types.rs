//! Commit metadata types for the committer module.

use std::collections::HashMap;

use url::Url;

use crate::actions::{DomainMetadata, Metadata, Protocol};
use crate::path::LogRoot;
#[cfg(any(test, feature = "test-utils"))]
use crate::schema::schema_ref;
use crate::{FileMeta, KernelError, KernelResult, Version};

/// The type of commit operation being performed. This communicates to the committer whether this
/// is a table creation or a write to an existing table, and whether the table is catalog-managed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitType {
    /// Creating a new table via filesystem (no catalog involvement).
    PathBasedCreate,
    /// Creating a new catalog-managed table.
    CatalogManagedCreate,
    /// Writing to an existing path-based table.
    PathBasedWrite,
    /// Writing to an existing catalog-managed table.
    CatalogManagedWrite,
    // TODO: Wire these up when ALTER TABLE SET TBLPROPERTIES is supported.
    /// Upgrading an existing path-based table to catalog-managed. Not currently supported.
    #[allow(dead_code)]
    UpgradeToCatalogManaged,
    /// Downgrading an existing catalog-managed table to path-based. Not currently supported.
    #[allow(dead_code)]
    DowngradeToPathBased,
}

impl CommitType {
    /// Returns `true` if this is a create-table commit (version 0).
    pub fn is_create(&self) -> bool {
        matches!(self, Self::PathBasedCreate | Self::CatalogManagedCreate)
    }

    /// Returns `true` if this commit includes a catalog-managed operation,
    /// including upgrade/downgrade.
    pub fn requires_catalog_committer(&self) -> bool {
        matches!(
            self,
            Self::CatalogManagedCreate
                | Self::CatalogManagedWrite
                | Self::UpgradeToCatalogManaged
                | Self::DowngradeToPathBased
        )
    }
}

/// The protocol and metadata state for this commit. Groups the read snapshot state (if any)
/// and the new state being committed (if any).
#[derive(Debug)]
pub struct CommitProtocolMetadata {
    /// Existing table protocol from read snapshot. `None` for create-table.
    read_protocol: Option<Protocol>,
    /// Existing table metadata from read snapshot. `None` for create-table.
    read_metadata: Option<Metadata>,
    /// New protocol being committed. `Some` for create-table and future ALTER TABLE.
    new_protocol: Option<Protocol>,
    /// New metadata being committed. `Some` for create-table and future ALTER TABLE.
    new_metadata: Option<Metadata>,
}

impl CommitProtocolMetadata {
    pub(crate) fn try_new(
        read_protocol: Option<Protocol>,
        read_metadata: Option<Metadata>,
        new_protocol: Option<Protocol>,
        new_metadata: Option<Metadata>,
    ) -> KernelResult<Self> {
        if read_protocol.is_some() != read_metadata.is_some() {
            return Err(KernelError::generic(
                "read_protocol and read_metadata must both be present or both be absent",
            ));
        }
        if read_protocol.is_none() && new_protocol.is_none() {
            return Err(KernelError::generic(
                "CommitProtocolMetadata requires at least one protocol (read or new)",
            ));
        }
        if read_metadata.is_none() && new_metadata.is_none() {
            return Err(KernelError::generic(
                "CommitProtocolMetadata requires at least one metadata (read or new)",
            ));
        }
        Ok(Self {
            read_protocol,
            read_metadata,
            new_protocol,
            new_metadata,
        })
    }

    /// Returns the protocol read by the transaction, or `None` for table creation.
    pub fn read_protocol(&self) -> Option<&Protocol> {
        self.read_protocol.as_ref()
    }

    /// Returns the metadata read by the transaction, or `None` for table creation.
    pub fn read_metadata(&self) -> Option<&Metadata> {
        self.read_metadata.as_ref()
    }

    /// Returns the protocol written by the transaction, if it changed.
    pub fn new_protocol(&self) -> Option<&Protocol> {
        self.new_protocol.as_ref()
    }

    /// Returns the metadata written by the transaction, if it changed.
    pub fn new_metadata(&self) -> Option<&Metadata> {
        self.new_metadata.as_ref()
    }
}

/// `CommitMetadata` bundles the metadata about a commit operation. This includes the commit path,
/// version, and protocol/metadata state of the table being committed to. Catalog committers can
/// use the protocol and metadata getters to validate or inspect the commit.
///
/// Note that this struct cannot be constructed. It is handed to the [`Committer`] (in the
/// [`commit`] method) by the kernel when a transaction is being committed.
///
/// See the [module-level documentation] for more details.
///
/// [`Committer`]: super::Committer
/// [`commit`]: super::Committer::commit
/// [module-level documentation]: crate::committer
#[derive(Debug)]
pub struct CommitMetadata {
    pub(crate) log_root: LogRoot,
    pub(crate) version: Version,
    pub(crate) commit_type: CommitType,
    pub(crate) in_commit_timestamp: i64,
    pub(crate) max_published_version: Option<Version>,
    /// Protocol and metadata state for this commit.
    pub(crate) protocol_metadata: CommitProtocolMetadata,
    /// Domain metadata actions in this commit (additions and removals).
    pub(crate) domain_metadata_changes: Vec<DomainMetadata>,
}

impl CommitMetadata {
    pub(crate) fn new(
        log_root: LogRoot,
        version: Version,
        commit_type: CommitType,
        in_commit_timestamp: i64,
        max_published_version: Option<Version>,
        protocol_metadata: CommitProtocolMetadata,
        domain_metadata_changes: Vec<DomainMetadata>,
    ) -> Self {
        Self {
            log_root,
            version,
            commit_type,
            in_commit_timestamp,
            max_published_version,
            protocol_metadata,
            domain_metadata_changes,
        }
    }

    /// The commit path is the absolute path (e.g. s3://bucket/table/_delta_log/{version}.json) to
    /// the published delta file for this commit.
    pub fn published_commit_path(&self) -> KernelResult<Url> {
        self.log_root
            .new_commit_path(self.version)
            .map(|p| p.location)
    }

    /// The staged commit path is the absolute path (e.g.
    /// s3://bucket/table/_delta_log/{version}.{uuid}.json) to the staged commit file.
    pub fn staged_commit_path(&self) -> KernelResult<Url> {
        self.log_root
            .new_staged_commit_path(self.version)
            .map(|p| p.location)
    }

    /// The version to which the transaction is being committed.
    pub fn version(&self) -> Version {
        self.version
    }

    /// The type of commit operation being performed.
    pub fn commit_type(&self) -> CommitType {
        self.commit_type
    }

    /// The in-commit timestamp for the commit. Note that this may differ from the actual commit
    /// file modification time.
    pub fn in_commit_timestamp(&self) -> i64 {
        self.in_commit_timestamp
    }

    /// The maximum published version of the table.
    pub fn max_published_version(&self) -> Option<Version> {
        self.max_published_version
    }

    /// The root URL of the table being committed to.
    pub fn table_root(&self) -> &Url {
        self.log_root.table_root()
    }

    /// Returns the protocol and metadata state read and written by this transaction.
    pub fn protocol_metadata(&self) -> &CommitProtocolMetadata {
        &self.protocol_metadata
    }

    /// Returns the domain metadata additions and removals written by this transaction.
    pub fn domain_metadata_changes(&self) -> &[DomainMetadata] {
        &self.domain_metadata_changes
    }

    /// Returns the effective protocol for this commit. Prefers new_protocol (create-table / ALTER
    /// TABLE), falling back to the read snapshot's protocol.
    pub fn effective_protocol(&self) -> KernelResult<&Protocol> {
        let pm = &self.protocol_metadata;
        pm.new_protocol
            .as_ref()
            .or(pm.read_protocol.as_ref())
            .ok_or_else(|| {
                KernelError::internal_error(
                    "CommitProtocolMetadata should have at least one protocol",
                )
            })
    }

    /// Returns the effective metadata for this commit. Prefers new_metadata (create-table / ALTER
    /// TABLE), falling back to the read snapshot's metadata.
    pub fn effective_metadata(&self) -> KernelResult<&Metadata> {
        let pm = &self.protocol_metadata;
        pm.new_metadata
            .as_ref()
            .or(pm.read_metadata.as_ref())
            .ok_or_else(|| {
                KernelError::internal_error(
                    "CommitProtocolMetadata should have at least one metadata",
                )
            })
    }

    /// Check if the effective protocol has a specific writer feature by name.
    pub fn has_writer_feature(&self, feature_name: &str) -> bool {
        self.effective_protocol()
            .ok()
            .and_then(|p| p.writer_features())
            .is_some_and(|features| features.iter().any(|f| f.as_ref() == feature_name))
    }

    /// Check if the effective protocol has a specific reader feature by name.
    pub fn has_reader_feature(&self, feature_name: &str) -> bool {
        self.effective_protocol()
            .ok()
            .and_then(|p| p.reader_features())
            .is_some_and(|features| features.iter().any(|f| f.as_ref() == feature_name))
    }

    /// Get the raw metadata configuration for the effective metadata. Returns `None` if no
    /// metadata is set.
    pub fn metadata_configuration(&self) -> Option<&HashMap<String, String>> {
        self.effective_metadata().ok().map(|m| m.configuration())
    }

    /// Returns `true` if this commit changes the table's protocol.
    pub fn has_protocol_change(&self) -> bool {
        self.protocol_metadata.new_protocol.is_some()
    }

    /// Returns `true` if this commit changes the table's metadata.
    pub fn has_metadata_change(&self) -> bool {
        self.protocol_metadata.new_metadata.is_some()
    }

    /// Returns `true` if this commit includes a domain metadata change for the given domain name.
    pub fn has_domain_metadata_change(&self, domain: &str) -> bool {
        self.domain_metadata_changes
            .iter()
            .any(|dm| dm.domain() == domain)
    }

    /// Creates a new `CommitMetadata` for the given `table_root` and `version`. Test-only.
    ///
    /// Uses a default modern protocol (empty features) and empty metadata.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn new_unchecked(table_root: Url, version: Version) -> KernelResult<Self> {
        Self::new_unchecked_with(table_root, version, vec![], vec![], HashMap::new())
    }

    /// Creates a new `CommitMetadata` with specific features and configuration. Test-only.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn new_unchecked_with(
        table_root: Url,
        version: Version,
        reader_features: Vec<&str>,
        writer_features: Vec<&str>,
        configuration: HashMap<String, String>,
    ) -> KernelResult<Self> {
        let log_root = LogRoot::new(table_root)?;
        let protocol = Protocol::try_new_modern(reader_features, writer_features)?;
        let schema = schema_ref! {};
        let metadata = Metadata::try_new(None, None, schema, vec![], 0, configuration)?;
        Ok(Self::new(
            log_root,
            version,
            CommitType::PathBasedWrite,
            0,
            None,
            CommitProtocolMetadata::try_new(Some(protocol), Some(metadata), None, None)?,
            vec![],
        ))
    }

    /// Marks this `CommitMetadata` as having a protocol change. Test-only.
    ///
    /// that changes the protocol.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn with_protocol_change(mut self) -> Self {
        let protocol = self.effective_protocol().ok().cloned();
        self.protocol_metadata.new_protocol = protocol;
        self
    }

    /// Marks this `CommitMetadata` as having a metadata change. Test-only.
    ///
    /// Copies the existing metadata into the `new_metadata` field to simulate an ALTER TABLE
    /// that changes the metadata.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn with_metadata_change(mut self) -> Self {
        let metadata = self.effective_metadata().ok().cloned();
        self.protocol_metadata.new_metadata = metadata;
        self
    }

    /// Adds a domain metadata change for the given domain name. Test-only.
    ///
    /// Creates a synthetic domain metadata entry to simulate a domain metadata change
    /// (e.g. clustering column change via ALTER TABLE CLUSTER BY).
    #[cfg(any(test, feature = "test-utils"))]
    pub fn with_domain_change(mut self, domain: &str) -> Self {
        self.domain_metadata_changes
            .push(DomainMetadata::new(domain.to_string(), String::new()));
        self
    }
}

/// `CommitResponse` is the result of committing a transaction via a catalog. The committer uses
/// this type to indicate whether or not the commit was successful or conflicted. The kernel then
/// transforms the associated [`Transaction`] into the appropriate state.
///
/// If the commit was successful, the committer returns `CommitResponse::Committed` with the commit
/// version set. If the commit conflicted (e.g. another writer committed to the same version), the
/// Committer returns `CommitResponse::Conflict` with the version that was attempted.
///
/// [`Transaction`]: crate::transaction::Transaction
#[derive(Debug)]
pub enum CommitResponse {
    Committed { file_meta: FileMeta },
    Conflict { version: Version },
}

#[cfg(test)]
mod tests {
    use std::ptr;

    use url::Url;
    use uuid::Uuid;

    use super::*;
    use crate::path::LogRoot;

    #[rstest::rstest]
    #[case::unpaired_read(
        true,
        false,
        false,
        false,
        "read_protocol and read_metadata must both be present or both be absent"
    )]
    #[case::missing_protocol(false, false, false, true, "requires at least one protocol")]
    #[case::missing_metadata(false, false, true, false, "requires at least one metadata")]
    fn rejects_incomplete_protocol_metadata(
        #[case] read_protocol: bool,
        #[case] read_metadata: bool,
        #[case] new_protocol: bool,
        #[case] new_metadata: bool,
        #[case] expected: &str,
    ) {
        let protocol = Protocol::try_new_modern(Vec::<&str>::new(), Vec::<&str>::new()).unwrap();
        let metadata =
            Metadata::try_new(None, None, schema_ref! {}, vec![], 0, HashMap::new()).unwrap();
        let result = CommitProtocolMetadata::try_new(
            read_protocol.then(|| protocol.clone()),
            read_metadata.then(|| metadata.clone()),
            new_protocol.then_some(protocol),
            new_metadata.then_some(metadata),
        );
        assert!(result.unwrap_err().to_string().contains(expected));
    }

    #[test]
    fn accepts_complete_read_state_and_rejects_invalid_table_root() {
        let protocol = Protocol::try_new_modern(Vec::<&str>::new(), Vec::<&str>::new()).unwrap();
        let metadata =
            Metadata::try_new(None, None, schema_ref! {}, vec![], 0, HashMap::new()).unwrap();
        let state =
            CommitProtocolMetadata::try_new(Some(protocol), Some(metadata), None, None).unwrap();
        assert!(state.read_protocol().is_some());
        assert!(state.read_metadata().is_some());
        let root = Url::parse("memory:///").unwrap();
        let commit = CommitMetadata::new_unchecked(root, 1).unwrap();
        assert_eq!(commit.version(), 1);
        let invalid_root = Url::parse("data:text/plain,table").unwrap();
        assert!(CommitMetadata::new_unchecked(invalid_root, 1).is_err());
    }

    #[test]
    fn missing_effective_state_reports_internal_errors() {
        let metadata = CommitMetadata::new(
            LogRoot::new(Url::parse("memory:///").unwrap()).unwrap(),
            1,
            CommitType::PathBasedWrite,
            0,
            None,
            CommitProtocolMetadata {
                read_protocol: None,
                read_metadata: None,
                new_protocol: None,
                new_metadata: None,
            },
            vec![],
        );
        assert!(
            metadata
                .effective_protocol()
                .unwrap_err()
                .to_string()
                .contains("at least one protocol")
        );
        assert!(
            metadata
                .effective_metadata()
                .unwrap_err()
                .to_string()
                .contains("at least one metadata")
        );
    }

    #[test]
    fn test_commit_metadata() {
        let table_root = Url::parse("s3://my-bucket/path/to/table/").unwrap();
        let log_root = LogRoot::new(table_root).unwrap();
        let version = 42;
        let ts = 1234;
        let max_published_version = Some(42);
        let protocol = Protocol::try_new_modern(Vec::<&str>::new(), Vec::<&str>::new()).unwrap();
        let schema = schema_ref! {};
        let metadata = Metadata::try_new(None, None, schema, vec![], 0, HashMap::new()).unwrap();

        let commit_metadata = CommitMetadata::new(
            log_root,
            version,
            CommitType::PathBasedWrite,
            ts,
            max_published_version,
            CommitProtocolMetadata::try_new(Some(protocol), Some(metadata), None, None).unwrap(),
            vec![],
        );

        // version
        assert_eq!(commit_metadata.version(), 42);
        // in_commit_timestamp
        assert_eq!(commit_metadata.in_commit_timestamp(), 1234);
        assert_eq!(commit_metadata.max_published_version(), Some(42));
        assert!(
            commit_metadata
                .protocol_metadata()
                .read_protocol()
                .is_some()
        );
        assert!(
            commit_metadata
                .protocol_metadata()
                .read_metadata()
                .is_some()
        );
        assert!(commit_metadata.protocol_metadata().new_protocol().is_none());
        assert!(commit_metadata.protocol_metadata().new_metadata().is_none());
        assert!(commit_metadata.domain_metadata_changes().is_empty());

        // published commit path
        let published_path = commit_metadata.published_commit_path().unwrap();
        assert_eq!(
            published_path.as_str(),
            "s3://my-bucket/path/to/table/_delta_log/00000000000000000042.json"
        );

        // staged commit path
        let staged_path = commit_metadata.staged_commit_path().unwrap();
        let staged_path_str = staged_path.as_str();

        assert!(
            staged_path_str.starts_with(
                "s3://my-bucket/path/to/table/_delta_log/_staged_commits/00000000000000000042."
            ),
            "Staged path should start with the correct prefix, got: {staged_path_str}"
        );
        assert!(
            staged_path_str.ends_with(".json"),
            "Staged path should end with .json, got: {staged_path_str}"
        );
        let uuid_str = staged_path_str
            .strip_prefix(
                "s3://my-bucket/path/to/table/_delta_log/_staged_commits/00000000000000000042.",
            )
            .and_then(|s| s.strip_suffix(".json"))
            .expect("Staged path should have expected format");
        Uuid::parse_str(uuid_str).expect("Staged path should contain a valid UUID");
    }

    #[test]
    fn test_commit_protocol_metadata_changes() {
        let protocol = Protocol::try_new_modern(Vec::<&str>::new(), Vec::<&str>::new()).unwrap();
        let metadata =
            Metadata::try_new(None, None, schema_ref! {}, vec![], 0, HashMap::new()).unwrap();
        let protocol_metadata = CommitProtocolMetadata::try_new(
            Some(protocol.clone()),
            Some(metadata.clone()),
            Some(protocol),
            Some(metadata),
        )
        .unwrap();

        assert!(protocol_metadata.read_protocol().is_some());
        assert!(protocol_metadata.read_metadata().is_some());
        assert!(protocol_metadata.new_protocol().is_some());
        assert!(protocol_metadata.new_metadata().is_some());

        let commit_metadata = CommitMetadata::new(
            LogRoot::new(Url::parse("s3://my-bucket/path/to/table/").unwrap()).unwrap(),
            1,
            CommitType::PathBasedWrite,
            0,
            Some(0),
            protocol_metadata,
            vec![],
        );
        assert!(ptr::eq(
            commit_metadata.effective_protocol().unwrap(),
            commit_metadata.protocol_metadata().new_protocol().unwrap()
        ));
        assert!(ptr::eq(
            commit_metadata.effective_metadata().unwrap(),
            commit_metadata.protocol_metadata().new_metadata().unwrap()
        ));
    }
}
