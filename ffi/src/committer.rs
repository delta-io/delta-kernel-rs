//! Connector-owned commits of ordered action relations.

use delta_kernel::committer::{
    CommitMetadata, CommitResponse, CommitType, Committer, PublishMetadata,
};
use delta_kernel::plans::RelationRef;
use delta_kernel::plans::proto::schema as proto_schema;
use delta_kernel::{
    Engine, FileMeta, FilteredEngineData, KernelError, KernelResult, KernelResultIterator,
};
use prost::Message;
use url::Url;

use crate::delta_types::{
    FfiDomainMetadataArray, FfiMetadata, FfiProtocol, FfiStringArray, MetadataBacking,
    ProtocolBacking, domain,
};
use crate::error::EngineExecError;
use crate::handle::Handle;
use crate::transaction::MutableCommitter;
use crate::{
    ExclusiveRustString, FfiSlice, KernelBytesSlice, KernelStringSlice, NullableCvoid,
    OptionalValue, kernel_bytes_slice, kernel_string_slice, optional_pointer,
};

/// The table transition for one commit attempt.
///
/// cbindgen:prefix-with-name=true
#[derive(Debug, PartialEq, Eq)]
#[repr(C)]
pub enum FfiCommitType {
    PathBasedCreate,
    CatalogManagedCreate,
    PathBasedWrite,
    CatalogManagedWrite,
    UpgradeToCatalogManaged,
    DowngradeToPathBased,
}

/// Metadata borrowed for one commit callback. Kernel generates both candidate URLs without I/O.
#[repr(C)]
pub struct FfiCommitMetadata {
    /// Absolute URL of the table root.
    pub table_root: KernelStringSlice,
    /// Published Delta file URL for this version.
    pub published_commit_path: KernelStringSlice,
    /// Fresh staging URL for this attempt.
    pub staged_commit_path: KernelStringSlice,
    /// Version to commit atomically.
    pub version: u64,
    /// In-commit timestamp in milliseconds since the Unix epoch. When in-commit timestamps
    /// are disabled, this is the transaction timestamp and `commitInfo` omits `inCommitTimestamp`.
    pub in_commit_timestamp: i64,
    /// Highest observed published version, if known.
    pub max_published_version: OptionalValue<u64>,
    /// Operation and table management mode.
    pub commit_type: FfiCommitType,
    /// Read protocol, null for creation.
    pub read_protocol: *const FfiProtocol,
    /// Read metadata, null for creation.
    pub read_metadata: *const FfiMetadata,
    /// Replacement protocol, null if unchanged.
    pub new_protocol: *const FfiProtocol,
    /// Replacement metadata, null if unchanged.
    pub new_metadata: *const FfiMetadata,
    /// Domain additions and removals for this commit. Match action rows by domain name.
    pub domain_metadata_changes: FfiDomainMetadataArray,
}

/// Action relations borrowed for one commit callback.
#[repr(C)]
pub struct FfiCommitRelations {
    /// Retained IDs in write order, starting with the `commitInfo` relation.
    /// Row order within each relation is unspecified.
    pub ids: FfiStringArray,
    /// Common action schema encoded as a `delta.kernel.schema.StructType` protobuf.
    pub schema_proto: KernelBytesSlice,
}

/// Result of one atomic commit attempt.
///
/// `Committed.location` and `Failed.message` each require a live, non-null handle from
/// [`crate::allocate_kernel_string`], even for an empty message. Transfer ownership to Kernel
/// exactly once. If allocation fails, leave the result `Uninitialized`.
///
/// cbindgen:prefix-with-name=true
#[repr(C)]
pub enum FfiCommitResult {
    /// Committed file for the requested table and version, with its absolute URL,
    /// modification time in milliseconds since the Unix epoch and size in bytes.
    Committed {
        location: Handle<ExclusiveRustString>,
        last_modified: i64,
        size: u64,
    },
    /// A competing writer committed the attempted version.
    Conflict { version: u64 },
    /// The connector failed to commit.
    Failed(EngineExecError),
    /// Kernel initializes the output to this value. Leaving it unchanged is an error.
    Uninitialized,
}

/// Commits the ordered action relations at the requested version.
///
/// Resolve each ID verbatim in the commit executor's store. Write the relations in order.
/// For path-based tables, atomically create the published file without overwriting it.
/// For catalog-managed tables, obtain catalog ratification before publishing or reporting
/// success. When staging a file, register that same file with the catalog. Return a published
/// URL only if all versions through the requested version have been published in order.
///
/// Kernel borrows the optional context. Use the non-null `actions`, `metadata` and `out` pointers
/// and their nested views only on the calling thread until return. Follow [`FfiCommitResult`]'s
/// ownership rules and write only a valid tag with a fully initialized payload. Never unwind
/// across the ABI.
pub type DeclarativeCommitCallback = unsafe extern "C" fn(
    context: NullableCvoid,
    actions: *const FfiCommitRelations,
    metadata: *const FfiCommitMetadata,
    out: *mut FfiCommitResult,
);

/// Creates a single-use committer for a declarative update.
///
/// Set `catalog_managed` for a catalog-managed table. Pass the handle to
/// [`crate::transaction::update_table_txn_builder_build_declarative_with_committer`] or release it
/// with [`free_committer`]. Imperative commits and snapshot publication are unsupported.
///
/// Share the relation store with the executor passed to
/// [`crate::transaction::declarative_update_table_txn_commit`]. IDs are local to that store.
///
/// # Safety
///
/// The non-null callback must follow [`DeclarativeCommitCallback`]'s contract. Keep it and its
/// optional context valid across all successful transaction handle replacements until commit
/// or free returns, or a consuming call fails without returning a replacement.
/// Support synchronous calls on any thread using the transaction. Kernel never frees the context.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn get_declarative_callback_committer(
    context: NullableCvoid,
    catalog_managed: bool,
    callback: DeclarativeCommitCallback,
) -> Handle<MutableCommitter> {
    let committer: Box<dyn Committer> = Box::new(DeclarativeCommitter {
        context,
        catalog_managed,
        callback,
    });
    committer.into()
}

/// Releases an unused committer.
///
/// # Safety
///
/// Consume a live owned handle exactly once. A transaction build consumes it even on error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_committer(committer: Handle<MutableCommitter>) {
    unsafe { committer.drop_handle() }
}

struct DeclarativeCommitter {
    context: NullableCvoid,
    catalog_managed: bool,
    callback: DeclarativeCommitCallback,
}

// SAFETY: The constructor requires the callback and context to be usable across threads.
unsafe impl Send for DeclarativeCommitter {}

impl Committer for DeclarativeCommitter {
    fn commit_declarative(
        &self,
        _engine: &dyn Engine,
        actions: Box<dyn Iterator<Item = RelationRef> + '_>,
        metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        // The relations share one schema and own the ID strings borrowed by the callback.
        let actions: Vec<_> = actions.collect();
        let first = actions
            .first()
            .ok_or_else(|| KernelError::missing_data("commit actions"))?;
        let schema = proto_schema::StructType::from(first.schema().as_ref()).encode_to_vec();
        let ids: Vec<_> = actions
            .iter()
            .map(RelationRef::id)
            .map(|id| kernel_string_slice!(id))
            .collect();
        let relations = FfiCommitRelations {
            ids: unsafe { FfiSlice::new_unsafe(&ids) },
            schema_proto: kernel_bytes_slice!(schema),
        };
        invoke_commit_callback(&metadata, |request, out| {
            // SAFETY: All borrowed descriptors and their backing storage live through this call.
            unsafe { (self.callback)(self.context, &relations, request, out) };
        })
    }

    fn is_catalog_committer(&self) -> bool {
        self.catalog_managed
    }

    fn commit(
        &self,
        _engine: &dyn Engine,
        _actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        _metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        Err(KernelError::unsupported(
            "This callback requires a declarative transaction",
        ))
    }

    fn publish(&self, _engine: &dyn Engine, _metadata: PublishMetadata) -> KernelResult<()> {
        Err(KernelError::unsupported(
            "This callback cannot publish snapshots",
        ))
    }
}

impl From<CommitType> for FfiCommitType {
    fn from(kind: CommitType) -> Self {
        match kind {
            CommitType::PathBasedCreate => Self::PathBasedCreate,
            CommitType::CatalogManagedCreate => Self::CatalogManagedCreate,
            CommitType::PathBasedWrite => Self::PathBasedWrite,
            CommitType::CatalogManagedWrite => Self::CatalogManagedWrite,
            CommitType::UpgradeToCatalogManaged => Self::UpgradeToCatalogManaged,
            CommitType::DowngradeToPathBased => Self::DowngradeToPathBased,
        }
    }
}

// The protocol and metadata views borrow arrays owned by their backing structs.
fn invoke_commit_callback(
    metadata: &CommitMetadata,
    invoke: impl FnOnce(&FfiCommitMetadata, &mut FfiCommitResult),
) -> KernelResult<CommitResponse> {
    let root = metadata.table_root().as_str();
    let published = String::from(metadata.published_commit_path()?);
    let staged = String::from(metadata.generate_staged_commit_path()?);

    let pm = metadata.protocol_metadata();
    let read_protocol_backing = pm.read_protocol().map(ProtocolBacking::new);
    let read_metadata_backing = pm.read_metadata().map(MetadataBacking::new);
    let new_protocol_backing = pm.new_protocol().map(ProtocolBacking::new);
    let new_metadata_backing = pm.new_metadata().map(MetadataBacking::new);
    let read_protocol = read_protocol_backing.as_ref().map(ProtocolBacking::as_ffi);
    let read_metadata = read_metadata_backing.as_ref().map(MetadataBacking::as_ffi);
    let new_protocol = new_protocol_backing.as_ref().map(ProtocolBacking::as_ffi);
    let new_metadata = new_metadata_backing.as_ref().map(MetadataBacking::as_ffi);
    let domains: Vec<_> = metadata
        .domain_metadata_changes()
        .iter()
        .map(domain)
        .collect();

    let request = FfiCommitMetadata {
        table_root: kernel_string_slice!(root),
        published_commit_path: kernel_string_slice!(published),
        staged_commit_path: kernel_string_slice!(staged),
        version: metadata.version(),
        in_commit_timestamp: metadata.in_commit_timestamp(),
        max_published_version: metadata.max_published_version().into(),
        commit_type: metadata.commit_type().into(),
        read_protocol: optional_pointer(read_protocol.as_ref()),
        read_metadata: optional_pointer(read_metadata.as_ref()),
        new_protocol: optional_pointer(new_protocol.as_ref()),
        new_metadata: optional_pointer(new_metadata.as_ref()),
        domain_metadata_changes: unsafe { FfiSlice::new_unsafe(&domains) },
    };
    let mut out = FfiCommitResult::Uninitialized;
    invoke(&request, &mut out);
    out.into_response(metadata)
}

impl FfiCommitResult {
    fn into_response(self, metadata: &CommitMetadata) -> KernelResult<CommitResponse> {
        match self {
            Self::Committed {
                location,
                last_modified,
                size,
            } => {
                // SAFETY: The callback transfers its owned location handle exactly once.
                let location = unsafe { location.into_inner() };
                let file_meta = FileMeta::new(Url::parse(&location)?, last_modified, size);
                CommitResponse::try_committed(metadata, file_meta)
            }
            Self::Conflict { version } if version == metadata.version() => {
                Ok(CommitResponse::Conflict { version })
            }
            Self::Conflict { version } => Err(KernelError::generic(format!(
                "commit callback reported a conflict at version {version}, expected version {}",
                metadata.version()
            ))),
            Self::Failed(error) => Err(error.into()),
            Self::Uninitialized => Err(KernelError::generic(
                "commit callback did not return an outcome",
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::allocate_kernel_string;
    use crate::error::FFIKernelError;
    use crate::ffi_test_utils::{TEST_ERROR_ALLOCATORS, ok_or_panic};

    fn committed_at(location: &str) -> Option<FfiCommitResult> {
        // SAFETY: Kernel copies the URL and consumes the handle even when validation fails.
        let location = ok_or_panic(unsafe {
            allocate_kernel_string(kernel_string_slice!(location), &TEST_ERROR_ALLOCATORS)
        });
        Some(FfiCommitResult::Committed {
            location,
            last_modified: 0,
            size: 1,
        })
    }

    #[rstest]
    #[case::missing(None, FFIKernelError::GenericError, "did not return an outcome")]
    #[case::wrong_conflict(
        Some(FfiCommitResult::Conflict { version: 2 }),
        FFIKernelError::GenericError, "conflict at version 2, expected version 1"
    )]
    #[case::relative(
        committed_at("_delta_log/00000000000000000001.json"),
        FFIKernelError::InvalidUrlError,
        "relative URL"
    )]
    #[case::wrong_table(
        committed_at("memory:///other/_delta_log/00000000000000000001.json"),
        FFIKernelError::InvalidLogPath,
        "does not match expected location"
    )]
    #[case::wrong_version(
        committed_at("memory:///table/_delta_log/00000000000000000002.json"),
        FFIKernelError::InvalidLogPath,
        "for version 1"
    )]
    #[case::staged_for_path_based(
        committed_at(concat!(
            "memory:///table/_delta_log/_staged_commits/",
            "00000000000000000001.550e8400-e29b-41d4-a716-446655440000.json"
        )),
        FFIKernelError::InvalidLogPath, "must be published"
    )]
    fn invalid_callback_response(
        #[case] response: Option<FfiCommitResult>,
        #[case] code: FFIKernelError,
        #[case] reason: &str,
    ) -> KernelResult<()> {
        let metadata = CommitMetadata::new_unchecked(Url::parse("memory:///table/")?, 1)?;
        let error = invoke_commit_callback(&metadata, |_, out| {
            if let Some(response) = response {
                *out = response;
            }
        })
        .unwrap_err();
        assert_eq!(FFIKernelError::from(&error), code);
        assert!(error.to_string().contains(reason), "{error}");
        Ok(())
    }
}
