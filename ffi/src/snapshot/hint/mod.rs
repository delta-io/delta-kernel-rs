//! Construction and export of snapshot hints.

use delta_kernel::snapshot::{SnapshotHint, SnapshotHintError, SnapshotHintFreshness};
use delta_kernel::{KernelError, KernelResult, Version};

use super::builder::{ExclusiveSnapshotBuilder, FfiSnapshotBuilder, FfiSnapshotBuilderSource};
use crate::checkpoint::FfiSelectedCheckpointType;
use crate::delta_types::{
    FfiCrc, FfiLastCheckpoint, FfiMetadata, FfiProtocol, FfiPublicationWatermark,
};
use crate::error::{ExternResult, IntoExternResult};
use crate::handle::Handle;
use crate::log_path::LogPathArray;
use crate::panic::catch_panic;
use crate::snapshot::snapshot_crc::FfiSnapshotCrcProvenance;
use crate::{NullableCvoid, OptionalValue, SharedExternEngine, SharedSnapshot};

mod export;

/// Exports retained snapshot state through one callback without engine I/O.
///
/// The hint preserves the snapshot's build-time freshness claim; it does not establish that the
/// version is still latest. `context` is forwarded to `visitor`, which receives a complete borrowed
/// [`FfiSnapshotHint`]. Copy every value retained beyond the callback. The engine allocates errors
/// only. Returns `true` after invoking the callback once; errors do not invoke the callback.
///
/// # Errors
///
/// Returns an error if checkpoint schema serialization fails. Returns `UnsupportedError` if the
/// CRC contains experimental adaptive-metadata `lastManifestCommit` or Add `backReference` state
/// when built with `adaptive-metadata-in-dev`, which the typed representation cannot preserve.
///
/// # Safety
///
/// The snapshot and engine handles are borrowed and must remain valid throughout the call. The
/// callback must not free or consume either handle, retain any borrowed pointer, or unwind across
/// the FFI boundary. The hint and all nested storage expire when the callback returns.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn snapshot_to_snapshot_hint(
    snapshot: Handle<SharedSnapshot>,
    engine: Handle<SharedExternEngine>,
    context: NullableCvoid,
    visitor: SnapshotHintVisitor,
) -> ExternResult<bool> {
    let result = catch_panic(|| {
        let snapshot = unsafe { snapshot.as_ref() };
        snapshot
            .to_snapshot_hint()
            .and_then(|hint| export::visit(&hint, context, visitor))
            .map(|()| true)
    });
    unsafe { result.into_extern_result(&engine.as_ref()) }
}

/// Receives one complete borrowed hint. All nested storage expires when the callback returns.
pub type SnapshotHintVisitor = extern "C" fn(context: NullableCvoid, hint: *const FfiSnapshotHint);

/// Freshness claim carried by a snapshot hint.
///
/// Connector inputs supply this claim; exports preserve the snapshot's build-time claim.
///
/// cbindgen:prefix-with-name=true
#[derive(Clone, Copy)]
#[repr(C)]
pub enum FfiSnapshotHintFreshness {
    /// The hinted version was not established as latest.
    Unverified,
    /// The hinted version was established as latest when the claim was made, not necessarily
    /// still latest.
    Latest,
}

/// Complete borrowed representation of a hint supplied by a connector or exported from a snapshot.
///
/// Every pointer reachable from this value is borrowed only for the duration of
/// [`snapshot_builder_with_snapshot_hint`] or a [`SnapshotHintVisitor`] callback.
/// Installation copies the input into owned kernel values.
#[repr(C)]
pub struct FfiSnapshotHint {
    /// Target table version described by the hint.
    pub version: Version,
    /// Freshness claim for `version`.
    pub freshness: FfiSnapshotHintFreshness,
    /// Complete set of log paths needed to construct the snapshot.
    pub log_paths: LogPathArray,
    /// Protocol action at `version`.
    pub protocol: FfiProtocol,
    /// Metadata action at `version`.
    pub metadata: FfiMetadata,
    /// Optional `_last_checkpoint` state. Null means absent.
    pub last_checkpoint: *const FfiLastCheckpoint,
    /// Optional CRC state at `version`. Null means absent; older or newer CRCs are rejected.
    /// This is in-memory state; see `crc_provenance` for its on-disk origin.
    pub crc: *const FfiCrc,
    /// Whether to infer publication from paths or preserve an explicit observation.
    ///
    /// Export always uses an explicit variant, never `InferFromLogPaths`.
    pub publication_watermark: FfiPublicationWatermark,
    /// The spec of the checkpoint selected from `log_paths`, if known. `None` means unknown, not
    /// that no checkpoint was selected. Kernel uses it only when the checkpoint's naming and the
    /// table protocol do not decide the type, and the checkpoint's contents replace it once read.
    ///
    /// A claim inconsistent with naming or protocol is ignored.
    /// C callers must set the tag explicitly, using `NoneFfiSelectedCheckpointType` when absent:
    /// a zero-initialized field is an invalid `Some` payload.
    pub checkpoint_type: OptionalValue<FfiSelectedCheckpointType>,
    /// Optional CRC provenance. A current CRC must match the snapshot hint version. On import its
    /// origin becomes `SnapshotHint`. A claimed disk version is preserved even if `log_paths`
    /// omits the corresponding checksum file. Omitting the status with a CRC leaves its disk
    /// version unspecified. Without a CRC, an omitted, `Absent`, or `Unusable` status yields a
    /// snapshot hint with no CRC provenance. A snapshot hint cannot carry a stale CRC.
    /// Set the tag to `NoneFfiSnapshotCrcProvenance` when omitting status.
    /// Zero-initializing this field claims a file-backed CRC with both versions set to zero.
    pub crc_provenance: OptionalValue<FfiSnapshotCrcProvenance>,
}

fn invalid_with_source(message: impl Into<String>, source: KernelError) -> KernelError {
    SnapshotHintError::Connector {
        message: message.into(),
        source: Some(Box::new(source)),
    }
    .into()
}

pub(crate) fn invalid(message: impl Into<String>) -> KernelError {
    SnapshotHintError::Connector {
        message: message.into(),
        source: None,
    }
    .into()
}

fn invalid_crc(source: KernelError) -> KernelError {
    invalid_with_source("supplied CRC is invalid", source)
}

impl From<FfiSnapshotHintFreshness> for SnapshotHintFreshness {
    fn from(value: FfiSnapshotHintFreshness) -> Self {
        match value {
            FfiSnapshotHintFreshness::Unverified => Self::Unverified,
            FfiSnapshotHintFreshness::Latest => Self::Latest,
        }
    }
}

unsafe fn snapshot_builder_with_snapshot_hint_impl(
    builder: &mut FfiSnapshotBuilder,
    value: &FfiSnapshotHint,
) -> KernelResult<()> {
    let FfiSnapshotBuilderSource::TableRoot(table_root) = &builder.source else {
        return Err(KernelError::unsupported(
            "snapshot hints cannot be set on builders created by get_snapshot_builder_from",
        ));
    };
    let freshness = value.freshness.into();
    let log_paths = unsafe { value.log_paths.log_paths() }
        .map_err(|source| invalid_with_source("supplied log paths are invalid", source))?;
    let protocol = unsafe { value.protocol.try_to_kernel() }
        .map_err(|source| invalid_with_source("supplied protocol is invalid", source))?;
    let metadata = unsafe { value.metadata.try_to_kernel() }
        .map_err(|source| invalid_with_source("supplied metadata is invalid", source))?;
    let last_checkpoint_hint = unsafe { value.last_checkpoint.as_ref() }
        .map(|checkpoint| unsafe { checkpoint.try_to_kernel() })
        .transpose()
        .map_err(|source| invalid_with_source("supplied _last_checkpoint is invalid", source))?;
    let crc = unsafe { value.crc.as_ref() }
        .map(|crc_value| unsafe { crc_value.try_to_kernel() })
        .map(|result| result.map_err(invalid_crc))
        .transpose()?
        .map(std::sync::Arc::new);
    let snapshot_hint = SnapshotHint::try_new(
        table_root,
        value.version,
        value.publication_watermark.into(),
        log_paths,
        protocol,
        metadata,
        last_checkpoint_hint,
        crc,
        freshness,
        Option::<&FfiSelectedCheckpointType>::from(&value.checkpoint_type)
            .copied()
            .map(Into::into),
        Option::<&FfiSnapshotCrcProvenance>::from(&value.crc_provenance).map(Into::into),
    )?;
    builder.snapshot_hint = Some(Box::new(snapshot_hint));
    Ok(())
}

/// Copies and installs a complete typed snapshot hint, returning the updated builder handle on
/// success.
///
/// The input is converted and validated before replacing any previously installed hint. Every
/// supplied log location must be beneath the builder's table log root, including paths discarded by
/// checkpoint selection. Kernel preserves the locations; the connector must canonicalize them into
/// the same URL form as the table root. Build performs the remaining structural and
/// table-configuration validation. `Latest` makes `is_built_as_latest()` true unless a supplied
/// catalog bound is newer than the hint version. Kernel otherwise trusts that caller claim.
/// `Unverified` makes it false.
/// The caller must ensure the protocol and metadata came from the supplied files and all staged
/// commits were catalog-ratified. Staged paths in a hint do not by themselves require
/// [`snapshot_builder_with_max_catalog_version`]. Without an explicit target, a catalog-managed
/// snapshot still requires that bound. An explicit target must not exceed a supplied bound.
///
/// Compaction commits may replace covered original commits when selected files form a complete,
/// non-overlapping replay cover from a checkpoint or version zero through the hint version.
/// The connector must supply valid compaction files containing the reconciled actions for their
/// named ranges; building a hint performs no I/O to verify their contents. These hints support
/// scans and preserve the supplied protocol and metadata. Protocol/metadata, transaction,
/// domain-metadata and checkpoint replay still require original commits; matching CRC-backed state
/// queries remain available. Hints missing original commits are unsupported for adaptive metadata
/// tables (AMT). Missing original commits also cause `OriginalCommitsUnavailable` (code 59) from
/// `snapshot_log_segment_stats` and from `snapshot_builder_build` when advancing or refreshing a
/// builder created by `get_snapshot_builder_from`. `snapshot_timestamp` returns that error when the
/// latest original commit is omitted, unless a current CRC supplies the in-commit timestamp.
///
/// [`snapshot_builder_with_max_catalog_version`]: crate::snapshot_builder_with_max_catalog_version
///
/// # Errors
///
/// Returns `UnsupportedError` when the builder was created by
/// [`get_snapshot_builder_from`](crate::get_snapshot_builder_from). Returns
/// `InvalidSnapshotHint` when a supplied field cannot be decoded, a log path is outside the
/// table log root, or supplied provenance contradicts the CRC. Build returns `InvalidSnapshotHint`
/// if the replay range cannot be covered and `UnsupportedError` for AMT hints missing original
/// commits. Other structural log-segment, table-configuration, and CRC version errors are also
/// returned when the builder is built. A failed call drops the builder.
///
/// # Safety
///
/// The builder is consumed unconditionally and must not be used or freed after this call. Every
/// enum must have a valid tag. Every selected pointer must be aligned and address initialized
/// storage for its declared element count, and all such storage must remain valid for this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn snapshot_builder_with_snapshot_hint(
    builder: Handle<ExclusiveSnapshotBuilder>,
    value: &FfiSnapshotHint,
) -> ExternResult<Handle<ExclusiveSnapshotBuilder>> {
    let mut builder = unsafe { builder.into_inner() };
    let engine = builder.engine.clone();
    let result = catch_panic(|| {
        unsafe { snapshot_builder_with_snapshot_hint_impl(&mut builder, value) }
            .map(|_| builder.into())
    });
    unsafe { result.into_extern_result(&engine.as_ref()) }
}

#[cfg(test)]
mod tests;
