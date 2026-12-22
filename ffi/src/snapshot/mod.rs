//! FFI interfaces for snapshot construction and metadata access.

mod builder;
pub mod hint;
#[cfg(feature = "declarative-plans")]
mod metadata_refresh;

pub use builder::{
    ExclusiveSnapshotBuilder, FfiIncrementalReplay, FfiSnapshotBuilder, free_snapshot_builder,
    get_snapshot_builder, get_snapshot_builder_from, snapshot_builder_build,
    snapshot_builder_with_correlation_id, snapshot_builder_with_incremental_crc_replay,
    snapshot_builder_with_log_tail, snapshot_builder_with_max_catalog_version,
    snapshot_builder_with_version,
};
#[cfg(feature = "declarative-plans")]
pub use metadata_refresh::snapshot_plan_metadata_refresh;
