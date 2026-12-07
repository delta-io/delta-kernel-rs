//! C-compatible checkpoint format types.

use delta_kernel::checkpoint::CheckpointType;

/// The selected checkpoint's specification. See [`CheckpointType`].
///
/// cbindgen:prefix-with-name=true
#[derive(Debug, Clone, Copy, PartialEq)]
#[repr(C)]
pub enum FfiSelectedCheckpointType {
    /// The checkpoint follows the V1 specification.
    V1 = 1,
    /// The checkpoint follows the V2 specification, with or without sidecars.
    V2 = 2,
}

impl From<CheckpointType> for FfiSelectedCheckpointType {
    fn from(value: CheckpointType) -> Self {
        match value {
            CheckpointType::V1 => Self::V1,
            CheckpointType::V2 => Self::V2,
        }
    }
}

impl From<FfiSelectedCheckpointType> for CheckpointType {
    fn from(value: FfiSelectedCheckpointType) -> Self {
        match value {
            FfiSelectedCheckpointType::V1 => Self::V1,
            FfiSelectedCheckpointType::V2 => Self::V2,
        }
    }
}
