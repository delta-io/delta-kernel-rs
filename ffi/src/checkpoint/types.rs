//! C-compatible checkpoint format types.

use delta_kernel::checkpoint::SelectedCheckpointType;

/// The selected or requested checkpoint's specification. See [`SelectedCheckpointType`].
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

impl From<SelectedCheckpointType> for FfiSelectedCheckpointType {
    fn from(value: SelectedCheckpointType) -> Self {
        match value {
            SelectedCheckpointType::V1 => Self::V1,
            SelectedCheckpointType::V2 => Self::V2,
        }
    }
}

impl From<FfiSelectedCheckpointType> for SelectedCheckpointType {
    fn from(value: FfiSelectedCheckpointType) -> Self {
        match value {
            FfiSelectedCheckpointType::V1 => Self::V1,
            FfiSelectedCheckpointType::V2 => Self::V2,
        }
    }
}
