//! Log-path fixtures for connector tests.
//!
//! Available with `test-utils` and a supported Arrow feature, which selects the matching
//! `object_store::path::Path` type. These helpers construct paths and descriptors without I/O.

use crate::object_store::path::Path;
use crate::utils::try_parse_uri;
use crate::{FileMeta, KernelError, LogPath, Result};

/// Returns a version-named path under `_delta_log`, with `suffix` as its extension.
///
/// ```
/// use delta_kernel::test_support::delta_path_for_version;
///
/// assert_eq!(
///     delta_path_for_version(3, "json").as_ref(),
///     "_delta_log/00000000000000000003.json",
/// );
/// ```
pub fn delta_path_for_version(version: u64, suffix: &str) -> Path {
    let path = format!("_delta_log/{version:020}.{suffix}");
    Path::from(path.as_str())
}

/// Creates a log descriptor with fixture metadata for a path relative to `table_root`.
///
/// Uses a modification time of 123 milliseconds and a file size of 100 bytes. The file does not
/// need to exist. Use a table-root URL with a trailing slash so the relative path resolves inside
/// that directory.
///
/// ```
/// use delta_kernel::test_support::{create_log_path, staged_commit_path_for_version};
///
/// # fn main() -> delta_kernel::Result<()> {
/// let relative = staged_commit_path_for_version(7);
/// let descriptor = create_log_path("memory:///table/", relative.clone())?;
/// assert_eq!(descriptor.file_meta().location.path(), format!("/table/{relative}"));
/// assert_eq!(descriptor.file_meta().size, 100);
/// # Ok(())
/// # }
/// ```
pub fn create_log_path(table_root: impl AsRef<str>, commit_path: Path) -> Result<LogPath> {
    let table_url = try_parse_uri(table_root.as_ref())?;
    let commit_url = table_url
        .join(commit_path.as_ref())
        .map_err(KernelError::from)?;
    let file_meta = FileMeta {
        location: commit_url,
        last_modified: 123,
        size: 100,
    };
    Ok(LogPath::try_new(file_meta)?)
}

/// Returns a staged JSON commit path for `version`, with a fresh UUID for each call.
pub fn staged_commit_path_for_version(version: u64) -> Path {
    let uuid = uuid::Uuid::new_v4();
    let path = format!("_delta_log/_staged_commits/{version:020}.{uuid}.json");
    Path::from(path.as_str())
}
