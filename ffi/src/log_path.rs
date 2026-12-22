//! FFI interface for LogPath.

use std::borrow::Cow;

use delta_kernel::path::{ListingDirectory, ParsedLogPath};
use delta_kernel::{FileMeta, KernelResult, LogPath};
use url::Url;

use crate::{FfiSlice, KernelStringSlice, TryFromStringSlice, kernel_string_slice};

/// Borrowed array of FFI-safe log paths.
pub type LogPathArray = FfiSlice<FfiLogPath>;

impl LogPathArray {
    /// Convert this array into a Vec of kernel LogPaths
    ///
    /// # Safety
    /// The ptr must point to `len` valid FfiLogPath elements, and those elements
    /// must remain valid for the duration of this call
    pub(crate) unsafe fn log_paths(&self) -> KernelResult<Vec<LogPath>> {
        let mut directory = None;
        unsafe { self.try_as_slice() }?
            .iter()
            .map(|ffi_path| {
                let location: &str =
                    unsafe { TryFromStringSlice::try_from_slice(&ffi_path.location) }?;
                if let Some(split) = location.rfind('/') {
                    let (prefix, filename) = location.split_at(split + 1);
                    let (cached_prefix, cached) =
                        directory.get_or_insert_with(|| (prefix, ListingDirectory::new(prefix)));
                    if *cached_prefix != prefix {
                        *cached_prefix = prefix;
                        *cached = ListingDirectory::new(prefix);
                    }
                    if let Some(file) = cached.as_ref().and_then(|directory| {
                        directory.file(filename, ffi_path.last_modified, ffi_path.size)
                    }) {
                        return LogPath::try_from_listed_file(file);
                    }
                }
                unsafe { ffi_path.log_path() }
            })
            .collect::<KernelResult<Vec<_>>>()
    }
}

/// FFI-safe LogPath representation that can be passed from the engine
#[repr(C)]
pub struct FfiLogPath {
    /// URL location of the log file
    pub location: KernelStringSlice,
    /// Last modified time as milliseconds since unix epoch
    pub last_modified: i64,
    /// Size in bytes of the log file
    pub size: u64,
}

impl FfiLogPath {
    /// Create a new FFI LogPath. The location string slice must be valid UTF-8.
    pub fn new(location: KernelStringSlice, last_modified: i64, size: u64) -> Self {
        Self {
            location,
            last_modified,
            size,
        }
    }

    /// URL location of the log file as a string slice
    pub fn location(&self) -> &KernelStringSlice {
        &self.location
    }

    /// Last modified time as milliseconds since unix epoch
    pub fn last_modified(&self) -> i64 {
        self.last_modified
    }

    /// Size in bytes of the log file
    pub fn size(&self) -> u64 {
        self.size
    }

    /// Convert this FFI log path into a kernel LogPath
    ///
    /// # Safety
    ///
    /// The `self.location` string slice must be valid UTF-8 and represent a valid URL.
    pub(crate) unsafe fn log_path(&self) -> KernelResult<LogPath> {
        let location_str = unsafe { TryFromStringSlice::try_from_slice(&self.location) }?;
        let url = Url::parse(location_str)?;
        let file_meta = FileMeta {
            location: url,
            last_modified: self.last_modified,
            size: self.size,
        };
        LogPath::try_new(file_meta)
    }
}

/// Owns any expanded URL text needed by a callback without populating parsed URL caches.
pub(crate) struct LogPathBacking<'a> {
    location: Cow<'a, str>,
    path: &'a ParsedLogPath,
}

impl<'a> LogPathBacking<'a> {
    pub(crate) fn new(path: &'a ParsedLogPath) -> Self {
        Self {
            location: path.location.url_text(),
            path,
        }
    }

    pub(crate) fn location(&self) -> &str {
        &self.location
    }

    /// Returns a view whose location remains valid only while this backing is alive.
    pub(crate) fn as_ffi(&self) -> FfiLogPath {
        let location: &str = self.location.as_ref();
        FfiLogPath::new(
            kernel_string_slice!(location),
            self.path.location.last_modified,
            self.path.location.size,
        )
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
    #[case::shared_directory(&[
        "s3://bucket/table/_delta_log/00000000000000000000.json",
        "s3://bucket/table/_delta_log/00000000000000000001.json",
        "s3://bucket/table/_delta_log/00000000000000000001.crc",
    ])]
    #[case::different_directories(&[
        "s3://bucket/first/_delta_log/00000000000000000000.json",
        "s3://bucket/second/_delta_log/00000000000000000001.json",
        "s3://bucket/first/_delta_log/00000000000000000002.json",
    ])]
    #[case::url_normalization(&[
        "file:/tmp/table/_delta_log/00000000000000000000.json",
        "S3://bucket/table/_delta_log/00000000000000000001.json",
        "s3://bucket/table with spaces/_delta_log/00000000000000000002.json",
    ])]
    #[case::query_and_fragment(&[
        "s3://bucket/table/_delta_log/00000000000000000000.json?token=value",
        "s3://bucket/table/_delta_log/00000000000000000001.json#fragment",
    ])]
    #[case::unknown_file(&[
        "s3://bucket/table/_delta_log/00000000000000000000.json",
        "s3://bucket/table/_delta_log/not-a-log-file.json",
    ])]
    #[case::invalid_url(&["relative/_delta_log/00000000000000000000.json"])]
    fn bulk_log_paths_preserve_scalar_parsing(#[case] locations: &[&str]) {
        // Given a batch spanning shared directories and the scalar URL parser's fallbacks.
        let input: Vec<_> = locations
            .iter()
            .enumerate()
            .map(|(index, location)| {
                FfiLogPath::new(
                    kernel_string_slice!(location),
                    index as i64,
                    index as u64 + 1,
                )
            })
            .collect();

        // When the same caller-owned records are converted through either entry point.
        let expected = input
            .iter()
            .map(|value| unsafe { value.log_path() })
            .collect::<KernelResult<Vec<_>>>()
            .map_err(|error| error.to_string());
        let array = unsafe { FfiSlice::new_unsafe(&input) };
        let actual = unsafe { array.log_paths() }.map_err(|error| error.to_string());

        // Then locations, file metadata and the first conversion error remain identical.
        assert_eq!(actual, expected);
    }
}
