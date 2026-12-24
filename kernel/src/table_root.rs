//! The [`TableRoot`] type: a table's root location in the form kernel resolves its log against.

use url::Url;

use crate::path::DELTA_LOG_DIR_WITH_SLASH;
use crate::utils::{require, try_parse_uri};
use crate::{KernelError, KernelResult};

/// The root location of a Delta table, as a directory URL ending in `/`.
///
/// Kernel resolves the table's `_delta_log/` directory and every relative path the log records
/// against this URL. A `TableRoot` is constructed in one of two ways:
///
/// - [`TableRoot::parse`] accepts a URL or a local path, as the string-based builders such as
///   [`Snapshot::builder_for`] do. A local path, including a `file:` URL, is resolved through the
///   local filesystem: it must name an existing directory, and it is canonicalized.
/// - [`TableRoot::caller_validated`] accepts a URL the caller has already validated and performs no
///   I/O. Engines that confine or emulate filesystem access use it so that kernel never touches the
///   local filesystem outside the [`Engine`].
///
/// Entry points that take a `TableRoot`, such as [`Snapshot::builder_for_root`], use the URL as
/// given and perform no further parsing.
///
/// [`Snapshot::builder_for`]: crate::Snapshot::builder_for
/// [`Snapshot::builder_for_root`]: crate::Snapshot::builder_for_root
/// [`Engine`]: crate::Engine
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TableRoot(Url);

impl TableRoot {
    /// Parses a table root from a URL or a local path.
    ///
    /// This is the resolution the string-based builders apply. A local path or `file:` URL must
    /// name an existing directory and is canonicalized through the local filesystem; any other URL
    /// is used as given, with a trailing `/` added when missing.
    ///
    /// # Errors
    ///
    /// Returns [`KernelError::InvalidTableLocation`] if a local path does not exist, is not a
    /// directory, or cannot be canonicalized, and an error if `location` is not a valid URL or
    /// path.
    pub fn parse(location: impl AsRef<str>) -> KernelResult<Self> {
        Self::caller_validated(try_parse_uri(location)?)
    }

    /// Wraps a URL the caller has validated as a table root, without any I/O.
    ///
    /// The caller vouches for the URL's form: kernel neither checks that it exists nor
    /// canonicalizes it, and resolves log paths against it exactly as given. A trailing `/` is
    /// added when missing, so `s3://bucket/table` and `s3://bucket/table/` are the same root.
    ///
    /// # Errors
    ///
    /// Returns [`KernelError::InvalidTableLocation`] if `url` cannot be a base URL (for example
    /// `mailto:x`), or carries a query or fragment, which would absorb the paths joined onto it.
    pub fn caller_validated(mut url: Url) -> KernelResult<Self> {
        require!(
            !url.cannot_be_a_base() && url.query().is_none() && url.fragment().is_none(),
            KernelError::invalid_table_location(format!(
                "{url} is not a valid table root: it must be a base URL without a query or fragment"
            ))
        );
        if !url.path().ends_with('/') {
            let path = format!("{}/", url.path());
            url.set_path(&path);
        }
        Ok(Self(url))
    }

    /// Wraps a URL kernel itself resolved earlier, such as a snapshot's table root.
    pub(crate) fn from_resolved(url: Url) -> Self {
        Self(url)
    }

    /// Returns the table root URL, which always ends in `/`.
    pub fn as_url(&self) -> &Url {
        &self.0
    }

    /// Consumes the table root and returns its URL.
    pub fn into_url(self) -> Url {
        self.0
    }

    /// Returns the URL of the table's `_delta_log/` directory.
    pub fn log_root(&self) -> KernelResult<Url> {
        Ok(self.0.join(DELTA_LOG_DIR_WITH_SLASH)?)
    }
}

impl AsRef<Url> for TableRoot {
    fn as_ref(&self) -> &Url {
        &self.0
    }
}

impl From<TableRoot> for Url {
    fn from(root: TableRoot) -> Self {
        root.0
    }
}

impl std::fmt::Display for TableRoot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// A builder's table location: a string still to be parsed, or a resolved [`TableRoot`].
///
/// String-based builders defer parsing to `build`, so that their parse errors keep surfacing
/// there.
#[derive(Debug, Clone)]
pub(crate) enum TableLocation {
    /// A URL or local path, parsed by [`TableRoot::parse`] when resolved.
    Uri(String),
    /// A resolved root, used as given.
    Root(TableRoot),
}

impl TableLocation {
    /// Resolves the location to its table root URL.
    pub(crate) fn resolve(&self) -> KernelResult<Url> {
        match self {
            Self::Uri(uri) => try_parse_uri(uri),
            Self::Root(root) => Ok(root.as_url().clone()),
        }
    }

    /// Returns the location as the caller supplied it, for messages and instrumentation.
    pub(crate) fn as_str(&self) -> &str {
        match self {
            Self::Uri(uri) => uri,
            Self::Root(root) => root.as_url().as_str(),
        }
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
    #[case::with_slash("s3://bucket/table/", "s3://bucket/table/")]
    #[case::without_slash("s3://bucket/table", "s3://bucket/table/")]
    #[case::bucket_root("s3://bucket", "s3://bucket/")]
    #[case::memory("memory:///", "memory:///")]
    #[case::nonexistent_local_file_url("file:///no/such/dir/table", "file:///no/such/dir/table/")]
    fn caller_validated_appends_slash_without_io(#[case] input: &str, #[case] expected: &str) {
        let root = TableRoot::caller_validated(Url::parse(input).unwrap()).unwrap();
        assert_eq!(root.as_url().as_str(), expected);
        assert_eq!(
            root.log_root().unwrap().as_str(),
            format!("{expected}_delta_log/")
        );
    }

    #[rstest]
    #[case::cannot_be_a_base("mailto:someone@example.com")]
    #[case::query("s3://bucket/table/?versionId=1")]
    #[case::fragment("s3://bucket/table/#frag")]
    fn caller_validated_rejects_non_base_urls(#[case] input: &str) {
        let result = TableRoot::caller_validated(Url::parse(input).unwrap());
        assert!(matches!(result, Err(KernelError::InvalidTableLocation(_))));
    }

    #[test]
    fn parse_matches_try_parse_uri() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        let root = TableRoot::parse(path).unwrap();
        assert_eq!(root.as_url(), &try_parse_uri(path).unwrap());
        assert!(root.as_url().as_str().ends_with('/'));
    }

    #[test]
    fn parse_rejects_missing_local_path() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing");
        let result = TableRoot::parse(missing.to_str().unwrap());
        assert!(matches!(result, Err(KernelError::InvalidTableLocation(_))));
    }

    #[test]
    fn table_location_resolves_root_without_parsing() {
        let root =
            TableRoot::caller_validated(Url::parse("file:///no/such/table/").unwrap()).unwrap();
        let location = TableLocation::Root(root.clone());
        assert_eq!(&location.resolve().unwrap(), root.as_url());
        assert_eq!(location.as_str(), "file:///no/such/table/");
        // The same string goes through filesystem resolution and fails.
        assert!(
            TableLocation::Uri("file:///no/such/table/".into())
                .resolve()
                .is_err()
        );
    }
}
