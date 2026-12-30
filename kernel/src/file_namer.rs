//! File names for Parquet data files and checkpoint sidecars.
//!
//! Use [`FileNamer::UuidParquet`] for data files or [`FileNamer::for_sidecar`] for sidecars,
//! then call [`FileNamer::next_path`] for each filename.

use uuid::Uuid;

use crate::uri_reference::scheme_len;
use crate::{KernelError, KernelResult, Version};

/// Generates fresh relative file paths.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FileNamer {
    /// Generates an optional prefix followed by a fresh UUIDv4 and `.parquet`.
    UuidParquet {
        /// Optional filename prefix, such as `part-`.
        prefix: Option<String>,
    },
}

impl FileNamer {
    /// Creates a namer for `<version:020>.checkpoint.<uuid>.parquet` sidecar file names.
    pub fn for_sidecar(version: Version) -> Self {
        Self::UuidParquet {
            prefix: Some(format!("{version:020}.checkpoint.")),
        }
    }

    /// Generates a fresh relative file path without a scheme, query, or fragment.
    pub fn next_path(&self) -> KernelResult<String> {
        let path = match self {
            Self::UuidParquet { prefix } => format!(
                "{}{}.parquet",
                prefix.as_deref().unwrap_or_default(),
                Uuid::new_v4()
            ),
        };
        if path.starts_with('/') || scheme_len(&path).is_some() || path.contains(['?', '#']) {
            return Err(KernelError::unsupported_file_uri(format!(
                "{path:?}: a nonempty relative file path must not start with '/' or contain a \
                 scheme, query, or fragment"
            )));
        }
        Ok(path)
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use uuid::Uuid;

    use super::FileNamer;

    #[rstest]
    #[case::no_prefix(None)]
    #[case::empty_prefix(Some(""))]
    #[case::prefix(Some("part-"))]
    fn file_namer_generates_fresh_uuid_parquet_names(#[case] prefix: Option<&str>) {
        let namer = FileNamer::UuidParquet {
            prefix: prefix.map(str::to_owned),
        };
        let path = namer.next_path().unwrap();
        let other = namer.clone().next_path().unwrap();
        assert_ne!(path, other);
        for path in [path, other] {
            let id = path
                .strip_prefix(prefix.unwrap_or_default())
                .unwrap()
                .strip_suffix(".parquet")
                .unwrap();
            assert_eq!(Uuid::parse_str(id).unwrap().get_version_num(), 4);
        }
    }
}
