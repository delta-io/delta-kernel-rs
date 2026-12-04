//! Serializable configuration for generating output file paths.

use std::collections::HashMap;

use prost::Message;
use uuid::Uuid;

use crate::expressions::Scalar;
use crate::{KernelError, KernelResult};

/// Cloneable configuration for generating fresh output file names.
///
/// Configuration can be transported as opaque bytes using [`Self::to_bytes`] and
/// [`Self::from_bytes`], without retaining the original value. Consumers must validate generated
/// paths as relative URI paths and check destination containment before writing files.
#[derive(Clone, Debug)]
pub struct FileNamer {
    config: UuidConfig,
}

impl FileNamer {
    /// Generates each path as `prefix + fresh UUID + suffix`.
    ///
    /// The prefix may include directories, such as `region=New%20York/part-`. URI escaping is
    /// preserved. Partition values do not affect UUID naming.
    ///
    /// ```
    /// # use std::collections::HashMap;
    /// # use delta_kernel::plans::FileNamer;
    /// # fn example() -> delta_kernel::KernelResult<()> {
    /// let namer = FileNamer::uuid("region=New%20York/part-", ".parquet");
    /// let restored = FileNamer::from_bytes(&namer.to_bytes())?;
    /// let path = restored.next_path(&HashMap::new())?;
    /// assert!(path.starts_with("region=New%20York/part-"));
    /// assert!(path.ends_with(".parquet"));
    /// assert_ne!(path, namer.clone().next_path(&HashMap::new())?);
    /// # Ok(())
    /// # }
    /// # example().unwrap();
    /// ```
    pub fn uuid(prefix: impl Into<String>, suffix: impl Into<String>) -> Self {
        Self {
            config: UuidConfig {
                prefix: prefix.into(),
                suffix: suffix.into(),
            },
        }
    }

    /// Generates a fresh path using this configuration.
    ///
    /// UUID naming ignores `partition_values`. The caller must validate the result as a relative
    /// URI path and check that it stays within the intended destination before publishing a file.
    pub fn next_path(&self, _partition_values: &HashMap<String, Scalar>) -> KernelResult<String> {
        Ok(format!(
            "{}{}{}",
            self.config.prefix,
            Uuid::new_v4(),
            self.config.suffix
        ))
    }

    /// Serializes this configuration as self-contained, kernel-owned opaque bytes.
    ///
    /// Consumers should transport these bytes unchanged and use [`Self::from_bytes`] to read them.
    pub fn to_bytes(&self) -> Vec<u8> {
        SerializedFileNamer {
            kind: Some(Kind::Uuid(self.config.clone())),
        }
        .encode_to_vec()
    }

    /// Reads configuration produced by [`Self::to_bytes`].
    ///
    /// Malformed bytes and missing or unsupported naming strategies return an error.
    pub fn from_bytes(bytes: &[u8]) -> KernelResult<Self> {
        let config = SerializedFileNamer::decode(bytes).map_err(KernelError::generic_err)?;
        match config.kind {
            Some(Kind::Uuid(config)) => Ok(Self { config }),
            None => Err(KernelError::unsupported(
                "Missing or unsupported FileNamer configuration",
            )),
        }
    }
}

#[derive(Clone, PartialEq, Message)]
struct SerializedFileNamer {
    #[prost(oneof = "Kind", tags = "1")]
    kind: Option<Kind>,
}

#[derive(Clone, PartialEq, prost::Oneof)]
enum Kind {
    #[prost(message, tag = "1")]
    Uuid(UuidConfig),
}

#[derive(Clone, PartialEq, Message)]
struct UuidConfig {
    #[prost(string, tag = "1")]
    prefix: String,
    #[prost(string, tag = "2")]
    suffix: String,
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};

    use rstest::rstest;
    use uuid::Uuid;

    use super::FileNamer;
    use crate::expressions::Scalar;

    #[test]
    fn file_namer_round_trip_preserves_nested_prefix_and_fresh_names() {
        // GIVEN: transportable configuration with a URI-escaped directory prefix.
        let namer = FileNamer::uuid("region=New%20York/part-", ".parquet");
        let bytes = namer.to_bytes();
        drop(namer);
        let restored = FileNamer::from_bytes(&bytes).unwrap();
        let cloned = restored.clone();
        let partitions = HashMap::from([("year".into(), Scalar::Integer(2026))]);

        // WHEN: independent copies generate paths for the same partition values.
        let paths = [
            restored.next_path(&partitions).unwrap(),
            cloned.next_path(&partitions).unwrap(),
            FileNamer::from_bytes(&bytes)
                .unwrap()
                .next_path(&partitions)
                .unwrap(),
        ];

        // THEN: configuration survives transport, and each evaluation generates a fresh UUID.
        assert_eq!(paths.iter().collect::<HashSet<_>>().len(), paths.len());
        for path in paths {
            let id = path
                .strip_prefix("region=New%20York/part-")
                .unwrap()
                .strip_suffix(".parquet")
                .unwrap();
            assert_eq!(Uuid::parse_str(id).unwrap().get_version_num(), 4);
        }
    }

    #[rstest]
    #[case::empty(&[])]
    #[case::unknown_kind(&[0x12, 0x00])]
    #[case::truncated(&[0x0a, 0x02, 0x0a])]
    #[case::invalid_wire(&[0xff])]
    fn file_namer_rejects_invalid_configuration(#[case] bytes: &[u8]) {
        assert!(FileNamer::from_bytes(bytes).is_err());
    }
}
