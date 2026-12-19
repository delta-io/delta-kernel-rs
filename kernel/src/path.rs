//! Utilities to make working with directory and file paths easier

use std::slice;
use std::str::FromStr;
#[cfg(feature = "adaptive-metadata-in-dev")]
use std::sync::LazyLock;

use delta_kernel_derive::internal_api;
use percent_encoding::percent_decode_str;
use url::{Position, Url};
use uuid::Uuid;

use crate::actions::visitors::InCommitTimestampVisitor;
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::actions::visitors::LastManifestCommitVisitor;
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::actions::{COMMIT_INFO_NAME, LAST_MANIFEST_COMMIT_FIELD, LastManifestCommit};
use crate::engine_data::RowVisitor;
use crate::file_namer::FileNamer;
use crate::schema::SchemaRef;
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::schema::lazy_schema_ref;
use crate::utils::require;
use crate::{Engine, EngineData, FileMeta, KernelError, KernelResult, Version};

/// The delta log subdirectory with a trailing slash for directory URL joins.
pub(crate) const DELTA_LOG_DIR_WITH_SLASH: &str = "_delta_log/";

/// How many characters a version tag has
const VERSION_LEN: usize = 20;

/// How many characters a part specifier on a multipart checkpoint has
const MULTIPART_PART_LEN: usize = 10;

/// The number of characters in the uuid part of a uuid checkpoint
const UUID_PART_LEN: usize = 36;

/// The subdirectory name within the table root where the delta log resides
const DELTA_LOG_DIR: &str = "_delta_log";
/// The subdirectory name within the delta log where staged commits reside
pub(crate) const STAGED_COMMITS_DIR: &str = "_staged_commits/";
/// The subdirectory name within the delta log where checkpoint sidecars reside
const SIDECAR_DIR_WITH_SLASH: &str = "_sidecars/";

#[derive(Debug, Clone, PartialEq, Eq)]
#[internal_api]
pub(crate) enum LogPathFileType {
    Commit,
    /// Staged commits are commits with UUID filenames, stored in _delta_log/_staged_commits dir.
    StagedCommit,
    /// A classic-named checkpoint, `<version>.checkpoint.parquet`. The name is the file-naming
    /// scheme, not the spec version: this file may hold a V1 checkpoint with its actions inline,
    /// or a V2 checkpoint that references sidecars.
    ClassicCheckpoint,
    /// A uuid-named checkpoint, `<version>.checkpoint.<uuid>.{parquet,json}`. Always V2, since
    /// only the V2 spec writes this naming scheme. Each writer picks a fresh uuid, so several
    /// can share a version.
    #[allow(unused)]
    UuidCheckpoint,
    // NOTE: Delta spec doesn't actually say, but checkpoint part numbers are effectively 31-bit
    // unsigned integers: Negative values are never allowed, but Java integer types are always
    // signed. Approximate that as u32 here.
    #[allow(unused)]
    MultiPartCheckpoint {
        part_num: u32,
        num_parts: u32,
    },
    #[allow(unused)]
    CompactedCommit {
        hi: Version,
    },
    Crc,
    Unknown,
}

/// Identifies one checkpoint among those at a single version and orders it against its siblings.
///
/// The variant is the naming scheme, read from the file name with no I/O. Naming scheme and
/// [checkpoint spec] are independent: only multi-part (always V1) and uuid (always V2) pin the
/// spec, so a `Classic` checkpoint follows either one and only its contents say which.
///
/// Variant order is the rank and each payload breaks ties within a rank, so the derived [`Ord`] is
/// the whole comparison: `Uuid` > `MultiPart` > `Classic`, matching Delta-Spark. Reordering these
/// changes which checkpoint kernel selects.
///
/// [checkpoint spec]: https://github.com/delta-io/delta/blob/master/PROTOCOL.md#checkpoint-specs
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[internal_api]
pub(crate) enum CheckpointInstance {
    /// `<version>.checkpoint.parquet`. At most one per version, so nothing to break ties on.
    Classic,
    /// `<version>.checkpoint.<part_num>.<num_parts>.parquet`. More parts wins.
    MultiPart { num_parts: u32 },
    /// `<version>.checkpoint.<uuid>.{json,parquet}`. The greater file name wins.
    Uuid { filename: String },
}

impl CheckpointInstance {
    /// The instance a checkpoint part belongs to, or `None` for a non-checkpoint file.
    pub(crate) fn of<Location: AsUrl>(part: &ParsedLogPath<Location>) -> Option<Self> {
        match &part.file_type {
            LogPathFileType::ClassicCheckpoint => Some(Self::Classic),
            LogPathFileType::UuidCheckpoint => Some(Self::Uuid {
                filename: part.filename.clone(),
            }),
            LogPathFileType::MultiPartCheckpoint { num_parts, .. } => Some(Self::MultiPart {
                num_parts: *num_parts,
            }),
            _ => None,
        }
    }

    /// How many files this checkpoint spans.
    pub(crate) fn num_parts(&self) -> usize {
        match self {
            Self::MultiPart { num_parts } => *num_parts as usize,
            Self::Classic | Self::Uuid { .. } => 1,
        }
    }

    /// Whether `part_files` holds every part this checkpoint needs.
    pub(crate) fn is_complete<Location: AsUrl>(
        &self,
        part_files: &[ParsedLogPath<Location>],
    ) -> bool {
        self.num_parts() == part_files.len()
    }
}

/// A ParsedLogPath is a well-understood path to a file in the _delta_log directory.
///
/// Note this includes things like checkpoints and commits (containing current table state), but
/// also files used for various optimizations like CRC, compaction, etc.
///
/// Every parsed log path has a version. And additionally, we implement a 'should_list' method
/// which controls whether or not we include this file in our listing. For example, when we list
/// the _delta_log we may see _staged_commits/00000000000000000000.{uuid}.json, but we MUST NOT
/// include those in listing, as only the catalog can tell us which are valid commits.
#[derive(Debug, Clone, PartialEq, Eq)]
#[internal_api]
pub(crate) struct ParsedLogPath<Location: AsUrl = FileMeta> {
    pub location: Location,
    #[allow(unused)]
    pub filename: String,
    #[allow(unused)]
    pub extension: String,
    pub version: Version,
    pub file_type: LogPathFileType,
}

// Internal helper used by ParsedLogPath::new below. It parses a fixed-length path component.
// A parsing failure returns None. A wrong length produces None, even if the parse succeeded.
fn parse_path_part<T: FromStr>(value: &str, expect_len: usize) -> Option<T> {
    match value.parse() {
        Ok(result) if value.len() == expect_len => Some(result),
        _ => None,
    }
}

// Numeric path components must contain only ASCII digits. Rust's integer parsers also accept a
// leading `+`, which is not valid in Delta's zero-padded numeric filename components.
fn parse_numeric_path_part<T: FromStr>(value: &str, expect_len: usize) -> Option<T> {
    if !value.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    parse_path_part(value, expect_len)
}

// We normally construct ParsedLogPath from FileMeta, but in testing it's convenient to use
// a Url directly instead. This trait decouples the two.
#[internal_api]
pub(crate) trait AsUrl {
    fn as_url(&self) -> &Url;
}

impl AsUrl for FileMeta {
    fn as_url(&self) -> &Url {
        &self.location
    }
}

impl AsUrl for Url {
    fn as_url(&self) -> &Url {
        self
    }
}

fn path_contains_delta_log_dir(mut path_segments: std::str::Split<'_, char>) -> bool {
    path_segments.any(|p| p == DELTA_LOG_DIR)
}

impl<Location: AsUrl> ParsedLogPath<Location> {
    /// Estimated heap size in bytes, best-effort estimate.
    ///
    /// The Url(self.location) is measured via `len()` because it doesn't expose the capacity of its
    /// internal `serialization` String. Any String capacity slack on it is not counted.
    pub(crate) fn estimated_heap_size_bytes(&self) -> usize {
        self.filename.capacity() + self.extension.capacity() + self.location.as_url().as_str().len()
    }

    /// Returns a log path for `location`, or `None` if it does not match the log path grammar.
    #[internal_api]
    pub(crate) fn new(location: Location) -> Option<ParsedLogPath<Location>> {
        let url = location.as_url();
        let mut path_segments = url.path_segments()?;
        #[allow(clippy::unwrap_used)]
        let filename = path_segments
            .next_back()
            .unwrap() // "the iterator always contains at least one string (which may be empty)"
            .to_string();
        let subdir = path_segments.next_back();
        if filename.is_empty() {
            return None; // Not a valid log path
        }

        let mut split = filename.split('.');

        // NOTE: str::split always returns at least one item, even for the empty string.
        #[allow(clippy::unwrap_used)]
        let version = split.next().unwrap();

        // Every valid log path starts with a zero-padded 20-digit version.
        let version = parse_numeric_path_part::<Version>(version, VERSION_LEN)?;

        // Every valid log path has a file extension as its last part. Return None if it's missing.
        let split: Vec<_> = split.collect();
        let extension = split.last()?.to_string();

        // this check determines if we're in the delta log dir, or in the staged commits dir. The
        // check is:
        // 1. If the dir is named _staged_commits, check if the parent dir is _delta_log, and ensure
        //    no higher level directories are _also_ named _delta_log. If those checks pass we're in
        //    the staged_commits dir
        // 2. if the dir is named _delta_log, ensure no higher level directories are _also_ named
        //    _delta_log. If those checks pass, we're in the delta log dir
        let (in_delta_log_dir, in_staged_commits_dir) = if subdir == Some("_staged_commits") {
            if path_segments.next_back() == Some(DELTA_LOG_DIR)
                && !path_contains_delta_log_dir(path_segments)
            {
                (false, true)
            } else {
                (false, false)
            }
        } else {
            (
                subdir == Some(DELTA_LOG_DIR) && !path_contains_delta_log_dir(path_segments),
                false,
            )
        };

        // Parse the file type, based on the number of remaining parts
        let file_type = match split.as_slice() {
            ["json"] if in_delta_log_dir => LogPathFileType::Commit,
            [uuid, "json"] if in_staged_commits_dir => {
                // staged commits like _delta_log/_staged_commits/00000000000000000000.{uuid}.json
                match parse_path_part::<String>(uuid, UUID_PART_LEN) {
                    Some(_uuid) => LogPathFileType::StagedCommit,
                    None => LogPathFileType::Unknown,
                }
            }
            ["crc"] if in_delta_log_dir => LogPathFileType::Crc,
            ["checkpoint", "parquet"] if in_delta_log_dir => LogPathFileType::ClassicCheckpoint,
            ["checkpoint", uuid, "json" | "parquet"] if in_delta_log_dir => {
                parse_path_part::<String>(uuid, UUID_PART_LEN)?;
                LogPathFileType::UuidCheckpoint
            }
            [hi, "compacted", "json"] if in_delta_log_dir => {
                let hi = parse_numeric_path_part(hi, VERSION_LEN)?;
                LogPathFileType::CompactedCommit { hi }
            }
            ["checkpoint", part_num, num_parts, "parquet"] if in_delta_log_dir => {
                let part_num = parse_numeric_path_part(part_num, MULTIPART_PART_LEN)?;
                let num_parts = parse_numeric_path_part(num_parts, MULTIPART_PART_LEN)?;

                // A valid part_num must be in the range [1, num_parts]
                if !(0 < part_num && part_num <= num_parts) {
                    return None;
                }
                LogPathFileType::MultiPartCheckpoint {
                    part_num,
                    num_parts,
                }
            }

            // Unrecognized log paths are allowed, so long as they have a valid version.
            _ => LogPathFileType::Unknown,
        };
        Some(ParsedLogPath {
            location,
            filename,
            extension,
            version,
            file_type,
        })
    }

    /// Parse a location into a commit path (published or staged), returning an error if invalid or
    /// not a commit.
    pub(crate) fn parse_commit(location: Location) -> KernelResult<Self> {
        let url = location.as_url().to_string();
        let parsed = Self::new(location).ok_or_else(|| KernelError::invalid_log_path(&url))?;
        require!(
            parsed.is_commit(),
            KernelError::generic(format!(
                "Expected a commit path, got {} of type {:?}",
                url, parsed.file_type
            ))
        );
        Ok(parsed)
    }

    pub(crate) fn should_list(&self) -> bool {
        match self.file_type {
            LogPathFileType::Commit
            | LogPathFileType::ClassicCheckpoint
            | LogPathFileType::UuidCheckpoint
            | LogPathFileType::MultiPartCheckpoint { .. }
            | LogPathFileType::CompactedCommit { .. }
            | LogPathFileType::Crc
            | LogPathFileType::Unknown => true,
            LogPathFileType::StagedCommit => false,
        }
    }

    /// Convenience wrapper around [`version_as_i64`] for this parsed path's `version`.
    #[cfg(feature = "declarative-plans")]
    pub(crate) fn version_as_i64(&self) -> KernelResult<i64> {
        crate::version_as_i64(self.version)
    }

    /// The newest version this file covers: the end of a log compaction's range, else
    /// [`Self::version`].
    pub(crate) fn last_version(&self) -> Version {
        match self.file_type {
            LogPathFileType::CompactedCommit { hi } => hi,
            _ => self.version,
        }
    }

    #[internal_api]
    pub(crate) fn is_commit(&self) -> bool {
        matches!(
            self.file_type,
            LogPathFileType::Commit | LogPathFileType::StagedCommit
        )
    }

    #[internal_api]
    pub(crate) fn is_checkpoint(&self) -> bool {
        CheckpointInstance::of(self).is_some()
    }

    #[internal_api]
    #[allow(dead_code)] // currently only used in tests, which don't "count"
    pub(crate) fn is_unknown(&self) -> bool {
        matches!(self.file_type, LogPathFileType::Unknown)
    }

    /// Whether this log path's file extension is `json`.
    #[internal_api]
    #[allow(dead_code)] // not all cfgs exercise this
    pub(crate) fn is_json(&self) -> bool {
        self.extension == "json"
    }
}

impl ParsedLogPath<FileMeta> {
    /// Extract the In-Commit Timestamp from the CommitInfo action in this commit log file.
    /// This is a utility function that can be used by multiple parts of the codebase
    /// (snapshot, CDF, time travel, etc.).
    ///
    /// This method performs IO by reading the commit log file from storage.
    ///
    /// Returns the inCommitTimestamp value, or an error if ICT is not found or cannot be read.
    /// Callers should handle enablement version checks before calling this method.
    #[tracing::instrument(skip(engine), ret, fields(version = self.version, path = %self.location.as_url()))]
    pub(crate) fn read_in_commit_timestamp(&self, engine: &dyn Engine) -> KernelResult<i64> {
        let actions = self.read_commit_info_batch(engine, InCommitTimestampVisitor::schema())?;
        in_commit_timestamp_from(actions.as_ref())
    }

    /// Extract the In-Commit Timestamp and `commitInfo.lastManifestCommit` (adaptiveMetadata) from
    /// this commit log file in a single read. The `lastManifestCommit` is `None` if the commit
    /// carries none.
    ///
    /// This method performs IO by reading the commit log file from storage. Returns an error if
    /// this is not a commit file, the file cannot be read, the In-Commit Timestamp is missing, or
    /// the `lastManifestCommit` is invalid, including a pointer to a manifest commit newer than
    /// this commit.
    #[cfg(feature = "adaptive-metadata-in-dev")]
    #[tracing::instrument(skip(engine), ret, fields(version = self.version, path = %self.location.as_url()))]
    pub(crate) fn read_ict_and_last_manifest_commit(
        &self,
        engine: &dyn Engine,
    ) -> KernelResult<(i64, Option<LastManifestCommit>)> {
        static SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
            nullable COMMIT_INFO_NAME: {
                nullable "inCommitTimestamp": LONG,
                (&LAST_MANIFEST_COMMIT_FIELD),
            },
        };
        let actions = self.read_commit_info_batch(engine, SCHEMA.clone())?;
        let in_commit_timestamp = in_commit_timestamp_from(actions.as_ref())?;
        let last_manifest_commit = self.last_manifest_commit_from(actions.as_ref())?;
        Ok((in_commit_timestamp, last_manifest_commit))
    }

    /// Reads the last manifest commit pointer, if present, from this commit file.
    #[cfg(feature = "adaptive-metadata-in-dev")]
    pub(crate) fn read_last_manifest_commit(
        &self,
        engine: &dyn Engine,
    ) -> KernelResult<Option<LastManifestCommit>> {
        let actions = self.read_commit_info_batch(engine, LastManifestCommitVisitor::schema())?;
        self.last_manifest_commit_from(actions.as_ref())
    }

    #[cfg(feature = "adaptive-metadata-in-dev")]
    fn last_manifest_commit_from(
        &self,
        actions: &dyn EngineData,
    ) -> KernelResult<Option<LastManifestCommit>> {
        let last_manifest_commit = LastManifestCommit::try_new_from_data(actions)?;
        if let Some(pointer) = &last_manifest_commit {
            pointer.ensure_at_or_before(self.version)?;
        }
        Ok(last_manifest_commit)
    }

    /// Reads the first batch of this commit log file's actions with `schema`. When In-Commit
    /// Timestamps are enabled, commitInfo is the first action, so this batch holds it. Errors if
    /// this is not a commit file or the file has no actions.
    fn read_commit_info_batch(
        &self,
        engine: &dyn Engine,
        schema: SchemaRef,
    ) -> KernelResult<Box<dyn EngineData>> {
        require!(
            self.is_commit(),
            KernelError::generic(format!("expected a commit file, got: {:?}", self.file_type))
        );
        let mut actions =
            engine
                .json_handler()
                .read_json_files(slice::from_ref(&self.location), schema, None)?;
        match actions.next() {
            Some(actions) => actions,
            None => Err(KernelError::generic("Commit file contains no actions")),
        }
    }
}

/// Extracts the In-Commit Timestamp from a batch of commit actions whose first row is the
/// commitInfo. Errors if the timestamp is absent.
fn in_commit_timestamp_from(actions: &dyn EngineData) -> KernelResult<i64> {
    let mut visitor = InCommitTimestampVisitor::default();
    visitor.visit_rows_of(actions)?;
    visitor
        .in_commit_timestamp
        .ok_or_else(|| KernelError::generic("In-Commit Timestamp not found in commit file"))
}

impl ParsedLogPath<Url> {
    /// Helper method to create a path with the given filename generator
    fn create_path(table_root: &Url, filename: String) -> KernelResult<Self> {
        let location = table_root.join(DELTA_LOG_DIR_WITH_SLASH)?.join(&filename)?;
        Self::new(location).ok_or_else(|| {
            KernelError::internal_error(format!("Attempted to create an invalid path: {filename}"))
        })
    }

    // TODO: normalize all these log path constructors. we have overlap with this + LogPath +
    // LogRoot types.
    #[allow(unused)]
    /// Create a new ParsedCommitPath<Url> for a new json commit file
    pub(crate) fn new_commit(table_root: &Url, version: Version) -> KernelResult<Self> {
        let filename = published_commit_file_name(version);
        let path = Self::create_path(table_root, filename)?;
        if !path.is_commit() {
            return Err(KernelError::internal_error(
                "ParsedLogPath::new_commit created a non-commit path",
            ));
        }
        Ok(path)
    }

    /// Create a new ParsedCheckpointPath<Url> for a classic parquet checkpoint file
    pub(crate) fn new_classic_parquet_checkpoint(
        table_root: &Url,
        version: Version,
    ) -> KernelResult<Self> {
        let filename = format!("{version:020}.checkpoint.parquet");
        let path = Self::create_path(table_root, filename)?;
        if !path.is_checkpoint() {
            return Err(KernelError::internal_error(
                "ParsedLogPath::new_classic_parquet_checkpoint created a non-checkpoint path",
            ));
        }
        Ok(path)
    }

    /// Create a new ParsedCheckpointPath<Url> for a UUID-based parquet checkpoint file
    #[allow(dead_code)] // TODO: Remove this once we have a use case for it
    pub(crate) fn new_uuid_parquet_checkpoint(
        table_root: &Url,
        version: Version,
    ) -> KernelResult<Self> {
        let filename = format!("{:020}.checkpoint.{}.parquet", version, Uuid::new_v4());
        let path = Self::create_path(table_root, filename)?;
        if !path.is_checkpoint() {
            return Err(KernelError::internal_error(
                "ParsedLogPath::new_uuid_parquet_checkpoint created a non-checkpoint path",
            ));
        }
        Ok(path)
    }

    /// Create a new `ParsedLogPath<Url>` for a version checksum (CRC) file.
    #[internal_api]
    pub(crate) fn new_crc(table_root: &Url, version: Version) -> KernelResult<Self> {
        let filename = format!("{version:020}.crc");
        let path = Self::create_path(table_root, filename)?;
        if !matches!(path.file_type, LogPathFileType::Crc) {
            return Err(KernelError::internal_error(
                "ParsedLogPath::new_crc created a non-CRC path",
            ));
        }
        Ok(path)
    }

    /// Create a new ParsedLogPath<Url> for a log compaction file
    // TODO(#2337): remove allow(dead_code) when log compaction is re-enabled
    #[allow(dead_code)]
    pub(crate) fn new_log_compaction(
        table_root: &Url,
        start_version: Version,
        end_version: Version,
    ) -> KernelResult<Self> {
        let filename = format!("{start_version:020}.{end_version:020}.compacted.json");
        let path = Self::create_path(table_root, filename)?;
        if !matches!(path.file_type, LogPathFileType::CompactedCommit { .. }) {
            return Err(KernelError::internal_error(
                "ParsedLogPath::new_log_compaction created a non-compaction path",
            ));
        }
        Ok(path)
    }
}

// TODO(#3058): Consolidate log filename utilities in a dedicated file_names.rs module.
/// Returns a published commit filename, such as `00000000000000000001.json`.
pub(crate) fn published_commit_file_name(version: Version) -> String {
    format!("{version:020}.json")
}

/// Returns a `<version:020>.checkpoint.<uuid>.parquet` basename and its sidecar URL.
///
/// Sidecar paths should be URI-encoded. All characters in the filename here are Unreserved
/// Characters, so we can just retain them. Ref: <https://www.ietf.org/rfc/rfc2396.txt>
pub(crate) fn new_sidecar(table_root: &Url, version: Version) -> KernelResult<(String, Url)> {
    let filename = FileNamer::for_sidecar(version).next_path()?;
    let url = table_root
        .join(DELTA_LOG_DIR_WITH_SLASH)?
        .join(SIDECAR_DIR_WITH_SLASH)?
        .join(&filename)?;
    Ok((filename, url))
}

/// A wrapper around parsed log path to provide more structure/safety when handling
/// table/log/commit paths.
#[derive(Debug, Clone)]
pub(crate) struct LogRoot {
    table_root: Url,
    log_root: Url,
}

impl LogRoot {
    /// Create a new LogRoot from the table root URL (e.g. s3://bucket/table ->
    /// s3://bucket/table/_delta_log/)
    ///
    /// TODO: could take a `table_root: TableRoot`
    pub(crate) fn new(mut table_root: Url) -> KernelResult<Self> {
        if !table_root.path().ends_with('/') {
            let new_path = format!("{}/", table_root.path());
            table_root.set_path(&new_path);
        }
        let log_root = table_root.join(DELTA_LOG_DIR_WITH_SLASH)?;
        Ok(Self {
            table_root,
            log_root,
        })
    }

    pub(crate) fn table_root(&self) -> &Url {
        &self.table_root
    }

    pub(crate) fn log_root(&self) -> &Url {
        &self.log_root
    }

    /// Validates that a published or staged commit path belongs to this table and version.
    pub(crate) fn validate_commit_path(
        &self,
        commit_path: &ParsedLogPath,
        version: Version,
    ) -> KernelResult<()> {
        let expected_commit_path: ParsedLogPath = crate::LogPath::from_commit_filename(
            self.table_root.clone(),
            version,
            &commit_path.filename,
            commit_path.location.last_modified,
            commit_path.location.size,
        )?
        .into();
        let location = &commit_path.location.location;
        let expected_location = &expected_commit_path.location.location;
        // Engines decode table directories once; log directories and filenames stay exact.
        let same_path = location
            .path()
            .rsplit_once("/_delta_log/")
            .zip(expected_location.path().rsplit_once("/_delta_log/"))
            .is_some_and(
                |((table_directory, commit_file), (expected_directory, expected_file))| {
                    commit_file == expected_file
                        && percent_decode_str(table_directory)
                            .eq(percent_decode_str(expected_directory))
                },
            );
        require!(
            location[..Position::BeforePath] == expected_location[..Position::BeforePath]
                && location.query() == expected_location.query()
                && location.fragment() == expected_location.fragment()
                && same_path,
            KernelError::invalid_log_path(format!(
                "Commit path {location} does not match expected location {expected_location}"
            ))
        );
        Ok(())
    }

    /// Create a new commit path (absolute path) for the given version.
    pub(crate) fn new_commit_path(&self, version: Version) -> KernelResult<ParsedLogPath<Url>> {
        let filename = published_commit_file_name(version);
        let path = self.log_root().join(&filename)?;
        ParsedLogPath::new(path).ok_or_else(|| {
            KernelError::internal_error(format!("Attempted to create an invalid path: {filename}"))
        })
    }

    /// Create a new staged commit path (absolute path) for the given version.
    pub(crate) fn new_staged_commit_path(
        &self,
        version: Version,
    ) -> KernelResult<ParsedLogPath<Url>> {
        let uuid = uuid::Uuid::new_v4();
        let filename = format!("{version:020}.{uuid}.json");
        let path = self.log_root().join(STAGED_COMMITS_DIR)?.join(&filename)?;
        ParsedLogPath::new(path).ok_or_else(|| {
            KernelError::internal_error(format!("Attempted to create an invalid path: {filename}"))
        })
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::path::PathBuf;
    use std::sync::Arc;

    #[cfg(feature = "adaptive-metadata-in-dev")]
    use bytes::Bytes;
    use test_utils::add_commit;

    use super::LogPathFileType::*;
    use super::*;
    use crate::engine::sync::SyncEngine;
    use crate::object_store::memory::InMemory;
    use crate::unit_test_utils::assert_result_error_with_message;

    /// Builds a `ParsedLogPath` by parsing a real log file name, so `filename`, `extension` and
    /// `file_type` agree. `size` is a parameter because listing tests use it to mark where a file
    /// came from.
    pub(crate) fn parse_log_path(filename: &str, size: u64) -> ParsedLogPath {
        let url = Url::parse(&format!("memory:///_delta_log/{filename}")).unwrap();
        ParsedLogPath::new(FileMeta {
            location: url,
            last_modified: 0,
            size,
        })
        .unwrap_or_else(|| panic!("{filename} is not a log path"))
    }

    /// One part of a multi-part checkpoint. Kernel never writes these, so there's no production
    /// constructor to reuse.
    pub(crate) fn multipart_checkpoint_name(
        version: Version,
        part_num: u32,
        num_parts: u32,
    ) -> String {
        format!("{version:020}.checkpoint.{part_num:010}.{num_parts:010}.parquet")
    }

    impl ParsedLogPath<FileMeta> {
        pub(crate) fn create_parsed_published_commit(table_root: &Url, version: Version) -> Self {
            let filename = published_commit_file_name(version);
            let location = table_root
                .join(DELTA_LOG_DIR_WITH_SLASH)
                .unwrap()
                .join(&filename)
                .unwrap();
            let parsed = ParsedLogPath::new(FileMeta::new(location, 0, 100)).unwrap();
            assert!(parsed.file_type == LogPathFileType::Commit);
            parsed
        }

        pub(crate) fn create_parsed_staged_commit(table_root: &Url, version: Version) -> Self {
            let uuid = Uuid::new_v4();
            let filename = format!("{version:020}.{uuid}.json");
            let location = table_root
                .join(DELTA_LOG_DIR_WITH_SLASH)
                .unwrap()
                .join(STAGED_COMMITS_DIR)
                .unwrap()
                .join(&filename)
                .unwrap();
            let parsed = ParsedLogPath::new(FileMeta::new(location, 0, 100)).unwrap();
            assert!(parsed.file_type == LogPathFileType::StagedCommit);
            parsed
        }

        pub(crate) fn create_parsed_crc(table_root: &Url, version: Version) -> Self {
            let filename = format!("{version:020}.crc");
            let location = table_root
                .join(DELTA_LOG_DIR_WITH_SLASH)
                .unwrap()
                .join(&filename)
                .unwrap();
            let parsed = ParsedLogPath::new(FileMeta::new(location, 0, 100)).unwrap();
            assert!(parsed.file_type == LogPathFileType::Crc);
            parsed
        }
    }

    fn table_root_dir_url() -> Url {
        let path = PathBuf::from("./tests/data/table-with-dv-small/");
        let path = std::fs::canonicalize(path).unwrap();
        assert!(path.is_dir());
        let url = url::Url::from_directory_path(path).unwrap();
        assert!(url.path().ends_with('/'));
        url
    }

    fn table_log_dir_url() -> Url {
        let path = PathBuf::from("./tests/data/table-with-dv-small/_delta_log/");
        let path = std::fs::canonicalize(path).unwrap();
        assert!(path.is_dir());
        let url = url::Url::from_directory_path(path).unwrap();
        assert!(url.path().ends_with('/'));
        url
    }

    #[rstest::rstest]
    #[case::canonical("s3://bucket/table/", "s3://bucket/table/", true)]
    #[case::encoded_table_root("s3://bucket/t%61ble/", "s3://bucket/table/", true)]
    #[case::encoded_commit_root("s3://bucket/table/", "s3://bucket/t%61ble/", true)]
    #[case::encoded_separator("s3://bucket/table%2Fchild/", "s3://bucket/table/child/", true)]
    #[case::literal_percent("s3://bucket/t%2561ble/", "s3://bucket/t%2561ble/", true)]
    #[case::decode_once("s3://bucket/t%2561ble/", "s3://bucket/t%61ble/", false)]
    #[case::different_bucket("s3://bucket/table/", "s3://other/table/", false)]
    #[case::different_scheme("s3://bucket/table/", "memory://bucket/table/", false)]
    #[case::different_table("s3://bucket/table/", "s3://bucket/table-other/", false)]
    fn validates_commit_table_membership(
        #[case] table_root: &str,
        #[case] commit_root: &str,
        #[case] valid: bool,
        #[values(false, true)] staged: bool,
    ) {
        // GIVEN: table-root and commit-root spellings and a published or staged commit.
        let log_root = LogRoot::new(Url::parse(table_root).unwrap()).unwrap();
        let filename = if staged {
            "00000000000000000001.00000000-0000-4000-8000-000000000001.json"
        } else {
            "00000000000000000001.json"
        };
        let commit_path = crate::LogPath::from_commit_filename(
            Url::parse(commit_root).unwrap(),
            1,
            filename,
            0,
            1,
        )
        .unwrap()
        .into();
        // WHEN: membership is validated.
        let result = log_root.validate_commit_path(&commit_path, 1);
        // THEN: membership requires equal table directories after one decode and an exact filename.
        assert_eq!(result.is_ok(), valid);
    }

    #[rstest::rstest]
    #[case::not_versioned("_last_checkpoint")]
    #[case::missing_extension("00000000000000000010")]
    #[case::invalid_version("abc.json")]
    #[case::version_too_long("000000000000000000010.json")]
    #[case::version_too_short("0000000000000000010.json")]
    #[case::signed_version("+0000000000000000001.json")]
    #[case::invalid_uuid_checkpoint("00000000000000000002.checkpoint.foo.parquet")]
    #[case::short_uuid_checkpoint(
        "00000000000000000010.checkpoint.3a0d65cd-4056-49b8-937b-95f9e3ee90e.parquet"
    )]
    #[case::zero_checkpoint_part("00000000000000000008.checkpoint.0000000000.0000000002.parquet")]
    #[case::checkpoint_part_exceeds_total(
        "00000000000000000008.checkpoint.0000000003.0000000002.parquet"
    )]
    #[case::short_checkpoint_part("00000000000000000008.checkpoint.000000001.0000000002.parquet")]
    #[case::signed_checkpoint_part("00000000000000000008.checkpoint.+000000001.0000000002.parquet")]
    #[case::signed_checkpoint_total(
        "00000000000000000008.checkpoint.0000000001.+000000002.parquet"
    )]
    #[case::short_checkpoint_total("00000000000000000008.checkpoint.0000000001.000000002.parquet")]
    #[case::non_digit_checkpoint_part(
        "00000000000000000008.checkpoint.00000000x1.0000000002.parquet"
    )]
    #[case::non_digit_checkpoint_total(
        "00000000000000000008.checkpoint.0000000001.00000000x2.parquet"
    )]
    #[case::signed_compacted_high("00000000000000000008.+0000000000000000015.compacted.json")]
    #[case::short_compacted_high("00000000000000000008.0000000000000000015.compacted.json")]
    #[case::long_compacted_high("00000000000000000008.000000000000000000015.compacted.json")]
    #[case::non_digit_compacted_high("00000000000000000008.00000000000000000a15.compacted.json")]
    #[case::directory_not_a_file("subdir/")]
    fn test_reject_invalid_log_paths(#[case] filename: &str) {
        let log_path = table_log_dir_url().join(filename).unwrap();
        assert!(
            ParsedLogPath::new(log_path).is_none(),
            "expected {filename} to be rejected"
        );
    }

    /// Each case is a path relative to `_delta_log/` and the `LogPathFileType` it must parse to.
    /// All filenames use version 10. Covers the full parse grammar: valid commits, CRCs, each
    /// checkpoint naming scheme, compaction files, staged commits, and the "almost valid" inputs
    /// that fall back to `Unknown` (wrong extension, malformed uuid, out-of-place directory).
    #[rstest::rstest]
    #[case::commit("00000000000000000010.json", Commit)]
    #[case::crc("00000000000000000010.crc", Crc)]
    #[case::classic_checkpoint("00000000000000000010.checkpoint.parquet", ClassicCheckpoint)]
    #[case::classic_checkpoint_wrong_extension("00000000000000000010.checkpoint.json", Unknown)]
    #[case::uuid_checkpoint_parquet(
        "00000000000000000010.checkpoint.3a0d65cd-4056-49b8-937b-95f9e3ee90e5.parquet",
        UuidCheckpoint
    )]
    #[case::uuid_checkpoint_json(
        "00000000000000000010.checkpoint.3a0d65cd-4056-49b8-937b-95f9e3ee90e5.json",
        UuidCheckpoint
    )]
    #[case::uuid_checkpoint_wrong_extension(
        "00000000000000000010.checkpoint.3a0d65cd-4056-49b8-937b-95f9e3ee90e5.foo",
        Unknown
    )]
    #[case::checkpoint_missing_uuid("00000000000000000010.checkpoint.foo", Unknown)]
    #[case::multipart_checkpoint_wrong_extension(
        "00000000000000000010.checkpoint.0000000000.0000000002.json",
        Unknown
    )]
    #[case::multipart_checkpoint_part_1(
        "00000000000000000010.checkpoint.0000000001.0000000002.parquet",
        MultiPartCheckpoint { part_num: 1, num_parts: 2 }
    )]
    #[case::multipart_checkpoint_part_2(
        "00000000000000000010.checkpoint.0000000002.0000000002.parquet",
        MultiPartCheckpoint { part_num: 2, num_parts: 2 }
    )]
    #[case::compacted_commit(
        "00000000000000000010.00000000000000000015.compacted.json",
        CompactedCommit { hi: 15 }
    )]
    #[case::compacted_commit_wrong_extension(
        "00000000000000000010.00000000000000000015.compacted.parquet",
        Unknown
    )]
    #[case::staged_commit(
        "_staged_commits/00000000000000000010.3a0d65cd-4056-49b8-937b-95f9e3ee90e5.json",
        StagedCommit
    )]
    #[case::staged_commit_invalid_uuid(
        "_staged_commits/00000000000000000010.not-a-uuid.json",
        Unknown
    )]
    #[case::uuid_name_outside_staged_commits_dir(
        "00000000000000000010.3a0d65cd-4056-49b8-937b-95f9e3ee90e5.json",
        Unknown
    )]
    #[case::empty_extension("00000000000000000010.", Unknown)]
    #[case::two_unknown_parts("00000000000000000010.foo", Unknown)]
    #[case::many_unknown_parts("00000000000000000010.a.b.c.foo", Unknown)]
    fn test_parse_log_path_patterns(
        #[case] relative_path: &str,
        #[case] expected_file_type: LogPathFileType,
    ) {
        let log_path = table_log_dir_url().join(relative_path).unwrap();
        let parsed = ParsedLogPath::new(log_path)
            .unwrap_or_else(|| panic!("{relative_path} should parse to a known log path"));
        // Stored filename is the last path segment; only staged-commit cases include a parent dir.
        assert_eq!(
            parsed.filename,
            relative_path
                .strip_prefix("_staged_commits/")
                .unwrap_or(relative_path)
        );
        assert_eq!(parsed.version, 10);
        assert_eq!(parsed.file_type, expected_file_type);
    }

    #[rstest::rstest]
    #[case::zero(0, "00000000000000000000.json")]
    #[case::padded(10, "00000000000000000010.json")]
    #[case::maximum(Version::MAX, "18446744073709551615.json")]
    fn test_new_commit(#[case] version: Version, #[case] filename: &str) {
        // GIVEN: a table root and a commit version, including zero and u64::MAX.
        let table_root_dir = table_root_dir_url();

        // WHEN: create the commit path from the table root and from LogRoot.
        let log_path = ParsedLogPath::new_commit(&table_root_dir, version).unwrap();
        let log_root_path = LogRoot::new(table_root_dir)
            .unwrap()
            .new_commit_path(version)
            .unwrap();

        // THEN: both constructors return the same path with a 20-digit version and .json extension.
        assert_eq!(log_path.version, version);
        assert!(log_path.is_commit());
        assert_eq!(log_path.extension, "json");
        assert_eq!(log_path.file_type, LogPathFileType::Commit);
        assert_eq!(log_path.filename, filename);
        assert_eq!(log_path, log_root_path);
    }

    #[test]
    fn test_new_uuid_parquet_checkpoint() {
        let table_root_dir = table_root_dir_url();
        let log_path = ParsedLogPath::new_uuid_parquet_checkpoint(&table_root_dir, 10).unwrap();

        assert_eq!(log_path.version, 10);
        assert!(log_path.is_checkpoint());
        assert_eq!(log_path.extension, "parquet");
        assert!(
            matches!(log_path.file_type, LogPathFileType::UuidCheckpoint),
            "Expected UuidCheckpoint file type"
        );

        let filename = log_path.filename.to_string();
        let filename_parts: Vec<&str> = filename.split('.').collect();
        assert_eq!(filename_parts.len(), 4);
        assert_eq!(filename_parts[0], "00000000000000000010");
        assert_eq!(filename_parts[1], "checkpoint");
        assert_eq!(filename_parts[2].len(), UUID_PART_LEN);
        assert_eq!(filename_parts[3], "parquet");
    }

    #[test]
    fn test_new_classic_parquet_checkpoint() {
        let table_root_dir = table_root_dir_url();
        let log_path = ParsedLogPath::new_classic_parquet_checkpoint(&table_root_dir, 10).unwrap();

        assert_eq!(log_path.version, 10);
        assert!(log_path.is_checkpoint());
        assert_eq!(log_path.extension, "parquet");
        assert!(matches!(
            log_path.file_type,
            LogPathFileType::ClassicCheckpoint
        ));
        assert_eq!(log_path.filename, "00000000000000000010.checkpoint.parquet");
    }

    /// Staged commits are commits, but listing must ignore them: only the catalog can say
    /// which unpublished commits are valid.
    #[test]
    fn test_staged_commit_is_commit_but_not_listed() {
        let staged = parse_log_path(
            "_staged_commits/00000000000000000010.3a0d65cd-4056-49b8-937b-95f9e3ee90e5.json",
            0,
        );
        assert!(staged.is_commit());
        assert!(!staged.should_list());

        let published = parse_log_path("00000000000000000010.json", 0);
        assert!(published.is_commit());
        assert!(published.should_list());
    }

    #[rstest::rstest]
    #[case::present(
        r#"{"commitInfo":{"timestamp":1000,"inCommitTimestamp":2000},"protocol":{"minReaderVersion":3,"minWriterVersion":7,"writerFeatures":["inCommitTimestamp"]},"metaData":{"id":"test","schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"integer\",\"nullable\":true}]}"}}"#,
        Ok(2000)
    )]
    #[case::missing(
        r#"{"commitInfo":{"timestamp":1000},"protocol":{"minReaderVersion":3,"minWriterVersion":7},"metaData":{"id":"test","schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"integer\",\"nullable\":true}]}"}}"#,
        Err("In-Commit Timestamp not found")
    )]
    #[tokio::test]
    async fn test_read_in_commit_timestamp(
        #[case] commit_content: &str,
        #[case] expected: Result<i64, &str>,
    ) {
        let store = Arc::new(InMemory::new());
        let engine = SyncEngine::new_with_store(store.clone());
        let table_root = "memory://test/";
        add_commit(table_root, store.as_ref(), 0, commit_content.to_string())
            .await
            .unwrap();
        let parsed_path =
            ParsedLogPath::create_parsed_published_commit(&url::Url::parse(table_root).unwrap(), 0);

        let result = parsed_path.read_in_commit_timestamp(&engine);
        match expected {
            Ok(timestamp) => assert_eq!(result.unwrap(), timestamp),
            Err(message) => assert_result_error_with_message(result, message),
        }
    }

    #[rstest::rstest]
    #[case::in_commit_timestamp(
        |path: &ParsedLogPath<FileMeta>, engine: &dyn Engine| {
            path.read_in_commit_timestamp(engine).map(|_| ())
        }
    )]
    #[cfg_attr(
        feature = "adaptive-metadata-in-dev",
        case::last_manifest_commit(
            |path: &ParsedLogPath<FileMeta>, engine: &dyn Engine| {
                path.read_ict_and_last_manifest_commit(engine).map(|_| ())
            }
        )
    )]
    fn test_read_commit_file_method_on_non_commit_file_fails(
        #[case] read: fn(&ParsedLogPath<FileMeta>, &dyn Engine) -> KernelResult<()>,
    ) {
        let engine = SyncEngine::new();
        let table_url = url::Url::try_from("file:///tmp/test_table").unwrap();
        let checkpoint_path = table_url
            .join("_delta_log/00000000000000000000.checkpoint.parquet")
            .unwrap();
        let parsed_path = ParsedLogPath::new(FileMeta {
            location: checkpoint_path,
            last_modified: 0,
            size: 100,
        })
        .unwrap();

        assert_result_error_with_message(read(&parsed_path, &engine), "expected a commit file");
    }

    #[cfg(feature = "adaptive-metadata-in-dev")]
    #[rstest::rstest]
    #[case::commit_info_without_it(r#"{"commitInfo":{"inCommitTimestamp":10}}"#, Ok(None))]
    #[case::present(
        r#"{"commitInfo":{"inCommitTimestamp":10,"lastManifestCommit":{"version":3,"contentRootVersion":2}}}"#,
        Ok(Some((3, 2)))
    )]
    #[case::pointer_equal_to_commit(
        r#"{"commitInfo":{"inCommitTimestamp":10,"lastManifestCommit":{"version":5,"contentRootVersion":5}}}"#,
        Ok(Some((5, 5)))
    )]
    #[case::missing_ict(
        r#"{"commitInfo":{"lastManifestCommit":{"version":3,"contentRootVersion":2}}}"#,
        Err("In-Commit Timestamp not found")
    )]
    #[case::commit_info_not_first(
        concat!(
            r#"{"txn":{"appId":"a","version":1}}"#,
            "\n",
            r#"{"commitInfo":{"inCommitTimestamp":10,"lastManifestCommit":{"version":3,"contentRootVersion":2}}}"#,
        ),
        Err("In-Commit Timestamp not found")
    )]
    #[case::missing_content_root_version(
        r#"{"commitInfo":{"inCommitTimestamp":10,"lastManifestCommit":{"version":3}}}"#,
        Err(r#""contentRootVersion""#)
    )]
    #[case::missing_version(
        r#"{"commitInfo":{"inCommitTimestamp":10,"lastManifestCommit":{"contentRootVersion":2}}}"#,
        Err(r#""version""#)
    )]
    #[case::content_root_newer_than_version(
        r#"{"commitInfo":{"inCommitTimestamp":10,"lastManifestCommit":{"version":1,"contentRootVersion":2}}}"#,
        Err("lastManifestCommit contentRootVersion 2 exceeds version 1")
    )]
    #[case::pointer_newer_than_commit(
        r#"{"commitInfo":{"inCommitTimestamp":10,"lastManifestCommit":{"version":6,"contentRootVersion":2}}}"#,
        Err("lastManifestCommit version 6 exceeds commit version 5")
    )]
    #[case::negative_versions(
        r#"{"commitInfo":{"inCommitTimestamp":10,"lastManifestCommit":{"version":-1,"contentRootVersion":-2}}}"#,
        Err("lastManifestCommit contentRootVersion -2 must be non-negative")
    )]
    #[tokio::test]
    async fn test_read_ict_and_last_manifest_commit(
        #[case] commit_content: &str,
        #[case] expected: Result<Option<(i64, i64)>, &str>,
    ) {
        let store = Arc::new(InMemory::new());
        let engine = SyncEngine::new_with_store(store.clone());
        let table_root = "memory://test/";
        let commit_version = 5;
        add_commit(
            table_root,
            store.as_ref(),
            commit_version,
            commit_content.to_string(),
        )
        .await
        .unwrap();
        let parsed_path = ParsedLogPath::create_parsed_published_commit(
            &url::Url::parse(table_root).unwrap(),
            commit_version,
        );

        let result = parsed_path.read_ict_and_last_manifest_commit(&engine);
        match expected {
            Err(message) => assert_result_error_with_message(result, message),
            Ok(expected) => assert_eq!(
                result.unwrap(),
                (
                    10,
                    expected.map(|(v, c)| LastManifestCommit::new(v, c).unwrap())
                )
            ),
        }
    }

    #[cfg(feature = "adaptive-metadata-in-dev")]
    #[rstest::rstest]
    #[case::no_pointer(r#"{"commitInfo":{}}"#, Ok(None))]
    #[case::pointer_without_ict(
        r#"{"commitInfo":{"lastManifestCommit":{"version":3,"contentRootVersion":2}}}"#,
        Ok(Some((3, 2)))
    )]
    #[case::future_pointer(
        r#"{"commitInfo":{"lastManifestCommit":{"version":6,"contentRootVersion":2}}}"#,
        Err("lastManifestCommit version 6 exceeds commit version 5")
    )]
    #[case::invalid_pointer(
        r#"{"commitInfo":{"lastManifestCommit":{"version":1,"contentRootVersion":2}}}"#,
        Err("lastManifestCommit contentRootVersion 2 exceeds version 1")
    )]
    fn read_last_manifest_commit_without_ict(
        #[case] content: &'static str,
        #[case] expected: Result<Option<(i64, i64)>, &str>,
    ) {
        let engine = SyncEngine::in_memory();
        let location = Url::parse("memory:///_delta_log/00000000000000000005.json").unwrap();
        engine
            .storage_handler()
            .put(&location, Bytes::from_static(content.as_bytes()), false)
            .unwrap();
        let path = ParsedLogPath::new(FileMeta {
            location,
            last_modified: 0,
            size: content.len() as u64,
        })
        .unwrap();
        let result = path.read_last_manifest_commit(&engine);
        match expected {
            Ok(expected) => assert_eq!(
                result.unwrap(),
                expected.map(|(v, c)| LastManifestCommit::new(v, c).unwrap())
            ),
            Err(message) => assert_result_error_with_message(result, message),
        }
    }

    #[rstest::rstest]
    #[case::version_zero(0)]
    #[case::small_version(7)]
    #[case::large_version(1_234_567_890)]
    fn test_new_sidecar_path(#[case] version: Version) {
        let table_root = Url::parse("memory:///table/").unwrap();
        let (filename, url) = new_sidecar(&table_root, version).unwrap();
        let prefix = format!("{version:020}.checkpoint.");
        let id = filename
            .strip_prefix(&prefix)
            .unwrap()
            .strip_suffix(".parquet")
            .unwrap();
        assert_eq!(Uuid::parse_str(id).unwrap().get_version_num(), 4);
        let expected = table_root
            .join("_delta_log/_sidecars/")
            .unwrap()
            .join(&filename)
            .unwrap();
        assert_eq!(url, expected);
    }
}
