//! Utilities to make working with directory and file paths easier

use std::borrow::Cow;
use std::ops::Range;
use std::str::FromStr;
#[cfg(feature = "adaptive-metadata-in-dev")]
use std::sync::LazyLock;
use std::sync::{Arc, OnceLock};
use std::{fmt, slice};

use delta_kernel_derive::internal_api;
use url::{Position, Url};
use uuid::Uuid;

use crate::actions::visitors::InCommitTimestampVisitor;
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::actions::visitors::LastManifestCommitVisitor;
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::actions::{COMMIT_INFO_NAME, LAST_MANIFEST_COMMIT_FIELD, LastManifestCommit};
use crate::engine_data::RowVisitor;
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
                filename: part.filename().to_owned(),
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
#[derive(Clone)]
#[internal_api]
pub(crate) struct ParsedLogPath<Location: AsUrl = ListedFile> {
    pub location: Location,
    pub(crate) filename_range: Range<usize>,
    pub(crate) extension_start: usize,
    pub version: Version,
    pub file_type: LogPathFileType,
}

impl<Location: AsUrl + fmt::Debug> fmt::Debug for ParsedLogPath<Location> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ParsedLogPath")
            .field("location", &self.location)
            .field("filename", &self.filename())
            .field("extension", &self.extension())
            .field("version", &self.version)
            .field("file_type", &self.file_type)
            .finish()
    }
}

impl<Location: AsUrl + PartialEq> PartialEq for ParsedLogPath<Location> {
    fn eq(&self, other: &Self) -> bool {
        self.location == other.location
            && self.filename() == other.filename()
            && self.extension() == other.extension()
            && self.version == other.version
            && self.file_type == other.file_type
    }
}

impl<Location: AsUrl + Eq> Eq for ParsedLogPath<Location> {}

// Numeric path components must contain only ASCII digits. Rust's integer parsers also accept a
// leading `+`, which is not valid in Delta's zero-padded numeric filename components.
fn parse_numeric_path_part<T: FromStr>(value: &str, expect_len: usize) -> Option<T> {
    if value.is_empty() || value.len() != expect_len || !value.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    // Padding otherwise forces short version numbers through overflow-checked parsing.
    let significant = value.trim_start_matches('0');
    if significant.is_empty() {
        "0".parse().ok()
    } else {
        significant.parse().ok()
    }
}

// Log discovery keeps compact listing metadata; URL-only constructors use the same grammar.
#[internal_api]
pub(crate) trait AsUrl {
    fn as_url(&self) -> &Url;

    /// Backing text addressed by the filename ranges, which may contain only a final segment.
    fn encoded_location(&self) -> &str {
        self.as_url().as_str()
    }

    fn log_path_parts(&self) -> Option<(Range<usize>, bool, bool)> {
        let url = self.as_url();
        let mut segments = url.path_segments()?;
        let filename = segments.next_back()?;
        let (in_log, in_staged) = log_directory_kind(segments);
        let end = url[..Position::AfterPath].len();
        Some((end - filename.len()..end, in_log, in_staged))
    }

    fn estimated_path_heap_size(&self) -> usize {
        self.as_url().as_str().len()
    }
}

impl<T: AsUrl + ?Sized> AsUrl for &T {
    fn as_url(&self) -> &Url {
        T::as_url(*self)
    }

    fn encoded_location(&self) -> &str {
        T::encoded_location(*self)
    }

    fn log_path_parts(&self) -> Option<(Range<usize>, bool, bool)> {
        T::log_path_parts(*self)
    }

    fn estimated_path_heap_size(&self) -> usize {
        T::estimated_path_heap_size(*self)
    }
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

/// A listed file whose URL can share a directory with the other entries in its listing.
#[derive(Clone)]
#[internal_api]
pub(crate) struct ListedFile {
    location: ListedLocation,
    pub last_modified: i64,
    pub size: u64,
}

#[derive(Clone)]
enum ListedLocation {
    Url(Url),
    #[cfg_attr(not(feature = "declarative-plans"), allow(dead_code))]
    Relative {
        directory: Arc<ListingDirectory>,
        filename: Box<str>,
        url: OnceLock<Url>,
    },
}

/// A canonical directory shared by compact listing entries.
#[derive(Debug)]
#[internal_api]
pub(crate) struct ListingDirectory {
    url: Url,
    decoded_path: String,
    in_log: bool,
    in_staged: bool,
}

impl ListingDirectory {
    /// Parses a canonical hierarchical prefix, accepting Hadoop's local-file URL spelling.
    #[internal_api]
    #[cfg_attr(not(feature = "declarative-plans"), allow(dead_code))]
    pub(crate) fn new(prefix: &str) -> Option<Arc<Self>> {
        let url = Url::parse(prefix).ok()?;
        let canonical_file = prefix.strip_prefix("file:/").is_some_and(|tail| {
            !tail.starts_with('/') && url.as_str().strip_prefix("file:///") == Some(tail)
        });
        if !prefix.ends_with('/')
            || url.cannot_be_a_base()
            || url.query().is_some()
            || url.fragment().is_some()
            || (url.as_str() != prefix && !canonical_file)
        {
            return None;
        }
        let mut segments = url.path_segments()?;
        segments.next_back(); // The canonical directory ends with an empty segment.
        let (in_log, in_staged) = log_directory_kind(segments);
        let decoded_path = crate::path_encoding::uri_decode_path(url.path())?.into_owned();
        Some(Arc::new(Self {
            url,
            decoded_path,
            in_log,
            in_staged,
        }))
    }

    /// Creates an entry without resolving a URL when `filename` is one plain ASCII segment.
    #[internal_api]
    #[cfg_attr(not(feature = "declarative-plans"), allow(dead_code))]
    pub(crate) fn file(
        self: &Arc<Self>,
        filename: &str,
        last_modified: i64,
        size: u64,
    ) -> Option<ListedFile> {
        if self
            .url
            .as_str()
            .len()
            .checked_add(filename.len())
            .is_none_or(|length| length > u32::MAX as usize)
            || filename.is_empty()
            || filename == "."
            || filename == ".."
            || !filename
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
        {
            return None;
        }
        Some(ListedFile {
            location: ListedLocation::Relative {
                directory: self.clone(),
                filename: filename.into(),
                url: OnceLock::new(),
            },
            last_modified,
            size,
        })
    }

    fn join(&self, filename: &str) -> Url {
        let mut url = self.url.clone();
        // Construction guarantees a hierarchical directory and a plain ASCII filename.
        if let Ok(mut segments) = url.path_segments_mut() {
            segments.pop_if_empty().push(filename);
        }
        url
    }
}

impl ListedFile {
    /// Resolves and retains the complete URL on first use.
    #[internal_api]
    pub(crate) fn url(&self) -> &Url {
        match &self.location {
            ListedLocation::Url(url) => url,
            ListedLocation::Relative {
                directory,
                filename,
                url,
            } => url.get_or_init(|| directory.join(filename)),
        }
    }

    /// Returns canonical URL text without parsing an unresolved compact location.
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    pub(crate) fn url_text(&self) -> Cow<'_, str> {
        match &self.location {
            ListedLocation::Url(url) => Cow::Borrowed(url.as_str()),
            ListedLocation::Relative {
                directory,
                filename,
                url,
            } => match url.get() {
                Some(url) => Cow::Borrowed(url.as_str()),
                None => {
                    let prefix = directory.url.as_str();
                    let mut text = String::with_capacity(prefix.len() + filename.len());
                    text.push_str(prefix);
                    text.push_str(filename);
                    Cow::Owned(text)
                }
            },
        }
    }

    /// Materializes the public file metadata needed by an engine read.
    #[internal_api]
    pub(crate) fn to_file_meta(&self) -> FileMeta {
        let location = match &self.location {
            ListedLocation::Url(url) => url.clone(),
            ListedLocation::Relative {
                directory,
                filename,
                url,
            } => url
                .get()
                .cloned()
                .unwrap_or_else(|| directory.join(filename)),
        };
        FileMeta::new(location, self.last_modified, self.size)
    }

    /// Consumes the location as URL text without constructing an unused parsed URL.
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    pub(crate) fn into_url_string(self) -> String {
        match self.location {
            ListedLocation::Url(url) => url.into(),
            ListedLocation::Relative {
                directory,
                filename,
                url,
            } => match url.into_inner() {
                Some(url) => url.into(),
                None => {
                    let prefix = directory.url.as_str();
                    let mut location = String::with_capacity(prefix.len() + filename.len());
                    location.push_str(prefix);
                    location.push_str(&filename);
                    location
                }
            },
        }
    }

    /// Borrows two pieces whose concatenation is the canonical complete URL.
    ///
    /// Compact entries share the first piece across a directory. Complete URLs return an
    /// empty first piece. Neither representation materializes or parses a new URL.
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    pub(crate) fn url_text_parts(&self) -> (&str, &str) {
        match &self.location {
            ListedLocation::Url(url) => ("", url.as_str()),
            ListedLocation::Relative {
                directory,
                filename,
                ..
            } => (directory.url.as_str(), filename),
        }
    }

    /// Compares the decoded path against an exclusive listing bound without joining the URL.
    #[internal_api]
    #[cfg_attr(not(feature = "declarative-plans"), allow(dead_code))]
    pub(crate) fn is_before(&self, end: &str) -> bool {
        match &self.location {
            ListedLocation::Relative {
                directory,
                filename,
                ..
            } => directory
                .decoded_path
                .bytes()
                .chain(filename.bytes())
                .cmp(end.bytes())
                .is_lt(),
            ListedLocation::Url(url) => crate::path_encoding::uri_decode_path(url.path())
                .is_none_or(|path| path.as_ref() < end),
        }
    }
}

impl From<FileMeta> for ListedFile {
    fn from(file: FileMeta) -> Self {
        Self {
            location: ListedLocation::Url(file.location),
            last_modified: file.last_modified,
            size: file.size,
        }
    }
}

impl From<ListedFile> for FileMeta {
    fn from(file: ListedFile) -> Self {
        let location = match file.location {
            ListedLocation::Url(url) => url,
            ListedLocation::Relative {
                directory,
                filename,
                url,
            } => url
                .into_inner()
                .unwrap_or_else(|| directory.join(&filename)),
        };
        FileMeta::new(location, file.last_modified, file.size)
    }
}

impl fmt::Debug for ListedFile {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut value = formatter.debug_struct("ListedFile");
        match &self.location {
            ListedLocation::Url(url) => value.field("location", url),
            ListedLocation::Relative {
                directory,
                filename,
                ..
            } => value
                .field("directory", &directory.url)
                .field("filename", filename),
        };
        value
            .field("last_modified", &self.last_modified)
            .field("size", &self.size)
            .finish()
    }
}

impl PartialEq for ListedFile {
    fn eq(&self, other: &Self) -> bool {
        if self.last_modified != other.last_modified || self.size != other.size {
            return false;
        }
        match (&self.location, &other.location) {
            (
                ListedLocation::Relative {
                    directory: a,
                    filename: af,
                    ..
                },
                ListedLocation::Relative {
                    directory: b,
                    filename: bf,
                    ..
                },
            ) => af == bf && (Arc::ptr_eq(a, b) || a.url == b.url),
            _ => self.url() == other.url(),
        }
    }
}

impl Eq for ListedFile {}

impl PartialEq<FileMeta> for ListedFile {
    fn eq(&self, other: &FileMeta) -> bool {
        self.last_modified == other.last_modified
            && self.size == other.size
            && self.url() == &other.location
    }
}

impl AsUrl for ListedFile {
    fn as_url(&self) -> &Url {
        self.url()
    }

    fn encoded_location(&self) -> &str {
        match &self.location {
            ListedLocation::Url(url) => url.as_str(),
            ListedLocation::Relative { filename, .. } => filename,
        }
    }

    fn log_path_parts(&self) -> Option<(Range<usize>, bool, bool)> {
        match &self.location {
            ListedLocation::Url(url) => url.log_path_parts(),
            ListedLocation::Relative {
                directory,
                filename,
                ..
            } => Some((0..filename.len(), directory.in_log, directory.in_staged)),
        }
    }

    fn estimated_path_heap_size(&self) -> usize {
        match &self.location {
            ListedLocation::Url(url) => url.as_str().len(),
            ListedLocation::Relative {
                directory,
                filename,
                url,
            } => {
                let shared = std::mem::size_of::<ListingDirectory>()
                    + directory.url.as_str().len()
                    + directory.decoded_path.len();
                filename.len()
                    + url.get().map_or(0, |url| url.as_str().len())
                    + shared / Arc::strong_count(directory)
            }
        }
    }
}

/// An exclusive path bound with a cached comparison for a shared listing directory.
#[cfg(feature = "declarative-plans")]
pub(crate) struct ListingBound {
    path: String,
    // Retain the owner so its pointer identity cannot be recycled while cached.
    directory: Option<(Arc<ListingDirectory>, DirectoryBound)>,
}

#[cfg(feature = "declarative-plans")]
#[derive(Clone, Copy)]
enum DirectoryBound {
    Filename(usize),
    EveryFile,
    NoFiles,
}

#[cfg(feature = "declarative-plans")]
impl ListingBound {
    /// Takes an already-decoded exclusive path bound.
    pub(crate) fn new(path: String) -> Self {
        Self {
            path,
            directory: None,
        }
    }

    /// Compares a file without rescanning an unchanged shared directory prefix.
    pub(crate) fn contains(&mut self, file: &ListedFile) -> bool {
        let ListedLocation::Relative {
            directory,
            filename,
            ..
        } = &file.location
        else {
            return file.is_before(&self.path);
        };
        let bound = match &self.directory {
            Some((cached, bound)) if Arc::ptr_eq(cached, directory) => *bound,
            _ => {
                let bound = if self.path.starts_with(directory.decoded_path.as_str()) {
                    DirectoryBound::Filename(directory.decoded_path.len())
                } else if directory.decoded_path < self.path {
                    DirectoryBound::EveryFile
                } else {
                    DirectoryBound::NoFiles
                };
                self.directory = Some((directory.clone(), bound));
                bound
            }
        };
        match bound {
            DirectoryBound::Filename(offset) => filename.as_ref() < &self.path[offset..],
            DirectoryBound::EveryFile => true,
            DirectoryBound::NoFiles => false,
        }
    }
}

fn log_directory_kind(mut path_segments: std::str::Split<'_, char>) -> (bool, bool) {
    match path_segments.next_back() {
        Some("_staged_commits") => (
            false,
            path_segments.next_back() == Some(DELTA_LOG_DIR)
                && !path_segments.any(|p| p == DELTA_LOG_DIR),
        ),
        Some(DELTA_LOG_DIR) => (!path_segments.any(|p| p == DELTA_LOG_DIR), false),
        _ => (false, false),
    }
}

impl<Location: AsUrl> ParsedLogPath<Location> {
    /// The encoded filename, excluding any query or fragment.
    #[internal_api]
    pub(crate) fn filename(&self) -> &str {
        &self.location.encoded_location()[self.filename_range.clone()]
    }

    /// The encoded filename extension.
    #[internal_api]
    pub(crate) fn extension(&self) -> &str {
        &self.location.encoded_location()[self.extension_start..self.filename_range.end]
    }

    /// Estimated heap size in bytes, best-effort estimate.
    ///
    /// Shared directory allocations are apportioned across their owners. URL string capacity
    /// slack is not counted, and estimating a compact entry does not resolve its URL.
    pub(crate) fn estimated_heap_size_bytes(&self) -> usize {
        self.location.estimated_path_heap_size()
    }

    /// Returns a log path for `location`, or `None` if it does not match the log path grammar.
    #[internal_api]
    pub(crate) fn parse(location: Location) -> Option<ParsedLogPath<Location>> {
        let (filename_range, in_delta_log_dir, in_staged_commits_dir) =
            location.log_path_parts()?;
        let filename = &location.encoded_location()[filename_range.clone()];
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
        let extension = split.next_back()?;
        let components = (split.next(), split.next(), split.next(), split.next());

        // Parse the file type, based on the number of remaining parts
        let file_type = match (components, extension) {
            ((None, None, None, None), "json") if in_delta_log_dir => LogPathFileType::Commit,
            ((Some(uuid), None, None, None), "json") if in_staged_commits_dir => {
                if uuid.len() == UUID_PART_LEN {
                    LogPathFileType::StagedCommit
                } else {
                    LogPathFileType::Unknown
                }
            }
            ((None, None, None, None), "crc") if in_delta_log_dir => LogPathFileType::Crc,
            ((Some("checkpoint"), None, None, None), "parquet") if in_delta_log_dir => {
                LogPathFileType::ClassicCheckpoint
            }
            ((Some("checkpoint"), Some(uuid), None, None), "json" | "parquet")
                if in_delta_log_dir =>
            {
                if uuid.len() != UUID_PART_LEN {
                    return None;
                }
                LogPathFileType::UuidCheckpoint
            }
            ((Some(hi), Some("compacted"), None, None), "json") if in_delta_log_dir => {
                let hi = parse_numeric_path_part(hi, VERSION_LEN)?;
                LogPathFileType::CompactedCommit { hi }
            }
            ((Some("checkpoint"), Some(part_num), Some(num_parts), None), "parquet")
                if in_delta_log_dir =>
            {
                let part_num = parse_numeric_path_part(part_num, MULTIPART_PART_LEN)?;
                let num_parts = parse_numeric_path_part(num_parts, MULTIPART_PART_LEN)?;
                if !(0 < part_num && part_num <= num_parts) {
                    return None;
                }
                LogPathFileType::MultiPartCheckpoint {
                    part_num,
                    num_parts,
                }
            }
            _ => LogPathFileType::Unknown,
        };
        let extension_start = filename_range.end - extension.len();
        Some(ParsedLogPath {
            location,
            filename_range,
            extension_start,
            version,
            file_type,
        })
    }

    /// Parse a location into a commit path (published or staged), returning an error if invalid or
    /// not a commit.
    pub(crate) fn parse_commit_location(location: Location) -> KernelResult<Self> {
        let url = location.as_url().to_string();
        let parsed = Self::parse(location).ok_or_else(|| KernelError::invalid_log_path(&url))?;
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
        self.extension() == "json"
    }
}

impl ParsedLogPath {
    /// Parses file metadata, retaining a compact listing location when available.
    #[internal_api]
    pub(crate) fn new(location: impl Into<ListedFile>) -> Option<Self> {
        Self::parse(location.into())
    }

    /// Parses a published or staged commit, rejecting all other log file types.
    pub(crate) fn parse_commit(location: impl Into<ListedFile>) -> KernelResult<Self> {
        Self::parse_commit_location(location.into())
    }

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
        let mut visitor = LastManifestCommitVisitor::default();
        visitor.visit_rows_of(actions.as_ref())?;
        if let Some(last_manifest_commit) = &visitor.last_manifest_commit {
            last_manifest_commit.ensure_at_or_before(self.version)?;
        }
        Ok((in_commit_timestamp, visitor.last_manifest_commit))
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
        let mut actions = engine.json_handler().read_json_files(
            slice::from_ref(&self.location.to_file_meta()),
            schema,
            None,
        )?;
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
        Self::parse(location).ok_or_else(|| {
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

/// A checkpoint sidecar is a uniquely-named parquet file: `{unique}.parquet` where `unique` is
/// some unique string such as a UUID. We use `<version>.checkpoint.<uuid>.parquet` here.
///
/// Sidecar paths should be URI-encoded. All characters in the filename here are Unreserved
/// Characters, so we can just retain them. Ref: <https://www.ietf.org/rfc/rfc2396.txt>
pub(crate) fn new_sidecar(table_root: &Url, version: Version) -> KernelResult<(String, Url)> {
    let filename = format!("{version:020}.checkpoint.{}.parquet", Uuid::new_v4());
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

    /// Create a new commit path (absolute path) for the given version.
    pub(crate) fn new_commit_path(&self, version: Version) -> KernelResult<ParsedLogPath<Url>> {
        let filename = published_commit_file_name(version);
        let path = self.log_root().join(&filename)?;
        ParsedLogPath::parse(path).ok_or_else(|| {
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
        ParsedLogPath::parse(path).ok_or_else(|| {
            KernelError::internal_error(format!("Attempted to create an invalid path: {filename}"))
        })
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::path::PathBuf;
    use std::sync::Arc;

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

    impl ParsedLogPath {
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
    fn compact_listing_preserves_log_grammar_and_file_metadata(
        #[values(
            "file:///tmp/table/_delta_log/",
            "file:/tmp/table/_delta_log/",
            "file:///C:/table/_delta_log/",
            "s3://bucket/",
            "s3://bucket/a//_delta_log/",
            "s3://bucket/a%20b/caf%C3%A9/_delta_log/",
            "s3://bucket/table/_delta_log/_staged_commits/",
            "s3://bucket/_delta_log/table/_delta_log/",
            "s3://bucket/_delta_log/table/_delta_log/_staged_commits/",
            "s3://bucket/table/not_delta_log/"
        )]
        prefix: &str,
        #[values(
            "00000000000000000010.json",
            "00000000000000000010.crc",
            "00000000000000000010.checkpoint.parquet",
            "00000000000000000010.checkpoint.3a0d65cd-4056-49b8-937b-95f9e3ee90e5.json",
            "00000000000000000010.checkpoint.0000000001.0000000002.parquet",
            "00000000000000000010.checkpoint.0000000000.0000000002.parquet",
            "00000000000000000010.00000000000000000015.compacted.json",
            "00000000000000000010.3a0d65cd-4056-49b8-937b-95f9e3ee90e5.json",
            "00000000000000000010.a.b.c.d.e",
            "00000000000000000010.",
            "18446744073709551615.json",
            "18446744073709551616.json",
            "_last_checkpoint"
        )]
        filename: &str,
    ) {
        let directory = ListingDirectory::new(prefix).unwrap();
        let compact = directory.file(filename, -1, 123).unwrap();
        let expected = FileMeta::new(Url::parse(&format!("{prefix}{filename}")).unwrap(), -1, 123);
        let parsed = ParsedLogPath::new(compact.clone());
        assert_eq!(parsed, ParsedLogPath::new(expected.clone()));
        if let Some(parsed) = &parsed {
            assert_eq!(parsed.filename(), filename);
            let moved = Box::new(parsed.clone());
            assert_eq!(moved.filename(), filename);
            assert_eq!(moved.extension(), filename.rsplit('.').next().unwrap());
            assert!(moved.estimated_heap_size_bytes() > 0);
        }
        // Classification and filename access must leave the shared path unexpanded.
        let ListedLocation::Relative { url, .. } = &compact.location else {
            panic!("expected a compact path");
        };
        assert!(url.get().is_none());
        assert_eq!(
            compact.clone().into_url_string(),
            expected.location.as_str()
        );
        let (prefix, suffix) = compact.url_text_parts();
        assert_eq!(format!("{prefix}{suffix}"), expected.location.as_str());
        assert_eq!(compact.url_text(), expected.location.as_str());
        assert!(url.get().is_none());
        assert_eq!(compact.to_file_meta(), expected);
        // Returning an owned read request must not retain another complete URL in the listing.
        assert!(url.get().is_none());
        assert_eq!(compact.url(), &expected.location);
        assert!(url.get().is_some());
        assert_eq!(compact.to_file_meta(), expected);
        assert_eq!(compact.url_text(), expected.location.as_str());
        assert_eq!(
            compact.clone().into_url_string(),
            expected.location.as_str()
        );
        assert_eq!(FileMeta::from(compact.clone()), expected);
        assert_eq!(compact, ListedFile::from(expected));
    }

    #[rstest::rstest]
    fn compact_listing_rejects_segments_that_need_url_resolution(
        #[values(
            "",
            ".",
            "..",
            "a/b",
            "a\\b",
            "a%20b",
            "a?b",
            "a#b",
            "a b",
            "caf\u{e9}"
        )]
        filename: &str,
    ) {
        let directory = ListingDirectory::new("s3://bucket/_delta_log/").unwrap();
        assert!(directory.file(filename, 0, 0).is_none());
    }

    #[rstest::rstest]
    fn compact_listing_rejects_noncanonical_directory_prefixes(
        #[values(
            "not-an-absolute-url/",
            "urn:example:/",
            "s3://bucket/_delta_log",
            "s3://bucket/_delta_log/?q=/",
            "s3://bucket/_delta_log/#fragment/",
            "https://EXAMPLE.org/_delta_log/",
            "s3://bucket/a/../_delta_log/"
        )]
        prefix: &str,
    ) {
        assert!(ListingDirectory::new(prefix).is_none());
    }

    #[rstest::rstest]
    fn compact_listing_bound_uses_the_same_decoded_path_order_as_file_metadata(
        #[values("file:///tmp/a%20b/_delta_log/", "s3://bucket/caf%C3%A9/_delta_log/")]
        prefix: &str,
        #[values("00000000000000000009.json", "00000000000000000010.json", ":")] end: &str,
    ) {
        let directory = ListingDirectory::new(prefix).unwrap();
        let compact = directory.file("00000000000000000010.json", 4, 8).unwrap();
        let bound = directory.url.join(end).unwrap();
        let decoded = crate::path_encoding::uri_decode_path(bound.path()).unwrap();
        assert_eq!(
            compact.is_before(&decoded),
            crate::keep_listing(&Ok(compact.to_file_meta()), Some(&bound))
        );
    }

    #[cfg(feature = "declarative-plans")]
    #[rstest::rstest]
    fn cached_listing_bound_matches_decoded_paths_across_directories_and_legacy_entries(
        #[values(
            "file:///tmp/table/_delta_log/00000000000000000002.json",
            "file:///tmp/table/_delta_log/",
            "file:///tmp/table",
            "file:///tmp/tabld/_delta_log/x",
            "file:///tmp/tablf",
            "file:///tmp/table/_delta_log0/x",
            "file:///tmp/a%20b/_delta_log/00000000000000000002.json",
            "file:///tmp/z/_delta_log/00000000000000000002.json"
        )]
        end: &str,
    ) {
        let prefix = "file:///tmp/table/_delta_log/";
        let directory = ListingDirectory::new(prefix).unwrap();
        let other = ListingDirectory::new("file:///tmp/a%20b/_delta_log/").unwrap();
        let same_path_new_owner = ListingDirectory::new(prefix).unwrap();
        let first = "00000000000000000001.json";
        let second = "00000000000000000002.json";
        let entries = [
            directory.file(first, 1, 2).unwrap(),
            directory.file(second, 1, 2).unwrap(),
            FileMeta::new(
                Url::parse("file:///tmp/table/_delta_log/%300000000000000000002.json").unwrap(),
                1,
                2,
            )
            .into(),
            other.file(first, 1, 2).unwrap(),
            other.file(second, 1, 2).unwrap(),
            directory.file(first, 1, 2).unwrap(),
            same_path_new_owner.file(second, 1, 2).unwrap(),
        ];
        let end_url = Url::parse(end).unwrap();
        let mut bound = ListingBound::new(
            crate::path_encoding::uri_decode_path(end_url.path())
                .unwrap()
                .into_owned(),
        );
        for file in entries {
            let actual = bound.contains(&file);
            assert_eq!(
                actual,
                crate::keep_listing(&Ok(file.to_file_meta()), Some(&end_url))
            );
        }
    }

    #[rstest::rstest]
    #[case::zero("00000000000000000000", Some(0))]
    #[case::small("00000000000000000017", Some(17))]
    #[case::tail("00000000000000000999", Some(999))]
    #[case::maximum("18446744073709551615", Some(Version::MAX))]
    #[case::overflow("18446744073709551616", None)]
    #[case::short("0000000000000000017", None)]
    #[case::long("000000000000000000017", None)]
    #[case::signed("+0000000000000000017", None)]
    #[case::signed_after_padding("000000000000000000+1", None)]
    #[case::negative_after_padding("000000000000000000-1", None)]
    #[case::unicode_after_padding("000000000000000000é", None)]
    #[case::unicode_in_tail("000000000000000001é", None)]
    fn parse_padded_version(#[case] value: &str, #[case] expected: Option<Version>) {
        assert_eq!(parse_numeric_path_part(value, VERSION_LEN), expected);
    }

    #[rstest::rstest]
    #[case::zero("0000000000", Some(0))]
    #[case::small("0000000001", Some(1))]
    #[case::maximum("4294967295", Some(u32::MAX))]
    #[case::overflow("4294967296", None)]
    #[case::short("000000001", None)]
    #[case::long("00000000001", None)]
    #[case::signed("+000000001", None)]
    #[case::signed_after_padding("00000000+1", None)]
    fn parse_padded_checkpoint_part(#[case] value: &str, #[case] expected: Option<u32>) {
        assert_eq!(parse_numeric_path_part(value, MULTIPART_PART_LEN), expected);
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
            ParsedLogPath::parse(log_path).is_none(),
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
        let parsed = ParsedLogPath::parse(log_path)
            .unwrap_or_else(|| panic!("{relative_path} should parse to a known log path"));
        // Stored filename is the last path segment; only staged-commit cases include a parent dir.
        assert_eq!(
            parsed.filename(),
            relative_path
                .strip_prefix("_staged_commits/")
                .unwrap_or(relative_path)
        );
        assert_eq!(parsed.version, 10);
        assert_eq!(parsed.file_type, expected_file_type);
    }

    #[rstest::rstest]
    #[case::query_and_fragment(
        "https://example.org/a%20b/_delta_log/00000000000000000010.json?x=dot.ext#suffix",
        "00000000000000000010.json",
        "json"
    )]
    #[case::checkpoint(
        "file:///tmp/_delta_log/00000000000000000010.checkpoint.parquet#suffix",
        "00000000000000000010.checkpoint.parquet",
        "parquet"
    )]
    #[case::encoded_names(
        "s3://bucket/caf%C3%A9/_delta_log/00000000000000000010.caf%C3%A9?x=y",
        "00000000000000000010.caf%C3%A9",
        "caf%C3%A9"
    )]
    #[case::empty_extension(
        "https://example.org/_delta_log/00000000000000000010.?x=.json",
        "00000000000000000010.",
        ""
    )]
    #[case::extra_components(
        "s3://bucket/_delta_log/00000000000000000010.a.b.c.d.e?x=.parquet",
        "00000000000000000010.a.b.c.d.e",
        "e"
    )]
    fn log_names_remain_valid_after_clone_and_move(
        #[case] url: &str,
        #[case] filename: &str,
        #[case] extension: &str,
    ) {
        let original = ParsedLogPath::parse(Url::parse(url).unwrap()).unwrap();
        let mut retained = vec![original.clone()];
        drop(original);
        let parsed = retained.pop().unwrap();
        assert_eq!(parsed.filename(), filename);
        assert_eq!(parsed.extension(), extension);
        assert_eq!(parsed.version, 10);
        assert_eq!(parsed.location, Url::parse(url).unwrap());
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
        assert_eq!(log_path.extension(), "json");
        assert_eq!(log_path.file_type, LogPathFileType::Commit);
        assert_eq!(log_path.filename(), filename);
        assert_eq!(log_path, log_root_path);
    }

    #[test]
    fn test_new_uuid_parquet_checkpoint() {
        let table_root_dir = table_root_dir_url();
        let log_path = ParsedLogPath::new_uuid_parquet_checkpoint(&table_root_dir, 10).unwrap();

        assert_eq!(log_path.version, 10);
        assert!(log_path.is_checkpoint());
        assert_eq!(log_path.extension(), "parquet");
        assert!(
            matches!(log_path.file_type, LogPathFileType::UuidCheckpoint),
            "Expected UuidCheckpoint file type"
        );

        let filename = log_path.filename().to_owned();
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
        assert_eq!(log_path.extension(), "parquet");
        assert!(matches!(
            log_path.file_type,
            LogPathFileType::ClassicCheckpoint
        ));
        assert_eq!(
            log_path.filename(),
            "00000000000000000010.checkpoint.parquet"
        );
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
        |path: &ParsedLogPath, engine: &dyn Engine| {
            path.read_in_commit_timestamp(engine).map(|_| ())
        }
    )]
    #[cfg_attr(
        feature = "adaptive-metadata-in-dev",
        case::last_manifest_commit(
            |path: &ParsedLogPath, engine: &dyn Engine| {
                path.read_ict_and_last_manifest_commit(engine).map(|_| ())
            }
        )
    )]
    fn test_read_commit_file_method_on_non_commit_file_fails(
        #[case] read: fn(&ParsedLogPath, &dyn Engine) -> KernelResult<()>,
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

    /// Verifies `new_sidecar` builds a `<version:020>.checkpoint.<uuid>.parquet` filename
    /// under `<table_root>/_delta_log/_sidecars/`.
    #[rstest::rstest]
    #[case::version_zero(0)]
    #[case::small_version(7)]
    #[case::large_version(1_234_567_890)]
    fn test_new_sidecar_path(#[case] version: Version) {
        let table_root = Url::parse("memory:///table/").unwrap();
        let (filename, url) = new_sidecar(&table_root, version).unwrap();

        // Filename: `<version:020>.checkpoint.<uuid>.parquet`
        let prefix = format!("{version:020}.checkpoint.");
        assert!(
            filename.starts_with(&prefix) && filename.ends_with(".parquet"),
            "unexpected filename: {filename}"
        );
        // The middle segment must be a valid UUID.
        let uuid_part = filename
            .strip_prefix(&prefix)
            .and_then(|s| s.strip_suffix(".parquet"))
            .unwrap();
        Uuid::parse_str(uuid_part).expect("middle segment must be a valid UUID");

        // URL: `<table_root>/_delta_log/_sidecars/<filename>`
        let expected = table_root
            .join("_delta_log/_sidecars/")
            .unwrap()
            .join(&filename)
            .unwrap();
        assert_eq!(url, expected);
    }
}
