//! Public descriptions of Delta log files: [`LogFile`] and [`LogFileSet`].
//!
//! These types let a connector and kernel exchange the files of a table's log without a
//! [`Snapshot`](crate::Snapshot). A file's size is optional: a connector that discovers a commit by
//! name, without listing, may not know it. Kernel never hands such a file to an engine handler as a
//! [`FileMeta`], whose size is mandatory; see [`JsonHandler::read_json_log_files`].
//!
//! [`JsonHandler::read_json_log_files`]: crate::JsonHandler::read_json_log_files

use url::Url;

use crate::checkpoint::SelectedCheckpointType;
use crate::path::{LogPathFileType, ParsedLogPath};
use crate::utils::require;
use crate::{FileMeta, FileSize, KernelError, KernelResult, Version};

/// The role of a [`LogFile`] in a table's log, as its name and location determine it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LogFileKind {
    /// A published commit, `_delta_log/<version>.json`.
    Commit,
    /// One part of a multi-part checkpoint, `<version>.checkpoint.<part>.<num_parts>.parquet`.
    /// `part` counts from 1.
    CheckpointPart {
        /// This part's number, from 1 to `num_parts`.
        part: u32,
        /// How many parts the checkpoint has.
        num_parts: u32,
    },
    /// A classic-named single-file checkpoint, `<version>.checkpoint.parquet`. Its contents may
    /// follow either the V1 or the V2 checkpoint spec.
    ClassicCheckpoint,
    /// A UUID-named checkpoint, `<version>.checkpoint.<uuid>.{json,parquet}`, which always follows
    /// the V2 checkpoint spec.
    V2Checkpoint,
    /// A checkpoint sidecar in `_delta_log/_sidecars/`. Its version is that of the checkpoint that
    /// references it.
    Sidecar,
    /// A version checksum file, `<version>.crc`.
    Crc,
}

impl LogFileKind {
    /// Whether this file is all or part of a checkpoint (sidecars excluded).
    pub fn is_checkpoint(&self) -> bool {
        matches!(
            self,
            Self::CheckpointPart { .. } | Self::ClassicCheckpoint | Self::V2Checkpoint
        )
    }
}

/// One file of a Delta table's log: its location, role, version, and size when known.
///
/// Construct one from a location with [`LogFile::try_new`], which derives the role and version from
/// the file name, or from a listed [`FileMeta`] with [`LogFile::from_file_meta`]. Sidecars carry no
/// version in their names; construct them with [`LogFile::sidecar`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct LogFile {
    location: Url,
    kind: LogFileKind,
    version: Version,
    size: Option<FileSize>,
    last_modified: Option<i64>,
}

impl LogFile {
    /// Creates a log file from its location, deriving its role and version from the file name.
    ///
    /// `size` is the file's length in bytes, or `None` when the caller does not know it. Performs
    /// no I/O.
    ///
    /// # Errors
    ///
    /// Returns [`KernelError::InvalidLogPath`] if `location` is not a commit, checkpoint, or CRC
    /// file directly inside a `_delta_log/` directory. Staged commits, log compaction files, and
    /// sidecars (see [`LogFile::sidecar`]) are not accepted.
    pub fn try_new(location: Url, size: Option<FileSize>) -> KernelResult<Self> {
        let parsed = ParsedLogPath::new(location.clone())
            .ok_or_else(|| KernelError::invalid_log_path(&location))?;
        let kind = match parsed.file_type {
            LogPathFileType::Commit => LogFileKind::Commit,
            LogPathFileType::ClassicCheckpoint => LogFileKind::ClassicCheckpoint,
            LogPathFileType::UuidCheckpoint => LogFileKind::V2Checkpoint,
            LogPathFileType::MultiPartCheckpoint {
                part_num,
                num_parts,
            } => LogFileKind::CheckpointPart {
                part: part_num,
                num_parts,
            },
            LogPathFileType::Crc => LogFileKind::Crc,
            LogPathFileType::StagedCommit
            | LogPathFileType::CompactedCommit { .. }
            | LogPathFileType::Unknown => {
                return Err(KernelError::invalid_log_path(format!(
                    "{location} is not a commit, checkpoint, or checksum file"
                )));
            }
        };
        Ok(Self {
            location,
            kind,
            version: parsed.version,
            size,
            last_modified: None,
        })
    }

    /// Creates a log file from a listed or probed [`FileMeta`], keeping its size and modification
    /// time.
    ///
    /// # Errors
    ///
    /// As [`LogFile::try_new`].
    pub fn from_file_meta(file: FileMeta) -> KernelResult<Self> {
        Ok(Self::try_new(file.location, Some(file.size))?.with_last_modified(file.last_modified))
    }

    /// Creates a sidecar file referenced by the checkpoint at `checkpoint_version`.
    ///
    /// # Errors
    ///
    /// Returns [`KernelError::InvalidLogPath`] if `location` is not a file directly inside a
    /// `_delta_log/_sidecars/` directory.
    pub fn sidecar(
        location: Url,
        checkpoint_version: Version,
        size: Option<FileSize>,
    ) -> KernelResult<Self> {
        let in_sidecars_dir = location.path_segments().is_some_and(|segments| {
            let mut segments = segments.rev();
            segments.next().is_some_and(|name| !name.is_empty())
                && segments.next() == Some("_sidecars")
                && segments.next() == Some("_delta_log")
        });
        require!(
            in_sidecars_dir,
            KernelError::invalid_log_path(format!("{location} is not a checkpoint sidecar"))
        );
        Ok(Self {
            location,
            kind: LogFileKind::Sidecar,
            version: checkpoint_version,
            size,
            last_modified: None,
        })
    }

    /// Records the file's modification time, in milliseconds since the Unix epoch.
    pub fn with_last_modified(mut self, last_modified: i64) -> Self {
        self.last_modified = Some(last_modified);
        self
    }

    /// Returns the file's location.
    pub fn location(&self) -> &Url {
        &self.location
    }

    /// Returns the file's role in the log.
    pub fn kind(&self) -> LogFileKind {
        self.kind
    }

    /// Returns the table version the file belongs to.
    pub fn version(&self) -> Version {
        self.version
    }

    /// Returns the file's size in bytes, or `None` when it is not known.
    pub fn size(&self) -> Option<FileSize> {
        self.size
    }

    /// Returns the file's modification time in milliseconds since the Unix epoch, when known.
    pub fn last_modified(&self) -> Option<i64> {
        self.last_modified
    }

    /// Returns the file as a [`FileMeta`] for an engine handler, or `None` when its size is
    /// unknown. An unknown modification time becomes 0.
    pub fn to_file_meta(&self) -> Option<FileMeta> {
        Some(FileMeta {
            location: self.location.clone(),
            last_modified: self.last_modified.unwrap_or(0),
            size: self.size?,
        })
    }
}

/// The files that describe a table's state at one version: an optional complete checkpoint and
/// the contiguous commits after it.
///
/// [`LogFileSet::try_new`] checks the set's shape from the file names alone: the checkpoint parts
/// form one complete checkpoint, and the commits ascend without gaps from the version after it.
/// It does not check that the files exist or that they belong to one table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogFileSet {
    checkpoint_parts: Vec<LogFile>,
    checkpoint_type: Option<SelectedCheckpointType>,
    commits: Vec<LogFile>,
}

impl LogFileSet {
    /// Creates a file set from the parts of one checkpoint (empty for none) and the commits after
    /// it, in any order.
    ///
    /// The checkpoint's spec is set from its naming where the naming decides it: V2 for a
    /// UUID-named checkpoint, V1 for a multi-part one. A classic-named checkpoint may follow either
    /// spec; record it with [`LogFileSet::with_checkpoint_type`] when known.
    ///
    /// # Errors
    ///
    /// Returns [`KernelError::InvalidLogPath`] if a checkpoint part is not a checkpoint file, the
    /// parts span more than one version or do not form one complete checkpoint, a commit is not a
    /// commit file, a commit version repeats, or a commit is at or below the checkpoint version.
    /// Returns [`KernelError::MissingVersion`] naming the first missing version if the commits are
    /// not contiguous, or if, after a checkpoint, they do not start at the version after it.
    pub fn try_new(
        mut checkpoint_parts: Vec<LogFile>,
        mut commits: Vec<LogFile>,
    ) -> KernelResult<Self> {
        checkpoint_parts.sort_by_key(|part| match part.kind {
            LogFileKind::CheckpointPart { part, .. } => part,
            _ => 0,
        });
        let checkpoint_type = validate_checkpoint_parts(&checkpoint_parts)?;
        let checkpoint_version = checkpoint_parts.first().map(LogFile::version);

        commits.sort_by_key(LogFile::version);
        if let Some(commit) = commits.iter().find(|c| c.kind != LogFileKind::Commit) {
            return Err(KernelError::invalid_log_path(format!(
                "{} is not a commit file",
                commit.location
            )));
        }
        if let (Some(checkpoint), Some(first)) = (checkpoint_version, commits.first()) {
            require!(
                first.version > checkpoint,
                KernelError::invalid_log_path(format!(
                    "commit {} is not after checkpoint version {checkpoint}",
                    first.location
                ))
            );
            require!(
                first.version == checkpoint + 1,
                KernelError::MissingVersion(checkpoint + 1)
            );
        }
        if let Some(pair) = commits
            .windows(2)
            .find(|pair| pair[0].version.checked_add(1) != Some(pair[1].version))
        {
            return Err(match pair[0].version.checked_add(1) {
                Some(missing) if missing < pair[1].version => KernelError::MissingVersion(missing),
                _ => KernelError::invalid_log_path(format!(
                    "commit version {} appears more than once",
                    pair[1].version
                )),
            });
        }
        Ok(Self {
            checkpoint_parts,
            checkpoint_type,
            commits,
        })
    }

    /// Records the checkpoint's spec, for a classic-named checkpoint whose contents decide it.
    ///
    /// Has no effect on a set without a checkpoint.
    pub fn with_checkpoint_type(mut self, checkpoint_type: SelectedCheckpointType) -> Self {
        if !self.checkpoint_parts.is_empty() {
            self.checkpoint_type = Some(checkpoint_type);
        }
        self
    }

    /// Returns the checkpoint's parts in part order, or an empty slice when there is none.
    pub fn checkpoint_parts(&self) -> &[LogFile] {
        &self.checkpoint_parts
    }

    /// Returns the checkpoint's version, if the set has a checkpoint.
    pub fn checkpoint_version(&self) -> Option<Version> {
        self.checkpoint_parts.first().map(LogFile::version)
    }

    /// Returns the checkpoint's spec when its naming or the caller decided it.
    pub fn checkpoint_type(&self) -> Option<SelectedCheckpointType> {
        self.checkpoint_type
    }

    /// Returns the commits after the checkpoint, in ascending version order.
    pub fn commits(&self) -> &[LogFile] {
        &self.commits
    }

    /// Returns the version the set describes: its last commit's, else its checkpoint's. `None`
    /// for an empty set.
    pub fn version(&self) -> Option<Version> {
        self.commits
            .last()
            .map(LogFile::version)
            .or_else(|| self.checkpoint_version())
    }
}

/// Checks that `parts` (sorted by part number) form one complete checkpoint, returning the spec
/// its naming decides.
fn validate_checkpoint_parts(parts: &[LogFile]) -> KernelResult<Option<SelectedCheckpointType>> {
    let Some(first) = parts.first() else {
        return Ok(None);
    };
    if let Some(part) = parts.iter().find(|part| !part.kind.is_checkpoint()) {
        return Err(KernelError::invalid_log_path(format!(
            "{} is not a checkpoint file",
            part.location
        )));
    }
    require!(
        parts.iter().all(|part| part.version == first.version),
        KernelError::invalid_log_path(format!(
            "checkpoint parts span more than one version, starting at {}",
            first.version
        ))
    );
    let incomplete = || {
        KernelError::invalid_log_path(format!(
            "the checkpoint parts at version {} do not form one complete checkpoint",
            first.version
        ))
    };
    match first.kind {
        LogFileKind::CheckpointPart { num_parts, .. } => {
            let complete = parts.len() == num_parts as usize
                && parts.iter().zip(1..).all(|(part, expected)| {
                    part.kind
                        == LogFileKind::CheckpointPart {
                            part: expected,
                            num_parts,
                        }
                });
            require!(complete, incomplete());
            Ok(Some(SelectedCheckpointType::V1))
        }
        LogFileKind::V2Checkpoint => {
            require!(parts.len() == 1, incomplete());
            Ok(Some(SelectedCheckpointType::V2))
        }
        _ => {
            require!(parts.len() == 1, incomplete());
            Ok(None)
        }
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    const LOG: &str = "s3://bucket/table/_delta_log/";
    const UUID: &str = "3a0d65cd-4a56-49a8-937b-95f9e3ee90e5";

    fn url(name: &str) -> Url {
        Url::parse(LOG).unwrap().join(name).unwrap()
    }

    fn file(name: &str) -> LogFile {
        LogFile::try_new(url(name), Some(10)).unwrap()
    }

    fn commit(version: Version) -> LogFile {
        file(&format!("{version:020}.json"))
    }

    #[rstest]
    #[case::commit("00000000000000000007.json", LogFileKind::Commit)]
    #[case::classic(
        "00000000000000000007.checkpoint.parquet",
        LogFileKind::ClassicCheckpoint
    )]
    #[case::v2_parquet(
        &format!("00000000000000000007.checkpoint.{UUID}.parquet"),
        LogFileKind::V2Checkpoint
    )]
    #[case::v2_json(&format!("00000000000000000007.checkpoint.{UUID}.json"), LogFileKind::V2Checkpoint)]
    #[case::part(
        "00000000000000000007.checkpoint.0000000002.0000000003.parquet",
        LogFileKind::CheckpointPart { part: 2, num_parts: 3 }
    )]
    #[case::crc("00000000000000000007.crc", LogFileKind::Crc)]
    fn try_new_derives_kind_and_version(#[case] name: &str, #[case] kind: LogFileKind) {
        let log_file = LogFile::try_new(url(name), None).unwrap();
        assert_eq!(log_file.kind(), kind);
        assert_eq!(log_file.version(), 7);
        assert_eq!(log_file.size(), None);
        assert_eq!(log_file.to_file_meta(), None);
    }

    #[rstest]
    #[case::staged(&format!("_staged_commits/00000000000000000007.{UUID}.json"))]
    #[case::compaction("00000000000000000001.00000000000000000007.compacted.json")]
    #[case::unknown("00000000000000000007.foo")]
    #[case::not_versioned("_last_checkpoint")]
    #[case::sidecar(&format!("_sidecars/{UUID}.parquet"))]
    fn try_new_rejects_other_files(#[case] name: &str) {
        let result = LogFile::try_new(url(name), Some(1));
        assert!(
            matches!(result, Err(KernelError::InvalidLogPath(_))),
            "{result:?}"
        );
    }

    #[test]
    fn file_meta_round_trips_when_size_is_known() {
        let meta = FileMeta::new(url("00000000000000000003.json"), 1234, 56);
        let log_file = LogFile::from_file_meta(meta.clone()).unwrap();
        assert_eq!(log_file.size(), Some(56));
        assert_eq!(log_file.last_modified(), Some(1234));
        assert_eq!(log_file.to_file_meta(), Some(meta));
    }

    #[rstest]
    #[case::valid(&format!("_sidecars/{UUID}.parquet"), true)]
    #[case::nested(&format!("_sidecars/x/{UUID}.parquet"), false)]
    #[case::log_dir(&format!("{UUID}.parquet"), false)]
    fn sidecar_requires_the_sidecars_directory(#[case] name: &str, #[case] valid: bool) {
        let result = LogFile::sidecar(url(name), 5, None);
        assert_eq!(result.is_ok(), valid, "{result:?}");
        if let Ok(sidecar) = result {
            assert_eq!(sidecar.kind(), LogFileKind::Sidecar);
            assert_eq!(sidecar.version(), 5);
        }
    }

    #[test]
    fn file_set_sorts_and_reports_shape() {
        let parts = vec![
            file("00000000000000000004.checkpoint.0000000002.0000000002.parquet"),
            file("00000000000000000004.checkpoint.0000000001.0000000002.parquet"),
        ];
        let set = LogFileSet::try_new(parts, vec![commit(6), commit(5)]).unwrap();
        assert_eq!(set.checkpoint_version(), Some(4));
        assert_eq!(set.checkpoint_type(), Some(SelectedCheckpointType::V1));
        assert_eq!(
            set.checkpoint_parts()[0].kind(),
            LogFileKind::CheckpointPart {
                part: 1,
                num_parts: 2
            }
        );
        let versions: Vec<_> = set.commits().iter().map(LogFile::version).collect();
        assert_eq!(versions, [5, 6]);
        assert_eq!(set.version(), Some(6));
    }

    #[test]
    fn file_set_checkpoint_type_follows_naming_or_caller() {
        let v2 = file(&format!("00000000000000000004.checkpoint.{UUID}.parquet"));
        let set = LogFileSet::try_new(vec![v2], vec![]).unwrap();
        assert_eq!(set.checkpoint_type(), Some(SelectedCheckpointType::V2));

        let classic = file("00000000000000000004.checkpoint.parquet");
        let set = LogFileSet::try_new(vec![classic], vec![]).unwrap();
        assert_eq!(set.checkpoint_type(), None);
        let set = set.with_checkpoint_type(SelectedCheckpointType::V2);
        assert_eq!(set.checkpoint_type(), Some(SelectedCheckpointType::V2));

        let empty = LogFileSet::try_new(vec![], vec![]).unwrap();
        assert_eq!(empty.version(), None);
        assert_eq!(
            empty
                .with_checkpoint_type(SelectedCheckpointType::V2)
                .checkpoint_type(),
            None
        );
    }

    #[rstest]
    #[case::missing_part(vec!["00000000000000000004.checkpoint.0000000001.0000000002.parquet"])]
    #[case::two_classics(vec![
        "00000000000000000004.checkpoint.parquet",
        "00000000000000000005.checkpoint.parquet",
    ])]
    #[case::mixed_versions(vec![
        "00000000000000000004.checkpoint.0000000001.0000000002.parquet",
        "00000000000000000005.checkpoint.0000000002.0000000002.parquet",
    ])]
    #[case::commit_as_part(vec!["00000000000000000004.json"])]
    fn file_set_rejects_incomplete_checkpoints(#[case] names: Vec<&str>) {
        let parts = names.into_iter().map(file).collect();
        let result = LogFileSet::try_new(parts, vec![]);
        assert!(
            matches!(result, Err(KernelError::InvalidLogPath(_))),
            "{result:?}"
        );
    }

    #[test]
    fn file_set_rejects_commit_gaps() {
        let result = LogFileSet::try_new(vec![], vec![commit(0), commit(1), commit(3)]);
        assert!(
            matches!(result, Err(KernelError::MissingVersion(2))),
            "{result:?}"
        );

        let checkpoint = file("00000000000000000004.checkpoint.parquet");
        let result = LogFileSet::try_new(vec![checkpoint.clone()], vec![commit(6)]);
        assert!(
            matches!(result, Err(KernelError::MissingVersion(5))),
            "{result:?}"
        );

        let result = LogFileSet::try_new(vec![], vec![commit(1), commit(1)]);
        assert!(
            matches!(result, Err(KernelError::InvalidLogPath(_))),
            "{result:?}"
        );

        let result = LogFileSet::try_new(vec![checkpoint], vec![commit(4)]);
        assert!(
            matches!(result, Err(KernelError::InvalidLogPath(_))),
            "{result:?}"
        );
    }

    #[test]
    fn file_set_allows_commits_without_a_checkpoint_from_any_version() {
        let set = LogFileSet::try_new(vec![], vec![commit(8), commit(9)]).unwrap();
        assert_eq!(set.checkpoint_version(), None);
        assert_eq!(set.version(), Some(9));
    }
}
