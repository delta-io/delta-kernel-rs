//! Validated ranges of accepted commits and their log file locations.

use url::Url;

use crate::log_segment::validate_complete_commit_range;
use crate::path::{LogRoot, ParsedLogPath};
use crate::{KernelError, KernelResult, LogPath, Version};

/// Accepted commit files covering an inclusive version range without gaps.
///
/// Construct this value with [`Self::try_new`] after discovering published and catalog-ratified
/// commits. Construction checks file locations, ordering, and coverage of the observed end version
/// without reading commit actions. Include staged commits only when the catalog confirms they
/// were accepted. A staged file may belong to an attempt the catalog never accepted.
///
/// Descriptors are immutable and independent of the transaction and committer. Read the actions
/// separately using their published or ratified staged paths. Slice access never performs I/O.
#[derive(Debug, Clone, PartialEq)]
pub struct LogTail {
    table_root: Url,
    commits: Vec<CommitAt>,
    start_version: Version,
    end_version: Version,
}

/// A commit located by a timestamp query or a log-file listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitAt {
    /// The commit version.
    pub version: Version,
    /// Timestamp in milliseconds since the Unix epoch.
    ///
    /// Timestamp queries use the in-commit timestamp when enabled, otherwise the file modification
    /// time, which may be adjusted during history searches. Log-file discovery uses the file
    /// modification time without reading commit contents.
    pub timestamp: i64,
    /// The log file containing this commit, when supplied by the API that located it.
    ///
    /// Entries in a [`LogTail`] always have a published or catalog-ratified staged path.
    /// Timestamp-query results have no log path.
    pub log_path: Option<LogPath>,
}

impl CommitAt {
    /// Creates a commit located by its version and timestamp, without a log path.
    pub fn new(version: Version, timestamp: i64) -> Self {
        Self {
            version,
            timestamp,
            log_path: None,
        }
    }
}

impl LogTail {
    /// Validates accepted commit descriptors covering the requested inclusive version range.
    ///
    /// Entries must belong to this table and already be in ascending order. Every version in the
    /// inclusive range must have an individual published or ratified staged commit file. Missing
    /// history, duplicate versions, reversed bounds, and non-commit paths are errors.
    pub fn try_new(
        table_root: &Url,
        start_version: Version,
        end_version: Version,
        commits: Vec<CommitAt>,
    ) -> KernelResult<Self> {
        let log_root = LogRoot::new(table_root.clone())?;
        let table_root = log_root.table_root();
        if start_version > end_version {
            return Err(KernelError::invalid_log_segment(
                "Log tail ends before its start version",
            ));
        }
        let commit_files = validate_commit_paths(table_root, &commits)?;
        if let Some(first_commit) = commits
            .first()
            .filter(|commit| commit.version < start_version)
        {
            return Err(KernelError::invalid_log_segment(format!(
                "Log tail starts at version {}, expected {start_version}",
                first_commit.version,
            )));
        }
        if commits
            .last()
            .is_some_and(|commit| commit.version > end_version)
        {
            return Err(KernelError::invalid_log_segment(
                "Log tail extends beyond its observed end version",
            ));
        }
        validate_complete_commit_range(start_version, end_version, &commit_files)?;
        Ok(Self {
            table_root: table_root.clone(),
            commits,
            start_version: start_version,
            end_version,
        })
    }

    /// The first version included in this log tail.
    pub fn start_version(&self) -> Version {
        self.start_version
    }

    /// The observed end version, included in this history.
    pub fn end_version(&self) -> Version {
        self.end_version
    }

    /// Borrows the accepted commit descriptors in ascending order without performing I/O.
    pub fn commits(&self) -> &[CommitAt] {
        &self.commits
    }

    /// The table whose accepted commit descriptors were validated during construction.
    pub fn table_root(&self) -> &Url {
        &self.table_root
    }
}

impl From<LogTail> for Vec<CommitAt> {
    fn from(commits: LogTail) -> Self {
        commits.commits
    }
}

impl IntoIterator for LogTail {
    type Item = CommitAt;
    type IntoIter = std::vec::IntoIter<CommitAt>;
    fn into_iter(self) -> Self::IntoIter {
        self.commits.into_iter()
    }
}

impl<'a> IntoIterator for &'a LogTail {
    type Item = &'a CommitAt;
    type IntoIter = std::slice::Iter<'a, CommitAt>;
    fn into_iter(self) -> Self::IntoIter {
        self.commits.iter()
    }
}

fn validate_commit_paths(
    table_root: &Url,
    commits: &[CommitAt],
) -> KernelResult<Vec<ParsedLogPath>> {
    commits
        .iter()
        .map(|commit| {
            let log_path = commit.log_path.as_ref().ok_or_else(|| {
                KernelError::invalid_log_path(format!(
                    "Log tail commit at version {} has no log path",
                    commit.version,
                ))
            })?;
            let commit_path: ParsedLogPath = log_path.clone().into();
            // Reconstructing the canonical location also rejects checkpoints, paths from another
            // table, and descriptor versions that disagree with the filename.
            let expected_commit_path: ParsedLogPath = LogPath::from_commit_filename(
                table_root.clone(),
                commit.version,
                &commit_path.filename,
                commit_path.location.last_modified,
                commit_path.location.size,
            )?
            .into();
            if expected_commit_path != commit_path {
                return Err(KernelError::invalid_log_path(format!(
                    "Commit path {} does not match expected location {}",
                    commit_path.location.location, expected_commit_path.location.location,
                )));
            }
            Ok(commit_path)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::mem::discriminant;

    use rstest::rstest;
    use test_utils::assert_result_error_with_message;

    use super::*;
    use crate::FileMeta;

    #[rstest]
    #[case::valid(vec![11, 12], false, false, true)]
    #[case::empty(vec![], false, false, false)]
    #[case::wrong_start(vec![12], false, false, false)]
    #[case::gap(vec![11, 13], false, false, false)]
    #[case::duplicate(vec![11, 11], false, false, false)]
    #[case::wrong_table(vec![11], true, false, false)]
    #[case::checkpoint(vec![11], false, true, false)]
    fn validates_history_descriptors(
        #[case] versions: Vec<Version>,
        #[case] wrong_table: bool,
        #[case] checkpoint: bool,
        #[case] valid: bool,
    ) {
        // GIVEN: descriptors with valid or invalid versions, file types, and table locations.
        let root = Url::parse("memory:///table/").unwrap();
        let location_root = if wrong_table {
            Url::parse("memory:///other/").unwrap()
        } else {
            root.clone()
        };
        let suffix = if checkpoint {
            "checkpoint.parquet"
        } else {
            "json"
        };
        let commits = versions
            .into_iter()
            .map(|version| CommitAt {
                version,
                timestamp: 0,
                log_path: Some(
                    LogPath::try_new(FileMeta {
                        location: location_root
                            .join(&format!("_delta_log/{version:020}.{suffix}"))
                            .unwrap(),
                        last_modified: 0,
                        size: 0,
                    })
                    .unwrap(),
                ),
            })
            .collect::<Vec<_>>();
        let end_version = commits.last().map(|commit| commit.version).unwrap_or(11);
        // WHEN: the descriptors are checked as one winning range.
        let result = LogTail::try_new(&root, 11, end_version, commits);
        // THEN: invalid descriptors are rejected, with foreign paths classified as input errors.
        assert_eq!(result.is_ok(), valid);
        if wrong_table {
            let error = result.unwrap_err();
            assert!(matches!(
                error.without_backtrace(),
                KernelError::InvalidLogPath(_)
            ));
            assert!(error.to_string().contains(location_root.as_str()));
            assert!(error.to_string().contains(root.as_str()));
        }
    }

    #[test]
    fn rejects_descriptor_version_that_disagrees_with_its_path() {
        let root = Url::parse("memory:///table/").unwrap();
        let commits = vec![CommitAt {
            version: 11,
            timestamp: 0,
            log_path: Some(
                LogPath::from_commit_filename(root.clone(), 12, "00000000000000000012.json", 0, 0)
                    .unwrap(),
            ),
        }];
        let error = LogTail::try_new(&root, 11, 11, commits).unwrap_err();
        assert!(matches!(
            error.without_backtrace(),
            KernelError::InvalidLogPath(_)
        ));
    }

    #[test]
    fn rejects_commit_without_a_log_path() {
        let root = Url::parse("memory:///table/").unwrap();
        let commits = vec![CommitAt::new(11, 123)];
        let result = LogTail::try_new(&root, 11, 11, commits);
        assert!(matches!(
            result.as_ref().unwrap_err().without_backtrace(),
            KernelError::InvalidLogPath(_)
        ));
        assert_result_error_with_message(result, "Log tail commit at version 11 has no log path");
    }

    #[rstest]
    #[case::complete(11, 12, &[11, 12], None)]
    #[case::missing_end(11, 13, &[11, 12], Some(KernelError::MissingVersion(13)))]
    #[case::past_end(
        11, 11, &[11, 12],
        Some(KernelError::invalid_log_segment("Log tail extends beyond its observed end version"))
    )]
    #[case::before_start(
        11, 12, &[10, 11, 12],
        Some(KernelError::invalid_log_segment("Log tail starts at version 10, expected 11"))
    )]
    #[case::descending(
        11, 12, &[11, 12, 10],
        Some(KernelError::invalid_log_segment("ascending_commit_files is not sorted"))
    )]
    #[case::reversed_bounds(
        12, 11, &[12],
        Some(KernelError::invalid_log_segment("Log tail ends before its start version"))
    )]
    #[case::maximum_version(Version::MAX, Version::MAX, &[Version::MAX], None)]
    fn validates_observed_version_bounds(
        #[case] start: Version,
        #[case] end: Version,
        #[case] versions: &[Version],
        #[case] expected_error: Option<KernelError>,
    ) {
        // GIVEN: individual commit descriptors and requested inclusive version bounds.
        let root = Url::parse("memory:///table/").unwrap();
        let commits = versions
            .iter()
            .map(|version| CommitAt {
                version: *version,
                timestamp: 0,
                log_path: Some(
                    LogPath::from_commit_filename(
                        root.clone(),
                        *version,
                        &format!("{version:020}.json"),
                        0,
                        1,
                    )
                    .unwrap(),
                ),
            })
            .collect();
        // WHEN: the descriptors are validated as winning history.
        let result = LogTail::try_new(&root, start, end, commits);
        // THEN: invalid descriptors report the corresponding range or ordering error.
        if let Some(expected) = expected_error {
            assert_eq!(
                discriminant(result.as_ref().unwrap_err().without_backtrace()),
                discriminant(&expected)
            );
            assert_result_error_with_message(result, &expected.to_string());
            return;
        }
        let history = result.unwrap();
        assert_eq!(history.table_root(), &root);
        assert_eq!(history.start_version(), start);
        assert_eq!(history.end_version(), end);
        assert_eq!(
            history
                .commits()
                .iter()
                .map(|commit| commit.version)
                .collect::<Vec<_>>(),
            versions
        );
        assert_eq!(Vec::from(history).len(), versions.len());
    }
}
