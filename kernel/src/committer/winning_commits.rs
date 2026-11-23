//! Validated file descriptors for winning commits after a version conflict.

use url::Url;

use crate::log_path::LogPath;
use crate::log_segment::validate_complete_commit_range;
use crate::path::{LogRoot, ParsedLogPath};
use crate::{KernelError, KernelResult, Version};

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
pub struct WinningCommits {
    table_root: Url,
    commits: Vec<WinningCommit>,
    start_version: Version,
    end_version: Version,
}

/// One accepted winning commit, identified by its version and actual log file location.
///
/// Catalog committers may return ratified staged files that have not yet been published.
#[derive(Debug, Clone, PartialEq)]
pub struct WinningCommit {
    /// The version accepted by the table.
    pub version: Version,
    /// The published or catalog-ratified staged commit file.
    pub log_path: LogPath,
}

impl WinningCommits {
    /// Validates accepted commit descriptors from the rejected version through the observed end.
    ///
    /// Entries must belong to this table and already be in ascending order. Every version in the
    /// inclusive range must have an individual published or ratified staged commit file. Missing
    /// history, duplicate versions, reversed bounds, and non-commit paths are errors.
    pub fn try_new(
        table_root: &Url,
        conflict_version: Version,
        end_version: Version,
        commits: Vec<WinningCommit>,
    ) -> KernelResult<Self> {
        let log_root = LogRoot::new(table_root.clone())?;
        let table_root = log_root.table_root();
        if conflict_version > end_version {
            return Err(KernelError::invalid_transaction_state(
                "Winning history ends before the rejected commit version",
            ));
        }
        let commit_files = validate_commit_paths(table_root, &commits)?;
        if let Some(first_commit) = commits
            .first()
            .filter(|commit| commit.version < conflict_version)
        {
            return Err(KernelError::invalid_transaction_state(format!(
                "Winning history starts at version {}, expected {conflict_version}",
                first_commit.version,
            )));
        }
        if commits
            .last()
            .is_some_and(|commit| commit.version > end_version)
        {
            return Err(KernelError::invalid_transaction_state(
                "Winning history extends beyond its observed end version",
            ));
        }
        validate_complete_commit_range(conflict_version, end_version, &commit_files)?;
        Ok(Self {
            table_root: table_root.clone(),
            commits,
            start_version: conflict_version,
            end_version,
        })
    }

    /// The rejected commit version, included in this history.
    pub fn start_version(&self) -> Version {
        self.start_version
    }

    /// The observed end version, included in this history.
    pub fn end_version(&self) -> Version {
        self.end_version
    }

    /// Borrows the accepted commit descriptors in ascending order without performing I/O.
    pub fn commits(&self) -> &[WinningCommit] {
        &self.commits
    }

    /// Consumes this range and returns its accepted commit descriptors.
    pub fn into_commits(self) -> Vec<WinningCommit> {
        self.commits
    }

    /// The table whose accepted commit descriptors were validated during construction.
    pub fn table_root(&self) -> &Url {
        &self.table_root
    }

    /// Checks that this history's table URL and start version match the supplied values.
    ///
    /// Construction already validated the descriptors and version coverage; this check performs
    /// no file reads or per-descriptor validation.
    pub fn validate_table_and_start_version(
        &self,
        expected_table_root: &Url,
        expected_start_version: Version,
    ) -> KernelResult<()> {
        let expected_log_root = LogRoot::new(expected_table_root.clone())?;
        if &self.table_root != expected_log_root.table_root() {
            return Err(KernelError::invalid_transaction_state(format!(
                "Winning history belongs to table {}, expected {}",
                self.table_root,
                expected_log_root.table_root(),
            )));
        }
        if self.start_version != expected_start_version {
            return Err(KernelError::invalid_transaction_state(format!(
                "Winning history starts at version {}, expected {}",
                self.start_version, expected_start_version,
            )));
        }
        Ok(())
    }
}

impl IntoIterator for WinningCommits {
    type Item = WinningCommit;
    type IntoIter = std::vec::IntoIter<WinningCommit>;
    fn into_iter(self) -> Self::IntoIter {
        self.commits.into_iter()
    }
}

impl<'a> IntoIterator for &'a WinningCommits {
    type Item = &'a WinningCommit;
    type IntoIter = std::slice::Iter<'a, WinningCommit>;
    fn into_iter(self) -> Self::IntoIter {
        self.commits.iter()
    }
}

fn validate_commit_paths(
    table_root: &Url,
    commits: &[WinningCommit],
) -> KernelResult<Vec<ParsedLogPath>> {
    commits
        .iter()
        .map(|commit| {
            let commit_path: ParsedLogPath = commit.log_path.clone().into();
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
                    "Winning commit path {} does not match expected location {}",
                    commit_path.location.location, expected_commit_path.location.location,
                )));
            }
            Ok(commit_path)
        })
        .collect()
}

#[cfg(test)]
mod tests {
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
            .map(|version| WinningCommit {
                version,
                log_path: LogPath::try_new(FileMeta {
                    location: location_root
                        .join(&format!("_delta_log/{version:020}.{suffix}"))
                        .unwrap(),
                    last_modified: 0,
                    size: 0,
                })
                .unwrap(),
            })
            .collect::<Vec<_>>();
        let end_version = commits.last().map(|commit| commit.version).unwrap_or(11);
        // WHEN: the descriptors are checked as one winning range.
        let result = WinningCommits::try_new(&root, 11, end_version, commits);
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
        let commits = vec![WinningCommit {
            version: 11,
            log_path: LogPath::from_commit_filename(
                root.clone(),
                12,
                "00000000000000000012.json",
                0,
                0,
            )
            .unwrap(),
        }];
        let error = WinningCommits::try_new(&root, 11, 11, commits).unwrap_err();
        assert!(matches!(
            error.without_backtrace(),
            KernelError::InvalidLogPath(_)
        ));
    }

    #[rstest]
    #[case::complete(11, 12, &[11, 12], None)]
    #[case::missing_end(11, 13, &[11, 12], Some("Table version 13 is missing"))]
    #[case::past_end(
        11, 11, &[11, 12], Some("Winning history extends beyond its observed end version")
    )]
    #[case::before_start(
        11, 12, &[10, 11, 12], Some("Winning history starts at version 10, expected 11")
    )]
    #[case::descending(11, 12, &[11, 12, 10], Some("ascending_commit_files is not sorted"))]
    #[case::reversed_bounds(
        12, 11, &[12], Some("Winning history ends before the rejected commit version")
    )]
    #[case::maximum_version(Version::MAX, Version::MAX, &[Version::MAX], None)]
    fn validates_observed_version_bounds(
        #[case] start: Version,
        #[case] end: Version,
        #[case] versions: &[Version],
        #[case] expected_error: Option<&str>,
    ) {
        // GIVEN: individual commit descriptors and requested inclusive version bounds.
        let root = Url::parse("memory:///table/").unwrap();
        let commits = versions
            .iter()
            .map(|version| WinningCommit {
                version: *version,
                log_path: LogPath::from_commit_filename(
                    root.clone(),
                    *version,
                    &format!("{version:020}.json"),
                    0,
                    1,
                )
                .unwrap(),
            })
            .collect();
        // WHEN: the descriptors are validated as winning history.
        let result = WinningCommits::try_new(&root, start, end, commits);
        // THEN: invalid descriptors report the corresponding range or ordering error.
        if let Some(message) = expected_error {
            assert_result_error_with_message(result, message);
            return;
        }
        let history = result.unwrap();
        history
            .validate_table_and_start_version(&root, start)
            .unwrap();
        history
            .validate_table_and_start_version(&Url::parse("memory:///table").unwrap(), start)
            .unwrap();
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
        let other_root = Url::parse("memory:///other/").unwrap();
        let error = history
            .validate_table_and_start_version(&other_root, start)
            .unwrap_err();
        assert!(matches!(
            error.without_backtrace(),
            KernelError::InvalidTransactionState(_)
        ));
        assert!(error.to_string().contains(root.as_str()));
        assert!(error.to_string().contains(other_root.as_str()));
        for other_start in [start.checked_sub(1), start.checked_add(1)]
            .into_iter()
            .flatten()
        {
            let error = history
                .validate_table_and_start_version(&root, other_start)
                .unwrap_err();
            assert!(matches!(
                error.without_backtrace(),
                KernelError::InvalidTransactionState(_)
            ));
            assert!(error.to_string().contains(&format!(
                "Winning history starts at version {start}, expected {other_start}"
            )));
        }
        assert_eq!(history.into_commits().len(), versions.len());
    }
}
