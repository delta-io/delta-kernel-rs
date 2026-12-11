//! Winning commits and their published or catalog-ratified staged file locations.

use std::{slice, vec};

use url::Url;

use crate::log_segment::{
    validate_commit_file_types, validate_commit_files_contiguous, validate_commit_files_sorted,
    validate_start_version_available,
};
use crate::path::{LogPathFileType, LogRoot, ParsedLogPath};
use crate::{FileMeta, KernelError, KernelResult, LogPath, Version};

/// Accepted commit files covering an inclusive version range without gaps.
///
/// Construct this value with [`Self::try_new`] after discovering published and catalog-ratified
/// commits. Construction checks file locations, ordering, and coverage of the observed end version
/// without reading commit actions. Include staged commits only when the catalog confirms they
/// were accepted. A staged file may belong to an attempt the catalog never accepted.
///
/// Descriptors are immutable and independent of the transaction and committer. Read the actions
/// separately using their published or ratified staged paths.
#[derive(Debug, Clone, PartialEq)]
pub struct WinningCommits {
    table_root: Url,
    commits: Vec<WinningCommit>,
    start_version: Version,
    end_version: Version,
}

/// An accepted commit and its published or catalog-ratified staged file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WinningCommit {
    path: LogPath,
}

impl WinningCommit {
    /// Creates an entry for a commit at `path`.
    ///
    /// [`WinningCommits::try_new`] validates the version and file location against the table.
    pub fn new(path: LogPath) -> Self {
        Self { path }
    }

    /// Returns the commit version.
    pub fn version(&self) -> Version {
        self.path.version()
    }

    /// Borrows the supplied file metadata for reading the commit's actions.
    pub fn file_meta(&self) -> &FileMeta {
        self.path.file_meta()
    }
}

impl WinningCommits {
    /// Validates accepted commit descriptors covering the requested inclusive version range.
    ///
    /// Entries must belong to this table and already be in ascending order. Published commits must
    /// precede staged commits. Every version in the inclusive range must have an individual
    /// published or ratified staged commit file. Missing history, duplicate versions, reversed
    /// bounds, and non-commit paths are errors.
    pub fn try_new(
        table_root: &Url,
        start_version: Version,
        end_version: Version,
        commits: Vec<WinningCommit>,
    ) -> KernelResult<Self> {
        let log_root = LogRoot::new(table_root.clone())?;
        let table_root = log_root.table_root();
        if start_version > end_version {
            return Err(KernelError::invalid_log_segment(
                "Winning commits end before their start version",
            ));
        }
        let commit_files = validate_commit_paths(&log_root, &commits)?;
        validate_commit_files_sorted(&commit_files)?;
        if let Some(first_commit) = commits
            .first()
            .filter(|commit| commit.version() < start_version)
        {
            return Err(KernelError::invalid_log_segment(format!(
                "Winning commits start at version {}, expected {start_version}",
                first_commit.version(),
            )));
        }
        if commits
            .last()
            .is_some_and(|commit| commit.version() > end_version)
        {
            return Err(KernelError::invalid_log_segment(
                "Winning commits extend beyond their observed end version",
            ));
        }
        // Defense in depth: require commit files even after validating table/path membership.
        validate_commit_file_types(&commit_files)?;
        let mut has_staged_commit = false;
        for commit in &commit_files {
            if commit.file_type == LogPathFileType::StagedCommit {
                has_staged_commit = true;
            } else if has_staged_commit {
                return Err(KernelError::invalid_log_segment(
                    "Published commits must precede staged commits",
                ));
            }
        }
        validate_start_version_available(start_version, commit_files.first())?;
        validate_commit_files_contiguous(&commit_files)?;
        let last_version = commit_files.last().ok_or(KernelError::EmptyLog)?.version;
        if last_version < end_version {
            return Err(KernelError::MissingVersion(last_version + 1));
        }
        Ok(Self {
            table_root: table_root.clone(),
            commits,
            start_version,
            end_version,
        })
    }

    /// The first version included in these winning commits.
    pub fn start_version(&self) -> Version {
        self.start_version
    }

    /// The observed end version, included in these winning commits.
    pub fn end_version(&self) -> Version {
        self.end_version
    }

    /// Borrows the accepted commit descriptors in ascending order without performing I/O.
    pub fn commits(&self) -> &[WinningCommit] {
        &self.commits
    }

    /// The table whose accepted commit descriptors were validated during construction.
    pub fn table_root(&self) -> &Url {
        &self.table_root
    }
}

impl From<WinningCommits> for Vec<WinningCommit> {
    fn from(commits: WinningCommits) -> Self {
        commits.commits
    }
}

impl IntoIterator for WinningCommits {
    type Item = WinningCommit;
    type IntoIter = vec::IntoIter<WinningCommit>;
    fn into_iter(self) -> Self::IntoIter {
        self.commits.into_iter()
    }
}

impl<'a> IntoIterator for &'a WinningCommits {
    type Item = &'a WinningCommit;
    type IntoIter = slice::Iter<'a, WinningCommit>;
    fn into_iter(self) -> Self::IntoIter {
        self.commits.iter()
    }
}

fn validate_commit_paths(
    log_root: &LogRoot,
    commits: &[WinningCommit],
) -> KernelResult<Vec<ParsedLogPath>> {
    commits
        .iter()
        .map(|commit| {
            let commit_path: ParsedLogPath = commit.path.clone().into();
            log_root.validate_commit_path(&commit_path, commit_path.version)?;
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
    #[case::wrong_table(vec![11], true, false, false)]
    #[case::checkpoint(vec![11], false, true, false)]
    fn validates_winning_commit_descriptors(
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
            .map(|version| {
                WinningCommit::new(
                    LogPath::try_new(FileMeta {
                        location: location_root
                            .join(&format!("_delta_log/{version:020}.{suffix}"))
                            .unwrap(),
                        last_modified: 0,
                        size: 0,
                    })
                    .unwrap(),
                )
            })
            .collect::<Vec<_>>();
        let end_version = commits.last().map(WinningCommit::version).unwrap_or(11);
        // WHEN: the descriptors are checked as one winning range.
        let result = WinningCommits::try_new(&root, 11, end_version, commits);
        // THEN: foreign and non-commit paths are classified as input errors.
        assert_eq!(result.is_ok(), valid);
        if wrong_table || checkpoint {
            let error = result.unwrap_err();
            assert!(matches!(
                error.without_backtrace(),
                KernelError::InvalidLogPath(_)
            ));
            if wrong_table {
                assert!(error.to_string().contains(location_root.as_str()));
                assert!(error.to_string().contains(root.as_str()));
            }
        }
    }

    #[rstest]
    #[case::query("s3://bucket/table/_delta_log/00000000000000000011.json?versionId=other")]
    #[case::fragment("s3://bucket/table/_delta_log/00000000000000000011.json#other")]
    fn rejects_commit_urls_with_queries_or_fragments(#[case] location: &str) {
        let root = Url::parse("s3://bucket/table/").unwrap();
        let path = LogPath::try_new(FileMeta::new(Url::parse(location).unwrap(), 0, 1)).unwrap();
        let commits = vec![WinningCommit::new(path)];
        let error = WinningCommits::try_new(&root, 11, 11, commits).unwrap_err();
        assert!(matches!(
            error.without_backtrace(),
            KernelError::InvalidLogPath(_)
        ));
    }

    #[rstest]
    #[case::published_only(&[false, false], true)]
    #[case::staged_only(&[true, true], true)]
    #[case::published_then_staged(&[false, false, true, true], true)]
    #[case::staged_then_published(&[true, false], false)]
    #[case::published_staged_published(&[false, true, false], false)]
    #[case::alternating(&[false, true, false, true], false)]
    fn requires_published_commits_before_staged_commits(
        #[case] staged: &[bool],
        #[case] valid: bool,
    ) {
        // GIVEN: contiguous commit versions with published or ratified staged paths.
        let root = Url::parse("memory:///table/").unwrap();
        let commits = staged
            .iter()
            .zip(11..)
            .map(|(staged, version)| {
                let filename = if *staged {
                    format!("{version:020}.00000000-0000-4000-8000-{version:012}.json")
                } else {
                    format!("{version:020}.json")
                };
                WinningCommit::new(
                    LogPath::from_commit_filename(root.clone(), version, &filename, 0, 1).unwrap(),
                )
            })
            .collect::<Vec<_>>();
        let end_version = commits.last().unwrap().version();
        // WHEN: the descriptors are validated as winning commits.
        let result = WinningCommits::try_new(&root, 11, end_version, commits.clone());
        // THEN: published commits after a staged commit are rejected without changing valid paths.
        if valid {
            assert_eq!(result.unwrap().commits(), commits);
        } else {
            assert!(matches!(
                result.as_ref().unwrap_err().without_backtrace(),
                KernelError::InvalidLogSegment(_)
            ));
            assert_result_error_with_message(
                result,
                "Published commits must precede staged commits",
            );
        }
    }

    #[rstest]
    #[case::complete(11, 12, &[11, 12], None)]
    #[case::empty(11, 11, &[], Some(KernelError::EmptyLog))]
    #[case::wrong_start(
        11, 12, &[12],
        Some(KernelError::StartVersionNotFound { requested: 11, earliest: 12 })
    )]
    #[case::gap(11, 13, &[11, 13], Some(KernelError::MissingVersion(12)))]
    #[case::duplicate(
        11, 11, &[11, 11],
        Some(KernelError::invalid_log_segment("ascending_commit_files is not sorted"))
    )]
    #[case::missing_end(11, 13, &[11, 12], Some(KernelError::MissingVersion(13)))]
    #[case::past_end(
        11, 11, &[11, 12],
        Some(KernelError::invalid_log_segment(
            "Winning commits extend beyond their observed end version"
        ))
    )]
    #[case::before_start(
        11, 12, &[10, 11, 12],
        Some(KernelError::invalid_log_segment("Winning commits start at version 10, expected 11"))
    )]
    #[case::descending(
        11, 12, &[11, 12, 10],
        Some(KernelError::invalid_log_segment("ascending_commit_files is not sorted"))
    )]
    #[case::unsorted_start_present(
        11, 12, &[12, 11],
        Some(KernelError::invalid_log_segment("ascending_commit_files is not sorted"))
    )]
    #[case::reversed_bounds(
        12, 11, &[12],
        Some(KernelError::invalid_log_segment("Winning commits end before their start version"))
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
            .map(|version| {
                WinningCommit::new(
                    LogPath::from_commit_filename(
                        root.clone(),
                        *version,
                        &format!("{version:020}.json"),
                        0,
                        1,
                    )
                    .unwrap(),
                )
            })
            .collect();
        // WHEN: the descriptors are validated as winning commits.
        let result = WinningCommits::try_new(&root, start, end, commits);
        // THEN: invalid descriptors report the corresponding range or ordering error.
        if let Some(expected) = expected_error {
            assert_eq!(
                discriminant(result.as_ref().unwrap_err().without_backtrace()),
                discriminant(&expected)
            );
            assert_result_error_with_message(result, &expected.to_string());
            return;
        }
        let winning_commits = result.unwrap();
        assert_eq!(winning_commits.table_root(), &root);
        assert_eq!(winning_commits.start_version(), start);
        assert_eq!(winning_commits.end_version(), end);
        assert_eq!(
            winning_commits
                .commits()
                .iter()
                .map(WinningCommit::version)
                .collect::<Vec<_>>(),
            versions
        );
        assert_eq!(Vec::from(winning_commits).len(), versions.len());
    }
}
