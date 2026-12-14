//! Winning commits and their published or catalog-ratified staged file locations.

use url::Url;

use crate::log_segment::{
    validate_catalog_managed_log_tail, validate_catalog_version_bounds, validate_commit_file_types,
    validate_commit_files_contiguous, validate_commit_files_sorted,
    validate_start_version_available,
};
use crate::log_segment_files::{
    LogSegmentFiles, list_delta_log_from_storage, should_process_log_file,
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

/// Lists published commit descriptors in ascending order without requiring complete version
/// coverage.
///
/// `end_version` is inclusive; `None` lists without a known catalog bound. The result may be empty
/// or have gaps. Non-commit files and staged proposals are excluded. Fully consumes the storage
/// iterator before returning, without reading commit actions.
///
/// Use [`merge_published_and_ratified_commits`] to combine these observations with catalog
/// history once the catalog's latest version is known.
pub fn list_published_commits(
    storage: &dyn crate::StorageHandler,
    table_root: &Url,
    start_version: Version,
    end_version: Option<Version>,
) -> crate::Result<Vec<WinningCommit>> {
    let log_root = LogRoot::new(table_root.clone())?;
    let end_version = end_version.unwrap_or(Version::MAX);
    let mut commits = Vec::new();
    for file in
        list_delta_log_from_storage(storage, log_root.log_root(), start_version, end_version)?
    {
        let file = file?;
        if file.file_type == LogPathFileType::Commit
            && file.version >= start_version
            && file.version <= end_version
        {
            should_process_log_file(&file);
            commits.push(WinningCommit::new(LogPath::try_new(file.location)?));
        }
    }
    Ok(commits)
}

/// Merges ascending published commit descriptors with a ratified catalog tail without performing
/// I/O.
///
/// The catalog tail must be contiguous and end at `max_catalog_version`, unless empty. Catalog
/// paths take precedence from the tail's first version onward. Every supplied path must belong
/// to this table; published observations must not contain staged proposals. In the returned range,
/// published commits precede staged commits; see [`WinningCommits::try_new`].
/// The result covers `start_version..=max_catalog_version`, even when the catalog tail is empty.
///
/// Missing coverage is reported through the same errors as [`WinningCommits::try_new`]. After
/// validating the catalog tail and paths, a missing published prefix may require another storage
/// listing.
///
/// Obtain published observations separately with [`list_published_commits`].
pub fn merge_published_and_ratified_commits(
    table_root: &Url,
    start_version: Version,
    published_commits: &[WinningCommit],
    ratified_commit_tail: &[LogPath],
    max_catalog_version: Version,
) -> crate::Result<WinningCommits> {
    let log_root = LogRoot::new(table_root.clone())?;
    let ratified_commit_paths: Vec<ParsedLogPath> = ratified_commit_tail
        .iter()
        .cloned()
        .map(Into::into)
        .collect();
    validate_ratified_tail(
        &log_root,
        start_version,
        &ratified_commit_paths,
        max_catalog_version,
    )?;
    let published_commit_paths = published_commits.iter().map(|published_commit| {
        let commit_path: ParsedLogPath = published_commit.path.clone().into();
        log_root.validate_commit_path(&commit_path, published_commit.version())?;
        if commit_path.file_type != LogPathFileType::Commit {
            return Err(KernelError::invalid_log_path(format!(
                "Published observations must contain only published commit files, found {:?}: {}",
                commit_path.file_type, commit_path.location.location,
            )));
        }
        Ok(commit_path)
    });
    let merged_commit_files = LogSegmentFiles::merge_commit_paths_with_log_tail(
        published_commit_paths,
        ratified_commit_paths,
        Some(start_version),
        Some(max_catalog_version),
    )?
    .ascending_commit_files;
    let winning_commits = merged_commit_files
        .into_iter()
        .map(|commit_path| Ok(WinningCommit::new(LogPath::try_new(commit_path.location)?)))
        .collect::<KernelResult<_>>()?;
    Ok(WinningCommits::try_new(
        table_root,
        start_version,
        max_catalog_version,
        winning_commits,
    )?)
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

fn validate_ratified_tail(
    log_root: &LogRoot,
    start_version: Version,
    ratified_commit_tail: &[ParsedLogPath],
    max_catalog_version: Version,
) -> KernelResult<()> {
    validate_catalog_version_bounds(
        Some(start_version),
        Some(max_catalog_version),
        None, // latest_commit_version: validated against the catalog tail below.
    )?;
    validate_catalog_managed_log_tail(
        None, // requested_version: require a nonempty tail to end at max_catalog_version.
        Some(max_catalog_version),
        ratified_commit_tail,
    )?;
    for commit_path in ratified_commit_tail {
        log_root.validate_commit_path(commit_path, commit_path.version)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::mem::discriminant;
    use std::slice;

    use rstest::rstest;
    use test_utils::assert_result_error_with_message;

    use super::*;
    use crate::engine::sync::SyncEngine;
    use crate::schema::schema_ref;
    use crate::{Engine, FileMeta};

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

    #[rstest]
    #[case::staged(
        "00000000-0000-4000-8000-000000000001.json",
        concat!(
            "found StagedCommit: memory:///table/_delta_log/_staged_commits/",
            "00000000000000000011.00000000-0000-4000-8000-000000000001.json"
        )
    )]
    #[case::checkpoint(
        "checkpoint.parquet",
        "checkpoint.parquet is not a published or staged commit filename"
    )]
    fn rejects_invalid_published_observations(
        #[case] suffix: &str,
        #[case] expected_message: &str,
    ) {
        // GIVEN: an observation names a staged proposal or a checkpoint.
        let root = Url::parse("memory:///table/").unwrap();
        let directory = if suffix.starts_with("00000000-") {
            "_staged_commits/"
        } else {
            ""
        };
        let path = root
            .join(&format!(
                "_delta_log/{directory}00000000000000000011.{suffix}"
            ))
            .unwrap();
        let published = vec![WinningCommit::new(
            LogPath::try_new(FileMeta::new(path, 0, 1)).unwrap(),
        )];
        // WHEN: the observation is supplied as published history.
        let result = merge_published_and_ratified_commits(&root, 11, &published, &[], 11);
        // THEN: path validation rejects it before reporting missing coverage.
        assert!(matches!(
            &result,
            Err(crate::Error::Kernel(inner))
                if matches!(inner.without_backtrace(), KernelError::InvalidLogPath(_))
        ));
        assert_result_error_with_message(result, expected_message);
    }

    #[test]
    fn catalog_winner_borrows_exact_staged_file_metadata_for_json_read() {
        // GIVEN: a ratified staged commit and a published decoy for the same version.
        let directory = tempfile::tempdir().unwrap();
        let log = directory.path().join("_delta_log");
        let staged = log.join("_staged_commits");
        std::fs::create_dir_all(&staged).unwrap();
        let filename = "00000000000000000001.00000000-0000-4000-8000-000000000001.json";
        let contents = "{\"x\":1}\n{\"x\":2}\n";
        std::fs::write(staged.join(filename), contents).unwrap();
        std::fs::write(log.join("00000000000000000001.json"), "{\"x\":0}\n").unwrap();
        let root = Url::from_directory_path(directory.path()).unwrap();
        let expected = FileMeta::new(
            root.join(&format!("_delta_log/_staged_commits/{filename}"))
                .unwrap(),
            1234,
            contents.len() as u64,
        );
        let engine = SyncEngine::new();
        // WHEN: catalog history is merged with the published observations.
        let winners = merge_published_and_ratified_commits(
            &root,
            1,
            &[],
            &[LogPath::try_new(expected.clone()).unwrap()],
            1,
        )
        .unwrap();
        // THEN: the winner retains the catalog metadata and reads the staged file's two rows.
        let winner = &winners.commits()[0];
        assert_eq!(winner.file_meta(), &expected);
        let batches = engine
            .json_handler()
            .read_json_files(
                slice::from_ref(winner.file_meta()),
                schema_ref! { not_null "x": INTEGER },
                None,
            )
            .unwrap();
        let row_count = batches.map(|batch| batch.unwrap().len()).sum::<usize>();
        assert_eq!(row_count, 2);
    }

    #[rstest]
    #[case::prefix_gap(&[0], &[2], 0, 2, KernelError::MissingVersion(1))]
    #[case::missing_start(
        &[], &[2], 1, 2,
        KernelError::StartVersionNotFound { requested: 1, earliest: 2 }
    )]
    #[case::empty_tail_short(&[0, 1], &[], 0, 2, KernelError::MissingVersion(2))]
    fn merge_reports_missing_coverage(
        #[case] published_versions: &[Version],
        #[case] catalog_versions: &[Version],
        #[case] start_version: Version,
        #[case] max_catalog_version: Version,
        #[case] expected_error: KernelError,
    ) {
        // GIVEN: valid published descriptors and a valid catalog tail leave a coverage gap.
        let root = Url::parse("memory:///table/").unwrap();
        let published_commits: Vec<_> = published_versions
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
        let ratified_tail: Vec<_> = catalog_versions
            .iter()
            .map(|version| {
                LogPath::from_commit_filename(
                    root.clone(),
                    *version,
                    &format!("{version:020}.json"),
                    0,
                    1,
                )
                .unwrap()
            })
            .collect();
        // WHEN: those observations are merged for the requested inclusive range.
        let result = merge_published_and_ratified_commits(
            &root,
            start_version,
            &published_commits,
            &ratified_tail,
            max_catalog_version,
        );
        // THEN: the merge preserves the constructor's missing-coverage error classification.
        assert!(matches!(
            &result,
            Err(crate::Error::Kernel(error))
                if discriminant(error.without_backtrace()) == discriminant(&expected_error)
        ));
        assert_result_error_with_message(result, &expected_error.to_string());
    }

    #[test]
    fn merge_filters_unbounded_published_observations_to_requested_range() {
        // GIVEN: unfiltered published observations surround a ratified staged commit.
        let root = Url::parse("memory:///table/").unwrap();
        let published_commits: Vec<_> = (0..=3)
            .map(|version| {
                WinningCommit::new(
                    LogPath::from_commit_filename(
                        root.clone(),
                        version,
                        &format!("{version:020}.json"),
                        0,
                        1,
                    )
                    .unwrap(),
                )
            })
            .collect();
        let ratified_commit = LogPath::from_commit_filename(
            root.clone(),
            2,
            "00000000000000000002.00000000-0000-4000-8000-000000000002.json",
            42,
            123,
        )
        .unwrap();
        // WHEN: the requested range excludes observations before and after the catalog bound.
        let winners = merge_published_and_ratified_commits(
            &root,
            1,
            &published_commits,
            slice::from_ref(&ratified_commit),
            2,
        )
        .unwrap();
        // THEN: only the requested published prefix and the exact catalog winner remain.
        let expected = vec![
            published_commits[1].clone(),
            WinningCommit::new(ratified_commit),
        ];
        assert_eq!(winners.commits(), expected);
        assert_eq!(winners.start_version(), 1);
        assert_eq!(winners.end_version(), 2);
    }

    #[rstest]
    #[case::published_prefix(&[0], &[1, 2], 0, true)]
    #[case::tail_supersedes_published(&[0, 1, 2, 3], &[1, 2], 0, true)]
    #[case::tail_below_start(&[0, 1, 2, 3], &[1, 2], 2, true)]
    #[case::published_tail(&[0], &[1, 2], 0, false)]
    #[case::empty_catalog_bound(&[0, 1, 2, 3], &[], 0, false)]
    fn discovers_catalog_tail_with_actual_paths(
        #[case] published_versions: &[Version],
        #[case] catalog_versions: &[Version],
        #[case] start_version: Version,
        #[case] use_staged_paths: bool,
    ) {
        // GIVEN: published commits and a ratified tail with published or staged paths.
        let directory = tempfile::tempdir().unwrap();
        let log = directory.path().join("_delta_log");
        std::fs::create_dir(&log).unwrap();
        for version in published_versions {
            std::fs::write(log.join(format!("{version:020}.json")), "not JSON").unwrap();
        }
        let root = Url::from_directory_path(directory.path()).unwrap();
        let ratified_commit_tail: Vec<_> = catalog_versions
            .iter()
            .map(|version| {
                let filename = if use_staged_paths {
                    format!("{version:020}.00000000-0000-4000-8000-{version:012}.json")
                } else {
                    format!("{version:020}.json")
                };
                LogPath::from_commit_filename(root.clone(), *version, &filename, 42, 123).unwrap()
            })
            .collect();
        let engine = SyncEngine::new();
        // WHEN: the published observations are merged under the catalog's bound.
        let published = list_published_commits(
            engine.storage_handler().as_ref(),
            &root,
            start_version,
            None,
        )
        .unwrap();
        let winners = merge_published_and_ratified_commits(
            &root,
            start_version,
            &published,
            &ratified_commit_tail,
            2,
        )
        .unwrap();
        // THEN: catalog paths take precedence and later published versions are excluded.
        assert_eq!(
            winners
                .commits()
                .iter()
                .map(|commit| commit.version())
                .collect::<Vec<_>>(),
            (start_version..=2).collect::<Vec<_>>()
        );
        for winner in winners {
            if let Some(index) = catalog_versions
                .iter()
                .position(|version| *version == winner.version())
            {
                assert_eq!(winner.file_meta(), ratified_commit_tail[index].file_meta());
                assert_eq!(winner.file_meta().last_modified, 42);
                assert_eq!(winner.file_meta().size, 123);
            } else {
                assert_eq!(
                    winner.file_meta().location,
                    root.join(&format!("_delta_log/{:020}.json", winner.version()))
                        .unwrap()
                );
            }
        }
    }

    #[rstest]
    #[case::start_above_bound(&[], 0, "Requested version 1 exceeds")]
    #[case::tail_below_bound(
        &[concat!("_staged_commits/00000000000000000001.",
            "00000000-0000-4000-8000-000000000001.json")],
        2, "does not match max catalog version"
    )]
    #[case::tail_above_bound(
        &["00000000000000000002.json"], 1, "does not match max catalog version"
    )]
    #[case::gap(
        &["00000000000000000001.json", "00000000000000000003.json"], 3, "not contiguous"
    )]
    #[case::duplicate(
        &["00000000000000000001.json", "00000000000000000001.json"], 1, "not contiguous"
    )]
    #[case::unsorted(
        &["00000000000000000002.json", "00000000000000000001.json"], 1, "not contiguous"
    )]
    #[case::crc(&["00000000000000000001.crc"], 1, "only commits")]
    #[case::checkpoint(&["00000000000000000001.checkpoint.parquet"], 1, "only commits")]
    fn rejects_invalid_catalog_tail(
        #[case] filenames: &[&str],
        #[case] max_catalog_version: Version,
        #[case] message: &str,
    ) {
        let root = Url::parse("memory:///table/").unwrap();
        let tail: Vec<_> = filenames
            .iter()
            .map(|name| {
                LogPath::try_new(FileMeta::new(
                    root.join(&format!("_delta_log/{name}")).unwrap(),
                    0,
                    1,
                ))
                .unwrap()
            })
            .collect();
        assert_result_error_with_message(
            merge_published_and_ratified_commits(&root, 1, &[], &tail, max_catalog_version),
            message,
        );
    }

    #[rstest]
    #[case::wrong_table("memory:///other/_delta_log/00000000000000000001.json")]
    #[case::wrong_authority("memory://other/table/_delta_log/00000000000000000001.json")]
    #[case::double_encoded_table("memory:///t%2561ble/_delta_log/00000000000000000001.json")]
    #[case::wrong_staged_table(concat!(
        "memory:///other/_delta_log/_staged_commits/00000000000000000001.",
        "00000000-0000-4000-8000-000000000001.json"
    ))]
    #[case::query("memory:///table/_delta_log/00000000000000000001.json?other")]
    #[case::fragment("memory:///table/_delta_log/00000000000000000001.json#other")]
    #[case::encoded_separator(concat!(
        "memory:///table/_delta_log/_staged_commits/00000000000000000001.",
        "%2Fother%2F_delta_log%2Fzzzzzzzzzzzz.json"
    ))]
    fn rejects_catalog_paths_outside_expected_location(#[case] location: &str) {
        let root = Url::parse("memory:///table/").unwrap();
        let tail =
            vec![LogPath::try_new(FileMeta::new(Url::parse(location).unwrap(), 0, 1)).unwrap()];
        assert!(matches!(
            merge_published_and_ratified_commits(&root, 1, &[], &tail, 1),
            Err(crate::Error::Kernel(error))
                if matches!(error.without_backtrace(), KernelError::InvalidLogPath(_)),
        ));
        let published = vec![WinningCommit::new(tail[0].clone())];
        assert!(matches!(
            merge_published_and_ratified_commits(&root, 1, &published, &[], 1),
            Err(crate::Error::Kernel(error))
                if matches!(error.without_backtrace(), KernelError::InvalidLogPath(_)),
        ));
    }
}
