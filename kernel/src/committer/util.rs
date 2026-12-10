//! Lists published commits and merges ratified catalog history for an inclusive version range.

use url::Url;

use crate::log_segment::{validate_catalog_managed_log_tail, validate_catalog_version_bounds};
use crate::log_segment_files::LogSegmentFiles;
#[cfg(any(test, feature = "internal-api"))]
use crate::path::LogPathFileType;
use crate::path::{LogRoot, ParsedLogPath};
use crate::{Engine, KernelError, KernelResult, LogPath, Version, WinningCommit, WinningCommits};

/// Lists published commits in ascending order without requiring complete version coverage.
///
/// `end_version` is inclusive; `None` lists without a known catalog bound. The result may be empty
/// or have gaps. Non-commit files and staged proposals are excluded. Fully consumes the storage
/// iterator before returning.
#[cfg(any(test, feature = "internal-api"))]
pub fn list_published_commits(
    storage: &dyn crate::StorageHandler,
    table_root: &Url,
    start_version: Version,
    end_version: Option<Version>,
) -> KernelResult<Vec<WinningCommit>> {
    let log_root = LogRoot::new(table_root.clone())?;
    LogSegmentFiles::list_commits(
        storage,
        log_root.log_root(),
        vec![],
        Some(start_version),
        end_version,
    )?
    .ascending_commit_files
    .into_iter()
    .map(|path| Ok(WinningCommit::new(LogPath::try_new(path.location)?)))
    .collect()
}

/// Merges ascending published observations with a ratified catalog tail without performing I/O.
///
/// The catalog tail must be contiguous and end at `max_catalog_version`, unless empty. Catalog
/// paths take precedence from the tail's first version onward. Every supplied path must belong
/// to this table; published observations must not contain staged proposals. The result covers
/// `start_version..=max_catalog_version`, including when the catalog tail is empty.
///
/// Missing coverage is reported through the same errors as [`WinningCommits::try_new`]. After
/// validating the catalog tail and paths, a missing published prefix may require another storage
/// listing.
#[cfg(any(test, feature = "internal-api"))]
pub fn merge_published_commits_and_ratified_tail(
    table_root: &Url,
    start_version: Version,
    published_commits: &[WinningCommit],
    ratified_commit_tail: &[LogPath],
    max_catalog_version: Version,
) -> KernelResult<WinningCommits> {
    let log_root = LogRoot::new(table_root.clone())?;
    let ratified_commit_tail: Vec<ParsedLogPath> = ratified_commit_tail
        .iter()
        .cloned()
        .map(Into::into)
        .collect();
    validate_ratified_tail(
        &log_root,
        start_version,
        &ratified_commit_tail,
        Some(max_catalog_version),
    )?;
    let published = published_commits.iter().map(|entry| {
        let path: ParsedLogPath = LogPath::try_new(entry.file_meta().clone())?.into();
        log_root.validate_commit_path(&path, entry.version())?;
        if path.file_type != LogPathFileType::Commit {
            return Err(KernelError::invalid_log_path(
                "Published observations must contain only published commit files",
            ));
        }
        Ok(path)
    });
    let commit_files = LogSegmentFiles::merge_commits(
        published,
        ratified_commit_tail,
        Some(start_version),
        Some(max_catalog_version),
    )?
    .ascending_commit_files;
    build_log_tail(
        table_root,
        start_version,
        Some(max_catalog_version),
        commit_files,
    )
}

/// Lists published commits and merges the supplied ratified catalog commits.
///
/// The result is ascending and starts at `start_version`. `max_catalog_version` sets the
/// inclusive end; `None` uses the last merged commit. Tail entries replace published files from
/// the tail's first version onward.
///
/// ```text
/// start_version = 10, max_catalog_version = Some(12)
/// Published files:       10  11  12  13
/// Ratified catalog tail:     11  12
/// Returned versions:     10  11  12  (catalog paths for 11 and 12)
/// ```
///
/// Supply only ratified commits in ascending, contiguous order. Staged tails require a catalog
/// bound; when a bound and a nonempty tail are supplied, the tail must end at that bound.
/// Catalog callers must supply the catalog's latest version even for an empty tail; see
/// [`super::Committer::get_winning_commits`].
/// Missing individual commits are errors; checkpoints and compacted logs cannot fill gaps.
/// This function does not read commit JSON.
pub fn list_published_commits_and_merge_ratified_tail(
    engine: &dyn Engine,
    table_root: &Url,
    start_version: Version,
    ratified_commit_tail: Vec<LogPath>,
    max_catalog_version: Option<Version>,
) -> KernelResult<WinningCommits> {
    let log_root = LogRoot::new(table_root.clone())?;
    let ratified_commit_tail: Vec<ParsedLogPath> =
        ratified_commit_tail.into_iter().map(Into::into).collect();
    validate_ratified_tail(
        &log_root,
        start_version,
        &ratified_commit_tail,
        max_catalog_version,
    )?;

    let commit_files = if max_catalog_version.is_some()
        && ratified_commit_tail
            .first()
            .is_some_and(|commit_path| commit_path.version <= start_version)
    {
        ratified_commit_tail
            .into_iter()
            .filter(|commit_path| commit_path.version >= start_version)
            .collect()
    } else {
        LogSegmentFiles::list_commits(
            engine.storage_handler().as_ref(),
            log_root.log_root(),
            ratified_commit_tail,
            Some(start_version),
            max_catalog_version,
        )?
        .ascending_commit_files
    };
    build_log_tail(table_root, start_version, max_catalog_version, commit_files)
}

fn build_log_tail(
    table_root: &Url,
    start_version: Version,
    max_catalog_version: Option<Version>,
    commit_files: Vec<ParsedLogPath>,
) -> KernelResult<WinningCommits> {
    let observed_end_version = max_catalog_version
        .or_else(|| commit_files.last().map(|commit_path| commit_path.version))
        .ok_or(KernelError::EmptyLog)?;
    let commits = commit_files
        .into_iter()
        .map(|commit_path| Ok(WinningCommit::new(LogPath::try_new(commit_path.location)?)))
        .collect::<KernelResult<_>>()?;
    WinningCommits::try_new(table_root, start_version, observed_end_version, commits)
}

fn validate_ratified_tail(
    log_root: &LogRoot,
    start_version: Version,
    ratified_commit_tail: &[ParsedLogPath],
    max_catalog_version: Option<Version>,
) -> KernelResult<()> {
    validate_catalog_version_bounds(
        Some(start_version),
        max_catalog_version,
        None, // latest_commit_version: validated against the catalog tail below.
    )?;
    validate_catalog_managed_log_tail(
        None, // requested_version: discovery does not select a snapshot.
        max_catalog_version,
        ratified_commit_tail,
    )?;
    for commit_path in ratified_commit_tail {
        log_root.validate_commit_path(commit_path, commit_path.version)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::slice;
    use std::sync::Arc;

    use rstest::rstest;
    use test_utils::assert_result_error_with_message;

    use super::*;
    use crate::FileMeta;
    use crate::engine::sync::SyncEngine;
    use crate::engine::{DelegatingEngine, PanicEngine};
    use crate::schema::schema_ref;

    #[rstest]
    #[case::staged("00000000-0000-4000-8000-000000000001.json")]
    #[case::checkpoint("checkpoint.parquet")]
    fn rejects_invalid_published_observations(#[case] suffix: &str) {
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
        let error =
            merge_published_commits_and_ratified_tail(&root, 11, &published, &[], 11).unwrap_err();
        // THEN: path validation rejects it before reporting missing coverage.
        assert!(matches!(
            error.without_backtrace(),
            KernelError::InvalidLogPath(_)
        ));
    }

    #[test]
    fn catalog_winner_borrows_exact_staged_file_metadata_for_json_read() {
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
        let winners = list_published_commits_and_merge_ratified_tail(
            &engine,
            &root,
            1,
            vec![LogPath::try_new(expected.clone()).unwrap()],
            Some(1),
        )
        .unwrap();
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
    fn complete_catalog_tail_skips_filesystem_listing(
        #[values(1, 2, 3)] start_version: Version,
        #[values(false, true)] use_staged_paths: bool,
        #[values("memory:///table/", "memory:///t%61ble/")] table_root: &str,
    ) {
        // GIVEN: catalog paths cover every version through the catalog bound.
        let root = Url::parse(table_root).unwrap();
        let catalog_root = Url::parse("memory:///table/").unwrap();
        let tail: Vec<_> = (1..=3)
            .map(|version| {
                let filename = if use_staged_paths {
                    format!("{version:020}.00000000-0000-4000-8000-{version:012}.json")
                } else {
                    format!("{version:020}.json")
                };
                LogPath::from_commit_filename(catalog_root.clone(), version, &filename, 42, 123)
                    .unwrap()
            })
            .collect();
        let engine = PanicEngine;

        // WHEN: discovery uses the complete tail without requesting a storage handler.
        let winners = list_published_commits_and_merge_ratified_tail(
            &engine,
            &root,
            start_version,
            tail.clone(),
            Some(3),
        )
        .unwrap();

        // THEN: only the requested versions remain, with their exact catalog paths.
        assert_eq!(winners.start_version(), start_version);
        assert_eq!(winners.end_version(), 3);
        assert_eq!(
            winners
                .commits()
                .iter()
                .map(|commit| commit.file_meta())
                .collect::<Vec<_>>(),
            tail.iter()
                .skip((start_version - 1) as usize)
                .map(LogPath::file_meta)
                .collect::<Vec<_>>()
        );
    }

    #[rstest]
    #[case::published_prefix(&[0], &[1, 2], 0, true, Some(2))]
    #[case::tail_supersedes_published(&[0, 1, 2, 3], &[1, 2], 0, true, Some(2))]
    #[case::tail_below_start(&[0, 1, 2, 3], &[1, 2], 2, true, Some(2))]
    #[case::published_tail(&[0], &[1, 2], 0, false, Some(2))]
    #[case::empty_catalog_bound(&[0, 1, 2, 3], &[], 0, false, Some(2))]
    #[case::unbounded_published_tail(&[0, 1, 2, 3], &[1, 2], 0, false, None)]
    fn discovers_catalog_tail_with_actual_paths(
        #[case] published_versions: &[Version],
        #[case] catalog_versions: &[Version],
        #[case] start_version: Version,
        #[case] use_staged_paths: bool,
        #[case] max_catalog_version: Option<Version>,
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
        let engine = DelegatingEngine::new(Arc::new(PanicEngine))
            .with_storage_handler(SyncEngine::new().storage_handler());
        // WHEN: discovery merges the published files and ratified tail.
        let winners = list_published_commits_and_merge_ratified_tail(
            &engine,
            &root,
            start_version,
            ratified_commit_tail.clone(),
            max_catalog_version,
        )
        .unwrap();
        // THEN: prefetched discovery agrees, including catalog precedence and the bound.
        if let Some(latest) = max_catalog_version {
            let published = list_published_commits(
                engine.storage_handler().as_ref(),
                &root,
                start_version,
                None,
            )
            .unwrap();
            assert_eq!(
                merge_published_commits_and_ratified_tail(
                    &root,
                    start_version,
                    &published,
                    &ratified_commit_tail,
                    latest,
                )
                .unwrap(),
                winners,
            );
        }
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
    #[case::unbounded_ignores_checkpoint(&[11, 12], None, Ok(12))]
    #[case::catalog_bound(&[11, 12, 13, 14], Some(12), Ok(12))]
    #[case::complete(&[11, 12, 13], None, Ok(13))]
    #[case::gap(&[11, 13], None, Err("Table version 12 is missing"))]
    #[case::missing_catalog_end(&[11, 12], Some(13), Err("Table version 13 is missing"))]
    #[case::checkpoint_only(&[], None, Err("No table version found"))]
    #[case::missing_start(
        &[12, 13], None,
        Err("Start version 11 is not available; earliest available version is 12")
    )]
    fn discovers_only_complete_individual_commit_ranges(
        #[case] versions: &[Version],
        #[case] max_catalog_version: Option<Version>,
        #[case] expected: Result<Version, &str>,
    ) {
        // GIVEN: published commits alongside checkpoints, compacted logs, and unratified proposals.
        let directory = tempfile::tempdir().unwrap();
        let log = directory.path().join("_delta_log");
        let staged = log.join("_staged_commits");
        std::fs::create_dir_all(&staged).unwrap();
        for version in versions {
            std::fs::write(log.join(format!("{version:020}.json")), "not JSON").unwrap();
        }
        for version in [12, 13] {
            std::fs::write(log.join(format!("{version:020}.crc")), "checksum").unwrap();
        }
        std::fs::write(
            log.join("00000000000000000013.checkpoint.parquet"),
            "checkpoint",
        )
        .unwrap();
        std::fs::write(
            log.join("00000000000000000011.00000000000000000013.compacted.json"),
            "compaction",
        )
        .unwrap();
        for version in 11..=14 {
            std::fs::write(
                staged.join(format!(
                    "{version:020}.00000000-0000-4000-8000-{version:012}.json"
                )),
                "unratified",
            )
            .unwrap();
        }
        let root = Url::from_directory_path(directory.path()).unwrap();
        // WHEN: discovery lists the winning history from version 11.
        let result = list_published_commits_and_merge_ratified_tail(
            &SyncEngine::new(),
            &root,
            11,
            vec![],
            max_catalog_version,
        );
        let published = list_published_commits(
            SyncEngine::new().storage_handler().as_ref(),
            &root,
            11,
            None,
        )
        .unwrap();
        let latest = max_catalog_version
            .unwrap_or_else(|| published.last().map_or(13, |entry| entry.version()));
        let merged = merge_published_commits_and_ratified_tail(&root, 11, &published, &[], latest);
        // THEN: both paths require individual commits and exclude unratified proposals.
        for result in [result, merged] {
            match expected {
                Ok(end) => assert_eq!(
                    result
                        .unwrap()
                        .commits()
                        .iter()
                        .map(|commit| commit.version())
                        .collect::<Vec<_>>(),
                    (11..=end).collect::<Vec<_>>()
                ),
                Err(message) => assert_result_error_with_message(result, message),
            }
        }
    }

    #[rstest]
    #[case::start_above_bound(&[], Some(0), "Requested version 1 exceeds")]
    #[case::staged_without_bound(
        &[concat!("_staged_commits/00000000000000000001.",
            "00000000-0000-4000-8000-000000000001.json")],
        None, "Max catalog version is required"
    )]
    #[case::tail_below_bound(
        &[concat!("_staged_commits/00000000000000000001.",
            "00000000-0000-4000-8000-000000000001.json")],
        Some(2), "does not match max catalog version"
    )]
    #[case::tail_above_bound(
        &["00000000000000000002.json"], Some(1), "does not match max catalog version"
    )]
    #[case::gap(
        &["00000000000000000001.json", "00000000000000000003.json"], Some(3), "not contiguous"
    )]
    #[case::duplicate(
        &["00000000000000000001.json", "00000000000000000001.json"], Some(1), "not contiguous"
    )]
    #[case::unsorted(
        &["00000000000000000002.json", "00000000000000000001.json"], Some(1), "not contiguous"
    )]
    #[case::crc(&["00000000000000000001.crc"], Some(1), "only commits")]
    #[case::checkpoint(&["00000000000000000001.checkpoint.parquet"], Some(1), "only commits")]
    fn rejects_invalid_catalog_tail_before_listing(
        #[case] filenames: &[&str],
        #[case] max_catalog_version: Option<Version>,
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
        if let Some(latest) = max_catalog_version {
            assert_result_error_with_message(
                merge_published_commits_and_ratified_tail(&root, 1, &[], &tail, latest),
                message,
            );
        }
        let engine = PanicEngine;
        let result = list_published_commits_and_merge_ratified_tail(
            &engine,
            &root,
            1,
            tail,
            max_catalog_version,
        );
        assert_result_error_with_message(result, message);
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
            merge_published_commits_and_ratified_tail(&root, 1, &[], &tail, 1)
                .unwrap_err()
                .without_backtrace(),
            KernelError::InvalidLogPath(_),
        ));
        let published = vec![WinningCommit::new(tail[0].clone())];
        assert!(matches!(
            merge_published_commits_and_ratified_tail(&root, 1, &published, &[], 1)
                .unwrap_err()
                .without_backtrace(),
            KernelError::InvalidLogPath(_),
        ));
        let engine = PanicEngine;
        let result =
            list_published_commits_and_merge_ratified_tail(&engine, &root, 1, tail, Some(1));
        assert!(
            matches!(result, Err(KernelError::InvalidLogPath(_))),
            "{result:?}"
        );
    }
}
