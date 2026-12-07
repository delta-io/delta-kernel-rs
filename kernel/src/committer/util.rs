//! Lists published commits and merges ratified catalog history for an inclusive version range.

use url::Url;

use crate::log_segment::{validate_catalog_managed_log_tail, validate_catalog_version_bounds};
use crate::log_segment_files::LogSegmentFiles;
use crate::path::{LogRoot, ParsedLogPath};
use crate::utils::require;
use crate::{CommitAt, Engine, KernelError, KernelResult, LogPath, LogTail, Version};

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
/// Missing individual commits are errors; checkpoints and compacted logs cannot fill gaps.
/// This function does not read commit JSON.
pub fn list_published_commits_and_merge_ratified_tail(
    engine: &dyn Engine,
    table_root: &Url,
    start_version: Version,
    ratified_commit_tail: Vec<LogPath>,
    max_catalog_version: Option<Version>,
) -> KernelResult<LogTail> {
    let log_root = LogRoot::new(table_root.clone())?;
    let ratified_commit_tail: Vec<ParsedLogPath> =
        ratified_commit_tail.into_iter().map(Into::into).collect();
    validate_catalog_version_bounds(Some(start_version), max_catalog_version, None)?;
    validate_catalog_managed_log_tail(None, max_catalog_version, &ratified_commit_tail)?;
    for commit_path in &ratified_commit_tail {
        // A parsed log path can still belong to a different table.
        let expected_commit_path: ParsedLogPath = LogPath::from_commit_filename(
            log_root.table_root().clone(),
            commit_path.version,
            &commit_path.filename,
            commit_path.location.last_modified,
            commit_path.location.size,
        )?
        .into();
        require!(
            commit_path.location.location == expected_commit_path.location.location,
            KernelError::invalid_log_path(format!(
                "Ratified commit path {} does not match expected location {}",
                commit_path.location.location, expected_commit_path.location.location,
            ))
        );
    }

    let commit_files = LogSegmentFiles::list_commits(
        engine.storage_handler().as_ref(),
        log_root.log_root(),
        ratified_commit_tail,
        Some(start_version),
        max_catalog_version,
    )?
    .ascending_commit_files;
    let observed_end_version = max_catalog_version
        .or_else(|| commit_files.last().map(|commit_path| commit_path.version))
        .ok_or(KernelError::EmptyLog)?;
    let commits = commit_files
        .into_iter()
        .map(|commit_path| {
            Ok(CommitAt {
                version: commit_path.version,
                timestamp: commit_path.location.last_modified,
                log_path: Some(LogPath::try_new(commit_path.location)?),
            })
        })
        .collect::<KernelResult<_>>()?;
    LogTail::try_new(table_root, start_version, observed_end_version, commits)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rstest::rstest;
    use test_utils::assert_result_error_with_message;

    use super::*;
    use crate::FileMeta;
    use crate::engine::CountingEngine;
    use crate::engine::sync::SyncEngine;

    #[rstest]
    #[case::published_prefix(&[0], &[1, 2], 0, true, Some(2))]
    #[case::tail_supersedes_published(&[0, 1, 2, 3], &[1, 2], 0, true, Some(2))]
    #[case::tail_below_start(&[0, 1, 2, 3], &[1, 2], 2, true, Some(2))]
    #[case::published_tail(&[0], &[1, 2], 0, false, Some(2))]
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
        let engine = CountingEngine::new_only_storage_io(Arc::new(SyncEngine::new()));
        // WHEN: discovery merges the published files and ratified tail.
        let winners = list_published_commits_and_merge_ratified_tail(
            &engine,
            &root,
            start_version,
            ratified_commit_tail.clone(),
            max_catalog_version,
        )
        .unwrap();
        // THEN: the range is ordered and retains the catalog paths on overlap.
        assert_eq!(
            winners
                .commits()
                .iter()
                .map(|commit| commit.version)
                .collect::<Vec<_>>(),
            (start_version..=2).collect::<Vec<_>>()
        );
        for winner in winners {
            if let Some(index) = catalog_versions
                .iter()
                .position(|version| *version == winner.version)
            {
                assert_eq!(winner.log_path, Some(ratified_commit_tail[index].clone()));
                assert_eq!(winner.timestamp, 42);
            } else {
                let actual: ParsedLogPath = winner.log_path.unwrap().into();
                assert_eq!(
                    actual.location.location,
                    root.join(&format!("_delta_log/{:020}.json", winner.version))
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
        // THEN: only individual commits can cover every version through the observed end.
        match expected {
            Ok(end) => assert_eq!(
                result
                    .unwrap()
                    .commits()
                    .iter()
                    .map(|commit| commit.version)
                    .collect::<Vec<_>>(),
                (11..=end).collect::<Vec<_>>()
            ),
            Err(message) => assert_result_error_with_message(result, message),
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
        let tail = filenames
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
        let engine = CountingEngine::new_no_io(Arc::new(SyncEngine::in_memory()));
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
        let engine = CountingEngine::new_no_io(Arc::new(SyncEngine::in_memory()));
        let result =
            list_published_commits_and_merge_ratified_tail(&engine, &root, 1, tail, Some(1));
        assert!(
            matches!(result, Err(KernelError::InvalidLogPath(_))),
            "{result:?}"
        );
    }
}
