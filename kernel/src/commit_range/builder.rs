use delta_kernel_derive::internal_api;
use itertools::Itertools;
use url::Url;

use super::CommitRange;
use crate::log_segment::{
    validate_catalog_managed_log_tail, validate_commit_file_types,
    validate_commit_files_contiguous, validate_commit_files_sorted,
    validate_start_version_available,
};
use crate::log_segment_files::{
    LogSegmentFiles, list_delta_log_from_storage, should_process_log_file,
};
use crate::path::{LogPathFileType, ParsedLogPath};
use crate::snapshot::SnapshotRef;
use crate::table_root::TableLocation;
use crate::utils::require;
use crate::{Engine, KernelError, KernelResult, KernelResultIterator, LogPath, TableRoot, Version};

/// Builder for a [`CommitRange`].
///
/// Created via [`CommitRange::builder_for`] (path-based) or
/// [`CommitRange::builder_from`] (snapshot-based). Supports configuring an end version
/// and the commit ordering. Catalog-managed tables also supply the catalog-ratified log tail and
/// maximum catalog version. [`Self::build`] lists the log for a path-based builder or reuses the
/// commit-file metadata in a snapshot-based builder, then checks that the range is complete unless
/// a path-based builder disabled validation with `with_commit_range_validation`. Disabling
/// validation permits empty and reversed ranges; [`CommitRange::commits`] is unavailable on
/// such ranges. Use `into_commit_files` for ascending raw commit-file iteration.
pub struct CommitRangeBuilder {
    table_root: TableLocation,
    start_version: Version,
    end_version: Option<Version>,
    snapshot: Option<SnapshotRef>,
    commit_ordering: CommitOrdering,
    log_tail: Vec<ParsedLogPath>,
    max_catalog_version: Option<Version>,
    commit_range_validation: bool,
    fail_on_data_loss: bool,
}

impl CommitRangeBuilder {
    pub(crate) fn new_for(table_root: impl AsRef<str>, start_version: Version) -> Self {
        Self::new_for_location(
            TableLocation::Uri(table_root.as_ref().to_string()),
            start_version,
        )
    }

    pub(crate) fn new_for_root(table_root: TableRoot, start_version: Version) -> Self {
        Self::new_for_location(TableLocation::Root(table_root), start_version)
    }

    fn new_for_location(table_root: TableLocation, start_version: Version) -> Self {
        CommitRangeBuilder {
            table_root,
            start_version,
            end_version: None,
            snapshot: None,
            commit_ordering: CommitOrdering::AscendingOrder,
            log_tail: Vec::new(),
            max_catalog_version: None,
            commit_range_validation: true,
            fail_on_data_loss: true,
        }
    }

    pub(crate) fn new_from(snapshot: SnapshotRef, start_version: Version) -> Self {
        // The snapshot's root was resolved when the snapshot was built; resolving it again could
        // consult the local filesystem.
        CommitRangeBuilder {
            table_root: TableLocation::Root(TableRoot::from_resolved(
                snapshot.table_root().clone(),
            )),
            start_version,
            end_version: None,
            snapshot: Some(snapshot),
            commit_ordering: CommitOrdering::AscendingOrder,
            log_tail: Vec::new(),
            max_catalog_version: None,
            commit_range_validation: true,
            fail_on_data_loss: true,
        }
    }

    /// Pin the end of the range. Without this, the range extends to the latest committed
    /// version observed at build time, or encountered during a single-pass listing.
    pub fn with_end_version(mut self, end_version: Version) -> Self {
        self.end_version = Some(end_version);
        self
    }

    /// Set the order in which [`CommitRange::commits`] yields commits. Defaults to
    /// [`CommitOrdering::AscendingOrder`].
    pub fn with_ordering(mut self, commit_ordering: CommitOrdering) -> Self {
        self.commit_ordering = commit_ordering;
        self
    }

    /// Set the catalog-ratified commits and maximum catalog-ratified version. The entries may be
    /// staged or published commits and must be sorted in ascending, contiguous version order.
    pub fn with_log_tail(mut self, log_tail: Vec<LogPath>, max_catalog_version: Version) -> Self {
        self.log_tail = log_tail.into_iter().map(Into::into).collect();
        self.max_catalog_version = Some(max_catalog_version);
        self
    }

    /// Set the maximum version ratified by the catalog. Filesystem commits beyond this version are
    /// ignored.
    pub fn with_max_catalog_version(mut self, max_catalog_version: Version) -> Self {
        self.max_catalog_version = Some(max_catalog_version);
        self
    }

    /// Enable or disable build-time commit range validation. Defaults to `true`.
    ///
    /// When `true`, [`Self::build`] requires the requested start version to be present and the
    /// listed commits to be contiguous. When `false`, [`Self::build`] resolves range bounds
    /// without validating the start version, contiguity, or end version. The resulting range
    /// exposes its bounds and table root but does not support commit action reads. Use
    /// `into_commit_files` to iterate raw files; it requires validation to be disabled explicitly.
    /// Disabling validation is only supported for path-based builders
    /// ([`CommitRange::builder_for`]) with ascending ordering.
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    pub(crate) fn with_commit_range_validation(mut self, commit_range_validation: bool) -> Self {
        self.commit_range_validation = commit_range_validation;
        self
    }

    /// Set whether the commit-files iterator fails on missing versions. Defaults
    /// to `true`. Applies to single-pass listings with validation disabled.
    ///
    /// When `true`, a missing start version or a gap through the end version surfaces as an error
    /// when the iterator reaches it, provided an observed later commit proves the
    /// gap. Without an explicit end version or maximum catalog version, the range ends at the
    /// last listed commit, so a trailing gap cannot be detected. When `false`, available commit
    /// files are yielded across gaps.
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    pub(crate) fn with_fail_on_data_loss(mut self, fail_on_data_loss: bool) -> Self {
        self.fail_on_data_loss = fail_on_data_loss;
        self
    }

    /// Resolve commit-file metadata, validate contiguity (by default), and produce a
    /// [`CommitRange`]. A path-based builder lists `_delta_log/`; a snapshot-based builder reuses
    /// the snapshot's log segment. Neither path reads commit JSON.
    ///
    /// With commit range validation enabled, returns:
    /// - [`KernelError::CommitVersionGap`] if two listed commits have a gap between them.
    /// - [`KernelError::MissingVersion`] if the listed commits end before the requested end.
    /// - [`KernelError::StartVersionNotFound`] if the requested start is unavailable but later
    ///   versions exist. The error carries the earliest still-available version.
    /// - [`KernelError::EmptyLog`] if no commit is available in the requested range.
    /// - [`KernelError::CommitRange`] if the resolved version range is invalid (start > end).
    ///
    /// With validation disabled, the range can be used to inspect its bounds and table root, but
    /// cannot read commit actions. The end is the explicit end version, or the maximum catalog
    /// version if supplied; otherwise it is the last listed commit version, or the start version
    /// if no commits are listed. Empty and reversed ranges are allowed. Use
    /// `into_commit_files` to enumerate raw files instead.
    pub fn build(self, engine: &dyn Engine) -> KernelResult<CommitRange> {
        self.validate_supported_modes()?;

        let table_root = self.table_root.resolve()?;
        let log_root = table_root.join("_delta_log/")?;
        self.validate_inputs()?;
        let CommitRangeBuilder {
            table_root: _,
            start_version,
            end_version,
            snapshot,
            commit_ordering,
            log_tail,
            max_catalog_version,
            commit_range_validation,
            fail_on_data_loss: _,
        } = self;
        let configured_end_version = end_version.or(max_catalog_version);
        let ResolvedCommitFiles {
            mut commit_files,
            end_version,
        } = match snapshot {
            Some(snapshot) => Self::resolve_snapshot_files(
                snapshot,
                log_tail,
                start_version,
                configured_end_version,
            )?,
            None if commit_range_validation => Self::list_commit_files(
                engine,
                &log_root,
                log_tail,
                start_version,
                configured_end_version,
            )?,
            None => Self::list_relaxed_commit_files(
                engine,
                &log_root,
                log_tail,
                start_version,
                configured_end_version,
                max_catalog_version,
            )?,
        };

        validate_commit_file_types(&commit_files)?;
        if commit_range_validation {
            Self::validate_complete_range(start_version, end_version, &commit_files)?;
        }

        if commit_ordering == CommitOrdering::DescendingOrder {
            commit_files.reverse();
        }

        Ok(CommitRange {
            table_root,
            commit_files,
            start_version,
            end_version,
            commit_ordering,
            supports_commit_actions: commit_range_validation,
        })
    }

    /// Open a single-pass listing of raw commit files. Requires an ascending path-based builder
    /// with commit range validation disabled. Unlike [`Self::build`], this does not collect a range
    /// or pin the latest observed version before returning. Use [`Self::with_end_version`] for
    /// a fixed upper bound. Listing errors and proven gaps are reported as the iterator
    /// advances; a [`KernelError::CommitVersionGap`] carries both the expected and observed
    /// versions. Iteration ends after the first error. Unlike a validated build, listing exhaustion
    /// does not prove a missing start or end version, and empty or reversed ranges are accepted.
    /// Explicitly disabling validation makes this difference a caller choice. Dropping the
    /// iterator early drops the underlying listing.
    ///
    /// Kernel does not buffer discovered files across calls. The storage handler may buffer or
    /// sort the listing, and an explicitly supplied catalog tail is held by the iterator.
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    pub(crate) fn into_commit_files(
        self,
        engine: &dyn Engine,
    ) -> KernelResult<impl KernelResultIterator<ParsedLogPath> + use<>> {
        require!(
            !self.commit_range_validation,
            KernelError::CommitRange(
                "Single-pass commit file listing requires disabled commit range validation".into()
            )
        );
        self.validate_supported_modes()?;
        self.validate_inputs()?;
        let log_root = self.table_root.resolve()?.join("_delta_log/")?;
        let configured_end = self.end_version.or(self.max_catalog_version);
        let listing_cap = if !self.fail_on_data_loss {
            configured_end
                .filter(|end| self.start_version <= *end)
                .or(self.max_catalog_version)
        } else {
            self.max_catalog_version
        };
        let files = Self::relaxed_commit_listing(
            engine,
            &log_root,
            self.log_tail,
            self.start_version,
            configured_end,
            self.max_catalog_version,
            listing_cap,
        )?;
        Ok(check_commit_files(
            files,
            self.start_version,
            self.fail_on_data_loss,
        ))
    }

    fn validate_supported_modes(&self) -> KernelResult<()> {
        if self.snapshot.is_some() && !self.commit_range_validation {
            return Err(KernelError::CommitRange(
                "Disabling commit range validation is only supported for path-based commit ranges"
                    .to_string(),
            ));
        }
        if self.commit_ordering == CommitOrdering::DescendingOrder && !self.commit_range_validation
        {
            return Err(KernelError::CommitRange(
                "Disabling commit range validation requires ascending commit ordering".to_string(),
            ));
        }
        Ok(())
    }

    fn validate_inputs(&self) -> KernelResult<()> {
        if self.commit_range_validation
            && let Some(end_version) = self.end_version
        {
            validate_version_range(self.start_version, end_version)?;
        }
        self.validate_catalog_managed_inputs()
    }

    fn resolve_snapshot_files(
        snapshot: SnapshotRef,
        log_tail: Vec<ParsedLogPath>,
        start_version: Version,
        configured_end_version: Option<Version>,
    ) -> KernelResult<ResolvedCommitFiles> {
        let log_segment = snapshot.log_segment();
        let end_version = configured_end_version.unwrap_or(log_segment.end_version);
        let tail_start_version = log_tail.first().map(|path| path.version);
        let mut commit_files: Vec<_> = log_segment
            .listed
            .ascending_commit_files
            .iter()
            .filter(|path| tail_start_version.is_none_or(|version| path.version < version))
            .cloned()
            .chain(log_tail)
            .filter(|path| path.version >= start_version && path.version <= end_version)
            .collect();
        commit_files.sort_unstable_by_key(|path| path.version);
        Ok(ResolvedCommitFiles {
            commit_files,
            end_version,
        })
    }

    fn list_commit_files(
        engine: &dyn Engine,
        log_root: &Url,
        log_tail: Vec<ParsedLogPath>,
        start_version: Version,
        configured_end_version: Option<Version>,
    ) -> KernelResult<ResolvedCommitFiles> {
        let commit_files = LogSegmentFiles::list_commits(
            engine.storage_handler().as_ref(),
            log_root,
            log_tail,
            Some(start_version),
            configured_end_version,
        )?
        .ascending_commit_files;
        let last_version = commit_files.last().ok_or(KernelError::EmptyLog)?.version;
        let end_version = configured_end_version.unwrap_or(last_version);
        Ok(ResolvedCommitFiles {
            commit_files,
            end_version,
        })
    }

    fn list_relaxed_commit_files(
        engine: &dyn Engine,
        log_root: &Url,
        log_tail: Vec<ParsedLogPath>,
        start_version: Version,
        configured_end_version: Option<Version>,
        max_catalog_version: Option<Version>,
    ) -> KernelResult<ResolvedCommitFiles> {
        let files = Self::relaxed_commit_listing(
            engine,
            log_root,
            log_tail,
            start_version,
            configured_end_version,
            max_catalog_version,
            max_catalog_version,
        )?;
        let mut commit_files = Vec::new();
        for entry in files {
            if let ListedCommit::File(file) = entry? {
                commit_files.push(file);
            }
        }
        let end_version = configured_end_version
            .or_else(|| commit_files.last().map(|file| file.version))
            .unwrap_or(start_version);
        Ok(ResolvedCommitFiles {
            commit_files,
            end_version,
        })
    }

    fn relaxed_commit_listing(
        engine: &dyn Engine,
        log_root: &Url,
        log_tail: Vec<ParsedLogPath>,
        start_version: Version,
        configured_end_version: Option<Version>,
        max_catalog_version: Option<Version>,
        listing_cap: Option<Version>,
    ) -> KernelResult<impl KernelResultIterator<ListedCommit> + use<>> {
        let tail_start = log_tail
            .iter()
            .find(|file| file.version >= start_version)
            .map(|file| file.version);
        let storage = engine.storage_handler();
        let files = list_delta_log_from_storage(
            storage.as_ref(),
            log_root,
            start_version,
            listing_cap.unwrap_or(Version::MAX),
        )?
        .take_while(move |file| match file {
            Ok(file) => tail_start.is_none_or(|start| file.version < start),
            Err(_) => true,
        })
        .filter_map(|file| match file {
            Ok(file) if file.file_type == LogPathFileType::Commit => {
                should_process_log_file(&file);
                Some(Ok(file))
            }
            Ok(_) => None,
            Err(err) => Some(Err(err)),
        })
        .chain(
            log_tail
                .into_iter()
                .filter(move |file| {
                    file.version >= start_version
                        && max_catalog_version.is_none_or(|max| file.version <= max)
                })
                .map(Ok),
        );
        // Stop on the end itself, or keep just the version of the first later commit as evidence.
        Ok(files
            .take_while_inclusive(move |file| {
                file.as_ref()
                    .is_ok_and(|f| configured_end_version.is_none_or(|end| f.version < end))
            })
            .map_ok(move |file| {
                if configured_end_version.is_some_and(|end| file.version > end) {
                    ListedCommit::BeyondEnd(file.version)
                } else {
                    ListedCommit::File(file)
                }
            }))
    }

    fn validate_complete_range(
        start_version: Version,
        end_version: Version,
        commit_files: &[ParsedLogPath],
    ) -> KernelResult<()> {
        validate_start_version_available(start_version, commit_files.first())?;
        validate_commit_files_sorted(commit_files)?;
        validate_commit_files_contiguous(commit_files)?;
        let last_version = commit_files.last().ok_or(KernelError::EmptyLog)?.version;
        validate_terminal_commit_available(end_version, last_version)
    }

    fn validate_catalog_managed_inputs(&self) -> KernelResult<()> {
        validate_catalog_managed_log_tail(
            Some(self.start_version),
            self.end_version,
            self.max_catalog_version,
            &self.log_tail,
        )
    }
}

/// Direction in which [`CommitRange::commits`] yields commits.
/// Default is [`CommitOrdering::AscendingOrder`]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitOrdering {
    /// Yield commits in increasing version order (e.g. `v=0, v=1, v=2, ...`).
    AscendingOrder,
    /// Yield commits in decreasing version order (e.g. `v=N, v=N-1, ..., v=0`).
    DescendingOrder,
}

/// The first commit beyond a requested end can prove a gap, but must never be yielded.
enum ListedCommit {
    File(ParsedLogPath),
    BeyondEnd(Version),
}

/// Check both files and gap evidence before discarding the latter. A prefix ending at storage
/// exhaustion is valid: only an observed commit can prove a missing version.
#[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
fn check_commit_files(
    files: impl KernelResultIterator<ListedCommit>,
    start: Version,
    fail_on_data_loss: bool,
) -> impl KernelResultIterator<ParsedLogPath> {
    let mut expected = Some(start);
    let mut check_entry = move |entry| -> KernelResult<Option<ParsedLogPath>> {
        let (version, file) = match entry {
            ListedCommit::File(file) => (file.version, Some(file)),
            ListedCommit::BeyondEnd(version) => (version, None),
        };
        if fail_on_data_loss && let Some(missing) = expected.filter(|v| *v != version) {
            return Err(if missing == start {
                KernelError::StartVersionNotFound {
                    requested: start,
                    earliest: version,
                }
            } else {
                KernelError::CommitVersionGap {
                    expected: missing,
                    observed: version,
                }
            });
        }
        expected = version.checked_add(1);
        Ok(file)
    };
    files
        .map_while(move |entry| match entry {
            Ok(entry) => check_entry(entry).transpose(),
            Err(error) => Some(Err(error)),
        })
        .take_while_inclusive(KernelResult::is_ok)
        .fuse()
}

struct ResolvedCommitFiles {
    commit_files: Vec<ParsedLogPath>,
    end_version: Version,
}

fn validate_version_range(start: Version, end: Version) -> KernelResult<()> {
    if start > end {
        return Err(KernelError::CommitRange(format!(
            "start_version ({start}) must be <= end_version ({end})",
        )));
    }

    Ok(())
}

fn validate_terminal_commit_available(end: Version, available_end: Version) -> KernelResult<()> {
    if available_end < end {
        let missing_version = available_end.checked_add(1).ok_or_else(|| {
            KernelError::internal_error(
                "Commit version overflow while validating the end of a commit range",
            )
        })?;
        return Err(KernelError::MissingVersion(missing_version));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use test_utils::{
        assert_result_error_with_message, compacted_log_path_for_versions, delta_path_for_version,
    };

    use super::*;
    use crate::commit_range::DeltaAction;
    use crate::engine::DelegatingEngine;
    use crate::engine::sync::SyncEngine;
    use crate::path::LogPathFileType;
    use crate::utils::FoldWithOption as _;
    use crate::{Engine, FileMeta, KernelResultIterator, LogPath, Snapshot, StorageHandler};

    #[derive(Default)]
    struct TestStorageHandler {
        files: Option<Vec<FileMeta>>,
        pulls: Arc<AtomicUsize>,
        listing_error: Option<&'static str>,
        expected_end: Option<Version>,
    }

    impl StorageHandler for TestStorageHandler {
        fn list_from(
            &self,
            path: &Url,
            end: Option<&Url>,
        ) -> KernelResult<Box<dyn KernelResultIterator<FileMeta>>> {
            let files = self.files.clone().expect("unexpected storage listing");
            assert!(
                files
                    .iter()
                    .all(|file| file.location.as_str() >= path.as_str())
            );
            if let Some(expected) = self.expected_end {
                let suffix = if expected == Version::MAX {
                    ":".to_string()
                } else {
                    format!("{:020}", expected + 1)
                };
                assert_eq!(
                    end.unwrap().path().rsplit('/').next(),
                    Some(suffix.as_str())
                );
            }
            let end = end.map(|end| end.as_str().to_string());
            let excluded = files.iter().any(|file| {
                end.as_ref()
                    .is_some_and(|end| file.location.as_str() >= end.as_str())
            });
            let in_range = files.into_iter().filter(move |file| {
                end.as_ref()
                    .is_none_or(|end| file.location.as_str() < end.as_str())
            });
            let pulls = self.pulls.clone();
            let counted = in_range.inspect(move |_| {
                pulls.fetch_add(1, Ordering::Relaxed);
            });
            let error = self.listing_error.map(|msg| Err(KernelError::generic(msg)));
            Ok(Box::new(
                counted.map(Ok).chain(error).chain(
                    std::iter::once_with(|| {
                        panic!(
                            "listing must stop at the requested end or the first commit after it"
                        )
                    })
                    .take(usize::from(!excluded)),
                ),
            ))
        }

        fn read_files(
            &self,
            _files: Vec<crate::FileSlice>,
        ) -> KernelResult<Box<dyn KernelResultIterator<bytes::Bytes>>> {
            panic!("commit range construction must not read files");
        }

        fn copy_atomic(&self, _src: &Url, _dest: &Url) -> KernelResult<()> {
            panic!("unexpected copy");
        }

        fn put(&self, _path: &Url, _data: bytes::Bytes, _overwrite: bool) -> KernelResult<()> {
            panic!("unexpected write");
        }

        fn head(&self, _path: &Url) -> KernelResult<FileMeta> {
            panic!("unexpected head");
        }

        fn delete(&self, _path: &Url) -> KernelResult<()> {
            panic!("unexpected delete");
        }
    }

    /// `table-with-dv-small` has versions 0 and 1 (snapshot version = 1).
    fn dv_small_table_root() -> Url {
        let path =
            std::fs::canonicalize(PathBuf::from("./tests/data/table-with-dv-small/")).unwrap();
        Url::from_directory_path(path).unwrap()
    }

    fn staged_commit(table_root: &Url, version: Version) -> LogPath {
        LogPath::staged_commit(
            table_root.clone(),
            &format!("{version:020}.00000000-0000-4000-8000-{version:012}.json"),
            0,
            1,
        )
        .unwrap()
    }

    #[test]
    fn test_build_path_based_succeeds() {
        let table_root = dv_small_table_root();
        let engine = SyncEngine::new();
        let range = CommitRange::builder_for(table_root.as_str(), 0)
            .with_end_version(1)
            .build(&engine)
            .unwrap();

        assert_eq!(range.start_version(), 0);
        assert_eq!(range.end_version(), 1);
        assert_eq!(range.table_root().as_str(), table_root.as_str());
    }

    #[test]
    fn test_build_snapshot_based_succeeds() {
        let table_root = dv_small_table_root();
        let engine = SyncEngine::new();
        let snapshot = Snapshot::builder_for(table_root.as_str())
            .build(&engine)
            .unwrap();
        let snapshot_version = snapshot.version();

        let range = CommitRange::builder_from(snapshot, 0)
            .build(&engine)
            .unwrap();

        // Without an explicit end version, the range resolves to the snapshot's version.
        assert_eq!(range.start_version(), 0);
        assert_eq!(range.end_version(), snapshot_version);
    }

    #[test]
    fn test_build_snapshot_based_rejects_disabled_validation() {
        let table_root = dv_small_table_root();
        let engine = SyncEngine::new();
        let snapshot = Snapshot::builder_for(table_root.as_str())
            .build(&engine)
            .unwrap();

        let result = CommitRange::builder_from(snapshot, 0)
            .with_commit_range_validation(false)
            .build(&engine);

        assert!(
            matches!(result, Err(KernelError::CommitRange(_))),
            "expected CommitRange error"
        );
        assert_result_error_with_message(result, "only supported for path-based commit ranges");
    }

    #[test]
    fn test_build_path_based_rejects_disabled_validation_with_descending_ordering() {
        let table_root = dv_small_table_root();
        let engine = SyncEngine::new();
        let result = CommitRange::builder_for(table_root.as_str(), 0)
            .with_ordering(CommitOrdering::DescendingOrder)
            .with_commit_range_validation(false)
            .build(&engine);

        assert!(
            matches!(result, Err(KernelError::CommitRange(_))),
            "expected CommitRange error"
        );
        assert_result_error_with_message(result, "requires ascending commit ordering");
    }

    #[test]
    fn test_build_relaxed_allows_no_listed_commits() {
        let table_root = dv_small_table_root();
        let engine = SyncEngine::new();
        let range = CommitRange::builder_for(table_root.as_str(), 5)
            .with_commit_range_validation(false)
            .build(&engine)
            .unwrap();

        assert!(range.commit_files.is_empty());
        assert_eq!(range.end_version(), range.start_version());
    }

    #[rstest::rstest]
    #[case::probe_excluded(Some(7), &[5, 6], 7)]
    #[case::unbounded_uses_last(None, &[5, 6, 8], 8)]
    #[tokio::test]
    async fn relaxed_build_resolves_files_and_end(
        #[case] end: Option<Version>,
        #[case] expected_versions: &[Version],
        #[case] expected_end: Version,
    ) {
        // GIVEN: a log with a gap at v7 and a later commit at v8.
        let (engine, table_root) =
            crate::commit_range::tests::engine_with_commits(&[(5, ""), (6, ""), (8, "")]).await;

        // WHEN: build a range without validating its completeness.
        let range = CommitRange::builder_for(table_root, 5)
            .with_commit_range_validation(false)
            .fold_with(end, CommitRangeBuilder::with_end_version)
            .build(engine.as_ref())
            .unwrap();

        // THEN: commits beyond the bound are excluded and the end follows the configured bound
        // or the last listed commit.
        let versions: Vec<_> = range.commit_files.iter().map(|file| file.version).collect();
        assert_eq!(versions, expected_versions);
        assert_eq!(range.start_version(), 5);
        assert_eq!(range.end_version(), expected_end);
        assert_eq!(range.table_root().as_str(), table_root);
    }

    #[rstest::rstest]
    #[case::empty_unbounded(5, None, "No table version found.")]
    #[case::empty_bounded(5, Some(7), "No table version found.")]
    #[case::reversed(1, Some(0), "start_version (1) must be <= end_version (0)")]
    #[case::missing_end(0, Some(2), "version 2 is missing")]
    fn test_validated_build_preserves_range_errors(
        #[case] start_version: Version,
        #[case] end_version: Option<Version>,
        #[case] message: &str,
    ) {
        let result = CommitRange::builder_for(dv_small_table_root(), start_version)
            .fold_with(end_version, CommitRangeBuilder::with_end_version)
            .build(&SyncEngine::new());
        assert_result_error_with_message(result, message);
    }

    #[rstest::rstest]
    #[case::validation_enabled(
        true,
        false,
        CommitOrdering::AscendingOrder,
        "requires disabled commit range validation"
    )]
    #[case::snapshot_based(
        false,
        true,
        CommitOrdering::AscendingOrder,
        "only supported for path-based commit ranges"
    )]
    #[case::descending(
        false,
        false,
        CommitOrdering::DescendingOrder,
        "requires ascending commit ordering"
    )]
    fn single_pass_rejects_unsupported_modes(
        #[case] validation: bool,
        #[case] from_snapshot: bool,
        #[case] ordering: CommitOrdering,
        #[case] message: &str,
    ) {
        // GIVEN: a builder configured with an unsupported listing mode.
        let table_root = dv_small_table_root();
        let engine = SyncEngine::new();
        let builder = if from_snapshot {
            let snapshot = Snapshot::builder_for(&table_root).build(&engine).unwrap();
            CommitRange::builder_from(snapshot, 0)
        } else {
            CommitRange::builder_for(&table_root, 0)
        };

        // WHEN: the caller opens the single-pass listing.
        let result = builder
            .with_ordering(ordering)
            .with_commit_range_validation(validation)
            .into_commit_files(&engine);

        // THEN: the mode error is returned before an iterator is handed out.
        assert!(matches!(
            result.as_ref().err().unwrap().without_backtrace(),
            KernelError::CommitRange(_)
        ));
        assert_result_error_with_message(result, message);
    }

    #[rstest::rstest]
    #[case::cap_below_storage_head(0, &[], &[(0, LogPathFileType::Commit)])]
    #[case::catalog_replaces_v1_and_adds_v2(2, &[1, 2], &[(0, LogPathFileType::Commit), (1, LogPathFileType::StagedCommit), (2, LogPathFileType::StagedCommit)])]
    fn single_pass_uses_catalog_bound_without_an_explicit_end(
        #[case] max: Version,
        #[case] staged: &[Version],
        #[case] expected: &[(Version, LogPathFileType)],
    ) {
        // GIVEN: storage has v0 and v1; the catalog supplies the upper bound and any staged
        // commits.
        let table_root = dv_small_table_root();
        let tail = staged
            .iter()
            .map(|v| staged_commit(&table_root, *v))
            .collect();
        let builder = CommitRange::builder_for(&table_root, 0)
            .with_commit_range_validation(false)
            .with_log_tail(tail, max);

        // WHEN: list without setting an end version.
        let actual: Vec<_> = builder
            .into_commit_files(&SyncEngine::new())
            .unwrap()
            .map(|file| {
                let file = file.unwrap();
                (file.version, file.file_type)
            })
            .collect();

        // THEN: only ratified versions appear, and a staged commit wins over its published copy.
        assert_eq!(actual, expected);
    }

    #[rstest::rstest]
    fn single_pass_stops_at_catalog_watermark_without_explicit_end(
        #[values(false, true)] fail_on_data_loss: bool,
    ) {
        // GIVEN: storage has v5 and v6 and panics if polled after the catalog watermark.
        let table_root = dv_small_table_root();
        let files = [5, 6]
            .into_iter()
            .map(|version| {
                let path = delta_path_for_version(version, "json");
                FileMeta::new(table_root.join(path.as_ref()).unwrap(), 0, 1)
            })
            .collect();
        let storage = Arc::new(TestStorageHandler {
            files: Some(files),
            expected_end: Some(6),
            ..Default::default()
        });
        let engine = DelegatingEngine::new(Arc::new(SyncEngine::new()))
            .with_storage_handler(storage.clone());

        // WHEN: consume a cursor with only the catalog watermark set.
        let mut files = CommitRange::builder_for(&table_root, 5)
            .with_commit_range_validation(false)
            .with_fail_on_data_loss(fail_on_data_loss)
            .with_max_catalog_version(6)
            .into_commit_files(&engine)
            .unwrap();

        // THEN: both files are returned and exhaustion never polls storage again.
        assert_eq!(files.next().unwrap().unwrap().version, 5);
        assert_eq!(files.next().unwrap().unwrap().version, 6);
        assert!(files.next().is_none());
        assert!(files.next().is_none());
        assert_eq!(storage.pulls.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn single_pass_stops_after_a_storage_error() {
        // GIVEN: storage yields v0, then fails, and panics if polled past the error.
        let table_root = dv_small_table_root();
        let path = delta_path_for_version(0, "json");
        let file = FileMeta::new(table_root.join(path.as_ref()).unwrap(), 0, 1);
        let engine = DelegatingEngine::new(Arc::new(SyncEngine::new())).with_storage_handler(
            Arc::new(TestStorageHandler {
                files: Some(vec![file]),
                listing_error: Some("listing interrupted"),
                ..Default::default()
            }),
        );

        // WHEN: the cursor opens and returns the valid prefix.
        let mut files = CommitRange::builder_for(&table_root, 0)
            .with_commit_range_validation(false)
            .into_commit_files(&engine)
            .unwrap();
        assert_eq!(files.next().unwrap().unwrap().version, 0);

        // THEN: the next advance reports the storage error and later advances never poll storage.
        assert_result_error_with_message(files.next().unwrap(), "listing interrupted");
        assert!(files.next().is_none());
        assert!(files.next().is_none());
    }

    #[test]
    fn single_pass_can_stop_before_the_next_storage_entry() {
        // GIVEN: storage returns the first commit and panics if the listing is advanced again.
        let table_root = dv_small_table_root();
        let path = delta_path_for_version(0, "json");
        let file = FileMeta::new(table_root.join(path.as_ref()).unwrap(), 0, 1);
        let storage = Arc::new(TestStorageHandler {
            files: Some(vec![file]),
            ..Default::default()
        });
        let engine = DelegatingEngine::new(Arc::new(SyncEngine::new()))
            .with_storage_handler(storage.clone());

        // WHEN: a caller opens a listing with no end version and only needs the first commit.
        let mut files = CommitRange::builder_for(&table_root, 0)
            .with_commit_range_validation(false)
            .into_commit_files(&engine)
            .unwrap();

        // THEN: opening reads no entries, and stopping after one does not drain the suffix.
        assert_eq!(storage.pulls.load(Ordering::Relaxed), 0);
        assert_eq!(files.next().unwrap().unwrap().version, 0);
        drop(files);
        assert_eq!(storage.pulls.load(Ordering::Relaxed), 1);
    }

    #[rstest::rstest]
    #[case::relaxed_streaming(false, None, 7)]
    #[case::strict_streaming(true, None, Version::MAX)]
    #[case::relaxed_streaming_catalog(false, Some(10), 7)]
    #[case::strict_streaming_catalog(true, Some(10), 10)]
    fn listing_bound_preserves_gap_evidence_when_needed(
        #[case] fail_on_data_loss: bool,
        #[case] max_catalog: Option<Version>,
        #[case] expected_bound: Version,
    ) {
        // GIVEN: v7 is missing and v8 can prove the gap if the listing reaches it.
        let table_root = dv_small_table_root();
        let files = [5, 6, 8]
            .into_iter()
            .map(|version| {
                let path = delta_path_for_version(version, "json");
                FileMeta::new(table_root.join(path.as_ref()).unwrap(), 0, 1)
            })
            .collect();
        let engine = DelegatingEngine::new(Arc::new(SyncEngine::new())).with_storage_handler(
            Arc::new(TestStorageHandler {
                files: Some(files),
                expected_end: Some(expected_bound),
                ..Default::default()
            }),
        );
        let builder = CommitRange::builder_for(&table_root, 5)
            .with_end_version(7)
            .with_commit_range_validation(false)
            .with_fail_on_data_loss(fail_on_data_loss)
            .fold_with(max_catalog, CommitRangeBuilder::with_max_catalog_version);

        // WHEN: open the direct iterator.
        let mut files = builder.into_commit_files(&engine).unwrap();

        // THEN: strict iteration reports the proven gap; relaxed iteration yields the prefix.
        assert_eq!(files.next().unwrap().unwrap().version, 5);
        assert_eq!(files.next().unwrap().unwrap().version, 6);
        if fail_on_data_loss {
            assert!(matches!(
                files.next().unwrap().unwrap_err().without_backtrace(),
                KernelError::CommitVersionGap {
                    expected: 7,
                    observed: 8
                }
            ));
        }
        assert!(files.next().is_none());
        assert!(files.next().is_none());
    }

    #[rstest::rstest]
    #[case::reversed_without_catalog(Some(5), None, Version::MAX)]
    #[case::reversed_with_catalog(Some(5), Some(10), 10)]
    #[case::unbounded_without_catalog(None, None, Version::MAX)]
    #[case::unbounded_with_catalog(None, Some(10), 10)]
    fn relaxed_streaming_uses_catalog_cap_when_end_is_reversed_or_absent(
        #[case] end: Option<Version>,
        #[case] max_catalog: Option<Version>,
        #[case] expected_bound: Version,
    ) {
        // GIVEN: storage holds v8 past start v7 and the handler checks the listing bound.
        let table_root = dv_small_table_root();
        let path = delta_path_for_version(8, "json");
        let engine = DelegatingEngine::new(Arc::new(SyncEngine::new())).with_storage_handler(
            Arc::new(TestStorageHandler {
                files: Some(vec![FileMeta::new(
                    table_root.join(path.as_ref()).unwrap(),
                    0,
                    1,
                )]),
                expected_end: Some(expected_bound),
                ..Default::default()
            }),
        );
        // WHEN: open a relaxed listing with a reversed or absent end.
        let builder = CommitRange::builder_for(&table_root, 7)
            .with_commit_range_validation(false)
            .with_fail_on_data_loss(false)
            .fold_with(end, CommitRangeBuilder::with_end_version)
            .fold_with(max_catalog, CommitRangeBuilder::with_max_catalog_version);
        let mut files = builder.into_commit_files(&engine).unwrap();

        // THEN: a reversed range yields nothing; an unbounded range yields v8.
        if end.is_some() {
            assert!(files.next().is_none());
        } else {
            assert_eq!(files.next().unwrap().unwrap().version, 8);
        }
    }

    #[rstest::rstest]
    #[case::filesystem_reaches_end(&[5, 6, 7], 5, 7, &[], &[5, 6, 7])]
    #[case::filesystem_probe(&[5, 6, 8], 5, 7, &[], &[5, 6])]
    #[case::catalog_probe(&[5, 6, 9], 5, 7, &[8, 9], &[5, 6])]
    #[case::catalog_supplies_end(&[5, 6, 9], 5, 7, &[7, 8, 9], &[5, 6, 7])]
    #[case::catalog_overrides_filesystem(&[5, 6, 7], 5, 7, &[6, 7, 8], &[5, 6, 7])]
    #[case::catalog_supplies_reversed_start(&[8], 7, 5, &[7, 8], &[])]
    fn test_relaxed_listing_stops_at_end_or_first_later_commit(
        #[case] filesystem_versions: &[Version],
        #[case] start: Version,
        #[case] end: Version,
        #[case] tail_versions: &[Version],
        #[case] expected_versions: &[Version],
        #[values(false, true)] include_non_commit_files: bool,
    ) {
        let table_root = dv_small_table_root();
        let mut paths: Vec<_> = filesystem_versions
            .iter()
            .map(|version| delta_path_for_version(*version, "json"))
            .collect();
        if include_non_commit_files {
            paths.extend([
                delta_path_for_version(start, "checkpoint.parquet"),
                delta_path_for_version(start, "crc"),
                compacted_log_path_for_versions(start, 9, "json"),
            ]);
            paths.sort();
        }
        let files = paths
            .iter()
            .map(|path| FileMeta::new(table_root.join(path.as_ref()).unwrap(), 0, 1))
            .collect();
        let engine = DelegatingEngine::new(Arc::new(SyncEngine::new())).with_storage_handler(
            Arc::new(TestStorageHandler {
                files: Some(files),
                ..Default::default()
            }),
        );
        let tail: Vec<_> = tail_versions
            .iter()
            .map(|version| staged_commit(&table_root, *version))
            .collect();
        let files = CommitRange::builder_for(&table_root, start)
            .with_end_version(end)
            .with_commit_range_validation(false)
            .with_fail_on_data_loss(false)
            .fold_with(tail_versions.last(), |builder, max| {
                builder.with_log_tail(tail, *max)
            })
            .into_commit_files(&engine)
            .unwrap();

        let files: Vec<_> = files.map(|file| file.unwrap()).collect();
        let versions: Vec<_> = files.iter().map(|file| file.version).collect();
        assert_eq!(versions, expected_versions);
        // Catalog priority: in-range versions covered by the tail come from the tail.
        assert!(files.iter().all(|file| {
            (file.file_type == LogPathFileType::StagedCommit)
                == tail_versions.contains(&file.version)
        }));
    }

    #[rstest::rstest]
    #[case::start_past_snapshot_version(5, None, None)]
    #[case::end_past_snapshot_version(0, Some(99), Some(2))]
    #[case::start_error_precedes_end_error(5, Some(99), None)]
    fn test_build_snapshot_based_reports_unavailable_version(
        #[case] start: Version,
        #[case] end: Option<Version>,
        #[case] expected_missing_version: Option<Version>,
    ) {
        let table_root = dv_small_table_root();
        let engine = SyncEngine::new();
        let snapshot = Snapshot::builder_for(table_root.as_str())
            .build(&engine)
            .unwrap();
        let err = CommitRange::builder_from(snapshot, start)
            .fold_with(end, CommitRangeBuilder::with_end_version)
            .build(&engine)
            .expect_err("must error");
        match expected_missing_version {
            Some(version) => {
                assert!(matches!(err, KernelError::MissingVersion(v) if v == version));
            }
            None => assert!(matches!(err, KernelError::EmptyLog)),
        }
    }

    #[test]
    fn test_build_snapshot_based_preserves_explicit_reversed_range_error() {
        let table_root = dv_small_table_root();
        let engine = SyncEngine::new();
        let snapshot = Snapshot::builder_for(table_root.as_str())
            .build(&engine)
            .unwrap();
        let err = CommitRange::builder_from(snapshot, 1)
            .with_end_version(0)
            .build(&engine)
            .expect_err("must error");
        assert!(matches!(
            err,
            KernelError::CommitRange(message)
                if message.contains("start_version (1) must be <= end_version (0)")
        ));
    }

    #[test]
    fn test_build_snapshot_based_reports_start_trimmed_by_checkpoint() {
        let path = std::fs::canonicalize(PathBuf::from(
            "./tests/data/with_checkpoint_no_last_checkpoint/",
        ))
        .unwrap();
        let table_root = Url::from_directory_path(path).unwrap();
        let engine = SyncEngine::new();
        let snapshot = Snapshot::builder_for(table_root.as_str())
            .build(&engine)
            .unwrap();

        let err = CommitRange::builder_from(snapshot, 1)
            .build(&engine)
            .expect_err("commit at version 1 must be unavailable after checkpoint filtering");
        assert!(matches!(
            err,
            KernelError::StartVersionNotFound {
                requested: 1,
                earliest: 3
            }
        ));
    }

    #[test]
    fn test_build_snapshot_based_with_explicit_end_version() {
        let table_root = dv_small_table_root();
        let engine = SyncEngine::new();
        let snapshot = Snapshot::builder_for(table_root.as_str())
            .build(&engine)
            .unwrap();
        let range = CommitRange::builder_from(snapshot, 0)
            .with_end_version(0)
            .build(&engine)
            .unwrap();
        assert_eq!(
            range.end_version(),
            0,
            "explicit end_version must be honored",
        );
    }

    #[test]
    fn test_build_path_based_without_end_version_extends_to_latest() {
        let table_root = dv_small_table_root();
        let engine = SyncEngine::new();
        let range = CommitRange::builder_for(table_root.as_str(), 0)
            .build(&engine)
            .unwrap();
        assert_eq!(range.start_version(), 0);
        assert_eq!(
            range.end_version(),
            1,
            "table-with-dv-small latest commit is v=1"
        );
    }

    #[test]
    fn test_build_catalog_managed_range_includes_unpublished_staged_commit() {
        let table_root = dv_small_table_root();
        let engine = SyncEngine::new();
        let range = CommitRange::builder_for(table_root.as_str(), 0)
            .with_log_tail(vec![staged_commit(&table_root, 1)], 1)
            .build(&engine)
            .unwrap();

        assert_eq!(range.end_version(), 1);
        assert_eq!(range.commit_files.len(), 2);
        assert_eq!(range.commit_files[1].version, 1);
        assert_eq!(
            range.commit_files[1].file_type,
            LogPathFileType::StagedCommit
        );
    }

    #[test]
    fn test_build_snapshot_based_merges_catalog_log_tail_without_listing() {
        let table_root = dv_small_table_root();
        let engine = SyncEngine::new();
        let snapshot = Snapshot::builder_for(table_root.as_str())
            .at_version(0)
            .build(&engine)
            .unwrap();
        let engine = DelegatingEngine::new(Arc::new(engine))
            .with_storage_handler(Arc::new(TestStorageHandler::default()));
        let range = CommitRange::builder_from(snapshot, 0)
            .with_log_tail(vec![staged_commit(&table_root, 1)], 1)
            .build(&engine)
            .unwrap();

        assert_eq!(range.end_version(), 1);
        assert_eq!(range.commit_files.len(), 2);
        assert_eq!(
            range.commit_files[1].file_type,
            LogPathFileType::StagedCommit
        );
    }

    #[rstest::rstest]
    #[case::range_ends_at_tail(None)]
    #[case::range_ends_before_tail(Some(2))]
    fn test_build_snapshot_based_classifies_catalog_tail_gap(#[case] end_version: Option<Version>) {
        let table_root = dv_small_table_root();
        let engine = SyncEngine::new();
        let snapshot = Snapshot::builder_for(table_root.as_str())
            .build(&engine)
            .unwrap();
        let err = CommitRange::builder_from(snapshot, 0)
            .with_log_tail(vec![staged_commit(&table_root, 3)], 3)
            .fold_with(end_version, CommitRangeBuilder::with_end_version)
            .build(&engine)
            .unwrap_err();

        match end_version {
            None => assert!(matches!(
                err,
                KernelError::CommitVersionGap {
                    expected: 2,
                    observed: 3
                }
            )),
            Some(_) => assert!(matches!(err, KernelError::MissingVersion(2))),
        }
    }

    #[rstest::rstest]
    #[case::duplicate_versions(&[0, 0, 1])]
    #[case::out_of_order(&[0, 2, 1])]
    fn test_validate_complete_range_rejects_unsorted_commits(#[case] versions: &[Version]) {
        let table_root = dv_small_table_root();
        let commit_files = versions
            .iter()
            .map(|version| ParsedLogPath::from(staged_commit(&table_root, *version)))
            .collect::<Vec<_>>();

        assert!(matches!(
            CommitRangeBuilder::validate_complete_range(0, 1, &commit_files),
            Err(KernelError::InvalidLogSegment(_))
        ));
    }

    #[rstest::rstest]
    #[case::extends_snapshot(None, 2)]
    #[case::trims_tail(Some(1), 1)]
    fn test_build_snapshot_based_catalog_tail_supersedes_published_commit(
        #[case] end_version: Option<Version>,
        #[case] expected_end: Version,
    ) {
        let table_root = dv_small_table_root();
        let engine = SyncEngine::new();
        let snapshot = Snapshot::builder_for(table_root.as_str())
            .build(&engine)
            .unwrap();
        let range = CommitRange::builder_from(snapshot, 0)
            .with_log_tail(
                vec![staged_commit(&table_root, 1), staged_commit(&table_root, 2)],
                2,
            )
            .fold_with(end_version, CommitRangeBuilder::with_end_version)
            .build(&engine)
            .unwrap();

        assert_eq!(range.end_version(), expected_end);
        assert_eq!(range.commit_files.len(), expected_end as usize + 1);
        assert_eq!(
            range.commit_files[1].file_type,
            LogPathFileType::StagedCommit
        );
        assert_eq!(range.commit_files[1].version, 1);
        assert_eq!(range.commit_files.last().unwrap().version, expected_end);
    }

    #[rstest::rstest]
    #[case::tail_covers_explicit_end(Some(1), 2, None)]
    #[case::tail_shorter_than_explicit_end(
        Some(2),
        2,
        Some("Latest commit version 1 is less than requested version 2")
    )]
    #[case::tail_does_not_reach_max_catalog_version(
        None,
        2,
        Some("Latest commit version 1 does not match max catalog version 2")
    )]
    fn test_catalog_log_tail_end_version_validation(
        #[case] end_version: Option<Version>,
        #[case] max_catalog_version: Version,
        #[case] expected_error: Option<&str>,
    ) {
        let table_root = dv_small_table_root();
        let engine = SyncEngine::new();
        let result = CommitRange::builder_for(table_root.as_str(), 0)
            .with_log_tail(vec![staged_commit(&table_root, 1)], max_catalog_version)
            .fold_with(end_version, CommitRangeBuilder::with_end_version)
            .build(&engine);

        if let Some(expected_error) = expected_error {
            assert!(matches!(
                result.unwrap_err(),
                KernelError::MaxCatalogVersion(message) if message.contains(expected_error)
            ));
        } else {
            let range = result.unwrap();
            assert_eq!(range.end_version(), 1);
            assert_eq!(range.commit_files.len(), 2);
        }
    }

    #[test]
    fn test_max_catalog_version_bounds_filesystem_commits() {
        let table_root = dv_small_table_root();
        let engine = SyncEngine::new();
        let range = CommitRange::builder_for(table_root.as_str(), 0)
            .with_max_catalog_version(0)
            .build(&engine)
            .unwrap();

        assert_eq!(range.end_version(), 0);
        assert_eq!(range.commit_files.len(), 1);
        assert_eq!(range.commit_files[0].version, 0);
    }

    #[test]
    fn test_catalog_log_tail_must_be_contiguous() {
        let table_root = dv_small_table_root();
        let engine = SyncEngine::new();
        let err = CommitRange::builder_for(table_root.as_str(), 0)
            .with_log_tail(
                vec![staged_commit(&table_root, 0), staged_commit(&table_root, 2)],
                2,
            )
            .build(&engine)
            .unwrap_err();

        assert!(matches!(
            err,
            KernelError::LogTailVersionsNotContiguous { .. }
        ));
    }

    #[rstest::rstest]
    fn test_catalog_log_tail_accepts_published_commits(#[values(false, true)] from_snapshot: bool) {
        let table_root = dv_small_table_root();
        let engine = SyncEngine::new();
        let published = LogPath::try_new(FileMeta::new(
            table_root
                .join("_delta_log/00000000000000000001.json")
                .unwrap(),
            0,
            1,
        ))
        .unwrap();
        let builder = if from_snapshot {
            let snapshot = Snapshot::builder_for(table_root.as_str())
                .at_version(0)
                .build(&engine)
                .unwrap();
            CommitRange::builder_from(snapshot, 0)
        } else {
            CommitRange::builder_for(table_root.as_str(), 0)
        };

        let range = builder
            .with_log_tail(vec![published], 1)
            .build(&engine)
            .unwrap();

        assert_eq!(range.end_version(), 1);
        assert_eq!(range.commit_files.len(), 2);
        assert_eq!(range.commit_files[1].file_type, LogPathFileType::Commit);
    }

    #[test]
    fn test_catalog_log_tail_rejects_non_commit_files() {
        let table_root = dv_small_table_root();
        let engine = SyncEngine::new();
        let crc = LogPath::try_new(FileMeta::new(
            table_root
                .join("_delta_log/00000000000000000001.crc")
                .unwrap(),
            0,
            1,
        ))
        .unwrap();
        let err = CommitRange::builder_for(table_root.as_str(), 0)
            .with_log_tail(vec![crc], 1)
            .build(&engine)
            .unwrap_err();

        assert!(matches!(err, KernelError::InvalidLogPath(_)));
    }

    #[test]
    fn test_catalog_version_bounds_are_validated() {
        let table_root = dv_small_table_root();
        let engine = SyncEngine::new();
        let start_err = CommitRange::builder_for(table_root.as_str(), 2)
            .with_max_catalog_version(1)
            .build(&engine)
            .unwrap_err();
        assert!(matches!(start_err, KernelError::MaxCatalogVersion(_)));

        let end_err = CommitRange::builder_for(table_root.as_str(), 0)
            .with_end_version(2)
            .with_max_catalog_version(1)
            .build(&engine)
            .unwrap_err();
        assert!(matches!(end_err, KernelError::MaxCatalogVersion(_)));
    }

    #[test]
    fn test_build_descending_ordering_yields_commits_in_reverse_order() {
        let table_root = dv_small_table_root();
        let engine: Arc<dyn Engine> = Arc::new(SyncEngine::new());
        let actions = [DeltaAction::Add, DeltaAction::Remove];

        let asc_range = CommitRange::builder_for(table_root.as_str(), 0)
            .with_end_version(1)
            .build(engine.as_ref())
            .unwrap();
        let desc_range = CommitRange::builder_for(table_root.as_str(), 0)
            .with_end_version(1)
            .with_ordering(CommitOrdering::DescendingOrder)
            .build(engine.as_ref())
            .unwrap();

        let snapshot_at_start = Snapshot::builder_for(table_root.as_str())
            .at_version(0)
            .build(engine.as_ref())
            .unwrap();
        let snapshot_at_end = Snapshot::builder_for(table_root.as_str())
            .at_version(1)
            .build(engine.as_ref())
            .unwrap();

        let asc_versions = asc_range
            .commits(engine.clone(), Some(snapshot_at_start), &actions)
            .unwrap()
            .map(|c| c.unwrap().version())
            .collect::<Vec<_>>();
        let desc_versions = desc_range
            .commits(engine, Some(snapshot_at_end), &actions)
            .unwrap()
            .map(|c| c.unwrap().version())
            .collect::<Vec<_>>();

        assert_eq!(asc_versions, vec![0, 1]);
        assert_eq!(desc_versions, vec![1, 0]);
    }
}
