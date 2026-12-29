//! This module provides functions for performing timestamp queries over the Delta Log, translating
//! between timestamps and Delta versions.
//!
//! # Usage
//!
//! Use this module to:
//! - Convert timestamps or timestamp ranges into Delta versions or version ranges
//! - Perform time travel queries
//! - Execute timestamp-based change data feed queries
//!
//! The history_manager module works with tables regardless of whether they have In-Commit
//! Timestamps (ICT) enabled. ICT is a Delta table feature that stores precise commit timestamps
//! in the commit metadata rather than relying on file modification times, which can be affected
//! by clock skew or filesystem limitations.
//!
//! # Limitations
//!
//! All timestamp queries are limited to the state captured in the provided [`Snapshot`]. For
//! tables without ICT enabled, timestamp queries rely on file modification timestamps, which are
//! not guaranteed to be monotonically increasing across commits.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::num::NonZero;

use error::{LogHistoryError, NearestTimestamp};
use itertools::Itertools;
use search::{Bound, SearchError, binary_search_by_key_with_bounds};
use tracing::{info, trace, warn};
use url::Url;

use crate::log_segment::LogSegment;
use crate::log_segment_files::{list_delta_log_from_storage, should_process_log_file};
use crate::path::{LogPathFileType, ParsedLogPath};
use crate::snapshot::Snapshot;
use crate::table_configuration::InCommitTimestampEnablement;
use crate::utils::require;
use crate::{
    Engine, Error, KernelError as DeltaError, KernelResult, KernelResultIterator, Version,
};

pub(crate) mod search;

pub mod error;

/// A timestamp representing milliseconds since the Unix epoch (1970-01-01 00:00:00 UTC).
///
/// This type is used throughout the history_manager module for timestamp-to-version conversion.
/// All timestamp values should be specified in milliseconds, not seconds or nanoseconds.
pub type Timestamp = i64;

/// A commit located by a timestamp query: the commit [`Version`] paired with its timestamp.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommitAt {
    /// The commit version.
    pub version: Version,
    /// Timestamp (milliseconds since the Unix epoch) associated with this commit.
    ///
    /// This is the commit's in-commit timestamp (ICT) when ICT is enabled, otherwise the
    /// commit's file modification time.
    pub timestamp: Timestamp,
}

impl CommitAt {
    /// Creates a [`CommitAt`] pairing a commit `version` with its `timestamp`.
    pub fn new(version: Version, timestamp: Timestamp) -> Self {
        Self { version, timestamp }
    }
}

/// Determines the search strategy for timestamp-to-version conversion based on ICT enablement.
#[derive(Debug, PartialEq, Eq)]
enum TimestampSearchBounds {
    /// The timestamp exactly matches the ICT enablement timestamp.
    ExactMatch(Version),
    /// Search over In-Commit Timestamps starting from the given index.
    ICTSearchStartingFrom(usize),
    /// Search over file modification timestamps (ICT not enabled).
    FileModificationSearch,
    /// Search over file modification timestamps up to the ICT enablement point.
    FileModificationSearchUntil {
        /// The index in the commit list where ICT begins.
        index: usize,
        /// The version at which ICT was enabled.
        ict_enablement_version: Version,
        /// The timestamp at which ICT was enabled.
        ict_enablement_timestamp: Timestamp,
    },
}

/// Determines the search strategy for timestamp-to-version conversion based on ICT enablement.
///
/// Given a timestamp, this function determines which commit range to search and what timestamp
/// source to use (file modification time vs in-commit timestamp). A timestamp search may be
/// conducted over one of two version ranges:
///   1) A range of commits whose timestamp is the file modification timestamp
///   2) A range of commits whose timestamp is an in-commit timestamp
///
/// # Returns
///
/// - [`TimestampSearchBounds::FileModificationSearch`]: ICT not enabled; search all commits using
///   file modification timestamps.
/// - [`TimestampSearchBounds::ICTSearchStartingFrom`]: Search commits with ICT enabled using
///   in-commit timestamps (binary search).
/// - [`TimestampSearchBounds::FileModificationSearchUntil`]: Timestamp is before ICT enablement;
///   search pre-ICT commits using file modification timestamps.
/// - [`TimestampSearchBounds::ExactMatch`]: Timestamp exactly matches the ICT enablement timestamp.
///
/// # Errors
///
/// Returns [`LogHistoryError::Internal`] if:
/// - Failed to read table configuration
/// - ICT enablement version is beyond the log segment (indicates corrupted metadata)
#[tracing::instrument(skip(snapshot, log_segment), ret)]
fn get_timestamp_search_bounds(
    snapshot: &Snapshot,
    log_segment: &LogSegment,
    timestamp: Timestamp,
) -> KernelResult<TimestampSearchBounds, LogHistoryError> {
    debug_assert!(log_segment.end_version == snapshot.version());
    let table_config = snapshot.table_configuration();

    // Get the In-commit timestamp (ICT) enablement version and timestamp. If ICT is not
    // supported or enabled, we perform a regular file modification search.
    let ict_enablement = table_config
        .in_commit_timestamp_enablement()
        .map_err(|e| LogHistoryError::internal("failed to read table configuration", e))?;

    let (ict_enablement_version, ict_timestamp) = match ict_enablement {
        InCommitTimestampEnablement::NotEnabled => {
            return Ok(TimestampSearchBounds::FileModificationSearch);
        }
        InCommitTimestampEnablement::Enabled {
            enablement: Some((v, t)),
        } => (v, t),
        InCommitTimestampEnablement::Enabled { enablement: None } => {
            // ICT was enabled from table creation - all commits have ICT
            return Ok(TimestampSearchBounds::ICTSearchStartingFrom(0));
        }
    };

    // Fast path: if the first commit is at or after ICT enablement (e.g., old commits cleaned
    // up), all commits in the segment have ICT - skip binary search.
    let first_version = log_segment.listed.ascending_commit_files[0].version;
    if first_version >= ict_enablement_version {
        return Ok(TimestampSearchBounds::ICTSearchStartingFrom(0));
    }

    // Get the index of the ICT enablement version in the log segment. If the version is not
    // present, binary_search returns the insertion point (first commit at or after).
    let commit_count = log_segment.listed.ascending_commit_files.len();
    let ict_enablement_idx = log_segment
        .listed
        .ascending_commit_files
        .binary_search_by(|x| x.version.cmp(&ict_enablement_version))
        .unwrap_or_else(|idx| idx);

    // Invariant: ICT enablement version must be within the log segment. If it equals
    // commit_count, the enablement version is beyond the table's latest version.
    require!(
        ict_enablement_idx < commit_count,
        LogHistoryError::internal_message(
            "ICT enablement version is beyond the table's latest version"
        )
    );

    // Per PROTOCOL.md section on In-Commit Timestamps:
    //   - ts >= enablementTs => consider only versions >= enablementVersion (ICT region)
    //   - ts <  enablementTs => consider only versions <  enablementVersion (file mod region)
    let result = match timestamp.cmp(&ict_timestamp) {
        // Equal: enablementTs IS the ICT of enablementVersion, so this version is the exact
        // answer for both bounds (GreatestLower and LeastUpper).
        Ordering::Equal => TimestampSearchBounds::ExactMatch(ict_enablement_version),
        // Less: Restrict search to the pre-ICT region via FileModificationSearchUntil. The
        // protocol guarantees enablementTs > prev_mod_time, so when the pre-ICT linear scan
        // fails for LeastUpper, enablementVersion is the true least upper bound.
        Ordering::Less => TimestampSearchBounds::FileModificationSearchUntil {
            index: ict_enablement_idx,
            ict_enablement_version,
            ict_enablement_timestamp: ict_timestamp,
        },
        // Greater: Restrict search to ICT commits only via ICTSearchStartingFrom.
        Ordering::Greater => TimestampSearchBounds::ICTSearchStartingFrom(ict_enablement_idx),
    };
    Ok(result)
}

/// Performs a linear search over file modification timestamps with monotonization.
///
/// File modification timestamps are not guaranteed to be monotonically increasing due to clock
/// skew or filesystem limitations. This function ensures correctness by monotonizing timestamps
/// as it scans: if a commit's timestamp is less than or equal to the previous commit's timestamp,
/// it is adjusted to `previous_timestamp + 1`.
///
/// # Arguments
/// * `commits` - Slice of commits to search, ordered by version (ascending)
/// * `timestamp` - The target timestamp to search for
/// * `bound` - The type of bound to find (GreatestLower or LeastUpper)
///
/// # Returns
/// The [`CommitAt`] matching the bound criteria, whose `timestamp` is the monotonized file
/// modification time, or an error if no match exists.
//
// NOTE: Monotonization trade-offs
//
// File modification timestamps can have clock skew. We monotonize over visible history
// only, which may produce incorrect results for commits near the retention boundary if
// metadata cleanup removed skewed commits that affected monotonization.
//
// Since ICT is the correct long-term solution for timestamps, we avoid over-investing
// in file modification timestamp handling.
//
// TODO: Today we read full commit history for timestamp conversion, which is expensive.
// A future backwards-listing optimization would avoid reading full history - at that
// point, monotonizing over full history becomes a bad trade-off and should be revisited.
fn linear_search_file_mod_timestamps(
    commits: &[ParsedLogPath],
    timestamp: Timestamp,
    bound: Bound,
) -> KernelResult<CommitAt, LogHistoryError> {
    if commits.is_empty() {
        return Err(LogHistoryError::out_of_range(
            timestamp,
            bound,
            NearestTimestamp::Unknown,
        ));
    }

    let lo_version = commits[0].version;
    let hi_version = commits[commits.len() - 1].version;
    info!(lo_version, hi_version, "File modification linear search");

    let mut result: Option<CommitAt> = None;
    let mut prev_monotonic_ts = i64::MIN;

    for commit in commits {
        let raw_ts = commit.location.last_modified;
        // Monotonize: ensure each timestamp is strictly greater than the previous
        let monotonic_ts = raw_ts.max(prev_monotonic_ts.saturating_add(1));
        if monotonic_ts != raw_ts {
            trace!(
                version = commit.version,
                raw_ts, monotonic_ts, "Adjusted non-monotonic timestamp"
            );
        }

        match bound {
            // GreatestLower: update result until we surpass `timestamp`
            Bound::GreatestLower if monotonic_ts <= timestamp => {
                result = Some(CommitAt::new(commit.version, monotonic_ts))
            }
            Bound::GreatestLower => break,
            // LeastUpper: return version upon first match
            Bound::LeastUpper if monotonic_ts >= timestamp => {
                return Ok(CommitAt::new(commit.version, monotonic_ts));
            }
            Bound::LeastUpper => {}
        }

        prev_monotonic_ts = monotonic_ts;
    }

    result.ok_or_else(|| {
        // OOR with non-empty commits: under GreatestLower, `timestamp` is below
        // the first commit's monotonic ts (which equals its raw `last_modified`
        // since no prior commit affects it). Under LeastUpper, `timestamp` is
        // above the last commit's monotonic ts (held in `prev_monotonic_ts`).
        // Using the monotonized values means a re-query at the suggested
        // `nearest` round-trips to the same boundary version.
        let nearest_ts = match bound {
            Bound::GreatestLower => commits[0].location.last_modified,
            Bound::LeastUpper => prev_monotonic_ts,
        };
        LogHistoryError::out_of_range(
            timestamp,
            bound,
            NearestTimestamp::from_boundary(bound, nearest_ts),
        )
    })
}

/// Binary search over commits with In-Commit Timestamps (ICT).
///
/// ICT timestamps are guaranteed monotonic by protocol, so binary search is safe.
fn binary_search_ict_timestamps(
    commits: &[ParsedLogPath],
    timestamp: Timestamp,
    bound: Bound,
    engine: &dyn Engine,
) -> KernelResult<CommitAt, LogHistoryError> {
    if commits.is_empty() {
        return Err(LogHistoryError::out_of_range(
            timestamp,
            bound,
            NearestTimestamp::Unknown,
        ));
    }

    let lo_version = commits[0].version;
    let hi_version = commits[commits.len() - 1].version;
    info!(
        lo_version,
        hi_version, "ICT binary search over version range"
    );

    let commit_to_ict = |commit: &ParsedLogPath| -> KernelResult<Timestamp, LogHistoryError> {
        commit
            .read_in_commit_timestamp(engine)
            .map_err(|e| LogHistoryError::internal("failed to read in-commit timestamp", e))
    };

    match binary_search_by_key_with_bounds(commits, timestamp, commit_to_ict, bound) {
        Ok(idx) => {
            let version = commits[idx].version;
            // TODO(#2687): reading in_commit_timestamp is an expensive operation since it require
            // an engine I/O. An optimization is to have the `binary_search_by_key_with_bounds`
            // return the search result's index and key value to avoid calling commit_to_ict
            let timestamp = commit_to_ict(&commits[idx])?;
            Ok(CommitAt::new(version, timestamp))
        }
        Err(SearchError::KeyFunctionError(error)) => Err(error),
        Err(SearchError::OutOfRange) => {
            // OutOfRange under `GreatestLower` means timestamp < commits[0]'s
            // ICT; under `LeastUpper` it means timestamp > commits.last()'s
            // ICT. Preserve cancellation from the boundary read; other failures
            // degrade to `Unknown` so the original out-of-range error survives.
            let nearest = match bound.boundary_of(commits) {
                Some(boundary) => match commit_to_ict(boundary) {
                    Ok(timestamp) => NearestTimestamp::from_boundary(bound, timestamp),
                    Err(error) if error.is_cancelled() => return Err(error),
                    Err(error) => {
                        warn!(
                            error = ?error,
                            version = boundary.version,
                            "failed to read boundary ICT for nearest_timestamp hint",
                        );
                        NearestTimestamp::Unknown
                    }
                },
                None => NearestTimestamp::Unknown,
            };
            Err(LogHistoryError::out_of_range(timestamp, bound, nearest))
        }
    }
}

/// Converts a timestamp to a [`CommitAt`] based on the specified bound type.
///
/// This function finds the appropriate commit that corresponds to the given timestamp
/// according to the bound parameter:
///
/// - `Bound::GreatestLower`: Returns the commit with the greatest timestamp that is less than or
///   equal to the given timestamp (the version immediately before or at the timestamp).
/// - `Bound::LeastUpper`: Returns the commit with the smallest timestamp that is greater than or
///   equal to the given timestamp (the version immediately at or after the timestamp).
///
/// # Visual Example:
/// ```ignore
/// versions:    v0                    v1                    v2
///              |----------|----------|----------|----------|
/// timestamp:              t1                    t2
/// ```
///
/// # Results Table:
/// | Timestamp | GreatestLower | LeastUpper |
/// |-----------|---------------|------------|
/// | t1        | v0            | v1         |
/// | t2        | v1            | v2         |
///
/// # Errors
/// Returns [`LogHistoryError::TimestampOutOfRange`] if the timestamp is out of range. This can
/// happen in the following cases based on the bound:
/// - `Bound::GreatestLower`: There is no commit whose timestamp is less than or equal to the given
///   `timestamp`.
/// - `Bound::LeastUpper`: There is no commit whose timestamp is greater than or equal to the given
///   `timestamp`.
///
/// Propagates a [`LogHistoryError`] from getting the earliest recreatable commit when
/// `resolved_commit_type` is [`HistoryCommitType::Recreatable`].
pub(crate) fn timestamp_to_version(
    snapshot: &Snapshot,
    engine: &dyn Engine,
    timestamp: Timestamp,
    bound: Bound,
    resolved_commit_type: HistoryCommitType,
) -> KernelResult<CommitAt, LogHistoryError> {
    // Short-circuit: compare against snapshot's timestamp to avoid log segment rebuild.
    // This optimization mirrors Delta Spark and Java Kernel behavior.
    let snap_ts = snapshot
        .reader()
        .get_timestamp(engine)
        .map_err(|e| LogHistoryError::internal("failed to get snapshot timestamp", e))?;
    match (timestamp.cmp(&snap_ts), bound) {
        // Exact match: snapshot version satisfies both bounds
        (Ordering::Equal, _) => return Ok(CommitAt::new(snapshot.version(), snap_ts)),
        // Timestamp after snapshot: for GreatestLower, snapshot is the answer
        (Ordering::Greater, Bound::GreatestLower) => {
            return Ok(CommitAt::new(snapshot.version(), snap_ts));
        }
        // Timestamp after snapshot: for LeastUpper, no version exists
        (Ordering::Greater, Bound::LeastUpper) => {
            return Err(LogHistoryError::out_of_range(
                timestamp,
                bound,
                NearestTimestamp::Latest(snap_ts),
            ));
        }
        // Timestamp before snapshot: need to search the log
        _ => {}
    }

    // Catalog-managed tables carry staged commits that exist only in the snapshot's log_tail,
    // not on the filesystem. These commits carry ICT, so to support timestamp conversion we pass
    // the log_tail in for catalog-managed tables.
    let staged_log_tail: Vec<ParsedLogPath> = snapshot
        .log_segment()
        .listed
        .staged_commits()
        .cloned()
        .collect();

    let listing_limit = match resolved_commit_type {
        HistoryCommitType::Published => None,
        HistoryCommitType::Recreatable => {
            let earliest = get_earliest_commit(
                engine,
                &snapshot.log_segment().log_root,
                None,
                HistoryCommitType::Recreatable,
            )
            .map_err(|e| match e {
                Error::Kernel(DeltaError::LogHistory(inner)) => *inner,
                _ => LogHistoryError::internal("failed to get earliest commit", e),
            })?;
            let limit = snapshot
                .version()
                .checked_sub(earliest)
                .and_then(|diff| usize::try_from(diff + 1).ok())
                .and_then(NonZero::new)
                .ok_or_else(|| {
                    LogHistoryError::internal(
                        "earliest recreatable version exceeds snapshot version",
                        DeltaError::generic(format!(
                            "earliest = {earliest}, snapshot version = {}",
                            snapshot.version()
                        )),
                    )
                })?;
            Some(limit)
        }
    };

    // Build a dedicated log segment for timestamp conversion. We cannot reuse
    // snapshot.log_segment() because it may include a checkpoint prefix with gaps in
    // the commit sequence. for_timestamp_conversion returns only contiguous commits,
    // which is required for correct timestamp-to-version mapping.
    let log_segment = LogSegment::for_timestamp_conversion(
        engine.storage_handler().as_ref(),
        snapshot.log_segment().log_root.clone(),
        snapshot.version(),
        listing_limit,
        staged_log_tail,
    )
    .map_err(|e| {
        LogHistoryError::internal("failed to build log segment for timestamp conversion", e)
    })?;
    debug_assert!(
        !log_segment.listed.ascending_commit_files.is_empty(),
        "LogSegment should ensure that a segment is non-empty"
    );
    debug_assert!(log_segment.end_version == snapshot.log_segment().end_version);

    // Determine the type of timestamp search. The search may either be over file modification
    // timestamps or over In-Commit Timestamps.
    let commits = &log_segment.listed.ascending_commit_files;
    let search_bounds = get_timestamp_search_bounds(snapshot, &log_segment, timestamp)?;

    match search_bounds {
        TimestampSearchBounds::ExactMatch(version) => Ok(CommitAt::new(version, timestamp)),
        TimestampSearchBounds::ICTSearchStartingFrom(lo) => {
            binary_search_ict_timestamps(&commits[lo..], timestamp, bound, engine)
        }
        TimestampSearchBounds::FileModificationSearch => {
            linear_search_file_mod_timestamps(commits, timestamp, bound)
        }
        TimestampSearchBounds::FileModificationSearchUntil {
            index,
            ict_enablement_version,
            ict_enablement_timestamp,
        } => {
            linear_search_file_mod_timestamps(&commits[..index], timestamp, bound).or_else(|e| {
                // For LeastUpper, if no version found in pre-ICT region, the ICT enablement
                // version is the answer (protocol guarantees enablementTs > prev_mod_time)
                match (&e, bound) {
                    (LogHistoryError::TimestampOutOfRange { .. }, Bound::LeastUpper) => Ok(
                        CommitAt::new(ict_enablement_version, ict_enablement_timestamp),
                    ),
                    _ => Err(e),
                }
            })
        }
    }
}

/// Gets the latest [`CommitAt`] (version and timestamp) with a timestamp at or before `timestamp`.
///
/// `resolved_commit_type` constrains the returned version:
/// - [`HistoryCommitType::Published`]: may return any version present in the log, even one whose
///   table cannot be reconstructed.
/// - [`HistoryCommitType::Recreatable`]: only returns a version whose table can be fully
///   reconstructed at the query time.
///
/// # Errors
/// Returns [`LogHistoryError::TimestampOutOfRange`] if no version exists at or before
/// the given timestamp.
///
/// # Examples
/// ```ignore
/// use delta_kernel::snapshot::Snapshot;
/// use test_utils::delta_kernel_default_engine::DefaultEngine;
/// use delta_kernel::history_manager::{latest_version_as_of, HistoryCommitType};
///
/// let engine = DefaultEngine::try_new(...)?;
/// let snapshot = Snapshot::builder_for(table_uri).build(&engine)?;
///
/// // Get the latest commit as of January 1, 2023
/// let timestamp = 1672531200000; // Milliseconds since epoch for 2023-01-01
/// let commit = latest_version_as_of(&snapshot, &engine, timestamp, HistoryCommitType::Recreatable)?;
/// ```
#[tracing::instrument(
    skip(snapshot, engine),
    ret,
    fields(enable_call_frame, latest_version = snapshot.version(), table_root = %snapshot.table_root())
)]
pub fn latest_version_as_of(
    snapshot: &Snapshot,
    engine: &dyn Engine,
    timestamp: Timestamp,
    resolved_commit_type: HistoryCommitType,
) -> KernelResult<CommitAt> {
    timestamp_to_version(
        snapshot,
        engine,
        timestamp,
        Bound::GreatestLower,
        resolved_commit_type,
    )
    .map_err(Into::into)
}

/// Gets the first [`CommitAt`] (version and timestamp) with a timestamp at or after `timestamp`.
///
/// `resolved_commit_type` constrains the returned version:
/// - [`HistoryCommitType::Published`]: may return any version present in the log, even one whose
///   table cannot be reconstructed.
/// - [`HistoryCommitType::Recreatable`]: only returns a version whose table can be fully
///   reconstructed at the query time.
///
/// Returns [`LogHistoryError::TimestampOutOfRange`] if no version exists at or after
/// the given timestamp.
///
/// # Examples
/// ```ignore
/// use delta_kernel::snapshot::Snapshot;
/// use test_utils::delta_kernel_default_engine::DefaultEngine;
/// use delta_kernel::history_manager::{first_version_after, HistoryCommitType};
///
/// let engine = DefaultEngine::try_new(...)?;
/// let snapshot = Snapshot::builder_for(table_uri).build(&engine)?;
///
/// // Find the first commit that occurred at or after January 1, 2023
/// let timestamp = 1672531200000; // Milliseconds since epoch for 2023-01-01
/// let commit = first_version_after(&snapshot, &engine, timestamp, HistoryCommitType::Recreatable)?;
/// ```
#[tracing::instrument(
    skip(snapshot, engine),
    ret,
    fields(enable_call_frame, latest_version = snapshot.version(), table_root = %snapshot.table_root())
)]
pub fn first_version_after(
    snapshot: &Snapshot,
    engine: &dyn Engine,
    timestamp: Timestamp,
    resolved_commit_type: HistoryCommitType,
) -> KernelResult<CommitAt> {
    timestamp_to_version(
        snapshot,
        engine,
        timestamp,
        Bound::LeastUpper,
        resolved_commit_type,
    )
    .map_err(Into::into)
}

/// Converts a timestamp range to a corresponding version range.
///
/// This function finds the version range that corresponds to the given timestamp range.
/// The returned tuple contains:
/// - The first (earliest) version with a timestamp greater than or equal to `start_timestamp`
/// - If `end_timestamp` is provided, the version with a timestamp less than or equal to
///   `end_timestamp`.
///
/// # Arguments
/// * `snapshot` - The snapshot that defines the searchable version range
/// * `engine` - The engine used to access version history
/// * `start_timestamp` - The lower bound timestamp (inclusive), in milliseconds since Unix epoch
/// * `end_timestamp` - The optional upper bound timestamp (inclusive), or `None` to indicate no
///   upper bound
///
/// # Returns
/// A tuple containing the start version and optional end version (inclusive)
///
/// # Errors
/// Returns [`LogHistoryError::InvalidTimestampRange`] if `start_timestamp > end_timestamp`.
///
/// Returns [`LogHistoryError::TimestampOutOfRange`] if:
/// - No version exists at or after `start_timestamp`
/// - `end_timestamp` is provided and no version exists at or before it
///
/// Returns [`LogHistoryError::EmptyTimestampRange`] if the entire range falls between two commits.
///
/// # Examples
/// ```ignore
/// use delta_kernel::snapshot::Snapshot;
/// use test_utils::delta_kernel_default_engine::DefaultEngine;
/// use delta_kernel::history_manager::timestamp_range_to_versions;
///
/// let engine = DefaultEngine::try_new(...)?;
/// let snapshot = Snapshot::builder_for(table_uri).build(&engine)?;
///
/// // Find versions between January 1, 2023 and March 1, 2023
/// let start_timestamp = 1672531200000; // Jan 1, 2023 (milliseconds since epoch)
/// let end_timestamp = 1677628800000;   // Mar 1, 2023 (milliseconds since epoch)
///
/// let (start_version, end_version) =
///     timestamp_range_to_versions(&snapshot, &engine, start_timestamp, Some(end_timestamp))?;
/// ```
#[tracing::instrument(
    skip(snapshot, engine),
    ret,
    fields(enable_call_frame, latest_version = snapshot.version(), table_root = %snapshot.table_root())
)]
pub fn timestamp_range_to_versions(
    snapshot: &Snapshot,
    engine: &dyn Engine,
    start_timestamp: Timestamp,
    end_timestamp: Option<Timestamp>,
) -> KernelResult<(Version, Option<Version>)> {
    if let Some(end_timestamp) = end_timestamp {
        // The `start_timestamp` must be no greater than the `end_timestamp`.
        require!(
            start_timestamp <= end_timestamp,
            LogHistoryError::InvalidTimestampRange {
                start_timestamp,
                end_timestamp
            }
            .into()
        );
    }

    // TODO(#2449): Optimize by reusing the log segment between the two timestamp conversions.
    // Currently, both first_version_after and latest_version_as_of each build their own
    // log segment via listing. We could build the segment once and pass it to a shared
    // helper (e.g., timestamp_to_version_in_segment) to cut listing time in half.

    // Convert the start timestamp to version
    let start_version = first_version_after(
        snapshot,
        engine,
        start_timestamp,
        HistoryCommitType::Published,
    )?
    .version;

    // If the end timestamp is present, convert it to an end version
    let end_version = end_timestamp
        .map(|end| {
            let end_version =
                latest_version_as_of(snapshot, engine, end, HistoryCommitType::Published)?.version;

            // Verify that the start version is no greater than the end version. This can
            // happen in the case that the entire timestamp range falls between two commits.
            // Consider the following history:
            // |-------------|--------------------|---------------|
            // v4       start_timestamp      end_timestamp       v5
            //
            // The latest version as of the end_timestamp is 4. The first version after the
            // start_timestamp is 5. Thus in the case where end_version < start_version, we
            // return an [`LogHistoryError::EmptyTimestampRange`].
            require!(
                start_version <= end_version,
                DeltaError::from(LogHistoryError::EmptyTimestampRange {
                    start_timestamp,
                    end_timestamp: end,
                    between_version: end_version,
                })
            );

            Ok(end_version)
        })
        .transpose()?;

    Ok((start_version, end_version))
}

/// Returns the earliest commit version available on the file system for this table.
///
/// The returned version is the version of the lowest-numbered `*.json` commit file present in
/// `log_root`. The returned version is not guaranteed to exist by the time the caller
/// acts on it: a concurrent log-cleanup operation may delete the file.
///
/// # Parameters
/// - `engine`: kernel engine used to list `log_root`.
/// - `log_root`: URL of the table's `_delta_log/` directory (must end with `/`).
/// - `earliest_ratified_commit_version`: For catalog-managed tables, it is the earliest version the
///   catalog has ratified commit. Pass `None` for filesystem-only tables.
///
/// # Errors
/// - Propagates any error from listing the log directory.
/// - [`crate::DeltaErrorCondition::DeltaPathDoesNotExist`] when the parsed log listing is empty and
///   there is no ratified commit.
/// - [`LogHistoryError::NoCommitsFound`] when the log directory contains no commits otherwise.
/// - [`DeltaError::Generic`] when there is no publised file-system commit and the earliest ratified
///   CCv2 commit is v0. For a catalog-managed table, v0 must be a published file-system commit
///   before the catalog exposes the table. Otherwise a filesystem-only client could list an empty
///   `_delta_log/` and "create" a table at the same location. An empty listing here therefore
///   indicates a broken invariant rather than a normal missing version.
#[tracing::instrument(skip(engine), ret, err)]
fn get_earliest_published_commit_version(
    engine: &dyn Engine,
    log_root: &Url,
    earliest_ratified_commit_version: Option<Version>,
) -> crate::Result<Version> {
    let listing =
        list_delta_log_for_earliest_commit(engine, log_root, earliest_ratified_commit_version)?;
    listing
        .filter_ok(|f| f.file_type == LogPathFileType::Commit)
        .next()
        .transpose()?
        .map(|f| f.version)
        .ok_or_else(|| {
            if earliest_ratified_commit_version == Some(0) {
                return DeltaError::generic(format!(
                    "expected a published v0 commit for catalog-managed table {log_root}, \
                       but the log listing returned no commits"
                ));
            }
            DeltaError::from(LogHistoryError::NoCommitsFound {
                log_root: log_root.clone(),
            })
        })
        .map_err(Into::into)
}

/// Returns the earliest recreatable version according to [`get_earliest_commit`].
///
/// # Errors
/// - Propagates errors from listing the log directory or reading commits.
/// - [`crate::DeltaErrorCondition::DeltaPathDoesNotExist`] when the parsed log listing is empty and
///   there is no ratified commit.
/// - [`LogHistoryError::NoCommitsFound`] if the log contains no commit files otherwise, unless
///   `earliest_ratified_commit_version` is `Some(0)`, in which case it returns a generic
///   [`KernelError`](crate::KernelError) flagging the broken CCv2 invariant (ratified commit 0 with
///   no published filesystem commit).
/// - [`LogHistoryError::NoRecreatableCommit`] if commits exist but no suitable anchor is present.
#[tracing::instrument(skip(engine), err, ret)]
fn get_earliest_recreatable_commit(
    engine: &dyn Engine,
    log_root: &Url,
    earliest_ratified_commit_version: Option<Version>,
) -> crate::Result<Version> {
    let mut last_complete_checkpoint: Option<Version> = None;
    // Tracks (version, num_parts) -> set of part numbers observed so far, for multi-part
    // checkpoint completeness.
    let mut multi_part_checkpoint_progress = HashMap::<(Version, u32), HashSet<u32>>::new();
    let mut earliest_commit_version: Option<Version> = None;
    #[cfg(feature = "adaptive-metadata-in-dev")]
    let mut commits: Vec<ParsedLogPath> = Vec::new();

    let listing =
        list_delta_log_for_earliest_commit(engine, log_root, earliest_ratified_commit_version)?;
    for parsed_result in listing {
        let parsed_log_path = parsed_result?;
        if !should_process_log_file(&parsed_log_path) {
            continue;
        }
        match parsed_log_path.file_type {
            LogPathFileType::Commit => {
                if parsed_log_path.version == 0 {
                    return Ok(0);
                }

                let version = parsed_log_path.version;
                let earliest_version = *earliest_commit_version.get_or_insert(version);
                #[cfg(feature = "adaptive-metadata-in-dev")]
                {
                    if commits
                        .last()
                        .is_some_and(|previous| previous.version.checked_add(1) != Some(version))
                    {
                        commits.clear();
                    }
                    commits.push(parsed_log_path);
                }

                if let Some(checkpoint_version) = last_complete_checkpoint
                    && checkpoint_version >= earliest_version
                {
                    // Cleanup removes only a prefix, so later commits are assumed contiguous.
                    #[cfg(feature = "adaptive-metadata-in-dev")]
                    if let Some(manifest_version) =
                        earliest_anchoring_manifest_commit(engine, &commits)?
                    {
                        return Ok(checkpoint_version.min(manifest_version));
                    }
                    return Ok(checkpoint_version);
                }
            }
            LogPathFileType::ClassicCheckpoint | LogPathFileType::UuidCheckpoint => {
                last_complete_checkpoint = Some(parsed_log_path.version);
            }
            LogPathFileType::MultiPartCheckpoint {
                part_num,
                num_parts,
            } => {
                let parts = multi_part_checkpoint_progress
                    .entry((parsed_log_path.version, num_parts))
                    .or_default();
                parts.insert(part_num);
                if parts.len() == num_parts as usize {
                    last_complete_checkpoint = Some(parsed_log_path.version);
                }
            }
            LogPathFileType::StagedCommit
            | LogPathFileType::CompactedCommit { .. }
            | LogPathFileType::Crc
            | LogPathFileType::Unknown => {}
        }
    }

    if earliest_commit_version.is_some() {
        #[cfg(feature = "adaptive-metadata-in-dev")]
        if let Some(version) = earliest_anchoring_manifest_commit(engine, &commits)? {
            return Ok(version);
        }
        return Err(DeltaError::from(LogHistoryError::NoRecreatableCommit {
            log_root: log_root.clone(),
        })
        .into());
    }
    if earliest_ratified_commit_version == Some(0) {
        // Broken CCv2 invariant: the catalog ratified commit 0, but no published commit exists.
        return Err(DeltaError::generic(format!(
            "expected a published v0 commit for catalog-managed table {log_root}, \
             but the log listing returned no commits"
        ))
        .into());
    }
    Err(DeltaError::from(LogHistoryError::NoCommitsFound {
        log_root: log_root.clone(),
    })
    .into())
}

/// Returns the earliest manifest commit in `commits` with all commits from its content root
/// version + 1 through the newest listed commit present.
///
/// `commits` must be contiguous and sorted by version.
#[cfg(feature = "adaptive-metadata-in-dev")]
fn earliest_anchoring_manifest_commit(
    engine: &dyn Engine,
    commits: &[ParsedLogPath],
) -> KernelResult<Option<Version>> {
    let Some(earliest) = commits.first().map(|commit| commit.version) else {
        return Ok(None);
    };

    // Pointers never decrease, each manifest points at itself, and None sorts first.
    match binary_search_by_key_with_bounds(
        commits,
        Some(earliest),
        |commit| {
            commit
                .read_last_manifest_commit(engine)
                .map(|pointer| pointer.map(|pointer| pointer.first_required_commit()))
                .map_err(|source| {
                    DeltaError::generic_err(ManifestCommitReadError {
                        version: commit.version,
                        source,
                    })
                })
        },
        Bound::LeastUpper,
    ) {
        Ok(index) => Ok(Some(commits[index].version)),
        Err(SearchError::OutOfRange) => Ok(None),
        Err(SearchError::KeyFunctionError(error)) => Err(error),
    }
}

#[cfg(feature = "adaptive-metadata-in-dev")]
#[derive(Debug, thiserror::Error)]
#[error("reading lastManifestCommit from commit {version}: {source}")]
struct ManifestCommitReadError {
    version: Version,
    source: DeltaError,
}

/// Selects which commit the [`get_earliest_commit`] query returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HistoryCommitType {
    /// A filesystem or catalog commit present in the table's `_delta_log/`. Its presence does not
    /// guarantee that the table can be reconstructed at that commit's version.
    Published,
    /// A commit whose version the table state can be fully reconstructed at and replayed forward
    /// from to the latest version.
    Recreatable,
}

/// Returns the earliest table version available on the file system at `log_root`.
///
/// For [`HistoryCommitType::Recreatable`], this is the earliest of commit 0, a complete checkpoint,
/// or, with the `adaptive-metadata-in-dev` feature, a manifest commit whose later commits from its
/// content root version + 1 through the newest listed commit are all present. Log cleanup removes
/// only the oldest files, so gaps after commit 0 or a checkpoint are not detected.
/// Concurrent log cleanup can delete the returned anchor after this call or delete a commit that
/// this call reads, in which case the read error is returned.
///
/// # Parameters
/// - `engine`: kernel engine used to list `log_root`.
/// - `log_root`: URL of the table's `_delta_log/` directory (must end with `/`).
/// - `earliest_ratified_commit_version`: For catalog-managed tables, the earliest version the
///   catalog has ratified a commit at. Pass `None` for filesystem-only tables.
/// - `commit_type`: selects the query. [`HistoryCommitType::Published`] returns the lowest-numbered
///   published commit; [`HistoryCommitType::Recreatable`] returns the earliest recreatable version.
///
/// # Errors
/// - Propagates errors from listing the log directory or reading commits.
/// - [`crate::DeltaErrorCondition::DeltaPathDoesNotExist`] when the parsed log listing is empty and
///   there is no ratified commit.
/// - [`LogHistoryError::NoCommitsFound`] when the log directory contains no commits otherwise and
///   `earliest_ratified_commit_version` is not `Some(0)`.
/// - [`LogHistoryError::NoRecreatableCommit`] when `commit_type` is
///   [`HistoryCommitType::Recreatable`], commits exist, but no suitable anchor is present.
/// - [`crate::KernelError::Generic`] when the listing yields no commits and
///   `earliest_ratified_commit_version` is `Some(0)`, flagging a broken catalog-managed invariant
///   (ratified commit 0 with no published filesystem commit).
///
/// The log history and generic kernel errors are returned in [`Error::Kernel`].
#[tracing::instrument(skip(engine), err, ret, fields(enable_call_frame))]
pub fn get_earliest_commit(
    engine: &dyn Engine,
    log_root: &Url,
    earliest_ratified_commit_version: Option<Version>,
    commit_type: HistoryCommitType,
) -> crate::Result<Version> {
    match commit_type {
        HistoryCommitType::Published => get_earliest_published_commit_version(
            engine,
            log_root,
            earliest_ratified_commit_version,
        ),

        HistoryCommitType::Recreatable => {
            get_earliest_recreatable_commit(engine, log_root, earliest_ratified_commit_version)
        }
    }
}

/// Lists parsed Delta log entries for earliest-commit discovery.
///
/// An empty listing without a ratified commit returns `DELTA_PATH_DOES_NOT_EXIST`.
/// Otherwise, returns the listing, including an empty one, for the caller to classify.
fn list_delta_log_for_earliest_commit(
    engine: &dyn Engine,
    log_root: &Url,
    earliest_ratified_commit_version: Option<Version>,
) -> crate::Result<impl KernelResultIterator<ParsedLogPath> + use<>> {
    // Listing inherits any token bound to the engine's storage handler.
    // TODO(#3188): accept cancellation tokens on the history-manager entry points.
    let mut listing =
        list_delta_log_from_storage(engine.storage_handler().as_ref(), log_root, 0, Version::MAX)?
            .peekable();
    if listing.peek().is_none() && earliest_ratified_commit_version.is_none() {
        return Err(crate::DeltaError::path_does_not_exist(
            log_root.as_str(),
            Some(Box::new(DeltaError::EmptyLog)),
        )
        .into());
    }
    Ok(listing)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::fs::{OpenOptions, remove_file};
    use std::ops::RangeInclusive;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
    use std::time::{Duration, SystemTime};

    use bytes::Bytes;
    use test_utils::delta_path_for_version;
    use url::Url;
    use uuid::Uuid;

    use super::*;
    #[cfg(feature = "adaptive-metadata-in-dev")]
    use crate::actions::LOG_DOMAIN_METADATA_SCHEMA;
    use crate::actions::{CommitInfo, Metadata, Protocol};
    use crate::engine::sync::SyncEngine;
    use crate::engine::{CancellableEngine, DelegatingEngine};
    use crate::schema::{SchemaRef, schema_ref};
    use crate::snapshot::{Snapshot, SnapshotBuilder};
    use crate::table_features::TableFeature;
    #[cfg(feature = "adaptive-metadata-in-dev")]
    use crate::unit_test_utils::adaptive_metadata_fixtures::{
        adaptive_metadata_protocol_and_metadata, domain, last_manifest_commit_info,
        minimal_checkpoint_action, pm_rows, setup_table,
        write_commit_after_manifest_commit_with_timestamp, write_manifest_commit_with,
    };
    #[cfg(feature = "adaptive-metadata-in-dev")]
    use crate::unit_test_utils::assert_result_error_with_message;
    use crate::unit_test_utils::{Action, LocalMockTable, TestCancellationToken};
    use crate::utils::FoldWithOption as _;
    use crate::{
        EngineData, FileDataReadResultIterator, FileMeta, FileSize, FilteredEngineData,
        JsonHandler, KernelError, KernelResultIterator, PredicateRef, Version,
    };
    #[cfg(feature = "adaptive-metadata-in-dev")]
    use crate::{Result as DeltaResult, create_row, path::LogRoot};

    fn get_test_schema() -> SchemaRef {
        schema_ref! {
            nullable "value": INTEGER,
        }
    }

    fn set_mod_time(mock_table: &LocalMockTable, version: Version, timestamp: Timestamp) {
        let file_name = delta_path_for_version(version, "json")
            .filename()
            .unwrap()
            .to_string();
        let path = mock_table.table_root().join("_delta_log/").join(file_name);
        let file = OpenOptions::new().write(true).open(path).unwrap();
        let time = SystemTime::UNIX_EPOCH + Duration::from_millis(timestamp.try_into().unwrap());
        file.set_modified(time).unwrap();
    }

    /// Creates a test table with specified timestamps.
    ///
    /// # Arguments
    /// * `timestamps` - List of `(file_mod_ts, Option<ict_ts>)` for each version
    /// * `ict_enablement_version` - Version where ICT is enabled:
    ///   - `None`: ICT never enabled (file mod only)
    ///   - `Some(0)`: ICT enabled from creation
    ///   - `Some(n)`: ICT enabled at version n
    async fn mock_table_with_timestamps(
        timestamps: &[(Timestamp, Option<Timestamp>)],
        ict_enablement_version: Option<Version>,
    ) -> LocalMockTable {
        let mut mock_table = LocalMockTable::new();

        for (version, (file_mod_ts, ict_ts)) in timestamps.iter().enumerate() {
            let version = version as Version;
            let is_first = version == 0;
            let is_ict_enablement = ict_enablement_version == Some(version);
            let ict_from_creation = ict_enablement_version == Some(0) && is_first;

            let mut actions: Vec<Action> = vec![];

            // CommitInfo with optional ICT (must be first when ICT is present)
            if ict_ts.is_some() {
                actions.push(Action::CommitInfo(CommitInfo {
                    in_commit_timestamp: *ict_ts,
                    ..Default::default()
                }));
            }

            // Metadata: on first commit, or when enabling ICT
            if is_first || is_ict_enablement {
                let config = if ict_from_creation {
                    // ICT enabled from creation: no enablement version/timestamp
                    HashMap::from_iter([(
                        "delta.enableInCommitTimestamps".to_string(),
                        "true".to_string(),
                    )])
                } else if is_ict_enablement {
                    // ICT enabled at this version
                    HashMap::from_iter([
                        (
                            "delta.enableInCommitTimestamps".to_string(),
                            "true".to_string(),
                        ),
                        (
                            "delta.inCommitTimestampEnablementVersion".to_string(),
                            version.to_string(),
                        ),
                        (
                            "delta.inCommitTimestampEnablementTimestamp".to_string(),
                            ict_ts.unwrap().to_string(),
                        ),
                    ])
                } else {
                    HashMap::new()
                };
                actions.push(Action::Metadata(
                    Metadata::try_new(None, None, get_test_schema(), vec![], 0, config).unwrap(),
                ));
            }

            // Protocol on first commit
            if is_first {
                let writer_features: Option<Vec<TableFeature>> = if ict_enablement_version.is_some()
                {
                    Some(vec![TableFeature::InCommitTimestamp])
                } else {
                    Some(vec![])
                };
                actions.push(Action::Protocol(
                    Protocol::try_new(3, 7, Some(Vec::<String>::new()), writer_features).unwrap(),
                ));
            }

            // If no actions yet (non-first commit without ICT), add empty CommitInfo
            if actions.is_empty() {
                actions.push(Action::CommitInfo(CommitInfo::default()));
            }

            mock_table.commit(actions).await;
            set_mod_time(&mock_table, version, *file_mod_ts);
        }

        mock_table
    }

    /// Helper to build snapshot and log segment
    async fn build_test_snapshot(
        timestamps: &[(Timestamp, Option<Timestamp>)],
        ict_enablement: Option<Version>,
        at_version: Option<Version>,
    ) -> (LocalMockTable, SyncEngine, Arc<Snapshot>, LogSegment) {
        let table = mock_table_with_timestamps(timestamps, ict_enablement).await;
        let engine = SyncEngine::new();
        let path = Url::from_directory_path(table.table_root()).unwrap();
        let snapshot = Snapshot::builder_for(path)
            .fold_with(at_version, SnapshotBuilder::at_version)
            .build(&engine)
            .unwrap();
        let log_segment = LogSegment::for_timestamp_conversion(
            engine.storage_handler().as_ref(),
            snapshot.log_segment().log_root.clone(),
            snapshot.version(),
            None,
            vec![],
        )
        .unwrap();
        (table, engine, snapshot, log_segment)
    }

    // ====================================================================================
    // Tests for low-level internal functions: get_timestamp_search_bounds,
    // timestamp_to_version, linear_search_file_mod_timestamps
    // ====================================================================================

    // Table: v0=50, v1=150, v2=250 (file mod only), snapshot at v2 (no ICT)
    #[rstest::rstest]
    #[case::before_all(0)]
    #[case::within_range(100)]
    #[case::after_all(1000)]
    #[tokio::test]
    async fn test_search_bounds_no_ict(#[case] timestamp: Timestamp) {
        let timestamps = [
            (50, None),
            (150, None),
            (250, None),
            (350, Some(300)),
            (450, Some(400)),
        ];
        let (_table, _engine, snapshot, log_segment) =
            build_test_snapshot(&timestamps, Some(3), Some(2)).await;

        let res = get_timestamp_search_bounds(&snapshot, &log_segment, timestamp).unwrap();
        assert!(
            matches!(res, TimestampSearchBounds::FileModificationSearch),
            "{res:?}"
        );
    }

    // Table: v0=50, v1=150, v2=250 (file mod), v3=300, v4=400 (ICT enabled at v3)
    #[rstest::rstest]
    #[case::file_mod_region(50, TimestampSearchBounds::FileModificationSearchUntil { index: 3, ict_enablement_version: 3, ict_enablement_timestamp: 300 })]
    #[case::file_mod_between(60, TimestampSearchBounds::FileModificationSearchUntil { index: 3, ict_enablement_version: 3, ict_enablement_timestamp: 300 })]
    #[case::file_mod_last(299, TimestampSearchBounds::FileModificationSearchUntil { index: 3, ict_enablement_version: 3, ict_enablement_timestamp: 300 })]
    #[case::exact_enablement(300, TimestampSearchBounds::ExactMatch(3))]
    #[case::ict_after_enablement(301, TimestampSearchBounds::ICTSearchStartingFrom(3))]
    #[case::ict_far_future(1000, TimestampSearchBounds::ICTSearchStartingFrom(3))]
    #[tokio::test]
    async fn test_search_bounds_with_ict(
        #[case] timestamp: Timestamp,
        #[case] expected: TimestampSearchBounds,
    ) {
        let timestamps = [
            (50, None),
            (150, None),
            (250, None),
            (350, Some(300)),
            (450, Some(400)),
        ];
        let (_table, _engine, snapshot, log_segment) =
            build_test_snapshot(&timestamps, Some(3), None).await;

        let res = get_timestamp_search_bounds(&snapshot, &log_segment, timestamp).unwrap();
        assert_eq!(res, expected);
    }

    // Table: v0=100, v1=200, v2=300 (ICT from creation)
    #[rstest::rstest]
    #[case::before_all(50)]
    #[case::at_v0(100)]
    #[case::between_v0_v1(150)]
    #[case::after_all(1000)]
    #[tokio::test]
    async fn test_search_bounds_ict_from_creation(#[case] timestamp: Timestamp) {
        let timestamps = [(0, Some(100)), (0, Some(200)), (0, Some(300))];
        let (_table, _engine, snapshot, log_segment) =
            build_test_snapshot(&timestamps, Some(0), None).await;

        let res = get_timestamp_search_bounds(&snapshot, &log_segment, timestamp).unwrap();
        assert!(
            matches!(res, TimestampSearchBounds::ICTSearchStartingFrom(0)),
            "{res:?}"
        );
    }

    /// After cleanup removes the pre-ICT commits, every commit in the log segment has an
    /// in-commit timestamp. The search can start at index zero.
    #[rstest::rstest]
    #[case::before_all(50)]
    #[case::at_ict_enablement(300)]
    #[case::after_ict_enablement(350)]
    #[case::after_all(1000)]
    #[tokio::test]
    async fn test_search_bounds_fast_path_pre_ict_commits_cleaned_up(#[case] timestamp: Timestamp) {
        // Table: ICT enabled at v3 with ts=300, but only v3+ remain after cleanup
        let timestamps = [
            (50, None),
            (150, None),
            (250, None),
            (350, Some(300)),
            (450, Some(400)),
        ];
        let (table, engine, snapshot, _log_segment) =
            build_test_snapshot(&timestamps, Some(3), None).await;

        // Simulate cleanup: delete pre-ICT commit files (v0, v1, v2)
        let log_dir = table.table_root().join("_delta_log");
        for version in 0..3 {
            let file_name = format!("{:020}.json", version);
            std::fs::remove_file(log_dir.join(&file_name)).unwrap();
        }

        // Build a new log segment that only sees v3+ (simulating post-cleanup state)
        let cleaned_log_segment = LogSegment::for_timestamp_conversion(
            engine.storage_handler().as_ref(),
            snapshot.log_segment().log_root.clone(),
            snapshot.version(),
            None,
            vec![],
        )
        .unwrap();

        // Verify the log segment only contains v3+ (first_version=3 >= ict_enablement_version=3)
        assert_eq!(
            cleaned_log_segment.listed.ascending_commit_files[0].version,
            3
        );

        // The fast path should trigger: returns ICTSearchStartingFrom(0) for any timestamp
        let res = get_timestamp_search_bounds(&snapshot, &cleaned_log_segment, timestamp).unwrap();
        assert!(
            matches!(res, TimestampSearchBounds::ICTSearchStartingFrom(0)),
            "Expected fast path ICTSearchStartingFrom(0), got {res:?}"
        );
    }

    /// Tests reading timestamps from commits - both file modification and ICT.
    #[tokio::test]
    async fn test_reading_commit_timestamps() {
        // Table: v0=50, v1=150, v2=250 (file mod), v3=300, v4=400 (ICT at v3)
        let timestamps = [
            (50, None),
            (150, None),
            (250, None),
            (350, Some(300)),
            (450, Some(400)),
        ];
        let (_table, engine, _snapshot, log_segment) =
            build_test_snapshot(&timestamps, Some(3), None).await;
        let commits = &log_segment.listed.ascending_commit_files;

        // File modification timestamps are set correctly
        assert_eq!(commits[0].location.last_modified, 50);
        assert_eq!(commits[1].location.last_modified, 150);
        assert_eq!(commits[2].location.last_modified, 250);

        // Reading ICT from file without ICT returns error
        let res = commits[0].read_in_commit_timestamp(&engine);
        assert!(res.is_err(), "Expected error for file without ICT: {res:?}");

        // Reading ICT from non-existent file returns error
        let mut fake_log_path = commits[0].clone();
        let failing_path = if cfg!(windows) {
            "C:\\phony\\path"
        } else {
            "/phony/path"
        };
        fake_log_path.location.location = Url::from_file_path(failing_path).unwrap();
        let res = fake_log_path.read_in_commit_timestamp(&engine);
        assert!(
            res.is_err(),
            "Expected error for non-existent file: {res:?}"
        );

        // In-commit timestamps read correctly
        assert_eq!(commits[3].read_in_commit_timestamp(&engine).unwrap(), 300);
        assert_eq!(commits[4].read_in_commit_timestamp(&engine).unwrap(), 400);
    }

    // Table: v0=50, v1=150, v2=250 (file mod), v3=300, v4=400 (ICT at v3)
    #[rstest::rstest]
    #[case::before_all_lub(0, Bound::LeastUpper, Some(CommitAt::new(0, 50)))]
    #[case::before_all_glb(0, Bound::GreatestLower, None)]
    #[case::negative_lub(-1, Bound::LeastUpper, Some(CommitAt::new(0, 50)))]
    #[case::after_all_lub(1000, Bound::LeastUpper, None)]
    #[case::after_all_glb(1000, Bound::GreatestLower, Some(CommitAt::new(4, 400)))]
    #[case::exact_v0_lub(50, Bound::LeastUpper, Some(CommitAt::new(0, 50)))]
    #[case::exact_v0_glb(50, Bound::GreatestLower, Some(CommitAt::new(0, 50)))]
    #[case::exact_v1_lub(150, Bound::LeastUpper, Some(CommitAt::new(1, 150)))]
    #[case::exact_v1_glb(150, Bound::GreatestLower, Some(CommitAt::new(1, 150)))]
    #[case::exact_v3_ict_lub(300, Bound::LeastUpper, Some(CommitAt::new(3, 300)))]
    #[case::exact_v3_ict_glb(300, Bound::GreatestLower, Some(CommitAt::new(3, 300)))]
    #[case::between_v0_v1_lub(100, Bound::LeastUpper, Some(CommitAt::new(1, 150)))]
    #[case::between_v0_v1_glb(100, Bound::GreatestLower, Some(CommitAt::new(0, 50)))]
    #[case::just_after_last_file_mod_lub(251, Bound::LeastUpper, Some(CommitAt::new(3, 300)))]
    #[case::just_after_last_file_mod_glb(251, Bound::GreatestLower, Some(CommitAt::new(2, 250)))]
    #[case::just_before_ict_lub(299, Bound::LeastUpper, Some(CommitAt::new(3, 300)))]
    #[case::just_before_ict_glb(299, Bound::GreatestLower, Some(CommitAt::new(2, 250)))]
    #[case::just_after_ict_glb(301, Bound::GreatestLower, Some(CommitAt::new(3, 300)))]
    #[case::just_after_ict_lub(301, Bound::LeastUpper, Some(CommitAt::new(4, 400)))]
    #[case::between_ict_commits(350, Bound::GreatestLower, Some(CommitAt::new(3, 300)))]
    #[case::between_ict_commits_lub(350, Bound::LeastUpper, Some(CommitAt::new(4, 400)))]
    #[tokio::test]
    async fn test_timestamp_to_version_standard_table(
        #[case] timestamp: Timestamp,
        #[case] bound: Bound,
        #[case] expected: Option<CommitAt>,
    ) {
        let timestamps = [
            (50, None),
            (150, None),
            (250, None),
            (350, Some(300)),
            (450, Some(400)),
        ];
        let (_table, engine, snapshot, _log_segment) =
            build_test_snapshot(&timestamps, Some(3), None).await;

        let res = timestamp_to_version(
            &snapshot,
            &engine,
            timestamp,
            bound,
            HistoryCommitType::Published,
        );
        match expected {
            Some(commit) => assert_eq!(res.unwrap(), commit),
            None => assert!(
                matches!(res, Err(LogHistoryError::TimestampOutOfRange { .. })),
                "{res:?}"
            ),
        }
    }

    // Table: v0=100, v1=200, v2=300 (ICT from creation)
    #[rstest::rstest]
    #[case::exact_v0_glb(100, Bound::GreatestLower, Some(CommitAt::new(0, 100)))]
    #[case::exact_v0_lub(100, Bound::LeastUpper, Some(CommitAt::new(0, 100)))]
    #[case::between_v0_v1_glb(150, Bound::GreatestLower, Some(CommitAt::new(0, 100)))]
    #[case::between_v0_v1_lub(150, Bound::LeastUpper, Some(CommitAt::new(1, 200)))]
    #[case::between_v1_v2_glb(250, Bound::GreatestLower, Some(CommitAt::new(1, 200)))]
    #[case::between_v1_v2_lub(250, Bound::LeastUpper, Some(CommitAt::new(2, 300)))]
    #[case::before_all_glb(50, Bound::GreatestLower, None)]
    #[case::before_all_lub(50, Bound::LeastUpper, Some(CommitAt::new(0, 100)))]
    #[tokio::test]
    async fn test_ict_from_creation(
        #[case] timestamp: Timestamp,
        #[case] bound: Bound,
        #[case] expected: Option<CommitAt>,
    ) {
        let mock_table =
            mock_table_with_timestamps(&[(0, Some(100)), (0, Some(200)), (0, Some(300))], Some(0))
                .await;
        let engine = SyncEngine::new();
        let path = Url::from_directory_path(mock_table.table_root()).unwrap();
        let snapshot = Snapshot::builder_for(path).build(&engine).unwrap();

        let res = timestamp_to_version(
            &snapshot,
            &engine,
            timestamp,
            bound,
            HistoryCommitType::Published,
        );
        match expected {
            Some(commit) => assert_eq!(res.unwrap(), commit),
            None => assert!(
                matches!(res, Err(LogHistoryError::TimestampOutOfRange { .. })),
                "{res:?}"
            ),
        }
    }

    /// Single commit table: v0=100 (file mod only)
    #[rstest::rstest]
    #[case::exact_glb(100, Bound::GreatestLower, Some(CommitAt::new(0, 100)))]
    #[case::exact_lub(100, Bound::LeastUpper, Some(CommitAt::new(0, 100)))]
    #[case::before_glb(50, Bound::GreatestLower, None)]
    #[case::before_lub(50, Bound::LeastUpper, Some(CommitAt::new(0, 100)))]
    #[case::after_glb(150, Bound::GreatestLower, Some(CommitAt::new(0, 100)))]
    #[case::after_lub(150, Bound::LeastUpper, None)]
    #[tokio::test]
    async fn test_single_commit(
        #[case] timestamp: Timestamp,
        #[case] bound: Bound,
        #[case] expected: Option<CommitAt>,
    ) {
        let mock_table = mock_table_with_timestamps(&[(100, None)], None).await;
        let engine = SyncEngine::new();
        let path = Url::from_directory_path(mock_table.table_root()).unwrap();
        let snapshot = Snapshot::builder_for(path).build(&engine).unwrap();

        let res = timestamp_to_version(
            &snapshot,
            &engine,
            timestamp,
            bound,
            HistoryCommitType::Published,
        );
        match expected {
            Some(commit) => assert_eq!(res.unwrap(), commit),
            None => assert!(
                matches!(res, Err(LogHistoryError::TimestampOutOfRange { .. })),
                "{res:?}"
            ),
        }
    }

    /// Non-monotonic file mod timestamps (clock skew):
    /// Raw: v0=100, v1=200, v2=150, v3=180, v4=300
    /// Monotonized: v0=100, v1=200, v2=201, v3=202, v4=300
    #[rstest::rstest]
    #[case::exact_v0_glb(100, Bound::GreatestLower, Some(CommitAt::new(0, 100)))]
    #[case::exact_v1_glb(200, Bound::GreatestLower, Some(CommitAt::new(1, 200)))]
    #[case::monotonized_v2_glb(201, Bound::GreatestLower, Some(CommitAt::new(2, 201)))]
    #[case::monotonized_v3_glb(202, Bound::GreatestLower, Some(CommitAt::new(3, 202)))]
    #[case::between_v3_v4_glb(250, Bound::GreatestLower, Some(CommitAt::new(3, 202)))]
    #[case::exact_v4_glb(300, Bound::GreatestLower, Some(CommitAt::new(4, 300)))]
    #[case::raw_v2_maps_to_v1_lub(150, Bound::LeastUpper, Some(CommitAt::new(1, 200)))]
    #[case::monotonized_v2_lub(201, Bound::LeastUpper, Some(CommitAt::new(2, 201)))]
    #[case::after_v3_monotonized_lub(203, Bound::LeastUpper, Some(CommitAt::new(4, 300)))]
    #[tokio::test]
    async fn test_non_monotonic_timestamps(
        #[case] timestamp: Timestamp,
        #[case] bound: Bound,
        #[case] expected: Option<CommitAt>,
    ) {
        let mock_table = mock_table_with_timestamps(
            &[
                (100, None),
                (200, None),
                (150, None),
                (180, None),
                (300, None),
            ],
            None,
        )
        .await;
        let engine = SyncEngine::new();
        let path = Url::from_directory_path(mock_table.table_root()).unwrap();
        let snapshot = Snapshot::builder_for(path).build(&engine).unwrap();

        let res = timestamp_to_version(
            &snapshot,
            &engine,
            timestamp,
            bound,
            HistoryCommitType::Published,
        );
        match expected {
            Some(commit) => assert_eq!(res.unwrap(), commit),
            None => assert!(
                matches!(res, Err(LogHistoryError::TimestampOutOfRange { .. })),
                "{res:?}"
            ),
        }
    }

    /// Verifies `nearest_timestamp` is populated on `TimestampOutOfRange`. Covers
    /// the three reachable populate sites: linear file-mod search out-of-range,
    /// ICT binary-search out-of-range, and the snapshot short-circuit.
    #[rstest::rstest]
    // Linear file-mod GLB: timestamp below earliest commit on the standard table.
    // nearest = Earliest(commits[0].last_modified) = Earliest(50).
    #[case::linear_glb_below_earliest(
        &[(50, None), (150, None), (250, None), (350, Some(300)), (450, Some(400))],
        Some(3),
        0,
        Bound::GreatestLower,
        NearestTimestamp::Earliest(50),
    )]
    // Snapshot short-circuit LUB: timestamp above the snapshot's ICT (snap_ts = 400).
    #[case::short_circuit_lub_after_snapshot(
        &[(50, None), (150, None), (250, None), (350, Some(300)), (450, Some(400))],
        Some(3),
        1000,
        Bound::LeastUpper,
        NearestTimestamp::Latest(400),
    )]
    // ICT binary-search GLB: timestamp below earliest ICT on an ICT-from-creation
    // table. nearest = Earliest(ICT(v0)) = Earliest(100).
    #[case::ict_glb_below_earliest(
        &[(0, Some(100)), (0, Some(200)), (0, Some(300))],
        Some(0),
        50,
        Bound::GreatestLower,
        NearestTimestamp::Earliest(100),
    )]
    #[tokio::test]
    async fn test_timestamp_out_of_range_nearest_timestamp(
        #[case] timestamps: &[(Timestamp, Option<Timestamp>)],
        #[case] ict_enablement: Option<Version>,
        #[case] timestamp: Timestamp,
        #[case] bound: Bound,
        #[case] expected_nearest: NearestTimestamp,
    ) {
        let (_table, engine, snapshot, _log_segment) =
            build_test_snapshot(timestamps, ict_enablement, None).await;

        let err = timestamp_to_version(
            &snapshot,
            &engine,
            timestamp,
            bound,
            HistoryCommitType::Published,
        )
        .unwrap_err();
        let LogHistoryError::TimestampOutOfRange {
            nearest_timestamp, ..
        } = err
        else {
            panic!("expected TimestampOutOfRange, got {err:?}");
        };
        assert_eq!(nearest_timestamp, expected_nearest);
    }

    /// ICT enabled at v3 but v4 is missing its ICT timestamp (error case).
    /// Table: v0=50, v1=150, v2=250 (file mod), v3=300 (ICT), v4=450 (missing ICT)
    #[tokio::test]
    async fn test_missing_ict_after_enablement() {
        // Create table where v4 is after ICT enablement but doesn't have an ICT
        let timestamps = [
            (50, None),
            (150, None),
            (250, None),
            (350, Some(300)), // ICT enabled at v3
            (450, None),      // v4 missing ICT (bug in writer!)
        ];
        let table = mock_table_with_timestamps(&timestamps, Some(3)).await;
        let engine = SyncEngine::new();
        let path = Url::from_directory_path(table.table_root()).unwrap();
        let snapshot = Snapshot::builder_for(path).build(&engine).unwrap();

        // Search for timestamp 350 which would need to search in ICT range (v3+)
        // The search will try to read ICT from v4 which is missing
        let res = timestamp_to_version(
            &snapshot,
            &engine,
            350,
            Bound::LeastUpper,
            HistoryCommitType::Published,
        );
        assert!(
            matches!(res, Err(LogHistoryError::Internal { .. })),
            "Expected internal error for missing ICT: {res:?}"
        );
    }

    // ====================================================================================
    // Tests for high-level public APIs: latest_version_as_of, first_version_after,
    // timestamp_range_to_versions
    // ====================================================================================

    // Table: v0=50, v1=150, v2=250 (file mod), v3=300, v4=400 (ICT at v3)
    // Matches test_timestamp_to_version_standard_table cases for GreatestLower bound
    #[rstest::rstest]
    #[case::before_all(0, None)]
    #[case::exact_v0(50, Some(CommitAt::new(0, 50)))]
    #[case::between_v0_v1(100, Some(CommitAt::new(0, 50)))]
    #[case::exact_v1(150, Some(CommitAt::new(1, 150)))]
    #[case::just_after_last_file_mod(251, Some(CommitAt::new(2, 250)))]
    #[case::just_before_ict(299, Some(CommitAt::new(2, 250)))]
    #[case::exact_ict_enablement(300, Some(CommitAt::new(3, 300)))]
    #[case::just_after_ict(301, Some(CommitAt::new(3, 300)))]
    #[case::between_ict_commits(350, Some(CommitAt::new(3, 300)))]
    #[case::after_all(1000, Some(CommitAt::new(4, 400)))]
    #[tokio::test]
    async fn test_latest_version_as_of(
        #[case] timestamp: Timestamp,
        #[case] expected: Option<CommitAt>,
    ) {
        let timestamps = [
            (50, None),
            (150, None),
            (250, None),
            (350, Some(300)),
            (450, Some(400)),
        ];
        let table = mock_table_with_timestamps(&timestamps, Some(3)).await;
        let engine = SyncEngine::new();
        let path = Url::from_directory_path(table.table_root()).unwrap();
        let snapshot = Snapshot::builder_for(path).build(&engine).unwrap();

        let res = latest_version_as_of(&snapshot, &engine, timestamp, HistoryCommitType::Published);
        match expected {
            Some(commit) => assert_eq!(res.unwrap(), commit),
            None => assert!(res.is_err(), "{res:?}"),
        }
    }

    // Table: v0=50, v1=150, v2=250 (file mod), v3=300, v4=400 (ICT at v3)
    // Matches test_timestamp_to_version_standard_table cases for LeastUpper bound
    #[rstest::rstest]
    #[case::before_all(0, Some(CommitAt::new(0, 50)))]
    #[case::exact_v0(50, Some(CommitAt::new(0, 50)))]
    #[case::between_v0_v1(100, Some(CommitAt::new(1, 150)))]
    #[case::exact_v1(150, Some(CommitAt::new(1, 150)))]
    #[case::just_after_last_file_mod(251, Some(CommitAt::new(3, 300)))]
    #[case::just_before_ict(299, Some(CommitAt::new(3, 300)))]
    #[case::exact_ict_enablement(300, Some(CommitAt::new(3, 300)))]
    #[case::just_after_ict(301, Some(CommitAt::new(4, 400)))]
    #[case::between_ict_commits(350, Some(CommitAt::new(4, 400)))]
    #[case::after_all(1000, None)]
    #[tokio::test]
    async fn test_first_version_after(
        #[case] timestamp: Timestamp,
        #[case] expected: Option<CommitAt>,
    ) {
        let timestamps = [
            (50, None),
            (150, None),
            (250, None),
            (350, Some(300)),
            (450, Some(400)),
        ];
        let table = mock_table_with_timestamps(&timestamps, Some(3)).await;
        let engine = SyncEngine::new();
        let path = Url::from_directory_path(table.table_root()).unwrap();
        let snapshot = Snapshot::builder_for(path).build(&engine).unwrap();

        let res = first_version_after(&snapshot, &engine, timestamp, HistoryCommitType::Published);
        match expected {
            Some(commit) => assert_eq!(res.unwrap(), commit),
            None => assert!(res.is_err(), "{res:?}"),
        }
    }

    /// Table: v0=50, v1=150, v2=250 (file mod), v3=300, v4=400 (ICT at v3)
    #[rstest::rstest]
    #[case::basic_range(50, Some(300), Ok((0, Some(3))))]
    #[case::no_end(100, None, Ok((1, None)))]
    #[case::start_equals_end(150, Some(150), Ok((1, Some(1))))]
    #[case::spanning_ict_boundary(100, Some(350), Ok((1, Some(3))))]
    #[case::entire_table(0, Some(1000), Ok((0, Some(4))))]
    #[case::exact_v0_to_v1(50, Some(150), Ok((0, Some(1))))]
    #[case::exact_v1_to_v2(150, Some(250), Ok((1, Some(2))))]
    #[case::exact_v3_ict_to_v4(300, Some(400), Ok((3, Some(4))))]
    #[case::between_v0_v1_to_exact_v2(100, Some(250), Ok((1, Some(2))))]
    #[case::just_after_last_file_mod_no_end(251, None, Ok((3, None)))]
    #[case::just_before_ict_to_just_after(299, Some(301), Ok((3, Some(3))))]
    #[case::exact_ict_to_after_all(300, Some(1000), Ok((3, Some(4))))]
    #[case::between_ict_commits(350, Some(400), Ok((4, Some(4))))]
    #[case::just_after_ict_to_end(301, Some(1000), Ok((4, Some(4))))]
    #[case::end_before_all_fails(0, Some(40), Err(()))]
    #[case::start_after_all_fails(500, Some(1000), Err(()))]
    #[tokio::test]
    async fn test_timestamp_range_to_versions(
        #[case] start: Timestamp,
        #[case] end: Option<Timestamp>,
        #[case] expected: KernelResult<(Version, Option<Version>), ()>,
    ) {
        let timestamps = [
            (50, None),
            (150, None),
            (250, None),
            (350, Some(300)),
            (450, Some(400)),
        ];
        let table = mock_table_with_timestamps(&timestamps, Some(3)).await;
        let engine = SyncEngine::new();
        let path = Url::from_directory_path(table.table_root()).unwrap();
        let snapshot = Snapshot::builder_for(path).build(&engine).unwrap();

        let res = timestamp_range_to_versions(&snapshot, &engine, start, end);
        match expected {
            Ok(v) => assert_eq!(res.unwrap(), v),
            Err(()) => assert!(res.is_err(), "{res:?}"),
        }
    }

    #[tokio::test]
    async fn test_timestamp_range_invalid_range() {
        // Table: v0=50, v1=150, v2=250 (file mod), v3=300, v4=400 (ICT at v3)
        let timestamps = [
            (50, None),
            (150, None),
            (250, None),
            (350, Some(300)),
            (450, Some(400)),
        ];
        let table = mock_table_with_timestamps(&timestamps, Some(3)).await;
        let engine = SyncEngine::new();
        let path = Url::from_directory_path(table.table_root()).unwrap();
        let snapshot = Snapshot::builder_for(path).build(&engine).unwrap();

        let res = timestamp_range_to_versions(&snapshot, &engine, 300, Some(100));
        assert!(
            matches!(
                res,
                Err(crate::KernelError::LogHistory(ref e))
                    if matches!(**e, LogHistoryError::InvalidTimestampRange { .. })
            ),
            "{res:?}"
        );
    }

    #[tokio::test]
    async fn test_timestamp_range_empty_range() {
        // Table: v0=50, v1=150, v2=250 (file mod), v3=300, v4=400 (ICT at v3)
        let timestamps = [
            (50, None),
            (150, None),
            (250, None),
            (350, Some(300)),
            (450, Some(400)),
        ];
        let table = mock_table_with_timestamps(&timestamps, Some(3)).await;
        let engine = SyncEngine::new();
        let path = Url::from_directory_path(table.table_root()).unwrap();
        let snapshot = Snapshot::builder_for(path).build(&engine).unwrap();

        // Timestamps 51-149 fall between v0 (ts=50) and v1 (ts=150)
        let res = timestamp_range_to_versions(&snapshot, &engine, 51, Some(149));
        assert!(
            matches!(
                res,
                Err(crate::KernelError::LogHistory(ref e))
                    if matches!(**e, LogHistoryError::EmptyTimestampRange { between_version: 0, .. })
            ),
            "{res:?}"
        );
    }

    // ====================================================================================
    // High-level API tests for additional table configurations
    // ====================================================================================

    /// File-mod-only table (no ICT): v0=100, v1=200, v2=300
    #[rstest::rstest]
    #[case::exact_match(200, Some(CommitAt::new(1, 200)))]
    #[case::between_commits(150, Some(CommitAt::new(0, 100)))]
    #[case::after_all(500, Some(CommitAt::new(2, 300)))]
    #[case::before_all(50, None)]
    #[tokio::test]
    async fn test_latest_version_as_of_file_mod_only(
        #[case] timestamp: Timestamp,
        #[case] expected: Option<CommitAt>,
    ) {
        let table =
            mock_table_with_timestamps(&[(100, None), (200, None), (300, None)], None).await;
        let engine = SyncEngine::new();
        let path = Url::from_directory_path(table.table_root()).unwrap();
        let snapshot = Snapshot::builder_for(path).build(&engine).unwrap();

        let res = latest_version_as_of(&snapshot, &engine, timestamp, HistoryCommitType::Published);
        match expected {
            Some(commit) => assert_eq!(res.unwrap(), commit),
            None => assert!(res.is_err(), "{res:?}"),
        }
    }

    /// File-mod-only table (no ICT): v0=100, v1=200, v2=300
    #[rstest::rstest]
    #[case::exact_match(200, Some(CommitAt::new(1, 200)))]
    #[case::between_commits(150, Some(CommitAt::new(1, 200)))]
    #[case::before_all(50, Some(CommitAt::new(0, 100)))]
    #[case::after_all(500, None)]
    #[tokio::test]
    async fn test_first_version_after_file_mod_only(
        #[case] timestamp: Timestamp,
        #[case] expected: Option<CommitAt>,
    ) {
        let table =
            mock_table_with_timestamps(&[(100, None), (200, None), (300, None)], None).await;
        let engine = SyncEngine::new();
        let path = Url::from_directory_path(table.table_root()).unwrap();
        let snapshot = Snapshot::builder_for(path).build(&engine).unwrap();

        let res = first_version_after(&snapshot, &engine, timestamp, HistoryCommitType::Published);
        match expected {
            Some(commit) => assert_eq!(res.unwrap(), commit),
            None => assert!(res.is_err(), "{res:?}"),
        }
    }

    /// ICT from creation: v0=100, v1=200, v2=300 (all ICT)
    #[rstest::rstest]
    #[case::exact_match(200, Some(CommitAt::new(1, 200)))]
    #[case::between_commits(150, Some(CommitAt::new(0, 100)))]
    #[case::after_all(500, Some(CommitAt::new(2, 300)))]
    #[case::before_all(50, None)]
    #[tokio::test]
    async fn test_latest_version_as_of_ict_from_creation(
        #[case] timestamp: Timestamp,
        #[case] expected: Option<CommitAt>,
    ) {
        let table =
            mock_table_with_timestamps(&[(0, Some(100)), (0, Some(200)), (0, Some(300))], Some(0))
                .await;
        let engine = SyncEngine::new();
        let path = Url::from_directory_path(table.table_root()).unwrap();
        let snapshot = Snapshot::builder_for(path).build(&engine).unwrap();

        let res = latest_version_as_of(&snapshot, &engine, timestamp, HistoryCommitType::Published);
        match expected {
            Some(commit) => assert_eq!(res.unwrap(), commit),
            None => assert!(res.is_err(), "{res:?}"),
        }
    }

    /// ICT from creation: v0=100, v1=200, v2=300 (all ICT)
    #[rstest::rstest]
    #[case::exact_match(200, Some(CommitAt::new(1, 200)))]
    #[case::between_commits(150, Some(CommitAt::new(1, 200)))]
    #[case::before_all(50, Some(CommitAt::new(0, 100)))]
    #[case::after_all(500, None)]
    #[tokio::test]
    async fn test_first_version_after_ict_from_creation(
        #[case] timestamp: Timestamp,
        #[case] expected: Option<CommitAt>,
    ) {
        let table =
            mock_table_with_timestamps(&[(0, Some(100)), (0, Some(200)), (0, Some(300))], Some(0))
                .await;
        let engine = SyncEngine::new();
        let path = Url::from_directory_path(table.table_root()).unwrap();
        let snapshot = Snapshot::builder_for(path).build(&engine).unwrap();

        let res = first_version_after(&snapshot, &engine, timestamp, HistoryCommitType::Published);
        match expected {
            Some(commit) => assert_eq!(res.unwrap(), commit),
            None => assert!(res.is_err(), "{res:?}"),
        }
    }

    /// Non-monotonic file mod timestamps (clock skew):
    /// Raw: v0=100, v1=200, v2=150, v3=180, v4=300
    /// Monotonized: v0=100, v1=200, v2=201, v3=202, v4=300
    #[rstest::rstest]
    #[case::exact_v1(200, Some(CommitAt::new(1, 200)))]
    #[case::monotonized_v2(201, Some(CommitAt::new(2, 201)))]
    #[case::monotonized_v3(202, Some(CommitAt::new(3, 202)))]
    #[case::between_v3_v4(250, Some(CommitAt::new(3, 202)))]
    #[case::raw_v2_between_v0_v1(150, Some(CommitAt::new(0, 100)))]
    #[tokio::test]
    async fn test_latest_version_as_of_non_monotonic(
        #[case] timestamp: Timestamp,
        #[case] expected: Option<CommitAt>,
    ) {
        let table = mock_table_with_timestamps(
            &[
                (100, None),
                (200, None),
                (150, None), // Clock skew - earlier than v1
                (180, None), // Clock skew - earlier than v1
                (300, None),
            ],
            None,
        )
        .await;
        let engine = SyncEngine::new();
        let path = Url::from_directory_path(table.table_root()).unwrap();
        let snapshot = Snapshot::builder_for(path).build(&engine).unwrap();

        let res = latest_version_as_of(&snapshot, &engine, timestamp, HistoryCommitType::Published);
        match expected {
            Some(commit) => assert_eq!(res.unwrap(), commit),
            None => assert!(res.is_err(), "{res:?}"),
        }
    }

    /// Non-monotonic file mod timestamps (clock skew):
    /// Raw: v0=100, v1=200, v2=150, v3=180, v4=300
    /// Monotonized: v0=100, v1=200, v2=201, v3=202, v4=300
    #[rstest::rstest]
    #[case::exact_v1(200, Some(CommitAt::new(1, 200)))]
    #[case::monotonized_v2(201, Some(CommitAt::new(2, 201)))]
    #[case::monotonized_v3(202, Some(CommitAt::new(3, 202)))]
    #[case::after_v3_monotonized(203, Some(CommitAt::new(4, 300)))]
    #[case::raw_v2_maps_to_v1(150, Some(CommitAt::new(1, 200)))]
    #[tokio::test]
    async fn test_first_version_after_non_monotonic(
        #[case] timestamp: Timestamp,
        #[case] expected: Option<CommitAt>,
    ) {
        let table = mock_table_with_timestamps(
            &[
                (100, None),
                (200, None),
                (150, None), // Clock skew - earlier than v1
                (180, None), // Clock skew - earlier than v1
                (300, None),
            ],
            None,
        )
        .await;
        let engine = SyncEngine::new();
        let path = Url::from_directory_path(table.table_root()).unwrap();
        let snapshot = Snapshot::builder_for(path).build(&engine).unwrap();

        let res = first_version_after(&snapshot, &engine, timestamp, HistoryCommitType::Published);
        match expected {
            Some(commit) => assert_eq!(res.unwrap(), commit),
            None => assert!(res.is_err(), "{res:?}"),
        }
    }

    /// Builds a table from `timestamps` (file-modification times, one per version starting at
    /// v0, no ICT), then simulates log cleanup: writes an empty placeholder checkpoint at
    /// `checkpoint_version` and deletes commit files for versions
    /// `0..=log_cleanup_until_version`.
    async fn build_mock_table_with_log_cleanup(
        timestamps: &[Timestamp],
        checkpoint_version: Version,
        log_cleanup_until_version: Version,
    ) -> (LocalMockTable, SyncEngine, Arc<Snapshot>) {
        let timestamps: Vec<_> = timestamps.iter().map(|&ts| (ts, None)).collect();
        let table = mock_table_with_timestamps(&timestamps, None).await;
        let engine = SyncEngine::new();
        let path = Url::from_directory_path(table.table_root()).unwrap();
        let snapshot = Snapshot::builder_for(path).build(&engine).unwrap();

        let log_dir = table.table_root().join("_delta_log");
        std::fs::write(
            log_dir.join(format!("{checkpoint_version:020}.checkpoint.parquet")),
            b"x",
        )
        .unwrap();
        for version in 0..=log_cleanup_until_version {
            remove_file(log_dir.join(format!("{version:020}.json"))).unwrap();
        }

        (table, engine, snapshot)
    }

    #[rstest::rstest]
    #[case::published_glb_orphan_v1(
        HistoryCommitType::Published,
        15,
        Bound::GreatestLower,
        Some(CommitAt::new(1, 10))
    )]
    #[case::recreatable_glb_orphan_v1(
        HistoryCommitType::Recreatable,
        15,
        Bound::GreatestLower,
        None
    )]
    #[case::published_glb_orphan_v2(
        HistoryCommitType::Published,
        25,
        Bound::GreatestLower,
        Some(CommitAt::new(2, 20))
    )]
    #[case::recreatable_glb_orphan_v2(
        HistoryCommitType::Recreatable,
        25,
        Bound::GreatestLower,
        None
    )]
    #[case::published_lub_orphan(
        HistoryCommitType::Published,
        15,
        Bound::LeastUpper,
        Some(CommitAt::new(2, 20))
    )]
    #[case::recreatable_lub_anchor(
        HistoryCommitType::Recreatable,
        15,
        Bound::LeastUpper,
        Some(CommitAt::new(3, 30))
    )]
    #[tokio::test]
    async fn test_timestamp_to_version_with_commit_type(
        #[case] commit_type: HistoryCommitType,
        #[case] timestamp: Timestamp,
        #[case] bound: Bound,
        #[case] expected: Option<CommitAt>,
    ) {
        let (_table, engine, snapshot) =
            build_mock_table_with_log_cleanup(&[5, 10, 20, 30, 40, 50], 3, 0).await;

        let res = timestamp_to_version(&snapshot, &engine, timestamp, bound, commit_type);
        match expected {
            Some(commit) => assert_eq!(res.unwrap(), commit),
            None => assert!(
                matches!(res, Err(LogHistoryError::TimestampOutOfRange { .. })),
                "{res:?}"
            ),
        }
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn test_timestamp_to_version_recreatable_matches_published_when_v0_present(
        #[values(0, 50, 100, 250, 300, 350, 1000)] timestamp: Timestamp,
        #[values(Bound::GreatestLower, Bound::LeastUpper)] bound: Bound,
    ) {
        let timestamps = [
            (50, None),
            (150, None),
            (250, None),
            (350, Some(300)),
            (450, Some(400)),
        ];
        let (_table, engine, snapshot, _log_segment) =
            build_test_snapshot(&timestamps, Some(3), None).await;

        let published = timestamp_to_version(
            &snapshot,
            &engine,
            timestamp,
            bound,
            HistoryCommitType::Published,
        );
        let recreatable = timestamp_to_version(
            &snapshot,
            &engine,
            timestamp,
            bound,
            HistoryCommitType::Recreatable,
        );
        match (published, recreatable) {
            (Ok(p), Ok(r)) => assert_eq!(p, r, "diverged at ts={timestamp} bound={bound:?}"),
            (Err(_), Err(_)) => {}
            (p, r) => {
                panic!(
                    "Published and Recreatable diverged at ts={timestamp} bound={bound:?}: {p:?} vs {r:?}"
                )
            }
        }
    }

    #[rstest::rstest]
    #[case::published_sees_orphan(HistoryCommitType::Published, 25, Some(CommitAt::new(2, 20)))]
    #[case::recreatable_excludes_orphan(HistoryCommitType::Recreatable, 25, None)]
    #[tokio::test]
    async fn test_latest_version_as_of_with_commit_type(
        #[case] commit_type: HistoryCommitType,
        #[case] timestamp: Timestamp,
        #[case] expected: Option<CommitAt>,
    ) {
        let (_table, engine, snapshot) =
            build_mock_table_with_log_cleanup(&[5, 10, 20, 30, 40, 50], 3, 0).await;

        let res = latest_version_as_of(&snapshot, &engine, timestamp, commit_type);
        match expected {
            Some(commit) => assert_eq!(res.unwrap(), commit),
            None => assert!(res.is_err(), "{res:?}"),
        }
    }

    #[rstest::rstest]
    #[case::published_sees_orphan(HistoryCommitType::Published, 15, CommitAt::new(2, 20))]
    #[case::recreatable_skips_to_anchor(HistoryCommitType::Recreatable, 15, CommitAt::new(3, 30))]
    #[tokio::test]
    async fn test_first_version_after_with_commit_type(
        #[case] commit_type: HistoryCommitType,
        #[case] timestamp: Timestamp,
        #[case] expected: CommitAt,
    ) {
        let (_table, engine, snapshot) =
            build_mock_table_with_log_cleanup(&[5, 10, 20, 30, 40, 50], 3, 0).await;

        let res = first_version_after(&snapshot, &engine, timestamp, commit_type).unwrap();
        assert_eq!(res, expected);
    }

    /// timestamp_range_to_versions with file-mod-only table (v0=100, v1=200, v2=300)
    #[rstest::rstest]
    #[case::basic_range(100, Some(200), Ok((0, Some(1))))]
    #[case::entire_table(50, Some(500), Ok((0, Some(2))))]
    #[case::no_end(150, None, Ok((1, None)))]
    #[case::exact_v0_to_v2(100, Some(300), Ok((0, Some(2))))]
    #[case::between_commits(150, Some(250), Ok((1, Some(1))))]
    #[case::start_equals_end_exact(200, Some(200), Ok((1, Some(1))))]
    #[case::end_before_all_fails(50, Some(80), Err(()))]
    #[case::start_after_all_fails(400, Some(500), Err(()))]
    #[tokio::test]
    async fn test_timestamp_range_file_mod_only(
        #[case] start: Timestamp,
        #[case] end: Option<Timestamp>,
        #[case] expected: KernelResult<(Version, Option<Version>), ()>,
    ) {
        let table =
            mock_table_with_timestamps(&[(100, None), (200, None), (300, None)], None).await;
        let engine = SyncEngine::new();
        let path = Url::from_directory_path(table.table_root()).unwrap();
        let snapshot = Snapshot::builder_for(path).build(&engine).unwrap();

        let res = timestamp_range_to_versions(&snapshot, &engine, start, end);
        match expected {
            Ok(v) => assert_eq!(res.unwrap(), v),
            Err(()) => assert!(res.is_err(), "{res:?}"),
        }
    }

    /// timestamp_range_to_versions with ICT from creation (v0=100, v1=200, v2=300)
    #[rstest::rstest]
    #[case::basic_range(100, Some(200), Ok((0, Some(1))))]
    #[case::entire_table(50, Some(500), Ok((0, Some(2))))]
    #[case::no_end(150, None, Ok((1, None)))]
    #[case::exact_v0_to_v2(100, Some(300), Ok((0, Some(2))))]
    #[case::between_commits(150, Some(250), Ok((1, Some(1))))]
    #[case::start_equals_end_exact(200, Some(200), Ok((1, Some(1))))]
    #[case::end_before_all_fails(50, Some(80), Err(()))]
    #[case::start_after_all_fails(400, Some(500), Err(()))]
    #[tokio::test]
    async fn test_timestamp_range_ict_from_creation(
        #[case] start: Timestamp,
        #[case] end: Option<Timestamp>,
        #[case] expected: KernelResult<(Version, Option<Version>), ()>,
    ) {
        let table =
            mock_table_with_timestamps(&[(0, Some(100)), (0, Some(200)), (0, Some(300))], Some(0))
                .await;
        let engine = SyncEngine::new();
        let path = Url::from_directory_path(table.table_root()).unwrap();
        let snapshot = Snapshot::builder_for(path).build(&engine).unwrap();

        let res = timestamp_range_to_versions(&snapshot, &engine, start, end);
        match expected {
            Ok(v) => assert_eq!(res.unwrap(), v),
            Err(()) => assert!(res.is_err(), "{res:?}"),
        }
    }

    /// Builds an in-memory store with a mock entry per given log file path and returns
    /// an engine wired to it plus the corresponding `_delta_log/` URL. Paths listed in
    /// `empty_paths` are written as 0-byte files to exercise empty-file skipping.
    fn engine_with_log_files(paths: &[String], empty_paths: &HashSet<String>) -> (SyncEngine, Url) {
        let engine = SyncEngine::in_memory();
        let storage = engine.storage_handler();
        for path in paths {
            let bytes = if empty_paths.contains(path) {
                Bytes::new()
            } else {
                Bytes::from_static(br#"{"commitInfo":{}}"#)
            };
            let url = Url::parse(&format!("memory:///{path}")).unwrap();
            storage.put(&url, bytes, false).expect("put log file");
        }
        (engine, Url::parse("memory:///_delta_log/").unwrap())
    }

    fn commit_path(version_range: RangeInclusive<Version>) -> Vec<String> {
        version_range
            .map(|v| delta_path_for_version(v, "json").to_string())
            .collect()
    }

    #[rstest::rstest]
    fn earliest_commit_listing_inherits_engine_token(
        #[values(HistoryCommitType::Published, HistoryCommitType::Recreatable)]
        commit_type: HistoryCommitType,
        #[values(false, true)] cancelled: bool,
    ) {
        let (engine, log_root) = engine_with_log_files(&commit_path(0..=1), &HashSet::new());
        let token = Arc::new(TestCancellationToken::default());
        if cancelled {
            token.cancel();
        }
        let engine = CancellableEngine::new(&engine, token);
        let result = get_earliest_commit(&engine, &log_root, None, commit_type);
        if cancelled {
            assert!(matches!(result, Err(Error::Kernel(KernelError::Cancelled))));
        } else {
            assert_eq!(result.unwrap(), 0);
        }
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn timestamp_lookup_preserves_cancellation(
        #[values(HistoryCommitType::Published, HistoryCommitType::Recreatable)]
        commit_type: HistoryCommitType,
        #[values(Bound::GreatestLower, Bound::LeastUpper)] bound: Bound,
        #[values(false, true)] cancelled: bool,
    ) {
        let table = mock_table_with_timestamps(&[(100, None), (200, None)], None).await;
        let original = SyncEngine::new();
        let path = Url::from_directory_path(table.table_root()).unwrap();
        let snapshot = Snapshot::builder_for(path).build(&original).unwrap();
        let token = Arc::new(TestCancellationToken::default());
        if cancelled {
            token.cancel();
        }
        let engine = CancellableEngine::new(&original, token);
        let result = match bound {
            Bound::GreatestLower => latest_version_as_of(&snapshot, &engine, 150, commit_type),
            Bound::LeastUpper => first_version_after(&snapshot, &engine, 150, commit_type),
        };
        if cancelled {
            assert!(matches!(result, Err(KernelError::Cancelled)), "{result:?}");
        } else {
            let expected = match bound {
                Bound::GreatestLower => CommitAt::new(0, 100),
                Bound::LeastUpper => CommitAt::new(1, 200),
            };
            assert_eq!(result.unwrap(), expected);
        }
    }

    /// Injects a failure when the boundary hint rereads its commit file.
    struct FailRepeatedJson {
        /// Handler that performs reads before the injected failure.
        inner: Arc<dyn JsonHandler>,
        /// Commit file reread for the out-of-range boundary hint.
        target: Url,
        /// Number of reads that included `target`.
        target_reads: AtomicUsize,
        /// Selects cancellation or an ordinary read failure for the repeated read.
        cancelled: bool,
    }

    impl JsonHandler for FailRepeatedJson {
        fn parse_json(
            &self,
            json_strings: Box<dyn EngineData>,
            output_schema: SchemaRef,
        ) -> KernelResult<Box<dyn EngineData>> {
            self.inner.parse_json(json_strings, output_schema)
        }

        fn read_json_files(
            &self,
            files: &[FileMeta],
            physical_schema: SchemaRef,
            predicate: Option<PredicateRef>,
        ) -> KernelResult<FileDataReadResultIterator> {
            if files.iter().any(|file| file.location == self.target)
                && self.target_reads.fetch_add(1, AtomicOrdering::SeqCst) > 0
            {
                return Err(if self.cancelled {
                    KernelError::Cancelled
                } else {
                    KernelError::generic("boundary read failed")
                });
            }
            self.inner
                .read_json_files(files, physical_schema, predicate)
        }

        fn write_json_file(
            &self,
            path: &Url,
            data: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
            overwrite: bool,
        ) -> KernelResult<FileSize> {
            self.inner.write_json_file(path, data, overwrite)
        }
    }

    #[rstest::rstest]
    #[case(Bound::GreatestLower, 50)]
    #[case(Bound::LeastUpper, 350)]
    #[tokio::test]
    async fn ict_boundary_lookup_preserves_cancellation(
        #[case] bound: Bound,
        #[case] timestamp: Timestamp,
        #[values(false, true)] cancelled: bool,
    ) {
        let (_table, engine, _snapshot, log_segment) = build_test_snapshot(
            &[(0, Some(100)), (0, Some(200)), (0, Some(300))],
            Some(0),
            None,
        )
        .await;
        let commits = &log_segment.listed.ascending_commit_files;
        let json = Arc::new(FailRepeatedJson {
            inner: engine.json_handler(),
            target: bound
                .boundary_of(commits)
                .unwrap()
                .location
                .location
                .clone(),
            target_reads: AtomicUsize::new(0),
            cancelled,
        });
        let engine = DelegatingEngine::new(Arc::new(engine)).with_json_handler(json.clone());
        let result = binary_search_ict_timestamps(commits, timestamp, bound, &engine);
        assert_eq!(json.target_reads.load(AtomicOrdering::SeqCst), 2);
        if cancelled {
            assert!(matches!(
                result.map_err(KernelError::from),
                Err(KernelError::Cancelled)
            ));
        } else {
            assert!(matches!(
                result,
                Err(LogHistoryError::TimestampOutOfRange {
                    nearest_timestamp: NearestTimestamp::Unknown,
                    ..
                })
            ));
        }
    }

    fn single_part_checkpoint_path(v: Version) -> String {
        format!("_delta_log/{v:020}.checkpoint.parquet")
    }

    fn uuid_checkpoint_path(v: Version) -> String {
        format!("_delta_log/{v:020}.checkpoint.{}.parquet", Uuid::new_v4())
    }

    fn multi_part_checkpoint_paths(v: Version, num_parts: u32) -> Vec<String> {
        (1..=num_parts)
            .map(|part| format!("_delta_log/{v:020}.checkpoint.{part:010}.{num_parts:010}.parquet"))
            .collect()
    }

    /// Builds a "truncated log" layout: `checkpoint_paths` plus commits over `commit_range`.
    fn truncated_log(
        checkpoint_paths: Vec<String>,
        commit_range: RangeInclusive<Version>,
    ) -> Vec<String> {
        let mut paths: Vec<String> = checkpoint_paths;
        paths.extend(commit_path(commit_range));
        paths
    }

    /// Commit 0 has no AMT; manifests are at 1, 4 (root `root_at_four`), and optionally 7.
    /// Each commit N from version 1 has ICT N * 100.
    #[cfg(feature = "adaptive-metadata-in-dev")]
    fn adaptive_history(
        root_at_four: Version,
        later_manifest: bool,
    ) -> DeltaResult<(SyncEngine, Url, Arc<Snapshot>)> {
        let (engine, table_root) = setup_table()?;
        let newest_version = if later_manifest { 7 } else { 6 };
        for version in 1..=newest_version {
            let timestamp = version as i64 * 100;
            let (manifest_version, content_root_version) = match version {
                1..=3 => (1, 1),
                4..=6 => (4, root_at_four),
                _ => (7, 7),
            };
            if version == manifest_version {
                let checkpoint =
                    minimal_checkpoint_action("metadata/root.parquet", content_root_version)?;
                let actions = if version == 1 {
                    pm_rows(&engine, &checkpoint)?
                } else {
                    vec![]
                };
                write_manifest_commit_with(
                    &engine,
                    &table_root,
                    version,
                    actions,
                    checkpoint,
                    timestamp,
                )?;
            } else {
                let metadata = domain("test.domain", "{}");
                write_commit_after_manifest_commit_with_timestamp(
                    &engine,
                    &table_root,
                    version,
                    manifest_version,
                    content_root_version,
                    create_row(&engine, LOG_DOMAIN_METADATA_SCHEMA.clone(), metadata)?,
                    timestamp,
                )?;
            }
        }
        let snapshot = Snapshot::builder_for(&table_root).build(&engine)?;
        Ok((engine, table_root, snapshot))
    }

    #[cfg(feature = "adaptive-metadata-in-dev")]
    fn remove_commits(
        engine: &SyncEngine,
        table_root: &Url,
        versions: &[Version],
    ) -> KernelResult<()> {
        let log_root = LogRoot::new(table_root.clone())?;
        for &version in versions {
            engine
                .storage_handler()
                .delete(&log_root.new_commit_path(version)?.location)?;
        }
        Ok(())
    }

    #[cfg(feature = "adaptive-metadata-in-dev")]
    fn assert_recreatable(
        engine: &dyn Engine,
        log_root: &Url,
        expected: Result<Option<Version>, &str>,
    ) {
        let result = get_earliest_commit(engine, log_root, None, HistoryCommitType::Recreatable);
        let no_recreatable_commit = matches!(&result, Err(Error::Kernel(error))
            if matches!(error.without_backtrace(), KernelError::LogHistory(error)
                if matches!(**error, LogHistoryError::NoRecreatableCommit { .. })));
        match expected {
            Ok(Some(version)) => assert_eq!(result.unwrap(), version),
            Ok(None) => assert!(
                no_recreatable_commit,
                "expected NoRecreatableCommit, got {result:?}"
            ),
            Err(message) => {
                let error = result.unwrap_err();
                assert!(!no_recreatable_commit);
                assert!(
                    error.to_string().contains(message),
                    "unexpected error: {error}"
                );
            }
        }
    }

    #[cfg(feature = "adaptive-metadata-in-dev")]
    #[rstest::rstest]
    #[case::all_present(&[], 4, false, Some(0), 0)]
    #[case::first_manifest(&[0], 4, false, Some(1), 1)]
    #[case::first_manifest_removed(&[0, 1], 4, false, Some(4), 2)]
    #[case::prefix_removed(&[0, 1, 2], 4, false, Some(4), 3)]
    #[case::all_manifests_removed(&[0, 1, 2, 3, 4], 4, false, None, 5)]
    #[case::gap_between_manifests(&[0, 2], 4, false, Some(4), 1)]
    #[case::manifest_commit_removed(&[0, 4], 4, false, None, 1)]
    #[case::gap_after_last_manifest(&[0, 5], 4, false, None, 1)]
    #[case::gap_covered_by_later_manifest(&[0, 5], 4, true, Some(7), 1)]
    #[case::earlier_of_two_manifests(&[0, 1], 4, true, Some(4), 2)]
    #[case::lagging_root_with_commits(&[0, 1], 1, false, Some(4), 2)]
    #[case::lagging_root_missing_commit(&[0, 1, 2], 1, false, None, 3)]
    #[case::lagging_root_skipped_for_later_manifest(&[0, 1, 2], 1, true, Some(7), 3)]
    fn earliest_commit_on_adaptive_metadata(
        #[case] removed: &[Version],
        #[case] root_at_four: Version,
        #[case] later_manifest: bool,
        #[case] recreatable: Option<Version>,
        #[case] published: Version,
    ) -> DeltaResult<()> {
        let (engine, table_root, _snapshot) = adaptive_history(root_at_four, later_manifest)?;
        remove_commits(&engine, &table_root, removed)?;
        let log_root = LogRoot::new(table_root)?.log_root().clone();
        assert_eq!(
            get_earliest_commit(&engine, &log_root, None, HistoryCommitType::Published)?,
            published
        );
        assert_recreatable(&engine, &log_root, Ok(recreatable));
        Ok(())
    }

    #[cfg(feature = "adaptive-metadata-in-dev")]
    #[rstest::rstest]
    #[case::maximum_root(
        &[(i64::MAX as Version, Some((i64::MAX, i64::MAX)))],
        None,
        Ok(Some(i64::MAX as Version))
    )]
    #[case::commit_above_maximum_root(
        &[(i64::MAX as Version + 1, Some((i64::MAX, i64::MAX)))],
        None,
        Ok(None)
    )]
    #[case::pre_amt_prefix(
        &[(2, None), (3, None), (4, Some((4, 4))), (5, Some((4, 4)))],
        None,
        Ok(Some(4))
    )]
    #[case::invalid_newest_pointer(
        &[(2, Some((3, 3)))], None, Err("reading lastManifestCommit from commit 2")
    )]
    #[case::checkpoint_above_manifest(
        &[
            (2, Some((2, 2))), (3, Some((2, 2))), (4, Some((2, 2))),
            (5, Some((2, 2))), (6, Some((2, 2))), (7, Some((2, 2)))
        ],
        Some(6),
        Ok(Some(2))
    )]
    #[case::checkpoint_below_manifest(
        &[(2, None), (3, None), (4, Some((4, 4))), (5, Some((4, 4)))],
        Some(3),
        Ok(Some(3))
    )]
    fn manifest_anchor_from_raw_commits(
        #[case] commits: &[(Version, Option<(i64, i64)>)],
        #[case] checkpoint: Option<Version>,
        #[case] expected: Result<Option<Version>, &str>,
    ) -> KernelResult<()> {
        let engine = SyncEngine::in_memory();
        let log_root = LogRoot::new(Url::parse("memory:///")?)?;
        for &(version, pointer) in commits {
            let commit = pointer.map_or_else(
                || Bytes::from_static(br#"{"commitInfo":{}}"#),
                |(manifest, root)| {
                    Bytes::from(last_manifest_commit_info(manifest, root).to_string())
                },
            );
            engine.storage_handler().put(
                &log_root.new_commit_path(version)?.location,
                commit,
                false,
            )?;
        }
        if let Some(version) = checkpoint {
            let location = Url::parse(&format!(
                "memory:///{}",
                single_part_checkpoint_path(version)
            ))?;
            engine
                .storage_handler()
                .put(&location, Bytes::from_static(b"checkpoint"), false)?;
        }
        assert_recreatable(&engine, log_root.log_root(), expected);
        Ok(())
    }

    #[cfg(feature = "adaptive-metadata-in-dev")]
    #[test]
    fn adaptive_metadata_without_manifest_has_no_recreatable_commit_after_cleanup()
    -> DeltaResult<()> {
        let (engine, table_root) = setup_table()?;
        let (protocol, metadata) = adaptive_metadata_protocol_and_metadata();
        let log_root = LogRoot::new(table_root.clone())?;
        let commit = format!(
            "{{\"commitInfo\":{{}}}}\n{}\n{}\n",
            serde_json::json!({"protocol": protocol}),
            serde_json::json!({"metaData": metadata})
        );
        engine.storage_handler().put(
            &log_root.new_commit_path(1)?.location,
            Bytes::from(commit),
            false,
        )?;
        remove_commits(&engine, &table_root, &[0])?;
        assert_recreatable(&engine, log_root.log_root(), Ok(None));
        Ok(())
    }

    #[cfg(feature = "adaptive-metadata-in-dev")]
    #[rstest::rstest]
    #[case::published_before_anchor(
        HistoryCommitType::Published,
        Bound::GreatestLower,
        350,
        Some(CommitAt::new(3, 300))
    )]
    #[case::recreatable_before_anchor(
        HistoryCommitType::Recreatable,
        Bound::GreatestLower,
        350,
        None
    )]
    #[case::published_first_before_anchor(
        HistoryCommitType::Published,
        Bound::LeastUpper,
        250,
        Some(CommitAt::new(3, 300))
    )]
    #[case::recreatable_first_before_anchor(
        HistoryCommitType::Recreatable,
        Bound::LeastUpper,
        250,
        Some(CommitAt::new(4, 400))
    )]
    #[case::manifest_exact(
        HistoryCommitType::Recreatable,
        Bound::GreatestLower,
        400,
        Some(CommitAt::new(4, 400))
    )]
    #[case::manifest_first(
        HistoryCommitType::Published,
        Bound::LeastUpper,
        350,
        Some(CommitAt::new(4, 400))
    )]
    fn adaptive_metadata_timestamp_lookups(
        #[case] commit_type: HistoryCommitType,
        #[case] bound: Bound,
        #[case] timestamp: Timestamp,
        #[case] expected: Option<CommitAt>,
        #[values(1, 4)] root_at_four: Version,
    ) -> DeltaResult<()> {
        let (engine, table_root, snapshot) = adaptive_history(root_at_four, false)?;
        remove_commits(&engine, &table_root, &[0, 1])?;
        let result = match bound {
            Bound::GreatestLower => {
                latest_version_as_of(&snapshot, &engine, timestamp, commit_type)
            }
            Bound::LeastUpper => first_version_after(&snapshot, &engine, timestamp, commit_type),
        };
        match expected {
            Some(commit) => assert_eq!(result?, commit),
            None => assert_result_error_with_message(result, "is out of range"),
        }
        Ok(())
    }

    #[cfg(feature = "adaptive-metadata-in-dev")]
    #[rstest::rstest]
    #[case(250, Some(450), (3, Some(4)))]
    #[case(400, Some(500), (4, Some(5)))]
    #[case(250, None, (3, None))]
    fn adaptive_metadata_timestamp_ranges_use_published_commits(
        #[case] start: Timestamp,
        #[case] end: Option<Timestamp>,
        #[case] expected: (Version, Option<Version>),
    ) -> DeltaResult<()> {
        let (engine, table_root, snapshot) = adaptive_history(4, false)?;
        remove_commits(&engine, &table_root, &[0, 1])?;
        assert_eq!(
            timestamp_range_to_versions(&snapshot, &engine, start, end)?,
            expected
        );
        Ok(())
    }

    #[rstest::rstest]
    #[case::v0_exists(commit_path(0..=5), None, Expected::Version(0))]
    #[case::truncated_single_part(truncated_log(vec![single_part_checkpoint_path(5)], 5..=9), None, Expected::Version(5))]
    #[case::truncated_uuid(truncated_log(vec![uuid_checkpoint_path(5)], 5..=9), None, Expected::Version(5))]
    #[case::truncated_multi_part(truncated_log(multi_part_checkpoint_paths(5, 3), 5..=9), None, Expected::Version(5))]
    #[case::ratified_zero_with_v0_present(commit_path(0..=3), Some(0), Expected::Version(0))]
    #[case::non_zero_ratified_falls_through_to_scan(commit_path(0..=3), Some(4), Expected::Version(0))]
    #[case::commit_cleanup_before_checkpoint(
        {
            let mut p = commit_path(2..=4);
            p.push(uuid_checkpoint_path(4));
            p
        },
        None,
        Expected::Version(4)
    )]
    #[case::picks_first_anchored_checkpoint(
        {
            let mut p = vec![single_part_checkpoint_path(3)];
            p.extend(multi_part_checkpoint_paths(7, 2));
            p.extend(commit_path(7..=8));
            p
        },
        None,
        Expected::Version(7),
    )]
    #[case::listing_with_multiple_full_checkpoints(
        {
            let mut p = vec![single_part_checkpoint_path(3)];
            p.extend(commit_path(3..=7));
            p.push(single_part_checkpoint_path(7));
            p
        },
        None,
        Expected::Version(3),
    )]
    #[case::listing_with_cleanup_checkpoints(
            {
                let mut p = multi_part_checkpoint_paths(3, 3);
                p.remove(0);
                p.extend(commit_path(3..=7));
                p.push(single_part_checkpoint_path(7));
                p
            },
            None,
            Expected::Version(7),
        )]
    #[case::listing_with_v0_and_full_checkpoint(
        {
            let mut p = commit_path(0..=5);
            p.push(single_part_checkpoint_path(5));
            p
        },
        None,
        Expected::Version(0),
    )]
    #[case::checkpoint_before_smallest_commit_anchors(
        {
            let mut p = vec![single_part_checkpoint_path(5)];
            p.extend(commit_path(6..=8));
            p
        },
        None,
        Expected::NoRecreatableCommit,
    )]
    #[case::empty_log(vec![], None, Expected::PathDoesNotExist)]
    #[case::crc_only(vec![format!("_delta_log/{:020}.crc", 5)], None, Expected::NoCommitsFound)]
    #[case::compacted_only(vec![format!("_delta_log/{:020}.{:020}.compacted.json", 0, 5)], None, Expected::NoCommitsFound)]
    #[case::checkpoint_only(vec![single_part_checkpoint_path(5)], None, Expected::NoCommitsFound)]
    #[case::non_zero_ratified_on_empty_log(vec![], Some(5), Expected::NoCommitsFound)]
    #[case::ratified_zero_on_empty_log(vec![], Some(0), Expected::CCv2MissingV0FilesystemCommit)]
    #[case::commits_have_no_anchor(commit_path(2..=3), None, Expected::NoRecreatableCommit)]
    #[case::ratified_zero_commits_no_anchor(commit_path(2..=3), Some(0), Expected::NoRecreatableCommit)]
    #[case::staged_commits_and_last_checkpoint_ignored(
        {
            let mut p = truncated_log(vec![single_part_checkpoint_path(5)], 5..=9);
            p.push("_delta_log/_last_checkpoint".to_string());
            p.push(format!("_delta_log/_staged_commits/{:020}.{}.json", 9, Uuid::new_v4()));
            p
        },
        None,
        Expected::Version(5)
    )]
    fn earliest_recreatable_returns_expected(
        #[case] paths: Vec<String>,
        #[case] ratified: Option<Version>,
        #[case] expected: Expected,
    ) {
        let (engine, log_root) = engine_with_log_files(&paths, &HashSet::new());
        let res = get_earliest_recreatable_commit(&engine, &log_root, ratified);
        expected.assert_result(res, &log_root);
    }

    enum Expected {
        Version(Version),
        PathDoesNotExist,
        NoCommitsFound,
        NoRecreatableCommit,
        CCv2MissingV0FilesystemCommit,
    }

    impl Expected {
        fn assert_result(self, result: crate::Result<Version>, log_root: &Url) {
            match self {
                Self::Version(v) => assert_eq!(result.unwrap(), v),
                Self::PathDoesNotExist => {
                    let Error::Delta(error) = result.unwrap_err() else {
                        panic!("expected DELTA_PATH_DOES_NOT_EXIST");
                    };
                    assert_eq!(
                        error.condition(),
                        crate::DeltaErrorCondition::DeltaPathDoesNotExist
                    );
                }
                Self::NoCommitsFound => assert!(
                    matches!(&result, Err(Error::Kernel(DeltaError::LogHistory(e)))
                        if matches!(**e, LogHistoryError::NoCommitsFound { .. })),
                    "{result:?}"
                ),
                Self::NoRecreatableCommit => assert!(
                    matches!(&result, Err(Error::Kernel(DeltaError::LogHistory(e)))
                        if matches!(**e, LogHistoryError::NoRecreatableCommit { .. })),
                    "{result:?}"
                ),
                Self::CCv2MissingV0FilesystemCommit => {
                    let Error::Kernel(DeltaError::Generic(message)) = result.unwrap_err() else {
                        panic!("expected the missing published v0 invariant error");
                    };
                    assert_eq!(
                        message,
                        format!(
                            "expected a published v0 commit for catalog-managed table {log_root}, \
                         but the log listing returned no commits"
                        )
                    );
                }
            }
        }
    }

    #[test]
    fn test_empty_checkpoint_is_skipped() {
        let mut paths = vec![single_part_checkpoint_path(5)];
        paths.extend(commit_path(5..=9));
        paths.push(single_part_checkpoint_path(8));

        let mut empty_paths = HashSet::new();
        empty_paths.insert(single_part_checkpoint_path(5));

        let (engine, log_root) = engine_with_log_files(&paths, &empty_paths);
        let version = get_earliest_recreatable_commit(&engine, &log_root, None).unwrap();
        assert_eq!(version, 8);
    }

    #[rstest::rstest]
    #[case::no_ratified_commit(commit_path(0..=2), None, Expected::Version(0))]
    #[case::ratified_commit_version_0(commit_path(0..=2), Some(0), Expected::Version(0))]
    #[case::ratified_commit_version_greater_than_0(commit_path(0..=2), Some(2), Expected::Version(0))]
    #[case::log_listing_empty_no_ratified_commit(vec![], None, Expected::PathDoesNotExist)]
    #[case::log_listing_empty_ratified_commit(vec![], Some(2), Expected::NoCommitsFound)]
    #[case::log_listing_empty_ratified_commit_v0(vec![], Some(0), Expected::CCv2MissingV0FilesystemCommit)]
    #[case::checkpoint_only(vec![single_part_checkpoint_path(5)], None, Expected::NoCommitsFound)]
    #[case::crc_only(vec![format!("_delta_log/{:020}.crc", 5)], None, Expected::NoCommitsFound)]
    #[case::compacted_only(vec![format!("_delta_log/{:020}.{:020}.compacted.json", 0, 5)], None, Expected::NoCommitsFound)]
    #[case::commits_without_anchor(commit_path(2..=3), None, Expected::Version(2))]
    fn test_get_earliest_published_commit_version(
        #[case] paths: Vec<String>,
        #[case] earliest_ratified_commit_version: Option<Version>,
        #[case] expected: Expected,
    ) {
        let (engine, log_root) = engine_with_log_files(&paths, &HashSet::new());
        let result = get_earliest_published_commit_version(
            &engine,
            &log_root,
            earliest_ratified_commit_version,
        );
        expected.assert_result(result, &log_root);
    }

    #[tokio::test]
    async fn test_get_earliest_published_commit_version_ignores_staged_commits() {
        let timestamps = vec![(0, None)];
        let table = mock_table_with_timestamps(&timestamps, None).await;
        let engine = SyncEngine::new();
        let log_dir = table.table_root().join("_delta_log");
        let log_root = Url::from_directory_path(&log_dir).unwrap();

        // Write a staged commit at v1 with a fixed UUID. Staged commits should NOT influence
        // the earliest-published-commit result.
        let staged_dir = log_dir.join("_staged_commits");
        std::fs::create_dir_all(&staged_dir).unwrap();
        let staged_file =
            staged_dir.join("00000000000000000001.01234567-89ab-cdef-0123-456789abcdef.json");
        std::fs::write(&staged_file, "{}").unwrap();

        let res = get_earliest_published_commit_version(&engine, &log_root, None);
        assert_eq!(res.unwrap(), 0);
    }
}
