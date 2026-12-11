//! Error types for the history manager module.

use url::Url;

use super::Timestamp;
use super::search::Bound;
use crate::Version;

/// The nearest retained timestamp on the side of the search bound that an
/// out-of-range search failed against. Engines surface this to users so the
/// error message can point at a valid timestamp.
///
/// `Earliest` and `Latest` carry the boundary commit's timestamp. `Unknown` means no boundary
/// timestamp was available. Cancellation during the boundary read propagates as an error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum NearestTimestamp {
    /// The earliest retained commit's timestamp. Returned for a
    /// `GreatestLower` search whose input fell below the retained range.
    Earliest(Timestamp),
    /// The latest retained commit's timestamp. Returned for a `LeastUpper`
    /// search whose input fell above the retained range.
    Latest(Timestamp),
    /// No boundary timestamp could be determined.
    Unknown,
}

impl NearestTimestamp {
    /// Tags `ts` with the variant matching `bound`.
    pub(crate) fn from_boundary(bound: Bound, ts: Timestamp) -> Self {
        match bound {
            Bound::GreatestLower => Self::Earliest(ts),
            Bound::LeastUpper => Self::Latest(ts),
        }
    }
}

/// Represents errors that can occur when converting commit timestamps to versions.
#[derive(Debug, thiserror::Error)]
pub enum LogHistoryError {
    /// No commit files were found in the log directory.
    #[error("No commits found in log directory {log_root}")]
    NoCommitsFound {
        /// The log directory URL that was searched.
        log_root: Url,
    },
    /// The provided timestamp range is invalid (start > end).
    #[error("Invalid timestamp range: ({start_timestamp}, {end_timestamp})")]
    InvalidTimestampRange {
        /// The start timestamp that was greater than the end timestamp.
        start_timestamp: Timestamp,
        /// The end timestamp that was less than the start timestamp.
        end_timestamp: Timestamp,
    },
    /// The timestamp range contains no commits - the entire range falls between two adjacent
    /// versions.
    #[error(
        "There are no commits in the timestamp range ({start_timestamp}, {end_timestamp}). \
         The entire timestamp range falls between versions {between_version} and {}.",
        .between_version + 1
    )]
    EmptyTimestampRange {
        /// The start of the empty timestamp range.
        start_timestamp: Timestamp,
        /// The end of the empty timestamp range.
        end_timestamp: Timestamp,
        /// The version immediately before the timestamp range (the next version is
        /// `between_version + 1`).
        between_version: Version,
    },
    /// The timestamp is outside the range of available commits.
    #[error("Timestamp {timestamp} is out of range: {reason}")]
    TimestampOutOfRange {
        /// The timestamp that was out of range.
        timestamp: Timestamp,
        /// Description of why the timestamp is out of range.
        reason: &'static str,
        /// The nearest retained commit's timestamp on the side of the search
        /// bound. For example, given a retained range `[100, 500]` and a
        /// `GreatestLower` search at timestamp `50`, this is
        /// `NearestTimestamp::Earliest(100)`.
        nearest_timestamp: NearestTimestamp,
    },
    /// Commit files exist in the log but the table cannot be reconstructed: commit version 0
    /// is missing and no complete checkpoint is present to anchor the surviving commits.
    #[error(
        "No recreatable commits found at {log_root}: commits exist but version 0 is missing \
         and no complete checkpoint is present"
    )]
    NoRecreatableCommit {
        /// The log root URL that was scanned.
        log_root: Url,
    },
    /// An internal error occurred during timestamp conversion.
    #[error("{context}{}", source.as_ref().map(|e| format!(": {e}")).unwrap_or_default())]
    Internal {
        /// Description of the operation that failed.
        context: &'static str,
        /// The underlying error, if any.
        #[source]
        source: Option<Box<crate::Error>>,
    },
}

impl LogHistoryError {
    /// Returns whether this error wraps a typed cancellation.
    pub(crate) fn is_cancelled(&self) -> bool {
        matches!(
            self,
            Self::Internal {
                source: Some(source),
                ..
            } if matches!(source.as_ref(), crate::Error::Kernel(crate::KernelError::Cancelled))
        )
    }

    /// Creates an internal error with context and an underlying cause.
    pub(crate) fn internal(context: &'static str, source: impl Into<crate::Error>) -> Self {
        Self::Internal {
            context,
            source: Some(Box::new(source.into())),
        }
    }

    /// Creates an internal error with just a context message.
    pub(crate) fn internal_message(context: &'static str) -> Self {
        Self::Internal {
            context,
            source: None,
        }
    }

    /// Creates a `TimestampOutOfRange` error. The reason is derived from `bound`.
    pub(crate) fn out_of_range(
        timestamp: Timestamp,
        bound: Bound,
        nearest_timestamp: NearestTimestamp,
    ) -> Self {
        Self::TimestampOutOfRange {
            timestamp,
            reason: bound.out_of_range_reason(),
            nearest_timestamp,
        }
    }
}

impl From<LogHistoryError> for crate::KernelError {
    /// Preserves typed cancellation and wraps other timestamp-conversion failures with context.
    fn from(e: LogHistoryError) -> Self {
        if e.is_cancelled() {
            return crate::KernelError::Cancelled;
        }
        crate::KernelError::LogHistory(Box::new(e))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::KernelError;

    #[rstest::rstest]
    #[case(Some(KernelError::Cancelled), true)]
    #[case(Some(KernelError::generic("read failed")), false)]
    #[case(None, false)]
    fn conversion_preserves_cancellation(
        #[case] source: Option<KernelError>,
        #[case] cancelled: bool,
    ) {
        let error = LogHistoryError::Internal {
            context: "reading a boundary timestamp",
            source: source.map(|source| Box::new(source.into())),
        };
        assert_eq!(error.is_cancelled(), cancelled);
        let error = KernelError::from(error);
        if cancelled {
            assert!(matches!(error, KernelError::Cancelled));
        } else {
            assert!(matches!(error, KernelError::LogHistory(_)));
        }
    }
}
