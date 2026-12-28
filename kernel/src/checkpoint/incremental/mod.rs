//! All-or-nothing V2 sidecar reuse.
//!
//! Stream the commit tail before inspecting the base root. If reuse fails, full construction
//! continues from the base with the same reconciliation state and any completed tail sidecars.

use std::collections::HashMap;
use std::time::Duration;

use super::CheckpointIneligibility;
use crate::table_properties::{LOG_RETENTION_DURATION, parse_interval};

mod eligibility;

const SIDECAR_REUSE_WINDOW_MS: i64 = 24 * 60 * 60 * 1_000;
const PUBLICATION_MARGIN: Duration = Duration::from_secs(6 * 60 * 60);
const MIN_CLEANUP_RETENTION: Duration = Duration::from_secs(48 * 60 * 60);

fn effective_reuse_window(retention: Duration, requested: Option<Duration>) -> i64 {
    let default_age = Duration::from_millis(SIDECAR_REUSE_WINDOW_MS as u64);
    let age = requested
        .unwrap_or(default_age)
        .min(retention - PUBLICATION_MARGIN);
    i64::try_from(age.as_millis()).unwrap_or(i64::MAX)
}

fn cleanup_retention_allows_reuse(configuration: &HashMap<String, String>) -> bool {
    cleanup_retention(configuration).is_some()
}

fn cleanup_retention(configuration: &HashMap<String, String>) -> Option<Duration> {
    // Cached retention settings cannot pin sidecars or prevent a concurrent retention change.
    // The caller must also coordinate cleanup through publication.
    [
        (
            "delta.checkpointRetentionDuration",
            Duration::from_secs(2 * 24 * 60 * 60),
        ),
        (
            LOG_RETENTION_DURATION,
            Duration::from_secs(30 * 24 * 60 * 60),
        ),
    ]
    .into_iter()
    .try_fold(Duration::MAX, |minimum, (key, default)| {
        let retention = configuration
            .get(key)
            .map_or(Some(default), |value| {
                if value.split_whitespace().count() == 3 {
                    parse_interval(value, true).ok()
                } else {
                    None
                }
            })
            .filter(|retention| *retention >= MIN_CLEANUP_RETENTION)?;
        Some(minimum.min(retention))
    })
}

fn sidecar_is_recent(modification_time: i64, now_ms: i64, reuse_window_ms: i64) -> bool {
    modification_time > 0
        && now_ms
            .checked_sub(modification_time)
            .is_some_and(|age| (0..reuse_window_ms).contains(&age))
}

#[cfg(test)]
mod tests;
