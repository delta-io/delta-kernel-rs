//! Equivalent continuity traversal using the standard library's overlapping windows.

use crate::Version;

pub(super) fn first_gap<T>(
    commits: &[T],
    version: impl Fn(&T) -> Version,
) -> Option<(usize, Option<Version>)> {
    for (previous_index, pair) in commits.array_windows::<2>().enumerate() {
        let Some(expected) = version(&pair[0]).checked_add(1) else {
            return Some((previous_index, None));
        };
        if expected != version(&pair[1]) {
            return Some((previous_index, Some(expected)));
        }
    }
    None
}
