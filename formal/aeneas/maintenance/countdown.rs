//! Isolated alternative for checking maintenance of the fixed continuity contract.

use crate::Version;

pub(super) fn first_gap<T>(
    commits: &[T],
    version: impl Fn(&T) -> Version,
) -> Option<(usize, Option<Version>)> {
    let mut remaining = commits.len();
    while remaining > 1 {
        let previous_index = commits.len() - remaining;
        let index = previous_index + 1;
        let Some(expected) = version(&commits[previous_index]).checked_add(1) else {
            return Some((previous_index, None));
        };
        if expected != version(&commits[index]) {
            return Some((previous_index, Some(expected)));
        }
        remaining -= 1;
    }
    None
}
