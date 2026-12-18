//! Version continuity checks, independent of log-path payloads and error formatting.

use crate::Version;

/// Returns the first broken adjacency's predecessor index and expected successor version.
/// An absent expected version means the predecessor is the maximum representable version.
pub(super) fn first_gap<T>(
    commits: &[T],
    version: impl Fn(&T) -> Version,
) -> Option<(usize, Option<Version>)> {
    let mut index = 1;
    while index < commits.len() {
        let previous_index = index - 1;
        let Some(expected) = version(&commits[previous_index]).checked_add(1) else {
            return Some((previous_index, None));
        };
        if expected != version(&commits[index]) {
            return Some((previous_index, Some(expected)));
        }
        index += 1;
    }
    None
}
