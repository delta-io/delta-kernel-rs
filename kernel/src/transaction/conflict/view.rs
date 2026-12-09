use std::fmt;

use crate::Version;
use crate::committer::WinningCommits;
use crate::transaction::UpdateTable;
use crate::utils::PhantomType;

/// A commit that lost a version conflict, with the winning commits at that version.
///
/// Kernel checks only for its own landed attempt. Read the winners with [`Self::winners`] and
/// decide whether to start a next attempt.
pub struct ConflictView<STATE = UpdateTable> {
    conflict_version: Version,
    winners: Option<WinningCommits>,
    _state: PhantomType<STATE>,
}

impl<STATE> ConflictView<STATE> {
    pub(crate) fn new(conflict_version: Version, winners: Option<WinningCommits>) -> Self {
        Self {
            conflict_version,
            winners,
            _state: PhantomType::default(),
        }
    }

    /// The version that the transaction tried to commit and that another writer took.
    pub fn conflict_version(&self) -> Version {
        self.conflict_version
    }

    /// The winning commits, from [`Self::conflict_version`] through the latest version that the
    /// committer observed when the commit conflicted. Returns `None` when the committer cannot
    /// list winning commits.
    pub fn winners(&self) -> Option<&WinningCommits> {
        self.winners.as_ref()
    }
}

impl<STATE> fmt::Debug for ConflictView<STATE> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let winner_versions = self.winners.as_ref().map(|winners| {
            winners
                .commits()
                .iter()
                .map(|c| c.version)
                .collect::<Vec<_>>()
        });
        f.debug_struct("ConflictView")
            .field("conflict_version", &self.conflict_version)
            .field("winner_versions", &winner_versions)
            .finish_non_exhaustive()
    }
}
