#[cfg(feature = "declarative-plans")]
use super::Reads;
#[cfg(feature = "declarative-plans")]
use super::declarative::DeclarativeConflict;
#[cfg(doc)]
use super::{CommitResult, Transaction};
use crate::EngineData;
use crate::engine_data::FilteredEngineData;
#[cfg(feature = "declarative-plans")]
use crate::plans::RelationRef;

/// Execution mode for a [`Transaction`].
///
/// The mode stores staged data-file changes and determines which staging and commit methods are
/// available. Its default value contains no staged changes.
///
/// This trait is sealed; only kernel-provided execution modes can implement it.
// Staged-data and conflict state are internal implementation details.
#[allow(private_bounds)]
pub trait ExecutionMode:
    sealed::Sealed + StagedDataChanges + ConflictState + Default + std::fmt::Debug
{
    /// The reason that a commit in this mode wrote nothing, in [`CommitResult::Failed`].
    type Failure: std::fmt::Debug;
}

/// The state that a mode keeps when its commit conflicts.
pub(crate) trait ConflictState {
    /// The conflict state of the mode. Imperative transactions keep none, so it is `()`.
    type Conflict: std::fmt::Debug;
}

/// Surfaces methods for inspecting staged operations without inspecting the actual row contents.
/// This allows validations (that are independent of the physical format of data) to share code.
pub(crate) trait StagedDataChanges {
    /// Whether any add-file inputs are staged, regardless of their row counts.
    fn has_adds(&self) -> bool;
    /// Whether any remove-file inputs are staged, regardless of selection vectors.
    fn has_removes(&self) -> bool;
    /// Whether any DV-update inputs are staged, including batches with no matched rows.
    fn has_dv_inputs(&self) -> bool;
    /// Whether any DV updates may affect files and require validation.
    fn has_dv_updates(&self) -> bool {
        // Declarative relation match counts are unknown until execution, so every DV-update input
        // may update a DV.
        self.has_dv_inputs()
    }
}

/// Transaction mode that stages [`EngineData`] and commits through the imperative engine APIs.
///
/// This is the default mode of [`Transaction`].
#[derive(Default)]
pub struct Imperative {
    pub(super) add_files_metadata: Vec<Box<dyn EngineData>>,
    pub(super) remove_files_metadata: Vec<FilteredEngineData>,
    // Matched scan files with new DV descriptors and rewritten statistics appended.
    pub(super) dv_matched_files: Vec<FilteredEngineData>,
    // Number of selected files within dv_matched_files (after selection vector is applied)
    pub(super) num_dv_updates: usize,
}

/// Declarative execution mode which stages data-file changes as relation handles.
#[cfg(feature = "declarative-plans")]
#[derive(Debug, Default)]
pub struct Declarative {
    pub(super) add_files: Vec<RelationRef>,
    // Rows: `{file_id}`.
    pub(super) remove_files: Vec<RelationRef>,
    // Each pair holds the new DV descriptors and the existing scan files to match against.
    pub(super) dv_updates: Vec<(RelationRef, RelationRef)>,
    pub(super) reads: Option<Reads>,
    // Set by a `Retryable` commit. The next commit fails if the staging has changed.
    pub(super) retry_fingerprint: Option<super::declarative::Fingerprint>,
}

/// The imperative mode has no failure result, so its `Failure` type has no values.
impl ExecutionMode for Imperative {
    type Failure = std::convert::Infallible;
}
#[cfg(feature = "declarative-plans")]
impl ExecutionMode for Declarative {
    type Failure = super::CommitFailure;
}

impl ConflictState for Imperative {
    type Conflict = ();
}
#[cfg(feature = "declarative-plans")]
impl ConflictState for Declarative {
    type Conflict = DeclarativeConflict;
}

impl StagedDataChanges for Imperative {
    fn has_adds(&self) -> bool {
        !self.add_files_metadata.is_empty()
    }

    fn has_removes(&self) -> bool {
        !self.remove_files_metadata.is_empty()
    }

    fn has_dv_inputs(&self) -> bool {
        !self.dv_matched_files.is_empty()
    }

    fn has_dv_updates(&self) -> bool {
        self.num_dv_updates > 0
    }
}

#[cfg(feature = "declarative-plans")]
impl StagedDataChanges for Declarative {
    fn has_adds(&self) -> bool {
        !self.add_files.is_empty()
    }

    fn has_removes(&self) -> bool {
        !self.remove_files.is_empty()
    }

    fn has_dv_inputs(&self) -> bool {
        !self.dv_updates.is_empty()
    }
}

impl std::fmt::Debug for Imperative {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Imperative")
            .field("add_batches", &self.add_files_metadata.len())
            .field("remove_batches", &self.remove_files_metadata.len())
            .field("dv_batches", &self.dv_matched_files.len())
            .field("num_dv_updates", &self.num_dv_updates)
            .finish()
    }
}

mod sealed {
    use super::Imperative;

    pub trait Sealed {}
    impl Sealed for Imperative {}
    #[cfg(feature = "declarative-plans")]
    impl Sealed for super::Declarative {}
}
