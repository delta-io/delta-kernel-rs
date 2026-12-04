use std::sync::Arc;

#[cfg(doc)]
use super::Transaction;
use crate::EngineData;
use crate::engine_data::FilteredEngineData;
use crate::log_replay::HasSelectionVector;
#[cfg(feature = "declarative-plans")]
use crate::plans::RelationRef;

/// Execution mode for a [`Transaction`].
///
/// The mode stores staged data-file changes and determines which staging and commit methods are
/// available. Its default value contains no staged changes.
///
/// This trait is sealed; only kernel-provided execution modes can implement it.
#[allow(private_bounds)] // Staged-data inspection is an internal implementation detail.
pub trait ExecutionMode: sealed::Sealed + StagedDataChanges + Default + std::fmt::Debug {}

/// Surfaces methods for inspecting staged operations without inspecting the actual row contents.
/// This allows validations (that are independent of the physical format of data) to share code.
pub(crate) trait StagedDataChanges {
    /// Whether any add-file inputs are staged, regardless of their row counts.
    fn has_adds(&self) -> bool;
    /// Whether any remove-file inputs are staged, regardless of selection vectors.
    fn has_removes(&self) -> bool;
    /// Whether any DV-update inputs are staged, including batches with no matched rows.
    fn has_dv_inputs(&self) -> bool;
    /// Whether any add batch has a row. An add batch has no selection vector.
    fn has_selected_adds(&self) -> bool;
    /// Whether any remove batch has a selected row.
    fn has_selected_removes(&self) -> bool;
    /// Whether any DV updates may affect files and require validation.
    fn has_dv_updates(&self) -> bool;
}

/// Transaction mode that stages [`EngineData`] and commits through the imperative engine APIs.
///
/// This is the default mode of [`Transaction`].
#[derive(Default)]
pub struct Imperative {
    pub(super) add_files_metadata: Vec<Arc<dyn EngineData>>,
    pub(super) remove_files_metadata: Vec<Arc<FilteredEngineData>>,
    // Matched scan files with new DV descriptors and rewritten statistics appended.
    pub(super) dv_matched_files: Vec<Arc<FilteredEngineData>>,
    // Number of selected files within dv_matched_files (after selection vector is applied)
    pub(super) num_dv_updates: usize,
}

/// Declarative execution mode which stages data-file changes as relation handles.
#[cfg(feature = "declarative-plans")]
#[derive(Debug, Default)]
pub struct Declarative {
    pub(super) add_files: Vec<RelationRef>,
    pub(super) remove_files: Vec<RelationRef>,
    // Each pair holds the new DV descriptors and the existing scan files to match against.
    pub(super) dv_updates: Vec<(RelationRef, RelationRef)>,
}

impl ExecutionMode for Imperative {}
#[cfg(feature = "declarative-plans")]
impl ExecutionMode for Declarative {}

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

    fn has_selected_adds(&self) -> bool {
        self.add_files_metadata
            .iter()
            .any(|batch| !batch.is_empty())
    }

    fn has_selected_removes(&self) -> bool {
        self.remove_files_metadata
            .iter()
            .any(|batch| batch.has_selected_rows())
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

    fn has_selected_adds(&self) -> bool {
        // Relation row counts are unknown until execution, so this matches `has_adds`.
        self.has_adds()
    }

    fn has_selected_removes(&self) -> bool {
        // Relation row counts are unknown until execution, so this matches `has_removes`.
        self.has_removes()
    }

    fn has_dv_updates(&self) -> bool {
        // Relation match counts are unknown until execution.
        self.has_dv_inputs()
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
