//! Collapses the per-commit row-tracking change-feed listing to its NET effect per file path over
//! the whole version range, for [`crate::table_changes::TableChangesListingMode::NetChanges`].
//!
//! The per-commit listing ([`crate::table_changes::TableChangesListingMode::AllChanges`]) emits one
//! file per `add`/`remove` action in every commit. NetChanges reduces each file *path* to only its
//! boundary actions across the range: the earliest remove and the latest add. Intermediate actions
//! are dropped and never handed to the connector to scan.
//!
//! This is a scan-selection collapse, not the change-feed's correctness engine: the connector still
//! reconstructs the row-level feed (pairing an update's pre-image and post-image by row id) from
//! the files this returns. Its job is only to avoid listing files whose rows net to no change
//! across the range.

use std::collections::HashMap;

use super::ListingBuffer;
use super::replay_memory::{ReplayReservation, hash_table_bytes};
use crate::cancellation::{CancellationTokenRef, check_cancelled};
use crate::table_changes::scan_file::{TableChangesFileAction, TableChangesScanFile};
use crate::{KernelError, KernelResult};

/// One flattened side of a per-commit [`TableChangesFileAction`], tagged with which side it is so a
/// path's boundaries can be ordered. `is_add` sorts a remove before an add at the same commit.
struct Side {
    is_add: bool,
    file: TableChangesScanFile,
}

/// Collapses per-commit [`TableChangesFileAction`]s to their net effect per path across the whole
/// range. Only the earliest remove-side action and the latest add-side action of a path survive, so
/// intermediate actions are dropped and never scanned.
///
/// Each input action is flattened to its side(s) -- a same-commit deletion-vector update
/// (`{add: Some, remove: Some}`) contributes both -- keyed by file path. A file path is globally
/// unique within a table's commit range (it carries the full partition prefix and a unique write
/// UUID), so keying on the path alone never merges actions from different files or partitions. Per
/// path, the global earliest and latest sides are ordered by `(commit_version, add-side)` (a
/// remove-side precedes an add-side within a commit), and:
/// - earliest is a remove-side and latest is an add-side with differing deletion vectors -> a net
///   update: one output [`TableChangesFileAction`] carrying both boundary sides -- the pre-image
///   remove (with its DV) and the post-image add (with its DV). The connector reads each side under
///   its own DV and reconciles rows by row id;
/// - earliest is a remove-side with no later add-side -> a net delete (`{remove: Some}`);
/// - earliest and latest are both add-side -> a net insert (`{add: Some}`);
/// - added-then-removed within the range, or surviving deletion vectors identical (a carry-over
///   rewrite) -> dropped: the rows net to no change.
///
/// Deletion-vector equality here is structural (all descriptor fields), which is conservative: a
/// pair that is logically equivalent but structurally different still emits a net update. Only
/// structurally identical boundary DVs are dropped, so a surviving path is not a guarantee its rows
/// changed; the connector's row-level reconciliation is the authoritative carry-over check.
///
/// Each path yields at most one output action. The result is sorted by path (unique per output) for
/// a deterministic listing, since the intermediate path map has no defined iteration order.
pub(super) fn collapse_net_changes(
    actions: Vec<TableChangesFileAction>,
    cancellation_token: Option<&CancellationTokenRef>,
) -> KernelResult<Vec<TableChangesFileAction>> {
    collapse_net_changes_with_memory(
        ListingBuffer {
            actions,
            reservation: ReplayReservation::default(),
        },
        cancellation_token,
    )
    .map(|listing| listing.actions)
}

pub(super) fn collapse_net_changes_with_memory(
    ListingBuffer {
        actions,
        mut reservation,
    }: ListingBuffer,
    cancellation_token: Option<&CancellationTokenRef>,
) -> KernelResult<ListingBuffer> {
    let input_capacity = actions.capacity();
    let mut by_path: HashMap<String, Vec<Side>> = HashMap::new();
    let mut record_side = |file: TableChangesScanFile, is_add| -> KernelResult<()> {
        if !reservation.is_enabled() {
            by_path
                .entry(file.path.clone())
                .or_default()
                .push(Side { is_add, file });
            return Ok(());
        }
        if let Some(sides) = by_path.get_mut(&file.path) {
            reservation.ensure_push_capacity(sides)?;
            sides.push(Side { is_add, file });
        } else {
            reservation.ensure_hash_capacity::<(String, Vec<Side>)>(
                by_path.len(),
                by_path.capacity(),
                || by_path.try_reserve(1),
            )?;
            reservation.grow(file.path.len())?;
            let path = file.path.clone();
            let mut sides = Vec::new();
            reservation.ensure_push_capacity(&mut sides)?;
            sides.push(Side { is_add, file });
            by_path.insert(path, sides);
        }
        Ok(())
    };
    for action in actions {
        check_cancelled(cancellation_token)?;
        if let Some(add) = action.add {
            record_side(add, true)?;
        }
        if let Some(remove) = action.remove {
            record_side(remove, false)?;
        }
    }
    reservation.shrink(input_capacity.saturating_mul(size_of::<TableChangesFileAction>()))?;

    let mut out = Vec::new();
    let map_bytes = hash_table_bytes::<(String, Vec<Side>)>(by_path.capacity());
    for (path, sides) in by_path {
        check_cancelled(cancellation_token)?;
        let key = |(_, s): &(usize, &Side)| (s.file.commit_version, s.is_add);
        let (Some(earliest), Some(latest)) = (
            sides.iter().enumerate().min_by_key(key),
            sides.iter().enumerate().max_by_key(key),
        ) else {
            return Err(KernelError::internal_error(format!(
                "net-changes collapse produced an empty side slot for path {path}"
            )));
        };
        let first_remove = (!earliest.1.is_add).then_some(earliest);
        let last_add = latest.1.is_add.then_some(latest);
        let retain = match (first_remove, last_add) {
            (Some((_, remove)), Some((_, add))) => {
                remove.file.deletion_vector != add.file.deletion_vector
            }
            (None, None) => false,
            _ => true,
        };
        let mut action = TableChangesFileAction {
            add: None,
            remove: None,
        };
        let mut freed_bytes = path
            .capacity()
            .saturating_add(sides.capacity().saturating_mul(size_of::<Side>()));
        let keep_remove = first_remove.filter(|_| retain).map(|(index, _)| index);
        let keep_add = last_add.filter(|_| retain).map(|(index, _)| index);
        for (index, side) in sides.into_iter().enumerate() {
            if keep_add == Some(index) {
                action.add = Some(side.file);
            } else if keep_remove == Some(index) {
                action.remove = Some(side.file);
            } else if reservation.is_enabled() {
                freed_bytes = freed_bytes.saturating_add(side.file.heap_bytes());
            }
        }
        drop(path);
        reservation.shrink(freed_bytes)?;
        if retain {
            reservation.ensure_push_capacity(&mut out)?;
            out.push(action);
        }
    }
    reservation.shrink(map_bytes)?;

    fn path(action: &TableChangesFileAction) -> Option<&str> {
        action
            .add
            .as_ref()
            .or(action.remove.as_ref())
            .map(|file| file.path.as_str())
    }
    out.sort_unstable_by(|left, right| path(left).cmp(&path(right)));
    Ok(ListingBuffer {
        actions: out,
        reservation,
    })
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use rstest::rstest;

    use crate::KernelError;
    use crate::actions::deletion_vector::{DeletionVectorDescriptor, DeletionVectorStorageType};
    use crate::cancellation::CancellationTokenRef;
    use crate::table_changes::net_changes::collapse_net_changes;
    use crate::table_changes::scan_file::{TableChangesFileAction, TableChangesScanFile};
    use crate::unit_test_utils::TestCancellationToken;

    #[test]
    fn net_changes_rejects_cancelled_reduction() {
        let token: CancellationTokenRef = Arc::new(TestCancellationToken::cancelled());
        let result = collapse_net_changes(vec![insert("file.parquet", 1, None)], Some(&token));
        assert!(matches!(result, Err(KernelError::Cancelled)));
    }

    /// Builds a deletion-vector descriptor identified by `id`. Two descriptors with different ids
    /// compare unequal, which is how the collapse tells a real net update from a same-DV carry-over
    /// rewrite.
    fn test_dv(id: &str) -> DeletionVectorDescriptor {
        DeletionVectorDescriptor {
            storage_type: DeletionVectorStorageType::PersistedRelative,
            path_or_inline_dv: id.to_string(),
            offset: Some(1),
            size_in_bytes: 8,
            cardinality: 1,
        }
    }

    /// Builds one side (`TableChangesScanFile`) for the collapse tests. Only path, commit version,
    /// and this side's deletion vector vary across cases; the rest are fixed.
    fn side(
        path: &str,
        commit_version: i64,
        deletion_vector: Option<DeletionVectorDescriptor>,
    ) -> TableChangesScanFile {
        TableChangesScanFile {
            path: path.to_string(),
            deletion_vector,
            partition_values: HashMap::new(),
            size: Some(10),
            commit_version,
            commit_timestamp: 0,
            base_row_id: Some(0),
            default_row_commit_version: Some(1),
        }
    }

    /// A single-sided insert action for `path` at `commit_version`.
    fn insert(
        path: &str,
        commit_version: i64,
        dv: Option<DeletionVectorDescriptor>,
    ) -> TableChangesFileAction {
        TableChangesFileAction {
            add: Some(side(path, commit_version, dv)),
            remove: None,
        }
    }

    /// A single-sided delete action for `path` at `commit_version`.
    fn delete(
        path: &str,
        commit_version: i64,
        dv: Option<DeletionVectorDescriptor>,
    ) -> TableChangesFileAction {
        TableChangesFileAction {
            add: None,
            remove: Some(side(path, commit_version, dv)),
        }
    }

    /// A same-commit DV update: both sides at `commit_version`, the add carrying `add_dv` and the
    /// remove carrying `removed_dv`. This is the grouped shape `AllChanges` emits for an in-commit
    /// DV update.
    fn paired_dv_update(
        path: &str,
        commit_version: i64,
        add_dv: Option<DeletionVectorDescriptor>,
        removed_dv: Option<DeletionVectorDescriptor>,
    ) -> TableChangesFileAction {
        TableChangesFileAction {
            add: Some(side(path, commit_version, add_dv)),
            remove: Some(side(path, commit_version, removed_dv)),
        }
    }

    /// Summarizes an action as `(path, add commit + dv, remove commit + dv)` for assertions.
    type SideSummary = Option<(i64, Option<DeletionVectorDescriptor>)>;
    fn summarize(a: &TableChangesFileAction) -> (String, SideSummary, SideSummary) {
        let s = |side: &Option<TableChangesScanFile>| {
            side.as_ref()
                .map(|f| (f.commit_version, f.deletion_vector.clone()))
        };
        let path = a
            .add
            .as_ref()
            .or(a.remove.as_ref())
            .map(|f| f.path.clone())
            .expect("an action always has at least one side");
        (path, s(&a.add), s(&a.remove))
    }

    #[test]
    fn net_changes_collapse_reduces_each_path_to_its_net_effect() {
        let dv_a = test_dv("aaaaaaaaaaaaaaaaaaaa");
        let dv_b = test_dv("bbbbbbbbbbbbbbbbbbbb");
        let actions = vec![
            // insert.parquet: only ever added in the range -> net insert.
            insert("insert.parquet", 1, None),
            // delete.parquet: removed with no later add -> net delete.
            delete("delete.parquet", 1, Some(dv_a.clone())),
            // update.parquet: removed at v1 then re-added at v2 with a different DV -> net update,
            // grouped into a remove side at v1 and an add side at v2.
            delete("update.parquet", 1, Some(dv_a.clone())),
            insert("update.parquet", 2, Some(dv_b.clone())),
            // carryover.parquet: rewritten with the same DV on both sides -> no net change,
            // dropped.
            delete("carryover.parquet", 1, Some(dv_a.clone())),
            insert("carryover.parquet", 2, Some(dv_a.clone())),
            // churn.parquet: added then removed within the range -> no net change, dropped.
            insert("churn.parquet", 1, None),
            delete("churn.parquet", 2, None),
            // reinsert.parquet: added, removed, then re-added within the range -> net insert at
            // the last add (the (None, Some) arm reached via min/max boundaries, not a lone add).
            insert("reinsert.parquet", 1, None),
            delete("reinsert.parquet", 2, None),
            insert("reinsert.parquet", 3, None),
        ];

        let out = collapse_net_changes(actions, None).unwrap();

        // Only the three net-effect paths survive; the two no-net-change paths are dropped. Sorted
        // by path, each path yields a single grouped action.
        assert_eq!(
            out.iter().map(summarize).collect::<Vec<_>>(),
            vec![
                // delete: single remove side.
                (
                    "delete.parquet".to_string(),
                    None,
                    Some((1, Some(dv_a.clone())))
                ),
                // insert: single add side.
                ("insert.parquet".to_string(), Some((1, None)), None),
                // reinsert: single add side at the last add (v3).
                ("reinsert.parquet".to_string(), Some((3, None)), None),
                // update: grouped remove (v1, dv_a) + add (v2, dv_b).
                (
                    "update.parquet".to_string(),
                    Some((2, Some(dv_b))),
                    Some((1, Some(dv_a)))
                ),
            ]
        );
    }

    #[rstest]
    #[case::same_commit_dv_update(
        vec![paired_dv_update("update.parquet", 3, Some(test_dv("b")), Some(test_dv("a")))],
        vec![(
            "update.parquet".to_string(),
            Some((3, Some(test_dv("b")))),
            Some((3, Some(test_dv("a")))),
        )]
    )]
    #[case::multi_update_chain(
        vec![
            paired_dv_update("f.parquet", 1, Some(test_dv("b")), Some(test_dv("a"))),
            paired_dv_update("f.parquet", 2, Some(test_dv("c")), Some(test_dv("b"))),
        ],
        vec![(
            "f.parquet".to_string(),
            Some((2, Some(test_dv("c")))),
            Some((1, Some(test_dv("a")))),
        )]
    )]
    #[case::multi_commit_revert(
        vec![
            paired_dv_update("f.parquet", 1, Some(test_dv("b")), Some(test_dv("a"))),
            paired_dv_update("f.parquet", 2, Some(test_dv("a")), Some(test_dv("b"))),
        ],
        vec![]
    )]
    #[case::copy_on_write(
        vec![delete("old.parquet", 1, None), insert("new.parquet", 1, None)],
        vec![
            ("new.parquet".to_string(), Some((1, None)), None),
            ("old.parquet".to_string(), None, Some((1, None))),
        ]
    )]
    fn net_changes_collapse_reduces_paths_to_their_boundaries(
        #[case] actions: Vec<TableChangesFileAction>,
        #[case] expected: Vec<(String, SideSummary, SideSummary)>,
    ) {
        let out = collapse_net_changes(actions, None).unwrap();
        assert_eq!(out.iter().map(summarize).collect::<Vec<_>>(), expected);
    }

    /// The row-tracking metadata (`base_row_id`, `default_row_commit_version`) on each boundary
    /// side must survive the collapse unchanged -- it is what the connector uses to reconcile
    /// pre-image and post-image rows by row id. Regression guard for a net update across
    /// commits.
    #[test]
    fn net_changes_collapse_preserves_row_tracking_fields() {
        let dv_a = test_dv("aaaaaaaaaaaaaaaaaaaa");
        let dv_b = test_dv("bbbbbbbbbbbbbbbbbbbb");
        // Distinct row-tracking metadata on each side so a swap or drop would be caught. The
        // `side` helper's fixed defaults are overridden per side.
        let actions = vec![
            TableChangesFileAction {
                add: None,
                remove: Some(TableChangesScanFile {
                    base_row_id: Some(100),
                    default_row_commit_version: Some(1),
                    ..side("f.parquet", 1, Some(dv_a))
                }),
            },
            TableChangesFileAction {
                add: Some(TableChangesScanFile {
                    base_row_id: Some(200),
                    default_row_commit_version: Some(2),
                    ..side("f.parquet", 2, Some(dv_b))
                }),
                remove: None,
            },
        ];

        let out = collapse_net_changes(actions, None).unwrap();

        assert_eq!(out.len(), 1, "expected one grouped net update: {out:?}");
        let remove = out[0].remove.as_ref().expect("remove side");
        let add = out[0].add.as_ref().expect("add side");
        assert_eq!(remove.base_row_id, Some(100));
        assert_eq!(remove.default_row_commit_version, Some(1));
        assert_eq!(add.base_row_id, Some(200));
        assert_eq!(add.default_row_commit_version, Some(2));
    }
}
