//! Reads the file changes of the commit that wrote an AMT content tree.

use std::ops::RangeInclusive;
use std::slice;
use std::sync::{Arc, LazyLock};

use bytes::Bytes;
use url::Url;

use super::{
    COMMIT_ADDED_COLUMN, COMMIT_REMOVED_COLUMN, CommitChanges, EntryTransform, LeafBatches,
    LeafReadContext, LeafRef, LeafRefProjection, ManifestKind, ParentColumns, REMOVED_COLUMN,
    ReadContext, reject_duplicate_leaves, status_predicate,
};
use crate::actions::{ADD_NAME, ADD_SCHEMA, CheckpointAction};
use crate::content_tree::{
    ADDED_FILES_COUNT, CONTENT_TYPE, DELETED_FILES_COUNT, DELETED_POSITIONS, DataContentType,
    EXISTING_FILES_COUNT, LOCATION, MANIFEST_DV, MANIFEST_INFO, MODIFIED_FILES_COUNT,
    REPLACED_FILES_COUNT, REPLACED_POSITIONS, SEQUENCE_NUMBER, TRACKING, TRACKING_COLUMNS,
    TRACKING_STATUS, TrackingInfo, TrackingStatus,
};
use crate::engine_data::{FilteredEngineData, GetData, RowVisitor, TypedGetData as _};
use crate::expressions::{ColumnName, Expression, Predicate, col, lit};
use crate::mumbling::MumblingBitmap;
use crate::schema::{ColumnNamesAndTypes, DataType};
use crate::{Engine, EngineData, ExpressionEvaluator, KernelError, KernelResult};

/// The files the commit that wrote an AMT content tree added and removed. Each row holds the
/// fields of the `Add` action for one file entry, as top-level columns ([`ADD_SCHEMA`]).
pub(crate) struct CommitFileActions {
    /// The entries the commit added.
    pub(crate) adds: Vec<Box<dyn EngineData>>,
    /// The entries the commit removed, each as the `Add` it replaced.
    pub(crate) removes: Vec<FilteredEngineData>,
    /// The range the number of live files in the tree falls in, counted from the root alone (see
    /// [`LiveFileCounter`]).
    pub(crate) live_files: RangeInclusive<i64>,
}

/// Reads the files added and removed by the commit that wrote `checkpoint`'s content tree.
///
/// The tree records what that commit changed:
/// - A root entry, and an entry of a leaf the commit added, carries its change as its tracking
///   status. `Added` and `Modified` entries are adds; `Deleted` and `Replaced` entries are removes.
/// - A leaf the commit carried over, or removed from the tree by marking it `Deleted`, is
///   immutable, so its root entry's `deletedPositions` and `replacedPositions` mark the leaf
///   entries the commit removed. The commit added none of them, and the other live entries of a
///   `Deleted` leaf moved unchanged to another manifest.
///
/// A deletion vector update is thus a remove of the old entry and an add of the new one. `Existing`
/// entries are unchanged, so a leaf the commit added that holds only `Existing` entries, such as a
/// compacted leaf, is not read. Neither is a leaf the commit carried over without changes, so the
/// reads are bounded by the commit's changes.
///
/// The tree describes only the commit that wrote it, at its content root version. A writer resets
/// the entries it carries over to `Existing` and clears their changed positions, so the changes in
/// the root must all be of one snapshot, and its `Added` entries must have that version as their
/// `sequenceNumber`.
///
/// # Errors
/// Returns [`KernelError::Unsupported`] if the root holds changes of more than one snapshot or an
/// `Added` entry of another version, or if the tree holds an entry the read path cannot read.
pub(crate) fn read_commit_file_actions(
    engine: &dyn Engine,
    checkpoint: &CheckpointAction,
    table_root: &Url,
) -> KernelResult<CommitFileActions> {
    let ctx = ReadContext {
        table_root: table_root.clone(),
        // These fields do not change which files the commit added or removed.
        modification_time: 0,
        data_change: true,
        stats: None,
    };
    let unwrap = unwrap_add_evaluator(engine, &ctx)?;
    let mut adds = Vec::new();
    let mut removes = Vec::new();
    let mut push = |added: Box<dyn EngineData>, removed: Box<dyn EngineData>| -> KernelResult<()> {
        adds.push(unwrap.evaluate(added.as_ref())?);
        let removed = unwrap.evaluate(removed.as_ref())?;
        removes.push(FilteredEngineData::with_all_rows_selected(removed));
        Ok(())
    };

    let root = CommitTransforms::try_new(engine, &ctx, ManifestKind::root(None))?;
    let marker = root.adds.marker(
        engine,
        ParentColumns::none().with_commit_changes(CommitChanges::by_status()),
    )?;
    let leaf_refs = LeafRefProjection::try_new_matching(
        engine,
        &root.adds.read_schema,
        table_root,
        None,
        changed_leaves_predicate(),
    )?;
    let mut leaves = Vec::new();
    let mut snapshot = CommitSnapshotVisitor::new(checkpoint.content_root_version());
    let mut live_files = LiveFileCounter::default();
    let batches = engine.parquet_handler().read_parquet_files(
        slice::from_ref(&checkpoint.root_filemeta(table_root)?),
        root.adds.read_schema.clone(),
        None,
    )?;
    for batch in batches {
        let batch = batch?;
        snapshot.visit_rows_of(batch.as_ref())?;
        live_files.visit_rows_of(batch.as_ref())?;
        let marked = marker.evaluate(batch.as_ref())?;
        let [adds, removes] = root.convert_root(marked.as_ref())?;
        push(adds, removes)?;
        leaves.extend(leaf_refs.leaf_refs(batch)?);
    }

    reject_duplicate_leaves(&leaves)?;
    let leaf = CommitTransforms::try_new(engine, &ctx, ManifestKind::leaf(None))?;
    let leaves = leaves
        .into_iter()
        .map(|leaf_ref| {
            leaf_ref.check_readable()?;
            let changes = leaf_changes(&leaf_ref)?;
            let context = LeafReadContext::new_marking(
                engine,
                &leaf.adds,
                leaf_ref.file_meta.location.as_str(),
                &leaf_ref.parent_info,
                leaf_ref.removed,
                Some(changes),
            )?;
            Ok((leaf_ref.file_meta, context))
        })
        .collect::<KernelResult<_>>()?;
    let mut leaves = LeafBatches::try_new(engine, leaves, leaf.adds.read_schema.clone(), None)?;
    while let Some(next) = leaves.next_batch() {
        let (context, batch) = next?;
        let converted =
            context.convert_leaf_entries(&[&leaf.adds, &leaf.removes], batch.as_ref())?;
        let [adds, removes] = converted.try_into().map_err(|_| {
            KernelError::internal_error("AMT leaf conversion produced the wrong batch count")
        })?;
        push(adds, removes)?;
    }
    Ok(CommitFileActions {
        adds,
        removes,
        live_files: live_files.min..=live_files.max,
    })
}

/// The transforms selecting the entries one kind of manifest records the commit added and
/// removed (see [`CommitChanges`]).
struct CommitTransforms {
    adds: EntryTransform,
    removes: EntryTransform,
}

impl CommitTransforms {
    fn try_new(engine: &dyn Engine, ctx: &ReadContext, kind: ManifestKind) -> KernelResult<Self> {
        let parent = || ParentColumns::none().with_commit_changes(CommitChanges::by_status());
        let data = || Predicate::eq(col!(CONTENT_TYPE), lit(DataContentType::Data));
        // An entry the manifest deletion vector removes is not live, so the commit did not add it.
        let added = Predicate::and_from([
            data(),
            Predicate::from_expr(col!(COMMIT_ADDED_COLUMN)),
            Predicate::not(Predicate::from_expr(col!(REMOVED_COLUMN))),
        ]);
        let removed = Predicate::and(data(), Predicate::from_expr(col!(COMMIT_REMOVED_COLUMN)));
        Ok(Self {
            adds: EntryTransform::try_new_selecting(engine, ctx, kind.clone(), parent(), added)?,
            removes: EntryTransform::try_new_selecting(engine, ctx, kind, parent(), removed)?,
        })
    }

    /// Converts a marked root entry batch into its `[adds, removes]` `Add`-action batches.
    fn convert_root(&self, marked: &dyn EngineData) -> KernelResult<[Box<dyn EngineData>; 2]> {
        let adds = self.adds.select(marked)?;
        let removes = self.removes.select(marked)?;
        Ok([
            self.adds.convert(adds.as_ref(), vec![])?,
            self.removes.convert(removes.as_ref(), vec![])?,
        ])
    }
}

/// Which entries of `leaf` the commit changed: by status for a leaf the commit added, and by
/// position for any other.
fn leaf_changes(leaf: &LeafRef) -> KernelResult<CommitChanges> {
    let parent = &leaf.parent_info;
    if parent.status != TrackingStatus::Added {
        return CommitChanges::by_positions(parent);
    }
    // A leaf the commit added has no earlier entries for the commit to delete or replace.
    if parent.deleted_positions.is_some() || parent.replaced_positions.is_some() {
        return Err(KernelError::unsupported(format!(
            "AMT DataManifest entry '{}' is Added but has {DELETED_POSITIONS} or \
             {REPLACED_POSITIONS}",
            leaf.file_meta.location
        )));
    }
    Ok(CommitChanges::by_status())
}

/// The root `DataManifest` entries whose leaves hold changes of the commit that wrote the tree:
/// an added leaf with an entry that is not `Existing`, or any other leaf with changed positions.
fn changed_leaves_predicate() -> Predicate {
    let count = |field| Expression::column([MANIFEST_INFO, field]);
    let has_changed_entries = Predicate::or_from(
        [
            ADDED_FILES_COUNT,
            MODIFIED_FILES_COUNT,
            DELETED_FILES_COUNT,
            REPLACED_FILES_COUNT,
        ]
        .map(|field| Predicate::gt(count(field), lit(0))),
    );
    let positions = |field| Predicate::is_not_null(Expression::column([TRACKING, field]));
    Predicate::and(
        Predicate::eq(col!(CONTENT_TYPE), lit(DataContentType::DataManifest)),
        Predicate::or_from([
            Predicate::and(
                status_predicate([TrackingStatus::Added]),
                has_changed_entries,
            ),
            positions(DELETED_POSITIONS),
            positions(REPLACED_POSITIONS),
        ]),
    )
}

/// Checks that the changes in root entry batches are all of the commit that wrote the tree (see
/// [`read_commit_file_actions`]). A change's snapshot is the `snapshotId` of an `Added` or
/// `Deleted` entry, and the `modifiedSnapshotId` of a `Modified` entry or of a `DataManifest` entry
/// with changed positions. A `Replaced` entry keeps the tracking of the entry it was, so it names
/// no snapshot.
struct CommitSnapshotVisitor {
    /// The version of the commit that wrote the tree.
    version: i64,
    /// The snapshot of the first change seen.
    snapshot_id: Option<i64>,
}

impl CommitSnapshotVisitor {
    fn new(version: i64) -> Self {
        Self {
            version,
            snapshot_id: None,
        }
    }

    /// The snapshot `entry` (at `location`) names as the snapshot of its change, if any.
    fn change_snapshot_id(
        &self,
        location: &str,
        entry: &TrackingInfo,
    ) -> KernelResult<Option<i64>> {
        let has_positions = entry.deleted_positions.is_some() || entry.replaced_positions.is_some();
        Ok(match entry.status {
            TrackingStatus::Added => {
                if entry.sequence_number != Some(self.version) {
                    return Err(KernelError::unsupported(format!(
                        "AMT root entry '{location}' is Added with {SEQUENCE_NUMBER} {:?}, but the \
                         tree was written at version {}",
                        entry.sequence_number, self.version
                    )));
                }
                entry.snapshot_id
            }
            TrackingStatus::Deleted => entry.snapshot_id,
            TrackingStatus::Modified => entry.modified_snapshot_id,
            TrackingStatus::Existing if has_positions => entry.modified_snapshot_id,
            TrackingStatus::Existing | TrackingStatus::Replaced => None,
        })
    }
}

impl RowVisitor for CommitSnapshotVisitor {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static NAMES_AND_TYPES: LazyLock<ColumnNamesAndTypes> = LazyLock::new(|| {
            let (tracking_names, tracking_types) = TRACKING_COLUMNS.as_ref();
            let names = [ColumnName::new([LOCATION])]
                .into_iter()
                .chain(tracking_names.iter().cloned());
            let types = [DataType::STRING]
                .into_iter()
                .chain(tracking_types.iter().cloned());
            (names.collect(), types.collect()).into()
        });
        NAMES_AND_TYPES.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        for row in 0..row_count {
            let location: &str = getters[0].get(row, LOCATION)?;
            let entry = TrackingInfo::try_from_getters(row, &getters[1..])?;
            let Some(snapshot_id) = self.change_snapshot_id(location, &entry)? else {
                continue;
            };
            match self.snapshot_id {
                Some(first) if first != snapshot_id => {
                    return Err(KernelError::unsupported(format!(
                        "AMT root manifest holds changes of snapshots {first} and {snapshot_id}, \
                         so it does not describe one commit"
                    )));
                }
                _ => self.snapshot_id = Some(snapshot_id),
            }
        }
        Ok(())
    }
}

/// Bounds the live files of a tree from its root entry batches: each live `Data` entry, plus the
/// `Added`, `Existing`, and `Modified` entries of each live leaf minus those its manifest deletion
/// vector removes.
///
/// A leaf may also hold `Deleted` and `Replaced` entries, and its manifest deletion vector may or
/// may not mark their positions, so the count of a leaf with such entries is a range. It is exact
/// for a leaf without them.
#[derive(Default)]
struct LiveFileCounter {
    min: i64,
    max: i64,
}

impl RowVisitor for LiveFileCounter {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static NAMES_AND_TYPES: LazyLock<ColumnNamesAndTypes> = LazyLock::new(|| {
            let info = |field| ColumnName::new([MANIFEST_INFO, field]);
            (
                vec![
                    ColumnName::new([CONTENT_TYPE]),
                    ColumnName::new([TRACKING, TRACKING_STATUS]),
                    info(ADDED_FILES_COUNT),
                    info(EXISTING_FILES_COUNT),
                    info(MODIFIED_FILES_COUNT),
                    info(DELETED_FILES_COUNT),
                    info(REPLACED_FILES_COUNT),
                    info(MANIFEST_DV),
                ],
                vec![
                    DataType::INTEGER,
                    DataType::INTEGER,
                    DataType::INTEGER,
                    DataType::INTEGER,
                    DataType::INTEGER,
                    DataType::INTEGER,
                    DataType::INTEGER,
                    DataType::BINARY,
                ],
            )
                .into()
        });
        NAMES_AND_TYPES.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        for row in 0..row_count {
            let status = TrackingStatus::try_from_repr(getters[1].get(row, TRACKING_STATUS)?)?;
            if !status.is_live() {
                continue;
            }
            let content_type = DataContentType::try_from_repr(getters[0].get(row, CONTENT_TYPE)?)?;
            let (min, max) = match content_type {
                DataContentType::Data => (1, 1),
                DataContentType::DataManifest => leaf_live_files(row, &getters[2..])?,
                DataContentType::DeleteManifest => (0, 0),
            };
            self.min += min;
            self.max += max;
        }
        Ok(())
    }
}

/// The range of live files in the leaf of one live `DataManifest` row (see [`LiveFileCounter`]).
/// `getters` are the counter's `manifestInfo` getters.
fn leaf_live_files<'a>(row: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<(i64, i64)> {
    let count = |index: usize, field| -> KernelResult<i64> {
        let count: i32 = getters[index].get(row, field)?;
        Ok(i64::from(count))
    };
    let live_status = count(0, ADDED_FILES_COUNT)?
        + count(1, EXISTING_FILES_COUNT)?
        + count(2, MODIFIED_FILES_COUNT)?;
    let tombstones = count(3, DELETED_FILES_COUNT)? + count(4, REPLACED_FILES_COUNT)?;
    let dv: Option<&[u8]> = getters[5].get_opt(row, MANIFEST_DV)?;
    let marked = match dv {
        Some(dv) => MumblingBitmap::deserialize(Bytes::copy_from_slice(dv))?.cardinality() as i64,
        None => 0,
    };
    // Between none and all of the marked positions, up to the tombstone count, are tombstones.
    let min = (live_status - marked).max(0);
    let max = live_status - marked + marked.min(tombstones);
    Ok((min, max))
}

/// Evaluates an `Add`-action batch ([`ReadContext::add_schema`]) to its `add` struct's fields.
fn unwrap_add_evaluator(
    engine: &dyn Engine,
    ctx: &ReadContext,
) -> KernelResult<Arc<dyn ExpressionEvaluator>> {
    engine.evaluation_handler().new_expression_evaluator(
        ctx.add_schema(),
        Arc::new(Expression::column([ADD_NAME])),
        DataType::from(ADD_SCHEMA.clone()),
    )
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::arrow::array::{AsArray as _, RecordBatch};
    use crate::arrow::datatypes::Int64Type;
    use crate::content_tree::test_utils::{
        added_data_entry, data_manifest_entry, mumbling_bitmap, test_dv_info, write_manifest,
    };
    use crate::content_tree::{ContentTreeNodeEntry, ManifestInfo};
    use crate::engine::arrow_data::EngineDataArrowExt as _;
    use crate::engine::sync::SyncEngine;
    use crate::unit_test_utils::adaptive_metadata_fixtures::checkpoint_action_with_root;

    const ROOT_PATH: &str = "metadata/root.parquet";

    fn table_root() -> Url {
        Url::parse("memory:///table/").unwrap()
    }

    /// A test content tree: the root's entries, and each leaf's path and entries.
    struct TestTree {
        root: Vec<ContentTreeNodeEntry>,
        leaves: Vec<(&'static str, Vec<ContentTreeNodeEntry>)>,
    }

    /// Writes `tree`'s leaves, then its root, and reads the commit's `(adds, removes)` as sorted
    /// `(path, size)` pairs. A root `DataManifest` entry whose leaf `tree` does not list
    /// references a missing file, so reading it fails.
    fn read_changes(tree: TestTree) -> KernelResult<(Vec<File>, Vec<File>)> {
        let engine = SyncEngine::in_memory();
        for (path, entries) in &tree.leaves {
            write_manifest(&engine, table_root().join(path).unwrap(), entries);
        }
        let root = write_manifest(&engine, table_root().join(ROOT_PATH).unwrap(), &tree.root);
        let checkpoint = checkpoint_action_with_root(ROOT_PATH, root.size as i64, 1)?;
        let actions = read_commit_file_actions(&engine, &checkpoint, &table_root())?;
        let removes = actions.removes.into_iter().map(|removes| {
            assert!(removes.selection_vector().is_empty());
            removes.into_parts().0
        });
        Ok((files(actions.adds), files(removes)))
    }

    /// A file's `(path, size)`.
    type File = (String, i64);

    /// The sorted `(path, size)` of every row of `batches`.
    fn files(batches: impl IntoIterator<Item = Box<dyn EngineData>>) -> Vec<File> {
        let mut files: Vec<_> = batches
            .into_iter()
            .flat_map(|batch| {
                let batch: RecordBatch = batch.try_into_record_batch().unwrap();
                let paths = batch.column_by_name("path").unwrap().as_string::<i32>();
                let sizes = batch.column_by_name("size").unwrap();
                let sizes = sizes.as_primitive::<Int64Type>();
                let rows: Vec<_> = paths
                    .iter()
                    .zip(sizes.iter())
                    .map(|(path, size)| (path.unwrap().to_string(), size.unwrap()))
                    .collect();
                rows
            })
            .collect();
        files.sort();
        files
    }

    fn file(path: &str, size: i64) -> File {
        (path.to_string(), size)
    }

    /// A root `Data` entry with `status`.
    fn data(path: &str, size: i64, status: TrackingStatus) -> ContentTreeNodeEntry {
        let mut entry = added_data_entry(path, size, 10, 0, 1);
        entry.tracking.status = status;
        entry
    }

    /// A root `Data` entry with `status` and a deletion vector updated in snapshot 1.
    fn data_with_dv(path: &str, size: i64, status: TrackingStatus) -> ContentTreeNodeEntry {
        let mut entry = data(path, size, status);
        entry.deletion_vector = Some(test_dv_info());
        entry.tracking.modified_snapshot_id = Some(1);
        entry
    }

    /// A leaf entry as a writer leaves it: `Added`, inheriting its tracking from its parent.
    fn leaf_data(path: &str, size: i64) -> ContentTreeNodeEntry {
        let mut entry = added_data_entry(path, size, 10, 0, 0);
        entry.tracking.snapshot_id = None;
        entry.tracking.sequence_number = None;
        entry.tracking.file_sequence_number = None;
        entry.tracking.first_row_id = None;
        entry
    }

    /// A root `DataManifest` entry with `status` for the leaf at `path`, counting `added` and
    /// `existing` entries.
    fn leaf(path: &str, status: TrackingStatus, added: i32, existing: i32) -> ContentTreeNodeEntry {
        let mut entry = data_manifest_entry(path, 1, status);
        entry.manifest_info = Some(ManifestInfo {
            added_files_count: added,
            existing_files_count: existing,
            ..entry.manifest_info.unwrap()
        });
        entry
    }

    /// `entry` with its manifest deletion vector at `dv` and this commit's `deletedPositions` and
    /// `replacedPositions`.
    fn with_positions(
        mut entry: ContentTreeNodeEntry,
        dv: &[u32],
        deleted: &[u32],
        replaced: &[u32],
    ) -> ContentTreeNodeEntry {
        let bitmap =
            |positions: &[u32]| (!positions.is_empty()).then(|| mumbling_bitmap(positions));
        entry.manifest_info.as_mut().unwrap().dv = bitmap(dv);
        entry.tracking.deleted_positions = bitmap(deleted);
        entry.tracking.replaced_positions = bitmap(replaced);
        entry.tracking.modified_snapshot_id = Some(1);
        entry
    }

    /// Leaf entries `l0.parquet`, `l1.parquet`, ... sized 10, 11, ....
    fn leaf_files(count: usize) -> Vec<ContentTreeNodeEntry> {
        (0..count)
            .map(|i| leaf_data(&format!("l{i}.parquet"), 10 + i as i64))
            .collect()
    }

    #[rstest]
    #[case::inline_adds(
        TestTree {
            root: vec![
                data("a.parquet", 100, TrackingStatus::Added),
                data("b.parquet", 200, TrackingStatus::Existing),
            ],
            leaves: vec![],
        },
        vec![file("a.parquet", 100)],
        vec![],
    )]
    #[case::inline_deletes(
        TestTree {
            root: vec![
                data("a.parquet", 100, TrackingStatus::Deleted),
                data("b.parquet", 200, TrackingStatus::Existing),
            ],
            leaves: vec![],
        },
        vec![],
        vec![file("a.parquet", 100)],
    )]
    #[case::new_leaf(
        TestTree {
            root: vec![leaf("metadata/leaf.parquet", TrackingStatus::Added, 2, 0)],
            leaves: vec![("metadata/leaf.parquet", leaf_files(2))],
        },
        vec![file("l0.parquet", 10), file("l1.parquet", 11)],
        vec![],
    )]
    #[case::leaf_deletes_only_this_commits_positions(
        TestTree {
            root: vec![with_positions(
                leaf("metadata/leaf.parquet", TrackingStatus::Existing, 3, 0),
                &[0, 1],
                &[1],
                &[],
            )],
            leaves: vec![("metadata/leaf.parquet", leaf_files(3))],
        },
        vec![],
        vec![file("l1.parquet", 11)],
    )]
    #[case::inline_replaced_by_modified(
        TestTree {
            root: vec![
                data("a.parquet", 100, TrackingStatus::Replaced),
                data_with_dv("a.parquet", 100, TrackingStatus::Modified),
            ],
            leaves: vec![],
        },
        vec![file("a.parquet", 100)],
        vec![file("a.parquet", 100)],
    )]
    #[case::leaf_entry_replaced_by_modified_root_entry(
        TestTree {
            root: vec![
                with_positions(
                    leaf("metadata/leaf.parquet", TrackingStatus::Existing, 2, 0),
                    &[0],
                    &[],
                    &[0],
                ),
                data_with_dv("l0.parquet", 10, TrackingStatus::Modified),
            ],
            leaves: vec![("metadata/leaf.parquet", leaf_files(2))],
        },
        vec![file("l0.parquet", 10)],
        vec![file("l0.parquet", 10)],
    )]
    #[case::leaf_entry_replaced_by_modified_entry_in_new_leaf(
        TestTree {
            root: vec![
                with_positions(
                    leaf("metadata/old.parquet", TrackingStatus::Existing, 2, 0),
                    &[1],
                    &[],
                    &[1],
                ),
                {
                    let mut entry = leaf("metadata/new.parquet", TrackingStatus::Added, 0, 0);
                    entry.manifest_info.as_mut().unwrap().modified_files_count = 1;
                    entry
                },
            ],
            leaves: vec![
                ("metadata/old.parquet", leaf_files(2)),
                ("metadata/new.parquet", vec![{
                    let mut entry = leaf_data("l1.parquet", 11);
                    entry.tracking.status = TrackingStatus::Modified;
                    entry.tracking.sequence_number = Some(1);
                    entry.tracking.first_row_id = Some(10);
                    entry.deletion_vector = Some(test_dv_info());
                    entry.tracking.modified_snapshot_id = Some(1);
                    entry
                }]),
            ],
        },
        vec![file("l1.parquet", 11)],
        vec![file("l1.parquet", 11)],
    )]
    #[case::deleted_leaf_removes_only_its_changed_positions(
        TestTree {
            root: vec![with_positions(
                leaf("metadata/leaf.parquet", TrackingStatus::Deleted, 3, 0),
                &[0],
                &[1],
                &[],
            )],
            leaves: vec![("metadata/leaf.parquet", leaf_files(3))],
        },
        vec![],
        vec![file("l1.parquet", 11)],
    )]
    #[case::deleted_leaf_without_positions_moved_its_entries(
        TestTree {
            root: vec![
                // Neither leaf has changes, so neither is read.
                leaf("metadata/old.parquet", TrackingStatus::Deleted, 3, 0),
                leaf("metadata/compacted.parquet", TrackingStatus::Added, 0, 3),
            ],
            leaves: vec![],
        },
        vec![],
        vec![],
    )]
    #[case::mixed(
        TestTree {
            root: vec![
                data("a.parquet", 100, TrackingStatus::Added),
                data("b.parquet", 200, TrackingStatus::Deleted),
                data("c.parquet", 300, TrackingStatus::Existing),
                leaf("metadata/new.parquet", TrackingStatus::Added, 1, 0),
                with_positions(
                    leaf("metadata/old.parquet", TrackingStatus::Existing, 3, 0),
                    &[2],
                    &[2],
                    &[],
                ),
                // Compacted: holds only `Existing` entries, so it is not read.
                leaf("metadata/compacted.parquet", TrackingStatus::Added, 0, 4),
            ],
            leaves: vec![
                ("metadata/new.parquet", vec![leaf_data("n.parquet", 7)]),
                ("metadata/old.parquet", leaf_files(3)),
            ],
        },
        vec![file("a.parquet", 100), file("n.parquet", 7)],
        vec![file("b.parquet", 200), file("l2.parquet", 12)],
    )]
    #[case::no_op(
        TestTree {
            root: vec![
                data("c.parquet", 300, TrackingStatus::Existing),
                // Carried over with no changes in this commit, so it is not read.
                with_positions(
                    leaf("metadata/old.parquet", TrackingStatus::Existing, 3, 0),
                    &[2],
                    &[],
                    &[],
                ),
            ],
            leaves: vec![],
        },
        vec![],
        vec![],
    )]
    fn read_commit_file_actions_reads_the_commits_changes(
        #[case] tree: TestTree,
        #[case] expected_adds: Vec<File>,
        #[case] expected_removes: Vec<File>,
    ) {
        let (adds, removes) = read_changes(tree).unwrap();
        assert_eq!(adds, expected_adds);
        assert_eq!(removes, expected_removes);
    }

    /// `entry` as written by snapshot `snapshot_id` at `version`.
    fn written_by(
        mut entry: ContentTreeNodeEntry,
        snapshot_id: i64,
        version: i64,
    ) -> ContentTreeNodeEntry {
        entry.tracking.snapshot_id = Some(snapshot_id);
        entry.tracking.sequence_number = Some(version);
        entry
    }

    #[rstest]
    #[case::added_entry_of_an_earlier_version(
        vec![written_by(data("a.parquet", 100, TrackingStatus::Added), 1, 0)],
        "is Added with sequenceNumber Some(0), but the tree was written at version 1"
    )]
    #[case::added_entry_of_another_snapshot(
        vec![
            data("a.parquet", 100, TrackingStatus::Added),
            written_by(data("b.parquet", 100, TrackingStatus::Added), 2, 1),
        ],
        "holds changes of snapshots 1 and 2"
    )]
    #[case::changed_positions_of_another_snapshot(
        vec![
            data("a.parquet", 100, TrackingStatus::Added),
            {
                let mut entry = with_positions(
                    leaf("metadata/leaf.parquet", TrackingStatus::Existing, 2, 0),
                    &[0],
                    &[0],
                    &[],
                );
                entry.tracking.modified_snapshot_id = Some(2);
                entry
            },
        ],
        "holds changes of snapshots 1 and 2"
    )]
    fn read_commit_file_actions_rejects_changes_of_another_commit(
        #[case] root: Vec<ContentTreeNodeEntry>,
        #[case] message: &str,
    ) {
        let tree = TestTree {
            root,
            leaves: vec![("metadata/leaf.parquet", leaf_files(2))],
        };
        let error = read_changes(tree).err().unwrap();
        assert!(
            matches!(error.without_backtrace(), KernelError::Unsupported(m) if m.contains(message)),
            "{error}"
        );
    }

    #[test]
    fn read_commit_file_actions_counts_the_trees_live_files() {
        let engine = SyncEngine::in_memory();
        let root = [
            data("a.parquet", 1, TrackingStatus::Existing),
            data("b.parquet", 1, TrackingStatus::Added),
            data_with_dv("c.parquet", 1, TrackingStatus::Modified),
            data("c.parquet", 1, TrackingStatus::Replaced),
            data("d.parquet", 1, TrackingStatus::Deleted),
            // 3 entries, 1 removed by the manifest deletion vector.
            with_positions(
                leaf("metadata/leaf.parquet", TrackingStatus::Existing, 3, 0),
                &[0],
                &[],
                &[],
            ),
            // 2 live entries and 1 tombstone, whose position the MDV may or may not mark.
            {
                let mut entry = with_positions(
                    leaf("metadata/mixed.parquet", TrackingStatus::Existing, 0, 2),
                    &[2],
                    &[],
                    &[],
                );
                entry.manifest_info.as_mut().unwrap().deleted_files_count = 1;
                entry
            },
            leaf("metadata/gone.parquet", TrackingStatus::Deleted, 5, 0),
        ];
        let file = write_manifest(&engine, table_root().join(ROOT_PATH).unwrap(), &root);
        let checkpoint = checkpoint_action_with_root(ROOT_PATH, file.size as i64, 1).unwrap();

        let actions = read_commit_file_actions(&engine, &checkpoint, &table_root()).unwrap();

        // a, b, c, the first leaf's 2 live entries, and 1 or 2 of the mixed leaf's.
        assert_eq!(actions.live_files, 6..=7);
    }

    #[test]
    fn read_commit_file_actions_rejects_added_leaf_with_changed_positions() {
        let mut added = leaf("metadata/leaf.parquet", TrackingStatus::Added, 1, 0);
        added.tracking.deleted_positions = Some(mumbling_bitmap(&[0]));
        let tree = TestTree {
            root: vec![added],
            leaves: vec![("metadata/leaf.parquet", leaf_files(1))],
        };
        let error = read_changes(tree).err().unwrap();
        assert!(
            error
                .to_string()
                .contains("is Added but has deletedPositions"),
            "{error}"
        );
    }
}
