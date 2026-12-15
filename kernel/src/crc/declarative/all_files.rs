//! `allFiles`: the live adds of tables with at most [`CrcLimits::all_files`] files.
//!
//! Both plans collect file entries per group with a `CollectList` capped at one more than the
//! limit, so a full array means the table, or a commit, may have more files:
//!
//! - The full plan collects the live adds only when the table is likely small (see
//!   [`full_plan_collects`]), since collecting reads every live add whole, stats included.
//! - The incremental plan collects each commit's adds and the keys of its removes when the base CRC
//!   has `allFiles`. [`replay`] applies them over the base's files, commit by commit, as Delta's
//!   `incrementallyComputeAddFiles` does: newest action per `(path, deletion vector)` wins, and no
//!   file statistics policy applies, so re-adds replace the base's entry.
//!
//! As in Delta, the field is omitted when a commit starts or ends with more files than the limit,
//! when the table's stats are not written to checkpoints, when more than 32 columns are indexed, or
//! for adaptive metadata tables. The files must also add up to the CRC's file statistics; see
//! [`attach`].

use std::collections::{BTreeMap, HashMap};
use std::sync::LazyLock;

use super::CrcLimits;
use super::plan_result::{Entries, List};
use crate::actions::deletion_vector::DeletionVectorDescriptor;
use crate::actions::visitors::visit_deletion_vector_at;
use crate::actions::{ADD_NAME, ADD_SCHEMA, Add, Metadata, Protocol, REMOVE_NAME, fields};
use crate::checkpoint::CheckpointInfo;
use crate::crc::Crc;
use crate::engine_data::{GetData, RowVisitor, TypedGetData as _};
use crate::expressions::{ColumnName, Expression as Expr, Predicate, null_lit};
use crate::schema::{ColumnNamesAndTypes, DataType, StructField, StructType, ToSchema as _};
use crate::snapshot::Snapshot;
use crate::table_features::TableFeature;
use crate::table_properties::DataSkippingNumIndexedCols;
use crate::{KernelResult, Version};

/// Delta's default `dataSkippingNumIndexedCols`, above which it omits `allFiles`.
const MAX_INDEXED_COLUMNS: u64 = 32;

const BACK_REFERENCE: &str = "backReference";

/// The plan type of a collected add: the `add` action without its adaptive metadata back
/// reference, with a nullable `size` (see [`ADD_READ_FIELD`]).
pub(crate) static ADDED_FILE_TYPE: LazyLock<StructType> = LazyLock::new(|| {
    StructType::new_unchecked(
        ADD_READ_FIELD_TYPE
            .fields()
            .filter(|field| field.name() != BACK_REFERENCE)
            .cloned(),
    )
});

static ADD_READ_FIELD_TYPE: LazyLock<StructType> = LazyLock::new(|| {
    StructType::new_unchecked(ADD_SCHEMA.fields().map(|field| {
        if field.name() == fields::SIZE {
            StructField::nullable(fields::SIZE, DataType::LONG)
        } else {
            field.clone()
        }
    }))
});

/// The whole `add` as the incremental plan reads it from commit files. `size` is nullable, so an
/// add without one fails the CRC as an invalid file, as without `allFiles`, not the JSON read.
pub(crate) static ADD_READ_FIELD: LazyLock<StructField> =
    LazyLock::new(|| StructField::nullable(ADD_NAME, ADD_READ_FIELD_TYPE.clone()));

/// The plan type of a collected remove: the file key, its path and deletion vector.
pub(crate) static REMOVED_FILE_TYPE: LazyLock<StructType> = LazyLock::new(|| {
    StructType::new_unchecked([
        StructField::not_null(fields::PATH, DataType::STRING),
        StructField::nullable(
            fields::DELETION_VECTOR,
            DeletionVectorDescriptor::to_schema(),
        ),
    ])
});

/// The plan's added-file entry of an `add` row, or NULL for other rows.
pub(crate) fn added_file_entry(is_add: Predicate) -> Expr {
    let value = Expr::struct_from(
        ADDED_FILE_TYPE
            .fields()
            .map(|field| Expr::column([ADD_NAME, field.name()])),
    );
    Expr::case_when([(is_add, value)], null_lit(ADDED_FILE_TYPE.clone()))
}

/// The plan's removed-file entry of a `remove` row, or NULL for other rows.
pub(crate) fn removed_file_entry(is_remove: Predicate) -> Expr {
    let value = Expr::struct_from([
        Expr::column([REMOVE_NAME, fields::PATH]),
        Expr::column([REMOVE_NAME, fields::DELETION_VECTOR]),
    ]);
    Expr::case_when([(is_remove, value)], null_lit(REMOVED_FILE_TYPE.clone()))
}

/// Whether a CRC of a table with `protocol` and `metadata` may carry `allFiles`, as Delta's
/// `allFilesInCrcWritePathEnabled`: stats are written to checkpoints, at most 32 columns are
/// indexed, and the table doesn't use adaptive metadata, whose leaf files `allFiles` can't
/// describe.
pub(crate) fn supported(protocol: &Protocol, metadata: &Metadata) -> bool {
    let properties = metadata.parse_table_properties();
    let indexed_columns_ok = match properties.data_skipping_num_indexed_cols {
        None => true,
        Some(DataSkippingNumIndexedCols::NumColumns(columns)) => columns <= MAX_INDEXED_COLUMNS,
        Some(DataSkippingNumIndexedCols::AllColumns) => false,
    };
    let adaptive = [
        TableFeature::AdaptiveMetadataPreview,
        TableFeature::AdaptiveMetadata,
        TableFeature::AdaptiveMetadataDev,
    ]
    .iter()
    .any(|feature| protocol.has_table_feature(feature));
    (properties.should_write_stats_as_json() || properties.should_write_stats_as_struct())
        && indexed_columns_ok
        && !adaptive
}

/// Whether the full plan of `snapshot` collects `allFiles`: the table supports them, the
/// checkpoint stores JSON stats, which the plan reads, and the table [`likely_small`]. Whether
/// the table is small enough is decided from the plan's counts.
pub(crate) fn full_plan_collects(
    snapshot: &Snapshot,
    checkpoint: Option<&CheckpointInfo>,
    limits: &CrcLimits,
) -> bool {
    let config = snapshot.table_configuration();
    if !supported(config.protocol(), config.metadata()) {
        return false;
    }
    let checkpoint_has_json_stats = checkpoint.is_none_or(|checkpoint| {
        let add = checkpoint.leaf_schema().field(ADD_NAME);
        matches!(
            add.map(StructField::data_type),
            Some(DataType::Struct(add))
                if add.field("stats").map(StructField::data_type) == Some(&DataType::STRING)
        )
    });
    checkpoint_has_json_stats && likely_small(snapshot, checkpoint, limits)
}

/// The full plan collects `allFiles` only for tables with fewer live files at the previous version
/// than this many times [`CrcLimits::all_files`], when the snapshot holds that version's CRC.
const PREVIOUS_FILES_FACTOR: usize = 10;

/// Whether the table at `snapshot` is likely small enough for the full plan to collect
/// `allFiles`, which reads every live add whole, stats included. With the CRC of the previous
/// version (or this one) held by the snapshot, its file count decides; otherwise the checkpoint
/// and commit files must total less than [`CrcLimits::all_files_max_log_bytes`]. Neither check
/// reads anything: the snapshot loads its CRC, and the sizes come from the listing.
// TODO: pick the thresholds from benchmarks.
fn likely_small(
    snapshot: &Snapshot,
    checkpoint: Option<&CheckpointInfo>,
    limits: &CrcLimits,
) -> bool {
    let previous_stats = snapshot
        .base_crc()
        .filter(|crc| crc.version.saturating_add(1) >= snapshot.version())
        .and_then(|crc| crc.file_stats());
    if let Some(stats) = previous_stats {
        let max_files = limits.all_files.saturating_mul(PREVIOUS_FILES_FACTOR);
        return usize::try_from(stats.num_files()).is_ok_and(|files| files < max_files);
    }
    let commit_bytes: u64 = snapshot
        .log_segment()
        .listed
        .ascending_commit_files
        .iter()
        .map(|commit| commit.location.size)
        .sum();
    let checkpoint_bytes = checkpoint.map_or(0, CheckpointInfo::size_in_bytes);
    commit_bytes.saturating_add(checkpoint_bytes) < limits.all_files_max_log_bytes
}

/// Whether the incremental plan from `base` to the table with `protocol` and `metadata` collects
/// `allFiles`: `base` has them, the table supports them, and its schema is `base`'s, as Delta
/// requires. Delta checks the schema at every commit; a schema changed and reverted in between is
/// not detected.
pub(crate) fn incremental_plan_collects(
    base: &Crc,
    protocol: &Protocol,
    metadata: &Metadata,
    limits: &CrcLimits,
) -> bool {
    base.all_files
        .as_ref()
        .is_some_and(|files| files.len() <= limits.all_files)
        && supported(protocol, metadata)
        && base.metadata.schema_string() == metadata.schema_string()
}

/// The key of a file action, as log replay reconciles it: the path and the deletion vector's
/// unique id.
pub(crate) type FileKey = (String, Option<String>);

fn key_of(path: &str, deletion_vector: Option<&DeletionVectorDescriptor>) -> FileKey {
    (
        path.to_owned(),
        // Adaptive metadata tables, which normalize DV ids, never carry `allFiles`.
        deletion_vector.map(DeletionVectorDescriptor::legacy_unique_id),
    )
}

/// The files the incremental plan collected: per commit version, the keys of the removes and the
/// adds.
#[derive(Default)]
pub(super) struct CollectedFiles {
    pub(super) removed: Entries<FileKey>,
    pub(super) added: Entries<Add>,
}

/// `base_files` advanced over `files`, or `None` when a commit starts or ends with more than
/// `limit` files, or a group dropped files at its cap.
pub(super) fn replay(base_files: &[Add], files: CollectedFiles, limit: usize) -> Option<Vec<Add>> {
    if files.added.dropped || files.removed.dropped || base_files.len() > limit {
        return None;
    }
    let mut commits: BTreeMap<Version, (Vec<FileKey>, Vec<Add>)> = BTreeMap::new();
    for (version, key) in files.removed.entries {
        commits.entry(version?).or_default().0.push(key);
    }
    for (version, add) in files.added.entries {
        commits.entry(version?).or_default().1.push(add);
    }
    let mut live: HashMap<FileKey, Add> = base_files
        .iter()
        .map(|add| (key_of(&add.path, add.deletion_vector.as_ref()), add.clone()))
        .collect();
    for (removed, added) in commits.into_values() {
        // Delta bounds the files before and after each commit; before is the previous commit's
        // after.
        for key in removed {
            live.remove(&key);
        }
        for add in added {
            live.insert(key_of(&add.path, add.deletion_vector.as_ref()), add);
        }
        if live.len() > limit {
            return None;
        }
    }
    let mut files: Vec<Add> = live.into_values().collect();
    files.sort_by(|a, b| a.path.cmp(&b.path));
    Some(files)
}

/// Sets `crc`'s `allFiles` to `files` when they agree with its file statistics, as Delta checks
/// before writing them. A disagreement means the replay missed something, so the field is omitted.
pub(crate) fn attach(crc: &mut Crc, files: Option<Vec<Add>>) {
    crc.all_files = None;
    let Some(files) = files else {
        return;
    };
    if crc.file_stats().is_none() {
        return;
    }
    crc.all_files = Some(files);
    if let Err(error) = crc.validate() {
        tracing::warn!(
            version = crc.version,
            %error,
            "Omitting allFiles from the CRC: the files disagree with its file statistics"
        );
        crc.all_files = None;
    }
}

static ADDED_FILE_LEAVES: LazyLock<ColumnNamesAndTypes> =
    LazyLock::new(|| ADDED_FILE_TYPE.leaves(None));

static REMOVED_FILE_LEAVES: LazyLock<ColumnNamesAndTypes> =
    LazyLock::new(|| REMOVED_FILE_TYPE.leaves(None));

/// The getter positions of the added-file leaves.
struct AddedFileLeaves {
    path: usize,
    partition_values: usize,
    size: usize,
    modification_time: usize,
    data_change: usize,
    stats: usize,
    tags: usize,
    deletion_vector: usize,
    base_row_id: usize,
    default_row_commit_version: usize,
    clustering_provider: usize,
    count: usize,
}

/// `None` if the add schema lacks one of the leaves, which fails the read.
static ADDED_FILE_POSITIONS: LazyLock<Option<AddedFileLeaves>> = LazyLock::new(|| {
    let (names, _) = ADDED_FILE_LEAVES.as_ref();
    let position = |path: &[&str]| {
        names.iter().position(|name| {
            name.path()
                .iter()
                .map(String::as_str)
                .eq(path.iter().copied())
        })
    };
    Some(AddedFileLeaves {
        path: position(&["path"])?,
        partition_values: position(&["partitionValues"])?,
        size: position(&["size"])?,
        modification_time: position(&["modificationTime"])?,
        data_change: position(&["dataChange"])?,
        stats: position(&["stats"])?,
        tags: position(&["tags"])?,
        deletion_vector: position(&["deletionVector", "storageType"])?,
        base_row_id: position(&["baseRowId"])?,
        default_row_commit_version: position(&["defaultRowCommitVersion"])?,
        clustering_provider: position(&["clusteringProvider"])?,
        count: names.len(),
    })
});

impl RowVisitor for List<Add> {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        ADDED_FILE_LEAVES.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        let at = ADDED_FILE_POSITIONS.as_ref().ok_or_else(|| {
            crate::KernelError::internal_error("the add schema lacks a field allFiles needs")
        })?;
        crate::utils::require!(
            getters.len() == at.count,
            crate::KernelError::internal_error(format!(
                "Wrong number of added-file getters: {}",
                getters.len()
            ))
        );
        for row in 0..row_count {
            // The group's size bucket already records a missing size as invalid.
            let Some(size) = getters[at.size].get_opt(row, "add.size")? else {
                continue;
            };
            // Tags may hold NULL values, which `TypedGetData` would drop.
            let tags = getters[at.tags].get_map(row, "add.tags")?.map(|map| {
                map.keys()
                    .map(|key| (key.to_owned(), map.get(key).map(str::to_owned)))
                    .collect()
            });
            self.0.push(Add {
                path: getters[at.path].get(row, "add.path")?,
                partition_values: getters[at.partition_values].get(row, "add.partitionValues")?,
                size,
                modification_time: getters[at.modification_time]
                    .get(row, "add.modificationTime")?,
                data_change: getters[at.data_change].get(row, "add.dataChange")?,
                stats: getters[at.stats].get_opt(row, "add.stats")?,
                tags,
                deletion_vector: visit_deletion_vector_at(row, &getters[at.deletion_vector..])?,
                base_row_id: getters[at.base_row_id].get_opt(row, "add.baseRowId")?,
                default_row_commit_version: getters[at.default_row_commit_version]
                    .get_opt(row, "add.defaultRowCommitVersion")?,
                clustering_provider: getters[at.clustering_provider]
                    .get_opt(row, "add.clusteringProvider")?,
                #[cfg(feature = "adaptive-metadata-in-dev")]
                back_reference: None,
            });
        }
        Ok(())
    }
}

impl RowVisitor for List<FileKey> {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        REMOVED_FILE_LEAVES.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        crate::utils::require!(
            getters.len() == 6,
            crate::KernelError::internal_error(format!(
                "Wrong number of removed-file getters: {}",
                getters.len()
            ))
        );
        for row in 0..row_count {
            let path: String = getters[0].get(row, "remove.path")?;
            let deletion_vector = visit_deletion_vector_at(row, &getters[1..])?;
            self.0.push(key_of(&path, deletion_vector.as_ref()));
        }
        Ok(())
    }
}
