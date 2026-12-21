//! `allFiles`: the live adds of tables with at most [`CrcLimits::all_files`] files.
//!
//! Only the in-memory plan over a declarative commit's actions collects files. When the base CRC
//! has `allFiles`, its file statistics aggregate also collects the commit's adds and the keys of
//! its removes with a `CollectList` capped at one more than the limit, so a full array means the
//! commit may have more files. [`replay`] applies them over the base's files as Delta's
//! `incrementallyComputeAddFiles` does: newest action per `(path, deletion vector)` wins, and no
//! file statistics policy applies, so re-adds replace the base's entry.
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
use crate::crc::{Crc, FileStatsState};
use crate::engine_data::{GetData, RowVisitor, TypedGetData as _};
use crate::expressions::{ColumnName, Expression as Expr, Predicate, null_lit};
use crate::schema::{ColumnNamesAndTypes, DataType, StructField, StructType, ToSchema as _};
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
    // A table whose properties don't parse gets no `allFiles`.
    let Ok(properties) = metadata.parse_table_properties() else {
        return false;
    };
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

/// Whether a commit from `base` to the table with `protocol` and `metadata` advances `allFiles`:
/// `base` has them, the table supports them, and its schema is `base`'s, as Delta requires.
pub(crate) fn advances(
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

/// The files the in-memory plan collected: per commit version, the keys of the removes and the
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
/// before writing them. A table without files gets an empty `allFiles` even when `files` is
/// `None`, as in Delta.
///
/// The files are keyed by path and deletion vector, so a disagreement means the counts are wrong:
/// a commit added a file that was already live, removed one that wasn't, or re-added files under
/// an operation counted as new. The file statistics then become indeterminate, so no CRC is
/// written, where Delta writes the counts and catches them only when verification is on.
pub(crate) fn attach(crc: &mut Crc, files: Option<Vec<Add>>) {
    crc.all_files = None;
    let Some(stats) = crc.file_stats() else {
        return;
    };
    let files = match files {
        Some(files) => files,
        None if stats.num_files() == 0 => Vec::new(),
        None => return,
    };
    if crc.validate().is_err() {
        // The CRC is invalid without the files, so they can't be what disagrees.
        return;
    }
    // A table's live files carry `dataChange = false`, as in checkpoints and in Delta's state
    // reconstruction, whatever the commit that added them said.
    let files = files
        .into_iter()
        .map(|add| Add {
            data_change: false,
            ..add
        })
        .collect();
    crc.all_files = Some(files);
    if let Err(error) = crc.validate() {
        tracing::warn!(
            version = crc.version,
            %error,
            "CRC file statistics disagree with the table's files; leaving them indeterminate"
        );
        crc.all_files = None;
        crc.file_stats_state = FileStatsState::Indeterminate {
            unsupported_operation: None,
            invalid_file_stats: Some(format!(
                "the file statistics disagree with allFiles: {error}"
            )),
        };
        crc.num_deleted_records_opt = None;
        crc.num_deletion_vectors_opt = None;
        crc.deleted_record_counts_histogram_opt = None;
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
