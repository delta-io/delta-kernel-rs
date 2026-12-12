//! Test helpers for building AMT content-tree entries and writing them as manifest files.

use std::iter;
use std::sync::Arc;

use url::Url;

use crate::actions::MAX_VALUES;
use crate::arrow::array::{AsArray as _, RecordBatch};
use crate::content_tree::file_metadata::CLUSTERING_PROVIDER_TYPE;
use crate::content_tree::stats::{
    field_with_id, file_metadata_stats_field, projected_stats_schema, stats_schema,
};
use crate::content_tree::{
    AMT_FORMAT_VERSION, CONTENT_STATS_FIELD_NAME, ContentTreeNodeEntry, DataContentType,
    DataFileFormat, DeletionVectorInfo, LOWER_BOUND, ManifestInfo, NAN_VALUE_COUNT,
    NULL_VALUE_COUNT, TAGS, TrackingInfo, TrackingStatus, UPPER_BOUND, VALUE_COUNT,
};
use crate::engine::arrow_data::{ArrowEngineData, EngineDataArrowExt as _};
use crate::expressions::{ArrayData, Scalar, StructData};
/// Encodes manifest deletion vector positions as a Mumbling bitmap.
pub(crate) use crate::mumbling::tests::encode_positions as mumbling_bitmap;
use crate::scan::log_replay::CLUSTERING_PROVIDER_NAME;
use crate::schema::{ArrayType, DataType, StructField, StructType, ToSchema as _, schema_ref};
use crate::{Engine, EngineData, FileMeta, KernelError, KernelResult};

/// A valid relative AMT deletion vector, convertible to a `DeletionVectorDescriptor`.
pub(crate) fn test_dv_info() -> DeletionVectorInfo {
    DeletionVectorInfo {
        location: "dv.bin".to_string(),
        offset: 1,
        size_in_bytes: 48,
        cardinality: 6,
        key_metadata: None,
    }
}

/// A minimal-root `Data`/`Added` entry with the given path, size, and row-tracking numbers.
pub(crate) fn added_data_entry(
    path: &str,
    size: i64,
    num_records: i64,
    base_row_id: i64,
    commit_version: i64,
) -> ContentTreeNodeEntry {
    ContentTreeNodeEntry {
        content_type: DataContentType::Data,
        location: path.to_string(),
        file_format: DataFileFormat::Parquet,
        tracking: TrackingInfo {
            status: TrackingStatus::Added,
            snapshot_id: Some(1),
            modified_snapshot_id: None,
            sequence_number: Some(commit_version),
            file_sequence_number: Some(commit_version),
            first_row_id: Some(base_row_id),
            deleted_positions: None,
            replaced_positions: None,
        },
        deletion_vector: None,
        spec_id: None,
        partition: None,
        sort_order_id: None,
        record_count: num_records,
        file_size_in_bytes: size,
        content_stats: None,
        tight_stats: None,
        manifest_info: None,
        key_metadata: None,
        split_offsets: None,
        column_files: None,
        tags: None,
    }
}

/// A `DataManifest` entry referencing the leaf manifest at `location` with the given size and
/// tracking status. Its leaf holds one ADDED entry of 10 rows, the rows [`x_full_stats_value`]
/// counts.
pub(crate) fn data_manifest_entry(
    location: &str,
    size: i64,
    status: TrackingStatus,
) -> ContentTreeNodeEntry {
    multi_file_data_manifest_entry(location, size, status, 1, 10, 0, 1)
}

/// [`data_manifest_entry`] for a leaf manifest holding `added_files_count` ADDED files with
/// `added_rows_count` rows in total, whose first file starts at `first_row_id` and whose entries
/// carry `sequence_number`.
pub(crate) fn multi_file_data_manifest_entry(
    location: &str,
    size: i64,
    status: TrackingStatus,
    added_files_count: i32,
    added_rows_count: i64,
    first_row_id: i64,
    sequence_number: i64,
) -> ContentTreeNodeEntry {
    let mut entry = added_data_entry(location, size, 0, first_row_id, sequence_number);
    entry.content_type = DataContentType::DataManifest;
    entry.tracking.status = status;
    entry.manifest_info = Some(ManifestInfo {
        format_version: AMT_FORMAT_VERSION,
        added_files_count,
        added_rows_count,
        min_sequence_number: sequence_number,
        ..Default::default()
    });
    entry
}

/// The per-column stat values of one entry's `content_stats`, in the stats schema's leaf-field
/// order.
pub(crate) struct ColumnStatsValues {
    /// The column's smallest value, typed as the column, or `None` for a null bound.
    pub(crate) lower_bound: Option<Scalar>,
    /// The column's largest value, typed as the column, or `None` for a null bound.
    pub(crate) upper_bound: Option<Scalar>,
    /// The number of values in the column, including nulls.
    pub(crate) value_count: i64,
    /// The number of the column's values that are null.
    pub(crate) null_value_count: i64,
    /// The number of the column's non-null values that are NaN, for float and double columns.
    pub(crate) nan_value_count: i64,
}

/// A `content_stats` value of type `stats` whose leaf field `i` holds `columns[i]`.
///
/// # Errors
/// Returns an error if `columns` does not cover every leaf field of `stats`, or if a bound scalar
/// does not match its stat sub-field's type.
pub(crate) fn content_stats_value(
    stats: &StructType,
    columns: &[ColumnStatsValues],
) -> KernelResult<Scalar> {
    if columns.len() != stats.num_fields() {
        return Err(KernelError::generic(format!(
            "content_stats values cover {} columns but the stats schema has {} leaf fields",
            columns.len(),
            stats.num_fields()
        )));
    }
    let leaves = stats
        .fields()
        .zip(columns)
        .map(|(field, column)| {
            let DataType::Struct(leaf) = field.data_type() else {
                return Err(KernelError::generic(format!(
                    "content_stats leaf '{}' is not a struct",
                    field.name()
                )));
            };
            let sub_value = |name: &str| -> Option<Scalar> {
                match name {
                    LOWER_BOUND => column.lower_bound.clone(),
                    UPPER_BOUND => column.upper_bound.clone(),
                    VALUE_COUNT => Some(Scalar::Long(column.value_count)),
                    NULL_VALUE_COUNT => Some(Scalar::Long(column.null_value_count)),
                    NAN_VALUE_COUNT => Some(Scalar::Long(column.nan_value_count)),
                    // `total_bytes` (like any other sub-field name) exists only for leaf types the
                    // caller does not model; leave it null.
                    _ => None,
                }
            };
            let values = leaf
                .fields()
                .map(|sub_field| {
                    sub_value(sub_field.name())
                        .unwrap_or_else(|| Scalar::Null(sub_field.data_type().clone()))
                })
                .collect();
            StructData::try_new(schema_ref! { ..(leaf.fields()) }, values).map(Scalar::Struct)
        })
        .collect::<KernelResult<Vec<_>>>()?;
    Ok(Scalar::Struct(StructData::try_new(
        schema_ref! { ..(stats.fields()) },
        leaves,
    )?))
}

/// Builds a content-tree entry batch from explicit entries, with the [`ContentTreeNodeEntry`]
/// schema (no `partition` or `content_stats` columns).
pub(crate) fn entry_batch(
    engine: &dyn Engine,
    entries: &[ContentTreeNodeEntry],
) -> Box<dyn EngineData> {
    let structs: Vec<StructData> = entries.iter().cloned().map(Into::into).collect();
    struct_batch(engine, &structs)
}

/// Builds a content-tree entry batch from already-encoded entry rows, so tests can inject
/// on-disk values the typed [`ContentTreeNodeEntry`] cannot express.
pub(crate) fn struct_batch(engine: &dyn Engine, entries: &[StructData]) -> Box<dyn EngineData> {
    let rows: Vec<Vec<Scalar>> = entries.iter().map(|s| s.values().to_vec()).collect();
    engine
        .evaluation_handler()
        .create_many(Arc::new(ContentTreeNodeEntry::to_schema()), rows)
        .unwrap()
}

/// Returns `data` with the (possibly nested) field at `path` replaced by `value`.
pub(crate) fn with_field(data: &StructData, path: &[&str], value: Scalar) -> StructData {
    let idx = data.fields().position(|f| f.name() == path[0]).unwrap();
    let mut values = data.values().to_vec();
    values[idx] = match &path[1..] {
        [] => value,
        rest => match &values[idx] {
            Scalar::Struct(child) => Scalar::Struct(with_field(child, rest, value)),
            other => panic!("field '{}' is not a struct: {other:?}", path[0]),
        },
    };
    StructData::try_new(data.schema().clone(), values).unwrap()
}

/// Writes `entries` as a single-batch manifest parquet file at `location` and returns its
/// [`FileMeta`], whose size is the written file size. The manifest has the [`entry_batch`] schema.
pub(crate) fn write_manifest(
    engine: &dyn Engine,
    location: Url,
    entries: &[ContentTreeNodeEntry],
) -> FileMeta {
    write_batch(engine, location, entry_batch(engine, entries))
}

/// Writes `entries` like [`write_manifest`], but without the `tags` column, which writers may omit.
pub(crate) fn write_manifest_without_tags(
    engine: &dyn Engine,
    location: Url,
    entries: &[ContentTreeNodeEntry],
) -> FileMeta {
    let batch = entry_batch(engine, entries)
        .try_into_record_batch()
        .unwrap();
    let tags = batch.schema().index_of(TAGS).unwrap();
    let columns: Vec<_> = (0..batch.num_columns()).filter(|&i| i != tags).collect();
    let batch = batch.project(&columns).unwrap();
    write_batch(engine, location, Box::new(ArrowEngineData::new(batch)))
}

/// Writes `entries` like [`write_manifest`], followed by a `content_stats` column of type
/// `content_stats` holding `stats[i]` for entry `i`.
pub(crate) fn write_manifest_with_stats(
    engine: &dyn Engine,
    location: Url,
    entries: &[ContentTreeNodeEntry],
    content_stats: &StructType,
    stats: Vec<Scalar>,
) -> FileMeta {
    let data = entry_batch_with_stats(engine, entries, content_stats, stats);
    write_batch(engine, location, data)
}

/// Builds an [`entry_batch`] followed by a `content_stats` column of type `content_stats` holding
/// `stats[i]` for entry `i`.
pub(crate) fn entry_batch_with_stats(
    engine: &dyn Engine,
    entries: &[ContentTreeNodeEntry],
    content_stats: &StructType,
    stats: Vec<Scalar>,
) -> Box<dyn EngineData> {
    let column_type = ArrayType::new(content_stats.clone(), true);
    let column = ArrayData::try_new(column_type, stats).unwrap();
    let schema = ContentTreeNodeEntry::to_schema_with_content_stats(Some(content_stats.clone()));
    let field = schema.field(CONTENT_STATS_FIELD_NAME).unwrap().clone();
    entry_batch(engine, entries)
        .append_columns(Arc::new(StructType::new_unchecked([field])), vec![column])
        .unwrap()
}

/// Every `content_stats` stat of [`x_table`].
pub(crate) fn x_full_stats() -> StructType {
    stats_schema(&x_table()).unwrap()
}

/// The `content_stats` stats of [`x_table`] a read of the Delta stat `maxValues.x` needs: only
/// `x`'s upper bound.
pub(crate) fn x_upper_bound_stats() -> StructType {
    let max_values = StructType::new_unchecked([StructField::nullable("x", DataType::LONG)]);
    let delta_stats = StructType::new_unchecked([StructField::nullable(MAX_VALUES, max_values)]);
    projected_stats_schema(&x_table(), &delta_stats).unwrap()
}

/// A [`x_full_stats`] value: `x` ranges over `[1, 9]` across 10 values, none of them null.
pub(crate) fn x_full_stats_value() -> Scalar {
    x_stats(&x_full_stats(), &[1, 9, 10, 0])
}

/// A `content_stats` value of type `stats` whose single leaf holds `values`, in field order.
pub(crate) fn x_stats(stats: &StructType, values: &[i64]) -> Scalar {
    let leaf_field = stats.fields().next().unwrap();
    let DataType::Struct(leaf) = leaf_field.data_type() else {
        panic!("leaf stats must be a struct");
    };
    let leaf_values = values.iter().copied().map(Scalar::Long).collect();
    let leaf_stats = StructData::try_new(schema_ref! { ..(leaf.fields()) }, leaf_values).unwrap();
    Scalar::Struct(
        StructData::try_new(
            schema_ref! { (leaf_field) },
            vec![Scalar::Struct(leaf_stats)],
        )
        .unwrap(),
    )
}

/// Field ID the clusteringProvider tests map. Its stats struct is keyed at 30_000, so it cannot
/// collide with the `x` leaf of [`x_full_stats`].
pub(crate) const CLUSTERING_FIELD_ID: i32 = 100;

/// The `#clusteringProvider` `content_stats` field of [`CLUSTERING_FIELD_ID`].
fn clustering_field() -> StructField {
    file_metadata_stats_field(
        CLUSTERING_PROVIDER_NAME,
        CLUSTERING_FIELD_ID,
        &CLUSTERING_PROVIDER_TYPE,
    )
    .unwrap()
}

/// The `content_stats` of [`x_full_stats`] followed by the mapped `clusteringProvider` field.
pub(crate) fn content_stats_with_clustering() -> StructType {
    StructType::new_unchecked(x_full_stats().fields().cloned().chain([clustering_field()]))
}

/// The `#clusteringProvider` struct value whose `lower_bound` is `lower_bound`.
fn clustering_stats_value(lower_bound: Scalar) -> Scalar {
    let DataType::Struct(stats) = clustering_field().data_type().clone() else {
        panic!("file metadata stats must be a struct");
    };
    Scalar::Struct(StructData::try_new(Arc::new(*stats), vec![lower_bound]).unwrap())
}

/// [`x_full_stats_value`] plus the mapped `clusteringProvider` stats struct, whose `lower_bound`
/// is `lower_bound`.
pub(crate) fn content_stats_value_with_clustering(lower_bound: Scalar) -> Scalar {
    with_clustering_stats(x_full_stats_value(), lower_bound)
}

/// The [`x_full_stats`] value `x` plus the mapped `clusteringProvider` stats struct, whose
/// `lower_bound` is `lower_bound`.
pub(crate) fn with_clustering_stats(x: Scalar, lower_bound: Scalar) -> Scalar {
    let Scalar::Struct(x) = x else {
        panic!("content_stats must be a struct");
    };
    let values = x
        .values()
        .iter()
        .cloned()
        .chain([clustering_stats_value(lower_bound)])
        .collect();
    Scalar::Struct(StructData::try_new(content_stats_with_clustering().into(), values).unwrap())
}

/// A physical table schema whose only column `x` (field ID 1) is a LONG.
fn x_table() -> StructType {
    StructType::new_unchecked([field_with_id("x", DataType::LONG, true, 1)])
}

/// Writes `data` as a single-batch parquet file at `location` and returns its [`FileMeta`].
fn write_batch(engine: &dyn Engine, location: Url, data: Box<dyn EngineData>) -> FileMeta {
    let size = engine
        .parquet_handler()
        .write_parquet_file(location.clone(), Box::new(iter::once(Ok(data))))
        .unwrap();
    FileMeta {
        location,
        last_modified: 0,
        size,
    }
}

mod tests {
    use std::slice;

    use super::*;
    use crate::arrow::array::{Array as _, RecordBatch};
    use crate::arrow::compute::{cast, concat_batches};
    use crate::engine::sync::SyncEngine;
    use crate::schema::{ColumnMetadataKey, MetadataValue};

    /// Covers `tight_stats` as `Some(true)`, `Some(false)`, and `None`.
    fn manifest_entries() -> Vec<ContentTreeNodeEntry> {
        let mut tight = added_data_entry("a.parquet", 100, 10, 0, 5);
        tight.tight_stats = Some(true);
        let mut loose = added_data_entry("b.parquet", 200, 20, 10, 5);
        loose.tight_stats = Some(false);
        vec![
            tight,
            loose,
            data_manifest_entry("leaf.parquet", 300, TrackingStatus::Existing),
        ]
    }

    /// Writes [`manifest_entries`] to an in-memory store and returns the engine and file.
    fn write_test_manifest() -> (SyncEngine, FileMeta) {
        let engine = SyncEngine::in_memory();
        let location = Url::parse("memory:///metadata/manifest.parquet").unwrap();
        let file = write_manifest(&engine, location, &manifest_entries());
        (engine, file)
    }

    /// Reads `file` back with `schema`, concatenating its batches.
    fn read_back(engine: &SyncEngine, file: &FileMeta, schema: StructType) -> RecordBatch {
        let batches: Vec<_> = engine
            .parquet_handler()
            .read_parquet_files(slice::from_ref(file), Arc::new(schema), None)
            .unwrap()
            .map(|batch| batch.unwrap().try_into_record_batch().unwrap())
            .collect();
        concat_batches(&batches[0].schema(), &batches).unwrap()
    }

    /// `(field path, Parquet field id)` for every field of `schema`, descending into structs.
    fn field_ids(schema: &StructType, prefix: &str) -> Vec<(String, Option<MetadataValue>)> {
        schema
            .fields()
            .flat_map(|field| {
                let path = format!("{prefix}{}", field.name());
                let id = field
                    .get_config_value(&ColumnMetadataKey::ParquetFieldId)
                    .cloned();
                let mut ids = vec![(path.clone(), id)];
                if let DataType::Struct(child) = field.data_type() {
                    ids.extend(field_ids(child, &format!("{path}.")));
                }
                ids
            })
            .collect()
    }

    /// Renames every field of `schema`, recursing into structs, keeping each field's metadata (and
    /// so its field id).
    fn renamed(schema: &StructType) -> StructType {
        StructType::new_unchecked(schema.fields().map(|field| {
            let data_type = match field.data_type() {
                DataType::Struct(child) => DataType::from(renamed(child)),
                other => other.clone(),
            };
            StructField::new(
                format!("renamed_{}", field.name()),
                data_type,
                field.is_nullable(),
            )
            .with_metadata(field.metadata().clone())
        }))
    }

    #[test]
    fn write_manifest_round_trips_entries_with_field_ids() {
        let (engine, file) = write_test_manifest();

        let schema = ContentTreeNodeEntry::to_schema();
        let footer = engine.parquet_handler().read_parquet_footer(&file).unwrap();
        assert_eq!(field_ids(&footer.schema, ""), field_ids(&schema, ""));

        let read = read_back(&engine, &file, schema);
        let expected = entry_batch(&engine, &manifest_entries());
        assert_eq!(read, expected.try_into_record_batch().unwrap());
    }

    #[test]
    fn manifest_read_matches_columns_by_field_id() {
        let (engine, file) = write_test_manifest();

        let read = read_back(&engine, &file, renamed(&ContentTreeNodeEntry::to_schema()));
        let expected = entry_batch(&engine, &manifest_entries())
            .try_into_record_batch()
            .unwrap();
        // Compare values only: a by-id read drops nested list-element field-id metadata.
        for (actual, expected) in read.columns().iter().zip(expected.columns()) {
            assert_eq!(&cast(actual, expected.data_type()).unwrap(), expected);
        }
    }

    /// Reading with narrowed `content_stats` reads only the requested stats, by field ID.
    #[test]
    fn manifest_read_projects_requested_content_stats() {
        let engine = SyncEngine::in_memory();
        let location = Url::parse("memory:///metadata/manifest.parquet").unwrap();
        let entries = [added_data_entry("a.parquet", 1, 10, 0, 1)];
        let stats = vec![x_full_stats_value()];
        let file = write_manifest_with_stats(&engine, location, &entries, &x_full_stats(), stats);

        let read = x_upper_bound_stats();
        let schema = ContentTreeNodeEntry::to_schema_with_content_stats(Some(read.clone()));
        let batch = read_back(&engine, &file, schema.clone());
        let field = schema.field(CONTENT_STATS_FIELD_NAME).unwrap().clone();
        let expected = engine
            .evaluation_handler()
            .create_many(
                Arc::new(StructType::new_unchecked([field])),
                vec![vec![x_stats(&read, &[9])]],
            )
            .unwrap()
            .try_into_record_batch()
            .unwrap();
        assert_eq!(
            batch.column_by_name(CONTENT_STATS_FIELD_NAME).unwrap(),
            expected.column(0)
        );
    }

    #[test]
    fn manifest_read_of_missing_content_stats_is_null() {
        let (engine, file) = write_test_manifest();
        let schema =
            ContentTreeNodeEntry::to_schema_with_content_stats(Some(x_upper_bound_stats()));
        let batch = read_back(&engine, &file, schema);
        let stats = batch.column_by_name(CONTENT_STATS_FIELD_NAME).unwrap();
        assert_eq!(stats.null_count(), batch.num_rows());
    }
}

/// The non-null `<action>.path` leaf values of `batch`, as replay reads them, or none if it lacks
/// the action column.
pub(crate) fn action_paths(batch: &RecordBatch, action: &str) -> Vec<String> {
    let Some(column) = batch.column_by_name(action) else {
        return vec![];
    };
    let paths = column
        .as_struct()
        .column_by_name("path")
        .unwrap()
        .as_string::<i32>();
    paths.iter().flatten().map(str::to_string).collect()
}
