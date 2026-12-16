//! Code to handle column mapping, including modes and schema transforms
//!
//! This module provides:
//! - Read-side: Mode detection and schema validation
//! - Write-side: Schema transformation for assigning IDs and physical names
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};
use strum::{Display, EnumString};
use tracing::debug;
use uuid::Uuid;

use super::TableFeature;
use crate::actions::Protocol;
use crate::schema::{
    ArrayType, ColumnMetadataKey, ColumnName, DataType, ExistingColumnMappingAnnotations,
    MakePhysical, MapType, MetadataValue, Schema, StructField, StructType,
};
use crate::table_properties::{COLUMN_MAPPING_MODE, TableProperties};
use crate::transforms::{SchemaTransform, transform_output_type};
use crate::{KernelError, KernelResult};

/// Modes of column mapping a table can be in
///
/// `FromStr` and `TryFrom<&str>` parsing is ASCII case-insensitive, matching delta-spark, which
/// lowercases the `delta.columnMapping.mode` value before matching it, so `Name` and `NAME` both
/// parse as [`ColumnMappingMode::Name`]. Serde deserialization still expects the lowercase
/// protocol value. Display always produces the lowercase protocol value.
#[derive(Debug, Display, EnumString, Serialize, Deserialize, Copy, Clone, PartialEq, Eq)]
#[strum(serialize_all = "camelCase", ascii_case_insensitive)]
#[serde(rename_all = "camelCase")]
pub enum ColumnMappingMode {
    /// No column mapping is applied
    None,
    /// Columns are mapped by their field_id in parquet
    Id,
    /// Columns are mapped to a physical name
    Name,
}

/// Maximum legal `delta.columnMapping.id` value per the Delta protocol, which restricts the id
/// to a 32-bit non-negative integer
/// (see <https://github.com/delta-io/delta/blob/master/PROTOCOL.md#column-mapping>). Kernel
/// stores the id in `i64` end-to-end (`MetadataValue::Number` is `i64`) but enforces this bound
/// at the validation and allocation entry points so writers cannot persist out-of-range ids.
pub(crate) const MAX_COLUMN_MAPPING_ID: i64 = i32::MAX as i64;

/// Validates that a `delta.columnMapping.id` value lies in the protocol-permitted range
/// `0..=`[`MAX_COLUMN_MAPPING_ID`]. Out-of-range ids (negative or above `i32::MAX`) are rejected
/// with a single canonical message naming the offending value and the protocol bound. Callers
/// that want to add context (e.g. the offending field name or table-property name) wrap with
/// `.map_err(|e| KernelError::schema(format!("Field '{name}': {e}")))?` -- matching the kernel
/// convention used by sibling validators in `schema/validation.rs`.
pub(crate) fn validate_column_mapping_id(id: i64) -> KernelResult<()> {
    if (0..=MAX_COLUMN_MAPPING_ID).contains(&id) {
        return Ok(());
    }
    let key = ColumnMetadataKey::ColumnMappingId.as_ref();
    Err(KernelError::schema(format!(
        "Invalid column mapping id {id}: the Delta protocol restricts \
         `{key}` to a 32-bit non-negative integer (max {MAX_COLUMN_MAPPING_ID}).",
    )))
}

/// Determine the column mapping mode for a table based on the [`Protocol`] and [`TableProperties`]
pub(crate) fn column_mapping_mode(
    protocol: &Protocol,
    table_properties: &TableProperties,
) -> ColumnMappingMode {
    match (
        table_properties.column_mapping_mode,
        protocol.min_reader_version(),
    ) {
        // NOTE: The table property is optional even when the feature is supported, and is allowed
        // (but should be ignored) even when the feature is not supported. For details see
        // https://github.com/delta-io/delta/blob/master/PROTOCOL.md#column-mapping
        (Some(mode), 2) => mode,
        (Some(mode), 3) if protocol.has_table_feature(&TableFeature::ColumnMapping) => mode,
        _ => ColumnMappingMode::None,
    }
}

/// Validates `delta.columnMapping.id` and `delta.columnMapping.physicalName` annotations across
/// every field in `schema`. Aligns with delta-spark's validation logic.
///
/// When `mode` is [`ColumnMappingMode::Id`] or [`ColumnMappingMode::Name`]: each field must
/// carry both annotations, no two fields may share a `delta.columnMapping.id`, and no two
/// fields may share a *full physical column path*. Two fields may share the same leaf
/// `physicalName` if they live at different physical column paths.
///
/// When `mode` is [`ColumnMappingMode::None`]: verifies no field carries either annotation.
///
/// Examples for physical name validation:
/// Rejected (two siblings share `delta.columnMapping.physicalName="x"`):
/// ```json
/// {"type":"struct","fields":[
///   {"name":"a","type":"long","nullable":true,
///    "metadata":{"delta.columnMapping.id":1,"delta.columnMapping.physicalName":"x"}},
///   {"name":"b","type":"long","nullable":true,
///    "metadata":{"delta.columnMapping.id":2,"delta.columnMapping.physicalName":"x"}}
/// ]}
/// ```
///
/// Accepted (same `delta.columnMapping.physicalName="x"` at different physical column paths):
/// ```json
/// {"type":"struct","fields":[
///   {"name":"a","type":"long","nullable":true,
///    "metadata":{"delta.columnMapping.id":1,"delta.columnMapping.physicalName":"x"}},
///   {"name":"nested","nullable":true,
///    "metadata":{"delta.columnMapping.id":2,"delta.columnMapping.physicalName":"nested"},
///    "type":{"type":"struct","fields":[
///      {"name":"a","type":"long","nullable":true,
///       "metadata":{"delta.columnMapping.id":3,"delta.columnMapping.physicalName":"x"}}
///   ]}}
/// ]}
/// ```
pub fn validate_schema_column_mapping(
    schema: &Schema,
    mode: ColumnMappingMode,
) -> KernelResult<()> {
    MakePhysical::validate_schema_column_mapping(mode, schema)
}

/// How to treat a stale `delta.columnMapping.*` annotation found on a field while column mapping
/// is disabled ([`ColumnMappingMode::None`]).
///
/// A table can carry residual annotations while mapping is off. They are inert -- physical names
/// resolve to logical names -- so reads tolerate them (matching delta-spark, which ignores them in
/// `NoMapping` mode). CREATE / ALTER strip the annotations a write newly introduces (so kernel
/// never *originates* a table in that shape), but leave residual ones already on the table in
/// place.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StaleAnnotationPolicy {
    /// Ignore a stale annotation and resolve the field by its logical name.
    Ignore,
    /// Reject a stale annotation with a schema error.
    Reject,
}

/// Validates a field's column mapping annotations and extracts the physical name and column
/// mapping id. If `seen_ids` is provided, also checks that this field's
/// `delta.columnMapping.id` is globally unique. If `current_field_siblings` is provided, also
/// checks that this field's `delta.columnMapping.physicalName` is unique among its siblings.
///
/// Metadata columns are not subject to column mapping and must not carry column mapping
/// annotations. Returns the logical field name and `None` for such fields.
///
/// When column mapping is enabled (`Id` or `Name`), the field must have a
/// `delta.columnMapping.physicalName` (string) and `delta.columnMapping.id` (number) annotation.
/// Returns the physical name and `Some(id)`.
///
/// When disabled (`None`), a stale annotation is handled per `stale_policy`:
/// [`StaleAnnotationPolicy::Ignore`] resolves the field by its logical name (returning the logical
/// name and `None`), while [`StaleAnnotationPolicy::Reject`] errors. Either way, in `None` mode no
/// dedup is performed (the returned "physical name" is just the logical field name and is only
/// schema-unique within its parent struct, not globally).
///
/// # Parameters
///
/// - `field`: The field to validate.
/// - `mode`: Column mapping mode.
/// - `stale_policy`: In `None` mode, whether to ignore or reject a stale `delta.columnMapping.*`
///   annotation. Unused when mapping is enabled.
/// - `parent_field_logical_path`: The field's parent path, used to render full paths in error
///   messages (e.g. parent `&["a", "b"]` and field `c` renders as `a.b.c`).
/// - `seen_ids`: Global map of `delta.columnMapping.id` -> first claimer logical name. `None` skips
///   the ID-dedup check.
/// - `current_field_siblings`: Map of `delta.columnMapping.physicalName` -> first claimer logical
///   name *for the current field's siblings only*. `None` skips the sibling-dedup check.
///
/// # Errors
///
/// - The field is a metadata column carrying any CM annotation.
/// - CM is enabled but `delta.columnMapping.physicalName` is missing or non-string.
/// - CM is enabled but `delta.columnMapping.id` is missing or non-numeric.
/// - CM is disabled, `stale_policy` is [`StaleAnnotationPolicy::Reject`], and either annotation is
///   present.
/// - `seen_ids` is provided and the current field's `delta.columnMapping.id` is already in the map.
///   Example rejection (two fields share `delta.columnMapping.id=1`):
///
///   ```json
///   {"type":"struct","fields":[
///     {"name":"a","type":"long","nullable":true,
///      "metadata":{"delta.columnMapping.id":1,"delta.columnMapping.physicalName":"col-a"}},
///     {"name":"b","type":"long","nullable":true,
///      "metadata":{"delta.columnMapping.id":1,"delta.columnMapping.physicalName":"col-b"}}
///   ]}
///   ```
/// - `seen_ids` is provided, the field is a `file`, and one of the six ids reserved after its own
///   id for its sub-fields (`id + 1` through `id + 6`) is already claimed by another field, or is
///   claimed by a field visited later. The check fires on whichever of the two is visited second.
///   An id above the protocol's 32-bit maximum is rejected too.
/// - `current_field_siblings` is provided and the current field's
///   `delta.columnMapping.physicalName` is already claimed by a sibling. Example rejection (two
///   siblings share `delta.columnMapping.physicalName="x"`):
///
///   ```json
///   {"type":"struct","fields":[
///     {"name":"a","type":"long","nullable":true,
///      "metadata":{"delta.columnMapping.id":1,"delta.columnMapping.physicalName":"x"}},
///     {"name":"b","type":"long","nullable":true,
///      "metadata":{"delta.columnMapping.id":2,"delta.columnMapping.physicalName":"x"}}
///   ]}
///   ```
pub(crate) fn validate_and_extract_column_mapping_annotations<'a>(
    field: &'a StructField,
    mode: ColumnMappingMode,
    stale_policy: StaleAnnotationPolicy,
    parent_field_logical_path: &[&'a str],
    seen_ids: Option<&mut HashMap<i64, &'a str>>,
    current_field_siblings: Option<&mut HashMap<&'a str, &'a str>>,
) -> KernelResult<(&'a str, Option<i64>)> {
    let logical_field_path = || {
        ColumnName::new(
            parent_field_logical_path
                .iter()
                .copied()
                .chain([field.name().as_str()]),
        )
    };
    let physical_name_meta = field
        .metadata
        .get(ColumnMetadataKey::ColumnMappingPhysicalName.as_ref());
    let id_meta = field
        .metadata
        .get(ColumnMetadataKey::ColumnMappingId.as_ref());

    if field.is_metadata_column() {
        if physical_name_meta.is_some() || id_meta.is_some() {
            return Err(KernelError::internal_error(format!(
                "Metadata column '{}' must not have column mapping annotations",
                field.name()
            )));
        }
        return Ok((field.name(), None));
    }

    let annotation = ColumnMetadataKey::ColumnMappingPhysicalName.as_ref();
    let physical_name = match (mode, physical_name_meta) {
        (ColumnMappingMode::None, None) => field.name(),
        (ColumnMappingMode::Name | ColumnMappingMode::Id, Some(MetadataValue::String(s))) => s,
        (ColumnMappingMode::Name | ColumnMappingMode::Id, Some(_)) => {
            return Err(KernelError::schema(format!(
                "The {annotation} annotation on field '{}' must be a string",
                logical_field_path(),
            )));
        }
        (ColumnMappingMode::Name | ColumnMappingMode::Id, None) => {
            return Err(KernelError::schema(format!(
                "Column mapping is enabled but field '{}' lacks the {annotation} annotation",
                logical_field_path(),
            )));
        }
        (ColumnMappingMode::None, Some(_)) => match stale_policy {
            StaleAnnotationPolicy::Ignore => field.name(),
            StaleAnnotationPolicy::Reject => {
                return Err(KernelError::schema(format!(
                    "Column mapping is not enabled but field '{}' is annotated with {annotation}",
                    logical_field_path(),
                )));
            }
        },
    };

    let annotation = ColumnMetadataKey::ColumnMappingId.as_ref();
    let id = match (mode, id_meta) {
        (ColumnMappingMode::None, None) => None,
        (ColumnMappingMode::Name | ColumnMappingMode::Id, Some(MetadataValue::Number(n))) => {
            Some(*n)
        }
        (ColumnMappingMode::Name | ColumnMappingMode::Id, Some(_)) => {
            return Err(KernelError::schema(format!(
                "The {annotation} annotation on field '{}' must be a number",
                logical_field_path(),
            )));
        }
        (ColumnMappingMode::Name | ColumnMappingMode::Id, None) => {
            return Err(KernelError::schema(format!(
                "Column mapping is enabled but field '{}' lacks the {annotation} annotation",
                logical_field_path(),
            )));
        }
        (ColumnMappingMode::None, Some(_)) => match stale_policy {
            StaleAnnotationPolicy::Ignore => None,
            StaleAnnotationPolicy::Reject => {
                return Err(KernelError::schema(format!(
                    "Column mapping is not enabled but field '{}' is annotated with {annotation}",
                    logical_field_path(),
                )));
            }
        },
    };

    // CM-disabled mode synthesizes `physical_name = field.name()`, which only has to be unique
    // within its parent struct, not globally -- so dedup is gated on CM being enabled. ID dedup
    // additionally requires `Some(id)` because `id` is `None` outside CM-enabled mode.
    if mode != ColumnMappingMode::None {
        if let (Some(id), Some(seen_ids)) = (id, seen_ids) {
            seen_ids.insert(id, field.name()).map_or(Ok(()), |prev| {
                Err(KernelError::schema(format!(
                    "Duplicate column mapping ID {id} assigned to both '{prev}' and '{}'",
                    field.name()
                )))
            })?;
            // A `file` column also reserves the ids of its implicit sub-fields, so no other column
            // may claim them.
            if matches!(field.data_type(), DataType::File(_)) {
                for offset in 1..=FILE_SUBFIELD_ID_COUNT {
                    let reserved = id
                        .checked_add(offset)
                        .filter(|reserved| *reserved <= MAX_COLUMN_MAPPING_ID)
                        .ok_or_else(|| {
                            KernelError::schema(format!(
                                "The sub-field ids of `file` column '{}' (column mapping id {id}) \
                                 exceed the Delta protocol's 32-bit non-negative maximum \
                                 ({MAX_COLUMN_MAPPING_ID})",
                                field.name()
                            ))
                        })?;
                    seen_ids
                        .insert(reserved, field.name())
                        .map_or(Ok(()), |prev| {
                            Err(KernelError::schema(format!(
                                "Duplicate column mapping ID {reserved} reserved for a sub-field \
                                 of `file` column '{}' and assigned to '{prev}'",
                                field.name()
                            )))
                        })?;
                }
            }
        }
        // Dedup `physicalName` among siblings. Two distinct columns with the same full
        // physical path must diverge at some ancestor struct, where two siblings share
        // the same `physicalName`.
        if let Some(siblings) = current_field_siblings {
            siblings
                .insert(physical_name.as_str(), field.name().as_str())
                .map_or(Ok(()), |prev| {
                    Err(KernelError::schema(format!(
                        "Duplicate `delta.columnMapping.physicalName` '{physical_name}' \
                         assigned to both '{}' and '{}'",
                        ColumnName::new(parent_field_logical_path.iter().copied().chain([prev])),
                        logical_field_path(),
                    )))
                })?;
        }
    }

    Ok((physical_name, id))
}

// ============================================================================
// Write-side column mapping functions
// ============================================================================

/// Get the column mapping mode from a table properties map.
///
/// This is used during table creation when we have raw properties from the builder,
/// not yet converted to [`TableProperties`].
///
/// Returns `ColumnMappingMode::None` if the property is not set.
pub(crate) fn get_column_mapping_mode_from_properties(
    properties: &HashMap<String, String>,
) -> KernelResult<ColumnMappingMode> {
    match properties.get(COLUMN_MAPPING_MODE) {
        Some(mode_str) => mode_str.parse::<ColumnMappingMode>().map_err(|_| {
            KernelError::generic(format!(
                "Invalid column mapping mode '{mode_str}'. Must be one of: none, name, id"
            ))
        }),
        None => Ok(ColumnMappingMode::None),
    }
}

/// Assigns column mapping metadata (id and physicalName) to all fields in a schema,
/// matching delta-spark's `DeltaColumnMapping.assignColumnIdAndPhysicalName` semantics.
///
/// This function recursively processes all fields in the schema, including nested structs,
/// arrays, and maps. For each field:
/// - If both `delta.columnMapping.id` and `delta.columnMapping.physicalName` are present, they are
///   preserved verbatim and `max_id` is advanced past the preserved id.
/// - If only `id` is present, `physicalName` is filled in as `col-<uuid>` and the id is preserved.
/// - If only `physicalName` is present, a new `id` is allocated as `*max_id + 1`.
/// - If neither is present, both are assigned.
///
/// Wrong-typed annotations (`id` not a number, `physicalName` not a string), an empty
/// `physicalName`, and a negative `id` error out. The latter two are stricter than
/// delta-spark: an empty physical name fails PROTOCOL.md's "globally unique identifier"
/// requirement and would break Parquet column resolution, and a negative id is rejected so
/// `(*max_id).max(n)` cannot silently no-op below the allocator's seed.
///
/// Supplied `delta.columnMapping.nested.ids` entries are kept. Each key must be an
/// `element`, `key`, or `value` path of the field's type, and each ID must be a 32-bit
/// non-negative integer that no other field or nested ID uses. `parquet.field.nested.ids` is
/// rejected.
///
/// When `assign_nested_field_ids` is `true`, after the per-field flat assignment this function
/// also allocates fresh parquet field ids for the synthetic `Array.element`,
/// `Map.key`, and `Map.value` slots that have no supplied ID, and stores them under
/// `delta.columnMapping.nested.ids` on the nearest ancestor `StructField`. Allocating these
/// nested ids is a hard requirement for IcebergCompatV2/3.
///
/// Callers should seed `max_id` from [`find_max_column_id_in_schema`] so newly assigned
/// IDs do not collide with preserved ones. Duplicate preserved IDs are detected by
/// [`crate::schema::StructType::make_physical`], which runs from
/// `TableConfiguration::try_new[_with_schema]` after assignment.
///
/// # Arguments
///
/// * `schema` - The schema to transform.
/// * `max_id` - Tracks the highest column ID. Read and updated in place. Should be seeded from
///   [`find_max_column_id_in_schema`] (or `0` for a brand-new table with no preserved IDs anywhere)
///   so newly assigned IDs cannot collide with preserved ones.
/// * `assign_nested_field_ids` - When `true`, also allocates IDs for synthetic `Array.element` and
///   `Map.key`/`Map.value` fields, stores them in `delta.columnMapping.nested.ids`, and includes
///   them in `max_id`. Assigning IDs to these nested fields is a hard requirement for
///   IcebergCompatV2/3.
///
/// # Returns
///
/// A new schema with column mapping metadata present on every field.
///
/// # Example
///
/// Given a top-level field `m: map<list<int>, int>` with no pre-existing annotations, after
/// calling with `assign_nested_field_ids = true` the field gets (`<pname>` is the assigned
/// UUID-based physical name):
///
/// ```json
/// {
///   "delta.columnMapping.id": 1,
///   "delta.columnMapping.physicalName": "<pname>",
///   "delta.columnMapping.nested.ids": {
///     "<pname>.key":         2,
///     "<pname>.key.element": 3,
///     "<pname>.value":       4
///   }
/// }
/// ```
///
/// `max_id` ends at `4`. With `assign_nested_field_ids = false` the same field gets only the
/// flat CM metadata and `max_id` ends at `1`:
///
/// ```json
/// {
///   "delta.columnMapping.id": 1,
///   "delta.columnMapping.physicalName": "<pname>"
/// }
/// ```
#[delta_kernel_derive::internal_api]
pub(crate) fn assign_column_mapping_metadata(
    schema: &StructType,
    max_id: &mut i64,
    assign_nested_field_ids: bool,
) -> KernelResult<StructType> {
    // Assign CM id + physical name to every StructField (top-level and nested).
    // `delta.columnMapping.nested.ids` is assigned later separately, this is to
    // align with delta-spark's behavior.
    let with_flat_cm_info = assign_flat_cm_info(schema, max_id)?;
    // Then keep the supplied `delta.columnMapping.nested.ids` and, if asked, assign the missing
    // ones.
    let assigned = assign_nested_cm_ids(&with_flat_cm_info, max_id, assign_nested_field_ids)?;
    ensure_unique_nested_ids(&assigned)?;
    Ok(assigned)
}

fn assign_flat_cm_info(schema: &StructType, max_id: &mut i64) -> KernelResult<StructType> {
    let new_fields: Vec<StructField> = schema
        .fields()
        .map(|field| try_assign_flat_column_mapping_info(field, max_id))
        .collect::<KernelResult<Vec<_>>>()?;
    StructType::try_new(new_fields)
}

/// Rejects a schema in which a nested ID equals a field ID or another nested ID.
fn ensure_unique_nested_ids(schema: &StructType) -> KernelResult<()> {
    fn collect(
        data_type: &DataType,
        field_ids: &mut HashSet<i64>,
        nested: &mut Vec<(String, i64)>,
    ) -> KernelResult<()> {
        match data_type {
            DataType::Struct(inner) => {
                for field in inner.fields() {
                    field_ids.extend(field.column_mapping_id());
                    for (key, id) in nested_column_mapping_ids(field)?.into_iter().flatten() {
                        nested.extend(id.as_i64().map(|id| (key.clone(), id)));
                    }
                    collect(field.data_type(), field_ids, nested)?;
                }
                Ok(())
            }
            DataType::Array(array) => collect(array.element_type(), field_ids, nested),
            DataType::Map(map) => {
                collect(map.key_type(), field_ids, nested)?;
                collect(map.value_type(), field_ids, nested)
            }
            _ => Ok(()),
        }
    }
    let mut field_ids = HashSet::new();
    let mut nested = Vec::new();
    collect(&DataType::from(schema.clone()), &mut field_ids, &mut nested)?;
    let mut seen = HashSet::new();
    for (key, id) in nested {
        if field_ids.contains(&id) || !seen.insert(id) {
            return Err(KernelError::schema(format!(
                "Nested ID {id} for `{key}` is used more than once in the schema"
            )));
        }
    }
    Ok(())
}

/// JSON object holding [`ColumnMetadataKey::ColumnMappingNestedIds`] entries for an Array/Map
/// field.
type NestedFieldIds = serde_json::Map<String, serde_json::Value>;

/// The number of field ids a `file` column reserves after its own id, one per sub-field (`uri` =
/// +1, `offset` = +2, `size` = +3, `content_type` = +4, `checksum` = +5, `inline` = +6). The
/// offsets match the Iceberg `FILE` type. The sub-fields are implicit (they are not schema
/// fields), so their ids are reserved rather than stored.
pub(crate) const FILE_SUBFIELD_ID_COUNT: i64 = 6;

/// If `data_type` is a `file`, advances `max_id` past the ids reserved for its sub-fields, given
/// that the `file` itself has id `id`. A no-op for every other type.
fn reserve_file_subfield_ids(data_type: &DataType, id: i64, max_id: &mut i64) -> KernelResult<()> {
    if !matches!(data_type, DataType::File(_)) {
        return Ok(());
    }
    let last = id
        .checked_add(FILE_SUBFIELD_ID_COUNT)
        .filter(|last| *last <= MAX_COLUMN_MAPPING_ID)
        .ok_or_else(|| {
            KernelError::generic(format!(
                "Cannot reserve the sub-field ids of a `file` column with column mapping id {id}: \
                 they would exceed the Delta protocol's 32-bit non-negative maximum \
                 ({MAX_COLUMN_MAPPING_ID})."
            ))
        })?;
    *max_id = (*max_id).max(last);
    Ok(())
}

/// Collects the paths (`<path>.element`, `<path>.key`, `<path>.value`, as used by
/// `delta.columnMapping.nested.ids`) of the array/map slots in `data_type` that hold a `file`.
fn collect_file_slot_paths(data_type: &DataType, path: &str, out: &mut Vec<String>) {
    let visit = |slot: &DataType, slot_path: String, out: &mut Vec<String>| {
        if matches!(slot, DataType::File(_)) {
            out.push(slot_path.clone());
        }
        collect_file_slot_paths(slot, &slot_path, out);
    };
    match data_type {
        DataType::Array(array_type) => {
            visit(array_type.element_type(), format!("{path}.element"), out)
        }
        DataType::Map(map_type) => {
            visit(map_type.key_type(), format!("{path}.key"), out);
            visit(map_type.value_type(), format!("{path}.value"), out);
        }
        // Struct fields carry their own ids; primitives, variants and files have no slots.
        _ => {}
    }
}

/// Advances `max_id` by one and returns the new value, surfacing `i64` overflow as an error.
///
/// `assign_column_mapping_metadata` allocates fresh column-mapping IDs as `max_id + 1`. A
/// connector that preserves an `id` near `i64::MAX` and then asks kernel to allocate a fresh
/// sibling would silently wrap to `i64::MIN` without this guard, producing a negative id that
/// would then trip the negative-id check on the next round-trip.
///
/// In practice this should be unreachable: the Delta protocol restricts `columnMapping.id` to a
/// 32-bit non-negative integer (`i32::MAX` ~ 2.1B), so anything near `i64::MAX` (~ 9.2
/// quintillion) is over four billion times the protocol-permitted maximum and points at a bug
/// in the connector's id allocator rather than legitimate id exhaustion. The error message
/// reflects that diagnosis.
fn next_column_mapping_id(max_id: &mut i64) -> KernelResult<i64> {
    let next = max_id.checked_add(1).ok_or_else(|| {
        KernelError::generic(format!(
            "Cannot allocate column mapping id: `max_id + 1` overflows `i64` \
             (max_id={current}). The Delta protocol caps `delta.columnMapping.id` at a \
             32-bit non-negative integer; fix the upstream id allocator producing \
             out-of-range preserved ids.",
            current = *max_id,
        ))
    })?;
    if next > MAX_COLUMN_MAPPING_ID {
        return Err(KernelError::generic(format!(
            "Cannot allocate column mapping id {next}: exceeds the Delta protocol's 32-bit \
             non-negative maximum ({MAX_COLUMN_MAPPING_ID}). A preserved \
             `delta.columnMapping.id` is at the protocol cap; lower the largest preserved \
             id so kernel can allocate a sibling within range.",
        )));
    }
    *max_id = next;
    Ok(next)
}

/// Assigns flat column mapping metadata (id and physical name) to a single field, recursively
/// processing nested types. Implements the 3-way preserve/fill/assign behavior described on
/// [`assign_column_mapping_metadata`], matching delta-spark. The returned field always has both
/// `delta.columnMapping.id` and `delta.columnMapping.physicalName` present.
///
/// `delta.columnMapping.nested.ids` is not assigned here; the separate nested-ids pass run by
/// [`assign_column_mapping_metadata`] handles that.
///
/// `max_id` is advanced as follows:
/// - When a `delta.columnMapping.id` is preserved, `*max_id = max(*max_id, preserved_id)`.
/// - When a new id is allocated, `*max_id` is incremented via [`next_column_mapping_id`] (which
///   uses `checked_add`) and the new id is the post-increment value.
///
/// # Errors
///
/// - Field carries a pre-existing `delta.columnMapping.nested.ids` or `parquet.field.nested.ids`
///   annotation (those payloads are kernel-managed).
/// - A pre-existing `delta.columnMapping.id` annotation is wrong-typed or negative.
/// - A pre-existing `delta.columnMapping.physicalName` annotation is wrong-typed or empty.
/// - Allocating a fresh id would overflow `i64`.
pub(crate) fn try_assign_flat_column_mapping_info(
    field: &StructField,
    max_id: &mut i64,
) -> KernelResult<StructField> {
    let key = ColumnMetadataKey::ParquetFieldNestedIds;
    if field.get_config_value(&key).is_some() {
        return Err(KernelError::generic(format!(
            "Field '{}' has deprecated `{}` metadata; use `{}` instead.",
            field.name,
            key.as_ref(),
            ColumnMetadataKey::ColumnMappingNestedIds.as_ref(),
        )));
    }

    let ExistingColumnMappingAnnotations { id, physical_name } =
        field.validate_and_extract_existing_column_mapping_annotations()?;

    let mut new_field = field.clone();

    match (id, physical_name) {
        // Both present: preserve verbatim and advance `max_id` past the preserved id.
        (Some(preserved_id), Some(_)) => {
            *max_id = (*max_id).max(preserved_id);
        }
        // Only `id` present: preserve id, fill in physical name.
        (Some(preserved_id), None) => {
            *max_id = (*max_id).max(preserved_id);
            new_field.metadata.insert(
                ColumnMetadataKey::ColumnMappingPhysicalName.as_ref().into(),
                MetadataValue::String(format!("col-{}", Uuid::new_v4())),
            );
        }
        // Only `physicalName` present: preserve name, allocate id.
        (None, Some(_)) => {
            let new_id = next_column_mapping_id(max_id)?;
            new_field.metadata.insert(
                ColumnMetadataKey::ColumnMappingId.as_ref().into(),
                MetadataValue::Number(new_id),
            );
        }
        // Neither present: assign both.
        (None, None) => {
            let new_id = next_column_mapping_id(max_id)?;
            new_field.metadata.insert(
                ColumnMetadataKey::ColumnMappingId.as_ref().into(),
                MetadataValue::Number(new_id),
            );
            new_field.metadata.insert(
                ColumnMetadataKey::ColumnMappingPhysicalName.as_ref().into(),
                MetadataValue::String(format!("col-{}", Uuid::new_v4())),
            );
        }
    }

    // A `file` column reserves the ids of its sub-fields right after its own id.
    if let Some(id) = new_field.column_mapping_id() {
        reserve_file_subfield_ids(&field.data_type, id, max_id)?;
    }

    // Recursively process nested types (struct/array/map descend; primitive/variant pass through).
    new_field.data_type = flat_cm_info_for_nested_data_type(&field.data_type, max_id)?;

    Ok(new_field)
}

/// Process nested data types to assign flat column mapping metadata to any nested struct fields.
fn flat_cm_info_for_nested_data_type(
    data_type: &DataType,
    max_id: &mut i64,
) -> KernelResult<DataType> {
    match data_type {
        DataType::Struct(inner) => Ok(DataType::from(assign_flat_cm_info(inner, max_id)?)),
        DataType::Array(array_type) => {
            let new_element_type =
                flat_cm_info_for_nested_data_type(array_type.element_type(), max_id)?;
            Ok(DataType::from(ArrayType::new(
                new_element_type,
                array_type.contains_null(),
            )))
        }
        DataType::Map(map_type) => {
            let new_key_type = flat_cm_info_for_nested_data_type(map_type.key_type(), max_id)?;
            let new_value_type = flat_cm_info_for_nested_data_type(map_type.value_type(), max_id)?;
            Ok(DataType::from(MapType::new(
                new_key_type,
                new_value_type,
                map_type.value_contains_null(),
            )))
        }
        // Primitive, Variant, and File types don't contain nested struct fields - return as-is
        // TODO(#3608): validate IDs in delta.columnMapping.nested.ids, including collisions
        // with reserved FILE sub-field IDs and the 32-bit ID limit.
        DataType::Primitive(_) | DataType::Variant(_) | DataType::File(_) => Ok(data_type.clone()),
        #[cfg(feature = "udt-in-dev")]
        DataType::UserDefined(_) => Ok(data_type.clone()),
    }
}

/// Walks `schema` (already carrying CM id + physical name on every StructField) and populates
/// `delta.columnMapping.nested.ids` on Array/Map fields.
///
/// `delta.columnMapping.nested.ids` is a JSON object on a StructField that records the parquet
/// field ids for the synthetic Array `element` and Map `key`/`value` slots inside that field's
/// subtree. Keys are dotted paths anchored at the field's physical name; values are parquet field
/// ids.
///
/// Example for `m: Map<List<int>, int>` with physical name `<phys>`:
///
/// ```json
/// {
///   "<phys>.key":         2,
///   "<phys>.key.element": 3,
///   "<phys>.value":       4
/// }
/// ```
fn assign_nested_cm_ids(
    schema: &StructType,
    max_id: &mut i64,
    assign_missing: bool,
) -> KernelResult<StructType> {
    /// Keeps the supplied ID for the slot at `key`, or assigns a new one if `assign_missing`.
    fn slot_id(
        key: String,
        slot_type: &DataType,
        supplied: &NestedFieldIds,
        assign_missing: bool,
        max_id: &mut i64,
        nested_ids: &mut NestedFieldIds,
    ) -> KernelResult<String> {
        let id = match supplied.get(&key).and_then(|id| id.as_i64()) {
            Some(id) => {
                validate_column_mapping_id(id)
                    .map_err(|e| KernelError::schema(format!("Nested ID for `{key}`: {e}")))?;
                *max_id = (*max_id).max(id);
                id
            }
            None if assign_missing => next_column_mapping_id(max_id)?,
            None => return Ok(key),
        };
        nested_ids.insert(key.clone(), serde_json::Value::from(id));
        reserve_file_subfield_ids(slot_type, id, max_id)?;
        Ok(key)
    }

    fn walk(
        data_type: &DataType,
        max_id: &mut i64,
        path: &str,
        supplied: &NestedFieldIds,
        assign_missing: bool,
        nested_ids: &mut NestedFieldIds,
    ) -> KernelResult<DataType> {
        match data_type {
            DataType::Struct(inner) => Ok(DataType::from(assign_nested_cm_ids(
                inner,
                max_id,
                assign_missing,
            )?)),
            DataType::Array(array_type) => {
                let element = array_type.element_type();
                let path = format!("{path}.element");
                let path = slot_id(path, element, supplied, assign_missing, max_id, nested_ids)?;
                let new_element =
                    walk(element, max_id, &path, supplied, assign_missing, nested_ids)?;
                Ok(DataType::from(ArrayType::new(
                    new_element,
                    array_type.contains_null(),
                )))
            }
            DataType::Map(map_type) => {
                let (key, value) = (map_type.key_type(), map_type.value_type());
                let key_path = format!("{path}.key");
                let key_path =
                    slot_id(key_path, key, supplied, assign_missing, max_id, nested_ids)?;
                let new_key = walk(key, max_id, &key_path, supplied, assign_missing, nested_ids)?;
                let value_path = format!("{path}.value");
                let value_path = slot_id(
                    value_path,
                    value,
                    supplied,
                    assign_missing,
                    max_id,
                    nested_ids,
                )?;
                let new_value = walk(
                    value,
                    max_id,
                    &value_path,
                    supplied,
                    assign_missing,
                    nested_ids,
                )?;
                Ok(DataType::from(MapType::new(
                    new_key,
                    new_value,
                    map_type.value_contains_null(),
                )))
            }
            DataType::Primitive(_) | DataType::Variant(_) | DataType::File(_) => {
                Ok(data_type.clone())
            }
            #[cfg(feature = "udt-in-dev")]
            DataType::UserDefined(_) => Ok(data_type.clone()),
        }
    }

    let new_fields: Vec<StructField> = schema
        .fields()
        .map(|field| {
            let physical = expect_physical_name(field)?;
            let supplied = nested_column_mapping_ids(field)?
                .cloned()
                .unwrap_or_default();
            let mut slots = Vec::new();
            nested_id_slots(&physical, field.data_type(), &mut slots);
            if let Some(key) = supplied
                .keys()
                .find(|key| !slots.iter().any(|(slot, _)| slot == *key))
            {
                let expected: Vec<_> = slots.iter().map(|(slot, _)| slot.as_str()).collect();
                return Err(KernelError::schema(format!(
                    "Field '{}' has the `{}` key `{key}`, which does not match its type. \
                     The possible keys are [{}]",
                    field.name(),
                    ColumnMetadataKey::ColumnMappingNestedIds.as_ref(),
                    expected.join(", ")
                )));
            }
            let mut nested_ids = NestedFieldIds::new();
            let new_dt = walk(
                &field.data_type,
                max_id,
                &physical,
                &supplied,
                assign_missing,
                &mut nested_ids,
            )?;
            let mut new_field = field.clone();
            new_field.data_type = new_dt;
            if !nested_ids.is_empty() {
                insert_nested_field_ids_metadata(&mut new_field, nested_ids);
            }
            Ok(new_field)
        })
        .collect::<KernelResult<Vec<_>>>()?;
    StructType::try_new(new_fields)
}

/// Returns `field` with `delta.columnMapping.nested.ids` set on each array or map field in its
/// subtree. Supplied nested IDs are kept, and each must be a 32-bit non-negative integer at an
/// `element`, `key`, or `value` path of the field's type. If `assign_missing` is `true`, a slot
/// without a supplied ID gets a new ID after `max_id`. `max_id` advances past all of the nested
/// IDs. Each struct field in the subtree must have a physical name.
pub(crate) fn assign_nested_column_mapping_ids(
    field: &StructField,
    max_id: &mut i64,
    assign_missing: bool,
) -> KernelResult<StructField> {
    let schema = assign_nested_cm_ids(
        &StructType::try_new([field.clone()])?,
        max_id,
        assign_missing,
    )?;
    schema.fields().next().cloned().ok_or_else(|| {
        KernelError::internal_error(format!(
            "Nested ID assignment removed field '{}'",
            field.name()
        ))
    })
}

/// Adds the nested-ID key and the type of each array element, map key, and map value in
/// `data_type` to `out`, down to the next struct. `prefix` is the physical name of the field.
pub(crate) fn nested_id_slots<'t>(
    prefix: &str,
    data_type: &'t DataType,
    out: &mut Vec<(String, &'t DataType)>,
) {
    let slots = match data_type {
        DataType::Array(array) => vec![("element", array.element_type())],
        DataType::Map(map) => vec![("key", map.key_type()), ("value", map.value_type())],
        _ => return,
    };
    for (slot, slot_type) in slots {
        let key = format!("{prefix}.{slot}");
        nested_id_slots(&key, slot_type, out);
        out.push((key, slot_type));
    }
}

/// Returns the `delta.columnMapping.nested.ids` annotation of `field`, if it has one. Rejects an
/// annotation that is not an object of integer IDs.
pub(crate) fn nested_column_mapping_ids(
    field: &StructField,
) -> KernelResult<Option<&serde_json::Map<String, serde_json::Value>>> {
    let key = ColumnMetadataKey::ColumnMappingNestedIds;
    let Some(value) = field.get_config_value(&key) else {
        return Ok(None);
    };
    let invalid = || {
        KernelError::schema(format!(
            "Field '{}' has an invalid `{}` annotation: {value}",
            field.name(),
            key.as_ref()
        ))
    };
    let MetadataValue::Other(serde_json::Value::Object(entries)) = value else {
        return Err(invalid());
    };
    if !entries.values().all(|id| id.as_i64().is_some()) {
        return Err(invalid());
    }
    Ok(Some(entries))
}

// Get the physical name for a field. Error if the field is missing the physical name annotation.
fn expect_physical_name(field: &StructField) -> KernelResult<String> {
    match field
        .metadata
        .get(ColumnMetadataKey::ColumnMappingPhysicalName.as_ref())
    {
        Some(MetadataValue::String(s)) => Ok(s.clone()),
        _ => Err(KernelError::internal_error(format!(
            "Expect field '{}' to have a physical name annotation",
            field.name,
        ))),
    }
}

/// Sets the collected nested ids on `field` under the `delta.columnMapping.nested.ids` key.
fn insert_nested_field_ids_metadata(field: &mut StructField, ids: NestedFieldIds) {
    field.metadata.insert(
        ColumnMetadataKey::ColumnMappingNestedIds.as_ref().into(),
        MetadataValue::Other(serde_json::Value::Object(ids)),
    );
}

/// Returns the largest column mapping id found anywhere in `schema`. This includes both
/// per-field `delta.columnMapping.id` annotations and the nested ids in
/// `delta.columnMapping.nested.ids` metadata.
#[delta_kernel_derive::internal_api]
pub(crate) fn find_max_column_id_in_schema(schema: &StructType) -> Option<i64> {
    let mut visitor = MaxColumnId(None);
    visitor.transform_struct(schema);
    visitor.0
}

/// Visitor that walks a schema and records the largest column mapping id seen on any field,
/// counting both `delta.columnMapping.id` (per-field) and the integer values inside any
/// `delta.columnMapping.nested.ids` JSON map (for element/key/value of Array/Map).
struct MaxColumnId(Option<i64>);

impl MaxColumnId {
    fn observe(&mut self, n: i64) {
        self.0 = Some(self.0.map_or(n, |prev| prev.max(n)));
    }
}

impl<'a> SchemaTransform<'a> for MaxColumnId {
    transform_output_type!(|'a, T| ());

    fn transform_struct_field(&mut self, field: &'a StructField) {
        if let Some(n) = field.column_mapping_id() {
            self.observe(n);
            if matches!(field.data_type, DataType::File(_)) {
                self.observe(n.saturating_add(FILE_SUBFIELD_ID_COUNT));
            }
        }
        // `delta.columnMapping.nested.ids` is a JSON object set on Array/Map fields. Shape: {
        // "<phys>.key": <id>, "<phys>.value": <id>, "<phys>.key.element": <id>, ... }
        // (string paths -> nested column-mapping ids). See the definition of
        // `ColumnMetadataKey::ColumnMappingNestedIds` for more details.
        if let Some(MetadataValue::Other(serde_json::Value::Object(obj))) = field
            .metadata()
            .get(ColumnMetadataKey::ColumnMappingNestedIds.as_ref())
        {
            for v in obj.values() {
                if let Some(n) = v.as_i64() {
                    self.observe(n);
                }
            }
            // A `file` held in an Array/Map slot reserves the ids after the slot's id.
            if let Some(MetadataValue::String(physical_name)) = field
                .metadata()
                .get(ColumnMetadataKey::ColumnMappingPhysicalName.as_ref())
            {
                let mut file_slots = Vec::new();
                collect_file_slot_paths(&field.data_type, physical_name, &mut file_slots);
                for path in file_slots {
                    if let Some(n) = obj.get(&path).and_then(|v| v.as_i64()) {
                        self.observe(n.saturating_add(FILE_SUBFIELD_ID_COUNT));
                    }
                }
            }
        }
        // Recurse into the field's data type so we also visit nested struct/array/map members.
        self.recurse_into_struct_field(field)
    }
}

/// The field-metadata keys that are meaningful only when column mapping is enabled. The detector
/// [`schema_has_column_mapping_metadata`] and the stripper [`drop_column_mapping_metadata`] both
/// key off this exact set, matching the `COLUMN_MAPPING_METADATA_KEYS` delta-spark strips and
/// detects together.
const COLUMN_MAPPING_METADATA_KEYS: &[ColumnMetadataKey] = &[
    ColumnMetadataKey::ColumnMappingId,
    ColumnMetadataKey::ColumnMappingPhysicalName,
    ColumnMetadataKey::ColumnMappingNestedIds,
    ColumnMetadataKey::ParquetFieldId,
    ColumnMetadataKey::ParquetFieldNestedIds,
];

/// Returns whether any field in `schema` (recursively) carries any [`COLUMN_MAPPING_METADATA_KEYS`]
/// annotation. Detection is by key presence (not value type), so a malformed annotation still
/// counts -- the detector and [`drop_column_mapping_metadata`] must agree on what "carries column
/// mapping metadata" means, else a write could strip a field the detector deemed clean (or persist
/// one it missed).
pub(crate) fn schema_has_column_mapping_metadata(schema: &StructType) -> bool {
    struct HasCmMetadata(bool);
    impl<'a> SchemaTransform<'a> for HasCmMetadata {
        transform_output_type!(|'a, T| ());
        fn transform_struct_field(&mut self, field: &'a StructField) {
            // Once a match is found the answer can't change, so skip the per-field key scan (and
            // recursion) for the rest of the walk. The `SchemaTransform` trait has no early-exit
            // hook, so nodes are still visited; this just short-circuits the work at each.
            if self.0 {
                return;
            }
            if COLUMN_MAPPING_METADATA_KEYS
                .iter()
                .any(|key| field.metadata.contains_key(key.as_ref()))
            {
                self.0 = true;
                return;
            }
            self.recurse_into_struct_field(field)
        }
    }
    let mut visitor = HasCmMetadata(false);
    visitor.transform_struct(schema);
    visitor.0
}

/// Strips the stray column-mapping annotations a write introduces into a previously-clean table,
/// returning `Some(stripped_schema)` when a strip is needed and `None` when `candidate` can be
/// persisted as-is.
///
/// A strip is needed only when `candidate` carries column-mapping annotations that the pre-write
/// schema did not -- i.e. the write is introducing them into a clean table, so persisting
/// `candidate` verbatim would originate a self-inconsistent table. When the pre-write schema
/// already carried residual annotations they are left in place (matching delta-spark, which strips
/// only annotations a commit newly introduces); `None` is returned.
///
/// Callers MUST gate this on `ColumnMappingMode::None`: with mapping enabled the annotations are
/// load-bearing and must never be stripped. `current_has_cm` is whether the pre-write schema
/// carried any column-mapping metadata (always `false` for CREATE, which has no prior schema);
/// passing the bool rather than the schema lets ALTER avoid cloning its pre-alter schema.
/// `candidate` is the schema the write would otherwise persist.
pub(crate) fn strip_stray_column_mapping_metadata(
    current_has_cm: bool,
    candidate: &StructType,
) -> Option<StructType> {
    (!current_has_cm && schema_has_column_mapping_metadata(candidate)).then(|| {
        debug!(
            "Column mapping is disabled; stripping newly-introduced `delta.columnMapping.*` \
             annotations from the schema before persisting."
        );
        drop_column_mapping_metadata(candidate)
    })
}

/// Removes every [`COLUMN_MAPPING_METADATA_KEYS`] annotation from every field in `schema`
/// (recursively), leaving all other field metadata intact.
pub(crate) fn drop_column_mapping_metadata(schema: &StructType) -> StructType {
    struct DropCmMetadata;
    impl<'a> SchemaTransform<'a> for DropCmMetadata {
        transform_output_type!(|'a, T| Cow<'a, T>);
        fn transform_struct_field(&mut self, field: &'a StructField) -> Cow<'a, StructField> {
            let data_type = self.transform(&field.data_type);
            let mut metadata = field.metadata.clone();
            let mut had_cm = false;
            for key in COLUMN_MAPPING_METADATA_KEYS {
                had_cm |= metadata.remove(key.as_ref()).is_some();
            }
            match data_type {
                Cow::Borrowed(_) if !had_cm => Cow::Borrowed(field),
                data_type => Cow::Owned(StructField {
                    name: field.name.clone(),
                    data_type: data_type.into_owned(),
                    nullable: field.is_nullable(),
                    metadata,
                }),
            }
        }
    }
    DropCmMetadata.transform_struct(schema).into_owned()
}

/// Translates a logical [`ColumnName`] to physical. It can be top level or nested.
///
/// Uses `StructType::walk_column_fields` to walk the column path through nested structs,
/// then maps each field to its physical name based on the column mapping mode.
///
/// Returns an error if the column name cannot be resolved in the schema, or if column mapping is
/// enabled but any field in the path lacks the required
/// [`ColumnMetadataKey::ColumnMappingPhysicalName`] or [`ColumnMetadataKey::ColumnMappingId`]
/// annotations. A `file` column's sub-fields are exempt: they keep their own names.
#[delta_kernel_derive::internal_api]
pub(crate) fn get_any_level_column_physical_name(
    schema: &StructType,
    col_name: &ColumnName,
    column_mapping_mode: ColumnMappingMode,
) -> KernelResult<ColumnName> {
    let fields = schema.fields_of_path(col_name)?;
    let physical_path: Vec<String> = fields
        .iter()
        .enumerate()
        .map(|(i, field)| -> KernelResult<String> {
            // A `file` column's sub-fields carry no column mapping annotations; their names are
            // fixed by the type and are the same in the logical and physical schemas.
            let in_file = i > 0 && matches!(fields[i - 1].data_type(), DataType::File(_));
            if in_file {
                return Ok(field.name.clone());
            }
            if column_mapping_mode != ColumnMappingMode::None {
                if !field.has_physical_name_annotation() {
                    return Err(KernelError::Schema(format!(
                        "Column mapping is enabled but field '{}' lacks the {} annotation",
                        field.name,
                        ColumnMetadataKey::ColumnMappingPhysicalName.as_ref()
                    )));
                }
                if !field.has_id_annotation() {
                    return Err(KernelError::Schema(format!(
                        "Column mapping is enabled but field '{}' lacks the {} annotation",
                        field.name,
                        ColumnMetadataKey::ColumnMappingId.as_ref()
                    )));
                }
            }

            Ok(field.physical_name(column_mapping_mode).to_string())
        })
        .collect::<KernelResult<Vec<_>>>()?;
    Ok(ColumnName::new(physical_path))
}

/// Convert a physical column name to a logical column name (with the leaf field's [`DataType`])
/// by walking the schema.
///
/// Walks the schema once, matching each path component by `physical_name(mode)`, and returns the
/// resolved logical [`ColumnName`] together with the data type of the final (leaf) field.
#[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
pub(crate) fn physical_to_logical_column_name_and_type(
    logical_schema: &StructType,
    physical_col: &ColumnName,
    column_mapping_mode: ColumnMappingMode,
) -> KernelResult<(ColumnName, DataType)> {
    let mut fields = vec![];
    logical_schema.visit_fields_of_path_by(
        physical_col,
        |s, phys_name| {
            s.fields()
                .find(|f| f.physical_name(column_mapping_mode) == phys_name)
        },
        |field| fields.push(field),
    )?;
    // `visit_fields_of_path_by` rejects an empty path and otherwise pushes one field per
    // component, so on success `fields` is non-empty and its last element is the leaf.
    let leaf_type = fields
        .last()
        .ok_or_else(|| {
            KernelError::generic(format!("Column path '{physical_col}' resolved no fields"))
        })?
        .data_type()
        .clone();
    Ok((ColumnName::new(fields.iter().map(|f| &f.name)), leaf_type))
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};

    use super::*;
    use crate::expressions::{ColumnName, column_name};
    #[cfg(feature = "udt-in-dev")]
    use crate::schema::UserDefinedType;
    use crate::schema::{DataType, MetadataValue, StructField, StructType, schema};
    use crate::unit_test_utils::{
        MockTableConfigurationBuilder, assert_result_error_with_message,
        column_mapping_physical_name_dedup_fixtures as fixtures,
        test_deep_nested_schema_missing_leaf_cm,
    };
    use crate::utils::FoldWithOption as _;

    #[cfg(feature = "udt-in-dev")]
    #[rstest::rstest]
    fn test_udt_column_mapping_preserves_sql_type(
        #[values(ColumnMappingMode::Name, ColumnMappingMode::Id)] mode: ColumnMappingMode,
        #[values(false, true)] assign_nested_field_ids: bool,
    ) {
        let sql_type = schema! {
            nullable "kind": BYTE,
            nullable "values": (ArrayType::new(DataType::DOUBLE, false)),
            nullable "labels": (MapType::new(DataType::STRING, DataType::LONG, true)),
        };
        let udt = UserDefinedType::try_new(
            sql_type,
            [("class".into(), Some("example.Vector".into()))].into(),
        )
        .unwrap();
        let schema = schema! { nullable "value": (udt.clone()) };
        let mut max_id = 0;
        let mapped =
            assign_column_mapping_metadata(&schema, &mut max_id, assign_nested_field_ids).unwrap();
        assert_eq!(max_id, 1);
        validate_schema_column_mapping(&mapped, mode).unwrap();
        let field = mapped.field("value").unwrap();
        assert_eq!(
            field.get_config_value(&ColumnMetadataKey::ColumnMappingId),
            Some(&MetadataValue::Number(1))
        );
        assert!(
            field
                .get_config_value(&ColumnMetadataKey::ColumnMappingNestedIds)
                .is_none()
        );
        let physical = field.make_physical(mode).unwrap();
        assert_ne!(physical.name(), "value");
        assert_eq!(physical.name(), field.physical_name(mode));
        assert_eq!(
            physical.get_config_value(&ColumnMetadataKey::ParquetFieldId),
            Some(&MetadataValue::Number(1))
        );
        assert_eq!(physical.data_type(), &DataType::from(udt));
    }

    #[rstest::rstest]
    #[case::name_lower("name", ColumnMappingMode::Name)]
    #[case::name_capitalized("Name", ColumnMappingMode::Name)]
    #[case::name_upper("NAME", ColumnMappingMode::Name)]
    #[case::id_lower("id", ColumnMappingMode::Id)]
    #[case::id_capitalized("Id", ColumnMappingMode::Id)]
    #[case::id_upper("ID", ColumnMappingMode::Id)]
    #[case::none_capitalized("None", ColumnMappingMode::None)]
    fn test_column_mapping_mode_parses_case_insensitively(
        #[case] mode_str: &str,
        #[case] expected: ColumnMappingMode,
    ) {
        assert_eq!(mode_str.parse::<ColumnMappingMode>().unwrap(), expected);
        // Display keeps the lowercase protocol value regardless of the input case.
        assert_eq!(expected.to_string(), mode_str.to_ascii_lowercase());
    }

    #[rstest::rstest]
    #[case::name_capitalized("Name", ColumnMappingMode::Name)]
    #[case::name_upper("NAME", ColumnMappingMode::Name)]
    #[case::id_capitalized("Id", ColumnMappingMode::Id)]
    #[case::id_upper("ID", ColumnMappingMode::Id)]
    #[case::none_capitalized("None", ColumnMappingMode::None)]
    fn test_table_configuration_reads_mixed_case_column_mapping_mode(
        #[case] mode_str: &str,
        #[case] expected: ColumnMappingMode,
        #[values(
            Protocol::try_new_legacy(2, 5).unwrap(),
            Protocol::try_new_modern([TableFeature::ColumnMapping], [TableFeature::ColumnMapping])
                .unwrap()
        )]
        protocol: Protocol,
    ) {
        // GIVEN: a table whose metadata stores `delta.columnMapping.mode` in mixed case, with a
        // schema annotated for column mapping unless the mode is `none`, under a legacy (2, 5) or
        // a table-features protocol that supports ColumnMapping.
        let schema = match expected {
            ColumnMappingMode::None => create_schema(None, None, None, None),
            _ => create_schema("5", "\"col-a7f4159c\"", "4", "\"col-5f422f40\""),
        };
        let props = HashMap::from([(COLUMN_MAPPING_MODE.to_string(), mode_str.to_string())]);

        // WHEN: the table configuration resolves its column mapping mode.
        let mode = MockTableConfigurationBuilder::new()
            .with_schema(schema)
            .with_protocol(protocol)
            .with_properties(props)
            .build()
            .column_mapping_mode();

        // THEN: the stored value resolves to the same mode as its lowercase spelling.
        assert_eq!(mode, expected, "mode string {mode_str}");
    }

    #[test]
    fn test_column_mapping_mode() {
        let annotated = create_schema("5", "\"col-a7f4159c\"", "4", "\"col-5f422f40\"");
        let plain = create_schema(None, None, None, None);
        let cmm_id = HashMap::from([("delta.columnMapping.mode".to_string(), "id".to_string())]);
        let no_props: HashMap<String, String> = HashMap::new();

        let mode_of = |schema: &StructType, protocol: &Protocol, props: &HashMap<_, _>| {
            MockTableConfigurationBuilder::new()
                .with_schema(schema.clone())
                .with_protocol(protocol.clone())
                .with_properties(props.clone())
                .build()
                .column_mapping_mode()
        };

        // v2 legacy + mode=id => Id (annotated schema required)
        let protocol = Protocol::try_new_legacy(2, 5).unwrap();
        assert_eq!(
            mode_of(&annotated, &protocol, &cmm_id),
            ColumnMappingMode::Id
        );

        // v2 legacy + no mode => None
        assert_eq!(
            mode_of(&plain, &protocol, &no_props),
            ColumnMappingMode::None
        );

        // v3 + empty features + mode=id => None (mode ignored without CM feature)
        let protocol =
            Protocol::try_new_modern(TableFeature::EMPTY_LIST, TableFeature::EMPTY_LIST).unwrap();
        assert_eq!(mode_of(&plain, &protocol, &cmm_id), ColumnMappingMode::None);

        // v3 + empty features + no mode => None
        assert_eq!(
            mode_of(&plain, &protocol, &no_props),
            ColumnMappingMode::None
        );

        // v3 + CM feature + mode=id => Id
        let protocol =
            Protocol::try_new_modern([TableFeature::ColumnMapping], [TableFeature::ColumnMapping])
                .unwrap();
        assert_eq!(
            mode_of(&annotated, &protocol, &cmm_id),
            ColumnMappingMode::Id
        );

        // v3 + CM feature + no mode => None
        assert_eq!(
            mode_of(&plain, &protocol, &no_props),
            ColumnMappingMode::None
        );

        // v3 + DV feature (no CM) + mode=id => None (mode ignored)
        let protocol = Protocol::try_new_modern(
            [TableFeature::DeletionVectors],
            [TableFeature::DeletionVectors],
        )
        .unwrap();
        assert_eq!(mode_of(&plain, &protocol, &cmm_id), ColumnMappingMode::None);

        // v3 + DV feature + no mode => None
        assert_eq!(
            mode_of(&plain, &protocol, &no_props),
            ColumnMappingMode::None
        );

        // v3 + DV + CM features + mode=id => Id
        let protocol = Protocol::try_new_modern(
            [TableFeature::DeletionVectors, TableFeature::ColumnMapping],
            [TableFeature::DeletionVectors, TableFeature::ColumnMapping],
        )
        .unwrap();
        assert_eq!(
            mode_of(&annotated, &protocol, &cmm_id),
            ColumnMappingMode::Id
        );

        // v3 + DV + CM features + no mode => None
        assert_eq!(
            mode_of(&plain, &protocol, &no_props),
            ColumnMappingMode::None
        );
    }

    // Creates optional schema field annotations for column mapping id and physical name, as a
    // string.
    fn create_annotations<'a>(
        id: impl Into<Option<&'a str>>,
        name: impl Into<Option<&'a str>>,
    ) -> String {
        let mut annotations = vec![];
        if let Some(id) = id.into() {
            annotations.push(format!("\"delta.columnMapping.id\": {id}"));
        }
        if let Some(name) = name.into() {
            annotations.push(format!("\"delta.columnMapping.physicalName\": {name}"));
        }
        annotations.join(", ")
    }

    // Creates a generic schema with optional field annotations for column mapping id and physical
    // name.
    fn create_schema<'a>(
        inner_id: impl Into<Option<&'a str>>,
        inner_name: impl Into<Option<&'a str>>,
        outer_id: impl Into<Option<&'a str>>,
        outer_name: impl Into<Option<&'a str>>,
    ) -> StructType {
        let schema = format!(
            r#"
        {{
            "name": "e",
            "type": {{
                "type": "array",
                "elementType": {{
                    "type": "struct",
                    "fields": [
                        {{
                            "name": "d",
                            "type": "integer",
                            "nullable": false,
                            "metadata": {{ {} }}
                        }}
                    ]
                }},
                "containsNull": true
            }},
            "nullable": true,
            "metadata": {{ {} }}
        }}
        "#,
            create_annotations(inner_id, inner_name),
            create_annotations(outer_id, outer_name)
        );
        println!("{schema}");
        schema! {
            (serde_json::from_str::<StructField>(&schema).unwrap()),
        }
    }

    #[test]
    fn test_column_mapping_enabled() {
        [ColumnMappingMode::Name, ColumnMappingMode::Id]
            .into_iter()
            .for_each(|mode| {
                let schema = create_schema("5", "\"col-a7f4159c\"", "4", "\"col-5f422f40\"");
                validate_schema_column_mapping(&schema, mode).unwrap();

                // missing annotation
                let schema = create_schema(None, "\"col-a7f4159c\"", "4", "\"col-5f422f40\"");
                validate_schema_column_mapping(&schema, mode).expect_err("missing field id");
                let schema = create_schema("5", None, "4", "\"col-5f422f40\"");
                validate_schema_column_mapping(&schema, mode).expect_err("missing field name");
                let schema = create_schema("5", "\"col-a7f4159c\"", None, "\"col-5f422f40\"");
                validate_schema_column_mapping(&schema, mode).expect_err("missing field id");
                let schema = create_schema("5", "\"col-a7f4159c\"", "4", None);
                validate_schema_column_mapping(&schema, mode).expect_err("missing field name");

                // wrong-type field id annotation (string instead of int)
                let schema = create_schema("\"5\"", "\"col-a7f4159c\"", "4", "\"col-5f422f40\"");
                validate_schema_column_mapping(&schema, mode).expect_err("invalid field id");
                let schema = create_schema("5", "\"col-a7f4159c\"", "\"4\"", "\"col-5f422f40\"");
                validate_schema_column_mapping(&schema, mode).expect_err("invalid field id");

                // wrong-type field name annotation (int instead of string)
                let schema = create_schema("5", "555", "4", "\"col-5f422f40\"");
                validate_schema_column_mapping(&schema, mode).expect_err("invalid field name");
                let schema = create_schema("5", "\"col-a7f4159c\"", "4", "444");
                validate_schema_column_mapping(&schema, mode).expect_err("invalid field name");
            });
    }

    // `validate_schema_column_mapping` is the strict validator: a stale annotation on a
    // mapping-disabled table is rejected. The lenient path (used by reads) is covered by
    // `test_validate_and_extract_tolerates_stale_annotations_when_disabled`.
    #[test]
    fn test_column_mapping_disabled() {
        let schema = create_schema(None, None, None, None);
        validate_schema_column_mapping(&schema, ColumnMappingMode::None).unwrap();

        let schema = create_schema("5", None, None, None);
        validate_schema_column_mapping(&schema, ColumnMappingMode::None).expect_err("field id");
        let schema = create_schema(None, "\"col-a7f4159c\"", None, None);
        validate_schema_column_mapping(&schema, ColumnMappingMode::None).expect_err("field name");
        let schema = create_schema(None, None, "4", None);
        validate_schema_column_mapping(&schema, ColumnMappingMode::None).expect_err("field id");
        let schema = create_schema(None, None, None, "\"col-5f422f40\"");
        validate_schema_column_mapping(&schema, ColumnMappingMode::None).expect_err("field name");
    }

    /// A field carrying a stale `delta.columnMapping.*` annotation while mapping is disabled is
    /// tolerated under [`StaleAnnotationPolicy::Ignore`] (the read path) -- it resolves to the
    /// logical name with no id -- and rejected under [`StaleAnnotationPolicy::Reject`] (the write
    /// path).
    #[rstest::rstest]
    #[case::physical_name_only(None, Some("col-abc"))]
    #[case::id_only(Some(7), None)]
    #[case::both(Some(7), Some("col-abc"))]
    fn test_validate_and_extract_tolerates_stale_annotations_when_disabled(
        #[case] stale_id: Option<i64>,
        #[case] stale_physical_name: Option<&str>,
    ) {
        let mut metadata: Vec<(&str, MetadataValue)> = Vec::new();
        if let Some(id) = stale_id {
            metadata.push((
                ColumnMetadataKey::ColumnMappingId.as_ref(),
                MetadataValue::Number(id),
            ));
        }
        if let Some(name) = stale_physical_name {
            metadata.push((
                ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
                MetadataValue::String(name.to_string()),
            ));
        }
        let field = StructField::not_null("stale", DataType::INTEGER).with_metadata(metadata);

        // Ignore: resolves to the logical name, no id.
        let (physical_name, id) = validate_and_extract_column_mapping_annotations(
            &field,
            ColumnMappingMode::None,
            StaleAnnotationPolicy::Ignore,
            &[],
            None,
            None,
        )
        .unwrap();
        assert_eq!(physical_name, "stale");
        assert_eq!(id, None);

        // Reject: errors, naming the field.
        assert_result_error_with_message(
            validate_and_extract_column_mapping_annotations(
                &field,
                ColumnMappingMode::None,
                StaleAnnotationPolicy::Reject,
                &[],
                None,
                None,
            )
            .map(|_| ()),
            "Column mapping is not enabled but field 'stale'",
        );
    }

    #[test]
    fn test_annotation_validation_reaches_struct_fields_in_map_value() {
        let unannotated = schema! { not_null "x": INTEGER };
        let schema = schema! {
            (make_cm_field("b", 1, MapType::new(DataType::STRING, unannotated, false))),
        };
        validate_schema_column_mapping(&schema, ColumnMappingMode::Id)
            .expect_err("missing annotation on struct field inside map value");
    }

    /// Every key in `COLUMN_MAPPING_METADATA_KEYS` counts as column-mapping metadata, whether it
    /// sits on a top-level field or a nested struct leaf.
    #[rstest::rstest]
    fn test_schema_has_column_mapping_metadata_detects_each_key(
        #[values(
            ColumnMetadataKey::ColumnMappingId,
            ColumnMetadataKey::ColumnMappingPhysicalName,
            ColumnMetadataKey::ColumnMappingNestedIds,
            ColumnMetadataKey::ParquetFieldId,
            ColumnMetadataKey::ParquetFieldNestedIds
        )]
        key: ColumnMetadataKey,
    ) {
        // Top-level field carrying only this key.
        let top_level = schema! {
            (StructField::nullable("a", DataType::INTEGER)
                .add_metadata([(key.as_ref(), MetadataValue::Number(1))])),
        };
        assert!(schema_has_column_mapping_metadata(&top_level));

        // Same key on a nested struct leaf (clean top level).
        let nested = schema! {
            (StructField::nullable(
                "outer",
                schema! {
                    (StructField::nullable("leaf", DataType::INTEGER)
                        .add_metadata([(key.as_ref(), MetadataValue::Number(1))])),
                },
            )),
        };
        assert!(schema_has_column_mapping_metadata(&nested));
    }

    #[test]
    fn test_schema_has_column_mapping_metadata_edge_cases() {
        // Clean schema -> false.
        let clean = schema! { nullable "a": INTEGER };
        assert!(!schema_has_column_mapping_metadata(&clean));

        // Detection is by key presence, not value type: a wrong-typed id still counts (it must, so
        // the stripper -- which removes by presence -- never leaves a key the detector deemed
        // absent).
        let wrong_typed = schema! {
            (StructField::nullable("a", DataType::INTEGER).add_metadata([(
                ColumnMetadataKey::ColumnMappingId.as_ref(),
                MetadataValue::String("not-a-number".to_string()),
            )])),
        };
        assert!(schema_has_column_mapping_metadata(&wrong_typed));
    }

    #[test]
    fn test_drop_column_mapping_metadata() {
        // Top-level annotated field also carrying an unrelated key; nested annotated leaf.
        let annotated_top = StructField::nullable("a", DataType::INTEGER).add_metadata([
            (
                ColumnMetadataKey::ColumnMappingId.as_ref(),
                MetadataValue::Number(1),
            ),
            (
                ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
                MetadataValue::String("col-a".to_string()),
            ),
            ("delta.identity.start", MetadataValue::Number(7)),
        ]);
        let schema = schema! {
            (annotated_top),
            (StructField::nullable(
                "outer",
                schema! {
                    (make_cm_field("leaf", 2, DataType::INTEGER)),
                },
            )),
        };

        let stripped = drop_column_mapping_metadata(&schema);
        assert!(!schema_has_column_mapping_metadata(&stripped));

        // Unrelated metadata is preserved.
        let a = stripped.field("a").unwrap();
        assert!(a.column_mapping_id().is_none());
        assert!(!a.has_physical_name_annotation());
        assert_eq!(
            a.metadata().get("delta.identity.start"),
            Some(&MetadataValue::Number(7))
        );

        // Nested leaf is stripped too.
        let DataType::Struct(outer) = stripped.field("outer").unwrap().data_type() else {
            panic!("expected struct");
        };
        assert!(outer.field("leaf").unwrap().column_mapping_id().is_none());
    }

    #[test]
    fn test_drop_column_mapping_metadata_strips_array_and_map_nested_leaves() {
        // Annotated struct leaves living inside an array element and a map value.
        let elem = schema! {
            (make_cm_field("in_arr", 3, DataType::INTEGER)),
        };
        let val = schema! {
            (make_cm_field("in_map", 4, DataType::INTEGER)),
        };
        let schema = schema! {
            nullable "arr": (ArrayType::new(elem, true)),
            nullable "m": (MapType::new(DataType::STRING, val, true)),
        };
        assert!(schema_has_column_mapping_metadata(&schema));

        let stripped = drop_column_mapping_metadata(&schema);
        assert!(!schema_has_column_mapping_metadata(&stripped));
    }

    #[test]
    fn test_strip_stray_column_mapping_metadata() {
        // Mode gating lives at the call sites; this helper only decides strip-vs-leave from the
        // current-vs-candidate comparison.
        let clean = schema! { nullable "a": INTEGER };
        let annotated = schema! {
            (make_cm_field("a", 1, DataType::INTEGER)),
        };

        // CREATE (no prior schema) introducing annotations -> stripped.
        let stripped = strip_stray_column_mapping_metadata(false, &annotated)
            .expect("newly-introduced annotations should be stripped");
        assert!(!schema_has_column_mapping_metadata(&stripped));

        // ALTER on a clean table introducing annotations -> stripped.
        assert!(strip_stray_column_mapping_metadata(false, &annotated).is_some());

        // ALTER on an already-annotated table -> left in place (no strip).
        assert!(strip_stray_column_mapping_metadata(true, &annotated).is_none());

        // Candidate carries no annotations -> nothing to strip.
        assert!(strip_stray_column_mapping_metadata(false, &clean).is_none());
    }

    fn make_cm_field(name: &str, id: i64, data_type: impl Into<DataType>) -> StructField {
        StructField::not_null(name, data_type).with_metadata([
            (
                ColumnMetadataKey::ColumnMappingId.as_ref(),
                MetadataValue::Number(id),
            ),
            (
                ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
                MetadataValue::String(format!("col-{name}")),
            ),
        ])
    }

    fn cm_schema_same_level_duplicates() -> StructType {
        schema! {
            (make_cm_field("a", 1, DataType::INTEGER)),
            (make_cm_field("b", 1, DataType::INTEGER)),
        }
    }

    fn cm_schema_nested_duplicates() -> StructType {
        let nested = schema! {
            (make_cm_field("x", 5, DataType::INTEGER)),
            (make_cm_field("y", 5, DataType::INTEGER)),
        };
        schema! {
            (make_cm_field("outer", 10, nested)),
        }
    }

    fn cm_schema_cross_level_duplicates() -> StructType {
        let nested = schema! {
            (make_cm_field("inner", 1, DataType::INTEGER)),
        };
        schema! {
            (make_cm_field("a", 1, DataType::INTEGER)),
            (make_cm_field("b", 2, nested)),
        }
    }

    fn cm_schema_array_duplicates() -> StructType {
        let element = schema! {
            (make_cm_field("x", 1, DataType::INTEGER)),
        };
        schema! {
            (make_cm_field("a", 1, DataType::INTEGER)),
            (make_cm_field("b", 2, ArrayType::new(element, false))),
        }
    }

    fn cm_schema_map_duplicates() -> StructType {
        let value = schema! {
            (make_cm_field("x", 1, DataType::INTEGER)),
        };
        schema! {
            (make_cm_field("a", 1, DataType::INTEGER)),
            (make_cm_field("b", 2, MapType::new(DataType::STRING, value, false))),
        }
    }

    #[rstest::rstest]
    #[case::same_level(cm_schema_same_level_duplicates())]
    #[case::nested_struct(cm_schema_nested_duplicates())]
    #[case::across_nesting_levels(cm_schema_cross_level_duplicates())]
    #[case::across_array(cm_schema_array_duplicates())]
    #[case::across_map(cm_schema_map_duplicates())]
    fn test_duplicate_column_mapping_ids_rejected(#[case] schema: StructType) {
        assert_result_error_with_message(
            validate_schema_column_mapping(&schema, ColumnMappingMode::Id),
            "Duplicate column mapping ID",
        );
    }

    #[test]
    fn test_duplicate_column_mapping_ids_rejected_in_name_mode() {
        assert_result_error_with_message(
            validate_schema_column_mapping(
                &cm_schema_same_level_duplicates(),
                ColumnMappingMode::Name,
            ),
            "Duplicate column mapping ID",
        );
    }

    /// A `file` column with id 1 reserves ids 2 through 7 for its sub-fields, so a sibling that
    /// claims any of them is rejected whichever field is visited first.
    #[rstest::rstest]
    fn test_file_reserved_subfield_id_collision_rejected(
        #[values(ColumnMappingMode::Name, ColumnMappingMode::Id)] mode: ColumnMappingMode,
        #[values(true, false)] file_first: bool,
        #[values(2, 7)] sibling_id: i64,
    ) {
        let file = make_cm_field("f", 1, DataType::file_type());
        let sibling = make_cm_field("x", sibling_id, DataType::LONG);
        let schema = if file_first {
            StructType::try_new([file, sibling]).unwrap()
        } else {
            StructType::try_new([sibling, file]).unwrap()
        };
        assert_result_error_with_message(
            validate_schema_column_mapping(&schema, mode),
            "Duplicate column mapping ID",
        );
    }

    #[test]
    fn test_file_reserved_id_collision_rejected() {
        let schema = schema! {
            (make_cm_field("f", 1, DataType::file_type())),
            (make_cm_field("x", 2, DataType::LONG)),
        };
        let mut max_id = find_max_column_id_in_schema(&schema).unwrap();
        let assigned = assign_column_mapping_metadata(&schema, &mut max_id, false).unwrap();
        assert_result_error_with_message(
            validate_schema_column_mapping(&assigned, ColumnMappingMode::Id),
            "Duplicate column mapping ID",
        );
    }

    #[rstest::rstest]
    fn test_file_reserved_subfield_ids_leave_other_ids_usable(
        #[values(ColumnMappingMode::Name, ColumnMappingMode::Id)] mode: ColumnMappingMode,
        #[values(true, false)] file_first: bool,
    ) {
        // Ids 2 through 7 are reserved by `f`; 8 is the first id past them.
        let file = make_cm_field("f", 1, DataType::file_type());
        let sibling = make_cm_field("x", 8, DataType::LONG);
        let schema = if file_first {
            StructType::try_new([file, sibling]).unwrap()
        } else {
            StructType::try_new([sibling, file]).unwrap()
        };
        validate_schema_column_mapping(&schema, mode).unwrap();
    }

    #[test]
    fn test_file_reserved_subfield_ids_beyond_protocol_max_rejected() {
        let schema = schema! {
            (make_cm_field("f", MAX_COLUMN_MAPPING_ID - 5, DataType::file_type())),
        };
        assert_result_error_with_message(
            validate_schema_column_mapping(&schema, ColumnMappingMode::Id),
            "exceed the Delta protocol's 32-bit non-negative maximum",
        );
        let fits = schema! {
            (make_cm_field("f", MAX_COLUMN_MAPPING_ID - 6, DataType::file_type())),
        };
        validate_schema_column_mapping(&fits, ColumnMappingMode::Id).unwrap();
    }

    #[rstest::rstest]
    #[case::accepted_distinct_paths(fixtures::same_phy_name_different_paths(), None)]
    #[case::rejected_deeply_nested_repeat(
        fixtures::deeply_nested_repeat_physical_paths(),
        Some({
            let (a, b) =
                fixtures::deeply_nested_collider_paths();
            format!("assigned to both '{a}' and '{b}'")
        }),
    )]
    #[case::multiple_violations_reports_first(
        fixtures::multiple_physical_name_collisions(),
        Some("'p' assigned to both 'a' and 'b'".to_string()),
    )]
    fn test_dup_physical_name(
        #[case] schema: StructType,
        #[case] expected_error_substring: Option<String>,
    ) {
        // The same dedup rules should apply under both CM modes.
        for mode in [ColumnMappingMode::Name, ColumnMappingMode::Id] {
            let result = validate_schema_column_mapping(&schema, mode);
            match &expected_error_substring {
                None => {
                    result.expect("schema must validate");
                }
                Some(substr) => {
                    assert_result_error_with_message(result.as_ref().map(|_| ()), substr);
                    // For the multiple-violations case, also confirm the deeper site was never
                    // reported.
                    if let Err(e) = &result {
                        assert!(
                            !e.to_string().contains("'q'"),
                            "walker must short-circuit on first collision under {mode:?}; got: {e}"
                        );
                    }
                }
            }
        }
    }

    // =========================================================================
    // Tests for write-side column mapping functions
    // =========================================================================

    #[rstest::rstest]
    #[case::no_property(None, Some(ColumnMappingMode::None))]
    #[case::mode_name(Some("name"), Some(ColumnMappingMode::Name))]
    #[case::mode_id(Some("id"), Some(ColumnMappingMode::Id))]
    #[case::mode_none_explicit(Some("none"), Some(ColumnMappingMode::None))]
    #[case::mode_name_capitalized(Some("Name"), Some(ColumnMappingMode::Name))]
    #[case::mode_name_upper(Some("NAME"), Some(ColumnMappingMode::Name))]
    #[case::mode_id_capitalized(Some("Id"), Some(ColumnMappingMode::Id))]
    #[case::mode_none_upper(Some("NONE"), Some(ColumnMappingMode::None))]
    #[case::invalid_mode(Some("invalid"), None)]
    fn test_get_column_mapping_mode_from_properties(
        #[case] mode_str: Option<&str>,
        #[case] expected: Option<ColumnMappingMode>,
    ) {
        let mut properties = HashMap::new();
        if let Some(mode) = mode_str {
            properties.insert(COLUMN_MAPPING_MODE.to_string(), mode.to_string());
        }
        match expected {
            Some(mode) => assert_eq!(
                get_column_mapping_mode_from_properties(&properties).unwrap(),
                mode
            ),
            None => assert!(get_column_mapping_mode_from_properties(&properties).is_err()),
        }
    }

    /// Schema shapes used to dimensionalize tests over field nesting depth.
    #[derive(Clone, Copy, Debug)]
    enum SchemaShape {
        /// Field under test is a top-level sibling of an unannotated field.
        Flat,
        /// Field under test lives inside a 1-level nested struct, with a top-level unannotated
        /// sibling.
        NestedStruct,
        /// Field under test lives 2 levels deep inside nested structs, with a top-level
        /// unannotated sibling.
        DeeplyNestedStruct,
    }

    const FIELD_UNDER_TEST: &str = "field_under_test";

    /// Builds the field whose pre-existing column-mapping annotations vary by test case.
    fn make_field_under_test(pre_id: Option<i64>, pre_name: Option<&str>) -> StructField {
        let mut metadata: Vec<(&str, MetadataValue)> = Vec::new();
        if let Some(id) = pre_id {
            metadata.push((
                ColumnMetadataKey::ColumnMappingId.as_ref(),
                MetadataValue::Number(id),
            ));
        }
        if let Some(name) = pre_name {
            metadata.push((
                ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
                MetadataValue::String(name.to_string()),
            ));
        }
        let field = StructField::not_null(FIELD_UNDER_TEST, DataType::INTEGER);
        if metadata.is_empty() {
            field
        } else {
            field.add_metadata(metadata)
        }
    }

    /// Wraps the field under test according to `shape`, alongside a top-level unannotated
    /// sibling. Returns the schema and path that resolves back to the field under test.
    fn build_schema_with_field_under_test(
        shape: SchemaShape,
        field_under_test: StructField,
    ) -> (StructType, Vec<String>) {
        let path = |segments: &[&str]| segments.iter().map(|s| s.to_string()).collect();
        match shape {
            SchemaShape::Flat => {
                let schema = schema! {
                    nullable "unannotated_sibling": STRING,
                    (field_under_test),
                };
                (schema, path(&[FIELD_UNDER_TEST]))
            }
            SchemaShape::NestedStruct => {
                let inner = schema! {
                    (field_under_test),
                };
                let schema = schema! {
                    nullable "unannotated_sibling": STRING,
                    nullable "outer": (inner),
                };
                (schema, path(&["outer", FIELD_UNDER_TEST]))
            }
            SchemaShape::DeeplyNestedStruct => {
                let innermost = schema! {
                    (field_under_test),
                };
                let middle = schema! { nullable "middle": (innermost) };
                let schema = schema! {
                    nullable "unannotated_sibling": STRING,
                    nullable "outer": (middle),
                };
                (schema, path(&["outer", "middle", FIELD_UNDER_TEST]))
            }
        }
    }

    /// Happy-path dispatch coverage for [`assign_column_mapping_metadata`]. Each `#[case]`
    /// exercises one of the 4 dispatch arms (preserve-both / preserve-id-fill-name /
    /// preserve-name-allocate-id / assign-both), including `id = 0` to verify that 0 is
    /// accepted as a preserved id (matches delta-spark; symmetric with `maxColumnId = 0`
    /// table property). The schema-shape `#[values]` axis confirms the same dispatch behavior
    /// at every nesting depth.
    #[rstest::rstest]
    #[case::preserve_both(Some(100), Some("preserved-name"))]
    #[case::preserve_id_only(Some(7), None)]
    #[case::preserve_name_only(None, Some("user-supplied"))]
    #[case::preserve_id_zero(Some(0), Some("zero-name"))]
    #[case::neither_preserved(None, None)]
    fn test_assign_column_mapping_metadata_dispatch(
        #[case] pre_id: Option<i64>,
        #[case] pre_name: Option<&str>,
        #[values(
            SchemaShape::Flat,
            SchemaShape::NestedStruct,
            SchemaShape::DeeplyNestedStruct
        )]
        shape: SchemaShape,
    ) {
        let field_under_test = make_field_under_test(pre_id, pre_name);
        let (schema, field_under_test_path) =
            build_schema_with_field_under_test(shape, field_under_test);

        let seed = find_max_column_id_in_schema(&schema).unwrap_or(0);
        let mut max_id = seed;
        let result = assign_column_mapping_metadata(&schema, &mut max_id, false).unwrap();

        let result_field = result.field_at_path(&field_under_test_path);
        let result_id = result_field
            .column_mapping_id()
            .expect("expected numeric column mapping id");
        let result_name = expect_physical_name(result_field).unwrap();

        match pre_id {
            Some(id) => assert_eq!(result_id, id, "preserved id must round-trip"),
            None => assert!(
                result_id > seed,
                "allocated id {result_id} must exceed seed {seed}",
            ),
        }
        match pre_name {
            Some(expected) => {
                assert_eq!(result_name, expected, "preserved name must round-trip")
            }
            None => assert!(
                result_name.starts_with("col-"),
                "generated name should start with `col-`, got {result_name:?}",
            ),
        }
    }

    /// Validates delta-spark's seeding rule for [`assign_column_mapping_metadata`].
    ///
    /// delta-spark's `DeltaColumnMapping.assignColumnIdAndPhysicalName` seeds:
    ///     maxColumnId = max(currentMaxColumnId, findMaxColumnId(schema))
    /// then assigns each new id as `maxColumnId += 1`. Consequence: every newly assigned
    /// id is strictly greater than `findMaxColumnId(schema)`, and preserved ids round-trip
    /// unchanged.
    ///
    /// Each `#[case]` supplies a different set of preserved ids to confirm the seed advances
    /// correctly regardless of value sparsity (sparse positives, sequential, with `0`,
    /// single-max).
    #[rstest::rstest]
    #[case::sparse_positives(vec![1, 5, 100])]
    #[case::with_zero(vec![0, 5, 100])]
    #[case::single_max(vec![100])]
    #[case::sequential(vec![1, 2, 3])]
    #[case::single_zero(vec![0])]
    fn test_assign_column_mapping_metadata_seed_avoids_collisions(#[case] preserved_ids: Vec<i64>) {
        let preserved_max = *preserved_ids.iter().max().unwrap();
        const UNANNOTATED_FIELD_NAMES: [&str; 3] =
            ["unannotated_1", "unannotated_2", "unannotated_3"];

        // Build schema: unannotated_1, [preserved_0..N], unannotated_2, unannotated_3.
        let mut fields = vec![StructField::nullable(
            UNANNOTATED_FIELD_NAMES[0],
            DataType::STRING,
        )];
        for (i, id) in preserved_ids.iter().enumerate() {
            let name = format!("preserved_{i}");
            fields.push(
                StructField::not_null(&name, DataType::INTEGER).add_metadata([
                    (
                        ColumnMetadataKey::ColumnMappingId.as_ref(),
                        MetadataValue::Number(*id),
                    ),
                    (
                        ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
                        MetadataValue::String(format!("p-{name}")),
                    ),
                ]),
            );
        }
        fields.extend(
            UNANNOTATED_FIELD_NAMES[1..]
                .iter()
                .map(|n| StructField::nullable(*n, DataType::STRING)),
        );
        let schema = StructType::new_unchecked(fields);

        let mut max_id = find_max_column_id_in_schema(&schema).unwrap_or(0);
        assert_eq!(max_id, preserved_max, "seed should equal the preserved max");

        let result = assign_column_mapping_metadata(&schema, &mut max_id, false).unwrap();
        // Three unannotated fields -> +3 ids above the seed.
        assert_eq!(max_id, preserved_max + UNANNOTATED_FIELD_NAMES.len() as i64);

        // Every assigned id on an unannotated field exceeds the preserved max.
        for name in UNANNOTATED_FIELD_NAMES {
            let field = result.field(name).unwrap();
            let id = field
                .column_mapping_id()
                .expect("expected numeric column mapping id");
            assert!(
                id > preserved_max,
                "newly assigned id {id} for '{name}' must exceed preserved max {preserved_max}",
            );
        }

        // Preserved ids round-trip.
        for (i, expected_id) in preserved_ids.iter().enumerate() {
            let name = format!("preserved_{i}");
            assert_eq!(
                result
                    .field(&name)
                    .unwrap()
                    .column_mapping_id()
                    .expect("expected numeric column mapping id"),
                *expected_id,
                "preserved id at '{name}' must round-trip",
            );
        }
    }

    /// Each case supplies a (possibly partial, possibly malformed) annotation pair and asserts
    /// the error names both the offending key and the kind of violation.
    /// A map field with its own ID and physical name, and `nested_ids` as its nested IDs.
    fn map_field_with_nested_ids(nested_ids: serde_json::Value) -> StructType {
        let field =
            StructField::nullable("m", MapType::new(DataType::STRING, DataType::INTEGER, true))
                .add_metadata([
                    (
                        ColumnMetadataKey::ColumnMappingId.as_ref(),
                        MetadataValue::Number(1),
                    ),
                    (
                        ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
                        MetadataValue::String("col-m".to_string()),
                    ),
                    (
                        ColumnMetadataKey::ColumnMappingNestedIds.as_ref(),
                        MetadataValue::Other(nested_ids),
                    ),
                ]);
        StructType::try_new([field]).unwrap()
    }

    #[rstest::rstest]
    #[case::assigns_the_missing_value_id(
        true,
        serde_json::json!({"col-m.key": 8, "col-m.value": 9})
    )]
    #[case::keeps_only_the_supplied_key_id(false, serde_json::json!({"col-m.key": 8}))]
    fn test_assign_column_mapping_metadata_keeps_supplied_nested_ids(
        #[case] assign_nested_field_ids: bool,
        #[case] expected: serde_json::Value,
    ) {
        // GIVEN: a map field with a supplied nested ID for its key but not for its value
        let schema = map_field_with_nested_ids(serde_json::json!({"col-m.key": 8}));
        let mut max_id = find_max_column_id_in_schema(&schema).unwrap_or(0);

        // WHEN: column mapping metadata is assigned
        let result =
            assign_column_mapping_metadata(&schema, &mut max_id, assign_nested_field_ids).unwrap();

        // THEN: the supplied ID stays, and a missing one is assigned only if asked
        let field = result.field("m").unwrap();
        assert_eq!(
            field.get_config_value(&ColumnMetadataKey::ColumnMappingNestedIds),
            Some(&MetadataValue::Other(expected.clone()))
        );
        let largest = expected
            .as_object()
            .unwrap()
            .values()
            .filter_map(|id| id.as_i64())
            .max();
        assert_eq!(Some(max_id), largest);
    }

    #[rstest::rstest]
    #[case::key_not_in_the_type(serde_json::json!({"col-m.element": 8}), "does not match its type")]
    #[case::same_as_a_field_id(serde_json::json!({"col-m.key": 1}), "used more than once")]
    #[case::same_as_another_nested_id(
        serde_json::json!({"col-m.key": 8, "col-m.value": 8}),
        "used more than once"
    )]
    #[case::above_32_bits(serde_json::json!({"col-m.key": 2_147_483_648_i64}), "Nested ID for")]
    fn test_assign_column_mapping_metadata_rejects_invalid_nested_ids(
        #[case] nested_ids: serde_json::Value,
        #[case] error_contains: &str,
    ) {
        let schema = map_field_with_nested_ids(nested_ids);
        let mut max_id = 0;
        let err = assign_column_mapping_metadata(&schema, &mut max_id, true)
            .unwrap_err()
            .to_string();
        assert!(err.contains(error_contains), "{err}");
    }

    #[rstest::rstest]
    #[case::id_wrong_type_string(
        Some(MetadataValue::String("not-a-number".to_string())),
        Some(MetadataValue::String("p".to_string())),
        "non-numeric",
        ColumnMetadataKey::ColumnMappingId,
    )]
    #[case::name_wrong_type_number(
        None,
        Some(MetadataValue::Number(7)),
        "non-string",
        ColumnMetadataKey::ColumnMappingPhysicalName
    )]
    #[case::name_empty_no_id(
        None,
        Some(MetadataValue::String(String::new())),
        "empty",
        ColumnMetadataKey::ColumnMappingPhysicalName
    )]
    #[case::name_empty_with_id(
        Some(MetadataValue::Number(5)),
        Some(MetadataValue::String(String::new())),
        "empty",
        ColumnMetadataKey::ColumnMappingPhysicalName
    )]
    #[case::id_negative_with_name(
        Some(MetadataValue::Number(-7)),
        Some(MetadataValue::String("p".to_string())),
        "Invalid column mapping id",
        ColumnMetadataKey::ColumnMappingId,
    )]
    #[case::id_i64_min_no_name(
        Some(MetadataValue::Number(i64::MIN)),
        None,
        "Invalid column mapping id",
        ColumnMetadataKey::ColumnMappingId
    )]
    fn test_assign_column_mapping_metadata_rejects_invalid_annotations(
        #[case] id: Option<MetadataValue>,
        #[case] name: Option<MetadataValue>,
        #[case] violation_kind: &str,
        #[case] offending_key: ColumnMetadataKey,
        #[values(
            SchemaShape::Flat,
            SchemaShape::NestedStruct,
            SchemaShape::DeeplyNestedStruct
        )]
        shape: SchemaShape,
    ) {
        let mut metadata = Vec::new();
        if let Some(id) = id {
            metadata.push((ColumnMetadataKey::ColumnMappingId.as_ref(), id));
        }
        if let Some(name) = name {
            metadata.push((ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(), name));
        }
        let bad = StructField::not_null(FIELD_UNDER_TEST, DataType::INTEGER).add_metadata(metadata);
        let (schema, _) = build_schema_with_field_under_test(shape, bad);

        let mut max_id = 0;
        let err = assign_column_mapping_metadata(&schema, &mut max_id, false)
            .unwrap_err()
            .to_string();
        let key = offending_key.as_ref();
        assert!(
            err.contains(violation_kind) && err.contains(key),
            "Expected '{violation_kind}' and '{key}' in error, got: {err}",
        );
    }

    /// `next_column_mapping_id` must reject `i64` overflow rather than wrapping to a negative
    /// id. Both fresh-allocation arms (`physicalName`-only and neither-preserved) flow through
    /// it, so each is exercised here. Without `checked_add` a connector that preserved an id
    /// near `i64::MAX` and asked kernel to allocate a sibling would wrap silently and produce
    /// a negative id that would then trip the negative-id validator on the next round-trip.
    #[rstest::rstest]
    #[case::physical_name_only(Some("preserved-name"))]
    #[case::neither_annotation(None)]
    fn test_assign_column_mapping_metadata_errors_when_id_allocation_overflows(
        #[case] preserved_physical_name: Option<&str>,
    ) {
        let field = make_field_under_test(None, preserved_physical_name);
        let schema = schema! {
            (field),
        };

        let mut max_id = i64::MAX;
        let err = assign_column_mapping_metadata(&schema, &mut max_id, false)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("Cannot allocate column mapping id")
                && err.contains("overflows `i64`")
                && err.contains("32-bit non-negative integer")
                && err.contains(&i64::MAX.to_string()),
            "Expected overflow error citing the i64 ceiling, the protocol's 32-bit bound, \
             and the offending `max_id`; got: {err}",
        );
        // `max_id` must not be advanced past `i64::MAX` on failure.
        assert_eq!(max_id, i64::MAX);
    }

    /// `i32::MAX` is the protocol's largest legal `delta.columnMapping.id`. A connector that
    /// preserves it must round-trip; a fresh sibling allocated above it must be rejected with
    /// the protocol-bound message (not the `i64` overflow message). This pins both halves of
    /// the bound to one rstest so the negative space is contiguous.
    #[rstest::rstest]
    #[case::preserved_at_protocol_max_round_trips(i32::MAX as i64, true)]
    #[case::preserved_above_protocol_max_rejected(i32::MAX as i64 + 1, false)]
    fn test_assign_column_mapping_metadata_enforces_protocol_32bit_bound(
        #[case] preserved_id: i64,
        #[case] expect_ok: bool,
    ) {
        let field_under_test = make_field_under_test(Some(preserved_id), Some("preserved-name"));
        let (schema, _) = build_schema_with_field_under_test(SchemaShape::Flat, field_under_test);

        let mut max_id = 0;
        let result = assign_column_mapping_metadata(&schema, &mut max_id, false);
        if expect_ok {
            let schema = result.expect("preserved id at protocol max must round-trip");
            assert_eq!(
                schema
                    .field(FIELD_UNDER_TEST)
                    .unwrap()
                    .column_mapping_id()
                    .expect("expected numeric column mapping id"),
                i32::MAX as i64,
            );
            assert_eq!(max_id, i32::MAX as i64);
        } else {
            let err = result.unwrap_err().to_string();
            assert!(
                err.contains("Invalid column mapping id")
                    && err.contains(&MAX_COLUMN_MAPPING_ID.to_string()),
                "Expected canonical out-of-range error citing the 32-bit max, got: {err}",
            );
        }
    }

    /// Allocating a sibling next to a preserved id at the protocol cap must error with the
    /// allocator-flavored bound message (distinct from the `i64::MAX` overflow message; the
    /// `checked_add` succeeds, then the bound check trips).
    #[test]
    fn test_assign_column_mapping_metadata_errors_when_allocation_would_exceed_protocol_max() {
        // Field 1 preserves id = i32::MAX; field 2 has only physicalName so allocation fires.
        let preserved = StructField::not_null("preserved", DataType::INTEGER).add_metadata([
            (
                ColumnMetadataKey::ColumnMappingId.as_ref(),
                MetadataValue::Number(i32::MAX as i64),
            ),
            (
                ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
                MetadataValue::String("preserved-name".to_string()),
            ),
        ]);
        let needs_allocation = StructField::not_null("needs_alloc", DataType::INTEGER)
            .add_metadata([(
                ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
                MetadataValue::String("user-supplied".to_string()),
            )]);
        let schema = schema! {
            (preserved),
            (needs_allocation),
        };

        let mut max_id = find_max_column_id_in_schema(&schema).unwrap_or(0);
        let err = assign_column_mapping_metadata(&schema, &mut max_id, false)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("Cannot allocate column mapping id")
                && err.contains("exceeds the Delta protocol's 32-bit non-negative maximum"),
            "Expected allocator-flavored protocol-bound error, got: {err}",
        );
    }

    #[test]
    fn test_assign_column_mapping_metadata_nested_struct() {
        let inner = schema! {
            not_null "x": INTEGER,
            nullable "y": STRING,
        };

        let schema = schema! {
            not_null "a": INTEGER,
            nullable "nested": (inner),
        };

        let mut max_id = 0;
        let result = assign_column_mapping_metadata(&schema, &mut max_id, false).unwrap();

        // Should have assigned IDs to all 4 fields
        assert_eq!(max_id, 4);

        let mut seen_ids = HashSet::new();
        let mut seen_physical_names = HashSet::new();

        // Check outer field 'a'
        let field_a = result.field("a").unwrap();
        assert_has_column_mapping_metadata(field_a, &mut seen_ids, &mut seen_physical_names);

        // Check outer field 'nested'
        let field_nested = result.field("nested").unwrap();
        assert_has_column_mapping_metadata(field_nested, &mut seen_ids, &mut seen_physical_names);

        // Check nested fields
        let inner = unwrap_struct(&field_nested.data_type, "nested");
        let field_x = inner.field("x").unwrap();
        assert_has_column_mapping_metadata(field_x, &mut seen_ids, &mut seen_physical_names);
        let field_y = inner.field("y").unwrap();
        assert_has_column_mapping_metadata(field_y, &mut seen_ids, &mut seen_physical_names);

        // All 4 fields should have unique IDs and physical names
        assert_eq!(seen_ids.len(), 4);
        assert_eq!(seen_physical_names.len(), 4);
    }

    // ========================================================================
    // "Cursed" nested type tests - verify column mapping metadata is assigned
    // correctly for complex nested structures (arrays, maps, deeply nested)
    // ========================================================================

    /// Helper to verify a struct field has column mapping metadata (id and physical name).
    /// Also collects the id and physical name into the provided sets for uniqueness checking.
    fn assert_has_column_mapping_metadata(
        field: &StructField,
        seen_ids: &mut HashSet<i64>,
        seen_physical_names: &mut HashSet<String>,
    ) {
        let id_val = field.column_mapping_id().unwrap_or_else(|| {
            panic!(
                "Field '{}' should have a numeric column mapping ID",
                field.name
            )
        });
        assert!(
            seen_ids.insert(id_val),
            "Duplicate column mapping ID {id_val} on field '{}'",
            field.name
        );

        let physical_name = expect_physical_name(field)
            .unwrap_or_else(|e| panic!("Field '{}' should have physical name: {e}", field.name));
        assert!(
            seen_physical_names.insert(physical_name.clone()),
            "Duplicate physical name '{physical_name}' on field '{}'",
            field.name
        );
    }

    /// Helper to extract struct from a DataType, panicking with context if not a struct
    fn unwrap_struct<'a>(data_type: &'a DataType, context: &str) -> &'a StructType {
        match data_type {
            DataType::Struct(s) => s,
            _ => panic!("Expected Struct for {context}, got {data_type:?}"),
        }
    }

    #[test]
    fn test_assign_column_mapping_metadata_map_with_struct_key_and_value() {
        // Test: map<struct<k: int>, struct<v: int>>
        // Both key and value are structs that need column mapping metadata

        let key_struct = schema! { not_null "k": INTEGER };
        let value_struct = schema! { not_null "v": INTEGER };

        let map_type = MapType::new(key_struct, value_struct, true);

        let schema = schema! { nullable "my_map": (map_type) };

        let mut max_id = 0;
        let result = assign_column_mapping_metadata(&schema, &mut max_id, false).unwrap();

        // Should assign IDs to: my_map (1), k (2), v (3)
        assert_eq!(max_id, 3);

        let mut seen_ids = HashSet::new();
        let mut seen_physical_names = HashSet::new();

        // Check top-level map field
        let map_field = result.field("my_map").unwrap();
        assert_has_column_mapping_metadata(map_field, &mut seen_ids, &mut seen_physical_names);

        // Check key struct field
        if let DataType::Map(inner_map) = &map_field.data_type {
            let key_struct = unwrap_struct(inner_map.key_type(), "map key");
            let field_k = key_struct.field("k").unwrap();
            assert_has_column_mapping_metadata(field_k, &mut seen_ids, &mut seen_physical_names);

            // Check value struct field
            let value_struct = unwrap_struct(inner_map.value_type(), "map value");
            let field_v = value_struct.field("v").unwrap();
            assert_has_column_mapping_metadata(field_v, &mut seen_ids, &mut seen_physical_names);
        } else {
            panic!("Expected map type");
        }

        assert_eq!(seen_ids.len(), 3);
        assert_eq!(seen_physical_names.len(), 3);
    }

    /// A `file` column reserves the six ids after its own (one per sub-field), so the next column
    /// must not be assigned any of them.
    #[test]
    fn test_assign_column_mapping_metadata_file_reserves_subfield_ids() {
        let schema = schema! {
            nullable "f": (DataType::file_type()),
            nullable "next": LONG,
        };
        let mut max_id = 0;
        let result = assign_column_mapping_metadata(&schema, &mut max_id, false).unwrap();

        // `f` = 1, its sub-fields reserve 2..=7, so `next` = 8.
        assert_eq!(result.field("f").unwrap().column_mapping_id(), Some(1));
        assert_eq!(result.field("next").unwrap().column_mapping_id(), Some(8));
        assert_eq!(max_id, 8);
        // Recomputing the max from the annotated schema agrees with the allocator.
        assert_eq!(find_max_column_id_in_schema(&result), Some(8));
    }

    /// A `file` nested in a struct is reserved like a top-level one.
    #[test]
    fn test_assign_column_mapping_metadata_nested_file_reserves_subfield_ids() {
        let schema = schema! {
            nullable "outer": { nullable "f": (DataType::file_type()), nullable "x": LONG },
            nullable "next": LONG,
        };
        let mut max_id = 0;
        let result = assign_column_mapping_metadata(&schema, &mut max_id, false).unwrap();

        // outer = 1; (outer.f = 2, reserving 3..=8); outer.x = 9; next = 10.
        let outer = unwrap_struct(&result.field("outer").unwrap().data_type, "outer");
        assert_eq!(outer.field("f").unwrap().column_mapping_id(), Some(2));
        assert_eq!(outer.field("x").unwrap().column_mapping_id(), Some(9));
        assert_eq!(result.field("next").unwrap().column_mapping_id(), Some(10));
        assert_eq!(find_max_column_id_in_schema(&result), Some(max_id));
    }

    /// A `file` held in an array element or map value slot reserves the ids after the slot's id.
    #[test]
    fn test_assign_column_mapping_metadata_file_in_array_and_map_slots() {
        let schema = schema! {
            nullable "arr": (ArrayType::new(DataType::file_type(), true)),
            nullable "m": (MapType::new(DataType::STRING, DataType::file_type(), true)),
            nullable "next": LONG,
        };
        let mut max_id = 0;
        let result = assign_column_mapping_metadata(&schema, &mut max_id, true).unwrap();

        let nested_id = |name: &str, suffix: &str| -> i64 {
            let field = result.field(name).unwrap();
            let physical = expect_physical_name(field).unwrap();
            let Some(MetadataValue::Other(serde_json::Value::Object(obj))) = field
                .metadata()
                .get(ColumnMetadataKey::ColumnMappingNestedIds.as_ref())
            else {
                panic!("expected nested ids on `{name}`");
            };
            obj[&format!("{physical}.{suffix}")].as_i64().unwrap()
        };

        // Top-level fields first: arr = 1, m = 2, next = 3. Then the nested slots:
        // arr.element = 4 (reserving 5..=10), m.key = 11, m.value = 12 (reserving 13..=18).
        assert_eq!(result.field("next").unwrap().column_mapping_id(), Some(3));
        assert_eq!(nested_id("arr", "element"), 4);
        assert_eq!(nested_id("m", "key"), 11);
        assert_eq!(nested_id("m", "value"), 12);
        assert_eq!(max_id, 18);
        // Recomputing the max from the annotated schema agrees with the allocator.
        assert_eq!(find_max_column_id_in_schema(&result), Some(18));
    }

    /// The reservation respects the protocol's 32-bit cap on column mapping ids.
    #[test]
    fn test_reserve_file_subfield_ids_respects_protocol_max() {
        let mut max_id = 0;
        reserve_file_subfield_ids(
            &DataType::file_type(),
            MAX_COLUMN_MAPPING_ID - 6,
            &mut max_id,
        )
        .unwrap();
        assert_eq!(max_id, MAX_COLUMN_MAPPING_ID);

        let mut max_id = 0;
        assert_result_error_with_message(
            reserve_file_subfield_ids(
                &DataType::file_type(),
                MAX_COLUMN_MAPPING_ID - 5,
                &mut max_id,
            ),
            "32-bit",
        );
        // Other types reserve nothing.
        let mut max_id = 0;
        reserve_file_subfield_ids(&DataType::LONG, MAX_COLUMN_MAPPING_ID, &mut max_id).unwrap();
        assert_eq!(max_id, 0);
    }

    #[test]
    fn test_assign_column_mapping_metadata_array_with_struct_element() {
        // Test: array<struct<elem: int>>

        let elem_struct = schema! { not_null "elem": INTEGER };

        let array_type = ArrayType::new(elem_struct, true);

        let schema = schema! { nullable "my_array": (array_type) };

        let mut max_id = 0;
        let result = assign_column_mapping_metadata(&schema, &mut max_id, false).unwrap();

        // Should assign IDs to: my_array (1), elem (2)
        assert_eq!(max_id, 2);

        let mut seen_ids = HashSet::new();
        let mut seen_physical_names = HashSet::new();

        // Check top-level array field
        let array_field = result.field("my_array").unwrap();
        assert_has_column_mapping_metadata(array_field, &mut seen_ids, &mut seen_physical_names);

        // Check element struct field
        if let DataType::Array(inner_array) = &array_field.data_type {
            let elem_struct = unwrap_struct(inner_array.element_type(), "array element");
            let field_elem = elem_struct.field("elem").unwrap();
            assert_has_column_mapping_metadata(field_elem, &mut seen_ids, &mut seen_physical_names);
        } else {
            panic!("Expected array type");
        }

        assert_eq!(seen_ids.len(), 2);
        assert_eq!(seen_physical_names.len(), 2);
    }

    #[test]
    fn test_assign_column_mapping_metadata_double_nested_array() {
        // Test: array<array<struct<deep: int>>>

        let deep_struct = schema! { not_null "deep": INTEGER };

        let inner_array = ArrayType::new(deep_struct, true);
        let outer_array = ArrayType::new(inner_array, true);

        let schema = schema! { nullable "nested_arrays": (outer_array) };

        let mut max_id = 0;
        let result = assign_column_mapping_metadata(&schema, &mut max_id, false).unwrap();

        // Should assign IDs to: nested_arrays (1), deep (2)
        assert_eq!(max_id, 2);

        let mut seen_ids = HashSet::new();
        let mut seen_physical_names = HashSet::new();

        // Check top-level field
        let outer_field = result.field("nested_arrays").unwrap();
        assert_has_column_mapping_metadata(outer_field, &mut seen_ids, &mut seen_physical_names);

        // Navigate: array -> array -> struct -> field
        let DataType::Array(outer) = &outer_field.data_type else {
            panic!("Expected outer array type");
        };
        let DataType::Array(inner) = outer.element_type() else {
            panic!("Expected inner array type");
        };
        let deep_struct = unwrap_struct(inner.element_type(), "inner array element");
        let field_deep = deep_struct.field("deep").unwrap();
        assert_has_column_mapping_metadata(field_deep, &mut seen_ids, &mut seen_physical_names);

        assert_eq!(seen_ids.len(), 2);
        assert_eq!(seen_physical_names.len(), 2);
    }

    #[test]
    fn test_assign_column_mapping_metadata_array_map_array_struct_nesting() {
        // Test: array<map<array<struct<k: int>>, array<struct<v: int>>>>
        // Deeply nested array-map-array-struct combination

        let key_struct = schema! { not_null "k": INTEGER };
        let value_struct = schema! { not_null "v": INTEGER };

        let key_array = ArrayType::new(key_struct, true);
        let value_array = ArrayType::new(value_struct, true);

        let inner_map = MapType::new(key_array, value_array, true);

        let outer_array = ArrayType::new(inner_map, true);

        let schema = schema! { nullable "cursed": (outer_array) };

        let mut max_id = 0;
        let result = assign_column_mapping_metadata(&schema, &mut max_id, false).unwrap();

        // Should assign IDs to: cursed (1), k (2), v (3)
        assert_eq!(max_id, 3);

        let mut seen_ids = HashSet::new();
        let mut seen_physical_names = HashSet::new();

        // Check top-level field
        let cursed_field = result.field("cursed").unwrap();
        assert_has_column_mapping_metadata(cursed_field, &mut seen_ids, &mut seen_physical_names);

        // Navigate: array -> map -> key array -> struct -> field
        //                        -> value array -> struct -> field
        let DataType::Array(outer) = &cursed_field.data_type else {
            panic!("Expected outer array type");
        };
        let DataType::Map(inner_map) = outer.element_type() else {
            panic!("Expected map inside outer array");
        };

        // Check key path: array<struct<k>>
        let DataType::Array(key_arr) = inner_map.key_type() else {
            panic!("Expected array for map key");
        };
        let key_struct = unwrap_struct(key_arr.element_type(), "key array element");
        let field_k = key_struct.field("k").unwrap();
        assert_has_column_mapping_metadata(field_k, &mut seen_ids, &mut seen_physical_names);

        // Check value path: array<struct<v>>
        let DataType::Array(val_arr) = inner_map.value_type() else {
            panic!("Expected array for map value");
        };
        let val_struct = unwrap_struct(val_arr.element_type(), "value array element");
        let field_v = val_struct.field("v").unwrap();
        assert_has_column_mapping_metadata(field_v, &mut seen_ids, &mut seen_physical_names);

        assert_eq!(seen_ids.len(), 3);
        assert_eq!(seen_physical_names.len(), 3);
    }

    #[test]
    fn test_get_any_level_column_physical_name_success() {
        let inner = schema! {
            (StructField::not_null("y", DataType::INTEGER).add_metadata([
                (
                    ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
                    MetadataValue::String("col-inner-y".to_string()),
                ),
                (
                    ColumnMetadataKey::ColumnMappingId.as_ref(),
                    MetadataValue::Number(2),
                ),
            ])),
        };

        let schema = schema! {
            (StructField::nullable("a", inner).add_metadata([
                (
                    ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
                    MetadataValue::String("col-outer-a".to_string()),
                ),
                (
                    ColumnMetadataKey::ColumnMappingId.as_ref(),
                    MetadataValue::Number(1),
                ),
            ])),
        };

        // Top-level column
        let result = get_any_level_column_physical_name(
            &schema,
            &column_name!("a"),
            ColumnMappingMode::Name,
        )
        .unwrap();
        assert_eq!(result, ColumnName::new(["col-outer-a"]));
        assert_eq!(result.path().len(), 1);

        // Nested column
        let result = get_any_level_column_physical_name(
            &schema,
            &column_name!("a.y"),
            ColumnMappingMode::Name,
        )
        .unwrap();
        assert_eq!(result, ColumnName::new(["col-outer-a", "col-inner-y"]));
        assert_eq!(result.path().len(), 2);

        // No mapping mode returns logical names (annotations are ignored)
        let result = get_any_level_column_physical_name(
            &schema,
            &column_name!("a.y"),
            ColumnMappingMode::None,
        )
        .unwrap();
        assert_eq!(result, column_name!("a.y"));
        assert_eq!(result.path().len(), 2);
    }

    /// A `file` column's sub-fields have no column mapping annotations and keep their names.
    #[test]
    fn test_get_any_level_column_physical_name_file_sub_field() {
        let schema = StructType::new_unchecked([make_cm_field("f", 1, DataType::file_type())]);
        for mode in [ColumnMappingMode::Name, ColumnMappingMode::Id] {
            let result =
                get_any_level_column_physical_name(&schema, &column_name!("f.size"), mode).unwrap();
            let physical = schema.field("f").unwrap().physical_name(mode).to_string();
            assert_eq!(result, ColumnName::new([physical, "size".to_string()]));
        }
        let result = get_any_level_column_physical_name(
            &schema,
            &column_name!("f.size"),
            ColumnMappingMode::None,
        )
        .unwrap();
        assert_eq!(result, column_name!("f.size"));
    }

    #[test]
    fn test_get_any_level_column_physical_name_errors() {
        let schema = schema! { not_null "a": INTEGER };

        // Non-existent top-level column
        let result = get_any_level_column_physical_name(
            &schema,
            &column_name!("nonexistent"),
            ColumnMappingMode::None,
        );
        assert!(result.is_err());

        // Nested path on a non-struct field
        let result = get_any_level_column_physical_name(
            &schema,
            &column_name!("a.b"),
            ColumnMappingMode::None,
        );
        assert!(result.is_err());
    }

    #[rstest::rstest]
    // physicalName present, id missing → id error
    #[case::missing_id(true, false, "delta.columnMapping.id")]
    // id present, physicalName missing → physicalName error
    #[case::missing_physical_name(false, true, "delta.columnMapping.physicalName")]
    // both missing → physicalName checked first, so physicalName error
    #[case::missing_both(false, false, "delta.columnMapping.physicalName")]
    fn test_get_any_level_column_physical_name_missing_annotations(
        #[case] has_physical_name: bool,
        #[case] has_id: bool,
        #[case] expected_err: &str,
    ) {
        let mut inner_field = StructField::not_null("y", DataType::INTEGER);
        if has_physical_name {
            inner_field = inner_field.add_metadata([(
                ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
                MetadataValue::String("col-inner-y".to_string()),
            )]);
        }
        if has_id {
            inner_field = inner_field.add_metadata([(
                ColumnMetadataKey::ColumnMappingId.as_ref(),
                MetadataValue::Number(2),
            )]);
        }

        let inner = schema! {
            (inner_field),
        };
        let schema = schema! {
            (StructField::nullable("a", inner).add_metadata([
                (
                    ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
                    MetadataValue::String("col-outer-a".to_string()),
                ),
                (
                    ColumnMetadataKey::ColumnMappingId.as_ref(),
                    MetadataValue::Number(1),
                ),
            ])),
        };

        let err = get_any_level_column_physical_name(
            &schema,
            &column_name!("a.y"),
            ColumnMappingMode::Name,
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.contains(expected_err),
            "Expected error containing '{expected_err}', got: {err}"
        );
    }

    #[rstest::rstest]
    #[case::string_value(Some(MetadataValue::String("col-x".into())), Some("col-x"))]
    #[case::missing(None /* annotation */, None /* expected(None means error) */)]
    #[case::wrong_type_number(Some(MetadataValue::Number(7)), None /* expected(None means error) */)]
    #[case::wrong_type_boolean(Some(MetadataValue::Boolean(true)), None /* expected(None means error) */)]
    #[case::wrong_type_other(
        Some(MetadataValue::Other(serde_json::Value::from("col-x"))),
        None /* expected(None means error) */,
    )]
    fn test_expect_physical_name(
        #[case] annotation: Option<MetadataValue>,
        #[case] expected: Option<&str>,
    ) {
        let field =
            StructField::nullable("a", DataType::INTEGER).fold_with(annotation, |field, value| {
                field.add_metadata([(ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(), value)])
            });
        let result = expect_physical_name(&field);
        match expected {
            Some(expected) => assert_eq!(result.unwrap(), expected),
            None => assert_result_error_with_message(
                result,
                "Expect field 'a' to have a physical name annotation",
            ),
        }
    }

    #[test]
    fn validate_schema_column_mapping_error_includes_full_path() {
        let schema = test_deep_nested_schema_missing_leaf_cm();
        let err = validate_schema_column_mapping(&schema, ColumnMappingMode::Name)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("top.`<array element>`.mid_field.`<map value>`.leaf"),
            "Expected full nested path in error, got: {err}"
        );
    }

    #[test]
    fn physical_to_logical_no_mapping() {
        let schema = schema! {
            not_null "id": INTEGER,
            nullable "name": STRING,
        };
        let physical_col = column_name!("id");
        let (logical, data_type) = physical_to_logical_column_name_and_type(
            &schema,
            &physical_col,
            ColumnMappingMode::None,
        )
        .unwrap();
        assert_eq!(logical, column_name!("id"));
        assert_eq!(data_type, DataType::INTEGER);
    }

    #[test]
    fn physical_to_logical_with_name_mapping() {
        let field = StructField::not_null("user_id", DataType::INTEGER).with_metadata([(
            "delta.columnMapping.physicalName".to_string(),
            MetadataValue::String("col-abc-123".to_string()),
        )]);
        let schema = schema! { (field) };

        let physical_col = ColumnName::new(["col-abc-123"]);
        let (logical, data_type) = physical_to_logical_column_name_and_type(
            &schema,
            &physical_col,
            ColumnMappingMode::Name,
        )
        .unwrap();
        assert_eq!(logical, column_name!("user_id"));
        assert_eq!(data_type, DataType::INTEGER);
    }

    #[test]
    fn physical_to_logical_not_found() {
        let schema = schema! { not_null "id": INTEGER };
        let physical_col = column_name!("nonexistent");
        let result = physical_to_logical_column_name_and_type(
            &schema,
            &physical_col,
            ColumnMappingMode::None,
        );
        assert_result_error_with_message(result, "not found in schema");
    }

    #[test]
    fn physical_to_logical_nested_struct_with_mapping() {
        let inner_field = StructField::nullable("city", DataType::STRING).with_metadata([(
            "delta.columnMapping.physicalName".to_string(),
            MetadataValue::String("col-inner-456".to_string()),
        )]);
        let inner_struct = schema! { (inner_field) };
        let outer_field = StructField::nullable("address", inner_struct).with_metadata([(
            "delta.columnMapping.physicalName".to_string(),
            MetadataValue::String("col-outer-123".to_string()),
        )]);
        let schema = schema! { (outer_field) };

        let physical_col = ColumnName::new(["col-outer-123", "col-inner-456"]);
        let (logical, data_type) = physical_to_logical_column_name_and_type(
            &schema,
            &physical_col,
            ColumnMappingMode::Name,
        )
        .unwrap();
        assert_eq!(logical, column_name!("address.city"));
        assert_eq!(data_type, DataType::STRING);
    }

    #[test]
    fn physical_to_logical_non_struct_intermediate_errors() {
        let schema = schema! { not_null "id": INTEGER };
        let physical_col = column_name!("id.nested");
        let result = physical_to_logical_column_name_and_type(
            &schema,
            &physical_col,
            ColumnMappingMode::None,
        );
        assert_result_error_with_message(result, "is not a struct or `file` type");
    }

    // === find_max_column_id_in_schema tests ===

    fn field_with_id(name: &str, ty: impl Into<DataType>, id: i64) -> StructField {
        let mut f = StructField::nullable(name, ty);
        f.metadata.insert(
            ColumnMetadataKey::ColumnMappingId.as_ref().into(),
            MetadataValue::Number(id),
        );
        f
    }

    #[test]
    fn find_max_column_id_empty_schema_is_none() {
        let schema = schema! { nullable "a": STRING };
        assert_eq!(find_max_column_id_in_schema(&schema), None);
    }

    #[test]
    fn find_max_column_id_top_level_only() {
        let schema = schema! {
            (field_with_id("a", DataType::STRING, 1)),
            (field_with_id("b", DataType::INTEGER, 3)),
            (field_with_id("c", DataType::STRING, 2)),
        };
        assert_eq!(find_max_column_id_in_schema(&schema), Some(3));
    }

    #[test]
    fn find_max_column_id_nested_struct() {
        let inner = schema! {
            (field_with_id("x", DataType::STRING, 7)),
            (field_with_id("y", DataType::STRING, 5)),
        };
        let schema = schema! {
            (field_with_id("outer", inner, 2)),
            (field_with_id("sibling", DataType::STRING, 3)),
        };
        assert_eq!(find_max_column_id_in_schema(&schema), Some(7));
    }

    #[test]
    fn find_max_column_id_array_and_map_recurse_into_element_types() {
        let array_elem_struct = ArrayType::new(
            schema! { (field_with_id("deep", DataType::STRING, 42)) },
            true,
        );
        let map_ty = MapType::new(
            DataType::STRING,
            schema! { (field_with_id("inside", DataType::STRING, 9)) },
            false,
        );
        let schema = schema! {
            (field_with_id("arr", array_elem_struct, 1)),
            (field_with_id("m", map_ty, 2)),
        };
        assert_eq!(find_max_column_id_in_schema(&schema), Some(42));
    }

    #[test]
    fn find_max_column_id_map_with_struct_key_recurses() {
        let key_struct = schema! { (field_with_id("key_id", DataType::INTEGER, 17)) };
        let value_struct = schema! { (field_with_id("val_id", DataType::INTEGER, 11)) };
        let map_ty = MapType::new(key_struct, value_struct, false);
        let schema = schema! { (field_with_id("m", map_ty, 1)) };
        // Max should come from the key struct's `key_id = 17`, beating value's 11 and
        // top-level's 1.
        assert_eq!(find_max_column_id_in_schema(&schema), Some(17));
    }

    /// Every inner variant field carries a cm.id so the assertion proves all three are walked,
    /// not just one. The `shred=23` is the max and beats `metadata=10`, `value=20`, and
    /// top-level `v=4`.
    #[test]
    fn find_max_column_id_variant_recurses_into_inner_fields() {
        let variant = DataType::Variant(Box::new(schema! {
            (field_with_id("metadata", DataType::BINARY, 10)),
            (field_with_id("value", DataType::BINARY, 20)),
            (field_with_id("shred", DataType::STRING, 23)),
        }));
        let schema = schema! { (field_with_id("v", variant, 4)) };
        assert_eq!(find_max_column_id_in_schema(&schema), Some(23));
    }

    /// Nested-ids JSON entries (assigned to element/key/value of Array/Map) are real column-mapping
    /// ids and must beat the per-field `delta.columnMapping.id` when larger.
    #[test]
    fn find_max_column_id_picks_up_nested_ids_metadata() {
        let mut field = field_with_id(
            "m",
            MapType::new(DataType::INTEGER, DataType::INTEGER, false),
            1,
        );
        field.metadata.insert(
            ColumnMetadataKey::ColumnMappingNestedIds.as_ref().into(),
            MetadataValue::Other(serde_json::json!({
                "m.key":   2,
                "m.value": 99,
            })),
        );
        let schema = schema! { (field) };
        assert_eq!(find_max_column_id_in_schema(&schema), Some(99));
    }
}
