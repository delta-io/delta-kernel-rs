//! Schema diffing implementation for Delta Lake schemas
//!
//! This module provides functionality to compute differences between two schemas
//! using field IDs as the primary mechanism for identifying fields across schema versions.
//! Supports nested field comparison within structs, arrays, and maps.
//!
//! # Examples
//!
//! Each field is matched by its column mapping ID, so the diff reports what happened to the
//! field, not what happened to its name:
//!
//! - **Rename:** `a` (ID 1) becomes `b` (ID 1). The diff has one update, `Renamed`.
//! - **Nullability:** `a` (ID 1) goes from non-nullable to nullable. The diff has one update,
//!   `NullabilityLoosened`. The other direction is `NullabilityTightened`.
//! - **Add or drop:** a field with a new ID is in `added_fields`. An ID that is missing from the
//!   new schema is in `removed_fields`.
//! - **Parent change:** `s1.x` (ID 3) becomes `s2.x` (ID 3). The diff has one update,
//!   `ParentChanged`. Changing the order of fields in the same parent is not a change.
//!
//! The diff only reports changes. It does not decide if a change is allowed. The one exception
//! is [`SchemaDiff::has_breaking_changes`], which uses `is_breaking_change`.
//!
//! # Segments
//!
//! A segment is one part of a column path, such as `s`, `x`, `element`, `key` or `value` in
//! `s.x`, `a.element` and `m.value`. This is the same meaning as in [`ColumnName`]. It is not
//! related to a log segment.

use std::collections::{HashMap, HashSet};

use super::{
    ColumnName, DataType, MakePhysical, MetadataKey, MetadataValue, StructField, StructType,
};
use crate::KernelError;
use crate::expressions::joined_column_name;
use crate::table_features::ColumnMappingMode;

/// Represents the difference between two schemas
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct SchemaDiff {
    /// Fields that were added in the new schema. A common field whose parent changed to a new
    /// field is in `updated_fields`. A field added inside that common field is not listed,
    /// because it is in the subtree of the added field.
    pub(crate) added_fields: Vec<UnmatchedField>,
    /// Fields that were removed from the original schema. A common field whose parent was a
    /// removed field is in `updated_fields`. A field removed from that common field is not listed,
    /// because it was in the subtree of the removed field.
    pub(crate) removed_fields: Vec<UnmatchedField>,
    /// Fields that were modified between schemas
    pub(crate) updated_fields: Vec<UpdatedField>,
    /// Whether the diff contains breaking changes (computed once during construction)
    breaking_changes: bool,
}

/// A field, at any nesting level, that exists in only one of the two schemas: an added or a
/// removed field.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct UnmatchedField {
    /// The field that was added or removed
    pub(crate) field: StructField,
    /// The path to this field (e.g., column_name!("user.address.street"))
    pub(crate) path: ColumnName,
}

/// Represents an update to a field between two schema versions
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct UpdatedField {
    /// The field as it existed in the original schema
    pub(crate) before: StructField,
    /// The field as it exists in the new schema
    pub(crate) after: StructField,
    /// The path to this field in the original schema
    pub(crate) before_path: ColumnName,
    /// The path to this field (e.g., column_name!("user.address.street"))
    pub(crate) path: ColumnName,
    /// The changes to the field, in this order: `Renamed`, a change of the field's nullability,
    /// `ParentChanged`, the changes inside its type (see [`FieldChangeKind`]),
    /// `MetadataChanged`.
    pub(crate) changes: Vec<FieldChangeKind>,
}

/// One change to an [`UpdatedField`].
///
/// The changes inside the field's type stop at the next nested struct, whose fields have their
/// own updates. `position` is the place of the change inside the field's type, as the
/// [`DataTypePathStep`]s from the field, empty for the field's own type. The changes inside a
/// type are ordered so that the changes inside an array element, map key, or map value come
/// before the change at the container: for an array, the changes inside the element, then the
/// element's nullability; for a map, the changes inside the key, then those inside the value,
/// then the value's nullability.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum FieldChangeKind {
    /// The field's name changed; its physical name stayed the same.
    Renamed,
    /// The field became nullable.
    NullabilityLoosened,
    /// The field became non-nullable.
    NullabilityTightened,
    /// The field's metadata changed, apart from column mapping and Parquet field ID annotations.
    MetadataChanged,
    /// The type at `position` changed from `before` to `after`. The two types are different
    /// primitive types or differ in kind (for example a struct and an array); a pair of arrays,
    /// maps, or structs is compared inside instead.
    TypeChanged {
        position: Vec<DataTypePathStep>,
        before: DataType,
        after: DataType,
    },
    /// The array element or map value at `position` became nullable.
    ContainerNullabilityLoosened { position: Vec<DataTypePathStep> },
    /// The array element or map value at `position` became non-nullable.
    ContainerNullabilityTightened { position: Vec<DataTypePathStep> },
    /// The field moved to a different parent field or container position.
    ParentChanged,
}

/// One step from a type into an array's element or a map's key or value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DataTypePathStep {
    /// The element of an array.
    ArrayElement,
    /// The key of a map.
    MapKey,
    /// The value of a map.
    MapValue,
}

impl DataTypePathStep {
    #[allow(dead_code)]
    /// Returns the name of this step in a column path: `element`, `key`, or `value`.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::ArrayElement => "element",
            Self::MapKey => "key",
            Self::MapValue => "value",
        }
    }
}

/// Errors that can occur during schema diffing
#[derive(Debug, thiserror::Error)]
pub(crate) enum SchemaDiffError {
    /// A schema is not valid for column mapping. `source` is the error of the validator that
    /// also checks the schema of every table version.
    #[error("Invalid schema {side} the change: {source}")]
    InvalidSchema {
        side: SchemaSide,
        source: KernelError,
    },
    /// A field has no column mapping ID. The validation exempts only metadata columns, which a
    /// table schema does not hold.
    #[error("Field at path '{path}' is missing column mapping ID")]
    MissingFieldId { path: ColumnName },
    #[error(
        "Field with ID {field_id} at path '{path}' has inconsistent physical names: '{before}' -> '{after}'. Physical names must not change for the same field ID."
    )]
    PhysicalNameChanged {
        field_id: i64,
        path: ColumnName,
        before: String,
        after: String,
    },
}

impl From<SchemaDiffError> for KernelError {
    /// An invalid schema yields the validator's error unchanged; every other error becomes a
    /// schema error with its message.
    ///
    /// The conversion drops which schema is invalid on purpose. It serves callers whose schema
    /// before the change has already passed validation, so the invalid schema is the one after,
    /// and the validator's message reaches the user as it is. A caller that needs the side reads
    /// it from [`SchemaDiffError::InvalidSchema`].
    fn from(error: SchemaDiffError) -> Self {
        match error {
            SchemaDiffError::InvalidSchema { source, .. } => source,
            error => KernelError::schema(error.to_string()),
        }
    }
}

/// Which of the two schemas of a [`SchemaDiffError::InvalidSchema`] is invalid.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
#[strum(serialize_all = "lowercase")]
pub(crate) enum SchemaSide {
    Before,
    After,
}

impl SchemaDiff {
    /// Computes the difference between two schemas of a table with column mapping, matching
    /// fields by their column mapping field ID.
    ///
    /// Each schema is first checked with the same validation that the schema of every table
    /// version passes: every field has a field ID and a physical name, no field ID occurs twice,
    /// and the fields of a struct have distinct physical names. Errors come in this order: the
    /// schema before is invalid, the schema after is invalid, a field without a field ID, then
    /// physical name changes.
    pub(crate) fn try_new(
        before: &StructType,
        after: &StructType,
    ) -> Result<Self, SchemaDiffError> {
        for (side, schema) in [(SchemaSide::Before, before), (SchemaSide::After, after)] {
            // `name` and `id` mode validate the column mapping annotations alike.
            MakePhysical::validate_read_column_mapping(ColumnMappingMode::Name, schema)
                .map_err(|source| SchemaDiffError::InvalidSchema { side, source })?;
        }
        compute_schema_diff(before, after)
    }

    #[cfg_attr(not(test), allow(dead_code))]
    /// Returns true if there are no differences between the schemas
    pub(crate) fn is_empty(&self) -> bool {
        self.added_fields.is_empty()
            && self.removed_fields.is_empty()
            && self.updated_fields.is_empty()
    }

    #[cfg_attr(not(test), allow(dead_code))]
    /// Returns the total number of changes
    pub(crate) fn change_count(&self) -> usize {
        self.added_fields.len() + self.removed_fields.len() + self.updated_fields.len()
    }

    #[cfg_attr(not(test), allow(dead_code))]
    /// Returns true if the diff has an added non-nullable field, or an update with a breaking
    /// change (see `is_breaking_change`).
    pub(crate) fn has_breaking_changes(&self) -> bool {
        self.breaking_changes
    }

    #[cfg_attr(not(test), allow(dead_code))]
    /// Get all changes at the top level only (fields with path length of 1)
    pub(crate) fn top_level_changes(
        &self,
    ) -> (
        Vec<&UnmatchedField>,
        Vec<&UnmatchedField>,
        Vec<&UpdatedField>,
    ) {
        let added = self
            .added_fields
            .iter()
            .filter(|f| f.path.path().len() == 1)
            .collect();
        let removed = self
            .removed_fields
            .iter()
            .filter(|f| f.path.path().len() == 1)
            .collect();
        let updated = self
            .updated_fields
            .iter()
            .filter(|f| f.path.path().len() == 1)
            .collect();
        (added, removed, updated)
    }

    #[cfg_attr(not(test), allow(dead_code))]
    /// Get all changes at nested levels only (fields with path length > 1)
    pub(crate) fn nested_changes(
        &self,
    ) -> (
        Vec<&UnmatchedField>,
        Vec<&UnmatchedField>,
        Vec<&UpdatedField>,
    ) {
        let added = self
            .added_fields
            .iter()
            .filter(|f| f.path.path().len() > 1)
            .collect();
        let removed = self
            .removed_fields
            .iter()
            .filter(|f| f.path.path().len() > 1)
            .collect();
        let updated = self
            .updated_fields
            .iter()
            .filter(|f| f.path.path().len() > 1)
            .collect();
        (added, removed, updated)
    }
}

/// Internal representation of a field with its path and ID
#[derive(Debug, Clone)]
struct FieldWithPath {
    field: StructField,
    path: ColumnName,
    field_id: i64,
    parent: FieldParent,
}

/// The location of a field: the ID of its nearest enclosing field (`None` at the root)
/// and the container segments (`element`, `key`, `value`) between that field and the field.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
struct FieldParent {
    field_id: Option<i64>,
    container_segments: Vec<&'static str>,
}

impl FieldParent {
    fn with_segment(&self, segment: &'static str) -> Self {
        let mut parent = self.clone();
        parent.container_segments.push(segment);
        parent
    }
}

/// Computes the difference between two schemas using field IDs for identification
///
/// Fields are matched by their field ID rather than name, allowing detection of renames at any
/// nesting level within structs, arrays, and maps.
///
/// Both schemas must have passed the validation that [`SchemaDiff::try_new`] runs first. That
/// validation guarantees physical names and unique field IDs; on other schemas the result can be
/// wrong without an error.
///
/// # Arguments
/// * `before` - The before/original schema
/// * `after` - The after/new schema to compare against
///
/// # Returns
/// A `SchemaDiff` describing all changes including nested fields, or
/// [`SchemaDiffError::MissingFieldId`] for a field without a field ID, or
/// [`SchemaDiffError::PhysicalNameChanged`] for a field ID whose physical name changes
fn compute_schema_diff(
    before: &StructType,
    after: &StructType,
) -> Result<SchemaDiff, SchemaDiffError> {
    // Collect all fields with their paths from both schemas
    let root = ColumnName::default();
    let root_parent = FieldParent::default();
    let mut before_fields = Vec::new();
    collect_all_fields_with_paths(before, &root, &root_parent, &mut before_fields)?;
    let mut after_fields = Vec::new();
    collect_all_fields_with_paths(after, &root, &root_parent, &mut after_fields)?;

    // Build maps by field ID
    let before_by_id = build_field_map_by_id(&before_fields);
    let after_by_id = build_field_map_by_id(&after_fields);

    let before_field_ids: HashSet<i64> = before_by_id.keys().cloned().collect();
    let after_field_ids: HashSet<i64> = after_by_id.keys().cloned().collect();

    // Find added, removed, and potentially updated fields
    let added_ids: Vec<i64> = after_field_ids
        .difference(&before_field_ids)
        .cloned()
        .collect();
    let removed_ids: Vec<i64> = before_field_ids
        .difference(&after_field_ids)
        .cloned()
        .collect();
    let common_ids: Vec<i64> = before_field_ids
        .intersection(&after_field_ids)
        .cloned()
        .collect();

    // Collect added fields
    let added_fields: Vec<UnmatchedField> = added_ids
        .into_iter()
        .map(|id| {
            let field_with_path = &after_by_id[&id];
            UnmatchedField {
                field: field_with_path.field.clone(),
                path: field_with_path.path.clone(),
            }
        })
        .collect();

    // Filter out nested fields whose parent was also added
    // Example: If "user" struct was added, don't also report "user.name", "user.email", etc.
    let added_fields = filter_ancestor_fields(added_fields);

    // Collect removed fields
    let removed_fields: Vec<UnmatchedField> = removed_ids
        .into_iter()
        .map(|id| {
            let field_with_path = &before_by_id[&id];
            UnmatchedField {
                field: field_with_path.field.clone(),
                path: field_with_path.path.clone(),
            }
        })
        .collect();

    // Filter out nested fields whose parent was also removed
    // Example: If "user" struct was removed, don't also report "user.name", "user.email", etc.
    let removed_fields = filter_ancestor_fields(removed_fields);

    // Check for updates in common fields
    let mut updated_fields = Vec::new();
    for id in common_ids {
        let before_field_with_path = &before_by_id[&id];
        let after_field_with_path = &after_by_id[&id];

        // A common field has an added or removed ancestor only if it or an ancestor moved. Only
        // the field whose own parent changed is reported as `ParentChanged`.
        if let Some(field_update) =
            compute_field_update(before_field_with_path, after_field_with_path)?
        {
            updated_fields.push(field_update);
        }
    }

    // Compute whether there are breaking changes
    let has_breaking_changes =
        compute_has_breaking_changes(&added_fields, &removed_fields, &updated_fields);

    Ok(SchemaDiff {
        added_fields,
        removed_fields,
        updated_fields,
        breaking_changes: has_breaking_changes,
    })
}

/// Helper function to check if a change is breaking
fn is_breaking_change(change: &FieldChangeKind) -> bool {
    matches!(
        change,
        FieldChangeKind::TypeChanged { .. }
            | FieldChangeKind::NullabilityTightened
            | FieldChangeKind::ContainerNullabilityTightened { .. }
            | FieldChangeKind::MetadataChanged
            | FieldChangeKind::ParentChanged
    )
}

/// Computes whether the diff contains breaking changes
fn compute_has_breaking_changes(
    added_fields: &[UnmatchedField],
    _removed_fields: &[UnmatchedField],
    updated_fields: &[UpdatedField],
) -> bool {
    // Removed fields are safe - existing data files remain valid, queries referencing
    // removed fields will fail at query time but data integrity is maintained
    // Adding a non-nullable (required) field is breaking - existing data won't have values
    added_fields.iter().any(|add| !add.field.nullable)
        // Certain update types are breaking (type changes, nullability tightening, etc.)
        || updated_fields.iter().any(|update| {
            update
                .changes
                .iter()
                .any(is_breaking_change)
        })
}

/// Filters field changes by removing descendants of already-reported ancestors.
///
/// A field is dropped if any of its ancestors is also present in the input:
/// reporting both would be redundant.
/// Two fields that merely share a common ancestor not present in the input
/// are both kept.
///
/// The algorithm is O(n * d) where n is the number of fields and d is max path depth:
/// 1. Put all paths in a HashSet for O(1) lookup
/// 2. For each field, walk up its parent chain
/// 3. Keep only fields with no ancestor present in the set
fn filter_ancestor_fields(fields: Vec<UnmatchedField>) -> Vec<UnmatchedField> {
    // Build a set of all paths for O(1) lookup (owned to avoid lifetime issues)
    let all_paths: HashSet<ColumnName> = fields.iter().map(|f| f.path.clone()).collect();

    // Filter to keep only fields whose ancestors are NOT in the set
    fields
        .into_iter()
        .filter(|field_change| !has_added_ancestor(&field_change.path, &all_paths))
        .collect()
}

/// Checks if a field path has a parent in the given set of ancestor paths.
///
/// Returns true if any path in `added_ancestor_paths` is a prefix of `path`.
/// For example, "user" is an ancestor of "user.name" and "user.address.street".
///
/// This implementation walks up the parent chain of `path`, checking at each level
/// if that parent exists in the set. This is O(depth) instead of O(N * depth) where
/// N is the number of ancestor paths.
fn has_added_ancestor(path: &ColumnName, added_ancestor_paths: &HashSet<ColumnName>) -> bool {
    let mut curr = path.parent();
    while let Some(parent) = curr {
        if added_ancestor_paths.contains(&parent) {
            return true;
        }
        curr = parent.parent();
    }
    false
}

/// Checks that the two versions of the field with one field ID have the same physical name.
fn validate_physical_name(
    before: &FieldWithPath,
    after: &FieldWithPath,
) -> Result<(), SchemaDiffError> {
    let before_physical = before.field.physical_name(ColumnMappingMode::Name);
    let after_physical = after.field.physical_name(ColumnMappingMode::Name);
    if before_physical == after_physical {
        return Ok(());
    }
    Err(SchemaDiffError::PhysicalNameChanged {
        field_id: before.field_id,
        path: after.path.clone(),
        before: before_physical.to_string(),
        after: after_physical.to_string(),
    })
}

/// Recursively collects all reachable struct fields from a data type with their paths
///
/// This helper function handles deep nesting like `array<array<struct<...>>>` or
/// `map<array<struct<...>>, array<struct<...>>>` by recursing through container layers.
fn collect_fields_from_datatype(
    data_type: &DataType,
    parent_path: &ColumnName,
    parent: &FieldParent,
    out: &mut Vec<FieldWithPath>,
) -> Result<(), SchemaDiffError> {
    match data_type {
        DataType::Struct(struct_type) => {
            // Collect fields from this struct
            collect_all_fields_with_paths(struct_type, parent_path, parent, out)?;
        }
        DataType::Array(array_type) => {
            // TODO: Add IcebergCompatV2 support - check that array nested field IDs remain stable
            // For IcebergCompatV2, arrays should have a field ID on the array itself and nested
            // field IDs must not be added or removed (they must stay the same across versions).
            // See: https://github.com/delta-io/delta/blob/master/PROTOCOL.md#writer-requirements-for-icebergcompatv2

            // For arrays, we use "element" as the path segment and recurse into element type
            let element_path = joined_column_name!(parent_path, "element");
            collect_fields_from_datatype(
                array_type.element_type(),
                &element_path,
                &parent.with_segment("element"),
                out,
            )?;
        }
        DataType::Map(map_type) => {
            // TODO: Add IcebergCompatV2 support - check that map nested field IDs remain stable
            // For IcebergCompatV2, maps should have field IDs on key/value and nested field IDs
            // must not be added or removed (they must stay the same across versions).
            // See: https://github.com/delta-io/delta/blob/master/PROTOCOL.md#writer-requirements-for-icebergcompatv2

            // For maps, we use "key" and "value" as path segments and recurse into both types
            let key_path = joined_column_name!(parent_path, "key");
            collect_fields_from_datatype(
                map_type.key_type(),
                &key_path,
                &parent.with_segment("key"),
                out,
            )?;

            let value_path = joined_column_name!(parent_path, "value");
            collect_fields_from_datatype(
                map_type.value_type(),
                &value_path,
                &parent.with_segment("value"),
                out,
            )?;
        }
        _ => {
            // Primitive types don't have nested fields
        }
    }
    Ok(())
}

/// Recursively collects all struct fields with their paths from a schema
fn collect_all_fields_with_paths(
    schema: &StructType,
    parent_path: &ColumnName,
    parent: &FieldParent,
    out: &mut Vec<FieldWithPath>,
) -> Result<(), SchemaDiffError> {
    for field in schema.fields() {
        let field_path = parent_path.join(&ColumnName::new([field.name()]));

        let Some(field_id) = field.column_mapping_id() else {
            return Err(SchemaDiffError::MissingFieldId { path: field_path });
        };

        out.push(FieldWithPath {
            field: field.clone(),
            path: field_path.clone(),
            field_id,
            parent: parent.clone(),
        });

        // Recursively collect nested struct fields from the field's data type
        let child_parent = FieldParent {
            field_id: Some(field_id),
            container_segments: Vec::new(),
        };
        collect_fields_from_datatype(field.data_type(), &field_path, &child_parent, out)?;
    }
    Ok(())
}

/// Builds a map from field ID to FieldWithPath. After validation, a field ID occurs at most once.
fn build_field_map_by_id(fields: &[FieldWithPath]) -> HashMap<i64, FieldWithPath> {
    fields
        .iter()
        .map(|field_with_path| (field_with_path.field_id, field_with_path.clone()))
        .collect()
}

/// Computes the update for two fields with the same ID, if they differ
fn compute_field_update(
    before: &FieldWithPath,
    after: &FieldWithPath,
) -> Result<Option<UpdatedField>, SchemaDiffError> {
    let mut changes = Vec::new();

    // Check for name change (rename)
    if before.field.name() != after.field.name() {
        changes.push(FieldChangeKind::Renamed);
    }

    // Check for nullability change - distinguish between tightening and loosening
    if let Some(change) =
        check_field_nullability_change(before.field.nullable, after.field.nullable)
    {
        changes.push(change);
    }

    // A field must keep the same parent field and container position
    if before.parent != after.parent {
        changes.push(FieldChangeKind::ParentChanged);
    }

    // Validate physical name consistency
    validate_physical_name(before, after)?;

    // Check for type change (including container changes)
    compare_types(
        before.field.data_type(),
        after.field.data_type(),
        &mut Vec::new(),
        &mut changes,
    );

    // Check for metadata changes (excluding column mapping metadata)
    if has_metadata_changes(&before.field, &after.field) {
        changes.push(FieldChangeKind::MetadataChanged);
    }

    // If no changes detected, return None
    if changes.is_empty() {
        return Ok(None);
    }

    Ok(Some(UpdatedField {
        before: before.field.clone(),
        after: after.field.clone(),
        before_path: before.path.clone(),
        path: after.path.clone(), // Use the new path in case of renames
        changes,
    }))
}

/// Checks for field nullability changes.
///
/// Returns:
/// - `Some(FieldChangeKind::NullabilityLoosened)` if nullability was relaxed (false -> true)
/// - `Some(FieldChangeKind::NullabilityTightened)` if nullability was restricted (true -> false)
/// - `None` if nullability didn't change
fn check_field_nullability_change(
    before_nullable: bool,
    after_nullable: bool,
) -> Option<FieldChangeKind> {
    match (before_nullable, after_nullable) {
        (false, true) => Some(FieldChangeKind::NullabilityLoosened),
        (true, false) => Some(FieldChangeKind::NullabilityTightened),
        (true, true) | (false, false) => None,
    }
}

/// Compares two types through arrays and maps and appends each change to `changes`, in the order
/// that [`FieldChangeKind`] describes. A pair of structs is not compared: their fields are
/// matched by their own field IDs.
fn compare_types(
    before: &DataType,
    after: &DataType,
    position: &mut Vec<DataTypePathStep>,
    changes: &mut Vec<FieldChangeKind>,
) {
    match (before, after) {
        (DataType::Struct(_), DataType::Struct(_)) => {}
        (DataType::Array(before), DataType::Array(after)) => {
            position.push(DataTypePathStep::ArrayElement);
            compare_types(
                before.element_type(),
                after.element_type(),
                position,
                changes,
            );
            push_container_nullability_change(
                before.contains_null(),
                after.contains_null(),
                position,
                changes,
            );
            position.pop();
        }
        (DataType::Map(before), DataType::Map(after)) => {
            position.push(DataTypePathStep::MapKey);
            compare_types(before.key_type(), after.key_type(), position, changes);
            position.pop();
            position.push(DataTypePathStep::MapValue);
            compare_types(before.value_type(), after.value_type(), position, changes);
            push_container_nullability_change(
                before.value_contains_null(),
                after.value_contains_null(),
                position,
                changes,
            );
            position.pop();
        }
        (before, after) if before == after => {}
        (before, after) => changes.push(FieldChangeKind::TypeChanged {
            position: position.clone(),
            before: before.clone(),
            after: after.clone(),
        }),
    }
}

fn push_container_nullability_change(
    before: bool,
    after: bool,
    position: &[DataTypePathStep],
    changes: &mut Vec<FieldChangeKind>,
) {
    match (before, after) {
        (false, true) => changes.push(FieldChangeKind::ContainerNullabilityLoosened {
            position: position.to_vec(),
        }),
        (true, false) => changes.push(FieldChangeKind::ContainerNullabilityTightened {
            position: position.to_vec(),
        }),
        (true, true) | (false, false) => {}
    }
}

/// Checks if two fields have different metadata (excluding column mapping metadata)
fn has_metadata_changes(before: &StructField, after: &StructField) -> bool {
    // Instead of returning a HashMap of references, we'll compare directly
    let before_filtered: HashMap<MetadataKey, MetadataValue> = before
        .metadata
        .iter()
        .filter(|(key, _)| {
            !key.as_str().starts_with("delta.columnMapping")
                && !key.as_str().starts_with("parquet.field")
        })
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();

    let after_filtered: HashMap<MetadataKey, MetadataValue> = after
        .metadata
        .iter()
        .filter(|(key, _)| {
            !key.as_str().starts_with("delta.columnMapping")
                && !key.as_str().starts_with("parquet.field")
        })
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();

    before_filtered != after_filtered
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use rstest::rstest;

    use super::DataTypePathStep::{ArrayElement, MapKey, MapValue};
    use super::*;
    use crate::expressions::column_name;
    use crate::schema::{ArrayType, DataType, MapType, StructField, schema};

    fn create_field_with_id(
        name: &str,
        data_type: impl Into<DataType>,
        nullable: bool,
        id: i64,
    ) -> StructField {
        StructField::new(name, data_type, nullable).add_metadata([
            ("delta.columnMapping.id", MetadataValue::Number(id)),
            (
                "delta.columnMapping.physicalName",
                MetadataValue::String(format!("col_{id}")),
            ),
        ])
    }

    fn type_changed(
        position: &[DataTypePathStep],
        before: impl Into<DataType>,
        after: impl Into<DataType>,
    ) -> FieldChangeKind {
        FieldChangeKind::TypeChanged {
            position: position.to_vec(),
            before: before.into(),
            after: after.into(),
        }
    }

    fn container_loosened(position: &[DataTypePathStep]) -> FieldChangeKind {
        let position = position.to_vec();
        FieldChangeKind::ContainerNullabilityLoosened { position }
    }

    fn container_tightened(position: &[DataTypePathStep]) -> FieldChangeKind {
        let position = position.to_vec();
        FieldChangeKind::ContainerNullabilityTightened { position }
    }

    fn updated_paths(diff: &SchemaDiff) -> HashSet<ColumnName> {
        diff.updated_fields.iter().map(|u| u.path.clone()).collect()
    }

    #[test]
    fn test_identical_schemas() {
        let schema = schema! {
            (create_field_with_id("id", DataType::LONG, false, 1)),
            (create_field_with_id("name", DataType::STRING, false, 2)),
        };

        let diff = SchemaDiff::try_new(&schema, &schema).unwrap();
        assert!(diff.is_empty());
        assert!(!diff.has_breaking_changes());
    }

    #[test]
    fn test_change_count() {
        let before = schema! {
            (create_field_with_id("id", DataType::LONG, false, 1)),
            (create_field_with_id("name", DataType::STRING, false, 2)),
        };

        let after = schema! {
            // Changed
            (create_field_with_id("id", DataType::LONG, true, 1)),
            // Added
            (create_field_with_id("email", DataType::STRING, false, 3)),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        // 1 removed (name), 1 added (email), 1 updated (id)
        assert_eq!(diff.change_count(), 3);
        assert_eq!(diff.removed_fields.len(), 1);
        assert_eq!(diff.added_fields.len(), 1);
        assert_eq!(diff.updated_fields.len(), 1);
    }

    #[test]
    fn test_top_level_added_field() {
        let before = schema! {
            (create_field_with_id("id", DataType::LONG, false, 1)),
        };

        let after = schema! {
            (create_field_with_id("id", DataType::LONG, false, 1)),
            (create_field_with_id("name", DataType::STRING, false, 2)),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();
        assert_eq!(diff.added_fields.len(), 1);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 0);
        assert_eq!(diff.added_fields[0].path, column_name!("name"));
        assert_eq!(diff.added_fields[0].field.name(), "name");
        assert!(diff.has_breaking_changes()); // Adding non-nullable field is breaking
    }

    #[test]
    fn test_added_required_field_is_breaking() {
        // Adding a non-nullable (required) field is breaking
        let before = schema! {
            (create_field_with_id("id", DataType::LONG, false, 1)),
        };

        let after = schema! {
            (create_field_with_id("id", DataType::LONG, false, 1)),
            (create_field_with_id("required_field", DataType::STRING, false, 2)),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();
        assert_eq!(diff.added_fields.len(), 1);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 0);
        assert!(diff.has_breaking_changes());
    }

    #[test]
    fn test_added_nullable_field_is_not_breaking() {
        // Adding a nullable (optional) field is NOT breaking
        let before = schema! {
            (create_field_with_id("id", DataType::LONG, false, 1)),
        };

        let after = schema! {
            (create_field_with_id("id", DataType::LONG, false, 1)),
            (create_field_with_id("optional_field", DataType::STRING, true, 2)),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();
        assert_eq!(diff.added_fields.len(), 1);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 0);
        assert!(!diff.has_breaking_changes()); // Not breaking
    }

    #[test]
    fn test_physical_name_validation() {
        // Test: Physical names present and unchanged - valid schema evolution (just a rename)
        let before = schema! {
            (StructField::not_null("name", DataType::STRING).add_metadata([
                ("delta.columnMapping.id", MetadataValue::Number(1)),
                (
                    "delta.columnMapping.physicalName",
                    MetadataValue::String("col_1".to_string()),
                ),
            ])),
        };
        let after = schema! {
            (StructField::not_null("full_name", DataType::STRING).add_metadata([
                ("delta.columnMapping.id", MetadataValue::Number(1)),
                (
                    "delta.columnMapping.physicalName",
                    MetadataValue::String("col_1".to_string()),
                ),
            ])),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();
        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![FieldChangeKind::Renamed]
        );
        assert!(!diff.has_breaking_changes()); // Rename is not breaking

        // Test: Physical name changed - INVALID (returns error)
        let before = schema! {
            (StructField::not_null("name", DataType::STRING).add_metadata([
                ("delta.columnMapping.id", MetadataValue::Number(1)),
                (
                    "delta.columnMapping.physicalName",
                    MetadataValue::String("col_001".to_string()),
                ),
            ])),
        };
        let after = schema! {
            (StructField::not_null("name", DataType::STRING).add_metadata([
                ("delta.columnMapping.id", MetadataValue::Number(1)),
                (
                    "delta.columnMapping.physicalName",
                    MetadataValue::String("col_002".to_string()),
                ),
            ])),
        };

        let result = SchemaDiff::try_new(&before, &after);
        assert!(matches!(
            result,
            Err(SchemaDiffError::PhysicalNameChanged { .. })
        ));

        // Test: Missing physical name in one schema - INVALID (returns error)
        let before = schema! {
            (StructField::not_null("name", DataType::STRING).add_metadata([
                ("delta.columnMapping.id", MetadataValue::Number(1)),
                (
                    "delta.columnMapping.physicalName",
                    MetadataValue::String("col_1".to_string()),
                ),
            ])),
        };
        let after = schema! {
            (StructField::not_null("name", DataType::STRING)
                .add_metadata([("delta.columnMapping.id", MetadataValue::Number(1))])),
        };

        let result = SchemaDiff::try_new(&before, &after);
        assert_invalid_schema(
            result,
            SchemaSide::After,
            "field 'name' lacks the delta.columnMapping.physicalName annotation",
        );
    }

    #[test]
    fn test_multiple_changes() {
        // Test that a field with multiple simultaneous changes reports each kind of change
        let before = schema! {
            (create_field_with_id("user_name", DataType::STRING, false, 1)
                .add_metadata([("custom", MetadataValue::String("old_value".to_string()))])),
        };

        let after = schema! {
            // Metadata changed
            // Renamed + nullability loosened
            (create_field_with_id("userName", DataType::STRING, true, 1)
                .add_metadata([("custom", MetadataValue::String("new_value".to_string()))])),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        let update = &diff.updated_fields[0];

        // Should have 3 changes
        assert_eq!(update.changes.len(), 3);
        assert!(update.changes.contains(&FieldChangeKind::Renamed));
        assert!(
            update
                .changes
                .contains(&FieldChangeKind::NullabilityLoosened)
        );
        assert!(update.changes.contains(&FieldChangeKind::MetadataChanged));

        // Breaking because metadata changed (metadata changes can be unsafe, e.g., row tracking)
        assert!(diff.has_breaking_changes());
    }

    #[test]
    fn test_multiple_with_breaking_change() {
        // Test that multiple changes are correctly identified as breaking when they contain
        // breaking changes
        let before = schema! {
            (create_field_with_id("user_name", DataType::STRING, true, 1)
                .add_metadata([("custom", MetadataValue::String("old_value".to_string()))])),
        };

        let after = schema! {
            // Metadata changed
            // Renamed + nullability tightened
            (create_field_with_id("userName", DataType::STRING, false, 1)
                .add_metadata([("custom", MetadataValue::String("new_value".to_string()))])),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        let update = &diff.updated_fields[0];

        assert_eq!(update.changes.len(), 3);
        assert!(update.changes.contains(&FieldChangeKind::Renamed));
        assert!(
            update
                .changes
                .contains(&FieldChangeKind::NullabilityTightened)
        );
        assert!(update.changes.contains(&FieldChangeKind::MetadataChanged));

        // Breaking because nullability was tightened
        assert!(diff.has_breaking_changes());
    }

    #[test]
    fn test_duplicate_field_id_error() {
        // Test that duplicate field IDs in the same schema produce an error
        let schema_with_duplicates = schema! {
            (create_field_with_id("field1", DataType::STRING, false, 1)),
            (create_field_with_id("field2", DataType::STRING, false, 1)),
        };

        let result = SchemaDiff::try_new(&schema_with_duplicates, &schema_with_duplicates);

        assert_invalid_schema(
            result,
            SchemaSide::Before,
            "Duplicate column mapping ID 1 assigned to both 'field1' and 'field2'",
        );
    }

    #[test]
    fn test_top_level_and_nested_change_filters() {
        // Test that top_level_changes and nested_changes correctly filter by path depth.
        // This test manually constructs a SchemaDiff to exercise the filtering logic.

        let top_level_field = create_field_with_id("name", DataType::STRING, false, 1);
        let nested_field = create_field_with_id("street", DataType::STRING, false, 2);
        let deeply_nested_field = create_field_with_id("city", DataType::STRING, false, 3);

        // Create a diff with mixed top-level and nested changes
        let diff = SchemaDiff {
            added_fields: vec![
                UnmatchedField {
                    field: top_level_field.clone(),
                    path: column_name!("name"), // Top-level (depth 1)
                },
                UnmatchedField {
                    field: nested_field.clone(),
                    path: column_name!("address.street"), // Nested (depth 2)
                },
            ],
            removed_fields: vec![UnmatchedField {
                field: deeply_nested_field.clone(),
                path: column_name!("user.address.city"), // Deeply nested (depth 3)
            }],
            updated_fields: vec![],
            breaking_changes: false,
        };

        // Test top_level_changes - should only return depth 1 fields
        let (top_added, top_removed, top_updated) = diff.top_level_changes();
        assert_eq!(top_added.len(), 1);
        assert_eq!(top_added[0].path, column_name!("name"));
        assert_eq!(top_removed.len(), 0);
        assert_eq!(top_updated.len(), 0);

        // Test nested_changes - should only return depth > 1 fields
        let (nested_added, nested_removed, nested_updated) = diff.nested_changes();
        assert_eq!(nested_added.len(), 1);
        assert_eq!(nested_added[0].path, column_name!("address.street"));
        assert_eq!(nested_removed.len(), 1);
        assert_eq!(nested_removed[0].path, column_name!("user.address.city"));
        assert_eq!(nested_updated.len(), 0);
    }

    #[test]
    fn test_ancestor_filtering() {
        // Test that when a parent struct is added/removed, its children aren't reported separately
        let without_user = schema! {
            (create_field_with_id("id", DataType::LONG, false, 1)),
        };

        let with_user = schema! {
            (create_field_with_id("id", DataType::LONG, false, 1)),
            (create_field_with_id(
                "user",
                schema! {
                    (create_field_with_id("name", DataType::STRING, false, 3)),
                    (create_field_with_id("email", DataType::STRING, true, 4)),
                    (create_field_with_id(
                        "address",
                        schema! {
                            (create_field_with_id("street", DataType::STRING, false, 6)),
                            (create_field_with_id("city", DataType::STRING, false, 7)),
                        },
                        true,
                        5,
                    )),
                },
                false,
                2,
            )),
        };

        // CASE 1: Adding a parent struct - only parent should be reported, not nested fields
        let diff = SchemaDiff::try_new(&without_user, &with_user).unwrap();

        assert_eq!(diff.added_fields.len(), 1);
        assert_eq!(diff.added_fields[0].path, column_name!("user"));
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 0);
        // The filtered paths would have been: user.name, user.email, user.address,
        // user.address.street, user.address.city
        assert!(diff.has_breaking_changes()); // Adding non-nullable struct field is breaking

        // CASE 2: Removing a parent struct - only parent should be reported, not nested fields
        let diff = SchemaDiff::try_new(&with_user, &without_user).unwrap();

        assert_eq!(diff.removed_fields.len(), 1);
        assert_eq!(diff.removed_fields[0].path, column_name!("user"));
        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 0);
        assert!(!diff.has_breaking_changes()); // Removing fields is safe
    }

    #[test]
    fn test_array_of_struct_addition_reports_only_ancestor_field() {
        // Before: no fields. After: items: array<struct<name: string>>
        // Expected: added_fields == [items], not [items, items.element.name]
        let before = schema! {};
        let after = schema! {
            (create_field_with_id(
                "items",
                ArrayType::new(
                    schema! {
                        (create_field_with_id("name", DataType::STRING, false, 2)),
                    },
                    false,
                ),
                true,
                1,
            )),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();
        assert_eq!(diff.added_fields.len(), 1);
        assert_eq!(diff.added_fields[0].path, column_name!("items"));

        let (nested_added, nested_removed, nested_updated) = diff.nested_changes();
        assert_eq!(nested_added.len(), 0);
        assert_eq!(nested_removed.len(), 0);
        assert_eq!(nested_updated.len(), 0);
    }

    #[test]
    fn test_container_with_nested_changes_not_reported_as_type_change() {
        // Test that when a struct's nested fields change, the struct itself isn't reported as
        // TypeChanged
        let before = schema! {
            (create_field_with_id(
                "user",
                schema! {
                    (create_field_with_id("name", DataType::STRING, false, 2)),
                    (create_field_with_id("email", DataType::STRING, true, 3)),
                },
                false,
                1,
            )),
        };

        let after = schema! {
            (create_field_with_id(
                "user",
                schema! {
                    // Renamed
                    (create_field_with_id("full_name", DataType::STRING, false, 2)),
                    (create_field_with_id("email", DataType::STRING, true, 3)),
                    // Added
                    (create_field_with_id("age", DataType::INTEGER, true, 4)),
                },
                false,
                1,
            )),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        // Should see the nested field changes but NOT a type change on the parent struct
        assert_eq!(diff.added_fields.len(), 1);
        assert_eq!(diff.added_fields[0].path, column_name!("user.age"));
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].path, column_name!("user.full_name"));
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![FieldChangeKind::Renamed]
        );

        // Crucially, there should be NO update reported for the "user" field itself
        // even though its DataType::Struct contains different nested fields
        let top_level_updates: Vec<_> = diff
            .updated_fields
            .iter()
            .filter(|u| u.path.path().len() == 1)
            .collect();
        assert_eq!(top_level_updates.len(), 0);

        // Not a breaking change since it's just a rename and an added nullable field
        assert!(!diff.has_breaking_changes());
    }

    #[test]
    fn test_actual_struct_type_change_still_reported() {
        // Test that actual type changes (not just nested content changes) are still reported
        let before = schema! {
            (create_field_with_id("data", DataType::STRING, false, 1)),
        };

        let after = schema! {
            // Changed from STRING to STRUCT
            (create_field_with_id(
                "data",
                schema! {
                    (create_field_with_id("nested", DataType::STRING, false, 2)),
                },
                false,
                1,
            )),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        // This IS a real type change from primitive to struct
        assert_eq!(diff.added_fields.len(), 1);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].path, column_name!("data"));
        let new_type = after.field("data").unwrap().data_type().clone();
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![type_changed(&[], DataType::STRING, new_type)]
        );
        assert!(diff.has_breaking_changes());

        // The new nested field should also be reported as added
        assert_eq!(diff.added_fields[0].path, column_name!("data.nested"));
        assert!(diff.has_breaking_changes());
    }

    #[test]
    fn test_array_with_struct_element_changes() {
        // Test that array containers aren't reported as changed when their struct elements change
        let before = schema! {
            (create_field_with_id(
                "items",
                ArrayType::new(
                    schema! {
                        (create_field_with_id("name", DataType::STRING, false, 2)),
                    },
                    true,
                ),
                false,
                1,
            )),
        };

        let after = schema! {
            (create_field_with_id(
                "items",
                ArrayType::new(
                    schema! {
                        // Renamed
                        (create_field_with_id("title", DataType::STRING, false, 2)),
                    },
                    true,
                ),
                false,
                1,
            )),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        // Should only see the nested field rename, not a change to the array container
        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(
            diff.updated_fields[0].path,
            column_name!("items.element.title")
        );
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![FieldChangeKind::Renamed]
        );

        // No change should be reported for the "items" array itself
        let array_updates: Vec<_> = diff
            .updated_fields
            .iter()
            .filter(|u| u.path == column_name!("items"))
            .collect();
        assert_eq!(array_updates.len(), 0);
        assert!(!diff.has_breaking_changes());
    }

    #[test]
    fn test_ancestor_filtering_with_mixed_changes() {
        let before = schema! {
            (create_field_with_id("existing", DataType::STRING, false, 1)),
            (create_field_with_id(
                "existing_struct",
                schema! {
                    (create_field_with_id("old_name", DataType::STRING, false, 3)),
                },
                false,
                2,
            )),
        };

        let after = schema! {
            // Changed nullability
            (create_field_with_id("existing", DataType::STRING, true, 1)),
            (create_field_with_id(
                "existing_struct",
                schema! {
                    // Renamed
                    (create_field_with_id("new_name", DataType::STRING, false, 3)),
                },
                true, // Changed nullability
                2,
            )),
            (create_field_with_id(
                "new_struct", // Completely new struct
                schema! {
                    (create_field_with_id("nested_field", DataType::INTEGER, false, 5)),
                },
                false,
                4,
            )),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        // Should see: existing changed, existing_struct changed, existing_struct.old_name->new_name
        // renamed, new_struct added
        assert_eq!(diff.added_fields.len(), 1);
        assert_eq!(diff.added_fields[0].path, column_name!("new_struct"));

        assert_eq!(diff.updated_fields.len(), 3);
        let paths = updated_paths(&diff);
        assert!(paths.contains(&column_name!("existing")));
        assert!(paths.contains(&column_name!("existing_struct")));
        assert!(paths.contains(&column_name!("existing_struct.new_name")));

        // Added a non-nullable struct "new_struct"
        assert!(diff.has_breaking_changes());

        // nested_field should NOT appear as added since new_struct is its ancestor
    }

    #[test]
    fn test_nested_field_rename() {
        let before = schema! {
            (create_field_with_id(
                "user",
                schema! {
                    (create_field_with_id("name", DataType::STRING, false, 2)),
                },
                false,
                1,
            )),
        };

        let after = schema! {
            (create_field_with_id(
                "user",
                schema! {
                    // Renamed!
                    (create_field_with_id("full_name", DataType::STRING, false, 2)),
                },
                false,
                1,
            )),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();
        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);

        let update = &diff.updated_fields[0];
        assert_eq!(update.path, column_name!("user.full_name"));
        assert_eq!(update.changes, vec![FieldChangeKind::Renamed]);
        assert!(!diff.has_breaking_changes()); // Rename is not breaking
    }

    #[test]
    fn test_nested_field_added() {
        let before = schema! {
            (create_field_with_id(
                "user",
                schema! {
                    (create_field_with_id("name", DataType::STRING, false, 2)),
                },
                false,
                1,
            )),
        };

        let after = schema! {
            (create_field_with_id(
                "user",
                schema! {
                    (create_field_with_id("name", DataType::STRING, false, 2)),
                    // Added!
                    (create_field_with_id("age", DataType::INTEGER, true, 3)),
                },
                false,
                1,
            )),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();
        assert_eq!(diff.added_fields.len(), 1);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 0);

        let added = &diff.added_fields[0];
        assert_eq!(added.path, column_name!("user.age"));
        assert_eq!(added.field.name(), "age");
        assert!(!diff.has_breaking_changes()); // Adding nullable field is not breaking
    }

    #[test]
    fn test_deeply_nested_changes() {
        let before = schema! {
            (create_field_with_id(
                "level1",
                schema! {
                    (create_field_with_id(
                        "level2",
                        schema! {
                            (create_field_with_id("deep_field", DataType::STRING, false, 3)),
                        },
                        false,
                        2,
                    )),
                },
                false,
                1,
            )),
        };

        let after = schema! {
            (create_field_with_id(
                "level1",
                schema! {
                    (create_field_with_id(
                        "level2",
                        schema! {
                            // Renamed!
                            (create_field_with_id(
                                "very_deep_field",
                                DataType::STRING,
                                false,
                                3,
                            )),
                        },
                        false,
                        2,
                    )),
                },
                false,
                1,
            )),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();
        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);

        let update = &diff.updated_fields[0];
        assert_eq!(update.path, column_name!("level1.level2.very_deep_field"));
        assert_eq!(update.changes, vec![FieldChangeKind::Renamed]);
    }

    #[test]
    fn test_top_level_vs_nested_filtering() {
        let before = schema! {
            (create_field_with_id("top_field", DataType::STRING, false, 1)),
            (create_field_with_id(
                "user",
                schema! {
                    (create_field_with_id("name", DataType::STRING, false, 3)),
                },
                false,
                2,
            )),
        };

        let after = schema! {
            // Renamed top-level
            (create_field_with_id("renamed_top", DataType::STRING, false, 1)),
            (create_field_with_id(
                "user",
                schema! {
                    // Renamed nested
                    (create_field_with_id("full_name", DataType::STRING, false, 3)),
                    // Added nested
                    (create_field_with_id("age", DataType::INTEGER, true, 4)),
                },
                false,
                2,
            )),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        let (top_added, _, top_updated) = diff.top_level_changes();
        let (nested_added, _, nested_updated) = diff.nested_changes();

        assert_eq!(top_added.len(), 0);
        assert_eq!(top_updated.len(), 1);
        assert_eq!(top_updated[0].path, column_name!("renamed_top"));

        assert_eq!(nested_added.len(), 1);
        assert_eq!(nested_added[0].path, column_name!("user.age"));
        assert_eq!(nested_updated.len(), 1);
        assert_eq!(nested_updated[0].path, column_name!("user.full_name"));
    }

    #[test]
    fn test_mixed_changes() {
        let before = schema! {
            (create_field_with_id("id", DataType::LONG, false, 1)),
            (create_field_with_id(
                "user",
                schema! {
                    (create_field_with_id("name", DataType::STRING, false, 3)),
                    (create_field_with_id("email", DataType::STRING, true, 4)),
                },
                false,
                2,
            )),
        };

        let after = schema! {
            // Renamed top-level
            (create_field_with_id("identifier", DataType::LONG, false, 1)),
            (create_field_with_id(
                "user",
                schema! {
                    // Renamed nested
                    (create_field_with_id("full_name", DataType::STRING, false, 3)),
                    // Added nested
                    (// email removed (id=4)
                    create_field_with_id("age", DataType::INTEGER, true, 5)),
                },
                false,
                2,
            )),
            // Added top-level
            (create_field_with_id("created_at", DataType::TIMESTAMP, false, 6)),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        // Check totals
        assert_eq!(diff.added_fields.len(), 2);
        assert_eq!(diff.removed_fields.len(), 1);
        assert_eq!(diff.updated_fields.len(), 2);

        // Check specific changes
        let added_paths: HashSet<ColumnName> =
            diff.added_fields.iter().map(|f| f.path.clone()).collect();
        assert!(added_paths.contains(&column_name!("user.age")));
        assert!(added_paths.contains(&column_name!("created_at")));

        let removed_paths: HashSet<ColumnName> =
            diff.removed_fields.iter().map(|f| f.path.clone()).collect();
        assert!(removed_paths.contains(&column_name!("user.email")));

        let paths = updated_paths(&diff);
        assert!(paths.contains(&column_name!("identifier")));
        assert!(paths.contains(&column_name!("user.full_name")));
    }

    #[test]
    fn test_array_element_struct_field_changes() {
        let before = schema! {
            (create_field_with_id(
                "items",
                ArrayType::new(
                    schema! {
                        (create_field_with_id("name", DataType::STRING, false, 2)),
                        (create_field_with_id("removed_field", DataType::INTEGER, true, 3)),
                    },
                    true,
                ),
                false,
                1,
            )),
        };

        let after = schema! {
            (create_field_with_id(
                "items",
                ArrayType::new(
                    schema! {
                        // Renamed!
                        (create_field_with_id("title", DataType::STRING, false, 2)),
                        // Added!
                        (create_field_with_id("added_field", DataType::STRING, true, 4)),
                    },
                    true,
                ),
                false,
                1,
            )),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 1);
        assert_eq!(diff.removed_fields.len(), 1);
        assert_eq!(diff.updated_fields.len(), 1);

        // Check added field
        assert_eq!(
            diff.added_fields[0].path,
            column_name!("items.element.added_field")
        );

        // Check removed field
        assert_eq!(
            diff.removed_fields[0].path,
            column_name!("items.element.removed_field")
        );

        // Check updated field (rename)
        let update = &diff.updated_fields[0];
        assert_eq!(update.path, column_name!("items.element.title"));
        assert_eq!(update.changes, vec![FieldChangeKind::Renamed]);

        assert!(!diff.has_breaking_changes()); // Removal is safe, rename is safe
    }

    #[test]
    fn test_doubly_nested_array_type_change() {
        // Test that we can detect type changes in doubly nested arrays: array<array<int>> ->
        // array<array<double>>
        let before = schema! {
            (create_field_with_id(
                "matrix",
                ArrayType::new(ArrayType::new(DataType::INTEGER, false), false),
                false,
                1,
            )),
        };

        let after = schema! {
            (create_field_with_id(
                "matrix",
                ArrayType::new(ArrayType::new(DataType::DOUBLE, false), false),
                false,
                1,
            )),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        // The field has one type change, at the element of its inner array
        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].path, column_name!("matrix"));
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![type_changed(
                &[ArrayElement, ArrayElement],
                DataType::INTEGER,
                DataType::DOUBLE
            )]
        );

        assert!(diff.has_breaking_changes()); // Type change is breaking
    }

    #[test]
    fn test_array_primitive_element_type_change() {
        // Test direct primitive element type change: array<string> -> array<int>
        let before = schema! {
            (create_field_with_id("items", ArrayType::new(DataType::STRING, false), false, 1)),
        };

        let after = schema! {
            (create_field_with_id("items", ArrayType::new(DataType::INTEGER, false), false, 1)),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].path, column_name!("items"));
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![type_changed(
                &[ArrayElement],
                DataType::STRING,
                DataType::INTEGER
            )]
        );
        assert!(diff.has_breaking_changes()); // Type change is breaking
    }

    #[test]
    fn test_nested_array_nullability_loosened() {
        // Test: array<array<int> not null> -> array<array<int>>
        // Outer array element nullability loosened (safe change)
        let before = schema! {
            (create_field_with_id(
                "matrix",
                ArrayType::new(
                    ArrayType::new(DataType::INTEGER, false),
                    false, // Outer array elements are non-nullable
                ),
                false,
                1,
            )),
        };

        let after = schema! {
            (create_field_with_id(
                "matrix",
                ArrayType::new(
                    ArrayType::new(DataType::INTEGER, false),
                    true, // Outer array elements now nullable
                ),
                false,
                1,
            )),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].path, column_name!("matrix"));
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![container_loosened(&[ArrayElement])]
        );
        assert!(!diff.has_breaking_changes()); // Loosening is safe
    }

    #[test]
    fn test_nested_array_nullability_tightened() {
        // Test: array<array<int>> -> array<array<int> not null>
        // Outer array element nullability tightened (breaking change)
        let before = schema! {
            (create_field_with_id(
                "matrix",
                ArrayType::new(
                    ArrayType::new(DataType::INTEGER, false),
                    true, // Outer array elements are nullable
                ),
                false,
                1,
            )),
        };

        let after = schema! {
            (create_field_with_id(
                "matrix",
                ArrayType::new(
                    ArrayType::new(DataType::INTEGER, false),
                    false, // Outer array elements now non-nullable
                ),
                false,
                1,
            )),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].path, column_name!("matrix"));
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![container_tightened(&[ArrayElement])]
        );
        assert!(diff.has_breaking_changes()); // Tightening is breaking
    }

    #[test]
    fn test_nested_array_inner_nullability_loosened() {
        // Test: array<array<int not null>> -> array<array<int>>
        // Inner array element nullability loosened (safe change)
        let before = schema! {
            (create_field_with_id(
                "matrix",
                ArrayType::new(
                    ArrayType::new(DataType::INTEGER, false), /* Inner elements non-nullable */
                    false,
                ),
                false,
                1,
            )),
        };

        let after = schema! {
            (create_field_with_id(
                "matrix",
                ArrayType::new(
                    ArrayType::new(DataType::INTEGER, true), /* Inner elements now nullable */
                    false,
                ),
                false,
                1,
            )),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].path, column_name!("matrix"));
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![container_loosened(&[ArrayElement, ArrayElement])]
        );
        assert!(!diff.has_breaking_changes()); // Loosening is safe
    }

    #[test]
    fn test_nested_array_inner_nullability_tightened() {
        // Test: array<array<int>> -> array<array<int not null>>
        // Inner array element nullability tightened (breaking change)
        let before = schema! {
            (create_field_with_id(
                "matrix",
                ArrayType::new(
                    ArrayType::new(DataType::INTEGER, true), /* Inner elements nullable */
                    false,
                ),
                false,
                1,
            )),
        };

        let after = schema! {
            (create_field_with_id(
                "matrix",
                ArrayType::new(
                    ArrayType::new(DataType::INTEGER, false), /* Inner elements now non-nullable */
                    false,
                ),
                false,
                1,
            )),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].path, column_name!("matrix"));
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![container_tightened(&[ArrayElement, ArrayElement])]
        );
        assert!(diff.has_breaking_changes()); // Tightening is breaking
    }

    #[test]
    fn test_array_nullability_loosened() {
        let before = schema! {
            (create_field_with_id(
                "items",
                ArrayType::new(DataType::STRING, false), /* Non-nullable
                                                          * elements */
                false,
                1,
            )),
        };

        let after = schema! {
            (create_field_with_id(
                "items",
                ArrayType::new(DataType::STRING, true), /* Nullable elements now */
                false,
                1,
            )),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].path, column_name!("items"));
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![container_loosened(&[ArrayElement])]
        );
        assert!(!diff.has_breaking_changes()); // Loosening is safe
    }

    #[test]
    fn test_array_nullability_tightened() {
        let before = schema! {
            (create_field_with_id(
                "items",
                ArrayType::new(DataType::STRING, true), // Nullable elements
                false,
                1,
            )),
        };

        let after = schema! {
            (create_field_with_id(
                "items",
                ArrayType::new(DataType::STRING, false), // Non-nullable now
                false,
                1,
            )),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].path, column_name!("items"));
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![container_tightened(&[ArrayElement])]
        );
        assert!(diff.has_breaking_changes()); // Tightening is breaking
    }
    #[test]
    fn test_map_value_struct_field_changes() {
        let before = schema! {
            (create_field_with_id(
                "lookup",
                MapType::new(
                    DataType::STRING,
                    schema! {
                        (create_field_with_id("value", DataType::INTEGER, false, 2)),
                        (create_field_with_id("removed_field", DataType::STRING, true, 3)),
                    },
                    true,
                ),
                false,
                1,
            )),
        };

        let after = schema! {
            (create_field_with_id(
                "lookup",
                MapType::new(
                    DataType::STRING,
                    schema! {
                        // Renamed!
                        (create_field_with_id("count", DataType::INTEGER, false, 2)),
                        // Added!
                        (create_field_with_id("added_field", DataType::STRING, true, 4)),
                    },
                    true,
                ),
                false,
                1,
            )),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 1);
        assert_eq!(diff.removed_fields.len(), 1);
        assert_eq!(diff.updated_fields.len(), 1);

        // Check added field
        assert_eq!(
            diff.added_fields[0].path,
            column_name!("lookup.value.added_field")
        );

        // Check removed field
        assert_eq!(
            diff.removed_fields[0].path,
            column_name!("lookup.value.removed_field")
        );

        // Check updated field (rename)
        let update = &diff.updated_fields[0];
        assert_eq!(update.path, column_name!("lookup.value.count"));
        assert_eq!(update.changes, vec![FieldChangeKind::Renamed]);

        assert!(!diff.has_breaking_changes()); // Removal is safe, rename is safe
    }

    #[test]
    fn test_array_struct_element_nullability_loosened() {
        // Test: array<struct<name: string> not null> -> array<struct<name: string>>
        // Struct element nullability loosened (safe change)
        let before = schema! {
            (create_field_with_id(
                "items",
                ArrayType::new(
                    schema! {
                        (create_field_with_id("name", DataType::STRING, false, 2)),
                    },
                    false, // Struct elements non-nullable
                ),
                false,
                1,
            )),
        };

        let after = schema! {
            (create_field_with_id(
                "items",
                ArrayType::new(
                    schema! {
                        (create_field_with_id("name", DataType::STRING, false, 2)),
                    },
                    true, // Struct elements now nullable
                ),
                false,
                1,
            )),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].path, column_name!("items"));
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![container_loosened(&[ArrayElement])]
        );
        assert!(!diff.has_breaking_changes()); // Loosening is safe
    }

    #[test]
    fn test_map_nullability_loosened() {
        let before = schema! {
            (create_field_with_id(
                "lookup",
                MapType::new(
                    DataType::STRING,
                    DataType::INTEGER,
                    false, // Non-nullable values
                ),
                false,
                1,
            )),
        };

        let after = schema! {
            (create_field_with_id(
                "lookup",
                MapType::new(
                    DataType::STRING,
                    DataType::INTEGER,
                    true, // Nullable values now
                ),
                false,
                1,
            )),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].path, column_name!("lookup"));
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![container_loosened(&[MapValue])]
        );
        assert!(!diff.has_breaking_changes());
    }

    #[test]
    fn test_array_struct_element_nullability_tightened() {
        // Test: array<struct<name: string>> -> array<struct<name: string> not null>
        // Struct element nullability tightened (breaking change)
        let before = schema! {
            (create_field_with_id(
                "items",
                ArrayType::new(
                    schema! {
                        (create_field_with_id("name", DataType::STRING, false, 2)),
                    },
                    true, // Struct elements nullable
                ),
                false,
                1,
            )),
        };

        let after = schema! {
            (create_field_with_id(
                "items",
                ArrayType::new(
                    schema! {
                        (create_field_with_id("name", DataType::STRING, false, 2)),
                    },
                    false, // Struct elements now non-nullable
                ),
                false,
                1,
            )),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].path, column_name!("items"));
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![container_tightened(&[ArrayElement])]
        );
        assert!(diff.has_breaking_changes()); // Tightening is breaking
    }

    #[test]
    fn test_map_nullability_tightened() {
        let before = schema! {
            (create_field_with_id(
                "lookup",
                MapType::new(
                    DataType::STRING,
                    DataType::INTEGER,
                    true, // Nullable values
                ),
                false,
                1,
            )),
        };

        let after = schema! {
            (create_field_with_id(
                "lookup",
                MapType::new(
                    DataType::STRING,
                    DataType::INTEGER,
                    false, // Non-nullable now
                ),
                false,
                1,
            )),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].path, column_name!("lookup"));
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![container_tightened(&[MapValue])]
        );
        assert!(diff.has_breaking_changes());
    }

    #[test]
    fn test_array_combined_nullability_and_type_change() {
        // Test that both nullability and type change can be exercised at once in a single diff.
        // Before: items: array<string> not null (elements non-nullable)
        // After: items: array<int> (elements nullable, type changed)
        let before = schema! {
            (create_field_with_id(
                "items",
                ArrayType::new(DataType::STRING, false), /* Non-nullable
                                                          * elements */
                false,
                1,
            )),
        };

        let after = schema! {
            (create_field_with_id(
                "items",
                ArrayType::new(DataType::INTEGER, true), /* Nullable, type changed */
                false,
                1,
            )),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].path, column_name!("items"));
        // Should have both TypeChanged and ContainerNullabilityLoosened
        let changes = &diff.updated_fields[0].changes;
        assert!(changes.contains(&type_changed(
            &[ArrayElement],
            DataType::STRING,
            DataType::INTEGER
        )));
        assert!(changes.contains(&container_loosened(&[ArrayElement])));
        assert!(diff.has_breaking_changes()); // Type change is breaking
    }

    #[test]
    fn test_map_with_struct_key() {
        // Test that maps with struct keys can be diffed
        let before = schema! {
            (create_field_with_id(
                "lookup",
                MapType::new(
                    schema! {
                        (create_field_with_id("id", DataType::INTEGER, false, 2)),
                    },
                    DataType::STRING,
                    true,
                ),
                false,
                1,
            )),
        };

        let after = schema! {
            (create_field_with_id(
                "lookup",
                MapType::new(
                    schema! {
                        (create_field_with_id(
                            "identifier", // Renamed key field
                            DataType::INTEGER,
                            false,
                            2,
                        )),
                    },
                    DataType::STRING,
                    true,
                ),
                false,
                1,
            )),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        // Should see the nested key field renamed
        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(
            diff.updated_fields[0].path,
            column_name!("lookup.key.identifier")
        );
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![FieldChangeKind::Renamed]
        );
    }

    #[test]
    fn test_nested_struct_in_array_in_struct_field_changes() {
        // struct<items: array<struct<inner: struct<a int, b string>>>>
        let before = schema! {
            (create_field_with_id(
                "data",
                schema! {
                    (create_field_with_id(
                        "items",
                        ArrayType::new(
                            schema! {
                                (create_field_with_id(
                                    "inner",
                                    schema! {
                                        (create_field_with_id("a", DataType::INTEGER, false, 3)),
                                        (create_field_with_id(
                                            "removed",
                                            DataType::STRING,
                                            true,
                                            4,
                                        )),
                                    },
                                    false,
                                    2,
                                )),
                            },
                            false,
                        ),
                        false,
                        5,
                    )),
                },
                false,
                1,
            )),
        };

        let after = schema! {
            (create_field_with_id(
                "data",
                schema! {
                    (create_field_with_id(
                        "items",
                        ArrayType::new(
                            schema! {
                                (create_field_with_id(
                                    "inner",
                                    schema! {
                                        // Renamed!
                                        (create_field_with_id(
                                            "renamed_a",
                                            DataType::INTEGER,
                                            false,
                                            3,
                                        )),
                                        // Added!
                                        (create_field_with_id(
                                            "added",
                                            DataType::LONG,
                                            true,
                                            6,
                                        )),
                                    },
                                    false,
                                    2,
                                )),
                            },
                            false,
                        ),
                        false,
                        5,
                    )),
                },
                false,
                1,
            )),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 1);
        assert_eq!(diff.removed_fields.len(), 1);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(
            diff.added_fields[0].path,
            column_name!("data.items.element.inner.added")
        );
        assert_eq!(
            diff.removed_fields[0].path,
            column_name!("data.items.element.inner.removed")
        );
        assert_eq!(
            diff.updated_fields[0].path,
            column_name!("data.items.element.inner.renamed_a")
        );
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![FieldChangeKind::Renamed]
        );
        assert!(!diff.has_breaking_changes());
    }

    #[test]
    fn test_nested_map_within_struct_within_map() {
        // map<string, struct<nested: map<int, struct<x int>>>>
        let before = schema! {
            (create_field_with_id(
                "lookup",
                MapType::new(
                    DataType::STRING,
                    schema! {
                        (create_field_with_id(
                            "nested",
                            MapType::new(
                                DataType::INTEGER,
                                schema! {
                                    (create_field_with_id("x", DataType::INTEGER, false, 3)),
                                },
                                false,
                            ),
                            false,
                            2,
                        )),
                    },
                    false,
                ),
                false,
                1,
            )),
        };

        let after = schema! {
            (create_field_with_id(
                "lookup",
                MapType::new(
                    DataType::STRING,
                    schema! {
                        (create_field_with_id(
                            "nested",
                            MapType::new(
                                DataType::INTEGER,
                                schema! {
                                    // Renamed!
                                    (create_field_with_id(
                                        "renamed_x",
                                        DataType::INTEGER,
                                        false,
                                        3,
                                    )),
                                },
                                false,
                            ),
                            false,
                            2,
                        )),
                    },
                    false,
                ),
                false,
                1,
            )),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(
            diff.updated_fields[0].path,
            column_name!("lookup.value.nested.value.renamed_x")
        );
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![FieldChangeKind::Renamed]
        );
        assert!(!diff.has_breaking_changes());
    }

    #[test]
    fn test_doubly_nested_array_with_struct_elements() {
        // array<array<struct<x int>>>
        let before = schema! {
            (create_field_with_id(
                "matrix",
                ArrayType::new(
                    ArrayType::new(
                        schema! {
                            (create_field_with_id("x", DataType::INTEGER, false, 2)),
                        },
                        false,
                    ),
                    false,
                ),
                false,
                1,
            )),
        };

        let after = schema! {
            (create_field_with_id(
                "matrix",
                ArrayType::new(
                    ArrayType::new(
                        schema! {
                            // Renamed!
                            (create_field_with_id("renamed_x", DataType::INTEGER, false, 2)),
                            // Added!
                            (create_field_with_id("y", DataType::INTEGER, true, 3)),
                        },
                        false,
                    ),
                    false,
                ),
                false,
                1,
            )),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 1);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(
            diff.added_fields[0].path,
            column_name!("matrix.element.element.y")
        );
        assert_eq!(
            diff.updated_fields[0].path,
            column_name!("matrix.element.element.renamed_x")
        );
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![FieldChangeKind::Renamed]
        );
        assert!(!diff.has_breaking_changes());
    }

    #[test]
    fn test_map_with_array_of_struct_key_and_value() {
        // map<array<struct<a int>>, array<struct<b int>>>
        let before = schema! {
            (create_field_with_id(
                "complex_map",
                MapType::new(
                    ArrayType::new(
                        schema! {
                            (create_field_with_id("key_field", DataType::INTEGER, false, 2)),
                        },
                        false,
                    ),
                    ArrayType::new(
                        schema! {
                            (create_field_with_id("value_field", DataType::STRING, false, 3)),
                        },
                        false,
                    ),
                    false,
                ),
                false,
                1,
            )),
        };

        let after = schema! {
            (create_field_with_id(
                "complex_map",
                MapType::new(
                    ArrayType::new(
                        schema! {
                            // Renamed!
                            (create_field_with_id(
                                "renamed_key_field",
                                DataType::INTEGER,
                                false,
                                2,
                            )),
                        },
                        false,
                    ),
                    ArrayType::new(
                        schema! {
                            // Renamed!
                            (create_field_with_id(
                                "renamed_value_field",
                                DataType::STRING,
                                false,
                                3,
                            )),
                        },
                        false,
                    ),
                    false,
                ),
                false,
                1,
            )),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 2);

        let paths = updated_paths(&diff);
        assert!(paths.contains(&column_name!("complex_map.key.element.renamed_key_field")));
        assert!(paths.contains(&column_name!(
            "complex_map.value.element.renamed_value_field"
        )));
        assert!(!diff.has_breaking_changes());
    }

    #[test]
    fn test_map_struct_key_nested_map_value() {
        // map<struct<id int>, map<struct<key int>, struct<data string>>>
        let before = schema! {
            (create_field_with_id(
                "nested_maps",
                MapType::new(
                    schema! {
                        (create_field_with_id("outer_key", DataType::INTEGER, false, 2)),
                    },
                    MapType::new(
                        schema! {
                            (create_field_with_id("inner_key", DataType::INTEGER, false, 3)),
                        },
                        schema! {
                            (create_field_with_id("data", DataType::STRING, false, 4)),
                            (create_field_with_id("removed", DataType::INTEGER, true, 5)),
                        },
                        false,
                    ),
                    false,
                ),
                false,
                1,
            )),
        };

        let after = schema! {
            (create_field_with_id(
                "nested_maps",
                MapType::new(
                    schema! {
                        (create_field_with_id(
                            "renamed_outer_key", // Renamed!
                            DataType::INTEGER,
                            false,
                            2,
                        )),
                    },
                    MapType::new(
                        schema! {
                            (create_field_with_id(
                                "renamed_inner_key", // Renamed!
                                DataType::INTEGER,
                                false,
                                3,
                            )),
                        },
                        schema! {
                            // Renamed!
                            (create_field_with_id("renamed_data", DataType::STRING, false, 4)),
                            // Added!
                            (create_field_with_id("added", DataType::LONG, true, 6)),
                        },
                        false,
                    ),
                    false,
                ),
                false,
                1,
            )),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 1);
        assert_eq!(diff.removed_fields.len(), 1);
        assert_eq!(diff.updated_fields.len(), 3);

        assert_eq!(
            diff.added_fields[0].path,
            column_name!("nested_maps.value.value.added")
        );
        assert_eq!(
            diff.removed_fields[0].path,
            column_name!("nested_maps.value.value.removed")
        );

        let paths = updated_paths(&diff);
        assert!(paths.contains(&column_name!("nested_maps.key.renamed_outer_key")));
        assert!(paths.contains(&column_name!("nested_maps.value.key.renamed_inner_key")));
        assert!(paths.contains(&column_name!("nested_maps.value.value.renamed_data")));

        assert!(!diff.has_breaking_changes());
    }

    #[test]
    fn test_deeply_nested_nullability_tightening_is_breaking() {
        // array<struct<items: array<struct<value int nullable>>>> -> array<struct<items:
        // array<struct<value int not null>>>>
        let before = schema! {
            (create_field_with_id(
                "wrapper",
                ArrayType::new(
                    schema! {
                        (create_field_with_id(
                            "items",
                            ArrayType::new(
                                schema! {
                                    // Nullable
                                    (create_field_with_id("value", DataType::INTEGER, true, 3)),
                                },
                                false,
                            ),
                            false,
                            2,
                        )),
                    },
                    false,
                ),
                false,
                1,
            )),
        };

        let after = schema! {
            (create_field_with_id(
                "wrapper",
                ArrayType::new(
                    schema! {
                        (create_field_with_id(
                            "items",
                            ArrayType::new(
                                schema! {
                                    // Non-nullable now - BREAKING!
                                    (create_field_with_id(
                                        "value",
                                        DataType::INTEGER,
                                        false,
                                        3,
                                    )),
                                },
                                false,
                            ),
                            false,
                            2,
                        )),
                    },
                    false,
                ),
                false,
                1,
            )),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(
            diff.updated_fields[0].path,
            column_name!("wrapper.element.items.element.value")
        );
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![FieldChangeKind::NullabilityTightened]
        );
        assert!(diff.has_breaking_changes());
    }

    #[test]
    fn test_deeply_nested_container_nullability_tightening_is_breaking() {
        // array<struct<items: array<struct<value int> nullable>>> -> array<struct<items:
        // array<struct<value int> not null>>>
        let before = schema! {
            (create_field_with_id(
                "wrapper",
                ArrayType::new(
                    schema! {
                        (create_field_with_id(
                            "items",
                            ArrayType::new(
                                schema! {
                                    (create_field_with_id("value", DataType::INTEGER, false, 3)),
                                },
                                true, // Array elements are nullable
                            ),
                            false,
                            2,
                        )),
                    },
                    false,
                ),
                false,
                1,
            )),
        };

        let after = schema! {
            (create_field_with_id(
                "wrapper",
                ArrayType::new(
                    schema! {
                        (create_field_with_id(
                            "items",
                            ArrayType::new(
                                schema! {
                                    (create_field_with_id("value", DataType::INTEGER, false, 3)),
                                },
                                false, // Array elements now non-nullable - BREAKING!
                            ),
                            false,
                            2,
                        )),
                    },
                    false,
                ),
                false,
                1,
            )),
        };

        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(
            diff.updated_fields[0].path,
            column_name!("wrapper.element.items")
        );
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![container_tightened(&[ArrayElement])]
        );
        assert!(diff.has_breaking_changes());
    }

    #[test]
    fn test_field_moved_between_parents_is_reported() {
        // GIVEN: two fields swap parents
        let before = schema! {
            (create_field_with_id("s1", schema! {
                (create_field_with_id("x", DataType::INTEGER, true, 3)),
            }, true, 1)),
            (create_field_with_id("s2", schema! {
                (create_field_with_id("y", DataType::INTEGER, true, 4)),
            }, true, 2)),
        };
        let after = schema! {
            (create_field_with_id("s1", schema! {
                (create_field_with_id("y", DataType::INTEGER, true, 4)),
            }, true, 1)),
            (create_field_with_id("s2", schema! {
                (create_field_with_id("x", DataType::INTEGER, true, 3)),
            }, true, 2)),
        };

        // WHEN: the schemas are compared
        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        // THEN: only the expected changes are reported
        assert!(diff.added_fields.is_empty());
        assert!(diff.removed_fields.is_empty());
        assert_eq!(
            updates_by_path(&diff),
            HashMap::from([
                (column_name!("s1.y"), vec![FieldChangeKind::ParentChanged]),
                (column_name!("s2.x"), vec![FieldChangeKind::ParentChanged]),
            ])
        );
        assert!(diff.has_breaking_changes());
    }

    #[test]
    fn test_field_moved_into_added_struct_is_reported() {
        // GIVEN: a field that moves into a new struct
        let before = schema! {
            (create_field_with_id("x", DataType::INTEGER, true, 1)),
        };
        let after = schema! {
            (create_field_with_id("s", schema! {
                (create_field_with_id("x", DataType::INTEGER, true, 1)),
            }, true, 2)),
        };

        // WHEN: the schemas are compared
        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        // THEN: only the expected changes are reported
        assert_eq!(diff.added_fields.len(), 1);
        assert_eq!(diff.added_fields[0].path, column_name!("s"));
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].path, column_name!("s.x"));
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![FieldChangeKind::ParentChanged]
        );
    }

    fn updates_by_path(diff: &SchemaDiff) -> HashMap<ColumnName, Vec<FieldChangeKind>> {
        diff.updated_fields
            .iter()
            .map(|u| (u.path.clone(), u.changes.clone()))
            .collect()
    }

    #[test]
    fn test_fields_swapped_between_map_key_and_value_are_reported() {
        // GIVEN: two structs that swap places between a map key and a map value
        let key_struct =
            |name, id| schema! { (create_field_with_id(name, DataType::INTEGER, true, id)) };
        let before = schema! {
            (create_field_with_id(
                "m",
                MapType::new(key_struct("a", 2), key_struct("b", 3), true),
                true,
                1,
            )),
        };
        let after = schema! {
            (create_field_with_id(
                "m",
                MapType::new(key_struct("b", 3), key_struct("a", 2), true),
                true,
                1,
            )),
        };

        // WHEN: the schemas are compared
        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        // THEN: only the expected changes are reported
        assert!(diff.added_fields.is_empty());
        assert!(diff.removed_fields.is_empty());
        assert_eq!(
            updates_by_path(&diff),
            HashMap::from([
                (
                    column_name!("m.key.b"),
                    vec![FieldChangeKind::ParentChanged]
                ),
                (
                    column_name!("m.value.a"),
                    vec![FieldChangeKind::ParentChanged]
                ),
            ])
        );
    }

    #[test]
    fn test_field_moved_out_of_removed_struct_is_reported() {
        // GIVEN: a field that moves out of a struct that is removed
        let before = schema! {
            (create_field_with_id("s", schema! {
                (create_field_with_id("x", DataType::INTEGER, true, 2)),
            }, true, 1)),
        };
        let after = schema! {
            (create_field_with_id("x", DataType::INTEGER, true, 2)),
        };

        // WHEN: the schemas are compared
        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        // THEN: only the expected changes are reported
        assert!(diff.added_fields.is_empty());
        assert_eq!(diff.removed_fields.len(), 1);
        assert_eq!(diff.removed_fields[0].path, column_name!("s"));
        assert_eq!(
            updates_by_path(&diff),
            HashMap::from([(column_name!("x"), vec![FieldChangeKind::ParentChanged])])
        );
    }

    #[test]
    fn test_field_moved_into_array_element_is_reported() {
        // GIVEN: a struct that becomes the element type of an array field
        let inner = schema! { (create_field_with_id("x", DataType::INTEGER, true, 2)) };
        let before = schema! { (create_field_with_id("c", inner.clone(), true, 1)) };
        let after = schema! {
            (create_field_with_id("c", ArrayType::new(inner.clone(), true), true, 1)),
        };

        // WHEN: the schemas are compared
        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        // THEN: only the expected changes are reported
        assert!(diff.added_fields.is_empty());
        assert!(diff.removed_fields.is_empty());
        assert_eq!(
            updates_by_path(&diff),
            HashMap::from([
                (
                    column_name!("c"),
                    vec![type_changed(
                        &[],
                        inner.clone(),
                        ArrayType::new(inner, true)
                    )]
                ),
                (
                    column_name!("c.element.x"),
                    vec![FieldChangeKind::ParentChanged]
                ),
            ])
        );
    }

    #[test]
    fn test_only_the_moved_field_is_reported_in_an_added_struct() {
        // GIVEN: `x` moves into the added struct `s`. `y` stays under `x`, and `z` is added under
        // `x`.
        let before = schema! {
            (create_field_with_id("x", schema! {
                (create_field_with_id("y", DataType::INTEGER, true, 5)),
            }, true, 1)),
        };
        let after = schema! {
            (create_field_with_id("s", schema! {
                (create_field_with_id("x", schema! {
                    (create_field_with_id("y", DataType::INTEGER, true, 5)),
                    (create_field_with_id("z", DataType::INTEGER, true, 4)),
                }, true, 1)),
            }, true, 2)),
        };

        // WHEN: the schemas are compared
        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        // THEN: only the expected changes are reported
        // `z` is in the subtree of the added `s`, so it is not reported separately.
        assert_eq!(diff.added_fields.len(), 1);
        assert_eq!(diff.added_fields[0].path, column_name!("s"));
        assert!(diff.removed_fields.is_empty());
        assert_eq!(
            updates_by_path(&diff),
            HashMap::from([(column_name!("s.x"), vec![FieldChangeKind::ParentChanged])])
        );
    }

    #[test]
    fn test_only_the_reparented_field_is_reported_from_a_removed_struct() {
        // `x` moves out of the removed struct `s`. `y` stays under `x`, and `z` is removed from
        // `x`.
        let before = schema! {
            (create_field_with_id("s", schema! {
                (create_field_with_id("x", schema! {
                    (create_field_with_id("y", DataType::INTEGER, true, 5)),
                    (create_field_with_id("z", DataType::INTEGER, true, 4)),
                }, true, 2)),
            }, true, 1)),
        };
        let after = schema! {
            (create_field_with_id("x", schema! {
                (create_field_with_id("y", DataType::INTEGER, true, 5)),
            }, true, 2)),
        };

        // WHEN: the schemas are compared
        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        // THEN: `z` is in the subtree of the removed `s`, so it is not reported separately
        assert!(diff.added_fields.is_empty());
        assert_eq!(diff.removed_fields.len(), 1);
        assert_eq!(diff.removed_fields[0].path, column_name!("s"));
        assert_eq!(
            updates_by_path(&diff),
            HashMap::from([(column_name!("x"), vec![FieldChangeKind::ParentChanged])])
        );
    }

    fn xy_struct(first: (&str, i64), second: (&str, i64)) -> StructType {
        schema! {
            (create_field_with_id(first.0, DataType::INTEGER, true, first.1)),
            (create_field_with_id(second.0, DataType::INTEGER, true, second.1)),
        }
    }

    #[rstest]
    #[case::top_level(xy_struct(("x", 1), ("y", 2)), xy_struct(("y", 2), ("x", 1)))]
    #[case::nested_struct(
        schema! { (create_field_with_id("s", xy_struct(("x", 2), ("y", 3)), true, 1)) },
        schema! { (create_field_with_id("s", xy_struct(("y", 3), ("x", 2)), true, 1)) }
    )]
    #[case::array_element(
        schema! {
            (create_field_with_id("a", ArrayType::new(xy_struct(("x", 2), ("y", 3)), true), true, 1)),
        },
        schema! {
            (create_field_with_id("a", ArrayType::new(xy_struct(("y", 3), ("x", 2)), true), true, 1)),
        }
    )]
    #[case::map_value(
        schema! {
            (create_field_with_id(
                "m",
                MapType::new(DataType::STRING, xy_struct(("x", 2), ("y", 3)), true),
                true,
                1,
            )),
        },
        schema! {
            (create_field_with_id(
                "m",
                MapType::new(DataType::STRING, xy_struct(("y", 3), ("x", 2)), true),
                true,
                1,
            )),
        }
    )]
    fn test_reordering_fields_in_the_same_struct_is_not_a_move(
        #[case] before: StructType,
        #[case] after: StructType,
    ) {
        // GIVEN: two schemas with the same fields in a different order
        // WHEN: the schemas are compared
        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        // THEN: the diff is empty
        assert!(diff.is_empty(), "unexpected changes: {diff:?}");
    }

    #[test]
    fn test_renaming_a_parent_does_not_move_its_fields() {
        // GIVEN: a parent that is renamed and has unchanged children
        let before =
            schema! { (create_field_with_id("s", xy_struct(("x", 2), ("y", 3)), true, 1)) };
        let after =
            schema! { (create_field_with_id("renamed", xy_struct(("x", 2), ("y", 3)), true, 1)) };

        // WHEN: the schemas are compared
        let diff = SchemaDiff::try_new(&before, &after).unwrap();

        // THEN: only the expected changes are reported
        assert!(diff.added_fields.is_empty());
        assert!(diff.removed_fields.is_empty());
        assert_eq!(
            updates_by_path(&diff),
            HashMap::from([(column_name!("renamed"), vec![FieldChangeKind::Renamed])])
        );
    }

    /// Diffs two schemas of a table in column mapping mode `id`.
    fn diff_in_id_mode(
        before: &StructType,
        after: &StructType,
    ) -> Result<SchemaDiff, SchemaDiffError> {
        SchemaDiff::try_new(before, after)
    }

    /// Asserts that `result` is the validator's error for the schema on `side`, with a message
    /// that contains `message`.
    #[track_caller]
    fn assert_invalid_schema(
        result: Result<SchemaDiff, SchemaDiffError>,
        side: SchemaSide,
        message: &str,
    ) {
        match result {
            Err(SchemaDiffError::InvalidSchema {
                side: actual,
                source,
            }) => {
                assert_eq!(actual, side);
                let source = source.to_string();
                assert!(source.contains(message), "{source}");
            }
            other => panic!("expected InvalidSchema on the {side} side, got {other:?}"),
        }
    }

    fn field(name: &str, data_type: impl Into<DataType>, id: i64) -> StructField {
        create_field_with_id(name, data_type, true, id)
    }

    fn array(element: impl Into<DataType>, contains_null: bool) -> DataType {
        ArrayType::new(element, contains_null).into()
    }

    fn map(key: impl Into<DataType>, value: impl Into<DataType>, contains_null: bool) -> DataType {
        MapType::new(key, value, contains_null).into()
    }

    /// The content of a diff: the paths of the added fields (names after), of the removed fields
    /// (names before), and of the updated fields (names after) with their changes, and whether
    /// the diff is breaking.
    struct Expected {
        added: Vec<ColumnName>,
        removed: Vec<ColumnName>,
        updated: Vec<(ColumnName, Vec<FieldChangeKind>)>,
        breaking: bool,
    }

    fn expect(
        added: &[&str],
        removed: &[&str],
        updated: Vec<(&str, Vec<FieldChangeKind>)>,
        breaking: bool,
    ) -> Expected {
        let paths = |paths: &[&str]| paths.iter().map(|path| path.parse().unwrap()).collect();
        Expected {
            added: paths(added),
            removed: paths(removed),
            updated: updated
                .into_iter()
                .map(|(path, changes)| (path.parse().unwrap(), changes))
                .collect(),
            breaking,
        }
    }

    /// Asserts that `diff` holds exactly the changes of `expected`, in the same order. Also
    /// checks that each added field is the field at the end of its path, and the summary
    /// methods `change_count` and `is_empty`.
    #[track_caller]
    fn assert_diff(diff: &SchemaDiff, expected: &Expected) {
        let added: Vec<_> = diff.added_fields.iter().map(|f| f.path.clone()).collect();
        assert_eq!(added, expected.added, "added fields");
        for added in &diff.added_fields {
            assert_eq!(added.path.path().last(), Some(added.field.name()));
        }
        let removed: Vec<_> = diff.removed_fields.iter().map(|f| f.path.clone()).collect();
        assert_eq!(removed, expected.removed, "removed fields");
        let updated: Vec<_> = diff
            .updated_fields
            .iter()
            .map(|u| (u.path.clone(), u.changes.clone()))
            .collect();
        assert_eq!(updated, expected.updated, "updated fields");
        assert_eq!(diff.has_breaking_changes(), expected.breaking, "breaking");
        let count = expected.added.len() + expected.removed.len() + expected.updated.len();
        assert_eq!(diff.change_count(), count);
        assert_eq!(diff.is_empty(), count == 0);
    }

    #[rstest]
    #[case::located_field_type(
        field("f", DataType::INTEGER, 1),
        field("f", DataType::LONG, 1),
        vec![type_changed(&[], DataType::INTEGER, DataType::LONG)],
        true,
    )]
    #[case::located_kind_of_type(
        field("f", array(DataType::INTEGER, true), 1),
        field("f", map(DataType::INTEGER, DataType::INTEGER, true), 1),
        vec![type_changed(
            &[],
            array(DataType::INTEGER, true),
            map(DataType::INTEGER, DataType::INTEGER, true),
        )],
        true,
    )]
    #[case::located_element_type_and_nullability(
        field("f", array(DataType::INTEGER, false), 1),
        field("f", array(DataType::LONG, true), 1),
        vec![
            type_changed(&[ArrayElement], DataType::INTEGER, DataType::LONG),
            container_loosened(&[ArrayElement]),
        ],
        true,
    )]
    #[case::located_nested_arrays_inner_first(
        field("f", array(array(DataType::INTEGER, true), true), 1),
        field("f", array(array(DataType::LONG, false), false), 1),
        vec![
            type_changed(&[ArrayElement, ArrayElement], DataType::INTEGER, DataType::LONG),
            container_tightened(&[ArrayElement, ArrayElement]),
            container_tightened(&[ArrayElement]),
        ],
        true,
    )]
    #[case::located_map_key_then_value_then_value_nullability(
        field("f", map(array(DataType::INTEGER, true), DataType::INTEGER, false), 1),
        field("f", map(array(DataType::INTEGER, false), DataType::STRING, true), 1),
        vec![
            container_tightened(&[MapKey, ArrayElement]),
            type_changed(&[MapValue], DataType::INTEGER, DataType::STRING),
            container_loosened(&[MapValue]),
        ],
        true,
    )]
    #[case::located_map_inside_array_then_element_nullability(
        field("f", array(map(DataType::STRING, DataType::INTEGER, true), true), 1),
        field("f", array(map(DataType::STRING, DataType::LONG, true), false), 1),
        vec![
            type_changed(&[ArrayElement, MapValue], DataType::INTEGER, DataType::LONG),
            container_tightened(&[ArrayElement]),
        ],
        true,
    )]
    fn test_changes_to_the_type_of_one_field(
        #[case] before: StructField,
        #[case] after: StructField,
        #[case] changes: Vec<FieldChangeKind>,
        #[case] breaking: bool,
    ) {
        // GIVEN: a field whose type changes, and no other field
        let path = before.name().clone();
        let before = StructType::try_new([before]).unwrap();
        let after = StructType::try_new([after]).unwrap();

        // WHEN: the schemas are compared
        let diff = diff_in_id_mode(&before, &after).unwrap();

        // THEN: the field has exactly the expected changes, at their positions in its type
        assert_diff(
            &diff,
            &expect(&[], &[], vec![(path.as_str(), changes)], breaking),
        );
    }

    #[rstest]
    #[case::type_changes_of_nested_fields_belong_to_the_nested_field(
        schema! {
            (field("a", array(schema! {
                (field("m", map(DataType::STRING, array(DataType::INTEGER, true), true), 2)),
            }, true), 1)),
        },
        schema! {
            (field("a", array(schema! {
                (field("m", map(DataType::STRING, array(DataType::LONG, true), true), 2)),
            }, true), 1)),
        },
        expect(
            &[],
            &[],
            vec![(
                "a.element.m",
                vec![type_changed(&[MapValue, ArrayElement], DataType::INTEGER, DataType::LONG)],
            )],
            true,
        ),
    )]
    fn test_changes_to_nested_fields(
        #[case] before: StructType,
        #[case] after: StructType,
        #[case] expected: Expected,
    ) {
        // GIVEN: two schemas whose nested fields differ, inside structs, arrays, and maps
        // WHEN: the schemas are compared
        let diff = diff_in_id_mode(&before, &after).unwrap();

        // THEN: the diff holds exactly the expected changes. An added or removed struct is one
        // entry, and a struct whose fields change is not itself updated.
        assert_diff(&diff, &expected);
    }

    fn int_struct(name: &str, id: i64) -> StructType {
        schema! { (create_field_with_id(name, DataType::INTEGER, true, id)) }
    }

    /// A field in `name` mode whose physical name is `physical`.
    fn stored_as(name: &str, data_type: impl Into<DataType>, physical: &str) -> StructField {
        StructField::nullable(name, data_type).add_metadata([(
            "delta.columnMapping.physicalName",
            MetadataValue::String(physical.to_string()),
        )])
    }

    /// A nullable field with the column mapping ID `id` and the physical name `physical`.
    fn mapped_as(
        name: &str,
        data_type: impl Into<DataType>,
        id: i64,
        physical: &str,
    ) -> StructField {
        stored_as(name, data_type, physical)
            .add_metadata([("delta.columnMapping.id", MetadataValue::Number(id))])
    }

    /// A field with a column mapping ID and no physical name.
    fn with_only_id(name: &str, id: i64) -> StructField {
        StructField::nullable(name, DataType::INTEGER)
            .add_metadata([("delta.columnMapping.id", MetadataValue::Number(id))])
    }

    /// A struct field `name` with ID `id` stored as `col-s`, whose fields are stored as `col-dup`
    /// with the IDs `100`, `101`, ...
    fn struct_with_duplicates(name: &str, id: i64, fields: &[&str]) -> StructField {
        let fields = StructType::try_new(
            fields
                .iter()
                .zip(100..)
                .map(|(f, id)| mapped_as(f, DataType::INTEGER, id, "col-dup")),
        )
        .unwrap();
        mapped_as(name, fields, id, "col-s")
    }

    #[rstest]
    #[case::top_level_before(
        schema! {
            (mapped_as("a", DataType::INTEGER, 1, "col-a")),
            (mapped_as("b", DataType::INTEGER, 2, "col-a")),
        },
        schema! { (mapped_as("a", DataType::INTEGER, 1, "col-a")) },
        SchemaSide::Before,
    )]
    #[case::top_level_after(
        schema! { (mapped_as("a", DataType::INTEGER, 1, "col-a")) },
        schema! {
            (mapped_as("a", DataType::INTEGER, 1, "col-a")),
            (mapped_as("b", DataType::INTEGER, 2, "col-a")),
        },
        SchemaSide::After,
    )]
    #[case::before_under_a_renamed_parent(
        schema! { (struct_with_duplicates("s", 1, &["y", "z"])) },
        schema! { (struct_with_duplicates("s2", 1, &["y"])) },
        SchemaSide::Before,
    )]
    #[case::after_under_a_renamed_parent(
        schema! { (struct_with_duplicates("s", 1, &["y"])) },
        schema! { (struct_with_duplicates("s2", 1, &["y", "z"])) },
        SchemaSide::After,
    )]
    fn test_fields_of_a_struct_that_share_a_physical_name_are_an_error(
        #[case] before: StructType,
        #[case] after: StructType,
        #[case] side: SchemaSide,
    ) {
        // GIVEN: a struct with two fields, with distinct IDs, stored under the same physical name
        // WHEN: the schemas are compared
        let result = SchemaDiff::try_new(&before, &after);

        // THEN: the validator rejects the schema that holds them for the duplicate physical name
        assert_invalid_schema(result, side, "Duplicate `delta.columnMapping.physicalName`");
    }

    #[rstest]
    #[case::added_field_without_an_id(
        schema! { (create_field_with_id("a", DataType::INTEGER, true, 1)) },
        schema! {
            (create_field_with_id("a", DataType::INTEGER, true, 1)),
            (stored_as("b", DataType::INTEGER, "col_2")),
        },
        SchemaSide::After,
        "field 'b' lacks the delta.columnMapping.id annotation",
    )]
    #[case::field_without_an_id_inside_a_removed_struct(
        schema! {
            (field("s", schema! { (stored_as("x", DataType::INTEGER, "col_3")) }, 2)),
        },
        schema! {},
        SchemaSide::Before,
        "lacks the delta.columnMapping.id annotation",
    )]
    #[case::added_field_without_a_physical_name(
        schema! { (create_field_with_id("s", int_struct("x", 2), true, 1)) },
        schema! {
            (create_field_with_id("s", schema! {
                (create_field_with_id("x", DataType::INTEGER, true, 2)),
                (with_only_id("y", 3)),
            }, true, 1)),
        },
        SchemaSide::After,
        "lacks the delta.columnMapping.physicalName annotation",
    )]
    #[case::field_without_a_physical_name_inside_an_added_struct(
        schema! {},
        schema! { (create_field_with_id("s", schema! { (with_only_id("x", 2)) }, true, 1)) },
        SchemaSide::After,
        "lacks the delta.columnMapping.physicalName annotation",
    )]
    #[case::field_without_a_physical_name_inside_an_array_element(
        schema! { (field("a", array(int_struct("x", 2), true), 1)) },
        schema! { (field("a", array(schema! { (with_only_id("x", 2)) }, true), 1)) },
        SchemaSide::After,
        "lacks the delta.columnMapping.physicalName annotation",
    )]
    #[case::field_without_an_id_inside_a_map_value(
        schema! {
            (field("m", map(DataType::STRING, schema! {
                (stored_as("v", DataType::INTEGER, "col_2")),
            }, true), 1)),
        },
        schema! { (field("m", map(DataType::STRING, int_struct("v", 2), true), 1)) },
        SchemaSide::Before,
        "lacks the delta.columnMapping.id annotation",
    )]
    #[case::removed_field_without_a_physical_name(
        schema! { (with_only_id("a", 1)) },
        schema! {},
        SchemaSide::Before,
        "field 'a' lacks the delta.columnMapping.physicalName annotation",
    )]
    #[case::duplicate_id_after(
        schema! { (create_field_with_id("a", DataType::INTEGER, true, 1)) },
        schema! {
            (create_field_with_id("a", DataType::INTEGER, true, 1)),
            (mapped_as("b", DataType::INTEGER, 1, "col_b")),
        },
        SchemaSide::After,
        "Duplicate column mapping ID 1",
    )]
    #[case::both_invalid_reports_the_schema_before(
        schema! { (with_only_id("a", 1)) },
        schema! { (with_only_id("b", 2)) },
        SchemaSide::Before,
        "field 'a' lacks the delta.columnMapping.physicalName annotation",
    )]
    fn test_a_schema_that_is_invalid_for_its_mode_is_an_error(
        #[case] before: StructType,
        #[case] after: StructType,
        #[case] side: SchemaSide,
        #[case] message: &str,
    ) {
        // GIVEN: a schema in which a field lacks its field ID or physical name, or a field ID
        // occurs twice, even in a field that exists in that schema only
        // WHEN: the schemas are compared
        let result = SchemaDiff::try_new(&before, &after);

        // THEN: the validator rejects that schema
        assert_invalid_schema(result, side, message);
    }

    #[test]
    fn test_a_field_without_a_field_id_is_an_error() {
        // GIVEN: an added field with a malformed `delta.metadataSpec`, which exempts it from the
        // column mapping validation, and without a field ID
        let lost = StructField::nullable("lost", DataType::INTEGER)
            .add_metadata([("delta.metadataSpec", MetadataValue::Boolean(false))]);
        let before = schema! { (create_field_with_id("a", DataType::INTEGER, true, 1)) };
        let after = schema! { (create_field_with_id("a", DataType::INTEGER, true, 1)), (lost) };

        // WHEN: the schemas are diffed
        let result = SchemaDiff::try_new(&before, &after);

        // THEN: the field is reported instead of being left out of the diff
        let Err(SchemaDiffError::MissingFieldId { path }) = &result else {
            panic!("expected an error for the field without an ID, got {result:?}");
        };
        assert_eq!(*path, column_name!("lost"));
    }

    #[test]
    fn test_conversion_to_kernel_error_does_not_wrap_the_validator_error() {
        // GIVEN: an invalid schema, and a field ID that gets a new physical name
        let invalid = schema! { (with_only_id("a", 1)) };
        let valid = schema! { (create_field_with_id("a", DataType::INTEGER, true, 1)) };
        let new_physical_name = schema! { (mapped_as("a", DataType::INTEGER, 1, "col_2")) };

        // WHEN: the errors are converted into `KernelError`s
        let invalid_error = KernelError::from(SchemaDiff::try_new(&invalid, &valid).unwrap_err());
        let name_error =
            KernelError::from(SchemaDiff::try_new(&valid, &new_physical_name).unwrap_err());

        // THEN: the validator's error is passed on as it is, and the other error becomes a
        // schema error with its message
        assert_eq!(
            invalid_error.to_string(),
            "Schema error: Column mapping is enabled but field 'a' lacks the \
             delta.columnMapping.physicalName annotation"
        );
        assert_eq!(
            name_error.to_string(),
            "Schema error: Field with ID 1 at path 'a' has inconsistent physical names: 'col_1' -> \
             'col_2'. Physical names must not change for the same field ID."
        );
    }
}
