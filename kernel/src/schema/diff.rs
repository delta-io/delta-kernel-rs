//! Schema diffing for Delta Lake schemas.
//!
//! [`SchemaDiff`] compares two schemas of a table field by field, through nested structs, arrays,
//! and maps. For two schemas in the same column mapping mode, or without column mapping before and
//! in `name` mode after, a field is the same field before and after if the struct that holds it
//! holds it under the same physical name ([`StructField::physical_name`], each schema with its own
//! column mapping mode). Without column mapping, the physical name is the field's name. For the
//! other pairs of modes, see [`SchemaDiff::try_new`].

// Without `declarative-cdf-in-dev`, nothing outside this module uses the diff; with it, only
// tests use some parts of its API.
#![allow(dead_code)]

use std::collections::HashMap;

use super::{
    ColumnMetadataKey, ColumnName, DataType, MakePhysical, MetadataKey, StructField, StructType,
};
use crate::table_features::ColumnMappingMode;
use crate::{KernelError, KernelResult};

/// The difference between two schemas of a table: the fields that were added, removed, or
/// changed.
///
/// The lists are in a deterministic order that follows the walk over both schemas.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct SchemaDiff {
    /// Fields that were added in the new schema. A field added with its parent is not listed,
    /// because it is in the subtree of the added parent. The fields added to one struct are in
    /// the order of the new schema. Structs are visited in the order of the original schema, so
    /// across structs the list does not follow the order of the new schema.
    pub(crate) added_fields: Vec<UnmatchedField>,
    /// Fields that were removed from the original schema, in its depth-first order. A field
    /// removed with its parent is not listed, because it was in the subtree of the removed
    /// parent.
    pub(crate) removed_fields: Vec<UnmatchedField>,
    /// Fields that were modified between schemas, in the depth-first order of the original
    /// schema: a field's update comes before the updates of the fields nested in it.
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
    /// The names of the field's ancestors before the change, followed by the field's name. For a
    /// field added under a struct renamed from `a` to `b`, this is `a.x`.
    pub(crate) before_path: ColumnName,
    /// The names of the field's ancestors after the change, followed by the field's name. For a
    /// field removed from a struct renamed from `a` to `b`, this is `b.x`.
    pub(crate) after_path: ColumnName,
}

/// A field, at any nesting level, that is present in both schemas and whose definition differs.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct UpdatedField {
    /// The field as it existed in the original schema
    pub(crate) before: StructField,
    /// The field as it exists in the new schema
    pub(crate) after: StructField,
    /// The path to this field with the names before the change
    pub(crate) before_path: ColumnName,
    /// The path to this field with the names after the change
    pub(crate) after_path: ColumnName,
    /// The changes to the field, in this order: `Renamed`, a change of the field's nullability,
    /// the changes inside its type (see [`FieldChangeKind`]), `MetadataChanged`.
    pub(crate) changes: Vec<FieldChangeKind>,
}

/// One change to an [`UpdatedField`].
///
/// The changes inside the field's type stop at the next nested struct, whose fields have their
/// own updates. `position` is the place of the change inside the field's type, as the `element`,
/// `key`, and `value` steps from the field, empty for the field's own type. The changes inside a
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
        position: Vec<&'static str>,
        before: DataType,
        after: DataType,
    },
    /// The array element or map value at `position` became nullable.
    ContainerNullabilityLoosened { position: Vec<&'static str> },
    /// The array element or map value at `position` became non-nullable.
    ContainerNullabilityTightened { position: Vec<&'static str> },
}

/// Errors that can occur during schema diffing
#[derive(Debug, thiserror::Error)]
pub(crate) enum SchemaDiffError {
    /// A schema is not valid for its column mapping mode. `source` is the error of the
    /// validator that also checks the schema of every table version.
    #[error("Invalid schema {side} the change: {source}")]
    InvalidSchema {
        side: SchemaSide,
        source: KernelError,
    },
    /// A field ID has two physical names.
    #[error(
        "Field with ID {field_id} at path '{path}' has inconsistent physical names: '{before}' -> '{after}'. Physical names must not change for the same field ID."
    )]
    PhysicalNameChanged {
        field_id: i64,
        path: ColumnName,
        before: String,
        after: String,
    },
    /// The field at the same physical path has a different field ID.
    #[error(
        "Field at path '{path}' keeps its physical name but changes its column mapping ID from \
         {before} to {after}"
    )]
    FieldIdChanged {
        path: ColumnName,
        before: i64,
        after: i64,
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
    /// Computes the difference between `before`, a schema of a table in the column mapping mode
    /// `before_mode`, and `after`, a schema of the same table in the mode `after_mode`.
    ///
    /// How fields are matched depends on the two modes:
    /// - The same mode on both sides: fields are matched by physical name, which without column
    ///   mapping is the field's name. In mode `name` or `id`, the field IDs are also checked
    ///   against the matching: a field ID keeps its physical name, and the field at a physical path
    ///   keeps its field ID. A field is matched only within a matched parent: if the parent is
    ///   removed and added, for example because it gets a new ID and physical name, the field is
    ///   part of the removed and the added parent, even if it keeps its own ID and physical name.
    /// - `None` before and `Name` after: a field's name before is matched with its physical name
    ///   after, because turning on column mapping in `name` mode keeps the names under which the
    ///   data files store the columns.
    /// - Any other pair: no field keeps its identity. The diff removes every top-level field of
    ///   `before` and adds every top-level field of `after`, in schema order, and has no updates.
    ///   This result reflects the change of the mode, not edits to the columns.
    ///
    /// Each schema is first checked for its own mode invariants, with the same validation that
    /// the schema of every table version passes. Errors come in this order: the schema before is
    /// invalid, the schema after is invalid, then field ID changes, then physical name changes,
    /// each for the first field in the schema before that changes.
    pub(crate) fn try_new(
        before: &StructType,
        before_mode: ColumnMappingMode,
        after: &StructType,
        after_mode: ColumnMappingMode,
    ) -> Result<Self, SchemaDiffError> {
        for (side, schema, mode) in [
            (SchemaSide::Before, before, before_mode),
            (SchemaSide::After, after, after_mode),
        ] {
            MakePhysical::validate_read_column_mapping(mode, schema)
                .map_err(|source| SchemaDiffError::InvalidSchema { side, source })?;
        }
        Ok(match Matching::for_modes(before_mode, after_mode) {
            Matching::PhysicalName { check_field_ids } => {
                let diff =
                    SchemaWalk::run(before, before_mode, after, after_mode, check_field_ids)?;
                if check_field_ids {
                    check_physical_names(before, after, before_mode)?;
                }
                diff
            }
            Matching::ReplaceAll => replace_all_fields(before, after),
        })
    }

    /// Returns true if there are no differences between the schemas
    pub(crate) fn is_empty(&self) -> bool {
        self.added_fields.is_empty()
            && self.removed_fields.is_empty()
            && self.updated_fields.is_empty()
    }

    /// Returns the total number of changes
    pub(crate) fn change_count(&self) -> usize {
        self.added_fields.len() + self.removed_fields.len() + self.updated_fields.len()
    }

    /// Returns true if the diff has an added non-nullable field, or an update with a breaking
    /// change (see `is_breaking_change`). A field that moves to another parent and keeps its
    /// field ID is a removed and an added field, and counts as breaking only through the added
    /// field.
    pub(crate) fn has_breaking_changes(&self) -> bool {
        self.breaking_changes
    }

    /// Get all changes (both top-level and nested)
    pub(crate) fn all_changes(&self) -> (&[UnmatchedField], &[UnmatchedField], &[UpdatedField]) {
        (
            &self.added_fields,
            &self.removed_fields,
            &self.updated_fields,
        )
    }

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
            .filter(|f| f.after_path.path().len() == 1)
            .collect();
        let removed = self
            .removed_fields
            .iter()
            .filter(|f| f.after_path.path().len() == 1)
            .collect();
        let updated = self
            .updated_fields
            .iter()
            .filter(|f| f.after_path.path().len() == 1)
            .collect();
        (added, removed, updated)
    }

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
            .filter(|f| f.after_path.path().len() > 1)
            .collect();
        let removed = self
            .removed_fields
            .iter()
            .filter(|f| f.after_path.path().len() > 1)
            .collect();
        let updated = self
            .updated_fields
            .iter()
            .filter(|f| f.after_path.path().len() > 1)
            .collect();
        (added, removed, updated)
    }
}

/// How [`SchemaDiff::try_new`] matches the fields of two schemas, derived from their column mapping
/// modes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Matching {
    /// Fields are matched by `StructField::physical_name`, each schema with its own mode. If
    /// `check_field_ids` is set, the field IDs are also checked against the matching.
    PhysicalName { check_field_ids: bool },
    /// No field keeps its identity.
    ReplaceAll,
}

impl Matching {
    fn for_modes(before_mode: ColumnMappingMode, after_mode: ColumnMappingMode) -> Self {
        match (before_mode, after_mode) {
            // Within `name` or `id` mode, the data files store a field under the same physical name
            // before and after, and the field keeps its field ID.
            (ColumnMappingMode::Name, ColumnMappingMode::Name)
            | (ColumnMappingMode::Id, ColumnMappingMode::Id) => Self::PhysicalName {
                check_field_ids: true,
            },
            // Without column mapping, the data files store a field under its name, and field IDs
            // are at most stale annotations. Turning on `name` mode keeps the names as physical
            // names.
            (ColumnMappingMode::None, ColumnMappingMode::None)
            | (ColumnMappingMode::None, ColumnMappingMode::Name) => Self::PhysicalName {
                check_field_ids: false,
            },
            // Turning column mapping off, turning it on in `id` mode, or switching between `name`
            // and `id` changes how readers find the columns in the data files. Data files written
            // before may not be readable as the same columns afterwards.
            (ColumnMappingMode::None, ColumnMappingMode::Id)
            | (ColumnMappingMode::Name, ColumnMappingMode::None)
            | (ColumnMappingMode::Name, ColumnMappingMode::Id)
            | (ColumnMappingMode::Id, ColumnMappingMode::None)
            | (ColumnMappingMode::Id, ColumnMappingMode::Name) => Self::ReplaceAll,
        }
    }
}

/// The diff that removes every top-level field of `before` and adds every top-level field of
/// `after`.
fn replace_all_fields(before: &StructType, after: &StructType) -> SchemaDiff {
    let top_level = |schema: &StructType| -> Vec<UnmatchedField> {
        schema
            .fields()
            .map(|field| {
                let path = ColumnName::new([field.name()]);
                UnmatchedField {
                    field: field.clone(),
                    before_path: path.clone(),
                    after_path: path,
                }
            })
            .collect()
    };
    let added_fields = top_level(after);
    let breaking_changes = compute_has_breaking_changes(&added_fields, &[]);
    SchemaDiff {
        added_fields,
        removed_fields: top_level(before),
        updated_fields: Vec::new(),
        breaking_changes,
    }
}

/// One recursive walk over two schemas in parallel. A pair of structs matches its fields by
/// physical name; unmatched fields are removed or added, and their subtrees are not visited. If
/// `check_field_ids` is set, the walk fails on the first matched pair, in the order of the schema
/// before, whose field IDs differ.
struct SchemaWalk {
    before_mode: ColumnMappingMode,
    after_mode: ColumnMappingMode,
    check_field_ids: bool,
    added_fields: Vec<UnmatchedField>,
    removed_fields: Vec<UnmatchedField>,
    updated_fields: Vec<UpdatedField>,
}

impl SchemaWalk {
    fn run(
        before: &StructType,
        before_mode: ColumnMappingMode,
        after: &StructType,
        after_mode: ColumnMappingMode,
        check_field_ids: bool,
    ) -> KernelResult<SchemaDiff, SchemaDiffError> {
        let mut walk = Self {
            before_mode,
            after_mode,
            check_field_ids,
            added_fields: Vec::new(),
            removed_fields: Vec::new(),
            updated_fields: Vec::new(),
        };
        let root = ColumnName::default();
        walk.compare_structs(before, after, &root, &root)?;
        let breaking_changes =
            compute_has_breaking_changes(&walk.added_fields, &walk.updated_fields);
        Ok(SchemaDiff {
            added_fields: walk.added_fields,
            removed_fields: walk.removed_fields,
            updated_fields: walk.updated_fields,
            breaking_changes,
        })
    }

    /// Compares the fields of two structs. `before_path` and `after_path` are the paths of the
    /// structs in the names of each schema.
    fn compare_structs<'a>(
        &mut self,
        before: &'a StructType,
        after: &'a StructType,
        before_path: &ColumnName,
        after_path: &ColumnName,
    ) -> KernelResult<(), SchemaDiffError> {
        // The differ relies on the schema validation for unique physical names within a struct, and
        // a table schema does not contain metadata columns. Without column mapping the physical
        // names are the field names, which `StructType` keys by.
        let mut unmatched: HashMap<_, _> = after
            .fields()
            .map(|field| (field.physical_name(self.after_mode), field))
            .collect();
        for before_field in before.fields() {
            let field_before_path = child_path(before_path, before_field.name());
            match unmatched.remove(before_field.physical_name(self.before_mode)) {
                Some(after_field) => {
                    let field_after_path = child_path(after_path, after_field.name());
                    if self.check_field_ids {
                        check_field_id(before_field, after_field, &field_after_path)?;
                    }
                    self.compare_fields(
                        before_field,
                        after_field,
                        field_before_path,
                        field_after_path,
                    )?
                }
                None => self.removed_fields.push(UnmatchedField {
                    field: before_field.clone(),
                    before_path: field_before_path,
                    after_path: child_path(after_path, before_field.name()),
                }),
            }
        }
        for field in after.fields() {
            if unmatched.contains_key(field.physical_name(self.after_mode)) {
                self.added_fields.push(UnmatchedField {
                    field: field.clone(),
                    before_path: child_path(before_path, field.name()),
                    after_path: child_path(after_path, field.name()),
                });
            }
        }
        Ok(())
    }

    /// Compares two matched fields, then the structs nested in their types.
    fn compare_fields<'a>(
        &mut self,
        before: &'a StructField,
        after: &'a StructField,
        before_path: ColumnName,
        after_path: ColumnName,
    ) -> KernelResult<(), SchemaDiffError> {
        let mut changes = Vec::new();
        if before.name() != after.name() {
            changes.push(FieldChangeKind::Renamed);
        }
        if let Some(change) = check_field_nullability_change(before.nullable, after.nullable) {
            changes.push(change);
        }
        let mut nested_structs = Vec::new();
        compare_types(
            before.data_type(),
            after.data_type(),
            &mut Vec::new(),
            &mut changes,
            &mut nested_structs,
        );
        if has_metadata_changes(before, after) {
            changes.push(FieldChangeKind::MetadataChanged);
        }
        if !changes.is_empty() {
            self.updated_fields.push(UpdatedField {
                before: before.clone(),
                after: after.clone(),
                before_path: before_path.clone(),
                after_path: after_path.clone(),
                changes,
            });
        }
        for (before_struct, after_struct, position) in nested_structs {
            self.compare_structs(
                before_struct,
                after_struct,
                &position_path(&before_path, &position),
                &position_path(&after_path, &position),
            )?;
        }
        Ok(())
    }
}

/// A pair of structs at the same position inside two types, with that position.
type NestedStructs<'a> = Vec<(&'a StructType, &'a StructType, Vec<&'static str>)>;

/// Compares two types through arrays and maps. Appends each change to `changes`, in the order
/// that [`FieldChangeKind`] describes, and each pair of structs to `nested_structs`.
fn compare_types<'a>(
    before: &'a DataType,
    after: &'a DataType,
    position: &mut Vec<&'static str>,
    changes: &mut Vec<FieldChangeKind>,
    nested_structs: &mut NestedStructs<'a>,
) {
    match (before, after) {
        (DataType::Struct(before), DataType::Struct(after)) => {
            nested_structs.push((before, after, position.clone()))
        }
        (DataType::Array(before), DataType::Array(after)) => {
            position.push("element");
            compare_types(
                before.element_type(),
                after.element_type(),
                position,
                changes,
                nested_structs,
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
            position.push("key");
            compare_types(
                before.key_type(),
                after.key_type(),
                position,
                changes,
                nested_structs,
            );
            position.pop();
            position.push("value");
            compare_types(
                before.value_type(),
                after.value_type(),
                position,
                changes,
                nested_structs,
            );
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
    position: &[&'static str],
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

/// The change of a field's nullability, if any.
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

/// Whether `change` makes a diff breaking (see [`SchemaDiff::has_breaking_changes`]).
fn is_breaking_change(change: &FieldChangeKind) -> bool {
    matches!(
        change,
        FieldChangeKind::TypeChanged { .. }
            | FieldChangeKind::NullabilityTightened
            | FieldChangeKind::ContainerNullabilityTightened { .. }
            | FieldChangeKind::MetadataChanged
    )
}

/// Computes whether the added and updated fields contain breaking changes
fn compute_has_breaking_changes(
    added_fields: &[UnmatchedField],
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

/// The prefix of the field metadata keys that the Delta protocol reserves for column mapping
/// (`delta.columnMapping.id`, `delta.columnMapping.physicalName`, ...).
const COLUMN_MAPPING_KEY_PREFIX: &str = "delta.columnMapping.";

/// Whether the metadata of two fields differs, apart from column mapping and Parquet field ID
/// annotations.
fn has_metadata_changes(before: &StructField, after: &StructField) -> bool {
    // Parquet field IDs are not defined by the protocol, but Kernel writes them with column
    // mapping.
    const PARQUET_FIELD_ID_KEYS: [ColumnMetadataKey; 2] = [
        ColumnMetadataKey::ParquetFieldId,
        ColumnMetadataKey::ParquetFieldNestedIds,
    ];
    let is_compared = |key: &MetadataKey| {
        !key.as_str().starts_with(COLUMN_MAPPING_KEY_PREFIX)
            && !PARQUET_FIELD_ID_KEYS
                .iter()
                .any(|parquet_key| key.as_str() == parquet_key.as_ref())
    };
    let compared =
        |field: &StructField| field.metadata.keys().filter(|key| is_compared(key)).count();
    compared(before) != compared(after)
        || before
            .metadata
            .iter()
            .filter(|(key, _)| is_compared(key))
            .any(|(key, value)| after.metadata.get(key) != Some(value))
}

/// The path of the segment `name` below `parent`.
fn child_path(parent: &ColumnName, name: &str) -> ColumnName {
    parent.join(&ColumnName::new([name]))
}

/// The path of `position` below `parent`.
fn position_path(parent: &ColumnName, position: &[&str]) -> ColumnName {
    parent.join(&ColumnName::new(position.iter().copied()))
}

/// Checks that two fields matched at the same physical path have the same field ID. A field
/// without a field ID is a metadata column, which the validation exempts.
fn check_field_id(
    before: &StructField,
    after: &StructField,
    after_path: &ColumnName,
) -> KernelResult<(), SchemaDiffError> {
    if let (Some(before_id), Some(after_id)) =
        (before.column_mapping_id(), after.column_mapping_id())
        && before_id != after_id
    {
        return Err(SchemaDiffError::FieldIdChanged {
            path: after_path.clone(),
            before: before_id,
            after: after_id,
        });
    }
    Ok(())
}

/// A field of a schema in mode `name` or `id`, as the physical name check sees it.
struct IndexedField<'a> {
    field_id: i64,
    physical_name: &'a str,
    path: ColumnName,
}

/// Checks that a field ID keeps its physical name between two schemas in the same mode `name` or
/// `id`, wherever the field is in either schema, and reports the first field in the schema
/// before that does not. Both schemas have passed validation for `mode`.
fn check_physical_names(
    before: &StructType,
    after: &StructType,
    mode: ColumnMappingMode,
) -> KernelResult<(), SchemaDiffError> {
    let after_by_id: HashMap<_, _> = index_field_ids(after, mode)
        .into_iter()
        .map(|field| (field.field_id, field))
        .collect();
    let changed = index_field_ids(before, mode)
        .into_iter()
        .find_map(|before| {
            let after = after_by_id.get(&before.field_id)?;
            (after.physical_name != before.physical_name).then_some((before, after))
        });
    if let Some((before, after)) = changed {
        return Err(SchemaDiffError::PhysicalNameChanged {
            field_id: before.field_id,
            path: after.path.clone(),
            before: before.physical_name.to_string(),
            after: after.physical_name.to_string(),
        });
    }
    Ok(())
}

/// Lists the fields of `schema` that have a field ID, in schema order, a parent before its
/// nested fields. After validation for `mode`, only metadata columns, which the validator skips,
/// have none; the fields inside variant and file types are not visited.
fn index_field_ids(schema: &StructType, mode: ColumnMappingMode) -> Vec<IndexedField<'_>> {
    let mut fields = Vec::new();
    index_struct(schema, mode, &ColumnName::default(), &mut fields);
    fields
}

fn index_struct<'a>(
    schema: &'a StructType,
    mode: ColumnMappingMode,
    parent: &ColumnName,
    out: &mut Vec<IndexedField<'a>>,
) {
    for field in schema.fields() {
        let Some(field_id) = field.column_mapping_id() else {
            continue;
        };
        let path = child_path(parent, field.name());
        out.push(IndexedField {
            field_id,
            physical_name: field.physical_name(mode),
            path: path.clone(),
        });
        index_type(field.data_type(), mode, &path, out);
    }
}

fn index_type<'a>(
    data_type: &'a DataType,
    mode: ColumnMappingMode,
    path: &ColumnName,
    out: &mut Vec<IndexedField<'a>>,
) {
    match data_type {
        DataType::Struct(fields) => index_struct(fields, mode, path, out),
        DataType::Array(array) => index_type(
            array.element_type(),
            mode,
            &child_path(path, "element"),
            out,
        ),
        DataType::Map(map) => {
            index_type(map.key_type(), mode, &child_path(path, "key"), out);
            index_type(map.value_type(), mode, &child_path(path, "value"), out);
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use rstest::rstest;

    use super::FieldChangeKind::{NullabilityLoosened, NullabilityTightened};
    use super::*;
    use crate::expressions::column_name;
    use crate::schema::{ArrayType, DataType, MapType, MetadataValue, StructField, schema};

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
        position: &[&'static str],
        before: impl Into<DataType>,
        after: impl Into<DataType>,
    ) -> FieldChangeKind {
        FieldChangeKind::TypeChanged {
            position: position.to_vec(),
            before: before.into(),
            after: after.into(),
        }
    }

    fn container_loosened(position: &[&'static str]) -> FieldChangeKind {
        FieldChangeKind::ContainerNullabilityLoosened {
            position: position.to_vec(),
        }
    }

    fn container_tightened(position: &[&'static str]) -> FieldChangeKind {
        FieldChangeKind::ContainerNullabilityTightened {
            position: position.to_vec(),
        }
    }

    fn updated_paths(diff: &SchemaDiff) -> HashSet<ColumnName> {
        diff.updated_fields
            .iter()
            .map(|u| u.after_path.clone())
            .collect()
    }

    #[test]
    fn test_identical_schemas() {
        let schema = schema! {
            (create_field_with_id("id", DataType::LONG, false, 1)),
            (create_field_with_id("name", DataType::STRING, false, 2)),
        };

        let diff = diff_in_id_mode(&schema, &schema).unwrap();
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

        let diff = diff_in_id_mode(&before, &after).unwrap();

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

        let diff = diff_in_id_mode(&before, &after).unwrap();
        assert_eq!(diff.added_fields.len(), 1);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 0);
        assert_eq!(diff.added_fields[0].after_path, column_name!("name"));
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

        let diff = diff_in_id_mode(&before, &after).unwrap();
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

        let diff = diff_in_id_mode(&before, &after).unwrap();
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

        let diff = diff_in_id_mode(&before, &after).unwrap();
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

        let result = diff_in_id_mode(&before, &after);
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

        let result = diff_in_id_mode(&before, &after);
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

        let diff = diff_in_id_mode(&before, &after).unwrap();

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

        let diff = diff_in_id_mode(&before, &after).unwrap();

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

        let result = diff_in_id_mode(&schema_with_duplicates, &schema_with_duplicates);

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
                    after_path: column_name!("name"), // Top-level (depth 1)
                    before_path: column_name!("name"),
                },
                UnmatchedField {
                    field: nested_field.clone(),
                    after_path: column_name!("address.street"), // Nested (depth 2)
                    before_path: column_name!("address.street"),
                },
            ],
            removed_fields: vec![UnmatchedField {
                field: deeply_nested_field.clone(),
                after_path: column_name!("user.address.city"), // Deeply nested (depth 3)
                before_path: column_name!("user.address.city"),
            }],
            updated_fields: vec![],
            breaking_changes: false,
        };

        // Test top_level_changes - should only return depth 1 fields
        let (top_added, top_removed, top_updated) = diff.top_level_changes();
        assert_eq!(top_added.len(), 1);
        assert_eq!(top_added[0].after_path, column_name!("name"));
        assert_eq!(top_removed.len(), 0);
        assert_eq!(top_updated.len(), 0);

        // Test nested_changes - should only return depth > 1 fields
        let (nested_added, nested_removed, nested_updated) = diff.nested_changes();
        assert_eq!(nested_added.len(), 1);
        assert_eq!(nested_added[0].after_path, column_name!("address.street"));
        assert_eq!(nested_removed.len(), 1);
        assert_eq!(
            nested_removed[0].before_path,
            column_name!("user.address.city")
        );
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
        let diff = diff_in_id_mode(&without_user, &with_user).unwrap();

        assert_eq!(diff.added_fields.len(), 1);
        assert_eq!(diff.added_fields[0].after_path, column_name!("user"));
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 0);
        // The filtered paths would have been: user.name, user.email, user.address,
        // user.address.street, user.address.city
        assert!(diff.has_breaking_changes()); // Adding non-nullable struct field is breaking

        // CASE 2: Removing a parent struct - only parent should be reported, not nested fields
        let diff = diff_in_id_mode(&with_user, &without_user).unwrap();

        assert_eq!(diff.removed_fields.len(), 1);
        assert_eq!(diff.removed_fields[0].before_path, column_name!("user"));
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

        let diff = diff_in_id_mode(&before, &after).unwrap();
        assert_eq!(diff.added_fields.len(), 1);
        assert_eq!(diff.added_fields[0].after_path, column_name!("items"));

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

        let diff = diff_in_id_mode(&before, &after).unwrap();

        // Should see the nested field changes but NOT a type change on the parent struct
        assert_eq!(diff.added_fields.len(), 1);
        assert_eq!(diff.added_fields[0].after_path, column_name!("user.age"));
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(
            diff.updated_fields[0].after_path,
            column_name!("user.full_name")
        );
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![FieldChangeKind::Renamed]
        );

        // Crucially, there should be NO update reported for the "user" field itself
        // even though its DataType::Struct contains different nested fields
        let top_level_updates: Vec<_> = diff
            .updated_fields
            .iter()
            .filter(|u| u.after_path.path().len() == 1)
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

        let diff = diff_in_id_mode(&before, &after).unwrap();

        // This IS a real type change from primitive to struct
        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].after_path, column_name!("data"));
        // The new struct is part of the type change, so its field is not reported as added
        let new_type = after.field("data").unwrap().data_type().clone();
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![type_changed(&[], DataType::STRING, new_type)]
        );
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

        let diff = diff_in_id_mode(&before, &after).unwrap();

        // Should only see the nested field rename, not a change to the array container
        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(
            diff.updated_fields[0].after_path,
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
            .filter(|u| u.after_path == column_name!("items"))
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

        let diff = diff_in_id_mode(&before, &after).unwrap();

        // Should see: existing changed, existing_struct changed, existing_struct.old_name->new_name
        // renamed, new_struct added
        assert_eq!(diff.added_fields.len(), 1);
        assert_eq!(diff.added_fields[0].after_path, column_name!("new_struct"));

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

        let diff = diff_in_id_mode(&before, &after).unwrap();
        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);

        let update = &diff.updated_fields[0];
        assert_eq!(update.after_path, column_name!("user.full_name"));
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

        let diff = diff_in_id_mode(&before, &after).unwrap();
        assert_eq!(diff.added_fields.len(), 1);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 0);

        let added = &diff.added_fields[0];
        assert_eq!(added.after_path, column_name!("user.age"));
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

        let diff = diff_in_id_mode(&before, &after).unwrap();
        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);

        let update = &diff.updated_fields[0];
        assert_eq!(
            update.after_path,
            column_name!("level1.level2.very_deep_field")
        );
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

        let diff = diff_in_id_mode(&before, &after).unwrap();

        let (top_added, _, top_updated) = diff.top_level_changes();
        let (nested_added, _, nested_updated) = diff.nested_changes();

        assert_eq!(top_added.len(), 0);
        assert_eq!(top_updated.len(), 1);
        assert_eq!(top_updated[0].after_path, column_name!("renamed_top"));

        assert_eq!(nested_added.len(), 1);
        assert_eq!(nested_added[0].after_path, column_name!("user.age"));
        assert_eq!(nested_updated.len(), 1);
        assert_eq!(nested_updated[0].after_path, column_name!("user.full_name"));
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

        let diff = diff_in_id_mode(&before, &after).unwrap();

        // Check totals
        assert_eq!(diff.added_fields.len(), 2);
        assert_eq!(diff.removed_fields.len(), 1);
        assert_eq!(diff.updated_fields.len(), 2);

        // Check specific changes
        let added_paths: HashSet<ColumnName> = diff
            .added_fields
            .iter()
            .map(|f| f.after_path.clone())
            .collect();
        assert!(added_paths.contains(&column_name!("user.age")));
        assert!(added_paths.contains(&column_name!("created_at")));

        let removed_paths: HashSet<ColumnName> = diff
            .removed_fields
            .iter()
            .map(|f| f.before_path.clone())
            .collect();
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

        let diff = diff_in_id_mode(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 1);
        assert_eq!(diff.removed_fields.len(), 1);
        assert_eq!(diff.updated_fields.len(), 1);

        // Check added field
        assert_eq!(
            diff.added_fields[0].after_path,
            column_name!("items.element.added_field")
        );

        // Check removed field
        assert_eq!(
            diff.removed_fields[0].before_path,
            column_name!("items.element.removed_field")
        );

        // Check updated field (rename)
        let update = &diff.updated_fields[0];
        assert_eq!(update.after_path, column_name!("items.element.title"));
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

        let diff = diff_in_id_mode(&before, &after).unwrap();

        // The field has one type change, at the element of its inner array
        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].after_path, column_name!("matrix"));
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![type_changed(
                &["element", "element"],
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

        let diff = diff_in_id_mode(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].after_path, column_name!("items"));
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![type_changed(
                &["element"],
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

        let diff = diff_in_id_mode(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].after_path, column_name!("matrix"));
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![container_loosened(&["element"])]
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

        let diff = diff_in_id_mode(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].after_path, column_name!("matrix"));
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![container_tightened(&["element"])]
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

        let diff = diff_in_id_mode(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].after_path, column_name!("matrix"));
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![container_loosened(&["element", "element"])]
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

        let diff = diff_in_id_mode(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].after_path, column_name!("matrix"));
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![container_tightened(&["element", "element"])]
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

        let diff = diff_in_id_mode(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].after_path, column_name!("items"));
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![container_loosened(&["element"])]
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

        let diff = diff_in_id_mode(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].after_path, column_name!("items"));
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![container_tightened(&["element"])]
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

        let diff = diff_in_id_mode(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 1);
        assert_eq!(diff.removed_fields.len(), 1);
        assert_eq!(diff.updated_fields.len(), 1);

        // Check added field
        assert_eq!(
            diff.added_fields[0].after_path,
            column_name!("lookup.value.added_field")
        );

        // Check removed field
        assert_eq!(
            diff.removed_fields[0].before_path,
            column_name!("lookup.value.removed_field")
        );

        // Check updated field (rename)
        let update = &diff.updated_fields[0];
        assert_eq!(update.after_path, column_name!("lookup.value.count"));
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

        let diff = diff_in_id_mode(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].after_path, column_name!("items"));
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![container_loosened(&["element"])]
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

        let diff = diff_in_id_mode(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].after_path, column_name!("lookup"));
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![container_loosened(&["value"])]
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

        let diff = diff_in_id_mode(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].after_path, column_name!("items"));
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![container_tightened(&["element"])]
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

        let diff = diff_in_id_mode(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].after_path, column_name!("lookup"));
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![container_tightened(&["value"])]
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

        let diff = diff_in_id_mode(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].after_path, column_name!("items"));
        // Should have both TypeChanged and ContainerNullabilityLoosened
        let changes = &diff.updated_fields[0].changes;
        assert!(changes.contains(&type_changed(
            &["element"],
            DataType::STRING,
            DataType::INTEGER
        )));
        assert!(changes.contains(&container_loosened(&["element"])));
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

        let diff = diff_in_id_mode(&before, &after).unwrap();

        // Should see the nested key field renamed
        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(
            diff.updated_fields[0].after_path,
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

        let diff = diff_in_id_mode(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 1);
        assert_eq!(diff.removed_fields.len(), 1);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(
            diff.added_fields[0].after_path,
            column_name!("data.items.element.inner.added")
        );
        assert_eq!(
            diff.removed_fields[0].before_path,
            column_name!("data.items.element.inner.removed")
        );
        assert_eq!(
            diff.updated_fields[0].after_path,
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

        let diff = diff_in_id_mode(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(
            diff.updated_fields[0].after_path,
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

        let diff = diff_in_id_mode(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 1);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(
            diff.added_fields[0].after_path,
            column_name!("matrix.element.element.y")
        );
        assert_eq!(
            diff.updated_fields[0].after_path,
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

        let diff = diff_in_id_mode(&before, &after).unwrap();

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

        let diff = diff_in_id_mode(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 1);
        assert_eq!(diff.removed_fields.len(), 1);
        assert_eq!(diff.updated_fields.len(), 3);

        assert_eq!(
            diff.added_fields[0].after_path,
            column_name!("nested_maps.value.value.added")
        );
        assert_eq!(
            diff.removed_fields[0].before_path,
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

        let diff = diff_in_id_mode(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(
            diff.updated_fields[0].after_path,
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

        let diff = diff_in_id_mode(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(
            diff.updated_fields[0].after_path,
            column_name!("wrapper.element.items")
        );
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![container_tightened(&["element"])]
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
        let diff = diff_in_id_mode(&before, &after).unwrap();

        // THEN: a field keeps no identity across parents: it, or the struct that holds it, is
        // removed and added
        assert_eq!(
            diff.removed_fields
                .iter()
                .map(|f| f.before_path.clone())
                .collect::<Vec<_>>(),
            [column_name!("s1.x"), column_name!("s2.y")]
        );
        assert_eq!(
            diff.added_fields
                .iter()
                .map(|f| f.after_path.clone())
                .collect::<Vec<_>>(),
            [column_name!("s1.y"), column_name!("s2.x")]
        );
        assert!(diff.updated_fields.is_empty());
        assert!(!diff.has_breaking_changes());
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
        let diff = diff_in_id_mode(&before, &after).unwrap();

        // THEN: a field keeps no identity across parents: it, or the struct that holds it, is
        // removed and added
        assert_eq!(
            diff.removed_fields
                .iter()
                .map(|f| f.before_path.clone())
                .collect::<Vec<_>>(),
            [column_name!("x")]
        );
        assert_eq!(
            diff.added_fields
                .iter()
                .map(|f| f.after_path.clone())
                .collect::<Vec<_>>(),
            [column_name!("s")]
        );
        assert!(diff.updated_fields.is_empty());
    }

    fn updates_by_path(diff: &SchemaDiff) -> HashMap<ColumnName, Vec<FieldChangeKind>> {
        diff.updated_fields
            .iter()
            .map(|u| (u.after_path.clone(), u.changes.clone()))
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
        let diff = diff_in_id_mode(&before, &after).unwrap();

        // THEN: a field keeps no identity across parents: it, or the struct that holds it, is
        // removed and added
        assert_eq!(
            diff.removed_fields
                .iter()
                .map(|f| f.before_path.clone())
                .collect::<Vec<_>>(),
            [column_name!("m.key.a"), column_name!("m.value.b")]
        );
        assert_eq!(
            diff.added_fields
                .iter()
                .map(|f| f.after_path.clone())
                .collect::<Vec<_>>(),
            [column_name!("m.key.b"), column_name!("m.value.a")]
        );
        assert!(diff.updated_fields.is_empty());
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
        let diff = diff_in_id_mode(&before, &after).unwrap();

        // THEN: a field keeps no identity across parents: it, or the struct that holds it, is
        // removed and added
        assert_eq!(
            diff.removed_fields
                .iter()
                .map(|f| f.before_path.clone())
                .collect::<Vec<_>>(),
            [column_name!("s")]
        );
        assert_eq!(
            diff.added_fields
                .iter()
                .map(|f| f.after_path.clone())
                .collect::<Vec<_>>(),
            [column_name!("x")]
        );
        assert!(diff.updated_fields.is_empty());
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
        let diff = diff_in_id_mode(&before, &after).unwrap();

        // THEN: `c` changes its type, and the walk does not look into the two types
        assert!(diff.added_fields.is_empty());
        assert!(diff.removed_fields.is_empty());
        assert_eq!(
            updates_by_path(&diff),
            HashMap::from([(
                column_name!("c"),
                vec![type_changed(
                    &[],
                    inner.clone(),
                    ArrayType::new(inner, true)
                )]
            ),])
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
        let diff = diff_in_id_mode(&before, &after).unwrap();

        // THEN: a field keeps no identity across parents: it, or the struct that holds it, is
        // removed and added
        assert_eq!(
            diff.removed_fields
                .iter()
                .map(|f| f.before_path.clone())
                .collect::<Vec<_>>(),
            [column_name!("x")]
        );
        assert_eq!(
            diff.added_fields
                .iter()
                .map(|f| f.after_path.clone())
                .collect::<Vec<_>>(),
            [column_name!("s")]
        );
        assert!(diff.updated_fields.is_empty());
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
        let diff = diff_in_id_mode(&before, &after).unwrap();

        // THEN: a field keeps no identity across parents: it, or the struct that holds it, is
        // removed and added
        assert_eq!(
            diff.removed_fields
                .iter()
                .map(|f| f.before_path.clone())
                .collect::<Vec<_>>(),
            [column_name!("s")]
        );
        assert_eq!(
            diff.added_fields
                .iter()
                .map(|f| f.after_path.clone())
                .collect::<Vec<_>>(),
            [column_name!("x")]
        );
        assert!(diff.updated_fields.is_empty());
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
        let diff = diff_in_id_mode(&before, &after).unwrap();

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
        let diff = diff_in_id_mode(&before, &after).unwrap();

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
        SchemaDiff::try_new(before, ColumnMappingMode::Id, after, ColumnMappingMode::Id)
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
    /// (names before), and of the updated fields (names after) with their changes, each in the
    /// documented order, and whether the diff is breaking.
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
        let added: Vec<_> = diff
            .added_fields
            .iter()
            .map(|f| f.after_path.clone())
            .collect();
        assert_eq!(added, expected.added, "added fields");
        for added in &diff.added_fields {
            assert_eq!(added.after_path.path().last(), Some(added.field.name()));
        }
        let removed: Vec<_> = diff
            .removed_fields
            .iter()
            .map(|f| f.before_path.clone())
            .collect();
        assert_eq!(removed, expected.removed, "removed fields");
        let updated: Vec<_> = diff
            .updated_fields
            .iter()
            .map(|u| (u.after_path.clone(), u.changes.clone()))
            .collect();
        assert_eq!(updated, expected.updated, "updated fields");
        assert_eq!(diff.has_breaking_changes(), expected.breaking, "breaking");
        let count = expected.added.len() + expected.removed.len() + expected.updated.len();
        assert_eq!(diff.change_count(), count);
        assert_eq!(diff.is_empty(), count == 0);
    }

    #[rstest]
    #[case::variant_field_is_one_type_change(
        field("v", int_struct("x", 2), 1),
        field("v", DataType::unshredded_variant(), 1),
        vec![type_changed(&[], int_struct("x", 2), DataType::unshredded_variant())],
        true,
    )]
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
            type_changed(&["element"], DataType::INTEGER, DataType::LONG),
            container_loosened(&["element"]),
        ],
        true,
    )]
    #[case::located_nested_arrays_inner_first(
        field("f", array(array(DataType::INTEGER, true), true), 1),
        field("f", array(array(DataType::LONG, false), false), 1),
        vec![
            type_changed(&["element", "element"], DataType::INTEGER, DataType::LONG),
            container_tightened(&["element", "element"]),
            container_tightened(&["element"]),
        ],
        true,
    )]
    #[case::located_map_key_then_value_then_value_nullability(
        field("f", map(array(DataType::INTEGER, true), DataType::INTEGER, false), 1),
        field("f", map(array(DataType::INTEGER, false), DataType::STRING, true), 1),
        vec![
            container_tightened(&["key", "element"]),
            type_changed(&["value"], DataType::INTEGER, DataType::STRING),
            container_loosened(&["value"]),
        ],
        true,
    )]
    #[case::located_map_inside_array_then_element_nullability(
        field("f", array(map(DataType::STRING, DataType::INTEGER, true), true), 1),
        field("f", array(map(DataType::STRING, DataType::LONG, true), false), 1),
        vec![
            type_changed(&["element", "value"], DataType::INTEGER, DataType::LONG),
            container_tightened(&["element"]),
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
                vec![type_changed(&["value", "element"], DataType::INTEGER, DataType::LONG)],
            )],
            true,
        ),
    )]
    #[case::located_stops_at_a_nested_struct(
        schema! { (field("f", array(int_struct("x", 2), true), 1)) },
        schema! {
            (field("f", array(schema! { (field("x", DataType::LONG, 2)) }, false), 1)),
        },
        expect(
            &[],
            &[],
            vec![
                ("f", vec![container_tightened(&["element"])]),
                ("f.element.x", vec![type_changed(&[], DataType::INTEGER, DataType::LONG)]),
            ],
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
        #[values(ColumnMappingMode::Name, ColumnMappingMode::Id)] mode: ColumnMappingMode,
    ) {
        // GIVEN: a struct with two fields, with distinct IDs, stored under the same physical name
        // WHEN: the schemas are compared
        let result = SchemaDiff::try_new(&before, mode, &after, mode);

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
        #[values(ColumnMappingMode::Name, ColumnMappingMode::Id)] mode: ColumnMappingMode,
    ) {
        // GIVEN: a schema in which a field lacks its field ID or physical name, or a field ID
        // occurs twice, even in a field that exists in that schema only
        // WHEN: the schemas are compared
        let result = SchemaDiff::try_new(&before, mode, &after, mode);

        // THEN: the validator rejects that schema
        assert_invalid_schema(result, side, message);
    }

    #[test]
    fn test_a_field_without_a_field_id_is_matched_by_its_name() {
        // GIVEN: an added field with a malformed `delta.metadataSpec`, which exempts it from the
        // column mapping validation, and without a field ID or physical name
        let lost = StructField::nullable("lost", DataType::INTEGER)
            .add_metadata([("delta.metadataSpec", MetadataValue::Boolean(false))]);
        let before = schema! { (create_field_with_id("a", DataType::INTEGER, true, 1)) };
        let after = schema! { (create_field_with_id("a", DataType::INTEGER, true, 1)), (lost) };

        // WHEN: the schemas are diffed
        let diff = diff_in_id_mode(&before, &after).unwrap();

        // THEN: the field is stored under its name and is an added field instead of being left
        // out of the diff
        assert_diff(&diff, &expect(&["lost"], &[], vec![], false));
    }

    fn columns(paths: &[&str]) -> Vec<ColumnName> {
        paths.iter().map(|path| path.parse().unwrap()).collect()
    }

    fn ordered_paths(changes: &[UnmatchedField]) -> Vec<ColumnName> {
        changes
            .iter()
            .map(|change| change.after_path.clone())
            .collect()
    }

    #[rstest]
    #[case::unknown_column_mapping_key("delta.columnMapping.someFutureKey", false)]
    #[case::parquet_field_id(ColumnMetadataKey::ParquetFieldId.as_ref(), false)]
    #[case::parquet_field_nested_ids(ColumnMetadataKey::ParquetFieldNestedIds.as_ref(), false)]
    #[case::key_without_the_prefix_dot("delta.columnMappingLike", true)]
    #[case::other_unknown_key("custom.key", true)]
    fn test_metadata_changes_skip_the_reserved_column_mapping_keys(
        #[case] key: &str,
        #[case] is_metadata_change: bool,
    ) {
        // GIVEN: a field that gains one metadata key
        let before = schema! { (create_field_with_id("a", DataType::INTEGER, true, 1)) };
        let after = schema! {
            (create_field_with_id("a", DataType::INTEGER, true, 1)
                .add_metadata([(key, MetadataValue::String("x".to_string()))])),
        };

        // WHEN: the schemas are compared
        let diff = diff_in_id_mode(&before, &after).unwrap();

        // THEN: only a key outside the column mapping and Parquet field ID keys is a change
        let expected = if is_metadata_change {
            HashMap::from([(column_name!("a"), vec![FieldChangeKind::MetadataChanged])])
        } else {
            HashMap::new()
        };
        assert_eq!(updates_by_path(&diff), expected);
    }

    #[test]
    fn test_paths_under_a_renamed_ancestor_use_the_names_from_before_and_after() {
        // GIVEN: two nested structs that are both renamed, with a changed and an added field
        let before = schema! {
            (create_field_with_id("s", schema! {
                (create_field_with_id("t", schema! {
                    (create_field_with_id("x", DataType::INTEGER, true, 3)),
                }, true, 2)),
            }, true, 1)),
        };
        let after = schema! {
            (create_field_with_id("s2", schema! {
                (create_field_with_id("t2", schema! {
                    (create_field_with_id("x", DataType::LONG, true, 3)),
                    (create_field_with_id("y", DataType::INTEGER, true, 4)),
                }, true, 2)),
            }, true, 1)),
        };

        // WHEN: the schemas are compared
        let diff = diff_in_id_mode(&before, &after).unwrap();

        // THEN: `after_path` uses the names after and `before_path` the names before
        let paths_of_updates: Vec<_> = diff
            .updated_fields
            .iter()
            .map(|update| (update.before_path.clone(), update.after_path.clone()))
            .collect();
        assert_eq!(
            paths_of_updates,
            vec![
                (column_name!("s"), column_name!("s2")),
                (column_name!("s.t"), column_name!("s2.t2")),
                (column_name!("s.t.x"), column_name!("s2.t2.x")),
            ]
        );
        assert_eq!(diff.added_fields.len(), 1);
        assert_eq!(diff.added_fields[0].after_path, column_name!("s2.t2.y"));
        assert_eq!(diff.added_fields[0].before_path, column_name!("s.t.y"));
    }

    #[test]
    fn test_removed_and_added_fields_under_a_renamed_ancestor_have_both_paths() {
        // GIVEN: a struct renamed from `s` to `s2` that loses `gone` and gains `new`
        let before = schema! {
            (create_field_with_id("s", schema! {
                (create_field_with_id("x", DataType::INTEGER, true, 2)),
                (create_field_with_id("gone", DataType::INTEGER, true, 3)),
            }, true, 1)),
        };
        let after = schema! {
            (create_field_with_id("s2", schema! {
                (create_field_with_id("x", DataType::INTEGER, true, 2)),
                (create_field_with_id("new", DataType::INTEGER, true, 4)),
            }, true, 1)),
        };

        // WHEN: the schemas are compared
        let diff = diff_in_id_mode(&before, &after).unwrap();

        // THEN: both fields carry the path in the names before and in the names after
        let both =
            |change: &UnmatchedField| (change.before_path.clone(), change.after_path.clone());
        assert_eq!(
            diff.removed_fields.iter().map(both).collect::<Vec<_>>(),
            vec![(column_name!("s.gone"), column_name!("s2.gone"))]
        );
        assert_eq!(
            diff.added_fields.iter().map(both).collect::<Vec<_>>(),
            vec![(column_name!("s.new"), column_name!("s2.new"))]
        );
    }

    #[rstest]
    #[case::struct_moved_into_another_struct(
        // `s` and its child `x` keep their IDs; `s` moves into `t`, and `x` stays inside `s`.
        schema! {
            (create_field_with_id("s", int_struct("x", 2), true, 1)),
            (create_field_with_id("t", schema! {}, true, 3)),
        },
        schema! {
            (create_field_with_id("t", schema! {
                (create_field_with_id("s", int_struct("x", 2), true, 1)),
            }, true, 3)),
        },
        expect(&["t.s"], &["s"], vec![], false),
    )]
    fn test_a_field_under_another_parent_is_removed_and_added(
        #[case] before: StructType,
        #[case] after: StructType,
        #[case] expected: Expected,
        #[values(ColumnMappingMode::Name, ColumnMappingMode::Id)] mode: ColumnMappingMode,
    ) {
        // GIVEN: schemas in which a column mapping ID is under a different parent after the change
        // WHEN: the schemas are compared
        let diff = SchemaDiff::try_new(&before, mode, &after, mode).unwrap();

        // THEN: the field keeps no identity across parents: it is removed and added with its
        // subtree
        assert_diff(&diff, &expected);
    }

    #[rstest]
    fn test_a_parent_with_a_new_id_is_replaced_while_its_child_keeps_its_own(
        #[values(ColumnMappingMode::Name, ColumnMappingMode::Id)] mode: ColumnMappingMode,
    ) {
        // GIVEN: an overwrite, as Delta Spark writes it, that gives `s` a new ID and physical
        // name because `s.y` changes its type, while `s.x` keeps its ID and physical name
        let before = schema! {
            (field("s", schema! {
                (field("x", DataType::INTEGER, 2)),
                (field("y", DataType::INTEGER, 3)),
            }, 1)),
        };
        let after = schema! {
            (field("s", schema! {
                (field("x", DataType::INTEGER, 2)),
                (field("y", DataType::STRING, 5)),
            }, 4)),
        };

        // WHEN: the schemas are compared
        let diff = SchemaDiff::try_new(&before, mode, &after, mode).unwrap();

        // THEN: `s` is removed and added, with `s.x` inside both, and nothing else changes
        assert_diff(&diff, &expect(&["s"], &["s"], vec![], false));
    }

    #[rstest]
    fn test_column_mapping_matches_by_physical_name(
        #[values(ColumnMappingMode::Name, ColumnMappingMode::Id)] mode: ColumnMappingMode,
    ) {
        // GIVEN: `a` and `b` swap names, and `c` is dropped and added back under its name
        let before = schema! {
            (create_field_with_id("a", DataType::INTEGER, true, 1)),
            (create_field_with_id("b", DataType::INTEGER, true, 2)),
            (create_field_with_id("c", DataType::INTEGER, true, 3)),
        };
        let after = schema! {
            (create_field_with_id("b", DataType::INTEGER, true, 1)),
            (create_field_with_id("a", DataType::INTEGER, true, 2)),
            (create_field_with_id("c", DataType::INTEGER, true, 4)),
        };

        // WHEN: the schemas are compared
        let diff = SchemaDiff::try_new(&before, mode, &after, mode).unwrap();

        // THEN: the swapped fields are renames, and `c` is removed and added
        assert_eq!(
            updates_by_path(&diff),
            HashMap::from([
                (column_name!("b"), vec![FieldChangeKind::Renamed]),
                (column_name!("a"), vec![FieldChangeKind::Renamed]),
            ])
        );
        assert_eq!(ordered_paths(&diff.removed_fields), columns(&["c"]));
        assert_eq!(ordered_paths(&diff.added_fields), columns(&["c"]));
    }

    #[test]
    fn test_conversion_to_kernel_error_does_not_wrap_the_validator_error() {
        // GIVEN: an invalid schema, a field ID that changes, and a field ID that gets a new
        // physical name, each in `name` mode
        let invalid = schema! { (with_only_id("a", 1)) };
        let valid = schema! { (create_field_with_id("a", DataType::INTEGER, true, 1)) };
        let new_id = schema! { (mapped_as("a", DataType::INTEGER, 2, "col_1")) };
        let new_physical_name = schema! { (mapped_as("a", DataType::INTEGER, 1, "col_2")) };
        let mode = ColumnMappingMode::Name;

        // WHEN: the errors are converted into `KernelError`s
        let invalid_error =
            KernelError::from(SchemaDiff::try_new(&invalid, mode, &valid, mode).unwrap_err());
        let id_error =
            KernelError::from(SchemaDiff::try_new(&valid, mode, &new_id, mode).unwrap_err());
        let name_error = KernelError::from(
            SchemaDiff::try_new(&valid, mode, &new_physical_name, mode).unwrap_err(),
        );

        // THEN: the validator's error is passed on as it is, and the other error becomes a
        // schema error with its message
        assert_eq!(
            invalid_error.to_string(),
            "Schema error: Column mapping is enabled but field 'a' lacks the \
             delta.columnMapping.physicalName annotation"
        );
        assert_eq!(
            id_error.to_string(),
            "Schema error: Field at path 'a' keeps its physical name but changes its column \
             mapping ID from 1 to 2"
        );
        assert_eq!(
            name_error.to_string(),
            "Schema error: Field with ID 1 at path 'a' has inconsistent physical names: 'col_1' -> \
             'col_2'. Physical names must not change for the same field ID."
        );
    }

    #[rstest]
    fn test_a_matched_field_with_a_different_field_id_is_an_error(
        #[values(ColumnMappingMode::Name, ColumnMappingMode::Id)] mode: ColumnMappingMode,
    ) {
        // GIVEN: `a` keeps its physical name `col_1` but gets ID 2
        let before = schema! { (create_field_with_id("a", DataType::INTEGER, true, 1)) };
        let after = schema! { (mapped_as("a", DataType::INTEGER, 2, "col_1")) };

        // WHEN: the schemas are compared
        let result = SchemaDiff::try_new(&before, mode, &after, mode);

        // THEN: the field at the same physical path is rejected
        assert!(
            matches!(
                &result,
                Err(SchemaDiffError::FieldIdChanged { path, before: 1, after: 2 })
                    if *path == column_name!("a")
            ),
            "{result:?}"
        );
    }

    /// A map whose key struct holds `k` with ID 2 and whose value struct holds `v` with ID
    /// `value_id`, both stored as `p`.
    fn map_of_fields_stored_as_p(value_id: i64) -> StructType {
        let key = schema! { (mapped_as("k", DataType::INTEGER, 2, "p")) };
        let value = schema! { (mapped_as("v", DataType::INTEGER, value_id, "p")) };
        schema! { (field("m", map(key, value, true), 1)) }
    }

    #[rstest]
    #[case::unchanged_ids(3, None)]
    #[case::new_id_for_the_value_child(4, Some(("m.value.v", 3, 4)))]
    fn test_a_field_id_below_a_map_is_checked_at_its_own_position(
        #[case] value_id_after: i64,
        #[case] expected_error: Option<(&str, i64, i64)>,
    ) {
        // GIVEN: a map whose key and value structs each hold a field stored as `p`; only the
        // value's field may get a new ID
        let before = map_of_fields_stored_as_p(3);
        let after = map_of_fields_stored_as_p(value_id_after);

        // WHEN: the schemas are diffed
        let result = diff_in_id_mode(&before, &after);

        // THEN: each field is compared with the field at its own position: unchanged IDs give an
        // empty diff, and the new ID is reported at the value's field
        match (result, expected_error) {
            (Ok(diff), None) => assert!(diff.is_empty(), "{diff:?}"),
            (
                Err(SchemaDiffError::FieldIdChanged {
                    path,
                    before,
                    after,
                }),
                Some(expected),
            ) => {
                assert_eq!((path.to_string().as_str(), before, after), expected)
            }
            (result, expected) => panic!("expected {expected:?}, got {result:?}"),
        }
    }

    #[rstest]
    #[case::new_physical_name(
        create_field_with_id("a", DataType::INTEGER, true, 1),
        mapped_as("a", DataType::INTEGER, 1, "other"),
        ("col_1", "other"),
    )]
    fn test_a_field_id_with_a_new_physical_name_is_an_error(
        #[case] before: StructField,
        #[case] after: StructField,
        #[case] physical_names: (&str, &str),
        #[values(ColumnMappingMode::Name, ColumnMappingMode::Id)] mode: ColumnMappingMode,
    ) {
        // GIVEN: a field that keeps its ID 1 but gets a new physical name
        let before = StructType::try_new([before]).unwrap();
        let after = StructType::try_new([after]).unwrap();

        // WHEN: the schemas are compared
        let result = SchemaDiff::try_new(&before, mode, &after, mode);

        // THEN: the field ID is rejected
        let (expected_before, expected_after) = physical_names;
        assert!(
            matches!(
                &result,
                Err(SchemaDiffError::PhysicalNameChanged { field_id: 1, before, after, .. })
                    if before == expected_before && after == expected_after
            ),
            "{result:?}"
        );
    }

    #[rstest]
    fn test_a_changed_field_id_is_reported_before_a_changed_physical_name(
        #[values(ColumnMappingMode::Name, ColumnMappingMode::Id)] mode: ColumnMappingMode,
    ) {
        // GIVEN: `b` keeps its ID and gets a new physical name, and `a`, later in the schema after
        // the change, keeps its physical name and gets a new ID
        let before = schema! {
            (create_field_with_id("b", DataType::INTEGER, true, 3)),
            (create_field_with_id("a", DataType::INTEGER, true, 1)),
        };
        let after = schema! {
            (mapped_as("b", DataType::INTEGER, 3, "other")),
            (mapped_as("a", DataType::INTEGER, 2, "col_1")),
        };

        // WHEN: the schemas are compared
        let result = SchemaDiff::try_new(&before, mode, &after, mode);

        // THEN: the changed field ID (`FieldIdChanged`) is reported first
        assert!(
            matches!(result, Err(SchemaDiffError::FieldIdChanged { .. })),
            "{result:?}"
        );
    }

    #[rstest]
    fn test_a_moved_field_with_a_new_physical_name_reports_the_physical_name(
        #[values(ColumnMappingMode::Name, ColumnMappingMode::Id)] mode: ColumnMappingMode,
    ) {
        // GIVEN: `x` moves out of `s` and also gets a new physical name
        let before = schema! {
            (create_field_with_id("s", int_struct("x", 2), true, 1)),
        };
        let after = schema! {
            (create_field_with_id("s", schema! {}, true, 1)),
            (mapped_as("x", DataType::INTEGER, 2, "other")),
        };

        // WHEN: the schemas are compared
        let result = SchemaDiff::try_new(&before, mode, &after, mode);

        // THEN: the field ID is rejected for its new physical name
        assert!(
            matches!(
                result,
                Err(SchemaDiffError::PhysicalNameChanged { field_id: 2, .. })
            ),
            "{result:?}"
        );
    }

    /// A field with a column mapping ID whose physical name is its name.
    fn stored_under_its_name(name: &str, data_type: impl Into<DataType>, id: i64) -> StructField {
        stored_as(name, data_type, name)
            .add_metadata([("delta.columnMapping.id", MetadataValue::Number(id))])
    }

    fn diff_without_column_mapping(before: &StructType, after: &StructType) -> SchemaDiff {
        SchemaDiff::try_new(
            before,
            ColumnMappingMode::None,
            after,
            ColumnMappingMode::None,
        )
        .unwrap()
    }

    const MODES_WITH_IDS: [ColumnMappingMode; 2] = [ColumnMappingMode::Name, ColumnMappingMode::Id];

    #[rstest]
    #[case::added_and_dropped_fields(
        schema! { nullable "a": INTEGER, nullable "b": STRING },
        schema! { nullable "a": INTEGER, not_null "c": STRING },
        expect(&["c"], &["b"], vec![], true),
    )]
    #[case::a_rename_is_a_drop_and_an_add_other_name(
        schema! { nullable "a": INTEGER },
        schema! { nullable "renamed": INTEGER },
        expect(&["renamed"], &["a"], vec![], false),
    )]
    #[case::a_rename_is_a_drop_and_an_add_other_case(
        schema! { nullable "a": INTEGER },
        schema! { nullable "A": INTEGER },
        expect(&["A"], &["a"], vec![], false),
    )]
    #[case::type_and_nullability_changes(
        schema! { not_null "a": INTEGER, nullable "b": INTEGER },
        schema! { nullable "a": LONG, not_null "b": INTEGER },
        expect(
            &[],
            &[],
            vec![
                (
                    "a",
                    vec![
                        NullabilityLoosened,
                        type_changed(&[], DataType::INTEGER, DataType::LONG),
                    ],
                ),
                ("b", vec![NullabilityTightened]),
            ],
            true,
        ),
    )]
    #[case::nested_struct_is_compared_field_by_field(
        schema! { nullable "s": { nullable "x": INTEGER, nullable "y": INTEGER } },
        schema! { nullable "s": { nullable "x": LONG, nullable "z": INTEGER } },
        expect(
            &["s.z"],
            &["s.y"],
            vec![("s.x", vec![type_changed(&[], DataType::INTEGER, DataType::LONG)])],
            true,
        ),
    )]
    #[case::array_and_map_positions(
        StructType::try_new([
            StructField::nullable("list", array(schema! { nullable "x": INTEGER }, true)),
            StructField::nullable(
                "map",
                map(schema! { nullable "k": INTEGER }, schema! { nullable "v": INTEGER }, true),
            ),
        ])
        .unwrap(),
        StructType::try_new([
            StructField::nullable(
                "list",
                array(schema! { nullable "x": INTEGER, nullable "y": INTEGER }, true),
            ),
            StructField::nullable(
                "map",
                map(schema! { nullable "k": LONG }, schema! { nullable "w": INTEGER }, true),
            ),
        ])
        .unwrap(),
        expect(
            &["list.element.y", "map.value.w"],
            &["map.value.v"],
            vec![("map.key.k", vec![type_changed(&[], DataType::INTEGER, DataType::LONG)])],
            true,
        ),
    )]
    fn test_changes_without_column_mapping(
        #[case] before: StructType,
        #[case] after: StructType,
        #[case] expected: Expected,
    ) {
        // GIVEN: two schemas without column mapping
        // WHEN: the schemas are compared, matching fields by name
        let diff = diff_without_column_mapping(&before, &after);

        // THEN: a rename is a drop and an add, and the other changes are as with column mapping
        assert_diff(&diff, &expected);
    }

    #[rstest]
    #[case::kept_name(mapped_as("a", DataType::INTEGER, 1, "a"), &[], &[], &[])]
    #[case::renamed(mapped_as("b", DataType::INTEGER, 1, "a"), &[], &[], &["b"])]
    #[case::replaced(mapped_as("a", DataType::INTEGER, 1, "col-1"), &["a"], &["a"], &[])]
    fn test_turning_on_name_mode_keeps_fields_stored_under_their_names(
        #[case] after_field: StructField,
        #[case] removed: &[&str],
        #[case] added: &[&str],
        #[case] renamed: &[&str],
    ) {
        // GIVEN: a field without column mapping and its version after `name` mode is turned on
        let before = schema! { nullable "a": INTEGER };
        let after = StructType::try_new([after_field]).unwrap();

        // WHEN: the schemas are compared
        let diff = SchemaDiff::try_new(
            &before,
            ColumnMappingMode::None,
            &after,
            ColumnMappingMode::Name,
        )
        .unwrap();

        // THEN: the name before is matched with the physical name after. The column mapping
        // annotations are not a metadata change.
        assert_eq!(ordered_paths(&diff.removed_fields), columns(removed));
        assert_eq!(ordered_paths(&diff.added_fields), columns(added));
        let expected_updates: HashMap<_, _> = renamed
            .iter()
            .map(|name| (ColumnName::new([*name]), vec![FieldChangeKind::Renamed]))
            .collect();
        assert_eq!(updates_by_path(&diff), expected_updates);
    }

    #[rstest]
    #[case::none_to_none(ColumnMappingMode::None, ColumnMappingMode::None, true)]
    #[case::name_to_name(ColumnMappingMode::Name, ColumnMappingMode::Name, true)]
    #[case::id_to_id(ColumnMappingMode::Id, ColumnMappingMode::Id, true)]
    #[case::none_to_name(ColumnMappingMode::None, ColumnMappingMode::Name, true)]
    #[case::none_to_id(ColumnMappingMode::None, ColumnMappingMode::Id, false)]
    #[case::name_to_none(ColumnMappingMode::Name, ColumnMappingMode::None, false)]
    #[case::name_to_id(ColumnMappingMode::Name, ColumnMappingMode::Id, false)]
    #[case::id_to_none(ColumnMappingMode::Id, ColumnMappingMode::None, false)]
    #[case::id_to_name(ColumnMappingMode::Id, ColumnMappingMode::Name, false)]
    fn test_mode_pairs_that_do_not_keep_field_identity_replace_every_top_level_field(
        #[case] before_mode: ColumnMappingMode,
        #[case] after_mode: ColumnMappingMode,
        #[case] keeps_field_identity: bool,
    ) {
        // GIVEN: the same schema on both sides, with physical names equal to the names, so that
        // the stored keys are the same in every mode
        let schema = schema! {
            (stored_under_its_name("a", DataType::INTEGER, 1)),
            (stored_under_its_name("s", schema! {
                (stored_under_its_name("x", DataType::INTEGER, 3)),
            }, 2)),
        };

        // WHEN: the schemas are compared under a pair of modes
        let diff = SchemaDiff::try_new(&schema, before_mode, &schema, after_mode).unwrap();

        // THEN: the pairs that keep field identity see no change; every other pair removes and
        // adds every top-level field, in schema order, and has no updates
        if keeps_field_identity {
            assert!(diff.is_empty(), "{diff:?}");
        } else {
            assert_eq!(ordered_paths(&diff.removed_fields), columns(&["a", "s"]));
            assert_eq!(ordered_paths(&diff.added_fields), columns(&["a", "s"]));
            assert!(diff.updated_fields.is_empty());
        }
    }

    #[rstest]
    #[case::name_to_id(ColumnMappingMode::Name, ColumnMappingMode::Id)]
    #[case::id_to_none(ColumnMappingMode::Id, ColumnMappingMode::None)]
    fn test_replacing_every_field_is_breaking_only_for_a_required_field_after(
        #[case] before_mode: ColumnMappingMode,
        #[case] after_mode: ColumnMappingMode,
        #[values(true, false)] after_nullable: bool,
    ) {
        // GIVEN: a required field before, and the same field, required or not, after a mode
        // change that replaces every field
        let before = schema! { (create_field_with_id("a", DataType::INTEGER, false, 1)) };
        let after = schema! { (create_field_with_id("a", DataType::INTEGER, after_nullable, 1)) };

        // WHEN: the schemas are diffed
        let diff = SchemaDiff::try_new(&before, before_mode, &after, after_mode).unwrap();

        // THEN: only the added field decides whether the diff is breaking
        assert_eq!(diff.has_breaking_changes(), !after_nullable);
    }

    #[test]
    fn test_result_lists_follow_the_documented_order() {
        // GIVEN: matched structs in a different order, with removed and added fields at two
        // levels, and a renamed struct with a renamed field
        let before = schema! {
            nullable "gone1": INTEGER,
            nullable "s": { nullable "x": INTEGER, nullable "s_gone": INTEGER },
            nullable "t": { nullable "y": INTEGER },
            nullable "gone2": INTEGER,
        };
        let after = schema! {
            nullable "t": { nullable "y": INTEGER, nullable "t_new": INTEGER },
            nullable "new": INTEGER,
            nullable "s": { nullable "s_new": INTEGER, nullable "x": INTEGER },
        };
        let renamed_before = schema! {
            (create_field_with_id("r", int_struct("x", 2), true, 1)),
        };
        let renamed_after = schema! {
            (create_field_with_id("renamed", int_struct("y", 2), true, 1)),
        };

        // WHEN: the schemas are compared
        let diff = diff_without_column_mapping(&before, &after);
        let renamed = diff_in_id_mode(&renamed_before, &renamed_after).unwrap();

        // THEN: removed fields are in the depth-first order of the original schema. Added fields
        // of one struct are in the order of the new schema, and structs are visited in the order
        // of the original schema, so `s_new` comes before `t_new` and both come before the
        // top-level `new`. An update comes before the updates of its nested fields.
        assert_eq!(
            ordered_paths(&diff.removed_fields),
            columns(&["gone1", "s.s_gone", "gone2"])
        );
        assert_eq!(
            ordered_paths(&diff.added_fields),
            columns(&["s.s_new", "t.t_new", "new"])
        );
        let updates: Vec<_> = renamed
            .updated_fields
            .iter()
            .map(|u| u.after_path.clone())
            .collect();
        assert_eq!(updates, columns(&["renamed", "renamed.y"]));
    }

    #[rstest]
    #[case::missing_id(
        schema! { (stored_as("a", DataType::INTEGER, "a")) },
        "field 'a' lacks the delta.columnMapping.id annotation"
    )]
    #[case::shared_physical_name(
        schema! {
            (mapped_as("a", DataType::INTEGER, 1, "a")),
            (mapped_as("b", DataType::INTEGER, 2, "a")),
        },
        "Duplicate `delta.columnMapping.physicalName`"
    )]
    fn test_turning_on_name_mode_checks_the_schema_after(
        #[case] after: StructType,
        #[case] message: &str,
    ) {
        // GIVEN: a schema without column mapping, and a schema in `name` mode in which a field
        // lacks its field ID or two fields share a physical name
        let before = schema! { nullable "a": INTEGER, nullable "b": INTEGER };

        // WHEN: the schemas are compared
        let result = SchemaDiff::try_new(
            &before,
            ColumnMappingMode::None,
            &after,
            ColumnMappingMode::Name,
        );

        // THEN: the schema after is rejected
        assert_invalid_schema(result, SchemaSide::After, message);
    }

    #[test]
    fn test_turning_on_name_mode_ignores_stale_annotations_before() {
        // GIVEN: a schema without column mapping whose field carries a stale ID and physical name,
        // and the same field in `name` mode with another ID and its name as physical name
        let before = schema! { (create_field_with_id("a", DataType::INTEGER, true, 7)) };
        let after = schema! { (mapped_as("a", DataType::INTEGER, 1, "a")) };

        // WHEN: the schemas are compared
        let diff = SchemaDiff::try_new(
            &before,
            ColumnMappingMode::None,
            &after,
            ColumnMappingMode::Name,
        )
        .unwrap();

        // THEN: the field is matched by its name, and the field IDs are not compared
        assert!(diff.is_empty(), "{diff:?}");
    }

    #[rstest]
    #[case::name_to_id(ColumnMappingMode::Name, ColumnMappingMode::Id)]
    #[case::id_to_name(ColumnMappingMode::Id, ColumnMappingMode::Name)]
    fn test_a_mode_change_with_reused_field_ids_replaces_every_column(
        #[case] before_mode: ColumnMappingMode,
        #[case] after_mode: ColumnMappingMode,
    ) {
        // GIVEN: two valid schemas that give the field ID 1 to fields with different physical
        // names
        let before = schema! { (mapped_as("a", DataType::INTEGER, 1, "col-a")) };
        let after = schema! { (mapped_as("a", DataType::INTEGER, 1, "col-b")) };

        // WHEN: the schemas are compared across a change of the mode
        let diff = SchemaDiff::try_new(&before, before_mode, &after, after_mode).unwrap();

        // THEN: no field ID check applies, and every top-level column is replaced
        assert_eq!(ordered_paths(&diff.removed_fields), columns(&["a"]));
        assert_eq!(ordered_paths(&diff.added_fields), columns(&["a"]));
        assert!(diff.updated_fields.is_empty());
    }

    #[test]
    fn test_stale_annotations_without_column_mapping_are_accepted() {
        // GIVEN: two schemas without column mapping whose fields carry stale annotations that
        // would be a duplicate field ID and a changed physical name with column mapping
        let before = schema! {
            (create_field_with_id("a", DataType::INTEGER, true, 1)),
            (create_field_with_id("b", DataType::INTEGER, true, 1)),
        };
        let after = schema! {
            (mapped_as("a", DataType::INTEGER, 1, "other")),
            (create_field_with_id("c", DataType::INTEGER, true, 1)),
        };

        // WHEN: the schemas are compared without column mapping
        let diff = diff_without_column_mapping(&before, &after);

        // THEN: the fields are matched by name, and the annotations are not checked
        assert_eq!(ordered_paths(&diff.removed_fields), columns(&["b"]));
        assert_eq!(ordered_paths(&diff.added_fields), columns(&["c"]));
        assert!(diff.updated_fields.is_empty());
    }

    #[rstest]
    #[case::rename_and_widen(
        schema! {
            (create_field_with_id("a", DataType::INTEGER, false, 1)),
            (create_field_with_id("s", int_struct("x", 3), true, 2)),
        },
        schema! {
            (create_field_with_id("b", DataType::LONG, true, 1)),
            (create_field_with_id("s", int_struct("y", 3), true, 2)),
        },
    )]
    #[case::add_and_remove_nested(
        schema! {
            (create_field_with_id("l", ArrayType::new(int_struct("x", 2), true), true, 1)),
        },
        schema! {
            (create_field_with_id("l", ArrayType::new(schema! {
                (create_field_with_id("y", DataType::INTEGER, false, 3)),
            }, false), true, 1)),
            (create_field_with_id("c", DataType::STRING, true, 4)),
        },
    )]
    fn test_name_and_id_mode_give_the_same_diff(
        #[case] before: StructType,
        #[case] after: StructType,
    ) {
        // GIVEN: two valid column-mapped schemas with consistent IDs
        // WHEN: they are compared in `name` mode and in `id` mode
        let [name, id] =
            MODES_WITH_IDS.map(|mode| SchemaDiff::try_new(&before, mode, &after, mode).unwrap());

        // THEN: the diffs are equal, including whether they are breaking
        assert!(!name.is_empty());
        assert_eq!(name, id);
        assert_eq!(name.has_breaking_changes(), id.has_breaking_changes());
    }
}
