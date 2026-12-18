//! Schema diffing for Delta Lake schemas.
//!
//! [`SchemaDiff`] compares two schemas of a table field by field, through nested structs, arrays,
//! and maps.

use std::collections::HashMap;
use std::hash::Hash;

use super::{
    ColumnMetadataKey, ColumnName, DataType, MakePhysical, MetadataKey, StructField, StructType,
};
use crate::table_features::ColumnMappingMode;
use crate::transforms::{SchemaTransform, transform_output_type};
use crate::{KernelError, KernelResult};

/// The difference between two schemas of a table: the fields that were added, removed, or
/// changed. [`SchemaDiff::try_new`] describes how the fields of the two schemas are paired.
///
/// The added and removed lists hold only the roots of what is added or removed: a field added or
/// removed with its parent is part of the parent's `field`, and a field inside a type that changes
/// its kind is part of the parent's [`FieldChangeKind::TypeChanged`]. Either can contain other
/// entries: the outermost paired fields inside it are updates with
/// [`FieldChangeKind::ParentChanged`], a paired field nested in one of those is an update only if
/// it changes, and a field added or removed under a paired field is listed again.
///
/// Removed and updated fields are in the depth-first order of the schema before the change, an
/// update before the updates of the fields nested in it. Added fields are in the depth-first
/// order of the schema after the change.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct SchemaDiff {
    /// Fields only in the schema after the change.
    pub(crate) added_fields: Vec<AddedField>,
    /// Fields only in the schema before the change.
    pub(crate) removed_fields: Vec<RemovedField>,
    /// Paired fields that differ.
    pub(crate) updated_fields: Vec<UpdatedField>,
    /// Whether the diff contains breaking changes (computed once during construction)
    breaking_changes: bool,
}

/// A field, at any nesting level, that is in the schema after the change only.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct AddedField {
    /// The field as it is in the schema after the change
    pub(crate) field: StructField,
    /// Its parent's path before the change, the steps into the parent's type, and the field's
    /// name: `a.element.y` for a field `y` added to the array elements of a field `a` that is
    /// renamed to `b`. Under a parent that moved, it starts with the parent's path before the
    /// move. A reader of commits reports each change in the names from before the commit, so an
    /// added field needs a path in those names too.
    pub(crate) before_path: ColumnName,
    /// The field's path in the schema after the change.
    pub(crate) after_path: ColumnName,
}

/// A field, at any nesting level, that is in the schema before the change only.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct RemovedField {
    /// The field as it was in the schema before the change
    pub(crate) field: StructField,
    /// The field's path in the schema before the change
    pub(crate) before_path: ColumnName,
}

/// A field, at any nesting level, that is present in both schemas and whose definition differs.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct UpdatedField {
    /// The field as it is in the schema before the change
    pub(crate) before: StructField,
    /// The field as it is in the schema after the change
    pub(crate) after: StructField,
    /// The field's path in the schema before the change
    pub(crate) before_path: ColumnName,
    /// The field's path in the schema after the change
    pub(crate) after_path: ColumnName,
    /// The changes to the field, in this order: `PhysicalNameChanged`, `IdChanged`, `Renamed`, a
    /// change of the field's nullability, `ParentChanged`, the changes inside its type (see
    /// [`FieldChangeKind`]), `MetadataChanged`.
    /// `PhysicalNameChanged` and `IdChanged` never occur together: a pair shares its ID, its
    /// physical path, or both.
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
    /// The field's name changed.
    Renamed,
    /// The field kept its column mapping ID but has another physical name.
    PhysicalNameChanged,
    /// The field kept its physical field path but has another column mapping ID.
    IdChanged,
    /// The field became nullable.
    NullabilityLoosened,
    /// The field became non-nullable.
    NullabilityTightened,
    /// The field's metadata differs at `keys`, in sorted order: each key is on one side only or has
    /// another value. The column mapping ID and physical name keys are not listed; their changes
    /// are [`FieldChangeKind::IdChanged`] and [`FieldChangeKind::PhysicalNameChanged`].
    MetadataChanged { keys: Vec<MetadataKey> },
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
    /// The field moved to another parent: its parent after the change is not the counterpart of
    /// its parent before, or the array element, map key, and map value steps from the parent's
    /// type to the field changed. A field at the top level has the schema as its parent. The paths
    /// before and after can be equal, for example when a parent is replaced in place while its
    /// children keep their IDs.
    ParentChanged,
}

/// One step from a type into an array's element or a map's key or value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum DataTypePathStep {
    /// The element of an array.
    ArrayElement,
    /// The key of a map.
    MapKey,
    /// The value of a map.
    MapValue,
}

impl DataTypePathStep {
    /// Returns the name of this step in a column path: `element`, `key`, or `value`.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::ArrayElement => "element",
            Self::MapKey => "key",
            Self::MapValue => "value",
        }
    }
}

/// A schema fails the checks that [`SchemaDiff::try_new`] runs first.
#[derive(Debug, thiserror::Error)]
#[error("Invalid schema {side} the change: {source}")]
pub(crate) struct SchemaDiffError {
    /// The schema that fails the checks.
    pub(crate) side: SchemaSide,
    /// The error of the failed check.
    pub(crate) source: KernelError,
}

/// One of the two schemas of a diff: the schema before or the schema after the change.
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
    /// The fields of the two schemas are paired in passes, which depend on the two modes:
    ///
    /// | before \ after | `none`  | `name`        | `id`          |
    /// |----------------|---------|---------------|---------------|
    /// | `none`         | path    | path          | no pass       |
    /// | `name`         | no pass | ID, then path | no pass       |
    /// | `id`           | no pass | ID, then path | ID, then path |
    ///
    /// - ID: fields with the same column mapping ID are paired, wherever they are.
    /// - Path: the fields that are not paired yet are paired if they have the same physical field
    ///   path: the physical names of the field and its ancestors, which without column mapping are
    ///   the names, and the array element, map key, and map value steps between them. Readers find
    ///   data in `name` mode, and statistics in both modes, by physical path, so a field on the
    ///   same physical path is the same column.
    /// - No pass: after the change, readers look up the columns of the data files written before by
    ///   other keys. Turning column mapping off makes them find columns by name, and `id` mode
    ///   makes them find columns by field ID, which data files written without column mapping, or
    ///   before an upgrade from no column mapping to `name` mode, do not have. No field is paired,
    ///   so the diff removes every top-level field of `before`, adds every top-level field of
    ///   `after`, and has no updates.
    ///
    /// A column keeps its ID and its physical path for its whole life, but a replace of the table
    /// (for example `REPLACE ... CLONE`) can change either. A pair whose ID, physical name, or
    /// parent differs is an update with [`FieldChangeKind::IdChanged`],
    /// [`FieldChangeKind::PhysicalNameChanged`], or [`FieldChangeKind::ParentChanged`]; IDs and
    /// physical names are compared only when both modes use column mapping. A field that is not
    /// paired is removed or added.
    ///
    /// Each schema is first checked with the same validation for its mode that the schema of every
    /// table version passes, and must not hold metadata columns.
    pub(crate) fn try_new(
        before: &StructType,
        before_mode: ColumnMappingMode,
        after: &StructType,
        after_mode: ColumnMappingMode,
    ) -> KernelResult<Self, SchemaDiffError> {
        for (side, schema, mode) in [
            (SchemaSide::Before, before, before_mode),
            (SchemaSide::After, after, after_mode),
        ] {
            validate_table_schema(schema, mode)
                .map_err(|source| SchemaDiffError { side, source })?;
        }
        Ok(FieldPairs::new(before, before_mode, after, after_mode).into_diff())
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
    ) -> (Vec<&AddedField>, Vec<&RemovedField>, Vec<&UpdatedField>) {
        let added = self
            .added_fields
            .iter()
            .filter(|f| f.after_path.path().len() == 1)
            .collect();
        let removed = self
            .removed_fields
            .iter()
            .filter(|f| f.before_path.path().len() == 1)
            .collect();
        let updated = self
            .updated_fields
            .iter()
            .filter(|f| f.after_path.path().len() == 1)
            .collect();
        (added, removed, updated)
    }

    #[cfg_attr(not(test), allow(dead_code))]
    /// Get all changes at nested levels only (fields with path length > 1)
    pub(crate) fn nested_changes(
        &self,
    ) -> (Vec<&AddedField>, Vec<&RemovedField>, Vec<&UpdatedField>) {
        let added = self
            .added_fields
            .iter()
            .filter(|f| f.after_path.path().len() > 1)
            .collect();
        let removed = self
            .removed_fields
            .iter()
            .filter(|f| f.before_path.path().len() > 1)
            .collect();
        let updated = self
            .updated_fields
            .iter()
            .filter(|f| f.after_path.path().len() > 1)
            .collect();
        (added, removed, updated)
    }
}

/// Checks a schema of a table for its column mapping mode, and that it holds no metadata column.
/// The construction of a [`StructType`] rejects nested metadata columns.
fn validate_table_schema(schema: &StructType, mode: ColumnMappingMode) -> KernelResult<()> {
    if let Some(field) = schema.fields().find(|field| field.is_metadata_column()) {
        return Err(KernelError::schema(format!(
            "Table schema must not contain metadata columns. Found metadata column: '{}'",
            field.name()
        )));
    }
    MakePhysical::validate_read_column_mapping(mode, schema)
}

/// Which pairing passes [`SchemaDiff::try_new`] runs for a pair of modes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Passes {
    by_id: bool,
    by_path: bool,
}

impl Passes {
    fn for_modes(before_mode: ColumnMappingMode, after_mode: ColumnMappingMode) -> Self {
        use ColumnMappingMode::{Id, Name, None};
        let (by_id, by_path) = match (before_mode, after_mode) {
            // Without column mapping, the data files store a field under its name. Turning on
            // `name` mode keeps the names as physical names.
            (None, None) | (None, Name) => (false, true),
            // In `name` and `id` mode, every column has an ID and a physical name. Data files
            // written in `id` mode have field IDs, so switching to `name` mode keeps them readable.
            (Name, Name) | (Id, Name) | (Id, Id) => (true, true),
            // Readers find the columns of the data files written before by other keys afterwards.
            (None, Id) | (Name, None) | (Name, Id) | (Id, None) => (false, false),
        };
        Self { by_id, by_path }
    }
}

/// The fields of two schemas and how they are paired.
struct FieldPairs<'a> {
    before: SchemaIndex<'a>,
    after: SchemaIndex<'a>,
    /// Whether both schemas use column mapping, so that IDs and physical names are compared.
    column_mapping: bool,
    /// For each field of `after`, the position of its counterpart in `before`.
    after_to_before: Vec<Option<usize>>,
    /// For each field of `before`, the position of its counterpart in `after`.
    before_to_after: Vec<Option<usize>>,
}

impl<'a> FieldPairs<'a> {
    /// Indexes both schemas and pairs their fields as [`SchemaDiff::try_new`] describes.
    fn new(
        before: &'a StructType,
        before_mode: ColumnMappingMode,
        after: &'a StructType,
        after_mode: ColumnMappingMode,
    ) -> Self {
        // One set of physical paths for both schemas, so that the same path has the same number.
        let mut physical_paths = PhysicalPaths::default();
        let before = SchemaIndex::new(before, before_mode, &mut physical_paths);
        let after = SchemaIndex::new(after, after_mode, &mut physical_paths);
        let mut pairs = Self {
            column_mapping: before_mode != ColumnMappingMode::None
                && after_mode != ColumnMappingMode::None,
            after_to_before: vec![None; after.fields.len()],
            before_to_after: vec![None; before.fields.len()],
            before,
            after,
        };
        let passes = Passes::for_modes(before_mode, after_mode);
        if passes.by_id {
            pairs.pair_by(|indexed| indexed.field.column_mapping_id());
        }
        if passes.by_path {
            pairs.pair_by(|indexed| Some(indexed.physical_path));
        }
        pairs
    }

    /// Pairs the fields that are not paired yet and have the same key. A key is unique within a
    /// valid schema; a field whose key is `None` stays unpaired.
    fn pair_by<K: Hash + Eq>(&mut self, key: impl Fn(&IndexedField<'a>) -> Option<K>) {
        let before_by_key: HashMap<_, _> = (0..self.before.fields.len())
            .filter(|&position| self.before_to_after[position].is_none())
            .filter_map(|position| Some((key(&self.before.fields[position])?, position)))
            .collect();
        for position in 0..self.after.fields.len() {
            if self.after_to_before[position].is_some() {
                continue;
            }
            let counterpart =
                key(&self.after.fields[position]).and_then(|key| before_by_key.get(&key).copied());
            if let Some(counterpart) = counterpart {
                self.after_to_before[position] = Some(counterpart);
                self.before_to_after[counterpart] = Some(position);
            }
        }
    }

    /// Builds the diff from the pairs.
    fn into_diff(self) -> SchemaDiff {
        let mut removed_fields = Vec::new();
        let mut updated_fields = Vec::new();
        for position in 0..self.before.fields.len() {
            match self.counterpart(SchemaSide::Before, position) {
                Some(counterpart) => updated_fields.extend(self.update(position, counterpart)),
                None if self.is_listed(SchemaSide::Before, position) => {
                    removed_fields.push(self.removed(position));
                }
                None => {}
            }
        }
        let mut added_fields = Vec::new();
        for position in 0..self.after.fields.len() {
            if self.counterpart(SchemaSide::After, position).is_none()
                && self.is_listed(SchemaSide::After, position)
            {
                added_fields.push(self.added(position));
            }
        }
        let breaking_changes = compute_has_breaking_changes(&added_fields, &updated_fields);
        SchemaDiff {
            added_fields,
            removed_fields,
            updated_fields,
            breaking_changes,
        }
    }

    /// The position in the other schema of the counterpart of the field of the `side` schema at
    /// `position`.
    fn counterpart(&self, side: SchemaSide, position: usize) -> Option<usize> {
        match side {
            SchemaSide::Before => self.before_to_after[position],
            SchemaSide::After => self.after_to_before[position],
        }
    }

    /// Whether the field of the `side` schema at `position`, which has no counterpart, is listed
    /// as added or removed: it is at the top level, or its parent has a counterpart whose type has
    /// a struct at the same steps.
    fn is_listed(&self, side: SchemaSide, position: usize) -> bool {
        let (index, other) = match side {
            SchemaSide::Before => (&self.before, &self.after),
            SchemaSide::After => (&self.after, &self.before),
        };
        let indexed = &index.fields[position];
        match indexed.parent {
            None => true,
            Some(parent) => self.counterpart(side, parent).is_some_and(|counterpart| {
                has_struct_at(other.fields[counterpart].field.data_type(), &indexed.steps)
            }),
        }
    }

    /// The update of the field of `before` at `before_position`, whose counterpart in `after` is
    /// at `after_position`, if the two differ.
    fn update(&self, before_position: usize, after_position: usize) -> Option<UpdatedField> {
        let before = &self.before.fields[before_position];
        let after = &self.after.fields[after_position];
        let physical_name_changed = self.column_mapping
            && before.field.physical_name(self.before.mode)
                != after.field.physical_name(self.after.mode);
        let id_changed = self.column_mapping
            && before.field.column_mapping_id() != after.field.column_mapping_id();
        let parent_changed = before.steps != after.steps
            || match (before.parent, after.parent) {
                (None, None) => false,
                (Some(before_parent), Some(after_parent)) => {
                    self.counterpart(SchemaSide::Before, before_parent) != Some(after_parent)
                }
                (None, Some(_)) | (Some(_), None) => true,
            };
        let changes = field_changes(
            before.field,
            after.field,
            physical_name_changed,
            id_changed,
            parent_changed,
        );
        (!changes.is_empty()).then(|| UpdatedField {
            before: before.field.clone(),
            after: after.field.clone(),
            before_path: self.before.path(before_position),
            after_path: self.after.path(after_position),
            changes,
        })
    }

    /// The removed field of `before` at `position`.
    fn removed(&self, position: usize) -> RemovedField {
        RemovedField {
            field: self.before.fields[position].field.clone(),
            before_path: self.before.path(position),
        }
    }

    /// The added field of `after` at `position`, whose parent is paired or is the schema.
    fn added(&self, position: usize) -> AddedField {
        let indexed = &self.after.fields[position];
        let parent = indexed
            .parent
            .and_then(|parent| self.counterpart(SchemaSide::After, parent));
        let before_path = self
            .before
            .path_below(parent, &indexed.steps, indexed.field.name());
        AddedField {
            field: indexed.field.clone(),
            before_path,
            after_path: self.after.path(position),
        }
    }
}

/// The struct fields of a schema in depth-first order, a field before the fields nested in it.
struct SchemaIndex<'a> {
    mode: ColumnMappingMode,
    fields: Vec<IndexedField<'a>>,
}

/// A struct field of a schema, with its place in the schema.
struct IndexedField<'a> {
    field: &'a StructField,
    /// The position of the nearest struct field that encloses the field, `None` at the top level.
    parent: Option<usize>,
    /// The array element, map key, and map value steps from the parent's type to the struct that
    /// holds the field.
    steps: Vec<DataTypePathStep>,
    /// The field's physical field path, comparable across the two schemas.
    physical_path: PhysicalPath,
}

impl<'a> SchemaIndex<'a> {
    fn new(
        schema: &'a StructType,
        mode: ColumnMappingMode,
        physical_paths: &mut PhysicalPaths<'a>,
    ) -> Self {
        let mut indexer = Indexer {
            mode,
            physical_paths,
            fields: Vec::new(),
            parent: None,
            steps: Vec::new(),
        };
        indexer.transform_struct(schema);
        Self {
            mode,
            fields: indexer.fields,
        }
    }

    /// The path of the field at `position`, in the names of this schema.
    fn path(&self, position: usize) -> ColumnName {
        let indexed = &self.fields[position];
        self.path_below(indexed.parent, &indexed.steps, indexed.field.name())
    }

    /// The path of a field named `name` that `steps` lead to from the type of the field at
    /// `parent`, or from the schema for `None`, in the names of this schema.
    fn path_below(
        &self,
        parent: Option<usize>,
        steps: &[DataTypePathStep],
        name: &str,
    ) -> ColumnName {
        let mut segments = vec![name];
        segments.extend(steps.iter().rev().map(|step| step.as_str()));
        let mut current = parent;
        while let Some(position) = current {
            let indexed = &self.fields[position];
            segments.push(indexed.field.name().as_str());
            segments.extend(indexed.steps.iter().rev().map(|step| step.as_str()));
            current = indexed.parent;
        }
        segments.reverse();
        ColumnName::new(segments)
    }
}

/// A physical field path, as a number that [`PhysicalPaths`] assigns.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct PhysicalPath(usize);

/// Assigns the same number to the same physical field path in either schema. A path is its
/// parent's path, the steps from the parent's type, and the field's physical name, so a field
/// named like a step (`element`) has another path than the step.
#[derive(Default)]
struct PhysicalPaths<'a> {
    paths: HashMap<(Option<PhysicalPath>, Vec<DataTypePathStep>, &'a str), PhysicalPath>,
}

impl<'a> PhysicalPaths<'a> {
    fn intern(
        &mut self,
        parent: Option<PhysicalPath>,
        steps: &[DataTypePathStep],
        physical_name: &'a str,
    ) -> PhysicalPath {
        let next = PhysicalPath(self.paths.len());
        *self
            .paths
            .entry((parent, steps.to_vec(), physical_name))
            .or_insert(next)
    }
}

/// Collects the struct fields of a schema into a [`SchemaIndex`]. The fields of variant and file
/// types are fixed by the protocol and not collected.
struct Indexer<'a, 'p> {
    /// The column mapping mode that names the physical paths.
    mode: ColumnMappingMode,
    physical_paths: &'p mut PhysicalPaths<'a>,
    fields: Vec<IndexedField<'a>>,
    /// The position of the struct field whose type the walk is in, `None` at the top level.
    parent: Option<usize>,
    /// The array element, map key, and map value steps from that field's type.
    steps: Vec<DataTypePathStep>,
}

impl Indexer<'_, '_> {
    fn step_into(&mut self, step: DataTypePathStep, visit: impl FnOnce(&mut Self)) {
        self.steps.push(step);
        visit(self);
        self.steps.pop();
    }
}

impl<'a> SchemaTransform<'a> for Indexer<'a, '_> {
    transform_output_type!(|'a, T| ());

    fn transform_struct_field(&mut self, field: &'a StructField) {
        let position = self.fields.len();
        let parent_path = self.parent.map(|parent| self.fields[parent].physical_path);
        let physical_path =
            self.physical_paths
                .intern(parent_path, &self.steps, field.physical_name(self.mode));
        self.fields.push(IndexedField {
            field,
            parent: self.parent,
            steps: self.steps.clone(),
            physical_path,
        });
        // The fields nested in this field's type have it as their parent, and their steps start
        // at its type.
        let parent = self.parent.replace(position);
        let steps = std::mem::take(&mut self.steps);
        self.recurse_into_struct_field(field);
        self.parent = parent;
        self.steps = steps;
    }

    fn transform_array_element(&mut self, etype: &'a DataType) {
        self.step_into(DataTypePathStep::ArrayElement, |this| this.transform(etype));
    }

    fn transform_map_key(&mut self, ktype: &'a DataType) {
        self.step_into(DataTypePathStep::MapKey, |this| this.transform(ktype));
    }

    fn transform_map_value(&mut self, vtype: &'a DataType) {
        self.step_into(DataTypePathStep::MapValue, |this| this.transform(vtype));
    }

    fn transform_variant(&mut self, _: &'a StructType) {}

    fn transform_file(&mut self, _: &'a StructType) {}
}

/// Whether `data_type` holds a struct at the end of `steps`.
fn has_struct_at(mut data_type: &DataType, steps: &[DataTypePathStep]) -> bool {
    for step in steps {
        data_type = match (step, data_type) {
            (DataTypePathStep::ArrayElement, DataType::Array(array)) => array.element_type(),
            (DataTypePathStep::MapKey, DataType::Map(map)) => map.key_type(),
            (DataTypePathStep::MapValue, DataType::Map(map)) => map.value_type(),
            _ => return false,
        };
    }
    matches!(data_type, DataType::Struct(_))
}

/// The changes between two paired fields, in the order that [`UpdatedField::changes`] documents.
fn field_changes(
    before: &StructField,
    after: &StructField,
    physical_name_changed: bool,
    id_changed: bool,
    parent_changed: bool,
) -> Vec<FieldChangeKind> {
    let mut changes = Vec::new();
    if physical_name_changed {
        changes.push(FieldChangeKind::PhysicalNameChanged);
    }
    if id_changed {
        changes.push(FieldChangeKind::IdChanged);
    }
    if before.name() != after.name() {
        changes.push(FieldChangeKind::Renamed);
    }
    if let Some(change) = check_field_nullability_change(before.nullable, after.nullable) {
        changes.push(change);
    }
    if parent_changed {
        changes.push(FieldChangeKind::ParentChanged);
    }
    compare_types(
        before.data_type(),
        after.data_type(),
        &mut Vec::new(),
        &mut changes,
    );
    let keys = changed_metadata_keys(before, after);
    if !keys.is_empty() {
        changes.push(FieldChangeKind::MetadataChanged { keys });
    }
    changes
}

/// Compares two types through arrays and maps and appends each change to `changes`, in the order
/// that [`FieldChangeKind`] describes. A pair of structs is not compared: their fields are paired
/// on their own.
fn compare_types(
    before: &DataType,
    after: &DataType,
    position: &mut Vec<DataTypePathStep>,
    changes: &mut Vec<FieldChangeKind>,
) {
    // Deeply nested types can exhaust the caller's stack.
    stacker::maybe_grow(64 * 1024, 2 * 1024 * 1024, || match (before, after) {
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
    })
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
            | FieldChangeKind::ParentChanged
            | FieldChangeKind::PhysicalNameChanged
            | FieldChangeKind::IdChanged
            | FieldChangeKind::ContainerNullabilityTightened { .. }
            | FieldChangeKind::MetadataChanged { .. }
    )
}

/// Computes whether the added and updated fields contain breaking changes
fn compute_has_breaking_changes(
    added_fields: &[AddedField],
    updated_fields: &[UpdatedField],
) -> bool {
    added_fields.iter().any(|add| !add.field.nullable)
        || updated_fields
            .iter()
            .any(|update| update.changes.iter().any(is_breaking_change))
}

/// The metadata keys that [`FieldChangeKind::MetadataChanged`] does not list.
const IDENTITY_KEYS: [ColumnMetadataKey; 2] = [
    ColumnMetadataKey::ColumnMappingId,
    ColumnMetadataKey::ColumnMappingPhysicalName,
];

/// The `keys` of the [`FieldChangeKind::MetadataChanged`] between two paired fields.
fn changed_metadata_keys(before: &StructField, after: &StructField) -> Vec<MetadataKey> {
    let mut keys: Vec<_> = before
        .metadata
        .keys()
        .chain(after.metadata.keys())
        .filter(|key| before.metadata.get(*key) != after.metadata.get(*key))
        .filter(|key| {
            !IDENTITY_KEYS
                .iter()
                .any(|identity| key.as_str() == identity.as_ref())
        })
        .cloned()
        .collect();
    keys.sort();
    keys.dedup();
    keys
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use rstest::rstest;

    use super::DataTypePathStep::{ArrayElement, MapKey, MapValue};
    use super::FieldChangeKind::{
        IdChanged, MetadataChanged, NullabilityLoosened, NullabilityTightened, ParentChanged,
        PhysicalNameChanged, Renamed,
    };
    use super::*;
    use crate::expressions::column_name;
    use crate::schema::{
        ArrayType, DataType, MapType, MetadataColumnSpec, MetadataValue, StructField, schema,
    };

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
        FieldChangeKind::ContainerNullabilityLoosened {
            position: position.to_vec(),
        }
    }

    fn container_tightened(position: &[DataTypePathStep]) -> FieldChangeKind {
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

        let diff = diff_in_name_mode(&schema, &schema).unwrap();
        assert!(diff.is_empty());
        assert!(!diff.has_breaking_changes());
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

        let diff = diff_in_name_mode(&before, &after).unwrap();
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

        let diff = diff_in_name_mode(&before, &after).unwrap();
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

        let diff = diff_in_name_mode(&before, &after).unwrap();
        assert_eq!(diff.added_fields.len(), 1);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 0);
        assert!(!diff.has_breaking_changes()); // Not breaking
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

        let diff = diff_in_name_mode(&before, &after).unwrap();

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
        assert!(update.changes.contains(&MetadataChanged {
            keys: vec!["custom".into()]
        }));

        // Breaking because nullability was tightened
        assert!(diff.has_breaking_changes());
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
                AddedField {
                    field: top_level_field.clone(),
                    after_path: column_name!("name"), // Top-level (depth 1)
                    before_path: column_name!("name"),
                },
                AddedField {
                    field: nested_field.clone(),
                    after_path: column_name!("address.street"), // Nested (depth 2)
                    before_path: column_name!("address.street"),
                },
            ],
            removed_fields: vec![RemovedField {
                field: deeply_nested_field.clone(),
                before_path: column_name!("user.address.city"), // Deeply nested (depth 3)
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
        let diff = diff_in_name_mode(&without_user, &with_user).unwrap();

        assert_eq!(diff.added_fields.len(), 1);
        assert_eq!(diff.added_fields[0].after_path, column_name!("user"));
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 0);
        // The filtered paths would have been: user.name, user.email, user.address,
        // user.address.street, user.address.city
        assert!(diff.has_breaking_changes()); // Adding non-nullable struct field is breaking

        // CASE 2: Removing a parent struct - only parent should be reported, not nested fields
        let diff = diff_in_name_mode(&with_user, &without_user).unwrap();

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

        let diff = diff_in_name_mode(&before, &after).unwrap();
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

        let diff = diff_in_name_mode(&before, &after).unwrap();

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

        let diff = diff_in_name_mode(&before, &after).unwrap();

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

        let diff = diff_in_name_mode(&before, &after).unwrap();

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

        let diff = diff_in_name_mode(&before, &after).unwrap();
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

        let diff = diff_in_name_mode(&before, &after).unwrap();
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

        let diff = diff_in_name_mode(&before, &after).unwrap();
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

        let diff = diff_in_name_mode(&before, &after).unwrap();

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

        let diff = diff_in_name_mode(&before, &after).unwrap();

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

        let diff = diff_in_name_mode(&before, &after).unwrap();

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

        let diff = diff_in_name_mode(&before, &after).unwrap();

        // The field has one type change, at the element of its inner array
        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].after_path, column_name!("matrix"));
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

        let diff = diff_in_name_mode(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].after_path, column_name!("items"));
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

        let diff = diff_in_name_mode(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].after_path, column_name!("matrix"));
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

        let diff = diff_in_name_mode(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].after_path, column_name!("matrix"));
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

        let diff = diff_in_name_mode(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].after_path, column_name!("matrix"));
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

        let diff = diff_in_name_mode(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].after_path, column_name!("matrix"));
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

        let diff = diff_in_name_mode(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].after_path, column_name!("items"));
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

        let diff = diff_in_name_mode(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].after_path, column_name!("items"));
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

        let diff = diff_in_name_mode(&before, &after).unwrap();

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

        let diff = diff_in_name_mode(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].after_path, column_name!("items"));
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

        let diff = diff_in_name_mode(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].after_path, column_name!("lookup"));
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

        let diff = diff_in_name_mode(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].after_path, column_name!("items"));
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

        let diff = diff_in_name_mode(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].after_path, column_name!("lookup"));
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

        let diff = diff_in_name_mode(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(diff.updated_fields[0].after_path, column_name!("items"));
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

        let diff = diff_in_name_mode(&before, &after).unwrap();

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

        let diff = diff_in_name_mode(&before, &after).unwrap();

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

        let diff = diff_in_name_mode(&before, &after).unwrap();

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

        let diff = diff_in_name_mode(&before, &after).unwrap();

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

        let diff = diff_in_name_mode(&before, &after).unwrap();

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

        let diff = diff_in_name_mode(&before, &after).unwrap();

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

        let diff = diff_in_name_mode(&before, &after).unwrap();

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

        let diff = diff_in_name_mode(&before, &after).unwrap();

        assert_eq!(diff.added_fields.len(), 0);
        assert_eq!(diff.removed_fields.len(), 0);
        assert_eq!(diff.updated_fields.len(), 1);
        assert_eq!(
            diff.updated_fields[0].after_path,
            column_name!("wrapper.element.items")
        );
        assert_eq!(
            diff.updated_fields[0].changes,
            vec![container_tightened(&[ArrayElement])]
        );
        assert!(diff.has_breaking_changes());
    }

    fn xy_struct(first: (&str, i64), second: (&str, i64)) -> StructType {
        schema! {
            (create_field_with_id(first.0, DataType::INTEGER, true, first.1)),
            (create_field_with_id(second.0, DataType::INTEGER, true, second.1)),
        }
    }

    /// Diffs two schemas of a table in column mapping mode `name`.
    fn diff_in_name_mode(
        before: &StructType,
        after: &StructType,
    ) -> KernelResult<SchemaDiff, SchemaDiffError> {
        SchemaDiff::try_new(
            before,
            ColumnMappingMode::Name,
            after,
            ColumnMappingMode::Name,
        )
    }

    /// Asserts that `result` is the validator's error for the schema on `side`, with a message
    /// that contains `message`.
    #[track_caller]
    fn assert_invalid_schema(
        result: KernelResult<SchemaDiff, SchemaDiffError>,
        side: SchemaSide,
        message: &str,
    ) {
        match result {
            Err(SchemaDiffError {
                side: actual,
                source,
            }) => {
                assert_eq!(actual, side);
                let source = source.to_string();
                assert!(source.contains(message), "{source}");
            }
            other => panic!("expected an invalid schema on the {side} side, got {other:?}"),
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

    #[rstest]
    #[case::variant_field_is_one_type_change(
        field("v", int_struct("x", 2), 1),
        field("v", DataType::unshredded_variant(), 1),
        vec![type_changed(&[], int_struct("x", 2), DataType::unshredded_variant())],
    )]
    #[case::located_field_type(
        field("f", DataType::INTEGER, 1),
        field("f", DataType::LONG, 1),
        vec![type_changed(&[], DataType::INTEGER, DataType::LONG)],
    )]
    #[case::located_kind_of_type(
        field("f", array(DataType::INTEGER, true), 1),
        field("f", map(DataType::INTEGER, DataType::INTEGER, true), 1),
        vec![type_changed(
            &[],
            array(DataType::INTEGER, true),
            map(DataType::INTEGER, DataType::INTEGER, true),
        )],
    )]
    #[case::located_element_type_and_nullability(
        field("f", array(DataType::INTEGER, false), 1),
        field("f", array(DataType::LONG, true), 1),
        vec![
            type_changed(&[ArrayElement], DataType::INTEGER, DataType::LONG),
            container_loosened(&[ArrayElement]),
        ],
    )]
    #[case::located_nested_arrays_inner_first(
        field("f", array(array(DataType::INTEGER, true), true), 1),
        field("f", array(array(DataType::LONG, false), false), 1),
        vec![
            type_changed(&[ArrayElement, ArrayElement], DataType::INTEGER, DataType::LONG),
            container_tightened(&[ArrayElement, ArrayElement]),
            container_tightened(&[ArrayElement]),
        ],
    )]
    #[case::located_map_key_then_value_then_value_nullability(
        field("f", map(array(DataType::INTEGER, true), DataType::INTEGER, false), 1),
        field("f", map(array(DataType::INTEGER, false), DataType::STRING, true), 1),
        vec![
            container_tightened(&[MapKey, ArrayElement]),
            type_changed(&[MapValue], DataType::INTEGER, DataType::STRING),
            container_loosened(&[MapValue]),
        ],
    )]
    #[case::located_map_inside_array_then_element_nullability(
        field("f", array(map(DataType::STRING, DataType::INTEGER, true), true), 1),
        field("f", array(map(DataType::STRING, DataType::LONG, true), false), 1),
        vec![
            type_changed(&[ArrayElement, MapValue], DataType::INTEGER, DataType::LONG),
            container_tightened(&[ArrayElement]),
        ],
    )]
    fn test_changes_to_the_type_of_one_field(
        #[case] before: StructField,
        #[case] after: StructField,
        #[case] changes: Vec<FieldChangeKind>,
    ) {
        // GIVEN: a field whose type changes, and no other field
        let path = before.name().clone();
        let before = StructType::try_new([before]).unwrap();
        let after = StructType::try_new([after]).unwrap();

        // WHEN: the schemas are compared
        let diff = diff_in_name_mode(&before, &after).unwrap();

        // THEN: the field has exactly the expected changes, at their positions in its type
        assert_diff(
            &diff,
            &expect(
                &[],
                &[],
                vec![(path.as_str(), path.as_str(), changes)],
                true,
            ),
        );
    }

    /// A struct with one integer field whose physical name is its name.
    fn int_struct_as(name: &str, id: i64) -> StructType {
        schema! { (mapped_as(name, DataType::INTEGER, id, name)) }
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

    /// A schema with a field `a` and a metadata column.
    fn with_a_metadata_column() -> StructType {
        StructType::try_new([
            field("a", DataType::INTEGER, 1),
            StructField::create_metadata_column("row_index", MetadataColumnSpec::RowIndex),
        ])
        .unwrap()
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
        "Duplicate column mapping ID 1 assigned to both 'a' and 'b'",
    )]
    #[case::both_invalid_reports_the_schema_before(
        schema! { (with_only_id("a", 1)) },
        schema! { (with_only_id("b", 2)) },
        SchemaSide::Before,
        "field 'a' lacks the delta.columnMapping.physicalName annotation",
    )]
    #[case::shared_physical_name_before(
        schema! {
            (mapped_as("a", DataType::INTEGER, 1, "col-a")),
            (mapped_as("b", DataType::INTEGER, 2, "col-a")),
        },
        schema! { (mapped_as("a", DataType::INTEGER, 1, "col-a")) },
        SchemaSide::Before,
        "Duplicate `delta.columnMapping.physicalName`",
    )]
    #[case::shared_physical_name_after(
        schema! { (mapped_as("a", DataType::INTEGER, 1, "col-a")) },
        schema! {
            (mapped_as("a", DataType::INTEGER, 1, "col-a")),
            (mapped_as("b", DataType::INTEGER, 2, "col-a")),
        },
        SchemaSide::After,
        "Duplicate `delta.columnMapping.physicalName`",
    )]
    #[case::shared_physical_name_before_under_a_renamed_parent(
        schema! { (struct_with_duplicates("s", 1, &["y", "z"])) },
        schema! { (struct_with_duplicates("s2", 1, &["y"])) },
        SchemaSide::Before,
        "Duplicate `delta.columnMapping.physicalName`",
    )]
    #[case::shared_physical_name_after_under_a_renamed_parent(
        schema! { (struct_with_duplicates("s", 1, &["y"])) },
        schema! { (struct_with_duplicates("s2", 1, &["y", "z"])) },
        SchemaSide::After,
        "Duplicate `delta.columnMapping.physicalName`",
    )]
    #[case::metadata_column_before(
        with_a_metadata_column(),
        schema! { (field("a", DataType::INTEGER, 1)) },
        SchemaSide::Before,
        "Table schema must not contain metadata columns. Found metadata column: 'row_index'",
    )]
    #[case::metadata_column_after(
        schema! { (field("a", DataType::INTEGER, 1)) },
        with_a_metadata_column(),
        SchemaSide::After,
        "Table schema must not contain metadata columns. Found metadata column: 'row_index'",
    )]
    fn test_a_schema_that_is_invalid_for_its_mode_is_an_error(
        #[case] before: StructType,
        #[case] after: StructType,
        #[case] side: SchemaSide,
        #[case] message: &str,
        #[values(ColumnMappingMode::Name, ColumnMappingMode::Id)] mode: ColumnMappingMode,
    ) {
        // GIVEN: a schema with a metadata column, a field without its field ID or physical name, a
        // field ID that occurs twice, or a physical name that occurs twice in a struct, also in a
        // field that only that schema has
        // WHEN: the schemas are compared
        let result = SchemaDiff::try_new(&before, mode, &after, mode);

        // THEN: that schema is invalid
        assert_invalid_schema(result, side, message);
    }

    #[rstest]
    #[case::key_added(&[], &[("custom.key", "x")], &["custom.key"])]
    #[case::key_removed(&[("custom.key", "x")], &[], &["custom.key"])]
    #[case::value_changed(&[("custom.key", "x")], &[("custom.key", "y")], &["custom.key"])]
    #[case::key_replaced_by_a_key_with_the_same_value(
        &[("custom.key", "x")],
        &[("custom.other", "x")],
        &["custom.key", "custom.other"],
    )]
    #[case::only_the_keys_that_differ_in_sorted_order(
        &[("c", "1"), ("b", "1"), ("a", "1")],
        &[("c", "2"), ("b", "1")],
        &["a", "c"],
    )]
    #[case::other_column_mapping_key(&[], &[("delta.columnMapping.someFutureKey", "x")], &[
        "delta.columnMapping.someFutureKey",
    ])]
    #[case::column_mapping_nested_ids(
        &[],
        &[(ColumnMetadataKey::ColumnMappingNestedIds.as_ref(), "x")],
        &[ColumnMetadataKey::ColumnMappingNestedIds.as_ref()],
    )]
    #[case::parquet_field_id(
        &[],
        &[(ColumnMetadataKey::ParquetFieldId.as_ref(), "x")],
        &[ColumnMetadataKey::ParquetFieldId.as_ref()],
    )]
    #[case::other_parquet_field_key(&[], &[("parquet.field.other", "x")], &["parquet.field.other"])]
    #[case::same_metadata(&[("custom.key", "x")], &[("custom.key", "x")], &[])]
    fn test_metadata_changes_list_the_keys_that_differ(
        #[case] before_metadata: &[(&str, &str)],
        #[case] after_metadata: &[(&str, &str)],
        #[case] keys: &[&str],
    ) {
        // GIVEN: a field whose metadata differs, apart from its column mapping ID and physical name
        let with_metadata = |metadata: &[(&str, &str)]| {
            schema! {
                (field("a", DataType::INTEGER, 1).add_metadata(
                    metadata.iter().map(|(key, value)| (*key, MetadataValue::from(*value))),
                )),
            }
        };
        let before = with_metadata(before_metadata);
        let after = with_metadata(after_metadata);

        // WHEN: the schemas are compared
        let diff = diff_in_name_mode(&before, &after).unwrap();

        // THEN: the metadata change lists exactly the keys that differ
        let updated = match keys {
            [] => vec![],
            keys => vec![(
                "a",
                "a",
                vec![MetadataChanged {
                    keys: keys.iter().map(|&key| key.into()).collect(),
                }],
            )],
        };
        assert_diff(&diff, &expect(&[], &[], updated, !keys.is_empty()));
    }

    /// The entries of a diff, with their paths before and after, and whether it is breaking.
    #[derive(Debug, PartialEq)]
    struct Expected {
        added: Vec<(ColumnName, ColumnName)>,
        removed: Vec<ColumnName>,
        updated: Vec<(ColumnName, ColumnName, Vec<FieldChangeKind>)>,
        breaking: bool,
    }

    fn expect(
        added: &[(&str, &str)],
        removed: &[&str],
        updated: Vec<(&str, &str, Vec<FieldChangeKind>)>,
        breaking: bool,
    ) -> Expected {
        let path = |path: &str| path.parse::<ColumnName>().unwrap();
        Expected {
            added: added.iter().map(|(b, a)| (path(b), path(a))).collect(),
            removed: removed.iter().map(|p| path(p)).collect(),
            updated: updated
                .into_iter()
                .map(|(b, a, changes)| (path(b), path(a), changes))
                .collect(),
            breaking,
        }
    }

    /// Asserts that `diff` holds exactly the changes of `expected`, in the same order. Also
    /// checks that each added or removed field is the field at the end of its paths, and the
    /// summary methods `change_count` and `is_empty`.
    #[track_caller]
    fn assert_diff(diff: &SchemaDiff, expected: &Expected) {
        let actual = Expected {
            added: diff
                .added_fields
                .iter()
                .map(|f| (f.before_path.clone(), f.after_path.clone()))
                .collect(),
            removed: diff
                .removed_fields
                .iter()
                .map(|f| f.before_path.clone())
                .collect(),
            updated: diff
                .updated_fields
                .iter()
                .map(|u| {
                    (
                        u.before_path.clone(),
                        u.after_path.clone(),
                        u.changes.clone(),
                    )
                })
                .collect(),
            breaking: diff.has_breaking_changes(),
        };
        assert_eq!(&actual, expected);
        for added in &diff.added_fields {
            assert_eq!(added.before_path.path().last(), Some(added.field.name()));
            assert_eq!(added.after_path.path().last(), Some(added.field.name()));
        }
        for removed in &diff.removed_fields {
            assert_eq!(
                removed.before_path.path().last(),
                Some(removed.field.name())
            );
        }
        let count = expected.added.len() + expected.removed.len() + expected.updated.len();
        assert_eq!(diff.change_count(), count);
        assert_eq!(diff.is_empty(), count == 0);
    }

    #[rstest]
    #[case::renamed(
        schema! { (field("a", DataType::INTEGER, 1)) },
        schema! { (field("b", DataType::INTEGER, 1)) },
        expect(&[], &[], vec![("a", "b", vec![Renamed])], false),
    )]
    #[case::reordered(
        schema! { (field("a", DataType::INTEGER, 1)), (field("b", DataType::INTEGER, 2)) },
        schema! { (field("b", DataType::INTEGER, 2)), (field("a", DataType::INTEGER, 1)) },
        expect(&[], &[], vec![], false),
    )]
    #[case::reordered_in_a_nested_struct(
        schema! { (field("s", xy_struct(("x", 2), ("y", 3)), 1)) },
        schema! { (field("s", xy_struct(("y", 3), ("x", 2)), 1)) },
        expect(&[], &[], vec![], false),
    )]
    #[case::reordered_in_an_array_element(
        schema! { (field("a", array(xy_struct(("x", 2), ("y", 3)), true), 1)) },
        schema! { (field("a", array(xy_struct(("y", 3), ("x", 2)), true), 1)) },
        expect(&[], &[], vec![], false),
    )]
    #[case::reordered_in_a_map_value(
        schema! { (field("m", map(DataType::STRING, xy_struct(("x", 2), ("y", 3)), true), 1)) },
        schema! { (field("m", map(DataType::STRING, xy_struct(("y", 3), ("x", 2)), true), 1)) },
        expect(&[], &[], vec![], false),
    )]
    #[case::swapped_names_are_renames(
        // `a` and `b` swap names, and `c` is dropped and added back under its name with a new ID.
        schema! {
            (field("a", DataType::INTEGER, 1)),
            (field("b", DataType::INTEGER, 2)),
            (field("c", DataType::INTEGER, 3)),
        },
        schema! {
            (field("b", DataType::INTEGER, 1)),
            (field("a", DataType::INTEGER, 2)),
            (field("c", DataType::INTEGER, 4)),
        },
        expect(
            &[("c", "c")],
            &["c"],
            vec![("a", "b", vec![Renamed]), ("b", "a", vec![Renamed])],
            false,
        ),
    )]
    #[case::renamed_parent_keeps_its_fields(
        schema! { (field("s", xy_struct(("x", 2), ("y", 3)), 1)) },
        schema! { (field("renamed", xy_struct(("x", 2), ("y", 3)), 1)) },
        expect(&[], &[], vec![("s", "renamed", vec![Renamed])], false),
    )]
    #[case::paths_under_renamed_ancestors(
        schema! {
            (field("s", schema! {
                (field("t", schema! {
                    (field("x", DataType::INTEGER, 3)),
                    (field("gone", DataType::INTEGER, 5)),
                }, 2)),
            }, 1)),
        },
        schema! {
            (field("s2", schema! {
                (field("t2", schema! {
                    (field("x", DataType::LONG, 3)),
                    (field("y", DataType::INTEGER, 4)),
                }, 2)),
            }, 1)),
        },
        expect(
            &[("s.t.y", "s2.t2.y")],
            &["s.t.gone"],
            vec![
                ("s", "s2", vec![Renamed]),
                ("s.t", "s2.t2", vec![Renamed]),
                ("s.t.x", "s2.t2.x", vec![type_changed(&[], DataType::INTEGER, DataType::LONG)]),
            ],
            true,
        ),
    )]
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
                "a.element.m",
                vec![type_changed(&[MapValue, ArrayElement], DataType::INTEGER, DataType::LONG)],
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
                ("f", "f", vec![container_tightened(&[ArrayElement])]),
                (
                    "f.element.x",
                    "f.element.x",
                    vec![type_changed(&[], DataType::INTEGER, DataType::LONG)],
                ),
            ],
            true,
        ),
    )]
    #[case::between_parents(
        schema! {
            (field("s1", int_struct("x", 3), 1)),
            (field("s2", int_struct("y", 4), 2)),
        },
        schema! {
            (field("s1", int_struct("y", 4), 1)),
            (field("s2", int_struct("x", 3), 2)),
        },
        expect(
            &[],
            &[],
            vec![("s1.x", "s2.x", vec![ParentChanged]), ("s2.y", "s1.y", vec![ParentChanged])],
            true,
        ),
    )]
    #[case::into_added_struct(
        schema! { (field("x", DataType::INTEGER, 1)) },
        schema! { (field("s", int_struct("x", 1), 2)) },
        expect(&[("s", "s")], &[], vec![("x", "s.x", vec![ParentChanged])], true),
    )]
    #[case::out_of_removed_struct(
        schema! { (field("s", int_struct("x", 2), 1)) },
        schema! { (field("x", DataType::INTEGER, 2)) },
        expect(&[], &["s"], vec![("s.x", "x", vec![ParentChanged])], true),
    )]
    #[case::swapped_between_map_key_and_value(
        schema! { (field("m", map(int_struct("a", 2), int_struct("b", 3), true), 1)) },
        schema! { (field("m", map(int_struct("b", 3), int_struct("a", 2), true), 1)) },
        expect(
            &[],
            &[],
            vec![
                ("m.key.a", "m.value.a", vec![ParentChanged]),
                ("m.value.b", "m.key.b", vec![ParentChanged]),
            ],
            true,
        ),
    )]
    #[case::into_array_element(
        schema! { (field("c", int_struct("x", 2), 1)) },
        schema! { (field("c", array(int_struct("x", 2), true), 1)) },
        expect(
            &[],
            &[],
            vec![
                (
                    "c",
                    "c",
                    vec![type_changed(&[], int_struct("x", 2), array(int_struct("x", 2), true))],
                ),
                ("c.x", "c.element.x", vec![ParentChanged]),
            ],
            true,
        ),
    )]
    #[case::with_its_subtree_into_added_struct(
        // `x` moves into the added struct `s`; `y` stays under `x`, and `z` is added under `x`.
        schema! { (field("x", int_struct("y", 5), 1)) },
        schema! {
            (field("s", schema! {
                (field("x", schema! {
                    (field("y", DataType::INTEGER, 5)),
                    (field("z", DataType::INTEGER, 4)),
                }, 1)),
            }, 2)),
        },
        expect(&[("s", "s"), ("x.z", "s.x.z")], &[], vec![("x", "s.x", vec![ParentChanged])], true),
    )]
    #[case::with_its_subtree_out_of_removed_struct(
        // `x` moves out of the removed struct `s`; `y` stays under `x`, and `z` is removed.
        schema! {
            (field("s", schema! {
                (field("x", schema! {
                    (field("y", DataType::INTEGER, 5)),
                    (field("z", DataType::INTEGER, 4)),
                }, 2)),
            }, 1)),
        },
        schema! { (field("x", int_struct("y", 5), 2)) },
        expect(&[], &["s", "s.x.z"], vec![("s.x", "x", vec![ParentChanged])], true),
    )]
    #[case::struct_moved_into_another_struct(
        // `s` and its child `x` keep their IDs; `s` moves into `t`, and `x` stays inside `s`.
        schema! { (field("s", int_struct("x", 2), 1)), (field("t", schema! {}, 3)) },
        schema! { (field("t", schema! { (field("s", int_struct("x", 2), 1)) }, 3)) },
        expect(&[], &[], vec![("s", "t.s", vec![ParentChanged])], true),
    )]
    #[case::added_under_a_moved_struct(
        // The added `n` has the path of its moved parent before the change.
        schema! { (field("s", int_struct("x", 2), 1)), (field("t", schema! {}, 3)) },
        schema! {
            (field("t", schema! {
                (field("s", schema! {
                    (field("x", DataType::INTEGER, 2)),
                    (field("n", DataType::INTEGER, 4)),
                }, 1)),
            }, 3)),
        },
        expect(&[("s.n", "t.s.n")], &[], vec![("s", "t.s", vec![ParentChanged])], true),
    )]
    #[case::parent_replaced_while_children_keep_their_ids(
        // An overwrite, as Delta Spark writes it, that gives `s` a new ID and physical name
        // because `s.y` changes its type, while `s.x` keeps its ID and physical name.
        schema! {
            (field("s", schema! {
                (field("x", DataType::INTEGER, 2)),
                (field("y", DataType::INTEGER, 3)),
            }, 1)),
        },
        schema! {
            (field("s", schema! {
                (field("x", DataType::INTEGER, 2)),
                (field("y", DataType::STRING, 5)),
            }, 4)),
        },
        expect(&[("s", "s")], &["s"], vec![("s.x", "s.x", vec![ParentChanged])], true),
    )]
    #[case::physical_names_repeated_across_parents(
        // `a.id` and `b.id` share the physical name `id`; `a.id` is renamed and the structs swap.
        schema! {
            (mapped_as("a", schema! { (mapped_as("id", DataType::INTEGER, 3, "id")) }, 1, "a")),
            (mapped_as("b", schema! { (mapped_as("id", DataType::INTEGER, 4, "id")) }, 2, "b")),
        },
        schema! {
            (mapped_as("b", schema! { (mapped_as("id", DataType::INTEGER, 4, "id")) }, 2, "b")),
            (mapped_as("a", schema! { (mapped_as("key", DataType::INTEGER, 3, "id")) }, 1, "a")),
        },
        expect(&[], &[], vec![("a.id", "a.key", vec![Renamed])], false),
    )]
    #[case::added_in_an_array_element_of_a_renamed_field(
        schema! { (field("a", array(int_struct("x", 2), true), 1)) },
        schema! {
            (field("b", array(schema! {
                (field("x", DataType::INTEGER, 2)),
                (field("y", DataType::INTEGER, 3)),
            }, true), 1)),
        },
        expect(&[("a.element.y", "b.element.y")], &[], vec![("a", "b", vec![Renamed])], false),
    )]
    #[case::added_in_a_map_key_of_a_moved_field(
        schema! {
            (field("m", map(int_struct("k", 2), DataType::INTEGER, true), 1)),
            (field("t", schema! {}, 3)),
        },
        schema! {
            (field("t", schema! {
                (field("m", map(schema! {
                    (field("k", DataType::INTEGER, 2)),
                    (field("n", DataType::INTEGER, 4)),
                }, DataType::INTEGER, true), 1)),
            }, 3)),
        },
        expect(&[("m.key.n", "t.m.key.n")], &[], vec![("m", "t.m", vec![ParentChanged])], true),
    )]
    #[case::primitive_becomes_a_struct(
        // The fields of the new struct are part of the type change.
        schema! { (field("a", DataType::INTEGER, 1)) },
        schema! { (field("a", int_struct("x", 2), 1)) },
        expect(
            &[],
            &[],
            vec![("a", "a", vec![type_changed(&[], DataType::INTEGER, int_struct("x", 2))])],
            true,
        ),
    )]
    #[case::array_of_struct_becomes_a_map(
        // The fields of the old and the new struct are part of the type change.
        schema! { (field("a", array(int_struct("x", 2), true), 1)) },
        schema! { (field("a", map(DataType::STRING, int_struct("y", 3), true), 1)) },
        expect(
            &[],
            &[],
            vec![(
                "a",
                "a",
                vec![type_changed(
                    &[],
                    array(int_struct("x", 2), true),
                    map(DataType::STRING, int_struct("y", 3), true),
                )],
            )],
            true,
        ),
    )]
    #[case::every_kind_of_change_in_the_documented_order(
        schema! {
            (field("s", schema! {
                (StructField::not_null("x", DataType::INTEGER).add_metadata([
                    ("delta.columnMapping.id", MetadataValue::Number(2)),
                    ("delta.columnMapping.physicalName", MetadataValue::from("col_2")),
                    ("custom", MetadataValue::from("old")),
                ])),
            }, 1)),
            (field("t", schema! {}, 3)),
        },
        schema! {
            (field("s", schema! {}, 1)),
            (field("t", schema! {
                (StructField::nullable("y", DataType::LONG).add_metadata([
                    ("delta.columnMapping.id", MetadataValue::Number(2)),
                    ("delta.columnMapping.physicalName", MetadataValue::from("other")),
                    ("custom", MetadataValue::from("new")),
                ])),
            }, 3)),
        },
        expect(
            &[],
            &[],
            vec![(
                "s.x",
                "t.y",
                vec![
                    PhysicalNameChanged,
                    Renamed,
                    NullabilityLoosened,
                    ParentChanged,
                    type_changed(&[], DataType::INTEGER, DataType::LONG),
                    MetadataChanged { keys: vec!["custom".into()] },
                ],
            )],
            true,
        ),
    )]
    #[case::lists_follow_the_depth_first_orders(
        // Added fields are in the depth-first order of the schema after the change, so `t.tn`
        // comes before `s.sn`. Removed fields are in the depth-first order of the schema before.
        schema! {
            (field("s", schema! {
                (field("a", DataType::INTEGER, 2)),
                (field("s_gone", DataType::INTEGER, 8)),
            }, 1)),
            (field("gone", DataType::INTEGER, 9)),
            (field("t", schema! {
                (field("b", DataType::INTEGER, 4)),
                (field("t_gone", DataType::INTEGER, 10)),
            }, 3)),
        },
        schema! {
            (field("t", schema! {
                (field("b", DataType::INTEGER, 4)),
                (field("tn", DataType::INTEGER, 6)),
            }, 3)),
            (field("s", schema! {
                (field("a", DataType::INTEGER, 2)),
                (field("sn", DataType::INTEGER, 5)),
            }, 1)),
            (field("new", DataType::INTEGER, 7)),
        },
        expect(
            &[("t.tn", "t.tn"), ("s.sn", "s.sn"), ("new", "new")],
            &["s.s_gone", "gone", "t.t_gone"],
            vec![],
            false,
        ),
    )]
    #[case::parent_gets_a_new_id_and_keeps_its_physical_name(
        // `s` is paired by its physical path; its child keeps its ID and its parent.
        schema! { (mapped_as("s", int_struct_as("x", 2), 1, "p")) },
        schema! { (mapped_as("s", int_struct_as("x", 2), 4, "p")) },
        expect(&[], &[], vec![("s", "s", vec![IdChanged])], true),
    )]
    #[case::paired_by_path_in_an_array_element(
        schema! {
            (field("a", array(schema! { (mapped_as("x", DataType::INTEGER, 2, "x")) }, true), 1)),
        },
        schema! {
            (field("a", array(schema! { (mapped_as("y", DataType::INTEGER, 3, "x")) }, true), 1)),
        },
        expect(&[], &[], vec![("a.element.x", "a.element.y", vec![IdChanged, Renamed])], true),
    )]
    #[case::paired_by_path_in_a_map_value(
        schema! {
            (field("m", map(DataType::STRING, schema! {
                (mapped_as("x", DataType::INTEGER, 2, "x")),
            }, true), 1)),
        },
        schema! {
            (field("m", map(DataType::STRING, schema! {
                (mapped_as("x", DataType::INTEGER, 3, "x")),
            }, true), 1)),
        },
        expect(&[], &[], vec![("m.value.x", "m.value.x", vec![IdChanged])], true),
    )]
    #[case::paired_by_path_under_a_parent_paired_with_another_field(
        // `b` takes the physical name of the removed `a`, so `a.x` and `b.x` have the same
        // physical path and are paired, but their parents are not.
        schema! {
            (mapped_as("a", schema! { (mapped_as("x", DataType::INTEGER, 3, "x")) }, 1, "p")),
            (mapped_as("b", schema! {}, 2, "q")),
        },
        schema! {
            (mapped_as("b", schema! { (mapped_as("x", DataType::INTEGER, 4, "x")) }, 2, "p")),
        },
        expect(
            &[],
            &["a"],
            vec![
                ("a.x", "b.x", vec![IdChanged, ParentChanged]),
                ("b", "b", vec![PhysicalNameChanged]),
            ],
            true,
        ),
    )]
    #[case::every_kind_of_change_of_a_field_paired_by_path(
        schema! {
            (StructField::not_null("a", DataType::INTEGER).add_metadata([
                ("delta.columnMapping.id", MetadataValue::Number(1)),
                ("delta.columnMapping.physicalName", MetadataValue::from("col-a")),
                ("custom", MetadataValue::from("old")),
            ])),
        },
        schema! {
            (StructField::nullable("b", DataType::LONG).add_metadata([
                ("delta.columnMapping.id", MetadataValue::Number(2)),
                ("delta.columnMapping.physicalName", MetadataValue::from("col-a")),
                ("custom", MetadataValue::from("new")),
            ])),
        },
        expect(
            &[],
            &[],
            vec![(
                "a",
                "b",
                vec![
                    IdChanged,
                    Renamed,
                    NullabilityLoosened,
                    type_changed(&[], DataType::INTEGER, DataType::LONG),
                    MetadataChanged { keys: vec!["custom".into()] },
                ],
            )],
            true,
        ),
    )]
    #[case::field_named_element_is_not_an_array_element(
        // Physical names equal the names. `a.element.x` is an array element's field before and a
        // struct field's field after; the physical paths differ, so only the type of `a` changes.
        schema! {
            (mapped_as("a", array(int_struct_as("x", 2), true), 1, "a")),
        },
        schema! {
            (mapped_as("a", schema! {
                (mapped_as("element", schema! {
                    (mapped_as("x", DataType::INTEGER, 4, "x")),
                }, 3, "element")),
            }, 1, "a")),
        },
        expect(
            &[],
            &[],
            vec![(
                "a",
                "a",
                vec![type_changed(
                    &[],
                    array(int_struct_as("x", 2), true),
                    schema! {
                        (mapped_as("element", schema! {
                            (mapped_as("x", DataType::INTEGER, 4, "x")),
                        }, 3, "element")),
                    },
                )],
            )],
            true,
        ),
    )]
    #[case::new_physical_name_for_an_id(
        schema! { (field("a", DataType::INTEGER, 1)) },
        schema! { (mapped_as("a", DataType::INTEGER, 1, "other")) },
        expect(&[], &[], vec![("a", "a", vec![PhysicalNameChanged])], true),
    )]
    #[case::id_reused_for_another_column(
        schema! { (mapped_as("a", DataType::INTEGER, 1, "col-a")) },
        schema! { (mapped_as("c", DataType::INTEGER, 1, "col-c")) },
        expect(&[], &[], vec![("a", "c", vec![PhysicalNameChanged, Renamed])], true),
    )]
    #[case::table_replaced_by_a_clone_of_another_table(
        // A replace by a clone of another table copies the source's IDs and physical names.
        schema! {
            (mapped_as("a", DataType::INTEGER, 1, "col-t1")),
            (mapped_as("b", DataType::INTEGER, 2, "col-t2")),
        },
        schema! {
            (mapped_as("a", DataType::INTEGER, 1, "col-s1")),
            (mapped_as("b", DataType::INTEGER, 2, "col-s2")),
        },
        expect(
            &[],
            &[],
            vec![("a", "a", vec![PhysicalNameChanged]), ("b", "b", vec![PhysicalNameChanged])],
            true,
        ),
    )]
    #[case::physical_path_with_a_new_id(
        schema! { (field("a", DataType::INTEGER, 1)) },
        schema! { (mapped_as("a", DataType::INTEGER, 2, "col_1")) },
        expect(&[], &[], vec![("a", "a", vec![IdChanged])], true),
    )]
    #[case::nested_physical_path_with_a_new_id(
        schema! { (field("s", int_struct("x", 2), 1)) },
        schema! { (field("s", schema! { (mapped_as("y", DataType::INTEGER, 3, "col_2")) }, 1)) },
        expect(&[], &[], vec![("s.x", "s.y", vec![IdChanged, Renamed])], true),
    )]
    #[case::new_id_and_type_on_a_physical_path(
        schema! { (mapped_as("a", DataType::INTEGER, 1, "col-a")) },
        schema! { (mapped_as("a", DataType::STRING, 2, "col-a")) },
        expect(
            &[],
            &[],
            vec![(
                "a",
                "a",
                vec![IdChanged, type_changed(&[], DataType::INTEGER, DataType::STRING)],
            )],
            true,
        ),
    )]
    fn test_fields_are_paired_across_the_schema(
        #[case] before: StructType,
        #[case] after: StructType,
        #[case] expected: Expected,
        #[values(ColumnMappingMode::Name, ColumnMappingMode::Id)] mode: ColumnMappingMode,
    ) {
        // GIVEN: two schemas in the same mode with column mapping
        // WHEN: the schemas are compared
        let diff = SchemaDiff::try_new(&before, mode, &after, mode).unwrap();

        // THEN: the diff holds exactly the expected entries
        assert_diff(&diff, &expected);
    }

    // === Column mapping modes ===

    /// A field whose physical name is its name, so that it is stored under the same key in every
    /// mode.
    fn stored_under_its_name(name: &str, data_type: impl Into<DataType>, id: i64) -> StructField {
        mapped_as(name, data_type, id, name)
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
    #[case::id_to_name(ColumnMappingMode::Id, ColumnMappingMode::Name, true)]
    fn test_mode_pairs_that_do_not_keep_field_identity_replace_every_top_level_field(
        #[case] before_mode: ColumnMappingMode,
        #[case] after_mode: ColumnMappingMode,
        #[case] keeps_field_identity: bool,
    ) {
        // GIVEN: the same schema on both sides, stored under the same keys in every mode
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
        let expected = if keeps_field_identity {
            expect(&[], &[], vec![], false)
        } else {
            expect(&[("a", "a"), ("s", "s")], &["a", "s"], vec![], false)
        };
        assert_diff(&diff, &expected);
    }

    #[rstest]
    #[case::kept_name(mapped_as("a", DataType::INTEGER, 1, "a"), expect(&[], &[], vec![], false))]
    #[case::renamed(
        mapped_as("b", DataType::INTEGER, 1, "a"),
        expect(&[], &[], vec![("a", "b", vec![Renamed])], false)
    )]
    #[case::stored_under_another_name(
        mapped_as("a", DataType::INTEGER, 1, "col-1"),
        expect(&[("a", "a")], &["a"], vec![], false)
    )]
    fn test_turning_on_name_mode_keeps_fields_stored_under_their_names(
        #[case] after_field: StructField,
        #[case] expected: Expected,
    ) {
        // GIVEN: a field without column mapping and its version after `name` mode is turned on
        let before = schema! { (StructField::nullable("a", DataType::INTEGER)) };
        let after = schema! { (after_field) };

        // WHEN: the schemas are compared
        let diff = SchemaDiff::try_new(
            &before,
            ColumnMappingMode::None,
            &after,
            ColumnMappingMode::Name,
        )
        .unwrap();

        // THEN: the name before is paired with the physical name after, and the column mapping
        // annotations are not a metadata change
        assert_diff(&diff, &expected);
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
        let before = schema! {
            (StructField::nullable("a", DataType::INTEGER)),
            (StructField::nullable("b", DataType::INTEGER)),
        };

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
        // GIVEN: a schema without column mapping whose field carries a stale physical name, and
        // the same field in `name` mode with its name as physical name
        let before = schema! { (field("a", DataType::INTEGER, 7)) };
        let after = schema! { (mapped_as("a", DataType::INTEGER, 7, "a")) };

        // WHEN: the schemas are compared
        let diff = SchemaDiff::try_new(
            &before,
            ColumnMappingMode::None,
            &after,
            ColumnMappingMode::Name,
        )
        .unwrap();

        // THEN: the field is paired by its name
        assert_diff(&diff, &expect(&[], &[], vec![], false));
    }

    #[test]
    fn test_switching_from_id_to_name_mode_pairs_fields_by_id() {
        // GIVEN: a field that moves out of its struct and a field that is renamed
        let before = schema! {
            (field("s", int_struct("x", 2), 1)),
            (field("a", DataType::INTEGER, 3)),
        };
        let after = schema! {
            (field("s", schema! {}, 1)),
            (field("b", DataType::INTEGER, 3)),
            (field("x", DataType::INTEGER, 2)),
        };

        // WHEN: the schemas are compared across the change of the mode
        let diff = SchemaDiff::try_new(
            &before,
            ColumnMappingMode::Id,
            &after,
            ColumnMappingMode::Name,
        )
        .unwrap();

        // THEN: the fields are paired by ID, as within one mode
        let expected = expect(
            &[],
            &[],
            vec![("s.x", "x", vec![ParentChanged]), ("a", "b", vec![Renamed])],
            true,
        );
        assert_diff(&diff, &expected);
    }

    #[rstest]
    #[case::added_and_removed_fields(
        schema! { nullable "a": INTEGER, nullable "b": STRING },
        schema! { nullable "a": INTEGER, not_null "c": STRING },
        expect(&[("c", "c")], &["b"], vec![], true),
    )]
    #[case::a_rename_is_a_removal_and_an_addition(
        schema! { nullable "a": INTEGER },
        schema! { nullable "renamed": INTEGER },
        expect(&[("renamed", "renamed")], &["a"], vec![], false),
    )]
    #[case::a_change_of_case_is_a_removal_and_an_addition(
        schema! { nullable "a": INTEGER },
        schema! { nullable "A": INTEGER },
        expect(&[("A", "A")], &["a"], vec![], false),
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
                    "a",
                    vec![NullabilityLoosened, type_changed(&[], DataType::INTEGER, DataType::LONG)],
                ),
                ("b", "b", vec![NullabilityTightened]),
            ],
            true,
        ),
    )]
    #[case::nested_struct_is_compared_field_by_field(
        schema! { nullable "s": { nullable "x": INTEGER, nullable "y": INTEGER } },
        schema! { nullable "s": { nullable "x": LONG, nullable "z": INTEGER } },
        expect(
            &[("s.z", "s.z")],
            &["s.y"],
            vec![("s.x", "s.x", vec![type_changed(&[], DataType::INTEGER, DataType::LONG)])],
            true,
        ),
    )]
    #[case::array_and_map_positions(
        schema! {
            (StructField::nullable("list", array(schema! { nullable "x": INTEGER }, true))),
            (StructField::nullable(
                "map",
                map(schema! { nullable "k": INTEGER }, schema! { nullable "v": INTEGER }, true),
            )),
        },
        schema! {
            (StructField::nullable(
                "list",
                array(schema! { nullable "x": INTEGER, nullable "y": INTEGER }, true),
            )),
            (StructField::nullable(
                "map",
                map(schema! { nullable "k": LONG }, schema! { nullable "w": INTEGER }, true),
            )),
        },
        expect(
            &[("list.element.y", "list.element.y"), ("map.value.w", "map.value.w")],
            &["map.value.v"],
            vec![(
                "map.key.k",
                "map.key.k",
                vec![type_changed(&[], DataType::INTEGER, DataType::LONG)],
            )],
            true,
        ),
    )]
    #[case::field_moved_to_another_struct_is_removed_and_added(
        schema! {
            nullable "s": { nullable "x": INTEGER },
            nullable "t": { nullable "y": INTEGER },
        },
        schema! {
            nullable "s": {},
            nullable "t": { nullable "y": INTEGER, nullable "x": INTEGER },
        },
        expect(&[("t.x", "t.x")], &["s.x"], vec![], false),
    )]
    fn test_changes_without_column_mapping(
        #[case] before: StructType,
        #[case] after: StructType,
        #[case] expected: Expected,
    ) {
        // GIVEN: two schemas without column mapping
        // WHEN: the schemas are compared, pairing fields by name
        let diff = SchemaDiff::try_new(
            &before,
            ColumnMappingMode::None,
            &after,
            ColumnMappingMode::None,
        )
        .unwrap();

        // THEN: a rename is a removal and an addition, and the other changes are as with column
        // mapping
        assert_diff(&diff, &expected);
    }

    #[test]
    fn test_stale_annotations_without_column_mapping_are_accepted() {
        // GIVEN: two schemas without column mapping whose fields carry stale annotations that
        // would be a duplicate field ID and physical name with column mapping
        let before =
            schema! { (field("a", DataType::INTEGER, 1)), (field("b", DataType::INTEGER, 1)) };
        let after =
            schema! { (field("a", DataType::INTEGER, 1)), (field("c", DataType::INTEGER, 1)) };

        // WHEN: the schemas are compared without column mapping
        let diff = SchemaDiff::try_new(
            &before,
            ColumnMappingMode::None,
            &after,
            ColumnMappingMode::None,
        )
        .unwrap();

        // THEN: the fields are paired by name, and the annotations are not checked
        assert_diff(&diff, &expect(&[("c", "c")], &["b"], vec![], false));
    }

    #[rstest]
    #[case::name_to_none(ColumnMappingMode::Name, ColumnMappingMode::None)]
    #[case::id_to_none(ColumnMappingMode::Id, ColumnMappingMode::None)]
    fn test_replacing_every_field_is_breaking_only_for_a_required_field_after(
        #[case] before_mode: ColumnMappingMode,
        #[case] after_mode: ColumnMappingMode,
        #[values(true, false)] after_nullable: bool,
    ) {
        // GIVEN: a required field before, and the same field, required or not, after a change of
        // the mode that replaces every field
        let before = schema! { (create_field_with_id("a", DataType::INTEGER, false, 1)) };
        let after = schema! { (create_field_with_id("a", DataType::INTEGER, after_nullable, 1)) };

        // WHEN: the schemas are compared
        let diff = SchemaDiff::try_new(&before, before_mode, &after, after_mode).unwrap();

        // THEN: only the added field decides whether the diff is breaking
        assert_diff(
            &diff,
            &expect(&[("a", "a")], &["a"], vec![], !after_nullable),
        );
    }
}
