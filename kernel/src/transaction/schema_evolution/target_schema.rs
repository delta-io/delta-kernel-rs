//! Changes the schema of a table to a target schema that the caller supplies.
//!
//! A schema change is valid only if data files written with the old schema still read correctly
//! with the new one. Readers find columns by column mapping ID or physical name, so:
//!
//! - Reorder fields: old files read the same.
//! - Make a field nullable: old files have no nulls, which stays valid.
//! - Add a nullable column: old files read it as null.
//! - Rename a column: old files read through the same ID and physical name.
//! - Drop a column: its data is no longer read.
//! - Widen a type, such as `int` to `long`: old values read as the wider type.
//!
//! Kernel rejects making a field non-nullable or moving it to a different parent, because old
//! files can have nulls or keep the field under its old parent. Not all of the changes above are
//! supported yet. See `with_schema`.
//!
//! Kernel matches the fields of the two schemas by column mapping ID, so the table must
//! use column mapping. [`SchemaDiff`] finds the changes and [`validate_schema_diff`] checks
//! them. A field that stays must keep its metadata.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use super::build_evolved_table_config;
use crate::expressions::ColumnName;
use crate::schema::diff::{FieldChangeKind, SchemaDiff, UnmatchedField, UpdatedField};
use crate::schema::validation::validate_schema;
use crate::schema::{
    ColumnMetadataKey, DataType, EXISTS_DEFAULT, SchemaRef, StructField, StructType,
};
use crate::table_configuration::TableConfiguration;
use crate::table_features::{
    ColumnMappingMode, Operation, TableFeature, find_max_column_id_in_schema,
    physical_to_logical_column_name_and_type, validate_column_mapping_id,
};
use crate::table_properties::{COLUMN_MAPPING_MAX_COLUMN_ID, DATA_SKIPPING_STATS_COLUMNS};
use crate::transforms::{SchemaTransform, transform_output_type};
use crate::utils::require;
use crate::{KernelError, KernelResult, Result};

/// Column annotations that an added field cannot have.
const REJECTED_ON_ADD: &[ColumnMetadataKey] = &[
    ColumnMetadataKey::ColumnMappingNestedIds,
    ColumnMetadataKey::ParquetFieldNestedIds,
    ColumnMetadataKey::GenerationExpression,
    ColumnMetadataKey::CurrentDefault,
    ColumnMetadataKey::IdentityStart,
    ColumnMetadataKey::IdentityStep,
    ColumnMetadataKey::IdentityHighWaterMark,
    ColumnMetadataKey::IdentityAllowExplicitInsert,
    ColumnMetadataKey::InternalColumn,
    ColumnMetadataKey::Invariants,
    ColumnMetadataKey::MetadataSpec,
    ColumnMetadataKey::TypeChanges,
];

/// Changes the schema of `table_config` to `target` and returns the new table configuration.
/// `physical_clustering_columns` are the physical paths of the clustering columns, if the table
/// has any.
pub(crate) fn evolve_to_target_schema(
    table_config: &TableConfiguration,
    target: &StructType,
    physical_clustering_columns: Option<&[ColumnName]>,
) -> Result<TableConfiguration> {
    let current_schema = table_config.logical_schema_ref();
    let context = EvolutionContext::try_new(table_config, physical_clustering_columns)?;
    let (evolved_schema, new_max_column_id) = evolve_schema(current_schema, target, &context)?;
    let stats_columns =
        evolve_stats_columns(current_schema, &evolved_schema, &context.stats_columns);
    let configuration = new_max_column_id
        .map(|id| (COLUMN_MAPPING_MAX_COLUMN_ID, id.to_string()))
        .into_iter()
        .chain(stats_columns.map(|columns| {
            let columns: Vec<_> = columns.iter().map(ColumnName::to_string).collect();
            (DATA_SKIPPING_STATS_COLUMNS, columns.join(","))
        }));
    let evolved = build_evolved_table_config(table_config, evolved_schema, configuration)?;
    evolved.ensure_operation_supported(Operation::Write)?;
    Ok(evolved)
}

/// The facts about a table that decide which schema changes are valid.
struct EvolutionContext<'a> {
    column_mapping_mode: ColumnMappingMode,
    change_data_feed_enabled: bool,
    /// The value of `delta.columnMapping.maxColumnId`.
    stored_max_column_id: i64,
    /// The larger of `stored_max_column_id` and the largest ID in the current schema.
    /// Lowercase names of the partition columns.
    partition_columns: HashSet<String>,
    /// Logical paths of the clustering columns in the current schema.
    clustering_columns: Vec<ColumnName>,
    /// The columns in `delta.dataSkippingStatsColumns`.
    stats_columns: Vec<ColumnName>,
    has_check_constraints: bool,
    current_max_column_id: i64,
    /// The physical names that an added field cannot use: all physical names in the current
    /// schema, at all levels, and the materialized row tracking column names.
    current_physical_names: HashSet<&'a str>,
}

impl<'a> EvolutionContext<'a> {
    fn try_new(
        table_config: &'a TableConfiguration,
        physical_clustering_columns: Option<&[ColumnName]>,
    ) -> Result<Self> {
        let current_schema = table_config.logical_schema_ref();
        let column_mapping_mode = table_config.column_mapping_mode();
        require!(
            column_mapping_mode != ColumnMappingMode::None,
            KernelError::unsupported(
                "Replacing the table schema requires column mapping to be enabled",
            )
            .into()
        );
        let properties = table_config.table_properties();
        let stored_max_column_id = properties
            .get(&crate::table_properties::COLUMN_MAPPING_MAX_COLUMN_ID_PROPERTY)?
            .ok_or_else(|| {
                KernelError::invalid_protocol(
                    "Column mapping is enabled but delta.columnMapping.maxColumnId is not set \
                     in table properties",
                )
            })?;
        validate_column_mapping_id(stored_max_column_id).map_err(|e| {
            KernelError::invalid_protocol(format!(
                "Table property `delta.columnMapping.maxColumnId`: {e}"
            ))
        })?;
        // A writer that does not obey the protocol can leave the property lower than an ID in
        // the schema. Use the larger value.
        let current_max_column_id =
            stored_max_column_id.max(find_max_column_id_in_schema(current_schema).unwrap_or(0));
        let clustering_columns = physical_clustering_columns
            .unwrap_or_default()
            .iter()
            .map(|physical| {
                physical_to_logical_column_name_and_type(
                    current_schema,
                    physical,
                    column_mapping_mode,
                )
                .map(|(logical, _)| logical)
            })
            .collect::<KernelResult<_>>()?;
        let mut current_physical_names = HashSet::new();
        try_for_each_schema_field(current_schema, &mut |field| {
            current_physical_names.insert(field.physical_name(column_mapping_mode));
            Ok(())
        })?;
        // Row tracking writes these columns to data files, so a data column cannot use them.
        current_physical_names.extend(
            [
                table_config
                    .metadata()
                    .configuration()
                    .get(crate::table_properties::MATERIALIZED_ROW_ID_COLUMN_NAME),
                table_config
                    .metadata()
                    .configuration()
                    .get(crate::table_properties::MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME),
            ]
            .into_iter()
            .flatten()
            .map(String::as_str),
        );
        Ok(Self {
            column_mapping_mode,
            change_data_feed_enabled: table_config
                .is_feature_enabled(&TableFeature::ChangeDataFeed)?,
            stored_max_column_id,
            partition_columns: table_config
                .logical_partition_columns()
                .iter()
                .map(|name| name.to_lowercase())
                .collect(),
            clustering_columns,
            stats_columns: table_config
                .table_properties()
                .get(&crate::table_properties::DATA_SKIPPING_STATS_COLUMNS_PROPERTY)?
                .unwrap_or_default(),
            has_check_constraints: table_config.has_check_constraints(),
            current_max_column_id,
            current_physical_names,
        })
    }

    fn is_partition_column(&self, path: &ColumnName) -> bool {
        match path.path() {
            [name] => self.partition_columns.contains(&name.to_lowercase()),
            _ => false,
        }
    }

    /// Returns `true` if `path` is a clustering column or contains one.
    fn contains_clustering_column(&self, path: &ColumnName) -> bool {
        self.clustering_columns
            .iter()
            .any(|column| path.is_prefix_of_ignoring_case(column))
    }
}

/// Validates the change from `current_schema` to `target`. Returns the new schema, and the new
/// `maxColumnId` if it changes.
fn evolve_schema(
    current_schema: &StructType,
    target: &StructType,
    context: &EvolutionContext<'_>,
) -> Result<(SchemaRef, Option<i64>)> {
    try_for_each_schema_field(target, &mut |field| {
        require!(
            !field.is_metadata_column(),
            KernelError::schema(format!(
                "Cannot add metadata column '{}': a table schema cannot have metadata columns",
                field.name()
            ))
        );
        Ok(())
    })?;
    let diff = SchemaDiff::try_new(current_schema, target)
        .map_err(|e| KernelError::schema(format!("Invalid target schema: {e}")))?;
    validate_schema_diff(context, &diff)?;
    validate_unchanged_metadata(current_schema, target)?;

    let evolved_schema = Arc::new(target.clone());
    validate_schema(
        &evolved_schema,
        context.column_mapping_mode,
        context.change_data_feed_enabled,
    )?;
    let new_max_column_id = find_max_column_id_in_schema(&evolved_schema)
        .unwrap_or(0)
        .max(context.current_max_column_id);
    Ok((
        evolved_schema,
        (new_max_column_id != context.stored_max_column_id).then_some(new_max_column_id),
    ))
}

// === Validation ===

/// Validates each change in `diff` and stops at the first error.
fn validate_schema_diff(context: &EvolutionContext<'_>, diff: &SchemaDiff) -> KernelResult<()> {
    // The diff lists have no fixed order. Sort them so that the same target gives the same error.
    let mut updated: Vec<_> = diff.updated_fields.iter().collect();
    updated.sort_by(|a, b| a.path.cmp(&b.path));
    let mut removed: Vec<_> = diff.removed_fields.iter().collect();
    removed.sort_by(|a, b| a.path.cmp(&b.path));
    let mut added: Vec<_> = diff.added_fields.iter().collect();
    added.sort_by(|a, b| a.path.cmp(&b.path));

    for update in updated {
        validate_updated_field(context, update)?;
    }
    for removed in removed {
        validate_removed_field(context, removed)?;
    }
    for added in added {
        validate_added_field(context, added)?;
    }
    Ok(())
}

/// Validates an added field and its subtree.
fn validate_added_field(
    context: &EvolutionContext<'_>,
    added: &UnmatchedField,
) -> KernelResult<()> {
    let path = &added.path;
    require!(
        added.field.is_nullable(),
        KernelError::schema(format!(
            "Cannot add non-nullable column '{path}'. Added columns must be nullable because \
             existing data files do not contain this column."
        ))
    );
    try_for_each_field(&added.field, &mut |field| {
        // Name the added field by its path, and a field nested in it by name and path.
        let column = if std::ptr::eq(field, &added.field) {
            format!("'{path}'")
        } else {
            format!("'{}' under '{path}'", field.name())
        };
        validate_added_field_annotations(context, &column, field)
    })
}

fn validate_added_field_annotations(
    context: &EvolutionContext<'_>,
    column: &str,
    field: &StructField,
) -> KernelResult<()> {
    let id = field.required_column_mapping_id()?;
    validate_column_mapping_id(id)
        .map_err(|e| KernelError::schema(format!("Cannot add column {column}: {e}")))?;
    require!(
        id > context.current_max_column_id,
        KernelError::schema(format!(
            "Cannot add column {column}: ID {id} must be greater than the \
             table's current maximum column ID {}",
            context.current_max_column_id
        ))
    );
    require!(
        field.has_physical_name_annotation(),
        KernelError::schema(format!(
            "Cannot add column {column}: a column mapping physical name is required"
        ))
    );
    let physical = field.physical_name(context.column_mapping_mode);
    require!(
        !physical.is_empty() && !context.current_physical_names.contains(physical),
        KernelError::schema(format!(
            "Cannot add column {column}: physical name '{physical}' is empty or \
             already used by the table"
        ))
    );
    if let Some(key) = rejected_on_add_keys().find(|key| field.metadata().contains_key(*key)) {
        return Err(KernelError::schema(format!(
            "Cannot add column {column}: metadata annotation '{key}' is not \
             supported on added columns"
        )));
    }
    Ok(())
}

fn validate_removed_field(
    context: &EvolutionContext<'_>,
    removed: &UnmatchedField,
) -> KernelResult<()> {
    let path = &removed.path;
    require!(
        !context.is_partition_column(path),
        KernelError::schema(format!("Cannot drop partition column '{path}'"))
    );
    require!(
        !context.contains_clustering_column(path),
        KernelError::schema(format!(
            "Cannot drop column '{path}': it is or contains a clustering column"
        ))
    );
    require!(
        !context.has_check_constraints,
        KernelError::unsupported(format!(
            "Cannot drop column '{path}': dropping columns is not supported on tables with \
             CHECK constraints"
        ))
    );
    Ok(())
}

fn validate_updated_field(
    context: &EvolutionContext<'_>,
    update: &UpdatedField,
) -> KernelResult<()> {
    let path = &update.path;
    for change in &update.changes {
        match change {
            FieldChangeKind::ParentChanged => {
                return Err(KernelError::schema(format!(
                    "Cannot move column '{path}' to a different parent field"
                )));
            }
            FieldChangeKind::Renamed => validate_rename(context, update)?,
            FieldChangeKind::NullabilityTightened => {
                return Err(KernelError::schema(format!(
                    "Cannot change column '{path}' from nullable to non-nullable"
                )));
            }
            FieldChangeKind::ContainerNullabilityTightened { .. } => {
                return Err(KernelError::schema(format!(
                    "Cannot make the array elements or map values of column '{path}' \
                     non-nullable"
                )));
            }
            FieldChangeKind::TypeChanged { .. } => {
                return Err(KernelError::unsupported(format!(
                    "Cannot change the type of column '{path}': type changes are not supported"
                )));
            }
            // `validate_unchanged_metadata` examines the metadata of all fields that stay,
            // including changes that the diff does not show.
            FieldChangeKind::MetadataChanged
            | FieldChangeKind::NullabilityLoosened
            | FieldChangeKind::ContainerNullabilityLoosened { .. } => {}
        }
    }
    Ok(())
}

fn validate_rename(context: &EvolutionContext<'_>, update: &UpdatedField) -> KernelResult<()> {
    let before_path = &update.before_path;
    let after = update.after.name();
    require!(
        !context.is_partition_column(before_path),
        KernelError::schema(format!(
            "Cannot rename partition column '{before_path}' to '{after}'"
        ))
    );
    require!(
        !context.has_check_constraints,
        KernelError::unsupported(format!(
            "Cannot rename column '{before_path}' to '{after}': renaming columns is not \
             supported on tables with CHECK constraints"
        ))
    );
    // The collation paths start with the field name, and the metadata of the field cannot
    // change, so a rename would leave the paths stale.
    require!(
        update
            .before
            .get_config_value(&ColumnMetadataKey::Collations)
            .is_none(),
        KernelError::unsupported(format!(
            "Cannot rename column '{before_path}' to '{after}': renaming columns with collations \
             is not supported"
        ))
    );
    Ok(())
}

/// Rejects a change to the metadata of a field that stays. The diff does not report all
/// metadata changes, for example changes to nested IDs, so this examines every field.
fn validate_unchanged_metadata(current: &StructType, target: &StructType) -> KernelResult<()> {
    let mut current_by_id = HashMap::new();
    try_for_each_schema_field(current, &mut |field| {
        current_by_id.insert(field.required_column_mapping_id()?, field);
        Ok(())
    })?;
    try_for_each_schema_field(target, &mut |field| {
        let Some(current) = current_by_id.get(&field.required_column_mapping_id()?) else {
            return Ok(());
        };
        require!(
            field.metadata() == current.metadata(),
            KernelError::schema(format!(
                "Cannot change the metadata of column '{}': a column that stays must keep its \
                 metadata",
                field.name()
            ))
        );
        Ok(())
    })
}

/// Returns the `delta.dataSkippingStatsColumns` list for `evolved`, or `None` if it does not
/// change. A column keeps its place in the list under its new name, and a dropped column leaves
/// the list. The columns are matched by column mapping ID, so this works at any nesting level.
/// An entry that does not resolve in `current` stays as it is.
fn evolve_stats_columns(
    current: &StructType,
    evolved: &StructType,
    stats_columns: &[ColumnName],
) -> Option<Vec<ColumnName>> {
    let mut changed = false;
    let mut evolved_columns = Vec::with_capacity(stats_columns.len());
    for column in stats_columns {
        match evolve_column_path(current, evolved, column) {
            PathChange::Unchanged | PathChange::NotFound => evolved_columns.push(column.clone()),
            PathChange::Renamed(renamed) => {
                changed = true;
                evolved_columns.push(renamed);
            }
            PathChange::Dropped => changed = true,
        }
    }
    changed.then_some(evolved_columns)
}

/// What happens to a column path of the current schema in the evolved schema.
enum PathChange {
    /// Every field on the path stays and keeps its name.
    Unchanged,
    /// Every field on the path stays, and at least one has a new name. Holds the new path.
    Renamed(ColumnName),
    /// A field on the path is dropped.
    Dropped,
    /// The path does not resolve in the current schema: no field has a name on the path, or an
    /// intermediate field is not a struct.
    NotFound,
}

/// Finds `path` in `current`, ignoring case, and follows its fields into `evolved` by column
/// mapping ID. The sub-fields of a FILE column have no ID, so they are matched by name.
fn evolve_column_path(current: &StructType, evolved: &StructType, path: &ColumnName) -> PathChange {
    let (mut current_struct, mut evolved_struct) = (current, evolved);
    let mut current_names = Vec::with_capacity(path.path().len());
    let mut evolved_names = Vec::with_capacity(path.path().len());
    for (i, name) in path.path().iter().enumerate() {
        let lowered = name.to_lowercase();
        let Some(current_field) = current_struct
            .fields()
            .find(|f| f.name().to_lowercase() == lowered)
        else {
            return PathChange::NotFound;
        };
        let evolved_field = match current_field.column_mapping_id() {
            Some(id) => evolved_struct
                .fields()
                .find(|f| f.column_mapping_id() == Some(id)),
            None => evolved_struct.field(current_field.name()),
        };
        let Some(evolved_field) = evolved_field else {
            return PathChange::Dropped;
        };
        current_names.push(current_field.name().to_string());
        evolved_names.push(evolved_field.name().to_string());
        if i + 1 < path.path().len() {
            match (current_field.data_type(), evolved_field.data_type()) {
                (
                    DataType::Struct(current_inner) | DataType::File(current_inner),
                    DataType::Struct(evolved_inner) | DataType::File(evolved_inner),
                ) => (current_struct, evolved_struct) = (current_inner, evolved_inner),
                _ => return PathChange::NotFound,
            }
        }
    }
    if current_names == evolved_names {
        PathChange::Unchanged
    } else {
        PathChange::Renamed(ColumnName::new(evolved_names))
    }
}

// === Helpers ===

/// Returns the keys of the annotations that an added field cannot have, in a fixed order.
fn rejected_on_add_keys() -> impl Iterator<Item = &'static str> {
    REJECTED_ON_ADD
        .iter()
        .map(|key| key.as_ref())
        .chain([EXISTS_DEFAULT])
}

/// Calls `f` for each struct field in `schema`, at all levels. Stops at the first error.
fn try_for_each_schema_field<'s>(
    schema: &'s StructType,
    f: &mut impl FnMut(&'s StructField) -> KernelResult<()>,
) -> KernelResult<()> {
    ForEachField(f).transform_struct(schema)
}

/// Calls `f` for `field` and for each struct field in its data type, at all levels. Stops at the
/// first error.
fn try_for_each_field<'s>(
    field: &'s StructField,
    f: &mut impl FnMut(&'s StructField) -> KernelResult<()>,
) -> KernelResult<()> {
    ForEachField(f).transform_struct_field(field)
}

/// Calls a function for each struct field. The sub-fields of a variant or FILE type are fixed by
/// the protocol and have no column mapping annotations, so it does not visit them.
struct ForEachField<F>(F);

impl<'a, F: FnMut(&'a StructField) -> KernelResult<()>> SchemaTransform<'a> for ForEachField<F> {
    transform_output_type!(|'a, T| KernelResult<()>);

    fn transform_struct_field(&mut self, field: &'a StructField) -> KernelResult<()> {
        (self.0)(field)?;
        self.recurse_into_struct_field(field)
    }

    fn transform_variant(&mut self, _: &'a StructType) -> KernelResult<()> {
        Ok(())
    }

    fn transform_file(&mut self, _: &'a StructType) -> KernelResult<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::schema::{DataType, MetadataValue};
    use crate::table_properties::COLUMN_MAPPING_MAX_COLUMN_ID_PROPERTY;
    use crate::unit_test_utils::{MockProtocolBuilder, MockTableConfigurationBuilder};

    fn field_with_id(id: i64, annotations: &[(&str, &str)]) -> StructField {
        StructField::nullable("c", DataType::STRING)
            .add_metadata([
                (
                    ColumnMetadataKey::ColumnMappingId.as_ref(),
                    MetadataValue::Number(id),
                ),
                (
                    ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
                    MetadataValue::String(format!("col-{id}")),
                ),
            ])
            .add_metadata(annotations.iter().copied())
    }

    fn evolution_context(
        stats_columns: &[ColumnName],
        has_check_constraints: bool,
    ) -> EvolutionContext<'_> {
        EvolutionContext {
            column_mapping_mode: ColumnMappingMode::Name,
            change_data_feed_enabled: false,
            stored_max_column_id: 1,
            partition_columns: HashSet::new(),
            clustering_columns: Vec::new(),
            stats_columns: stats_columns.to_vec(),
            has_check_constraints,
            current_max_column_id: 1,
            current_physical_names: HashSet::new(),
        }
    }

    fn column(path: &str) -> ColumnName {
        ColumnName::new(path.split('.'))
    }

    #[rstest]
    #[case::missing(None, Some("is not set"))]
    #[case::invalid(Some("invalid"), Some("Invalid value"))]
    #[case::negative(Some("-1"), Some("nonnegative"))]
    #[case::valid(Some("1"), None)]
    fn schema_replacement_requires_a_valid_max_column_id(
        #[case] raw: Option<&str>,
        #[case] expected_error: Option<&str>,
    ) {
        // GIVEN: a readable mapped schema whose maximum-ID property may be missing or malformed.
        let config = MockTableConfigurationBuilder::new()
            .with_schema(StructType::try_new([field_with_id(1, &[])]).unwrap())
            .with_column_mapping(ColumnMappingMode::Name)
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::ColumnMapping])
                    .build(),
            )
            .with_properties(raw.map(|value| (COLUMN_MAPPING_MAX_COLUMN_ID, value)))
            .build();
        let target = StructType::try_new([
            field_with_id(1, &[]),
            field_with_id(2, &[]).with_name("added"),
        ])
        .unwrap();

        // WHEN: schema replacement needs to advance the maximum column ID.
        let result = evolve_to_target_schema(
            &config, &target, /* physical_clustering_columns */ None,
        );

        // THEN: invalid stored state fails at the consuming operation; valid state advances it.
        if let Some(expected) = expected_error {
            let error = result.unwrap_err().to_string();
            assert!(error.contains(COLUMN_MAPPING_MAX_COLUMN_ID), "{error}");
            assert!(error.contains(expected), "{error}");
        } else {
            let evolved = result.unwrap();
            assert_eq!(
                evolved
                    .table_properties()
                    .get(&COLUMN_MAPPING_MAX_COLUMN_ID_PROPERTY)
                    .unwrap(),
                Some(2)
            );
            assert_eq!(
                config
                    .table_properties()
                    .get(&COLUMN_MAPPING_MAX_COLUMN_ID_PROPERTY)
                    .unwrap(),
                Some(1)
            );
        }
    }

    #[test]
    fn dropping_a_column_on_a_table_with_check_constraints_is_rejected() {
        // GIVEN: a table with CHECK constraints
        let context = evolution_context(&[], true);
        let removed = UnmatchedField {
            field: field_with_id(1, &[]),
            path: column("c"),
        };

        // WHEN: a column is dropped
        let result = validate_removed_field(&context, &removed);

        // THEN: the drop is rejected
        let error = result.unwrap_err().to_string();
        assert!(error.contains("CHECK constraints"), "{error}");
    }

    #[test]
    fn renaming_a_column_on_a_table_with_check_constraints_is_rejected() {
        // GIVEN: a table with CHECK constraints
        let context = evolution_context(&[], true);
        let update = UpdatedField {
            before: field_with_id(1, &[]),
            after: field_with_id(1, &[]).with_name("d"),
            before_path: column("c"),
            path: column("d"),
            changes: vec![FieldChangeKind::Renamed],
        };

        // WHEN: a column is renamed
        let result = validate_rename(&context, &update);

        // THEN: the rename is rejected
        let error = result.unwrap_err().to_string();
        assert!(error.contains("CHECK constraints"), "{error}");
    }

    /// A table with `c` (ID 1), `x` (ID 2), and a struct `s` (ID 3) with a field `a` (ID 4).
    /// `c` and `s` take the given names, or are absent for `None`.
    fn stats_table(c: Option<&str>, s: Option<(&str, &str)>) -> StructType {
        let with_id = |name: &str, id: i64, data_type: DataType| {
            StructField::nullable(name, data_type).add_metadata([
                (
                    ColumnMetadataKey::ColumnMappingId.as_ref(),
                    MetadataValue::Number(id),
                ),
                (
                    ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
                    MetadataValue::String(format!("col-{id}")),
                ),
            ])
        };
        let c = c.map(|name| with_id(name, 1, DataType::STRING));
        let s = s.map(|(parent, child)| {
            let inner = StructType::try_new([with_id(child, 4, DataType::STRING)]).unwrap();
            with_id(parent, 3, inner.into())
        });
        let x = Some(with_id("x", 2, DataType::STRING));
        StructType::try_new([c, x, s].into_iter().flatten()).unwrap()
    }

    #[rstest]
    #[case::unchanged(&["c", "s.a"], stats_table(Some("c"), Some(("s", "a"))), None)]
    #[case::unchanged_keeps_the_stored_case(
        &["C", "S.A"],
        stats_table(Some("c"), Some(("s", "a"))),
        None
    )]
    #[case::rename(&["c", "x"], stats_table(Some("d"), Some(("s", "a"))), Some(&["d", "x"][..]))]
    #[case::rename_parent(&["s.a"], stats_table(Some("c"), Some(("t", "a"))), Some(&["t.a"][..]))]
    #[case::rename_child(&["s.a"], stats_table(Some("c"), Some(("s", "b"))), Some(&["s.b"][..]))]
    #[case::rename_struct_entry(&["s"], stats_table(Some("c"), Some(("t", "a"))), Some(&["t"][..]))]
    #[case::rename_matches_any_case(
        &["S.A"],
        stats_table(Some("c"), Some(("t", "a"))),
        Some(&["t.a"][..])
    )]
    #[case::drop(&["c", "x"], stats_table(None, Some(("s", "a"))), Some(&["x"][..]))]
    #[case::drop_parent(&["s.a", "x"], stats_table(Some("c"), None), Some(&["x"][..]))]
    #[case::drop_every_stats_column(&["c"], stats_table(None, Some(("s", "a"))), Some(&[][..]))]
    #[case::path_through_a_non_struct_stays(
        &["c.z"],
        stats_table(Some("d"), Some(("s", "a"))),
        None
    )]
    #[case::unresolved_entry_stays(
        &["missing", "c"],
        stats_table(Some("d"), Some(("s", "a"))),
        Some(&["missing", "d"][..])
    )]
    fn stats_columns_follow_drops_and_renames(
        #[case] stats_columns: &[&str],
        #[case] evolved: StructType,
        #[case] expected: Option<&[&str]>,
    ) {
        // GIVEN: a table whose `delta.dataSkippingStatsColumns` names `stats_columns`
        let current = stats_table(Some("c"), Some(("s", "a")));
        let stats_columns: Vec<_> = stats_columns.iter().map(|c| column(c)).collect();

        // WHEN: the schema changes to `evolved`
        let result = evolve_stats_columns(&current, &evolved, &stats_columns);

        // THEN: the list follows the columns by ID
        let expected = expected.map(|columns| columns.iter().map(|c| column(c)).collect());
        assert_eq!(result, expected);
    }

    #[test]
    fn changing_metadata_that_the_diff_ignores_is_rejected() {
        // GIVEN: a target that adds nested IDs to a column. The diff ignores column mapping keys.
        let current = StructType::try_new([field_with_id(1, &[])]).unwrap();
        let target = StructType::try_new([field_with_id(1, &[]).add_metadata([(
            ColumnMetadataKey::ColumnMappingNestedIds.as_ref(),
            MetadataValue::Other(serde_json::json!({ "col-1.element": 2 })),
        )])])
        .unwrap();

        // WHEN: the metadata of the fields that stay is checked
        let result = validate_unchanged_metadata(&current, &target);

        // THEN: the change is rejected
        let error = result.unwrap_err();
        assert!(
            matches!(
                error.without_backtrace(),
                KernelError::Schema(m) if m.contains("Cannot change the metadata")
            ),
            "{error}"
        );
    }
}
