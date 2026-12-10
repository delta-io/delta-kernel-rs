//! Changes the schema of a table to a target schema that the caller supplies.
//!
//! Kernel matches the fields of the two schemas by column mapping ID, so the table must
//! use column mapping. [`SchemaDiff`] finds the changes and [`validate_schema_diff`] checks
//! them. A field that stays must keep its metadata.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use super::build_evolved_table_config;
use crate::expressions::ColumnName;
use crate::schema::diff::{FieldChange, FieldChangeType, FieldUpdate, SchemaDiff};
use crate::schema::validation::validate_schema;
use crate::schema::{ColumnMetadataKey, DataType, StructField, StructType};
use crate::table_configuration::TableConfiguration;
use crate::table_features::{
    ColumnMappingMode, Operation, TableFeature, find_max_column_id_in_schema,
    validate_column_mapping_id,
};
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

/// The Spark existence-default annotation. [`ColumnMetadataKey`] does not include it. Kernel
/// rejects it on an added field.
const EXISTS_DEFAULT: &str = "EXISTS_DEFAULT";

/// Validates the change from the current schema of `table_config` to `target` and returns the
/// table configuration with the new schema.
pub(crate) fn evolve_table_config_to_schema(
    table_config: &TableConfiguration,
    target: &StructType,
) -> Result<TableConfiguration> {
    let column_mapping_mode = table_config.column_mapping_mode();
    require!(
        column_mapping_mode != ColumnMappingMode::None,
        KernelError::unsupported(
            "Replacing the table schema requires column mapping to be enabled",
        )
        .into()
    );
    StructType::ensure_no_metadata_columns(&mut target.fields())?;

    let current = table_config.logical_schema();
    let stored_max_column_id = table_config
        .table_properties()
        .column_mapping_max_column_id
        .ok_or_else(|| {
            KernelError::invalid_protocol(
                "Column mapping is enabled but delta.columnMapping.maxColumnId is not set in \
                 table properties",
            )
        })?;
    validate_column_mapping_id(stored_max_column_id).map_err(|e| {
        KernelError::invalid_protocol(format!(
            "Table property `delta.columnMapping.maxColumnId`: {e}"
        ))
    })?;
    // A writer that does not obey the protocol can leave the property lower than an ID in the
    // schema. Use the larger value.
    let current_max_column_id =
        stored_max_column_id.max(find_max_column_id_in_schema(&current).unwrap_or(0));

    let diff = SchemaDiff::new(&current, target)
        .map_err(|e| KernelError::schema(format!("Invalid target schema: {e}")))?;
    let context = ValidationContext::try_new(table_config, &current, current_max_column_id)?;
    validate_schema_diff(&context, &diff)?;
    validate_unchanged_metadata(&current, target)?;

    let evolved_schema = Arc::new(target.clone());
    validate_schema(
        &evolved_schema,
        column_mapping_mode,
        table_config.is_feature_enabled(&TableFeature::ChangeDataFeed),
    )?;

    let new_max_column_id = find_max_column_id_in_schema(&evolved_schema)
        .unwrap_or(0)
        .max(current_max_column_id);
    let evolved = build_evolved_table_config(
        table_config,
        evolved_schema,
        (new_max_column_id != stored_max_column_id).then_some(new_max_column_id),
    )?;
    evolved.ensure_operation_supported(Operation::Write)?;
    Ok(evolved)
}

// === Validation ===

/// The table state that [`validate_schema_diff`] uses.
struct ValidationContext<'a> {
    column_mapping_mode: ColumnMappingMode,
    current_max_column_id: i64,
    /// All physical names in the current schema, at all levels.
    current_physical_names: HashSet<&'a str>,
}

impl<'a> ValidationContext<'a> {
    fn try_new(
        table_config: &TableConfiguration,
        current: &'a StructType,
        current_max_column_id: i64,
    ) -> KernelResult<Self> {
        let column_mapping_mode = table_config.column_mapping_mode();
        let mut current_physical_names = HashSet::new();
        try_for_each_schema_field(current, &mut |field| {
            current_physical_names.insert(field.physical_name(column_mapping_mode));
            Ok(())
        })?;
        Ok(Self {
            column_mapping_mode,
            current_max_column_id,
            current_physical_names,
        })
    }
}

/// Validates each change in `diff` and stops at the first error.
///
/// Updated fields come first, because a field that moves into an added struct also has an
/// added ancestor, and the caller must get the error about the move.
fn validate_schema_diff(context: &ValidationContext<'_>, diff: &SchemaDiff) -> KernelResult<()> {
    // The diff lists have no fixed order. Sort them so that the same target gives the same error.
    let mut updated: Vec<_> = diff.updated_fields.iter().collect();
    updated.sort_by(|a, b| a.path.cmp(&b.path));
    let mut removed: Vec<_> = diff.removed_fields.iter().collect();
    removed.sort_by(|a, b| a.path.cmp(&b.path));
    let mut added: Vec<_> = diff.added_fields.iter().collect();
    added.sort_by(|a, b| a.path.cmp(&b.path));

    for update in updated {
        validate_updated_field(update)?;
    }
    if let Some(removed) = removed.first() {
        return Err(KernelError::unsupported(format!(
            "Cannot drop column '{}': dropping columns is not supported",
            removed.path
        )));
    }
    for added in added {
        validate_added_field(context, added)?;
    }
    Ok(())
}

/// Validates an added field and its subtree.
fn validate_added_field(context: &ValidationContext<'_>, added: &FieldChange) -> KernelResult<()> {
    let path = &added.path;
    require!(
        added.field.is_nullable(),
        KernelError::schema(format!(
            "Cannot add non-nullable column '{path}'. Added columns must be nullable because \
             existing data files do not contain this column."
        ))
    );
    try_for_each_field(&added.field, &mut |field| {
        validate_added_field_annotations(context, path, field)
    })
}

fn validate_added_field_annotations(
    context: &ValidationContext<'_>,
    path: &ColumnName,
    field: &StructField,
) -> KernelResult<()> {
    let name = field.name();
    let id = column_mapping_id(field)?;
    validate_column_mapping_id(id).map_err(|e| {
        KernelError::schema(format!("Cannot add column '{name}' under '{path}': {e}"))
    })?;
    require!(
        id > context.current_max_column_id,
        KernelError::schema(format!(
            "Cannot add column '{name}' under '{path}': ID {id} must be greater than the \
             table's current maximum column ID {}",
            context.current_max_column_id
        ))
    );
    require!(
        field.has_physical_name_annotation(),
        KernelError::schema(format!(
            "Cannot add column '{name}' under '{path}': a column mapping physical name is required"
        ))
    );
    let physical = field.physical_name(context.column_mapping_mode);
    require!(
        !physical.is_empty() && !context.current_physical_names.contains(physical),
        KernelError::schema(format!(
            "Cannot add column '{name}' under '{path}': physical name '{physical}' is empty or \
             already used by the table schema"
        ))
    );
    if let Some(key) = rejected_on_add_keys().find(|key| field.metadata().contains_key(*key)) {
        return Err(KernelError::schema(format!(
            "Cannot add column '{name}' under '{path}': metadata annotation '{key}' is not \
             supported on added columns"
        )));
    }
    Ok(())
}

fn validate_updated_field(update: &FieldUpdate) -> KernelResult<()> {
    let path = &update.path;
    for change in &update.change_types {
        match change {
            FieldChangeType::ParentChanged => {
                return Err(KernelError::schema(format!(
                    "Cannot move column '{path}' to a different parent field"
                )));
            }
            FieldChangeType::Renamed => {
                return Err(KernelError::unsupported(format!(
                    "Cannot rename column '{path}' to '{}': renaming columns is not supported",
                    update.after.name()
                )));
            }
            FieldChangeType::NullabilityTightened => {
                return Err(KernelError::schema(format!(
                    "Cannot change column '{path}' from nullable to non-nullable"
                )));
            }
            FieldChangeType::ContainerNullabilityTightened => {
                return Err(KernelError::schema(format!(
                    "Cannot make the array elements or map values of column '{path}' \
                     non-nullable"
                )));
            }
            FieldChangeType::TypeChanged => {
                return Err(KernelError::unsupported(format!(
                    "Cannot change the type of column '{path}': type changes are not supported"
                )));
            }
            // `validate_unchanged_metadata` examines the metadata of all fields that stay,
            // including changes that the diff does not show.
            FieldChangeType::MetadataChanged
            | FieldChangeType::NullabilityLoosened
            | FieldChangeType::ContainerNullabilityLoosened => {}
        }
    }
    Ok(())
}

/// Rejects a change to the metadata of a field that stays. The diff does not report all
/// metadata changes, for example changes to nested IDs, so this examines every field.
fn validate_unchanged_metadata(current: &StructType, target: &StructType) -> KernelResult<()> {
    let mut current_by_id = HashMap::new();
    try_for_each_schema_field(current, &mut |field| {
        current_by_id.insert(column_mapping_id(field)?, field);
        Ok(())
    })?;
    try_for_each_schema_field(target, &mut |field| {
        let Some(current) = current_by_id.get(&column_mapping_id(field)?) else {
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

// === Helpers ===

/// Returns `true` if an added field cannot have the annotation `key`.
/// Returns the keys of the annotations that an added field cannot have, in a fixed order.
fn rejected_on_add_keys() -> impl Iterator<Item = &'static str> {
    REJECTED_ON_ADD
        .iter()
        .map(|key| key.as_ref())
        .chain([EXISTS_DEFAULT])
}

/// Returns the column mapping ID of `field`. [`SchemaDiff::new`] makes sure that each field has
/// an ID, so an error here is an internal error.
fn column_mapping_id(field: &StructField) -> KernelResult<i64> {
    field.column_mapping_id().ok_or_else(|| {
        KernelError::internal_error(format!("Field '{}' has no column mapping ID", field.name()))
    })
}

/// Calls `f` for each struct field in `schema`, at all levels. Stops at the first error.
fn try_for_each_schema_field<'s>(
    schema: &'s StructType,
    f: &mut impl FnMut(&'s StructField) -> KernelResult<()>,
) -> KernelResult<()> {
    schema
        .fields()
        .try_for_each(|field| try_for_each_field(field, f))
}

/// Calls `f` for `field` and for each struct field in its data type, at all levels. Stops at the
/// first error.
fn try_for_each_field<'s>(
    field: &'s StructField,
    f: &mut impl FnMut(&'s StructField) -> KernelResult<()>,
) -> KernelResult<()> {
    fn visit_type<'s>(
        data_type: &'s DataType,
        f: &mut impl FnMut(&'s StructField) -> KernelResult<()>,
    ) -> KernelResult<()> {
        match data_type {
            DataType::Struct(inner) => try_for_each_schema_field(inner, f),
            DataType::Array(array) => visit_type(array.element_type(), f),
            DataType::Map(map) => {
                visit_type(map.key_type(), f)?;
                visit_type(map.value_type(), f)
            }
            _ => Ok(()),
        }
    }
    f(field)?;
    visit_type(field.data_type(), f)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::MetadataValue;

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
