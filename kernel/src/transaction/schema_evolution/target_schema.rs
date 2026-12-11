//! Changes the schema of a table to a target schema that the caller supplies.
//!
//! Kernel matches the fields of the two schemas by column mapping ID, so the table must
//! use column mapping. [`SchemaDiff`] finds the changes and [`validate_schema_diff`] checks
//! them. A field that stays must keep its metadata.

use std::collections::HashMap;
use std::sync::Arc;

use super::build_evolved_table_config;
use crate::schema::diff::{FieldChangeType, FieldUpdate, SchemaDiff};
use crate::schema::validation::validate_schema;
use crate::schema::{DataType, StructField, StructType};
use crate::table_configuration::TableConfiguration;
use crate::table_features::{ColumnMappingMode, Operation, TableFeature};
use crate::utils::require;
use crate::{KernelError, KernelResult, Result};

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
    let current = table_config.logical_schema();
    let diff = SchemaDiff::new(&current, target)
        .map_err(|e| KernelError::schema(format!("Invalid target schema: {e}")))?;
    validate_schema_diff(&diff)?;
    validate_unchanged_metadata(&current, target)?;

    let evolved_schema = Arc::new(target.clone());
    validate_schema(
        &evolved_schema,
        column_mapping_mode,
        table_config.is_feature_enabled(&TableFeature::ChangeDataFeed),
    )?;
    let evolved = build_evolved_table_config(table_config, evolved_schema, None)?;
    evolved.ensure_operation_supported(Operation::Write)?;
    Ok(evolved)
}

// === Validation ===

/// Validates each change in `diff` and stops at the first error.
///
/// Updated fields come first, because a field that moves into an added struct also has an
/// added ancestor, and the caller must get the error about the move.
fn validate_schema_diff(diff: &SchemaDiff) -> KernelResult<()> {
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
    if let Some(added) = added.first() {
        return Err(KernelError::unsupported(format!(
            "Cannot add column '{}': adding columns is not supported",
            added.path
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
    use crate::schema::{ColumnMetadataKey, MetadataValue};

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
