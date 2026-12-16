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

use std::collections::HashMap;
use std::sync::Arc;

use super::build_evolved_table_config;
use crate::schema::diff::{FieldChangeKind, SchemaDiff, UpdatedField};
use crate::schema::validation::validate_schema;
use crate::schema::{SchemaRef, StructField, StructType};
use crate::table_configuration::TableConfiguration;
use crate::table_features::{ColumnMappingMode, Operation, TableFeature};
use crate::transforms::{SchemaTransform, transform_output_type};
use crate::utils::require;
use crate::{KernelError, KernelResult, Result};

/// Changes the schema of `table_config` to `target` and returns the new table configuration.
pub(crate) fn evolve_to_target_schema(
    table_config: &TableConfiguration,
    target: &StructType,
) -> Result<TableConfiguration> {
    let context = EvolutionContext::try_new(table_config)?;
    let evolved_schema = evolve_schema(&table_config.logical_schema(), target, &context)?;
    let evolved = build_evolved_table_config(table_config, evolved_schema, None)?;
    evolved.ensure_operation_supported(Operation::Write)?;
    Ok(evolved)
}

/// The facts about a table that decide which schema changes are valid.
struct EvolutionContext {
    column_mapping_mode: ColumnMappingMode,
    change_data_feed_enabled: bool,
}

impl EvolutionContext {
    fn try_new(table_config: &TableConfiguration) -> Result<Self> {
        let column_mapping_mode = table_config.column_mapping_mode();
        require!(
            column_mapping_mode != ColumnMappingMode::None,
            KernelError::unsupported(
                "Replacing the table schema requires column mapping to be enabled",
            )
            .into()
        );
        Ok(Self {
            column_mapping_mode,
            change_data_feed_enabled: table_config
                .is_feature_enabled(&TableFeature::ChangeDataFeed),
        })
    }
}

/// Validates the change from `current` to `target` and returns the new schema.
fn evolve_schema(
    current: &StructType,
    target: &StructType,
    context: &EvolutionContext,
) -> Result<SchemaRef> {
    let diff = SchemaDiff::try_new(current, target)
        .map_err(|e| KernelError::schema(format!("Invalid target schema: {e}")))?;
    validate_schema_diff(&diff)?;
    validate_unchanged_metadata(current, target)?;

    let evolved_schema = Arc::new(target.clone());
    validate_schema(
        &evolved_schema,
        context.column_mapping_mode,
        context.change_data_feed_enabled,
    )?;
    Ok(evolved_schema)
}

// === Validation ===

/// Validates each change in `diff` and stops at the first error.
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

fn validate_updated_field(update: &UpdatedField) -> KernelResult<()> {
    let path = &update.path;
    for change in &update.changes {
        match change {
            FieldChangeKind::ParentChanged => {
                return Err(KernelError::schema(format!(
                    "Cannot move column '{path}' to a different parent field"
                )));
            }
            FieldChangeKind::Renamed => {
                return Err(KernelError::unsupported(format!(
                    "Cannot rename column '{path}' to '{}': renaming columns is not supported",
                    update.after.name()
                )));
            }
            FieldChangeKind::NullabilityTightened => {
                return Err(KernelError::schema(format!(
                    "Cannot change column '{path}' from nullable to non-nullable"
                )));
            }
            FieldChangeKind::ContainerNullabilityTightened => {
                return Err(KernelError::schema(format!(
                    "Cannot make the array elements or map values of column '{path}' \
                     non-nullable"
                )));
            }
            FieldChangeKind::TypeChanged => {
                return Err(KernelError::unsupported(format!(
                    "Cannot change the type of column '{path}': type changes are not supported"
                )));
            }
            // `validate_unchanged_metadata` examines the metadata of all fields that stay,
            // including changes that the diff does not show.
            FieldChangeKind::MetadataChanged
            | FieldChangeKind::NullabilityLoosened
            | FieldChangeKind::ContainerNullabilityLoosened => {}
        }
    }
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

// === Helpers ===

/// Calls `f` for each struct field in `schema`, at all levels. Stops at the first error.
fn try_for_each_schema_field<'s>(
    schema: &'s StructType,
    f: &mut impl FnMut(&'s StructField) -> KernelResult<()>,
) -> KernelResult<()> {
    ForEachField(f).transform_struct(schema)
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
    use super::*;
    use crate::schema::{ColumnMetadataKey, DataType, MetadataValue};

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
