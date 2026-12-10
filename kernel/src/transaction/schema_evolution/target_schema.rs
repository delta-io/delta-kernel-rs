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
use crate::schema::{ColumnMetadataKey, EXISTS_DEFAULT, SchemaRef, StructField, StructType};
use crate::table_configuration::TableConfiguration;
use crate::table_features::{
    ColumnMappingMode, Operation, TableFeature, find_max_column_id_in_schema,
    physical_to_logical_column_name_and_type, validate_column_mapping_id,
};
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
    let evolved = build_evolved_table_config(table_config, evolved_schema, new_max_column_id)?;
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
    stats_columns: &'a [ColumnName],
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
        let stored_max_column_id = properties.column_mapping_max_column_id.ok_or_else(|| {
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
                &properties.materialized_row_id_column_name,
                &properties.materialized_row_commit_version_column_name,
            ]
            .into_iter()
            .flatten()
            .map(String::as_str),
        );
        Ok(Self {
            column_mapping_mode,
            change_data_feed_enabled: table_config
                .is_feature_enabled(&TableFeature::ChangeDataFeed),
            stored_max_column_id,
            partition_columns: table_config
                .logical_partition_columns()
                .iter()
                .map(|name| name.to_lowercase())
                .collect(),
            clustering_columns,
            stats_columns: table_config
                .table_properties()
                .data_skipping_stats_columns
                .as_deref()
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
            .any(|column| is_prefix_ignoring_case(path, column))
    }

    /// Returns `true` if `path` is in `delta.dataSkippingStatsColumns` or contains a column that
    /// is in it.
    fn contains_stats_column(&self, path: &ColumnName) -> bool {
        self.stats_columns
            .iter()
            .any(|column| is_prefix_ignoring_case(path, column))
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
        !context.contains_stats_column(path),
        KernelError::schema(format!(
            "Cannot drop column '{path}': it is or contains a column named by \
             delta.dataSkippingStatsColumns"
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
        !context.contains_stats_column(before_path),
        KernelError::schema(format!(
            "Cannot rename column '{before_path}' to '{after}': it is or contains a column named \
             by delta.dataSkippingStatsColumns"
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

/// Returns `true` if `prefix` is equal to `path` or is an ancestor of `path`. The comparison
/// ignores case.
fn is_prefix_ignoring_case(prefix: &ColumnName, path: &ColumnName) -> bool {
    prefix.path().len() <= path.path().len()
        && prefix
            .path()
            .iter()
            .zip(path.path())
            .all(|(a, b)| a.eq_ignore_ascii_case(b))
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::schema::{DataType, MetadataValue};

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
            stats_columns,
            has_check_constraints,
            current_max_column_id: 1,
            current_physical_names: HashSet::new(),
        }
    }

    fn column(path: &str) -> ColumnName {
        ColumnName::new(path.split('.'))
    }

    #[rstest]
    #[case::stats_column(&["c"], false, "c", "delta.dataSkippingStatsColumns")]
    #[case::struct_with_a_stats_column(&["S.A"], false, "s", "delta.dataSkippingStatsColumns")]
    #[case::check_constraints(&[], true, "c", "CHECK constraints")]
    fn dropping_a_protected_column_is_rejected(
        #[case] stats_columns: &[&str],
        #[case] has_check_constraints: bool,
        #[case] path: &str,
        #[case] error_contains: &str,
    ) {
        // GIVEN: a table with these stats columns and CHECK constraints
        let stats_columns: Vec<_> = stats_columns.iter().map(|c| column(c)).collect();
        let context = evolution_context(&stats_columns, has_check_constraints);
        let removed = UnmatchedField {
            field: field_with_id(1, &[]),
            path: column(path),
        };

        // WHEN: the column is dropped
        let result = validate_removed_field(&context, &removed);

        // THEN: the drop is rejected
        let error = result.unwrap_err().to_string();
        assert!(error.contains(error_contains), "{error}");
    }

    #[rstest]
    #[case::stats_column(&["c"], false, "c", "d", "delta.dataSkippingStatsColumns")]
    #[case::struct_with_a_stats_column(&["S.A"], false, "s", "t", "delta.dataSkippingStatsColumns")]
    #[case::nested_stats_column(&["s.a"], false, "s.a", "s.b", "delta.dataSkippingStatsColumns")]
    #[case::renamed_parent_and_child(&["s.a"], false, "s.a", "t.b", "delta.dataSkippingStatsColumns")]
    #[case::check_constraints(&[], true, "c", "d", "CHECK constraints")]
    fn renaming_a_protected_column_is_rejected(
        #[case] stats_columns: &[&str],
        #[case] has_check_constraints: bool,
        #[case] before: &str,
        #[case] after: &str,
        #[case] error_contains: &str,
    ) {
        // GIVEN: a table with these stats columns and CHECK constraints
        let stats_columns: Vec<_> = stats_columns.iter().map(|c| column(c)).collect();
        let context = evolution_context(&stats_columns, has_check_constraints);
        let (before, after) = (column(before), column(after));
        let update = UpdatedField {
            before: field_with_id(1, &[]).with_name(before.path().last().unwrap()),
            after: field_with_id(1, &[]).with_name(after.path().last().unwrap()),
            before_path: before,
            path: after,
            changes: vec![FieldChangeKind::Renamed],
        };

        // WHEN: the column is renamed
        let result = validate_rename(&context, &update);

        // THEN: the rename is rejected
        let error = result.unwrap_err().to_string();
        assert!(error.contains(error_contains), "{error}");
    }

    #[test]
    fn renaming_a_column_with_collations_is_rejected() {
        // GIVEN: a column with collations
        let context = evolution_context(&[], false);
        let collated = field_with_id(1, &[]).add_metadata([(
            ColumnMetadataKey::Collations.as_ref(),
            MetadataValue::Other(serde_json::json!({ "c": "ICU.sv" })),
        )]);
        let update = UpdatedField {
            before: collated.clone(),
            after: collated.with_name("d"),
            before_path: ColumnName::new(["c"]),
            path: ColumnName::new(["d"]),
            changes: vec![FieldChangeKind::Renamed],
        };

        // WHEN: the column is renamed
        let result = validate_rename(&context, &update);

        // THEN: the rename is rejected
        let error = result.unwrap_err();
        assert!(
            matches!(
                error.without_backtrace(),
                KernelError::Unsupported(m) if m.contains("collations")
            ),
            "{error}"
        );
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
