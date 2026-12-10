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
//! use column mapping. [`SchemaDiff`] finds the changes, [`validate_schema_diff`] checks
//! them, and [`AnnotationReconciler`] keeps the Delta-managed annotations of fields that
//! stay. Before the diff, [`ColumnMappingAssigner`] gives new fields their IDs and physical
//! names.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use super::{build_evolved_table_config, missing_max_column_id};
use crate::expressions::ColumnName;
use crate::schema::collation_utils::rewrite_collation_field_prefix;
use crate::schema::diff::{FieldChangeKind, SchemaDiff, UnmatchedField, UpdatedField};
use crate::schema::validation::validate_schema;
use crate::schema::{
    ColumnMetadataKey, DataType, DecimalType, EXISTS_DEFAULT, ExistingColumnMappingAnnotations,
    MetadataValue, PrimitiveType, SchemaRef, StructField, StructType,
};
use crate::table_configuration::TableConfiguration;
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::table_features::V4_VALIDATOR;
use crate::table_features::{
    ColumnMappingMode, FILE_SUBFIELD_ID_COUNT, IcebergCompatValidationContext, Operation,
    TableFeature, V2_VALIDATOR, V3_VALIDATOR, assign_nested_column_mapping_ids,
    find_max_column_id_in_schema, is_iceberg_allowed_type_change,
    physical_to_logical_column_name_and_type, try_assign_flat_column_mapping_info,
    validate_column_mapping_id, validate_iceberg_compat_if_needed,
};
use crate::table_properties::{COLUMN_MAPPING_MAX_COLUMN_ID, DATA_SKIPPING_STATS_COLUMNS};
use crate::transforms::{SchemaTransform, transform_output_type};
use crate::utils::require;
use crate::{DeltaError, KernelError, KernelResult, Result};

/// Column annotations that Delta manages. A field that stays can omit them or repeat the
/// current values. On a widened field, `delta.typeChanges` can also include the new entries. The ID
/// and physical name are not here, because the diff checks them.
const PROTECTED_ANNOTATIONS: &[ColumnMetadataKey] = &[
    ColumnMetadataKey::ColumnMappingNestedIds,
    ColumnMetadataKey::ParquetFieldId,
    ColumnMetadataKey::ParquetFieldNestedIds,
    ColumnMetadataKey::GenerationExpression,
    ColumnMetadataKey::IdentityStart,
    ColumnMetadataKey::IdentityStep,
    ColumnMetadataKey::IdentityHighWaterMark,
    ColumnMetadataKey::IdentityAllowExplicitInsert,
    ColumnMetadataKey::InternalColumn,
    ColumnMetadataKey::Invariants,
    ColumnMetadataKey::MetadataSpec,
    ColumnMetadataKey::TypeChanges,
    ColumnMetadataKey::Collations,
];

/// Column annotations that an added field cannot have.
const REJECTED_ON_ADD: &[ColumnMetadataKey] = &[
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

/// The Spark annotation for `char` and `varchar` types. A change to it changes the column type
/// for Spark, so Kernel protects it on a field that stays.
const CHAR_VARCHAR_TYPE_STRING: &str = "__CHAR_VARCHAR_TYPE_STRING";

/// The Spark annotation for the collations of `char` and `varchar` types. Its paths start with
/// the field name, but Delta does not define its format. So Kernel protects it on a field that
/// stays, and rejects a rename of a field that has it.
const CHAR_VARCHAR_COLLATIONS: &str = "__CHAR_VARCHAR_COLLATIONS";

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
        evolve_stats_columns(current_schema, &evolved_schema, context.stats_columns);
    let configuration = new_max_column_id
        .map(|id| (COLUMN_MAPPING_MAX_COLUMN_ID, id.to_string()))
        .into_iter()
        .chain(stats_columns.map(|columns| {
            let columns: Vec<_> = columns.iter().map(ColumnName::to_string).collect();
            (DATA_SKIPPING_STATS_COLUMNS, columns.join(","))
        }));
    let evolved = build_evolved_table_config(table_config, evolved_schema, configuration)?;
    evolved.ensure_operation_supported(Operation::Write)?;
    // The write checks of the Iceberg compatibility validators must also see the new schema.
    validate_iceberg_compat_if_needed(
        &evolved,
        &V2_VALIDATOR,
        IcebergCompatValidationContext::Write,
    )?;
    validate_iceberg_compat_if_needed(
        &evolved,
        &V3_VALIDATOR,
        IcebergCompatValidationContext::Write,
    )?;
    #[cfg(feature = "adaptive-metadata-in-dev")]
    validate_iceberg_compat_if_needed(
        &evolved,
        &V4_VALIDATOR,
        IcebergCompatValidationContext::Write,
    )?;
    Ok(evolved)
}

// === ID assignment ===

/// Gives a column mapping ID and a physical name to each field that has neither. Fails on a
/// field that has only one of them. If `assign_nested_ids` is `true`, the array and map fields
/// that get their ID here, and those in their subtree, also get nested IDs.
struct ColumnMappingAssigner {
    max_id: i64,
    assign_nested_ids: bool,
}

impl<'a> SchemaTransform<'a> for ColumnMappingAssigner {
    transform_output_type!(|'a, T| KernelResult<Cow<'a, T>>);

    fn transform_struct_field(
        &mut self,
        field: &'a StructField,
    ) -> KernelResult<Cow<'a, StructField>> {
        let ExistingColumnMappingAnnotations { id, physical_name } =
            field.validate_and_extract_existing_column_mapping_annotations()?;
        match (id, physical_name) {
            (Some(_), Some(_)) => self.recurse_into_struct_field(field),
            (None, None) => {
                // The assignment below covers the whole subtree, so first reject a nested field
                // that has only one of the two annotations.
                try_for_each_field(field, &mut |nested| {
                    let ExistingColumnMappingAnnotations { id, physical_name } =
                        nested.validate_and_extract_existing_column_mapping_annotations()?;
                    require!(
                        id.is_some() == physical_name.is_some(),
                        partial_annotation_error(nested)
                    );
                    Ok(())
                })?;
                let assigned = try_assign_flat_column_mapping_info(field, &mut self.max_id)?;
                Ok(Cow::Owned(if self.assign_nested_ids {
                    assign_nested_column_mapping_ids(&assigned, &mut self.max_id)?
                } else {
                    assigned
                }))
            }
            _ => Err(partial_annotation_error(field)),
        }
    }

    fn transform_variant(&mut self, stype: &'a StructType) -> KernelResult<Cow<'a, StructType>> {
        // Variant fields have no column mapping annotations.
        Ok(Cow::Borrowed(stype))
    }

    fn transform_file(&mut self, stype: &'a StructType) -> KernelResult<Cow<'a, StructType>> {
        // The sub-field IDs of a `file` column are already reserved: by the starting `max_id`
        // for a supplied column, and by `try_assign_flat_column_mapping_info` for a new one.
        Ok(Cow::Borrowed(stype))
    }
}

fn partial_annotation_error(field: &StructField) -> KernelError {
    KernelError::schema(format!(
        "Field '{}' must have both a column mapping ID and a physical name, or neither",
        field.name()
    ))
}

/// The facts about a table that decide which schema changes are valid.
struct EvolutionContext<'a> {
    column_mapping_mode: ColumnMappingMode,
    change_data_feed_enabled: bool,
    /// The value of `delta.columnMapping.maxColumnId`.
    stored_max_column_id: i64,
    /// `true` if each array or map field must have nested IDs.
    requires_nested_ids: bool,
    /// Lowercase names of the partition columns.
    partition_columns: HashSet<String>,
    /// Logical paths of the clustering columns in the current schema.
    clustering_columns: Vec<ColumnName>,
    /// The columns in `delta.dataSkippingStatsColumns`.
    stats_columns: &'a [ColumnName],
    has_check_constraints: bool,
    type_widening_enabled: bool,
    widening_rules: WideningRules,
    /// The larger of `stored_max_column_id` and the largest ID in the current schema.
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
            .column_mapping_max_column_id
            .ok_or_else(missing_max_column_id)?;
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
            requires_nested_ids: requires_nested_ids(table_config),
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
            // Only the stable feature: Kernel does not write the `tableVersion` field that
            // `typeWidening-preview` needs.
            type_widening_enabled: table_config.is_feature_enabled(&TableFeature::TypeWidening),
            widening_rules: WideningRules::for_table(table_config),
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
    // Start above every ID in the target, so new IDs can't collide with supplied ones.
    let mut assigner = ColumnMappingAssigner {
        max_id: context
            .current_max_column_id
            .max(find_max_column_id_in_schema(target).unwrap_or(0)),
        assign_nested_ids: context.requires_nested_ids,
    };
    let target = assigner.transform_struct(target)?;
    let diff = SchemaDiff::try_new(current_schema, &target)
        .map_err(|e| KernelError::schema(format!("Invalid target schema: {e}")))?;
    let type_changes = validate_schema_diff(context, &diff)?;

    let mut reconciler = AnnotationReconciler::new(current_schema, type_changes)?;
    let evolved_schema = Arc::new(reconciler.transform_struct(&target)?.into_owned());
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

/// New `delta.typeChanges` entries, by column mapping ID.
type TypeChanges = HashMap<i64, Vec<serde_json::Value>>;

/// Validates each change in `diff` and stops at the first error. Returns the new
/// `delta.typeChanges` entries.
fn validate_schema_diff(context: &EvolutionContext<'_>, diff: &SchemaDiff) -> Result<TypeChanges> {
    // The diff lists have no fixed order. Sort them so that the same target gives the same error.
    let mut updated: Vec<_> = diff.updated_fields.iter().collect();
    updated.sort_by(|a, b| a.path.cmp(&b.path));
    let mut removed: Vec<_> = diff.removed_fields.iter().collect();
    removed.sort_by(|a, b| a.path.cmp(&b.path));
    let mut added: Vec<_> = diff.added_fields.iter().collect();
    added.sort_by(|a, b| a.path.cmp(&b.path));

    let mut type_changes = TypeChanges::new();
    let mut new_ids = HashSet::new();
    for update in updated {
        validate_updated_field(context, update, &mut type_changes)?;
    }
    for removed in removed {
        validate_removed_field(context, removed)?;
    }
    for added in added {
        validate_added_field(context, added, &mut new_ids)?;
    }
    Ok(type_changes)
}

/// Validates an added field and its subtree. Adds each new ID to `new_ids`.
fn validate_added_field(
    context: &EvolutionContext<'_>,
    added: &UnmatchedField,
    new_ids: &mut HashSet<i64>,
) -> Result<()> {
    let path = &added.path;
    if !added.field.is_nullable() {
        let source = KernelError::schema(format!(
            "Cannot add non-nullable column '{path}'. Added columns must be nullable because \
             existing data files do not contain this column."
        ));
        return Err(
            DeltaError::cannot_add_non_nullable_column(path, Some(Box::new(source))).into(),
        );
    }
    try_for_each_field(&added.field, &mut |field| {
        // Name the added field by its path, and a field nested in it by name and path.
        let column = if std::ptr::eq(field, &added.field) {
            format!("'{path}'")
        } else {
            format!("'{}' under '{path}'", field.name())
        };
        validate_added_field_annotations(context, &column, field, new_ids)
    })?;
    Ok(())
}

fn validate_added_field_annotations(
    context: &EvolutionContext<'_>,
    column: &str,
    field: &StructField,
    new_ids: &mut HashSet<i64>,
) -> KernelResult<()> {
    // `ColumnMappingAssigner` makes sure that the field has a physical name.
    let physical = field.physical_name(context.column_mapping_mode);
    let mut slots = Vec::new();
    nested_id_slots(physical, field.data_type(), &mut slots);
    let nested = nested_id_annotation(field)?;
    match nested {
        Some(entries) => require!(
            entries.keys().collect::<HashSet<_>>() == slots.iter().map(|(key, _)| key).collect(),
            nested_id_key_error(column, &slots)
        ),
        None => require!(
            !context.requires_nested_ids || slots.is_empty(),
            nested_id_key_error(column, &slots)
        ),
    }

    // A `file` column, or a `file` element, key, or value, also reserves the IDs of its
    // sub-fields.
    let mut ids = vec![(field.required_column_mapping_id()?, field.data_type())];
    if let Some(entries) = nested {
        for (key, slot_type) in &slots {
            if let Some(id) = entries.get(key).and_then(|id| id.as_i64()) {
                ids.push((id, *slot_type));
            }
        }
    }
    for (id, data_type) in ids {
        let reserved = match data_type {
            DataType::File(_) => FILE_SUBFIELD_ID_COUNT,
            _ => 0,
        };
        for id in (0..=reserved).map(|offset| id.saturating_add(offset)) {
            require!(
                validate_column_mapping_id(id).is_ok(),
                KernelError::schema(format!(
                    "Cannot add column {column}: ID {id} is not a 32-bit \
                     non-negative integer"
                ))
            );
            require!(
                id > context.current_max_column_id,
                KernelError::schema(format!(
                    "Cannot add column {column}: ID {id} must be greater than the \
                     table's current maximum column ID {}",
                    context.current_max_column_id
                ))
            );
            require!(
                new_ids.insert(id),
                KernelError::schema(format!(
                    "Cannot add column {column}: ID {id} is used more than once"
                ))
            );
        }
    }
    require!(
        !context.current_physical_names.contains(physical),
        KernelError::schema(format!(
            "Cannot add column {column}: physical name '{physical}' is already \
             used by the table"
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
    type_changes: &mut TypeChanges,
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
            // A field can have more than one `TypeChanged`, for example a map whose key and value
            // both change. The first one checks the whole field.
            FieldChangeKind::TypeChanged { .. }
                if type_changes.contains_key(&update.after.required_column_mapping_id()?) => {}
            FieldChangeKind::TypeChanged { .. } => {
                let entries = validate_type_change(context, update)?;
                if !entries.is_empty() {
                    type_changes.insert(update.after.required_column_mapping_id()?, entries);
                }
            }
            // `AnnotationReconciler` examines the annotations of all fields that stay, including
            // changes that the diff does not show.
            FieldChangeKind::MetadataChanged => validate_current_default(update)?,
            FieldChangeKind::NullabilityLoosened
            | FieldChangeKind::ContainerNullabilityLoosened { .. } => {}
        }
    }
    Ok(())
}

/// Rejects a new or changed default. Tables with `allowColumnDefaults` do not reach this code,
/// because they do not support schema changes yet. Removing a default is allowed.
fn validate_current_default(update: &UpdatedField) -> KernelResult<()> {
    let key = ColumnMetadataKey::CurrentDefault;
    let after = update.after.get_config_value(&key);
    require!(
        after.is_none() || after == update.before.get_config_value(&key),
        KernelError::schema(format!(
            "Cannot set a default value on column '{}': the table does not support \
             allowColumnDefaults",
            update.path
        ))
    );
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
    require!(
        !update
            .before
            .metadata()
            .contains_key(CHAR_VARCHAR_COLLATIONS),
        KernelError::unsupported(format!(
            "Cannot rename column '{before_path}' to '{after}': renaming columns with \
             {CHAR_VARCHAR_COLLATIONS} is not supported"
        ))
    );
    Ok(())
}

/// Returns the `delta.typeChanges` entries for the type change of a field, or an error if the
/// change is not an allowed widening.
fn validate_type_change(
    context: &EvolutionContext<'_>,
    update: &UpdatedField,
) -> KernelResult<Vec<serde_json::Value>> {
    let path = &update.path;
    let mut widenings = Vec::new();
    collect_widenings(
        update.before.data_type(),
        update.after.data_type(),
        context.widening_rules,
        &mut Vec::new(),
        &mut widenings,
    )
    .map_err(|(from, to)| {
        KernelError::schema(format!(
            "Cannot change the type of column '{path}' from {from} to {to}: the table does not \
             allow this type change"
        ))
    })?;
    if widenings.is_empty() {
        return Ok(widenings);
    }
    require!(
        context.type_widening_enabled,
        KernelError::unsupported(format!(
            "Cannot widen the type of column '{path}': type widening requires the typeWidening \
             table feature and delta.enableTypeWidening = true"
        ))
    );
    require!(
        !context.is_partition_column(path),
        KernelError::unsupported(format!(
            "Cannot widen the type of partition column '{path}'"
        ))
    );
    require!(
        !context.has_check_constraints,
        KernelError::unsupported(format!(
            "Cannot widen the type of column '{path}': type changes are not supported on tables \
             with CHECK constraints"
        ))
    );
    Ok(widenings)
}

/// Adds a `delta.typeChanges` entry to `out` for each widened type in `before` -> `after`,
/// looking inside arrays and maps. Returns the first pair of types that `rules` does not allow.
/// Struct fields are skipped, because [`SchemaDiff`] reports them on their own.
fn collect_widenings<'t>(
    before: &'t DataType,
    after: &'t DataType,
    rules: WideningRules,
    field_path: &mut Vec<&'static str>,
    out: &mut Vec<serde_json::Value>,
) -> std::result::Result<(), (&'t DataType, &'t DataType)> {
    match (before, after) {
        (DataType::Struct(_), DataType::Struct(_)) => Ok(()),
        (DataType::Array(b), DataType::Array(a)) => {
            field_path.push("element");
            collect_widenings(b.element_type(), a.element_type(), rules, field_path, out)?;
            field_path.pop();
            Ok(())
        }
        (DataType::Map(b), DataType::Map(a)) => {
            field_path.push("key");
            collect_widenings(b.key_type(), a.key_type(), rules, field_path, out)?;
            field_path.pop();
            field_path.push("value");
            collect_widenings(b.value_type(), a.value_type(), rules, field_path, out)?;
            field_path.pop();
            Ok(())
        }
        (b, a) if b == a => Ok(()),
        (before, after) if rules.allows(before, after) => {
            let mut entry = serde_json::json!({ "fromType": before, "toType": after });
            if !field_path.is_empty() {
                entry["fieldPath"] = serde_json::Value::String(field_path.join("."));
            }
            out.push(entry);
            Ok(())
        }
        _ => Err((before, after)),
    }
}

/// The type widenings that a table allows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WideningRules {
    /// The widenings of the Delta type widening feature.
    Delta,
    /// The Delta widenings that Iceberg V2 also allows. The protocol requires this when the table
    /// supports `icebergCompatV1` or `icebergCompatV2`, even if they are not enabled.
    IcebergV2,
}

impl WideningRules {
    fn for_table(table_config: &TableConfiguration) -> Self {
        let iceberg_v2 = [TableFeature::IcebergCompatV1, TableFeature::IcebergCompatV2]
            .iter()
            .any(|feature| table_config.is_feature_supported(feature));
        if iceberg_v2 {
            Self::IcebergV2
        } else {
            Self::Delta
        }
    }

    fn allows(self, from: &DataType, to: &DataType) -> bool {
        let (DataType::Primitive(from_primitive), DataType::Primitive(to_primitive)) = (from, to)
        else {
            return false;
        };
        is_legal_widening(from_primitive, to_primitive)
            && match self {
                Self::Delta => true,
                Self::IcebergV2 => is_iceberg_allowed_type_change(from, to),
            }
    }
}

/// Returns `true` if the Delta type widening feature allows the change from `from` to `to`.
fn is_legal_widening(from: &PrimitiveType, to: &PrimitiveType) -> bool {
    match (from, to) {
        (
            PrimitiveType::Byte,
            PrimitiveType::Short | PrimitiveType::Integer | PrimitiveType::Long,
        )
        | (PrimitiveType::Short, PrimitiveType::Integer | PrimitiveType::Long)
        | (PrimitiveType::Integer, PrimitiveType::Long)
        | (PrimitiveType::Float, PrimitiveType::Double)
        | (PrimitiveType::Date, PrimitiveType::TimestampNtz) => true,
        // Neither the scale nor the integer digits can decrease.
        (PrimitiveType::Decimal(from), PrimitiveType::Decimal(to)) => {
            let integer_digits = |d: &DecimalType| i16::from(d.precision()) - i16::from(d.scale());
            to.scale() >= from.scale() && integer_digits(to) >= integer_digits(from)
        }
        _ => false,
    }
}

// === Schema construction ===

/// Builds the new schema from the target. On each field that stays, it keeps the current
/// protected annotations and appends the new `delta.typeChanges` entries.
struct AnnotationReconciler<'c> {
    current_by_id: HashMap<i64, &'c StructField>,
    type_changes: TypeChanges,
}

impl<'c> AnnotationReconciler<'c> {
    fn new(current: &'c StructType, type_changes: TypeChanges) -> KernelResult<Self> {
        let mut current_by_id = HashMap::new();
        try_for_each_schema_field(current, &mut |field| {
            current_by_id.insert(field.required_column_mapping_id()?, field);
            Ok(())
        })?;
        Ok(Self {
            current_by_id,
            type_changes,
        })
    }

    /// Returns `target` with its protected annotations filled in, or `None` if nothing changes.
    /// The target can omit an annotation or give its current value. For `delta.typeChanges`, it
    /// can also give the history with the new entries already appended.
    fn reconcile(&mut self, target: &StructField) -> KernelResult<Option<StructField>> {
        let id = target.required_column_mapping_id()?;
        let Some(current) = self.current_by_id.get(&id) else {
            // This is an added field. Validation examined its annotations.
            return Ok(None);
        };
        let new_type_changes = self.type_changes.remove(&id).unwrap_or_default();
        let mut metadata = target.metadata().clone();
        for key in protected_annotation_keys() {
            // The collation paths start with the name of the field, so a rename changes them.
            let current_value = if key == ColumnMetadataKey::Collations.as_ref() {
                let mut value = current.metadata().get(key).cloned();
                if let Some(value) = value.as_mut() {
                    rewrite_collation_field_prefix(value, current.name(), target.name());
                }
                value
            } else {
                current.metadata().get(key).cloned()
            };
            let resolved = if key == ColumnMetadataKey::TypeChanges.as_ref() {
                append_type_changes(current_value.as_ref(), new_type_changes.as_slice())?
            } else {
                current_value.clone()
            };
            let target_value = target.metadata().get(key);
            require!(
                target_value.is_none()
                    || target_value == current_value.as_ref()
                    || target_value == resolved.as_ref(),
                protected_annotation_error(target, key)
            );
            match resolved {
                Some(value) => metadata.insert(key.into(), value),
                None => metadata.remove(key),
            };
        }
        Ok((metadata != *target.metadata()).then(|| StructField {
            metadata,
            ..target.clone()
        }))
    }
}

impl<'a> SchemaTransform<'a> for AnnotationReconciler<'_> {
    transform_output_type!(|'a, T| KernelResult<Cow<'a, T>>);

    fn transform_struct_field(
        &mut self,
        field: &'a StructField,
    ) -> KernelResult<Cow<'a, StructField>> {
        let reconciled = self.reconcile(field)?;
        if let Some(current) = self.current_by_id.get(&field.required_column_mapping_id()?) {
            validate_char_varchar_type_string(current, field)?;
        }
        // `reconcile` changes only the metadata, so the nested fields come from `field`.
        let data_type = self.transform(field.data_type())?;
        Ok(match (reconciled, data_type) {
            (None, Cow::Borrowed(_)) => Cow::Borrowed(field),
            (reconciled, data_type) => Cow::Owned(StructField {
                data_type: data_type.into_owned(),
                ..reconciled.unwrap_or_else(|| field.clone())
            }),
        })
    }

    fn transform_variant(&mut self, stype: &'a StructType) -> KernelResult<Cow<'a, StructType>> {
        // The fields in a variant do not have column mapping annotations.
        Ok(Cow::Borrowed(stype))
    }

    fn transform_file(&mut self, stype: &'a StructType) -> KernelResult<Cow<'a, StructType>> {
        // The fields in a file type do not have column mapping annotations.
        Ok(Cow::Borrowed(stype))
    }
}

/// Rejects a change to the nested field names or types of a field with
/// `__CHAR_VARCHAR_TYPE_STRING`. The annotation holds the complete type of the field, with the
/// names and types of its nested fields, so such a change makes the annotation incorrect.
fn validate_char_varchar_type_string(
    current: &StructField,
    target: &StructField,
) -> KernelResult<()> {
    if !current.metadata().contains_key(CHAR_VARCHAR_TYPE_STRING) {
        return Ok(());
    }
    require!(
        same_names_and_types(current.data_type(), target.data_type()),
        KernelError::unsupported(format!(
            "Cannot change the nested fields of column '{}': its {CHAR_VARCHAR_TYPE_STRING} \
             annotation contains their names and types",
            target.name()
        ))
    );
    Ok(())
}

/// Returns whether `a` and `b` have the same field names, field order, and types at all levels.
/// Nullability and metadata are not compared.
fn same_names_and_types(a: &DataType, b: &DataType) -> bool {
    match (a, b) {
        (DataType::Struct(a), DataType::Struct(b)) => {
            a.num_fields() == b.num_fields()
                && a.fields().zip(b.fields()).all(|(a, b)| {
                    a.name() == b.name() && same_names_and_types(a.data_type(), b.data_type())
                })
        }
        (DataType::Array(a), DataType::Array(b)) => {
            same_names_and_types(a.element_type(), b.element_type())
        }
        (DataType::Map(a), DataType::Map(b)) => {
            same_names_and_types(a.key_type(), b.key_type())
                && same_names_and_types(a.value_type(), b.value_type())
        }
        _ => a == b,
    }
}

/// Appends `new_entries` to the `delta.typeChanges` history. Returns `None` if both are empty.
fn append_type_changes(
    current: Option<&MetadataValue>,
    new_entries: &[serde_json::Value],
) -> KernelResult<Option<MetadataValue>> {
    let mut history = match current {
        None if new_entries.is_empty() => return Ok(None),
        None => Vec::new(),
        Some(MetadataValue::Other(serde_json::Value::Array(entries))) => entries.clone(),
        Some(other) => {
            return Err(KernelError::schema(format!(
                "Existing `delta.typeChanges` annotation is not an array: {other}"
            )));
        }
    };
    history.extend_from_slice(new_entries);
    Ok(Some(MetadataValue::Other(serde_json::Value::Array(
        history,
    ))))
}

fn protected_annotation_error(field: &StructField, key: &str) -> KernelError {
    KernelError::schema(format!(
        "Cannot change column annotation '{key}' on column '{}': the annotation is managed by \
         Delta and must be omitted or match its current value",
        field.name()
    ))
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

/// Returns the keys of all protected annotations.
fn protected_annotation_keys() -> impl Iterator<Item = &'static str> {
    PROTECTED_ANNOTATIONS.iter().map(|key| key.as_ref()).chain([
        EXISTS_DEFAULT,
        CHAR_VARCHAR_TYPE_STRING,
        CHAR_VARCHAR_COLLATIONS,
    ])
}

/// Returns the keys of the annotations that an added field cannot have, in a fixed order.
fn rejected_on_add_keys() -> impl Iterator<Item = &'static str> {
    REJECTED_ON_ADD
        .iter()
        .map(|key| key.as_ref())
        .chain([EXISTS_DEFAULT])
}

/// Returns `true` if the table requires nested IDs for array elements, map keys, and map values.
fn requires_nested_ids(table_config: &TableConfiguration) -> bool {
    [
        TableFeature::IcebergCompatV2,
        TableFeature::IcebergCompatV3,
        TableFeature::IcebergNativeV4Preview,
    ]
    .iter()
    .any(|feature| table_config.is_feature_enabled(feature))
}

/// Adds the nested-ID key and the type of each array element, map key, and map value in
/// `data_type` to `out`, down to the next struct. `prefix` is the physical name of the field.
fn nested_id_slots<'t>(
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

fn nested_id_key_error(column: &str, slots: &[(String, &DataType)]) -> KernelError {
    let keys: Vec<_> = slots.iter().map(|(key, _)| key.as_str()).collect();
    KernelError::schema(format!(
        "Cannot add column {column}: `{}` must have exactly the keys [{}]",
        ColumnMetadataKey::ColumnMappingNestedIds.as_ref(),
        keys.join(", ")
    ))
}

/// Returns the `delta.columnMapping.nested.ids` annotation of `field`, if it has one. Rejects an
/// annotation that is not an object of integer IDs.
fn nested_id_annotation(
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
    require!(entries.values().all(|id| id.as_i64().is_some()), invalid());
    Ok(Some(entries))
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
    use serde_json::json;

    use super::*;
    use crate::schema::{ArrayType, DecimalType, MapType, MetadataValue};

    fn decimal(precision: u8, scale: u8) -> PrimitiveType {
        PrimitiveType::Decimal(DecimalType::try_new(precision, scale).unwrap())
    }

    #[rstest]
    #[case::byte_to_long(PrimitiveType::Byte, PrimitiveType::Long, true)]
    #[case::short_to_int(PrimitiveType::Short, PrimitiveType::Integer, true)]
    #[case::int_to_long(PrimitiveType::Integer, PrimitiveType::Long, true)]
    #[case::float_to_double(PrimitiveType::Float, PrimitiveType::Double, true)]
    #[case::date_to_timestamp_ntz(PrimitiveType::Date, PrimitiveType::TimestampNtz, true)]
    #[case::decimal_precision_up(decimal(10, 2), decimal(12, 2), true)]
    #[case::decimal_precision_and_scale_up(decimal(10, 2), decimal(12, 4), true)]
    #[case::decimal_scale_up_loses_integer_digits(decimal(10, 2), decimal(10, 4), false)]
    #[case::decimal_scale_down(decimal(10, 4), decimal(12, 2), false)]
    #[case::long_to_int(PrimitiveType::Long, PrimitiveType::Integer, false)]
    #[case::int_to_double(PrimitiveType::Integer, PrimitiveType::Double, false)]
    #[case::timestamp_to_timestamp_ntz(
        PrimitiveType::Timestamp,
        PrimitiveType::TimestampNtz,
        false
    )]
    #[case::string_to_binary(PrimitiveType::String, PrimitiveType::Binary, false)]
    fn legal_widenings(
        #[case] from: PrimitiveType,
        #[case] to: PrimitiveType,
        #[case] expected: bool,
    ) {
        assert_eq!(is_legal_widening(&from, &to), expected);
    }

    #[test]
    fn widenings_inside_containers_record_field_path() {
        let before = DataType::from(MapType::new(
            DataType::INTEGER,
            ArrayType::new(DataType::FLOAT, true),
            true,
        ));
        let after = DataType::from(MapType::new(
            DataType::LONG,
            ArrayType::new(DataType::DOUBLE, true),
            true,
        ));
        let mut entries = Vec::new();
        collect_widenings(
            &before,
            &after,
            WideningRules::Delta,
            &mut Vec::new(),
            &mut entries,
        )
        .unwrap();
        assert_eq!(
            entries,
            [
                json!({ "fromType": "integer", "toType": "long", "fieldPath": "key" }),
                json!({ "fromType": "float", "toType": "double", "fieldPath": "value.element" }),
            ]
        );
    }

    #[test]
    fn illegal_change_inside_container_reports_offending_types() {
        let before = DataType::from(ArrayType::new(DataType::LONG, true));
        let after = DataType::from(ArrayType::new(DataType::INTEGER, true));
        let err = collect_widenings(
            &before,
            &after,
            WideningRules::Delta,
            &mut Vec::new(),
            &mut Vec::new(),
        );
        assert_eq!(err, Err((&DataType::LONG, &DataType::INTEGER)));
    }

    #[test]
    fn append_type_changes_adds_entries_after_existing_history() {
        let existing = MetadataValue::Other(json!([{ "fromType": "byte", "toType": "short" }]));
        let new_entries = [json!({ "fromType": "short", "toType": "integer" })];
        let appended = append_type_changes(Some(&existing), &new_entries).unwrap();
        assert_eq!(
            appended,
            Some(MetadataValue::Other(json!([
                { "fromType": "byte", "toType": "short" },
                { "fromType": "short", "toType": "integer" },
            ])))
        );
        assert_eq!(append_type_changes(None, &[]).unwrap(), None);
    }

    fn assert_schema_error(error: &KernelError, expected: &str) {
        assert!(
            matches!(
                error.without_backtrace(),
                KernelError::Schema(message) if message.contains(expected)
            ),
            "{error}"
        );
    }

    fn assert_unsupported_error(error: &KernelError, expected: &str) {
        assert!(
            matches!(
                error.without_backtrace(),
                KernelError::Unsupported(message) if message.contains(expected)
            ),
            "{error}"
        );
    }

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

    fn reconcile(current: &[(&str, &str)], target: &[(&str, &str)]) -> KernelResult<StructField> {
        let current = StructType::try_new([field_with_id(1, current)]).unwrap();
        let target = StructType::try_new([field_with_id(1, target)]).unwrap();
        let mut reconciler = AnnotationReconciler::new(&current, TypeChanges::new())?;
        let schema = reconciler.transform_struct(&target)?.into_owned();
        Ok(schema.field("c").unwrap().clone())
    }

    fn reconcile_fields(current: StructField, target: StructField) -> KernelResult<StructType> {
        let current = StructType::try_new([current]).unwrap();
        let target = StructType::try_new([target]).unwrap();
        let mut reconciler = AnnotationReconciler::new(&current, TypeChanges::new())?;
        Ok(reconciler.transform_struct(&target)?.into_owned())
    }

    #[rstest]
    #[case::not_an_object(MetadataValue::from("x"))]
    #[case::id_is_not_a_number(MetadataValue::Other(json!({ "c.element": "x" })))]
    fn invalid_nested_id_annotations_are_rejected(#[case] value: MetadataValue) {
        // GIVEN a nested ID annotation that is not an object of numbers
        let field = field_with_id(1, &[])
            .add_metadata([(ColumnMetadataKey::ColumnMappingNestedIds.as_ref(), value)]);

        // WHEN Kernel reads the nested IDs
        let result = nested_id_annotation(&field);

        // THEN Kernel rejects the annotation
        let error = result.unwrap_err();
        assert!(
            matches!(error.without_backtrace(), KernelError::Schema(m) if m.contains("invalid"))
        );
    }

    #[rstest]
    #[case::omitted_default_is_removed(&[], None)]
    #[case::same_default_is_kept(&[("CURRENT_DEFAULT", "'a'")], Some("'a'"))]
    // `validate_current_default` rejects this case before the reconciler runs.
    #[case::changed_default_is_used(&[("CURRENT_DEFAULT", "'b'")], Some("'b'"))]
    fn current_default_comes_from_target(
        #[case] target: &[(&str, &str)],
        #[case] expected: Option<&str>,
    ) {
        let field = reconcile(&[("CURRENT_DEFAULT", "'a'")], target).unwrap();
        assert_eq!(
            field.metadata().get("CURRENT_DEFAULT"),
            expected.map(MetadataValue::from).as_ref()
        );
    }

    #[rstest]
    #[case::removed(Some("'a'"), None, true)]
    #[case::unchanged(Some("'a'"), Some("'a'"), true)]
    #[case::added(None, Some("'a'"), false)]
    #[case::changed(Some("'a'"), Some("'b'"), false)]
    fn only_removing_or_keeping_a_default_is_allowed(
        #[case] before: Option<&str>,
        #[case] after: Option<&str>,
        #[case] accepted: bool,
    ) {
        let with_default = |value: Option<&str>| {
            let annotations: Vec<_> = value.map(|v| ("CURRENT_DEFAULT", v)).into_iter().collect();
            field_with_id(1, &annotations)
        };
        let update = UpdatedField {
            before: with_default(before),
            after: with_default(after),
            before_path: column("c"),
            path: column("c"),
            changes: vec![FieldChangeKind::MetadataChanged],
        };
        let result = validate_current_default(&update);
        if accepted {
            result.unwrap();
        } else {
            let error = result.unwrap_err();
            assert_schema_error(&error, "allowColumnDefaults");
        }
    }

    #[rstest]
    fn omitted_annotation_is_kept(
        #[values(EXISTS_DEFAULT, CHAR_VARCHAR_TYPE_STRING, CHAR_VARCHAR_COLLATIONS)] key: &str,
    ) {
        let field = reconcile(&[(key, "a")], &[]).unwrap();
        assert_eq!(field.metadata().get(key), Some(&MetadataValue::from("a")));
    }

    #[rstest]
    fn changed_annotation_is_rejected(
        #[values(EXISTS_DEFAULT, CHAR_VARCHAR_TYPE_STRING, CHAR_VARCHAR_COLLATIONS)] key: &str,
    ) {
        let error = reconcile(&[(key, "a")], &[(key, "b")]).unwrap_err();
        assert_schema_error(&error, key);
    }

    fn annotation_value(key: &ColumnMetadataKey, id: i64) -> MetadataValue {
        match key {
            ColumnMetadataKey::ColumnMappingNestedIds => {
                MetadataValue::Other(json!({ "col-1.element": id }))
            }
            _ => MetadataValue::Number(id),
        }
    }

    /// The diff ignores column mapping and Parquet field ID keys, so only the reconciler
    /// protects them.
    #[rstest]
    fn annotations_that_the_diff_ignores_are_protected(
        #[values(
            ColumnMetadataKey::ColumnMappingNestedIds,
            ColumnMetadataKey::ParquetFieldId
        )]
        key: ColumnMetadataKey,
        #[values(None, Some(5), Some(6))] target: Option<i64>,
    ) {
        // GIVEN: a field with the annotation set to 5
        let current =
            field_with_id(1, &[]).add_metadata([(key.as_ref(), annotation_value(&key, 5))]);
        let mut target_field = field_with_id(1, &[]);
        if let Some(id) = target {
            target_field = target_field.add_metadata([(key.as_ref(), annotation_value(&key, id))]);
        }

        // WHEN: the target is reconciled
        let result = reconcile_fields(current, target_field);

        // THEN: an omitted or equal value is kept, and a different value is rejected
        if target == Some(6) {
            let error = result.unwrap_err();
            assert_schema_error(&error, key.as_ref());
        } else {
            let schema = result.unwrap();
            let field = schema.fields().next().unwrap();
            assert_eq!(
                field.get_config_value(&key),
                Some(&annotation_value(&key, 5))
            );
        }
    }

    fn wrapped(inner: impl IntoIterator<Item = StructField>, container: &str) -> StructField {
        let inner = StructType::try_new(inner).unwrap();
        let data_type: DataType = match container {
            "struct" => inner.into(),
            "array" => ArrayType::new(inner, true).into(),
            "map" => MapType::new(DataType::STRING, inner, true).into(),
            other => panic!("unknown container {other}"),
        };
        StructField {
            data_type,
            ..field_with_id(10, &[])
        }
    }

    fn inner_field(schema: &StructType) -> &StructField {
        let mut data_type = schema.fields().next().unwrap().data_type();
        loop {
            data_type = match data_type {
                DataType::Struct(inner) => return inner.fields().next().unwrap(),
                DataType::Array(array) => array.element_type(),
                DataType::Map(map) => map.value_type(),
                other => panic!("no struct in {other:?}"),
            };
        }
    }

    #[rstest]
    fn annotations_on_nested_fields_are_kept_or_checked(
        #[values("struct", "array", "map")] container: &str,
        #[values(None, Some("'b'"))] target_default: Option<&str>,
    ) {
        // GIVEN: a nested field with `EXISTS_DEFAULT`
        let current = wrapped([field_with_id(2, &[(EXISTS_DEFAULT, "'a'")])], container);
        let annotations: Vec<_> = target_default
            .map(|v| (EXISTS_DEFAULT, v))
            .into_iter()
            .collect();
        let target = wrapped([field_with_id(2, &annotations)], container);

        // WHEN: the target is reconciled
        let result = reconcile_fields(current, target);

        // THEN: an omitted value is restored, and a changed value is rejected
        match target_default {
            None => assert_eq!(
                inner_field(&result.unwrap()).metadata().get(EXISTS_DEFAULT),
                Some(&MetadataValue::from("'a'"))
            ),
            Some(_) => {
                let error = result.unwrap_err();
                assert_schema_error(&error, EXISTS_DEFAULT);
            }
        }
    }

    fn add_comment(children: Vec<StructField>) -> Vec<StructField> {
        children
            .into_iter()
            .map(|child| child.add_metadata([("comment", "new")]))
            .collect()
    }

    fn rename_child(mut children: Vec<StructField>) -> Vec<StructField> {
        children[0] = children[0].with_name("d");
        children
    }

    fn add_child(mut children: Vec<StructField>) -> Vec<StructField> {
        children.push(field_with_id(3, &[]).with_name("e"));
        children
    }

    fn drop_child(mut children: Vec<StructField>) -> Vec<StructField> {
        children.pop();
        children
    }

    fn change_child_type(mut children: Vec<StructField>) -> Vec<StructField> {
        children[0] = StructField {
            data_type: DataType::INTEGER,
            ..children[0].clone()
        };
        children
    }

    #[rstest]
    #[case::comment_changes(add_comment, true)]
    #[case::nested_field_renamed(rename_child, false)]
    #[case::nested_field_added(add_child, false)]
    #[case::nested_field_dropped(drop_child, false)]
    #[case::nested_type_changed(change_child_type, false)]
    fn nested_fields_of_a_char_varchar_column_cannot_change(
        #[values("struct", "array", "map")] container: &str,
        #[case] change: fn(Vec<StructField>) -> Vec<StructField>,
        #[case] accepted: bool,
    ) {
        // GIVEN: a column with `__CHAR_VARCHAR_TYPE_STRING` and two nested fields
        let children = vec![field_with_id(1, &[]), field_with_id(2, &[]).with_name("x")];
        let with_type_string = |field: StructField| {
            field.add_metadata([(CHAR_VARCHAR_TYPE_STRING, "struct<c:varchar(5),x:string>")])
        };
        let current = with_type_string(wrapped(children.clone(), container));
        let target = with_type_string(wrapped(change(children), container));

        // WHEN: the target is reconciled
        let result = reconcile_fields(current, target);

        // THEN: a metadata change is accepted, and a change to the nested names or types is
        // rejected
        if accepted {
            result.unwrap();
        } else {
            assert_unsupported_error(&result.unwrap_err(), CHAR_VARCHAR_TYPE_STRING);
        }
    }

    fn evolution_context(
        stats_columns: &[ColumnName],
        has_check_constraints: bool,
    ) -> EvolutionContext<'_> {
        EvolutionContext {
            column_mapping_mode: ColumnMappingMode::Name,
            change_data_feed_enabled: false,
            stored_max_column_id: 1,
            requires_nested_ids: false,
            partition_columns: HashSet::new(),
            clustering_columns: Vec::new(),
            stats_columns,
            has_check_constraints,
            type_widening_enabled: false,
            widening_rules: WideningRules::Delta,
            current_max_column_id: 1,
            current_physical_names: HashSet::new(),
        }
    }

    fn column(path: &str) -> ColumnName {
        ColumnName::new(path.split('.'))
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

    #[rstest]
    #[case::table_with_check_constraints(true, &[], "CHECK constraints")]
    #[case::column_with_char_varchar_collations(
        false,
        &[(CHAR_VARCHAR_COLLATIONS, "{}")],
        CHAR_VARCHAR_COLLATIONS
    )]
    fn renaming_a_column_is_rejected(
        #[case] has_check_constraints: bool,
        #[case] annotations: &[(&str, &str)],
        #[case] reason: &str,
    ) {
        // GIVEN: a table with CHECK constraints, or a column with an annotation
        let context = evolution_context(&[], has_check_constraints);
        let update = UpdatedField {
            before: field_with_id(1, annotations),
            after: field_with_id(1, annotations).with_name("d"),
            before_path: column("c"),
            path: column("d"),
            changes: vec![FieldChangeKind::Renamed],
        };

        // WHEN: the column is renamed
        let result = validate_rename(&context, &update);

        // THEN: the rename is rejected for the expected reason
        let error = result.unwrap_err();
        assert_unsupported_error(&error, reason);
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

    fn collated_field(name: &str, collations: serde_json::Value) -> StructField {
        field_with_id(1, &[]).with_name(name).add_metadata([(
            ColumnMetadataKey::Collations.as_ref(),
            MetadataValue::Other(collations),
        )])
    }

    #[test]
    fn existing_type_changes_that_are_not_an_array_are_rejected() {
        // GIVEN: a `delta.typeChanges` annotation that is not an array
        let current = MetadataValue::from("not an array");

        // WHEN: a type change is appended
        let result = append_type_changes(Some(&current), &[json!({"fromType": "integer"})]);

        // THEN: Kernel rejects the annotation
        let error = result.unwrap_err();
        assert!(matches!(
            error.without_backtrace(),
            KernelError::Schema(m) if m.contains("not an array")
        ));
    }

    #[rstest]
    #[case::paths_have_the_new_name(json!({ "d": "ICU.sv" }), true)]
    #[case::omitted(serde_json::Value::Null, true)]
    #[case::paths_have_the_old_name(json!({ "c": "ICU.sv" }), false)]
    #[case::changed_collation(json!({ "d": "ICU.fr" }), false)]
    fn renaming_a_field_renames_its_collation_paths(
        #[case] target_collations: serde_json::Value,
        #[case] accepted: bool,
    ) {
        // GIVEN: a collated field `c`, and a target that renames it to `d`
        let current = collated_field("c", json!({ "c": "ICU.sv" }));
        let target = if target_collations.is_null() {
            field_with_id(1, &[]).with_name("d")
        } else {
            collated_field("d", target_collations)
        };

        // WHEN: the target is reconciled
        let result = reconcile_fields(current, target);

        // THEN: the paths use the new name, or the target is rejected
        match result {
            Ok(schema) => {
                assert!(accepted);
                assert_eq!(
                    schema
                        .fields()
                        .next()
                        .unwrap()
                        .get_config_value(&ColumnMetadataKey::Collations),
                    Some(&MetadataValue::Other(json!({ "d": "ICU.sv" })))
                );
            }
            Err(error) => {
                assert!(!accepted, "{error}");
                assert_schema_error(&error, "__COLLATIONS");
            }
        }
    }

    #[rstest]
    #[case::int_to_long(DataType::INTEGER, DataType::LONG, true)]
    #[case::float_to_double(DataType::FLOAT, DataType::DOUBLE, true)]
    #[case::decimal_precision_up(decimal(10, 2).into(), decimal(12, 2).into(), true)]
    #[case::date_to_timestamp_ntz(DataType::DATE, DataType::TIMESTAMP_NTZ, false)]
    #[case::decimal_scale_up(decimal(10, 2).into(), decimal(12, 4).into(), false)]
    fn iceberg_tables_accept_only_the_widenings_that_iceberg_allows(
        #[case] before: DataType,
        #[case] after: DataType,
        #[case] accepted: bool,
    ) {
        let result = collect_widenings(
            &before,
            &after,
            WideningRules::IcebergV2,
            &mut Vec::new(),
            &mut Vec::new(),
        );
        assert_eq!(result.is_ok(), accepted);
    }

    fn old_entry() -> serde_json::Value {
        json!({ "fromType": "byte", "toType": "short" })
    }

    fn new_entry() -> serde_json::Value {
        json!({ "fromType": "short", "toType": "integer" })
    }

    fn field_with_history(history: Option<serde_json::Value>) -> StructField {
        let field = field_with_id(1, &[]);
        match history {
            Some(history) => field.add_metadata([(
                ColumnMetadataKey::TypeChanges.as_ref(),
                MetadataValue::Other(history),
            )]),
            None => field,
        }
    }

    #[rstest]
    #[case::omitted_with_history(
        Some(json!([old_entry()])),
        None,
        Some(json!([old_entry(), new_entry()]))
    )]
    #[case::current_history(
        Some(json!([old_entry()])),
        Some(json!([old_entry()])),
        Some(json!([old_entry(), new_entry()]))
    )]
    #[case::current_plus_new(
        Some(json!([old_entry()])),
        Some(json!([old_entry(), new_entry()])),
        Some(json!([old_entry(), new_entry()]))
    )]
    #[case::bogus_history(Some(json!([old_entry()])), Some(json!([new_entry()])), None)]
    #[case::omitted_without_history(None, None, Some(json!([new_entry()])))]
    #[case::new_without_history(None, Some(json!([new_entry()])), Some(json!([new_entry()])))]
    fn type_change_history_has_each_new_entry_once(
        #[case] current_history: Option<serde_json::Value>,
        #[case] target_history: Option<serde_json::Value>,
        #[case] expected: Option<serde_json::Value>,
    ) {
        // GIVEN: a field with `current_history` that is widened in this commit
        let current = StructType::try_new([field_with_history(current_history)]).unwrap();
        let target = StructType::try_new([field_with_history(target_history)]).unwrap();
        let mut reconciler =
            AnnotationReconciler::new(&current, TypeChanges::from([(1, vec![new_entry()])]))
                .unwrap();

        // WHEN: the target is reconciled
        let result = reconciler.transform_struct(&target);

        // THEN: the history has each entry once, or a wrong history is rejected
        match expected {
            Some(history) => {
                let schema = result.unwrap().into_owned();
                let field = schema.fields().next().unwrap();
                assert_eq!(
                    field.get_config_value(&ColumnMetadataKey::TypeChanges),
                    Some(&MetadataValue::Other(history))
                );
            }
            None => {
                let error = result.unwrap_err();
                assert!(matches!(error.without_backtrace(), KernelError::Schema(_)));
            }
        }
    }

    #[test]
    fn widening_is_rejected_on_tables_with_check_constraints() {
        // GIVEN: a table with type widening and CHECK constraints
        let mut context = evolution_context(&[], true);
        context.type_widening_enabled = true;
        let update = UpdatedField {
            before: StructField {
                data_type: DataType::INTEGER,
                ..field_with_id(1, &[])
            },
            after: StructField {
                data_type: DataType::LONG,
                ..field_with_id(1, &[])
            },
            before_path: column("c"),
            path: column("c"),
            changes: vec![FieldChangeKind::TypeChanged {
                position: vec![],
                before: DataType::INTEGER,
                after: DataType::LONG,
            }],
        };

        // WHEN: the column is widened
        let result = validate_type_change(&context, &update);

        // THEN: the widening is rejected
        let error = result.unwrap_err();
        assert!(
            matches!(
                error.without_backtrace(),
                KernelError::Unsupported(m) if m.contains("CHECK constraints")
            ),
            "{error}"
        );
    }
}
