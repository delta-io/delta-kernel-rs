//! Changes the schema of a table to a target schema that the caller supplies.
//!
//! Kernel matches the fields of the two schemas by column mapping ID, so the table must
//! use column mapping. [`SchemaDiff`] finds the changes, [`validate_schema_diff`] checks
//! them, and [`AnnotationReconciler`] keeps the Delta-managed annotations of fields that
//! stay. [`ColumnMappingAssigner`] first gives IDs to fields that have none.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use crate::expressions::ColumnName;
use crate::schema::diff::{FieldChange, FieldChangeType, FieldUpdate, SchemaDiff};
use crate::schema::validation::validate_schema;
use crate::schema::{
    ColumnMetadataKey, DataType, ExistingColumnMappingAnnotations, MetadataValue, PrimitiveType,
    StructField, StructType,
};
use crate::table_configuration::TableConfiguration;
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::table_features::V4_VALIDATOR;
use crate::table_features::{
    ColumnMappingMode, IcebergCompatValidationContext, Operation, TableFeature, V2_VALIDATOR,
    V3_VALIDATOR, assign_nested_column_mapping_ids, find_max_column_id_in_schema,
    is_iceberg_allowed_type_change, physical_to_logical_column_name_and_type,
    try_assign_flat_column_mapping_info, validate_column_mapping_id,
    validate_iceberg_compat_if_needed,
};
use crate::transaction::schema_evolution::build_evolved_table_config;
use crate::transforms::{SchemaTransform, transform_output_type};
use crate::utils::require;
use crate::{KernelError, KernelResult, Result};

/// Column annotations that Delta manages. A field that stays can omit them or repeat the
/// current values. The ID and physical name are not here, because the diff handles them.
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
/// protects it on a field that stays and rejects it on an added field.
const EXISTS_DEFAULT: &str = "EXISTS_DEFAULT";

/// The column annotations that hold nested IDs for array elements, map keys, and map values.
const NESTED_ID_ANNOTATIONS: &[ColumnMetadataKey] = &[
    ColumnMetadataKey::ColumnMappingNestedIds,
    ColumnMetadataKey::ParquetFieldNestedIds,
];

/// Validates the change from the current schema of `table_config` to `target` and returns the
/// table configuration with the new schema. `physical_clustering_columns` are the physical
/// paths of the clustering columns, if the table has any.
pub(crate) fn evolve_table_config_to_schema(
    table_config: &TableConfiguration,
    target: &StructType,
    physical_clustering_columns: Option<&[ColumnName]>,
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

    let requires_nested_ids = requires_nested_ids(table_config);
    // Start above all IDs in the target, so that a new ID is not equal to an ID that the caller
    // supplied.
    let mut assigner = ColumnMappingAssigner {
        max_id: current_max_column_id.max(find_max_column_id_in_schema(target).unwrap_or(0)),
        assign_nested_ids: requires_nested_ids,
    };
    let target = assigner.transform_struct(target)?;

    let diff = SchemaDiff::new(&current, &target)
        .map_err(|e| KernelError::schema(format!("Invalid target schema: {e}")))?;
    let context = ValidationContext::try_new(
        table_config,
        &current,
        physical_clustering_columns,
        current_max_column_id,
        requires_nested_ids,
    )?;
    let type_changes = validate_schema_diff(&context, &diff)?;

    let mut reconciler = AnnotationReconciler::new(&current, type_changes)?;
    let evolved_schema = Arc::new(reconciler.transform_struct(&target)?.into_owned());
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

/// Gives a column mapping ID and a physical name to each field that has neither. A field
/// that has only one of them causes an error. If `assign_nested_ids` is `true`, array and map
/// fields also get nested IDs.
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
                // The assignment also covers the fields in the subtree. A partial annotation in
                // the subtree must cause an error, so examine the subtree first.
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
        // The fields in a variant do not have column mapping annotations.
        Ok(Cow::Borrowed(stype))
    }

    fn transform_file(&mut self, stype: &'a StructType) -> KernelResult<Cow<'a, StructType>> {
        // The fields in a file type do not have column mapping annotations.
        // `try_assign_flat_column_mapping_info` reserves the IDs of these fields.
        Ok(Cow::Borrowed(stype))
    }
}

fn partial_annotation_error(field: &StructField) -> KernelError {
    KernelError::schema(format!(
        "Field '{}' must have both a column mapping ID and a physical name, or neither",
        field.name()
    ))
}

// === Validation ===

/// The table state that [`validate_schema_diff`] uses.
struct ValidationContext<'a> {
    column_mapping_mode: ColumnMappingMode,
    /// `true` if each array or map field must have nested IDs.
    requires_nested_ids: bool,
    /// Lowercase names of the partition columns.
    partition_columns: HashSet<String>,
    /// Logical paths of the clustering columns in the current schema.
    clustering_columns: Vec<ColumnName>,
    stats_columns: &'a [ColumnName],
    has_check_constraints: bool,
    /// `true` if the protocol supports `allowColumnDefaults`.
    column_defaults_supported: bool,
    type_widening_enabled: bool,
    /// `true` if the protocol supports `icebergCompatV1` or `icebergCompatV2`. Then only the type
    /// changes that Iceberg V2 allows are valid.
    iceberg_widenings_only: bool,
    current_max_column_id: i64,
    /// All physical names in the current schema, at all levels.
    current_physical_names: HashSet<&'a str>,
}

impl<'a> ValidationContext<'a> {
    fn try_new(
        table_config: &'a TableConfiguration,
        current: &'a StructType,
        physical_clustering_columns: Option<&[ColumnName]>,
        current_max_column_id: i64,
        requires_nested_ids: bool,
    ) -> KernelResult<Self> {
        let column_mapping_mode = table_config.column_mapping_mode();
        let clustering_columns = physical_clustering_columns
            .unwrap_or_default()
            .iter()
            .map(|physical| {
                physical_to_logical_column_name_and_type(current, physical, column_mapping_mode)
                    .map(|(logical, _)| logical)
            })
            .collect::<KernelResult<_>>()?;
        let mut current_physical_names = HashSet::new();
        try_for_each_schema_field(current, &mut |field| {
            current_physical_names.insert(field.physical_name(column_mapping_mode));
            Ok(())
        })?;
        Ok(Self {
            column_mapping_mode,
            requires_nested_ids,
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
            column_defaults_supported: table_config
                .is_feature_supported(&TableFeature::AllowColumnDefaults),
            type_widening_enabled: table_config.is_feature_enabled(&TableFeature::TypeWidening)
                || table_config.is_feature_enabled(&TableFeature::TypeWideningPreview),
            iceberg_widenings_only: table_config
                .is_feature_supported(&TableFeature::IcebergCompatV1)
                || table_config.is_feature_supported(&TableFeature::IcebergCompatV2),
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

/// New `delta.typeChanges` entries, keyed by the column mapping ID of the field that records them.
type TypeChanges = HashMap<i64, Vec<serde_json::Value>>;

/// Validates each change in `diff` and stops at the first error. Returns the new
/// `delta.typeChanges` entries.
///
/// Updated fields come first, because a field that moves into an added struct also has an
/// added ancestor, and the caller must get the error about the move.
fn validate_schema_diff(
    context: &ValidationContext<'_>,
    diff: &SchemaDiff,
) -> KernelResult<TypeChanges> {
    let mut type_changes = TypeChanges::new();
    let mut new_ids = HashSet::new();
    for update in &diff.updated_fields {
        validate_updated_field(context, update, &mut type_changes)?;
    }
    for removed in &diff.removed_fields {
        validate_removed_field(context, removed)?;
    }
    for added in &diff.added_fields {
        validate_added_field(context, added, &mut new_ids)?;
    }
    Ok(type_changes)
}

/// Validates an added field and its subtree. Adds each new ID to `new_ids`.
fn validate_added_field(
    context: &ValidationContext<'_>,
    added: &FieldChange,
    new_ids: &mut HashSet<i64>,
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
        validate_added_field_annotations(context, path, field, new_ids)
    })
}

fn validate_added_field_annotations(
    context: &ValidationContext<'_>,
    path: &ColumnName,
    field: &StructField,
    new_ids: &mut HashSet<i64>,
) -> KernelResult<()> {
    let name = field.name();
    for id in [column_mapping_id(field)?]
        .into_iter()
        .chain(nested_ids(field)?)
    {
        require!(
            id > context.current_max_column_id,
            KernelError::schema(format!(
                "Cannot add column '{name}' under '{path}': ID {id} must be greater than the \
                 table's current maximum column ID {}",
                context.current_max_column_id
            ))
        );
        require!(
            new_ids.insert(id),
            KernelError::schema(format!(
                "Cannot add column '{name}' under '{path}': ID {id} is used more than once"
            ))
        );
    }
    if context.requires_nested_ids {
        let expected = nested_id_slot_count(field.data_type());
        let found = nested_id_entries(field, &ColumnMetadataKey::ColumnMappingNestedIds)?.len();
        require!(
            found == expected,
            KernelError::schema(format!(
                "Cannot add column '{name}' under '{path}': the table requires nested IDs in `{}`. \
                 Expected {expected} entries, found {found}",
                ColumnMetadataKey::ColumnMappingNestedIds.as_ref()
            ))
        );
    }
    // `ColumnMappingAssigner` makes sure that the field has a physical name.
    let physical = field.physical_name(context.column_mapping_mode);
    require!(
        !context.current_physical_names.contains(physical),
        KernelError::schema(format!(
            "Cannot add column '{name}' under '{path}': physical name '{physical}' is already \
             used by the table schema"
        ))
    );
    if let Some(key) = field
        .metadata()
        .keys()
        .find(|key| is_rejected_on_add(key.as_str()))
    {
        return Err(KernelError::schema(format!(
            "Cannot add column '{name}' under '{path}': metadata annotation '{key}' is not \
             supported on added columns"
        )));
    }
    Ok(())
}

fn validate_removed_field(
    context: &ValidationContext<'_>,
    removed: &FieldChange,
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
    context: &ValidationContext<'_>,
    update: &FieldUpdate,
    type_changes: &mut TypeChanges,
) -> KernelResult<()> {
    let path = &update.path;
    for change in &update.change_types {
        match change {
            FieldChangeType::ParentChanged => {
                return Err(KernelError::schema(format!(
                    "Cannot move column '{path}' to a different parent field"
                )));
            }
            FieldChangeType::Renamed => validate_rename(context, update)?,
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
                let entries = validate_type_change(context, update)?;
                if !entries.is_empty() {
                    type_changes.insert(column_mapping_id(&update.after)?, entries);
                }
            }
            // `AnnotationReconciler` examines the annotations of all fields that stay, including
            // changes that the diff does not show.
            FieldChangeType::MetadataChanged => validate_current_default(context, update)?,
            FieldChangeType::NullabilityLoosened
            | FieldChangeType::ContainerNullabilityLoosened => {}
        }
    }
    Ok(())
}

/// A table that does not support `allowColumnDefaults` cannot get a new or a changed default.
/// Removing a default is always allowed.
fn validate_current_default(
    context: &ValidationContext<'_>,
    update: &FieldUpdate,
) -> KernelResult<()> {
    let key = ColumnMetadataKey::CurrentDefault;
    let after = update.after.get_config_value(&key);
    require!(
        context.column_defaults_supported
            || after.is_none()
            || after == update.before.get_config_value(&key),
        KernelError::schema(format!(
            "Cannot set a default value on column '{}': the table does not support \
             allowColumnDefaults",
            update.path
        ))
    );
    Ok(())
}

fn validate_rename(context: &ValidationContext<'_>, update: &FieldUpdate) -> KernelResult<()> {
    let before = update.before.name();
    let after = update.after.name();
    // `update.path` has the new name. Table properties use the current name.
    let before_path = match update.path.parent() {
        Some(parent) => parent.join(&ColumnName::new([before])),
        None => ColumnName::new([before]),
    };
    require!(
        !context.is_partition_column(&before_path),
        KernelError::schema(format!(
            "Cannot rename partition column '{before_path}' to '{after}'"
        ))
    );
    require!(
        !context.contains_stats_column(&before_path),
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
    Ok(())
}

/// Validates the type change of a field. Returns the `delta.typeChanges` entries to record.
fn validate_type_change(
    context: &ValidationContext<'_>,
    update: &FieldUpdate,
) -> KernelResult<Vec<serde_json::Value>> {
    let path = &update.path;
    let mut widenings = Vec::new();
    collect_widenings(
        update.before.data_type(),
        update.after.data_type(),
        context.iceberg_widenings_only,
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
    Ok(widenings)
}

/// Walks `before` and `after` through arrays and maps and adds a `delta.typeChanges` entry
/// to `out` for each widened primitive type. Returns the first pair of types that is not a
/// widening. If `iceberg_only` is `true`, Iceberg V2 must also allow the widening. The walk stops
/// at structs, because [`SchemaDiff`] compares their fields.
fn collect_widenings<'t>(
    before: &'t DataType,
    after: &'t DataType,
    iceberg_only: bool,
    field_path: &mut Vec<&'static str>,
    out: &mut Vec<serde_json::Value>,
) -> std::result::Result<(), (&'t DataType, &'t DataType)> {
    match (before, after) {
        (DataType::Struct(_), DataType::Struct(_)) => Ok(()),
        (DataType::Array(b), DataType::Array(a)) => {
            field_path.push("element");
            collect_widenings(
                b.element_type(),
                a.element_type(),
                iceberg_only,
                field_path,
                out,
            )?;
            field_path.pop();
            Ok(())
        }
        (DataType::Map(b), DataType::Map(a)) => {
            field_path.push("key");
            collect_widenings(b.key_type(), a.key_type(), iceberg_only, field_path, out)?;
            field_path.pop();
            field_path.push("value");
            collect_widenings(
                b.value_type(),
                a.value_type(),
                iceberg_only,
                field_path,
                out,
            )?;
            field_path.pop();
            Ok(())
        }
        (b, a) if b == a => Ok(()),
        (DataType::Primitive(from), DataType::Primitive(to))
            if is_legal_widening(from, to)
                && (!iceberg_only || is_iceberg_allowed_type_change(before, after)) =>
        {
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

/// Returns `true` if Kernel accepts the change from `from` to `to` as a type widening. The two
/// types must be different.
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
        // The scale cannot decrease, and the number of integer digits cannot decrease.
        (PrimitiveType::Decimal(from), PrimitiveType::Decimal(to)) => {
            to.scale() >= from.scale()
                && to.precision() - to.scale() >= from.precision() - from.scale()
        }
        _ => false,
    }
}

// === Schema construction ===

/// Makes the new schema from the target schema. On each field that stays, it keeps the current
/// protected annotations and adds the new `delta.typeChanges` entries.
struct AnnotationReconciler<'c> {
    current_by_id: HashMap<i64, &'c StructField>,
    type_changes: TypeChanges,
}

impl<'c> AnnotationReconciler<'c> {
    fn new(current: &'c StructType, type_changes: TypeChanges) -> KernelResult<Self> {
        let mut current_by_id = HashMap::new();
        try_for_each_schema_field(current, &mut |field| {
            current_by_id.insert(column_mapping_id(field)?, field);
            Ok(())
        })?;
        Ok(Self {
            current_by_id,
            type_changes,
        })
    }

    /// Returns `target` with the protected annotations resolved, or `None` if nothing changes.
    /// The target can omit an annotation or give its current value. For `delta.typeChanges`, it
    /// can also give the history with the new entries.
    fn reconcile(&mut self, target: &StructField) -> KernelResult<Option<StructField>> {
        let id = column_mapping_id(target)?;
        let Some(current) = self.current_by_id.get(&id) else {
            // This is an added field. Validation examined its annotations.
            return Ok(None);
        };
        let new_type_changes = self.type_changes.remove(&id).unwrap_or_default();
        let mut metadata = target.metadata().clone();
        for key in protected_annotation_keys() {
            // The collation paths start with the name of the field, so a rename changes them.
            let current_value = if key == ColumnMetadataKey::Collations.as_ref() {
                rename_collation_paths(current.metadata().get(key), current.name(), target.name())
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

/// Returns the `__COLLATIONS` annotation with the field name `from` replaced by `to` at the start
/// of each path.
fn rename_collation_paths(
    collations: Option<&MetadataValue>,
    from: &str,
    to: &str,
) -> Option<MetadataValue> {
    let Some(MetadataValue::Other(serde_json::Value::Object(paths))) = collations else {
        return collations.cloned();
    };
    let renamed = paths
        .iter()
        .map(|(path, identifier)| {
            let path = path
                .strip_prefix(from)
                .map_or_else(|| path.clone(), |suffix| format!("{to}{suffix}"));
            (path, identifier.clone())
        })
        .collect();
    Some(MetadataValue::Other(serde_json::Value::Object(renamed)))
}

/// Returns the current `delta.typeChanges` history with `new_entries` added at the end. Returns
/// `None` if there is no history and no new entry.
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

// === Helpers ===

/// Returns the keys of all protected annotations.
fn protected_annotation_keys() -> impl Iterator<Item = &'static str> {
    PROTECTED_ANNOTATIONS
        .iter()
        .map(|key| key.as_ref())
        .chain([EXISTS_DEFAULT])
}

/// Returns `true` if an added field cannot have the annotation `key`.
fn is_rejected_on_add(key: &str) -> bool {
    key == EXISTS_DEFAULT
        || REJECTED_ON_ADD
            .iter()
            .any(|rejected| rejected.as_ref() == key)
}

/// Returns the column mapping ID of `field`. [`SchemaDiff::new`] makes sure that each field has
/// an ID, so an error here is an internal error.
fn column_mapping_id(field: &StructField) -> KernelResult<i64> {
    field.column_mapping_id().ok_or_else(|| {
        KernelError::internal_error(format!("Field '{}' has no column mapping ID", field.name()))
    })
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

/// Returns the number of nested IDs that a field of type `data_type` needs: one for each array
/// element, map key, and map value, down to the next struct.
fn nested_id_slot_count(data_type: &DataType) -> usize {
    match data_type {
        DataType::Array(array) => 1 + nested_id_slot_count(array.element_type()),
        DataType::Map(map) => {
            2 + nested_id_slot_count(map.key_type()) + nested_id_slot_count(map.value_type())
        }
        _ => 0,
    }
}

/// Returns the nested IDs of `field`, from all nested-ID annotations.
fn nested_ids(field: &StructField) -> KernelResult<Vec<i64>> {
    let mut ids = Vec::new();
    for key in NESTED_ID_ANNOTATIONS {
        ids.extend(nested_id_entries(field, key)?);
    }
    Ok(ids)
}

/// Returns the IDs in the nested-ID annotation `key` of `field`. Returns no IDs if `field` does
/// not have the annotation.
fn nested_id_entries(field: &StructField, key: &ColumnMetadataKey) -> KernelResult<Vec<i64>> {
    let Some(value) = field.get_config_value(key) else {
        return Ok(Vec::new());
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
    entries
        .values()
        .map(|id| id.as_i64().ok_or_else(invalid))
        .collect()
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
    use serde_json::json;

    use super::*;
    use crate::schema::{ArrayType, DecimalType, MapType};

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
        collect_widenings(&before, &after, false, &mut Vec::new(), &mut entries).unwrap();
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
        let err = collect_widenings(&before, &after, false, &mut Vec::new(), &mut Vec::new());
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

    #[rstest]
    #[case::not_an_object(MetadataValue::from("x"))]
    #[case::id_is_not_a_number(MetadataValue::Other(json!({ "c.element": "x" })))]
    fn invalid_nested_id_annotations_are_rejected(#[case] value: MetadataValue) {
        // GIVEN a nested ID annotation that is not an object of numbers
        let field = field_with_id(1, &[])
            .add_metadata([(ColumnMetadataKey::ColumnMappingNestedIds.as_ref(), value)]);

        // WHEN Kernel reads the nested IDs
        let result = nested_ids(&field);

        // THEN Kernel rejects the annotation
        assert!(matches!(result, Err(KernelError::Schema(m)) if m.contains("invalid")));
    }

    #[rstest]
    #[case::omitted_default_is_removed(&[], None)]
    #[case::same_default_is_kept(&[("CURRENT_DEFAULT", "'a'")], Some("'a'"))]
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

    #[test]
    fn omitted_exists_default_is_kept() {
        let field = reconcile(&[(EXISTS_DEFAULT, "'a'")], &[]).unwrap();
        assert_eq!(
            field.metadata().get(EXISTS_DEFAULT),
            Some(&MetadataValue::from("'a'"))
        );
    }

    #[test]
    fn changed_exists_default_is_rejected() {
        let result = reconcile(&[(EXISTS_DEFAULT, "'a'")], &[(EXISTS_DEFAULT, "'b'")]);
        assert!(
            matches!(result, Err(KernelError::Schema(message)) if message.contains(EXISTS_DEFAULT))
        );
    }

    fn validation_context(
        stats_columns: &[ColumnName],
        has_check_constraints: bool,
    ) -> ValidationContext<'_> {
        ValidationContext {
            column_mapping_mode: ColumnMappingMode::Name,
            requires_nested_ids: false,
            partition_columns: HashSet::new(),
            clustering_columns: Vec::new(),
            stats_columns,
            has_check_constraints,
            column_defaults_supported: false,
            type_widening_enabled: false,
            iceberg_widenings_only: false,
            current_max_column_id: 1,
            current_physical_names: HashSet::new(),
        }
    }

    #[rstest]
    #[case::stats_column(true, false, "delta.dataSkippingStatsColumns")]
    #[case::check_constraints(false, true, "CHECK constraints")]
    fn dropping_a_protected_column_is_rejected(
        #[case] in_stats_columns: bool,
        #[case] has_check_constraints: bool,
        #[case] error_contains: &str,
    ) {
        // GIVEN a table that names column `c` in its stats columns, or has CHECK constraints
        let stats_columns = if in_stats_columns {
            vec![ColumnName::new(["c"])]
        } else {
            Vec::new()
        };
        let context = validation_context(&stats_columns, has_check_constraints);
        let removed = FieldChange {
            field: field_with_id(1, &[]),
            path: ColumnName::new(["c"]),
        };

        // WHEN the column is dropped
        let result = validate_removed_field(&context, &removed);

        // THEN the drop is rejected
        let error = result.unwrap_err().to_string();
        assert!(error.contains(error_contains), "{error}");
    }

    #[rstest]
    #[case::stats_column(true, false, "delta.dataSkippingStatsColumns")]
    #[case::check_constraints(false, true, "CHECK constraints")]
    fn renaming_a_protected_column_is_rejected(
        #[case] in_stats_columns: bool,
        #[case] has_check_constraints: bool,
        #[case] error_contains: &str,
    ) {
        // GIVEN a table that names column `c` in its stats columns, or has CHECK constraints
        let stats_columns = if in_stats_columns {
            vec![ColumnName::new(["c"])]
        } else {
            Vec::new()
        };
        let context = validation_context(&stats_columns, has_check_constraints);
        let update = FieldUpdate {
            before: field_with_id(1, &[]),
            after: field_with_id(1, &[]).with_name("d"),
            path: ColumnName::new(["d"]),
            change_types: vec![FieldChangeType::Renamed],
        };

        // WHEN the column is renamed
        let result = validate_rename(&context, &update);

        // THEN the rename is rejected
        let error = result.unwrap_err().to_string();
        assert!(error.contains(error_contains), "{error}");
    }

    fn collated_field(name: &str, collations: serde_json::Value) -> StructField {
        field_with_id(1, &[]).with_name(name).add_metadata([(
            ColumnMetadataKey::Collations.as_ref(),
            MetadataValue::Other(collations),
        )])
    }

    fn reconcile_collations(
        current: StructField,
        target: StructField,
    ) -> KernelResult<Option<MetadataValue>> {
        let current = StructType::try_new([current]).unwrap();
        let target = StructType::try_new([target]).unwrap();
        let mut reconciler = AnnotationReconciler::new(&current, TypeChanges::new())?;
        let schema = reconciler.transform_struct(&target)?.into_owned();
        Ok(schema
            .fields()
            .next()
            .unwrap()
            .get_config_value(&ColumnMetadataKey::Collations)
            .cloned())
    }

    #[test]
    fn existing_type_changes_that_are_not_an_array_are_rejected() {
        // GIVEN a `delta.typeChanges` annotation that is not an array
        let current = MetadataValue::from("not an array");

        // WHEN a type change is appended
        let result = append_type_changes(Some(&current), &[json!({"fromType": "integer"})]);

        // THEN Kernel rejects the annotation
        assert!(matches!(result, Err(KernelError::Schema(m)) if m.contains("not an array")));
    }

    #[rstest]
    #[case::paths_have_the_new_name(json!({ "d": "ICU.sv", "d.element": "ICU.de" }), true)]
    #[case::omitted(serde_json::Value::Null, true)]
    #[case::paths_have_the_old_name(json!({ "c": "ICU.sv", "c.element": "ICU.de" }), false)]
    #[case::changed_collation(json!({ "d": "ICU.fr", "d.element": "ICU.de" }), false)]
    fn renaming_a_field_renames_its_collation_paths(
        #[case] target_collations: serde_json::Value,
        #[case] accepted: bool,
    ) {
        let current = collated_field("c", json!({ "c": "ICU.sv", "c.element": "ICU.de" }));
        let target = if target_collations.is_null() {
            field_with_id(1, &[]).with_name("d")
        } else {
            collated_field("d", target_collations)
        };

        let result = reconcile_collations(current, target);
        if accepted {
            assert_eq!(
                result.unwrap(),
                Some(MetadataValue::Other(
                    json!({ "d": "ICU.sv", "d.element": "ICU.de" })
                ))
            );
        } else {
            assert!(matches!(result, Err(KernelError::Schema(_))));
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
        let result = collect_widenings(&before, &after, true, &mut Vec::new(), &mut Vec::new());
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
    #[case::omitted_with_history(Some(json!([old_entry()])), None, Some(json!([old_entry(), new_entry()])))]
    #[case::current_history(Some(json!([old_entry()])), Some(json!([old_entry()])), Some(json!([old_entry(), new_entry()])))]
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
        let current = StructType::try_new([field_with_history(current_history)]).unwrap();
        let target = StructType::try_new([field_with_history(target_history)]).unwrap();
        let mut reconciler =
            AnnotationReconciler::new(&current, TypeChanges::from([(1, vec![new_entry()])]))
                .unwrap();

        let result = reconciler.transform_struct(&target);
        match expected {
            Some(history) => {
                let schema = result.unwrap().into_owned();
                let field = schema.fields().next().unwrap();
                assert_eq!(
                    field.get_config_value(&ColumnMetadataKey::TypeChanges),
                    Some(&MetadataValue::Other(history))
                );
            }
            None => assert!(matches!(result, Err(KernelError::Schema(_)))),
        }
    }
}
