//! Reads, checks, and appends the type changes a table records in `delta.typeChanges` column
//! metadata.
//! A table that records a change that isn't a type widening the protocol allows fails to load.
//! [`is_column_type_change_allowed`] decides at analysis time whether a column's type can change.

use std::collections::HashSet;
use std::sync::Arc;

use serde::de::Error as _;
use serde::{Deserialize, Deserializer};

use crate::error::DeltaError;
use crate::expressions::ColumnName;
use crate::schema::PrimitiveType::{
    Byte, Date, Decimal, Double, Float, Integer, Long, Short, TimestampNtz,
};
use crate::schema::compare::SchemaComparison as _;
use crate::schema::{
    ColumnMetadataKey, DataType, DecimalType, MetadataValue, SchemaRef, StructField, StructType,
};
use crate::table_configuration::TableConfiguration;
use crate::table_features::{TableFeature, is_iceberg_allowed_type_change};
use crate::transaction::SchemaOperation;
use crate::transforms::{SchemaTransform, transform_output_type};
use crate::utils::require;
use crate::{KernelError, KernelResult, Result};

#[cfg(test)]
mod tests;

/// One recorded type change of a struct field, as stored in `delta.typeChanges`.
#[derive(serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TypeChange {
    #[serde(deserialize_with = "deserialize_type_name")]
    pub from_type: DataType,
    #[serde(deserialize_with = "deserialize_type_name")]
    pub to_type: DataType,
    /// Path to the changed array element or map key or value inside the field, such as `element`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub field_path: Option<String>,
}

/// Returns whether the type widening protocol allows changing a column from `from` to `to`.
pub(crate) fn is_allowed_type_change(from: &DataType, to: &DataType) -> bool {
    if from == to {
        return true;
    }
    let (DataType::Primitive(from), DataType::Primitive(to)) = (from, to) else {
        return false;
    };
    // The protocol allows `decimal(p, s)` -> `decimal(p + k1, s + k2)` where `k1 >= k2 >= 0`.
    let widens = |to: &DecimalType, precision: u8, scale: u8| {
        let k1 = i16::from(to.precision()) - i16::from(precision);
        let k2 = i16::from(to.scale()) - i16::from(scale);
        k1 >= k2 && k2 >= 0
    };
    match (from, to) {
        (Byte, Short | Integer | Long) | (Short, Integer | Long) | (Integer, Long) => true,
        (Float, Double) | (Date, TimestampNtz) | (Byte | Short | Integer, Double) => true,
        (Decimal(from), Decimal(to)) => widens(to, from.precision(), from.scale()),
        (Byte | Short | Integer, Decimal(to)) => widens(to, 10, 0),
        (Long, Decimal(to)) => widens(to, 20, 0),
        _ => false,
    }
}

/// Returns whether the table allows changing a column's type from `old_type` to `new_type`: stable
/// type widening is enabled, [`is_allowed_type_change`] allows the change, and no Iceberg feature
/// the protocol supports rejects it (see [`iceberg_feature_rejecting`]). It trusts the caller's
/// `old_type`.
pub(crate) fn is_column_type_change_allowed(
    table_config: &TableConfiguration,
    old_type: &DataType,
    new_type: &DataType,
) -> bool {
    is_widening_allowed(table_config, old_type, new_type)
        && iceberg_feature_rejecting(table_config, old_type, new_type).is_none()
}

/// [`is_column_type_change_allowed`] without the Iceberg limit.
fn is_widening_allowed(
    table_config: &TableConfiguration,
    old_type: &DataType,
    new_type: &DataType,
) -> bool {
    table_config.is_feature_enabled(&TableFeature::TypeWidening)
        && is_allowed_type_change(old_type, new_type)
}

/// Returns the IcebergCompat or icebergNativeV4 feature that rejects changing a column from
/// `old_type` to `new_type`, if the protocol supports one. Such tables allow only the widenings
/// Iceberg schema evolution allows, as the type widening protocol requires.
fn iceberg_feature_rejecting(
    table_config: &TableConfiguration,
    old_type: &DataType,
    new_type: &DataType,
) -> Option<TableFeature> {
    if old_type == new_type || is_iceberg_allowed_type_change(old_type, new_type) {
        return None;
    }
    [
        TableFeature::IcebergCompatV1,
        TableFeature::IcebergCompatV2,
        TableFeature::IcebergCompatV3,
        TableFeature::IcebergNativeV4Preview,
        TableFeature::IcebergNativeV4,
        TableFeature::IcebergNativeV4Dev,
    ]
    .into_iter()
    .find(|feature| table_config.is_feature_supported(feature))
}

/// A change of an existing column's type that a transaction records and commits.
#[derive(Debug)]
pub(crate) struct StagedTypeChange {
    column: ColumnName,
    from_type: DataType,
    to_type: DataType,
}

/// Validates the [`SchemaOperation::ChangeType`] operations of existing columns, which must be
/// primitive and pass [`TableConfiguration::is_schema_operation_allowed`], and returns the changes
/// to record. Must run after the operations are applied, which checks each column's `old_type`.
///
/// A change that only a supported Iceberg feature rejects fails with a schema error naming the
/// feature. Any other rejected change fails with `DELTA_UNSUPPORTED_ALTER_TABLE_CHANGE_COL_OP`.
pub(crate) fn stage_type_changes(
    table_config: &TableConfiguration,
    operations: &[SchemaOperation],
) -> Result<Vec<StagedTypeChange>> {
    let mut schema = DataType::from(Arc::unwrap_or_clone(table_config.logical_schema()));
    let mut changed_columns = HashSet::new();
    let mut staged = Vec::new();
    for operation in operations {
        let SchemaOperation::ChangeType {
            column,
            old_type,
            new_type,
        } = operation
        else {
            continue;
        };
        let lowered: Vec<_> = column
            .path()
            .iter()
            .map(|name| name.to_lowercase())
            .collect();
        require!(
            changed_columns.insert(lowered),
            KernelError::schema(format!(
                "Cannot change the type of column '{column}' more than once in a transaction"
            ))
            .into()
        );
        // A column the transaction adds has no older values to widen.
        if schema.type_at_path(column.path()).is_err() {
            continue;
        }
        let allowed = matches!(old_type, DataType::Primitive(_))
            && is_widening_allowed(table_config, old_type, new_type);
        if !allowed {
            let field_path = column.to_string();
            return Err(DeltaError::unsupported_alter_table_change_col_op(
                &field_path,
                old_type,
                new_type,
                None,
            )
            .into());
        }
        if let Some(feature) = iceberg_feature_rejecting(table_config, old_type, new_type) {
            return Err(KernelError::schema(format!(
                "{feature} does not support type change on field '{column}': {old_type} -> \
                 {new_type}"
            ))
            .into());
        }
        if old_type != new_type {
            staged.push(StagedTypeChange {
                column: column.clone(),
                from_type: old_type.clone(),
                to_type: new_type.clone(),
            });
        }
    }
    Ok(staged)
}

/// Appends each staged change to `delta.typeChanges` of the nearest struct field enclosing its
/// column in `schema`, so readers widen values in older files.
pub(crate) fn record_type_changes(
    schema: SchemaRef,
    staged: &[StagedTypeChange],
) -> KernelResult<SchemaRef> {
    if staged.is_empty() {
        return Ok(schema);
    }
    let mut root = DataType::from(Arc::unwrap_or_clone(schema));
    for change in staged {
        record_type_change(&mut root, change)?;
    }
    let DataType::Struct(schema) = root else {
        return Err(KernelError::internal_error("schema root changed type"));
    };
    Ok(Arc::new(*schema))
}

fn record_type_change(schema: &mut DataType, change: &StagedTypeChange) -> KernelResult<()> {
    let (column, path) = (&change.column, change.column.path());
    // Segments after the nearest struct field are array and map positions.
    let field_len = (1..=path.len())
        .rev()
        .find(|len| {
            matches!(
                schema.type_at_path(&path[..len - 1]),
                Ok(DataType::Struct(_))
            )
        })
        .ok_or_else(|| KernelError::internal_error(format!("column '{column}' is not a field")))?;
    let (name, parent) = (path[field_len - 1].to_lowercase(), &path[..field_len - 1]);
    let field = schema
        .struct_at_path(parent)?
        .field_map_mut()
        .values_mut()
        .find(|field| field.name().to_lowercase() == name)
        .ok_or_else(|| KernelError::internal_error(format!("column '{column}' is not a field")))?;
    let type_change = TypeChange {
        from_type: change.from_type.clone(),
        to_type: change.to_type.clone(),
        field_path: (field_len < path.len()).then(|| path[field_len..].join(".")),
    };
    let type_change = serde_json::to_value(type_change).map_err(KernelError::from)?;
    let key = ColumnMetadataKey::TypeChanges.as_ref();
    let metadata = &mut Arc::make_mut(field).metadata;
    match metadata.get_mut(key) {
        Some(MetadataValue::Other(serde_json::Value::Array(changes))) => changes.push(type_change),
        Some(other) => {
            return Err(KernelError::schema(format!(
                "Field '{}' has a non-array `{key}` annotation: {other}",
                ColumnName::new(&path[..field_len])
            )));
        }
        None => {
            metadata.insert(key.into(), MetadataValue::Other(vec![type_change].into()));
        }
    }
    Ok(())
}

/// Checks that the column types that differ between the `read` and `committed` schemas are
/// exactly the `staged` type changes. Only [`SchemaOperation::ChangeType`] changes types, so a
/// mismatch is a Kernel bug.
pub(crate) fn check_staged_type_changes(
    read: &StructType,
    committed: &StructType,
    staged: &[StagedTypeChange],
) -> KernelResult<()> {
    let mut expected = DataType::from(read.clone());
    for change in staged {
        *expected
            .type_at_path(change.column.path())
            .map_err(|e| KernelError::internal_error(format!("staged type change: {e}")))? =
            change.to_type.clone();
    }
    let committed = DataType::from(committed.clone());
    expected
        .can_read_as_without_type_widening(&committed)
        .map_err(|e| {
            KernelError::internal_error(format!(
                "the committed schema doesn't match the staged type changes: {e}"
            ))
        })
}

/// Fails with `DELTA_UNSUPPORTED_TYPE_CHANGE_IN_SCHEMA` if the table records a change that isn't a
/// type widening the protocol allows.
pub(crate) fn validate_type_changes_readable(table_config: &TableConfiguration) -> Result<()> {
    let Some((owning_path, change)) =
        check_recorded_type_changes(table_config, is_allowed_type_change)?
    else {
        return Ok(());
    };
    let field_path = match &change.field_path {
        Some(path) => owning_path.join(&ColumnName::from_naive_str_split(path)),
        None => owning_path,
    };
    let field_name = field_path.to_string();
    let source = KernelError::UnsupportedTypeChange {
        field_path,
        from_type: Box::new(change.from_type.clone()),
        to_type: Box::new(change.to_type.clone()),
    };
    Err(DeltaError::unsupported_type_change_in_schema(
        &field_name,
        &change.from_type,
        &change.to_type,
        Some(Box::new(source)),
    )
    .into())
}

/// Checks the recorded type changes against `is_allowed`. Returns a change it rejects, with the
/// path of the field that records it, or a schema error if an annotation is malformed. Returns
/// `None` if the table doesn't support type widening.
pub(crate) fn check_recorded_type_changes(
    tc: &TableConfiguration,
    is_allowed: impl Fn(&DataType, &DataType) -> bool,
) -> KernelResult<Option<(ColumnName, TypeChange)>> {
    if !supports_type_widening(tc) {
        return Ok(None);
    }
    let mut walker = TypeChangeWalker {
        path: Vec::new(),
        is_allowed,
        rejected: None,
    };
    walker.transform_struct(tc.logical_schema_ref())?;
    Ok(walker.rejected)
}

fn supports_type_widening(tc: &TableConfiguration) -> bool {
    tc.is_feature_supported(&TableFeature::TypeWidening)
        || tc.is_feature_supported(&TableFeature::TypeWideningPreview)
}

fn deserialize_type_name<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<DataType, D::Error> {
    let name = String::deserialize(deserializer)?;
    parse_type_name(&name)
        .ok_or_else(|| D::Error::custom(format!("'{name}' is not a primitive type name")))
}

/// Parses a recorded type name as Spark SQL parses a primitive type: names ignore case and may use
/// Spark's aliases, `decimal` takes zero, one or two arguments, and `char(n)` and `varchar(n)` read
/// as `string`.
fn parse_type_name(name: &str) -> Option<DataType> {
    let name = name.trim().to_lowercase();
    let (name, args) = match name.split_once('(') {
        Some((name, args)) => {
            let args = (args.strip_suffix(')')?.split(','))
                .map(|arg| arg.trim().parse::<u32>().ok())
                .collect::<Option<Vec<_>>>()?;
            (name.trim_end(), args)
        }
        None => (name.as_str(), Vec::new()),
    };
    let data_type = match (name, args.as_slice()) {
        ("tinyint" | "byte", []) => DataType::BYTE,
        ("smallint" | "short", []) => DataType::SHORT,
        ("int" | "integer", []) => DataType::INTEGER,
        ("bigint" | "long", []) => DataType::LONG,
        ("float" | "real", []) => DataType::FLOAT,
        ("double", []) => DataType::DOUBLE,
        ("boolean", []) => DataType::BOOLEAN,
        ("string", []) | ("char" | "character" | "varchar", [_]) => DataType::STRING,
        ("binary", []) => DataType::BINARY,
        ("date", []) => DataType::DATE,
        ("timestamp" | "timestamp_ltz", []) => DataType::TIMESTAMP,
        ("timestamp_ntz", []) => DataType::TIMESTAMP_NTZ,
        ("decimal" | "dec" | "numeric", [] | [_] | [_, _]) => {
            let precision = u8::try_from(args.first().copied().unwrap_or(10)).ok()?;
            let scale = u8::try_from(args.get(1).copied().unwrap_or(0)).ok()?;
            DataType::decimal(precision, scale).ok()?
        }
        _ => return None,
    };
    Some(data_type)
}

struct TypeChangeWalker<F> {
    path: Vec<String>,
    is_allowed: F,
    rejected: Option<(ColumnName, TypeChange)>,
}

impl<F: Fn(&DataType, &DataType) -> bool> TypeChangeWalker<F> {
    fn visit_field_type_changes(&mut self, field: &StructField) -> KernelResult<()> {
        let type_changes_key = ColumnMetadataKey::TypeChanges.as_ref();
        let Some(metadata) = field.metadata().get(type_changes_key) else {
            return Ok(());
        };
        let path = ColumnName::new(&self.path[..]);
        let MetadataValue::Other(value) = metadata else {
            return Err(KernelError::schema(format!(
                "Field '{path}' has a non-array `{type_changes_key}` annotation: \
                 {metadata}"
            )));
        };
        let type_changes: Vec<TypeChange> = serde_json::from_value(value.clone()).map_err(|e| {
            KernelError::schema(format!(
                "Field '{path}' has an invalid `{type_changes_key}` annotation: {e}"
            ))
        })?;
        let rejected = (type_changes.into_iter())
            .find(|change| !(self.is_allowed)(&change.from_type, &change.to_type));
        if let Some(change) = rejected {
            self.rejected = Some((path, change));
        }
        Ok(())
    }

    fn visit_nested(&mut self, segment: &str, data_type: &DataType) -> KernelResult<()> {
        self.path.push(segment.to_string());
        let result = self.transform(data_type);
        self.path.pop();
        result
    }
}

impl<'a, F: Fn(&DataType, &DataType) -> bool> SchemaTransform<'a> for TypeChangeWalker<F> {
    transform_output_type!(|'a, T| KernelResult<()>);

    fn transform_struct_field(&mut self, field: &'a StructField) -> KernelResult<()> {
        if self.rejected.is_some() {
            return Ok(());
        }
        self.path.push(field.name().clone());
        let result = self
            .visit_field_type_changes(field)
            .and_then(|_| self.recurse_into_struct_field(field));
        self.path.pop();
        result
    }

    fn transform_array_element(&mut self, etype: &'a DataType) -> KernelResult<()> {
        self.visit_nested("element", etype)
    }

    fn transform_map_key(&mut self, ktype: &'a DataType) -> KernelResult<()> {
        self.visit_nested("key", ktype)
    }

    fn transform_map_value(&mut self, vtype: &'a DataType) -> KernelResult<()> {
        self.visit_nested("value", vtype)
    }

    fn transform_variant(&mut self, _stype: &'a StructType) -> KernelResult<()> {
        Ok(())
    }
}
