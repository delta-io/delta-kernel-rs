//! Reads and checks the type changes a table records in `delta.typeChanges` column metadata.

use crate::expressions::ColumnName;
use crate::schema::{ColumnMetadataKey, DataType, MetadataValue, StructField, StructType};
use crate::table_configuration::TableConfiguration;
use crate::table_features::TableFeature;
use crate::transforms::{SchemaTransform, transform_output_type};
use crate::{KernelError, KernelResult};

/// One recorded type change of a struct field, parsed from `delta.typeChanges`.
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TypeChange {
    pub from_type: DataType,
    pub to_type: DataType,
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
