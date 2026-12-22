//! IcebergCompat invariant checks shared across versions.
//!
//! Each `delta.enableIcebergCompatV{N}` version owns a submodule (currently
//! [`v2`] and [`v3`]), and exposes a single
//! `pub(crate) const V{N}_VALIDATOR: IcebergCompatValidator`. Callers feed that
//! constant and the validation context to [`validate_iceberg_compat_if_needed`].

pub(crate) mod v2;
pub(crate) mod v3;
#[cfg(feature = "adaptive-metadata-in-dev")]
pub(crate) mod v4;

use crate::expressions::ColumnName;
use crate::schema::PrimitiveType::{Byte, Decimal, Double, Float, Integer, Long, Short};
use crate::schema::{ColumnMetadataKey, DataType, MetadataValue, StructField, StructType};
use crate::table_configuration::TableConfiguration;
use crate::table_features::TableFeature;
use crate::transforms::{SchemaTransform, transform_output_type};
use crate::{DeltaError, Error, KernelError, KernelResult, Result};

pub(crate) enum IcebergCompatVersion {
    // TODO: Add V1 when kernel supports it
    V2,
    V3,
    #[cfg(feature = "adaptive-metadata-in-dev")]
    NativeV4,
}

impl IcebergCompatVersion {
    pub(super) fn as_table_feature(&self) -> TableFeature {
        match self {
            Self::V2 => TableFeature::IcebergCompatV2,
            Self::V3 => TableFeature::IcebergCompatV3,
            #[cfg(feature = "adaptive-metadata-in-dev")]
            Self::NativeV4 => TableFeature::IcebergNativeV4Preview,
        }
    }

    fn catalog_version(&self) -> Option<u8> {
        match self {
            Self::V2 => Some(2),
            Self::V3 => Some(3),
            #[cfg(feature = "adaptive-metadata-in-dev")]
            Self::NativeV4 => None,
        }
    }
}

type IcebergCompatCheckFn = fn(&TableConfiguration) -> Result<()>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum IcebergCompatValidationContext {
    TableConfiguration,
    Write,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum IcebergCompatCheckMode {
    Always,
    WriteOnly,
}

/// A single invariant that must hold when an icebergCompat version is enabled.
pub(crate) struct IcebergCompatCheck {
    mode: IcebergCompatCheckMode,
    check: IcebergCompatCheckFn,
}

impl IcebergCompatCheck {
    pub(super) const fn always(check: IcebergCompatCheckFn) -> Self {
        Self {
            mode: IcebergCompatCheckMode::Always,
            check,
        }
    }

    pub(super) const fn write_only(check: IcebergCompatCheckFn) -> Self {
        Self {
            mode: IcebergCompatCheckMode::WriteOnly,
            check,
        }
    }

    fn runs_in(&self, context: IcebergCompatValidationContext) -> bool {
        self.mode == IcebergCompatCheckMode::Always
            || context == IcebergCompatValidationContext::Write
    }
}

/// Pairs an [`IcebergCompatVersion`] with the ordered list of invariants that
/// run when that version is enabled.
pub(crate) struct IcebergCompatValidator {
    pub(super) version: IcebergCompatVersion,
    pub(super) checks: &'static [IcebergCompatCheck],
}

pub(crate) fn validate_iceberg_compat_if_needed(
    tc: &TableConfiguration,
    validator: &IcebergCompatValidator,
    context: IcebergCompatValidationContext,
) -> Result<()> {
    if !tc.is_feature_enabled(&validator.version.as_table_feature()) {
        return Ok(());
    }
    for check in validator.checks {
        if check.runs_in(context) {
            (check.check)(tc)?;
        }
    }
    Ok(())
}

/// Rejects the first unsupported type in the logical schema. For V2 and V3, the Delta error
/// reports the type and logical schema. Its source identifies the offending column path.
pub(super) fn check_only_supported_types(
    tc: &TableConfiguration,
    is_supported: fn(&DataType) -> bool,
    version: &IcebergCompatVersion,
) -> Result<()> {
    let mut v = TypeAllowListVisitor {
        is_supported,
        offender: None,
        path: vec![],
    };
    v.transform_struct(&tc.logical_schema());
    let Some((path, data_type)) = v.offender else {
        return Ok(());
    };
    let feature_label = version.as_table_feature();
    // TODO(#3421): Remove the legacy Generic source after the error migration.
    let source = KernelError::generic(format!(
        "{feature_label} does not support type at column: {path} ({data_type})",
    ));
    let Some(version) = version.catalog_version() else {
        return Err(Error::Kernel(source));
    };
    Err(DeltaError::iceberg_compat_unsupported_data_type(
        version,
        &data_type,
        tc.logical_schema_ref(),
        Some(Box::new(source)),
    )
    .into())
}

struct TypeAllowListVisitor {
    is_supported: fn(&DataType) -> bool,
    /// Path and datatype of the first unsupported field, including array/map path segments.
    offender: Option<(String, DataType)>,
    path: Vec<String>,
}

impl TypeAllowListVisitor {
    /// If `dt` isn't allowed, record it as the offender. No-op if an offender is already set.
    fn check(&mut self, dt: &DataType) {
        if self.offender.is_none() && !(self.is_supported)(dt) {
            self.offender = Some((self.path.join("."), dt.clone()));
        }
    }

    /// Descend into a nested element type (array element, map key, or map value).
    fn visit_nested(&mut self, seg: &str, ele_type: &DataType) {
        if self.offender.is_some() {
            return;
        }
        self.path.push(seg.to_string());
        self.check(ele_type);
        self.transform(ele_type);
        self.path.pop();
    }
}

impl<'a> SchemaTransform<'a> for TypeAllowListVisitor {
    transform_output_type!(|'a, T| ());

    fn transform_struct_field(&mut self, f: &'a StructField) {
        if self.offender.is_some() {
            return;
        }
        self.path.push(f.name().to_string());
        self.check(f.data_type());
        self.recurse_into_struct_field(f);
        self.path.pop();
    }

    fn transform_array_element(&mut self, etype: &'a DataType) {
        self.visit_nested("element", etype);
    }

    fn transform_map_key(&mut self, etype: &'a DataType) {
        self.visit_nested("key", etype);
    }

    fn transform_map_value(&mut self, etype: &'a DataType) {
        self.visit_nested("value", etype);
    }
}

/// Rejects fields carrying the legacy `parquet.field.nested.ids` metadata.
///
/// See <https://github.com/delta-io/delta/issues/6688>.
pub(super) fn check_no_legacy_nested_ids(tc: &TableConfiguration) -> KernelResult<()> {
    let mut v = LegacyNestedIdsVisitor {
        path: vec![],
        offender: None,
    };
    v.transform_struct(&tc.logical_schema());
    let Some(offender) = v.offender else {
        return Ok(());
    };
    Err(KernelError::generic(format!(
        "field `{offender}` carries deprecated `{}` metadata; use `{}` instead. \
         See https://github.com/delta-io/delta/issues/6688",
        ColumnMetadataKey::ParquetFieldNestedIds.as_ref(),
        ColumnMetadataKey::ColumnMappingNestedIds.as_ref(),
    )))
}

struct LegacyNestedIdsVisitor {
    path: Vec<String>,
    offender: Option<String>,
}

impl<'a> SchemaTransform<'a> for LegacyNestedIdsVisitor {
    transform_output_type!(|'a, T| ());

    fn transform_struct_field(&mut self, f: &'a StructField) {
        if self.offender.is_some() {
            return;
        }
        self.path.push(f.name().to_string());
        if f.metadata()
            .contains_key(ColumnMetadataKey::ParquetFieldNestedIds.as_ref())
        {
            self.offender = Some(self.path.join("."));
            return;
        }
        self.recurse_into_struct_field(f);
        self.path.pop();
    }
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct TypeChange {
    from_type: DataType,
    to_type: DataType,
    #[serde(default)]
    field_path: Option<String>,
}

/// The widenings legal under Iceberg V2, and therefore under `icebergCompatV1`/`V2`.
/// `icebergCompatV3` currently also permits exactly this set; if V3 ever allows additional
/// widenings those must be added separately, not by expanding this list.
pub(crate) fn is_iceberg_allowed_type_change(from: &DataType, to: &DataType) -> bool {
    match (from, to) {
        (DataType::Primitive(Byte), DataType::Primitive(Short | Integer | Long)) => true,
        (DataType::Primitive(Short), DataType::Primitive(Integer | Long)) => true,
        (DataType::Primitive(Integer), DataType::Primitive(Long)) => true,
        (DataType::Primitive(Float), DataType::Primitive(Double)) => true,
        (DataType::Primitive(Decimal(from_decimal)), DataType::Primitive(Decimal(to_decimal))) => {
            from_decimal.scale() == to_decimal.scale()
                && to_decimal.precision() > from_decimal.precision()
        }
        _ => false,
    }
}

struct TypeChangesValidator {
    path: Vec<String>,
    version: IcebergCompatVersion,
}

impl TypeChangesValidator {
    fn validate_field_type_changes(&self, field: &StructField) -> Result<()> {
        let type_changes_key = ColumnMetadataKey::TypeChanges.as_ref();
        let Some(metadata) = field.metadata().get(type_changes_key) else {
            return Ok(());
        };
        let path = self.path.join(".");
        let MetadataValue::Other(value) = metadata else {
            return Err(KernelError::schema(format!(
                "Field '{path}' has a non-array `{type_changes_key}` annotation: \
                 {metadata}"
            ))
            .into());
        };
        let type_changes: Vec<TypeChange> = serde_json::from_value(value.clone()).map_err(|e| {
            KernelError::schema(format!(
                "Field '{path}' has an invalid `{type_changes_key}` annotation: {e}"
            ))
        })?;
        for type_change in type_changes {
            if !is_iceberg_allowed_type_change(&type_change.from_type, &type_change.to_type) {
                // Array and map changes record the path relative to the enclosing struct field.
                let mut segments = self.path.clone();
                if let Some(relative) = type_change.field_path.filter(|path| !path.is_empty()) {
                    segments.extend(relative.split('.').map(String::from));
                }
                let path = ColumnName::new(segments).to_string();
                let source = KernelError::schema(format!(
                    "{} does not support type change on field '{path}': {} -> {}",
                    self.version.as_table_feature(),
                    type_change.from_type,
                    type_change.to_type
                ));
                let Some(version) = self.version.catalog_version() else {
                    return Err(Error::Kernel(source));
                };
                return Err(DeltaError::iceberg_compat_unsupported_type_widening(
                    version,
                    &path,
                    &type_change.from_type,
                    &type_change.to_type,
                    Some(Box::new(source)),
                )
                .into());
            }
        }
        Ok(())
    }
}

impl<'a> SchemaTransform<'a> for TypeChangesValidator {
    transform_output_type!(|'a, T| Result<()>);

    fn transform_struct_field(&mut self, field: &'a StructField) -> Result<()> {
        self.path.push(field.name().clone());
        let result = self
            .validate_field_type_changes(field)
            .and_then(|_| self.recurse_into_struct_field(field));
        self.path.pop();
        result
    }

    fn transform_array_element(&mut self, etype: &'a DataType) -> Result<()> {
        self.path.push("element".to_string());
        let result = self.transform(etype);
        self.path.pop();
        result
    }

    fn transform_map_key(&mut self, ktype: &'a DataType) -> Result<()> {
        self.path.push("key".to_string());
        let result = self.transform(ktype);
        self.path.pop();
        result
    }

    fn transform_map_value(&mut self, vtype: &'a DataType) -> Result<()> {
        self.path.push("value".to_string());
        let result = self.transform(vtype);
        self.path.pop();
        result
    }

    fn transform_variant(&mut self, _stype: &'a StructType) -> Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::schema::{ArrayType, MetadataValue, PrimitiveType, schema};
    use crate::unit_test_utils::MockTableConfigurationBuilder;

    #[rstest]
    #[case::v2(IcebergCompatVersion::V2, "2")]
    #[case::v3(IcebergCompatVersion::V3, "3")]
    fn unsupported_datatype_preserves_schema_and_first_offender(
        #[case] version: IcebergCompatVersion,
        #[case] expected_version: &str,
    ) {
        let schema = schema! { nullable "items": [ nullable VOID ], nullable "later": VOID };
        let tc = MockTableConfigurationBuilder::new()
            .with_schema(schema.clone())
            .build();
        let error =
            check_only_supported_types(&tc, |dt| *dt != DataType::VOID, &version).unwrap_err();
        let Error::Delta(error) = error else {
            panic!("expected Delta error")
        };
        assert_eq!(
            error.name(),
            "DELTA_ICEBERG_COMPAT_VIOLATION.UNSUPPORTED_DATA_TYPE"
        );
        assert_eq!(error.parameters()[0].value(), expected_version);
        assert_eq!(error.parameters()[1].value(), "void");
        assert_eq!(error.parameters()[2].value(), schema.to_string());
        let source = error.try_into_kernel_error().unwrap();
        assert!(matches!(
            source.without_backtrace(),
            KernelError::Generic(_)
        ));
        assert!(source.to_string().contains("items.element (void)"));
        assert!(!source.to_string().contains("later"));
    }

    // === LegacyNestedIdsVisitor: parquet.field.nested.ids detection ===

    fn field_with_metadata(name: &str, dtype: impl Into<DataType>, key: &str) -> StructField {
        let mut f = StructField::nullable(name, dtype);
        f.metadata.insert(
            key.into(),
            MetadataValue::Other(serde_json::json!({ "x.element": 1 })),
        );
        f
    }

    // `array<integer>` fields carrying nested-id metadata under the new vs. legacy key.
    fn nested_ids_field(name: &str) -> StructField {
        let ty = ArrayType::new(DataType::INTEGER, true);
        field_with_metadata(name, ty, ColumnMetadataKey::ColumnMappingNestedIds.as_ref())
    }
    fn legacy_ids_field(name: &str) -> StructField {
        let ty = ArrayType::new(DataType::INTEGER, true);
        field_with_metadata(name, ty, ColumnMetadataKey::ParquetFieldNestedIds.as_ref())
    }

    fn simple_schema() -> StructType {
        schema! {
            not_null "id": INTEGER,
            nullable "name": STRING,
        }
    }

    fn schema_with_good_nested_ids() -> StructType {
        schema! { (nested_ids_field("x")) }
    }

    fn schema_with_legacy_at(name: &str) -> StructType {
        schema! { (legacy_ids_field(name)) }
    }

    fn schema_struct_with_legacy_at_inner() -> StructType {
        schema! { nullable "parent": { (legacy_ids_field("inner")) } }
    }

    fn schema_array_struct_with_legacy_at_inner() -> StructType {
        schema! { nullable "arr": [ nullable { (legacy_ids_field("inner")) } ] }
    }

    fn schema_map_value_struct_with_legacy_at_inner() -> StructType {
        schema! { nullable "m": { STRING => nullable { (legacy_ids_field("inner")) } } }
    }

    fn schema_two_legacy_fields() -> StructType {
        schema! { (legacy_ids_field("a")), (legacy_ids_field("b")) }
    }

    #[rstest]
    #[case::clean_schema(simple_schema(), None)]
    #[case::column_mapping_nested_id_key_only(schema_with_good_nested_ids(), None)]
    #[case::top_level_legacy(schema_with_legacy_at("top"), Some("top".to_string()))]
    #[case::nested_struct_legacy(schema_struct_with_legacy_at_inner(), Some("parent.inner".to_string()))]
    #[case::array_struct_legacy(schema_array_struct_with_legacy_at_inner(), Some("arr.inner".to_string()))]
    #[case::map_value_struct_legacy(schema_map_value_struct_with_legacy_at_inner(), Some("m.inner".to_string()))]
    #[case::first_offender_wins(schema_two_legacy_fields(), Some("a".to_string()))]
    fn legacy_nested_ids_visitor_finds_first_offender(
        #[case] schema: StructType,
        #[case] expected: Option<String>,
    ) {
        let mut v = LegacyNestedIdsVisitor {
            path: vec![],
            offender: None,
        };
        v.transform_struct(&schema);
        assert_eq!(v.offender, expected);
    }

    // === TypeAllowlistVisitor tests ===

    /// Narrow allowlist: Integer, String, and Struct.
    fn narrow_allowlist(dt: &DataType) -> bool {
        matches!(
            dt,
            DataType::Primitive(PrimitiveType::Integer | PrimitiveType::String)
                | DataType::Struct(_)
        )
    }

    /// Wide allowlist: Integer, String, Struct, Array, Map.
    fn wide_allowlist(dt: &DataType) -> bool {
        matches!(
            dt,
            DataType::Primitive(PrimitiveType::Integer | PrimitiveType::String)
                | DataType::Struct(_)
                | DataType::Array(_)
                | DataType::Map(_)
        )
    }

    fn schema_struct_with_float_inner() -> StructType {
        schema! { nullable "s": { nullable "f": FLOAT } }
    }

    fn schema_array_of_float() -> StructType {
        schema! { nullable "arr": [ nullable FLOAT ] }
    }

    fn schema_map_key_float() -> StructType {
        schema! { nullable "m": { FLOAT => nullable STRING } }
    }

    fn schema_map_value_float() -> StructType {
        schema! { nullable "m": { STRING => nullable FLOAT } }
    }

    fn schema_float_long() -> StructType {
        schema! {
            nullable "a": LONG,
            nullable "b": FLOAT,
        }
    }

    /// `a: array<map<string, array<float>>>` followed by a sibling `b: array<float>`.
    fn schema_deep_nested_float() -> StructType {
        schema! {
            nullable "a": [ nullable { STRING => nullable [ nullable FLOAT ] } ],
            nullable "b": [ nullable FLOAT ],
        }
    }

    #[rstest]
    #[case::accept_int_string(narrow_allowlist, simple_schema(), None)]
    #[case::reject_top_level_array(
        narrow_allowlist,
        schema_with_legacy_at("top"),
        Some("top (array<integer>)".to_string()),
    )]
    #[case::reject_nested_primitive_in_struct(
        narrow_allowlist,
        schema_struct_with_float_inner(),
        Some("s.f (float)".to_string()),
    )]
    #[case::reject_primitive_inside_array(
        wide_allowlist,
        schema_array_of_float(),
        Some("arr.element (float)".to_string()),
    )]
    #[case::reject_primitive_inside_map_key(
        wide_allowlist,
        schema_map_key_float(),
        Some("m.key (float)".to_string()),
    )]
    #[case::reject_primitive_inside_map_value(
        wide_allowlist,
        schema_map_value_float(),
        Some("m.value (float)".to_string()),
    )]
    #[case::first_offender_wins(
        wide_allowlist,
        schema_float_long(),
        Some("a (long)".to_string()),
    )]
    #[case::reject_deep_then_short_circuits_sibling(
        wide_allowlist,
        schema_deep_nested_float(),
        Some("a.element.value.element (float)".to_string()),
    )]
    fn type_allowlist_visitor(
        #[case] is_supported: fn(&DataType) -> bool,
        #[case] schema: StructType,
        #[case] expected: Option<String>,
    ) {
        let mut v = TypeAllowListVisitor {
            is_supported,
            offender: None,
            path: vec![],
        };
        v.transform_struct(&schema);
        assert_eq!(
            v.offender.map(|(path, dt)| format!("{path} ({dt})")),
            expected
        );
    }

    fn decimal(precision: u8, scale: u8) -> DataType {
        DataType::decimal(precision, scale).unwrap()
    }

    #[rstest]
    // Allowed: integer promotions, float->double, decimal precision increase at equal scale.
    #[case::byte_short(DataType::BYTE, DataType::SHORT, true)]
    #[case::byte_integer(DataType::BYTE, DataType::INTEGER, true)]
    #[case::byte_long(DataType::BYTE, DataType::LONG, true)]
    #[case::short_integer(DataType::SHORT, DataType::INTEGER, true)]
    #[case::short_long(DataType::SHORT, DataType::LONG, true)]
    #[case::integer_long(DataType::INTEGER, DataType::LONG, true)]
    #[case::float_double(DataType::FLOAT, DataType::DOUBLE, true)]
    #[case::decimal_precision_increase(decimal(10, 2), decimal(20, 2), true)]
    // Rejected: promotions Iceberg V2 forbids even though Type Widening permits them, plus
    // non-widenings.
    #[case::integer_double(DataType::INTEGER, DataType::DOUBLE, false)]
    #[case::long_double(DataType::LONG, DataType::DOUBLE, false)]
    #[case::date_timestamp_ntz(DataType::DATE, DataType::TIMESTAMP_NTZ, false)]
    #[case::integer_decimal(DataType::INTEGER, decimal(11, 1), false)]
    #[case::decimal_scale_increase(decimal(10, 2), decimal(20, 5), false)]
    #[case::decimal_precision_decrease(decimal(20, 2), decimal(10, 2), false)]
    #[case::no_op_string(DataType::STRING, DataType::STRING, false)]
    fn iceberg_allowed_type_change_matches_iceberg_v2_rules(
        #[case] from: DataType,
        #[case] to: DataType,
        #[case] expected: bool,
    ) {
        assert_eq!(is_iceberg_allowed_type_change(&from, &to), expected);
    }
}
