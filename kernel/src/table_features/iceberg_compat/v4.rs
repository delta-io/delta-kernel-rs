//! IcebergNativeV4 checks.

use super::v3::is_v3_supported_type;
use super::{
    IcebergCompatCheck, IcebergCompatValidator, IcebergCompatVersion, check_iceberg_type_changes,
    check_only_supported_types,
};
use crate::KernelResult;
use crate::schema::DataType;
use crate::schema::PrimitiveType::{Byte, Short};
use crate::table_configuration::TableConfiguration;

/// IcebergNativeV4 invariants paired with the version constant. Fed to
/// [`super::validate_iceberg_compat_if_needed`].
pub(crate) const V4_VALIDATOR: IcebergCompatValidator = IcebergCompatValidator {
    version: IcebergCompatVersion::NativeV4,
    checks: V4_CHECKS,
};

const V4_CHECKS: &[IcebergCompatCheck] = &[
    IcebergCompatCheck::always(check_v4_supported_types),
    IcebergCompatCheck::write_only(iceberg_native_v4_type_changes_validation),
];

/// IcebergNativeV4 supports the IcebergCompatV3 types except byte and short.
fn is_v4_supported_type(dt: &DataType) -> bool {
    !matches!(dt, DataType::Primitive(Byte | Short)) && is_v3_supported_type(dt)
}

fn check_v4_supported_types(tc: &TableConfiguration) -> KernelResult<()> {
    check_only_supported_types(
        tc,
        is_v4_supported_type,
        IcebergCompatVersion::NativeV4.as_table_feature().as_ref(),
    )
}

/// Validates that the type widenings recorded on an IcebergNativeV4 table are ones Iceberg schema
/// evolution allows. See [`super::check_iceberg_type_changes`].
fn iceberg_native_v4_type_changes_validation(tc: &TableConfiguration) -> KernelResult<()> {
    check_iceberg_type_changes(tc, IcebergCompatVersion::NativeV4)
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use serde_json::json;

    use super::*;
    use crate::schema::{ColumnMetadataKey, MetadataValue, StructField, StructType, schema};
    use crate::table_features::{
        IcebergCompatValidationContext, TableFeature, validate_iceberg_compat_if_needed,
    };
    use crate::unit_test_utils::{
        MockTableConfigurationBuilder, adaptive_metadata_table_configuration,
        assert_result_error_with_message,
    };

    #[rstest]
    #[case::integer(schema! { nullable "i": INTEGER }, None)]
    #[case::byte_top_level(schema! { nullable "b": BYTE }, Some("b (byte)"))]
    #[case::short_in_struct(
        schema! { nullable "s": { nullable "x": SHORT } },
        Some("s.x (short)"),
    )]
    #[case::byte_array_element(
        schema! { nullable "a": [ nullable BYTE ] },
        Some("a.element (byte)"),
    )]
    fn v4_supported_types_validation(#[case] schema: StructType, #[case] offender: Option<&str>) {
        let tc = MockTableConfigurationBuilder::new()
            .with_schema(schema)
            .build();
        let result = check_v4_supported_types(&tc);
        match offender {
            Some(offender) => assert_result_error_with_message(
                result,
                &format!("icebergNativeV4-preview does not support type at column: {offender}"),
            ),
            None => assert!(result.is_ok(), "expected Ok, got {result:?}"),
        }
    }

    #[rstest]
    #[case::iceberg_widening("integer", "long", true)]
    #[case::keeps_type("char(5)", "string", true)]
    #[case::delta_only_widening("integer", "double", false)]
    fn v4_writes_check_recorded_type_changes(
        #[case] from_type: &str,
        #[case] to_type: &str,
        #[case] allowed: bool,
    ) {
        // GIVEN: an icebergNativeV4-preview table with type widening whose column `a` records a
        // change from `from_type` to `to_type`.
        let field = StructField::nullable("a", DataType::STRING).add_metadata([
            (
                ColumnMetadataKey::TypeChanges.as_ref(),
                MetadataValue::Other(json!([{"fromType": from_type, "toType": to_type}])),
            ),
            (ColumnMetadataKey::ColumnMappingId.as_ref(), 1.into()),
            (
                ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
                "col-1".into(),
            ),
        ]);
        let tc = adaptive_metadata_table_configuration(
            schema! { (field) }.into(),
            &[
                TableFeature::IcebergNativeV4Preview,
                TableFeature::TypeWidening,
            ],
        );
        let validate = |context| validate_iceberg_compat_if_needed(&tc, &V4_VALIDATOR, context);

        // WHEN: the table loads.
        // THEN: the recorded change is not checked, so loading succeeds.
        validate(IcebergCompatValidationContext::TableConfiguration).unwrap();

        // WHEN: a write validates the table.
        let result = validate(IcebergCompatValidationContext::Write);

        // THEN: an Iceberg widening or a change that keeps the type passes, and a widening only
        // Delta allows fails with an error naming the field and both types.
        if allowed {
            result.unwrap();
        } else {
            assert_result_error_with_message(
                result,
                "icebergNativeV4-preview does not support type change on field 'a': integer -> \
                 double",
            );
        }
    }
}
