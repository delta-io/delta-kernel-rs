use std::collections::HashMap;

#[cfg(test)]
use delta_kernel::schema::DataType;
use delta_kernel::schema::{
    ColumnMetadataKey, ColumnMetadataKey as Key, MetadataValue, StructField, StructField as Field,
};

pub fn direct(field: &StructField) -> Option<&MetadataValue> {
    // expect-next: kernel_struct_field_metadata_getter
    field
        .metadata
        .get(ColumnMetadataKey::ColumnMappingId.as_ref())
}

pub fn aliases(field: &Field) -> Option<&MetadataValue> {
    // expect-next: kernel_struct_field_metadata_getter
    field.metadata.get(Key::ColumnMappingPhysicalName.as_ref())
}

pub fn key_parameter<'a>(field: &'a Field, key: &Key) -> Option<&'a MetadataValue> {
    // expect-next: kernel_struct_field_metadata_getter
    field.metadata.get(key.as_ref())
}

pub fn mutable_reference(field: &mut Field) -> Option<&MetadataValue> {
    // expect-next: kernel_struct_field_metadata_getter
    field.metadata.get(Key::ColumnMappingId.as_ref())
}

#[cfg_attr(
    dylint_lib = "kernel_dylint",
    allow(
        kernel_struct_field_metadata_getter,
        reason = "exercise an intentional direct metadata lookup"
    )
)]
pub fn intentional_lookup(field: &Field) -> Option<&MetadataValue> {
    field.metadata.get(Key::ColumnMappingId.as_ref())
}

pub fn preferred(field: &Field) -> Option<&MetadataValue> {
    field.get_config_value(&Key::ColumnMappingId)
}

pub fn literal_key(field: &Field) -> Option<&MetadataValue> {
    field.metadata.get("delta.columnMapping.id")
}

pub fn separated_map(field: &Field) -> Option<&MetadataValue> {
    let metadata = &field.metadata;
    metadata.get(Key::ColumnMappingId.as_ref())
}

pub mod lookalikes {
    use super::{HashMap, Key, MetadataValue};

    pub struct StructField {
        pub metadata: HashMap<String, MetadataValue>,
    }

    impl StructField {
        pub fn get_config_value(&self, key: &Key) -> Option<&MetadataValue> {
            self.metadata.get(key.as_ref())
        }
    }

    pub struct ColumnMetadataKey;

    impl AsRef<str> for ColumnMetadataKey {
        fn as_ref(&self) -> &str {
            "delta.columnMapping.id"
        }
    }
}

use lookalikes::{ColumnMetadataKey as UnrelatedKey, StructField as Lookalike};

pub fn unrelated_field(field: &Lookalike) -> Option<&MetadataValue> {
    field.metadata.get(Key::ColumnMappingId.as_ref())
}

pub fn unrelated_key(field: &Field) -> Option<&MetadataValue> {
    field.metadata.get(UnrelatedKey.as_ref())
}

pub fn unrelated_map(metadata: &HashMap<String, MetadataValue>) -> Option<&MetadataValue> {
    metadata.get(Key::ColumnMappingId.as_ref())
}

macro_rules! generated {
    ($field:expr) => {
        $field.metadata.get(Key::ColumnMappingId.as_ref())
    };
}

macro_rules! forwarded {
    ($expression:expr) => {
        $expression
    };
}

pub fn macro_generated(field: &Field) -> Option<&MetadataValue> {
    generated!(field)
}

pub fn macro_forwarded(field: &Field) -> Option<&MetadataValue> {
    forwarded!(field.metadata.get(Key::ColumnMappingId.as_ref()))
}

#[test]
fn accessors_preserve_absent_and_typed_values() {
    let mut field = Field::nullable("value", DataType::INTEGER);
    assert_eq!(direct(&field), None);
    assert_eq!(preferred(&field), None);
    for value in [
        MetadataValue::Number(7),
        MetadataValue::String("wrong-type-is-still-a-value".to_owned()),
        MetadataValue::Boolean(false),
    ] {
        field = field.with_metadata([(Key::ColumnMappingId.as_ref(), value.clone())]);
        assert_eq!(direct(&field), Some(&value));
        assert_eq!(preferred(&field), Some(&value));
        assert_eq!(key_parameter(&field, &Key::ColumnMappingId), Some(&value));
        assert_eq!(mutable_reference(&mut field), Some(&value));
    }
}

#[test]
fn aliased_physical_name_lookup_preserves_borrowed_value() {
    let field = Field::nullable("logical", DataType::INTEGER).with_metadata([(
        Key::ColumnMappingPhysicalName.as_ref(),
        MetadataValue::String("physical".to_owned()),
    )]);
    let actual = aliases(&field).unwrap();
    let expected = field
        .get_config_value(&Key::ColumnMappingPhysicalName)
        .unwrap();
    assert!(std::ptr::eq(actual, expected));
}
