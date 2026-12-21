//! Utility traits that support the [`delta_kernel_derive::ToSchema`] macro.
///
/// Not intended for use by normal code.
use std::collections::{HashMap, HashSet};
use std::hash::Hash;
use std::sync::Arc;

use bytes::Bytes;
use delta_kernel_derive::internal_api;

use crate::error::add_scalar_path_context;
use crate::expressions::{MapData, Scalar, StructData};
use crate::schema::{ArrayType, DataType, MapType, SchemaRef, StructField, ToSchema};
use crate::utils::require;
use crate::{KernelError, KernelResult};

/// Converts a type to a [`DataType`]. Implemented for the primitive types and automatically derived
/// for all types that implement [`ToSchema`].
///
/// # Warning
///
/// If a type implementing this trait also implements `Into<Scalar>`, then for every value `v`, the
/// scalar `s: Scalar = v.into()` **must** satisfy:
/// - `!s.is_null()`, and
/// - `s.data_type() == Self::to_data_type()`.
///
/// `IntoScalar` automatically marks every type with both impls, and infallible conversions like
/// `impl<T: IntoScalar> From<Vec<T>> for Scalar` rely on this contract without runtime validation.
#[internal_api]
pub(crate) trait ToDataType {
    fn to_data_type() -> DataType;

    /// Compares with `to_data_type()`; implementations may avoid constructing the type.
    fn matches_data_type(actual: &DataType) -> bool {
        actual == &Self::to_data_type()
    }
}

// Blanket impl for all types that implement `ToSchema`
impl<T: ToSchema> ToDataType for T {
    fn to_data_type() -> DataType {
        T::to_schema().into()
    }

    fn matches_data_type(actual: &DataType) -> bool {
        matches!(actual, DataType::Struct(actual) if actual.as_ref() == T::schema_ref().as_ref())
    }
}

// Helper macro to implement `ToDataType` for primitive types
macro_rules! impl_to_data_type {
    ( $(($rust_type: ty, $data_type: expr)), * ) => {
        $(
            impl ToDataType for $rust_type {
                fn to_data_type() -> DataType {
                    $data_type
                }
            }
        )*
    };
}

impl_to_data_type!(
    (String, DataType::STRING),
    (Arc<String>, DataType::STRING),
    (Bytes, DataType::BINARY),
    (i64, DataType::LONG),
    (i32, DataType::INTEGER),
    (i16, DataType::SHORT),
    (i8, DataType::BYTE),
    (f32, DataType::FLOAT),
    (f64, DataType::DOUBLE),
    (bool, DataType::BOOLEAN)
);

#[cfg(feature = "float16-in-dev")]
impl_to_data_type!((half::f16, DataType::FLOAT16));

// ToDataType impl for non-nullable array types
impl<T: ToDataType> ToDataType for Vec<T> {
    fn to_data_type() -> DataType {
        ArrayType::new(T::to_data_type(), false).into()
    }
}

// ToDataType impl for arrays that may contain null elements
impl<T: ToDataType> ToDataType for Vec<Option<T>> {
    fn to_data_type() -> DataType {
        ArrayType::new(T::to_data_type(), true).into()
    }
}

// ToDataType impl for non-nullable set types
impl<T: ToDataType> ToDataType for HashSet<T> {
    fn to_data_type() -> DataType {
        ArrayType::new(T::to_data_type(), false).into()
    }
}

// ToDataType impl for non-nullable map types
impl<K: ToDataType, V: ToDataType> ToDataType for HashMap<K, V> {
    fn to_data_type() -> DataType {
        MapType::new(K::to_data_type(), V::to_data_type(), false).into()
    }
}

// ToDataType impl for maps with nullable values
impl<K: ToDataType, V: ToDataType> ToDataType for HashMap<K, Option<V>> {
    fn to_data_type() -> DataType {
        MapType::new(K::to_data_type(), V::to_data_type(), true).into()
    }
}

/// The [`delta_kernel_derive::ToSchema`] macro uses this to convert a struct field's name + type
/// into a `StructField` definition. A blanket impl for `Option<T: ToDataType>` supports nullable
/// struct fields, which otherwise default to non-nullable.
#[internal_api]
pub(crate) trait GetStructField {
    fn get_struct_field(name: impl Into<String>) -> StructField;
}

// Normal types produce non-nullable fields
impl<T: ToDataType> GetStructField for T {
    fn get_struct_field(name: impl Into<String>) -> StructField {
        StructField::not_null(name, T::to_data_type())
    }
}

// Option types produce nullable fields
impl<T: ToDataType> GetStructField for Option<T> {
    fn get_struct_field(name: impl Into<String>) -> StructField {
        StructField::nullable(name, T::to_data_type())
    }
}

/// The [`delta_kernel_derive::ToSchema`] macro uses this trait to implement the
/// `allow_null_container_values` attribute. It is similar to [`ToDataType`], except the containers
/// it produces have nullable elements, e.g. [`MapType::value_contains_null`] is true.
pub(crate) trait ToNullableContainerType {
    fn to_nullable_container_type() -> DataType;
}

// Blanket impl for maps with nullable values
impl<K: ToDataType, V: ToDataType> ToNullableContainerType for HashMap<K, V> {
    fn to_nullable_container_type() -> DataType {
        MapType::new(K::to_data_type(), V::to_data_type(), true).into()
    }
}

/// Converts a container into a scalar whose type permits null container values.
///
/// This supports `IntoStructData` fields annotated with `#[allow_null_container_values]`.
#[internal_api]
pub(crate) trait IntoNullableContainerScalar {
    /// Consumes the container while retaining nullable values in the scalar's data type.
    fn into_nullable_container_scalar(self) -> Scalar;
}

impl<K, V> IntoNullableContainerScalar for HashMap<K, V>
where
    K: Into<Scalar> + ToDataType,
    V: Into<Scalar> + ToDataType,
{
    fn into_nullable_container_scalar(self) -> Scalar {
        Scalar::Map(MapData::from_pairs::<K, V>(self, true))
    }
}

impl<K, V> IntoNullableContainerScalar for Option<HashMap<K, V>>
where
    K: Into<Scalar> + ToDataType,
    V: Into<Scalar> + ToDataType,
{
    fn into_nullable_container_scalar(self) -> Scalar {
        match self {
            Some(map) => map.into_nullable_container_scalar(),
            None => Scalar::Null(MapType::new(K::to_data_type(), V::to_data_type(), true).into()),
        }
    }
}

// The [`delta_kernel_derive::ToSchema`] macro uses this to convert a struct field's name + type
// into a `StructField` definition for a container with nullable values, when the struct field was
// annotated with the `allow_null_container_values` attribute.
#[internal_api]
pub(crate) trait GetNullableContainerStructField {
    fn get_nullable_container_struct_field(name: impl Into<String>) -> StructField;
}

// Blanket impl for all container types with nullable values
impl<T: ToNullableContainerType> GetNullableContainerStructField for T {
    fn get_nullable_container_struct_field(name: impl Into<String>) -> StructField {
        StructField::not_null(name, T::to_nullable_container_type())
    }
}

// Optional container types produce nullable fields with nullable values.
impl<T: ToNullableContainerType> GetNullableContainerStructField for Option<T> {
    fn get_nullable_container_struct_field(name: impl Into<String>) -> StructField {
        StructField::nullable(name, T::to_nullable_container_type())
    }
}

/// Converts a decoded map with nullable values, dropping null entries.
#[internal_api]
pub(crate) trait FromNullableContainer: Sized {
    /// The decoded map form whose values may be null.
    type Nullable;

    /// Drops null-valued entries, preserving an absent optional map as `None`.
    fn from_nullable(value: Self::Nullable) -> Self;
}

impl<K: Eq + Hash, V> FromNullableContainer for HashMap<K, V> {
    type Nullable = HashMap<K, Option<V>>;

    fn from_nullable(value: Self::Nullable) -> Self {
        value
            .into_iter()
            .filter_map(|(key, value)| value.map(|value| (key, value)))
            .collect()
    }
}

impl<K: Eq + Hash, V> FromNullableContainer for Option<HashMap<K, V>> {
    type Nullable = Option<HashMap<K, Option<V>>>;

    fn from_nullable(value: Self::Nullable) -> Self {
        value.map(HashMap::<K, V>::from_nullable)
    }
}

/// Named fields consumed by the [`delta_kernel_derive::TryFromStructData`] macro.
///
/// Field conversion errors acquire their path element as they unwind. Successful conversion does
/// not allocate or maintain path state.
#[internal_api]
pub(crate) struct StructDataFields {
    expected: &'static SchemaRef,
    actual: SchemaRef,
    values: Vec<Option<Scalar>>,
}

impl StructDataFields {
    /// Consumes the sole non-null variant, returning its expected-schema index, name, and value.
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    pub(crate) fn take_variant(&mut self) -> KernelResult<(usize, &'static str, Scalar)> {
        let mut names = self
            .actual
            .fields()
            .zip(&self.values)
            .filter(|(_, value)| value.as_ref().is_some_and(|value| !value.is_null()))
            .map(|(field, _)| field.name());
        let name = match (names.next(), names.next()) {
            (Some(name), None) => name,
            (first, second) => {
                let expected: Vec<_> = self.expected.fields().map(StructField::name).collect();
                let actual: Vec<_> = first.into_iter().chain(second).chain(names).collect();
                return Err(KernelError::scalar_conversion(
                    format!("exactly one non-null variant among {expected:?}"),
                    format!("active variants {actual:?}"),
                ));
            }
        };
        drop(names);
        let (index, field) = self
            .expected
            .field_with_index(name)
            .ok_or_else(|| KernelError::scalar_conversion("known variant field", name))?;
        let name = field.name().as_str();
        for field in self.expected.fields().filter(|field| field.name() != name) {
            self.take_field::<Scalar>(field.name())?;
        }
        Ok((index, name, self.take_field(name)?))
    }

    /// Creates a field decoder after checking that the value count matches both schemas.
    #[internal_api]
    pub(crate) fn try_new(data: StructData, expected: &'static SchemaRef) -> KernelResult<Self> {
        let (actual, values) = data.into_parts();
        require!(
            actual.num_fields() == values.len(),
            KernelError::scalar_conversion(
                format!("{} struct values", actual.num_fields()),
                format!("{} struct values", values.len()),
            )
        );
        require!(
            actual.num_fields() == expected.num_fields(),
            KernelError::scalar_conversion(
                format!("struct with {} fields", expected.num_fields()),
                format!("struct with {} fields", actual.num_fields()),
            )
        );
        Ok(Self {
            expected,
            actual,
            values: values.into_iter().map(Some).collect(),
        })
    }

    /// Consumes the named field, checks its schema nullability and a null scalar's exact data type,
    /// and decodes its value.
    #[internal_api]
    pub(crate) fn take_field<T>(&mut self, field_name: &str) -> KernelResult<T>
    where
        T: TryFrom<Scalar>,
        KernelError: From<T::Error>,
    {
        let expected = self.expected.field(field_name).ok_or_else(|| {
            KernelError::InternalError(format!(
                "Derived schema does not contain generated field {field_name:?}"
            ))
        })?;
        let missing = || {
            add_scalar_path_context(
                KernelError::scalar_conversion("present field", "missing field"),
                field_name,
            )
        };
        let (index, actual_field) = self
            .actual
            .field_with_index(field_name)
            .ok_or_else(missing)?;
        let value = self.values[index].take().ok_or_else(missing)?;
        require!(
            actual_field.is_nullable() == expected.is_nullable(),
            add_scalar_path_context(
                KernelError::scalar_conversion(
                    if expected.is_nullable() {
                        "nullable field"
                    } else {
                        "non-nullable field"
                    },
                    if actual_field.is_nullable() {
                        "nullable field"
                    } else {
                        "non-nullable field"
                    },
                ),
                field_name,
            )
        );

        if let Scalar::Null(actual_type) = &value {
            require!(
                actual_type == expected.data_type(),
                add_scalar_path_context(
                    KernelError::scalar_conversion(
                        expected.data_type().kind_name(),
                        actual_type.kind_name(),
                    ),
                    field_name,
                )
            );
        }

        T::try_from(value).map_err(|error| add_scalar_path_context(error.into(), field_name))
    }

    /// Verifies that every named field was consumed.
    #[internal_api]
    pub(crate) fn finish(self) -> KernelResult<()> {
        let mut extra: Vec<_> = self
            .actual
            .fields()
            .zip(self.values)
            .filter_map(|(field, value)| value.map(|_| field.name()))
            .collect();
        if extra.is_empty() {
            return Ok(());
        }
        extra.sort_unstable();
        Err(KernelError::scalar_conversion(
            "no additional fields",
            format!("fields {extra:?}"),
        ))
    }
}

#[cfg(test)]
mod tests {
    // The derive macro reads each field's type, not its value, so the fields look unused.
    #![allow(dead_code)]

    use std::collections::{HashMap, HashSet};

    use bytes::Bytes;
    use delta_kernel_derive::ToSchema;
    use rstest::rstest;

    use super::FromNullableContainer;
    use crate::KernelResult;
    use crate::expressions::Scalar;
    use crate::schema::{DataType, MapType, ToSchema, schema};

    fn project_nullable_map(
        value: Scalar,
        optional: bool,
    ) -> KernelResult<Option<HashMap<String, String>>> {
        if optional {
            Ok(Option::<HashMap<String, String>>::from_nullable(
                value.try_into()?,
            ))
        } else {
            Ok(Some(HashMap::<String, String>::from_nullable(
                value.try_into()?,
            )))
        }
    }

    #[rstest]
    #[case::empty(HashMap::new(), HashMap::new())]
    #[case::all_null(HashMap::from([("null".into(), None)]), HashMap::new())]
    #[case::mixed(
        HashMap::from([
            ("null".into(), None),
            ("empty".into(), Some("".into())),
            ("value".into(), Some("kept".into())),
        ]),
        HashMap::from([("empty".into(), "".into()), ("value".into(), "kept".into())])
    )]
    fn nullable_container_projection_drops_only_null_entries(
        #[case] values: HashMap<String, Option<String>>,
        #[case] expected: HashMap<String, String>,
        #[values(false, true)] optional: bool,
    ) {
        assert_eq!(
            project_nullable_map(Scalar::from(values), optional).unwrap(),
            Some(expected)
        );
    }

    #[rstest]
    #[case::matching_map(MapType::new(DataType::STRING, DataType::STRING, true).into(), true)]
    #[case::non_nullable_values(MapType::new(DataType::STRING, DataType::STRING, false).into(), false)]
    #[case::wrong_key(MapType::new(DataType::LONG, DataType::STRING, true).into(), false)]
    #[case::wrong_value(MapType::new(DataType::STRING, DataType::LONG, true).into(), false)]
    #[case::non_map(DataType::STRING, false)]
    fn nullable_container_null_requires_optional_matching_map(
        #[case] data_type: DataType,
        #[case] matching: bool,
        #[values(false, true)] optional: bool,
    ) {
        assert_eq!(
            project_nullable_map(Scalar::Null(data_type), optional).ok(),
            (optional && matching).then_some(None)
        );
    }

    #[derive(ToSchema)]
    struct AllPrimitivesNotNull {
        string_field: String,
        binary_field: Bytes,
        long_field: i64,
        integer_field: i32,
        short_field: i16,
        byte_field: i8,
        float_field: f32,
        double_field: f64,
        boolean_field: bool,
    }

    #[test]
    fn to_schema_all_primitives_not_null() {
        let expected = schema! {
            not_null "stringField": STRING,
            not_null "binaryField": BINARY,
            not_null "longField": LONG,
            not_null "integerField": INTEGER,
            not_null "shortField": SHORT,
            not_null "byteField": BYTE,
            not_null "floatField": FLOAT,
            not_null "doubleField": DOUBLE,
            not_null "booleanField": BOOLEAN,
        };
        assert_eq!(AllPrimitivesNotNull::to_schema(), expected);
    }

    #[derive(ToSchema)]
    struct AllPrimitivesNullable {
        string_field: Option<String>,
        binary_field: Option<Bytes>,
        long_field: Option<i64>,
        integer_field: Option<i32>,
        short_field: Option<i16>,
        byte_field: Option<i8>,
        float_field: Option<f32>,
        double_field: Option<f64>,
        boolean_field: Option<bool>,
    }

    #[test]
    fn to_schema_all_primitives_nullable() {
        let expected = schema! {
            nullable "stringField": STRING,
            nullable "binaryField": BINARY,
            nullable "longField": LONG,
            nullable "integerField": INTEGER,
            nullable "shortField": SHORT,
            nullable "byteField": BYTE,
            nullable "floatField": FLOAT,
            nullable "doubleField": DOUBLE,
            nullable "booleanField": BOOLEAN,
        };
        assert_eq!(AllPrimitivesNullable::to_schema(), expected);
    }

    #[derive(ToSchema)]
    struct Containers {
        list_field: Vec<String>,
        int_list: Vec<i64>,
        nullable_element_list: Vec<Option<String>>,
        optional_list: Option<Vec<String>>,
        string_set: HashSet<String>,
        map_field: HashMap<String, String>,
        nullable_value_map: HashMap<String, Option<String>>,
        #[allow_null_container_values]
        null_value_map: HashMap<String, String>,
        #[allow_null_container_values]
        optional_null_value_map: Option<HashMap<String, String>>,
    }

    #[test]
    fn to_schema_containers() {
        let expected = schema! {
            not_null "listField": [not_null STRING],
            not_null "intList": [not_null LONG],
            not_null "nullableElementList": [nullable STRING],
            nullable "optionalList": [not_null STRING],
            not_null "stringSet": [not_null STRING],
            not_null "mapField": {STRING => not_null STRING},
            not_null "nullableValueMap": {STRING => nullable STRING},
            not_null "nullValueMap": {STRING => nullable STRING},
            nullable "optionalNullValueMap": {STRING => nullable STRING},
        };
        assert_eq!(Containers::to_schema(), expected);
    }

    #[derive(ToSchema)]
    struct Inner {
        inner_field: String,
    }

    #[derive(ToSchema)]
    struct Outer {
        inner: Inner,
        maybe_inner: Option<Inner>,
        inner_list: Vec<Inner>,
    }

    #[test]
    fn to_schema_nested_structs() {
        let expected = schema! {
            not_null "inner": {
                not_null "innerField": STRING,
            },
            nullable "maybeInner": {
                not_null "innerField": STRING,
            },
            not_null "innerList": [not_null {
                not_null "innerField": STRING,
            }],
        };
        assert_eq!(Outer::to_schema(), expected);
    }
}
