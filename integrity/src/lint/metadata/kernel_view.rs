use std::sync::Arc;

use delta_kernel::schema::{DataType, MetadataValue, StructField};

use super::Kind;

/// Projects canonical Kernel schema values into the metadata accessor vocabulary.
#[derive(Clone)]
pub(in crate::lint) enum KernelView {
    Type(Arc<DataType>),
    Fields(Arc<DataType>),
    Field(Arc<StructField>),
    MetadataMap(Arc<StructField>),
    Metadata(Arc<MetadataValue>),
    String(Arc<str>),
    Boolean(bool),
}

impl KernelView {
    /// Wraps a canonical type, formatting atomic type names once for string access.
    pub fn data_type(data_type: DataType) -> Self {
        match data_type {
            DataType::Struct(_) | DataType::Array(_) | DataType::Map(_) => {
                Self::Type(Arc::new(data_type))
            }
            _ => Self::String(data_type.to_string().into()),
        }
    }

    /// Parses a schema type with Kernel's canonical deserializer.
    pub fn parse(text: &str) -> Result<Self, String> {
        serde_json::from_str::<DataType>(text)
            .map(Self::data_type)
            .map_err(|error| error.to_string())
    }

    /// Borrows a string leaf or an atomic type name.
    pub fn string(&self) -> Option<&str> {
        match self {
            Self::String(value) => Some(value),
            Self::Metadata(value) => match value.as_ref() {
                MetadataValue::String(value) => Some(value),
                MetadataValue::Other(value) => value.as_str(),
                _ => None,
            },
            _ => None,
        }
    }

    /// Returns a signed integer metadata leaf.
    pub fn integer(&self) -> Option<i64> {
        match self {
            Self::Metadata(value) => match value.as_ref() {
                MetadataValue::Number(value) => Some(*value),
                MetadataValue::Other(value) => value.as_i64(),
                _ => None,
            },
            _ => None,
        }
    }

    /// Returns a nullability flag or a boolean metadata leaf.
    pub fn boolean(&self) -> Option<bool> {
        match self {
            Self::Boolean(value) => Some(*value),
            Self::Metadata(value) => match value.as_ref() {
                MetadataValue::Boolean(value) => Some(*value),
                MetadataValue::Other(value) => value.as_bool(),
                _ => None,
            },
            _ => None,
        }
    }

    /// Classifies a projected value without treating null or fractional metadata as integers.
    pub fn kind(&self) -> Option<Kind> {
        match self {
            Self::Type(_) | Self::Field(_) | Self::MetadataMap(_) => Some(Kind::Object),
            Self::Fields(_) => Some(Kind::Array),
            Self::String(_) => Some(Kind::String),
            Self::Boolean(_) => Some(Kind::Boolean),
            Self::Metadata(value) => match value.as_ref() {
                MetadataValue::Number(_) => Some(Kind::Integer),
                MetadataValue::String(_) => Some(Kind::String),
                MetadataValue::Boolean(_) => Some(Kind::Boolean),
                MetadataValue::Other(value) => {
                    if value.is_object() {
                        Some(Kind::Object)
                    } else if value.is_array() {
                        Some(Kind::Array)
                    } else if value.is_string() {
                        Some(Kind::String)
                    } else if value.is_boolean() {
                        Some(Kind::Boolean)
                    } else if value.as_i64().is_some() {
                        Some(Kind::Integer)
                    } else {
                        None
                    }
                }
            },
        }
    }

    /// Projects a named type component, field property, or literal metadata key.
    pub fn field(&self, key: &str) -> Option<Self> {
        match self {
            Self::Type(data_type) => match (data_type.as_ref(), key) {
                (DataType::Struct(_), "type") => Some(Self::String("struct".into())),
                (DataType::Struct(_), "fields") => Some(Self::Fields(data_type.clone())),
                (DataType::Array(_), "type") => Some(Self::String("array".into())),
                (DataType::Array(array), "elementType") => {
                    Some(Self::data_type(array.element_type.clone()))
                }
                (DataType::Array(array), "containsNull") => {
                    Some(Self::Boolean(array.contains_null))
                }
                (DataType::Map(_), "type") => Some(Self::String("map".into())),
                (DataType::Map(map), "keyType") => Some(Self::data_type(map.key_type.clone())),
                (DataType::Map(map), "valueType") => Some(Self::data_type(map.value_type.clone())),
                (DataType::Map(map), "valueContainsNull") => {
                    Some(Self::Boolean(map.value_contains_null))
                }
                _ => None,
            },
            Self::Field(field) => match key {
                "name" => Some(Self::String(field.name.as_str().into())),
                "type" => Some(Self::data_type(field.data_type.clone())),
                "nullable" => Some(Self::Boolean(field.nullable)),
                "metadata" => Some(Self::MetadataMap(field.clone())),
                _ => None,
            },
            Self::MetadataMap(field) => field
                .metadata
                .get(key)
                .map(|value| Self::Metadata(Arc::new(value.clone()))),
            Self::Metadata(value) => match value.as_ref() {
                MetadataValue::Other(value) => value
                    .as_object()?
                    .get(key)
                    .map(|value| Self::Metadata(Arc::new(MetadataValue::Other(value.clone())))),
                _ => None,
            },
            _ => None,
        }
    }

    /// Enumerates object members, sorting open metadata maps by their literal keys.
    pub fn members(&self) -> Vec<(String, Self)> {
        let keys: &[&str] = match self {
            Self::Type(data_type) => match data_type.as_ref() {
                DataType::Struct(_) => &["type", "fields"],
                DataType::Array(_) => &["type", "elementType", "containsNull"],
                DataType::Map(_) => &["type", "keyType", "valueType", "valueContainsNull"],
                _ => &[],
            },
            Self::Field(_) => &["name", "type", "nullable", "metadata"],
            Self::MetadataMap(field) => {
                let mut members: Vec<_> = field
                    .metadata
                    .iter()
                    .map(|(key, value)| (key.to_string(), Self::Metadata(Arc::new(value.clone()))))
                    .collect();
                members.sort_unstable_by(|left, right| left.0.cmp(&right.0));
                return members;
            }
            Self::Metadata(value) => {
                let MetadataValue::Other(value) = value.as_ref() else {
                    return Vec::new();
                };
                let Some(object) = value.as_object() else {
                    return Vec::new();
                };
                let mut members: Vec<_> = object
                    .iter()
                    .map(|(key, value)| {
                        (
                            key.clone(),
                            Self::Metadata(Arc::new(MetadataValue::Other(value.clone()))),
                        )
                    })
                    .collect();
                members.sort_unstable_by(|left, right| left.0.cmp(&right.0));
                return members;
            }
            _ => &[],
        };
        keys.iter()
            .filter_map(|key| self.field(key).map(|value| ((*key).into(), value)))
            .collect()
    }

    /// Enumerates fields in schema order or values in a native metadata array.
    pub fn elements(&self) -> Vec<Self> {
        match self {
            Self::Fields(data_type) => match data_type.as_ref() {
                DataType::Struct(schema) => schema
                    .fields()
                    .map(|field| Self::Field(Arc::new(field.clone())))
                    .collect(),
                _ => Vec::new(),
            },
            Self::Metadata(value) => match value.as_ref() {
                MetadataValue::Other(value) => value
                    .as_array()
                    .map(|values| {
                        values
                            .iter()
                            .map(|value| {
                                Self::Metadata(Arc::new(MetadataValue::Other(value.clone())))
                            })
                            .collect()
                    })
                    .unwrap_or_default(),
                _ => Vec::new(),
            },
            _ => Vec::new(),
        }
    }
}
