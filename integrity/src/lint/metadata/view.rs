use std::sync::Arc;

use delta_kernel::arrow::array::{
    Array, ArrayRef, BooleanArray, Int32Array, Int64Array, LargeListArray, LargeStringArray,
    ListArray, MapArray, PrimitiveArray, StringArray, StringViewArray, StructArray,
};
use delta_kernel::arrow::datatypes::{
    DataType, TimeUnit, TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
};
use delta_kernel::engine::arrow_conversion::scalar::extract_primitive_scalar;
use delta_kernel::expressions::Scalar;

use super::Kind;
use super::kernel_view::KernelView;

/// A borrowed-in-spirit cell retains its typed Arrow buffer instead of materializing JSON.
#[derive(Clone)]
pub(in crate::lint) enum View {
    Arrow { array: ArrayRef, row: usize },
    Kernel(KernelView),
    Clock(i64),
    Scalar(Scalar),
}

impl View {
    pub fn arrow(array: ArrayRef, row: usize) -> Option<Self> {
        (row < array.len()).then_some(Self::Arrow { array, row })
    }

    pub fn null(&self) -> bool {
        matches!(self, Self::Arrow { array, row } if array.is_null(*row))
            || matches!(self, Self::Scalar(Scalar::Null(_)))
    }

    pub fn scalar(&self) -> Option<Scalar> {
        match self {
            Self::Arrow { array, row }
                if matches!(array.data_type(), DataType::Timestamp(_, _)) =>
            {
                let DataType::Timestamp(unit, tz) = array.data_type() else {
                    return None;
                };
                let utc = tz.as_ref().is_some_and(|tz| !tz.is_empty());
                if array.is_null(*row) {
                    return Some(Scalar::Null(if utc {
                        delta_kernel::schema::DataType::TIMESTAMP
                    } else {
                        delta_kernel::schema::DataType::TIMESTAMP_NTZ
                    }));
                }
                let micros = match unit {
                    TimeUnit::Microsecond => {
                        return extract_primitive_scalar(array.as_ref(), *row).ok();
                    }
                    TimeUnit::Second => array
                        .as_any()
                        .downcast_ref::<PrimitiveArray<TimestampSecondType>>()?
                        .value(*row)
                        .checked_mul(1_000_000)?,
                    TimeUnit::Millisecond => array
                        .as_any()
                        .downcast_ref::<PrimitiveArray<TimestampMillisecondType>>()?
                        .value(*row)
                        .checked_mul(1_000)?,
                    TimeUnit::Nanosecond => {
                        let nanos = array
                            .as_any()
                            .downcast_ref::<PrimitiveArray<TimestampNanosecondType>>()?
                            .value(*row);
                        if nanos.rem_euclid(1_000) != 0 {
                            return None;
                        }
                        nanos / 1_000
                    }
                };
                Some(if utc {
                    Scalar::Timestamp(micros)
                } else {
                    Scalar::TimestampNtz(micros)
                })
            }
            Self::Arrow { array, row } => extract_primitive_scalar(array.as_ref(), *row).ok(),
            Self::Scalar(value) => Some(value.clone()),
            Self::Clock(value) => Some(Scalar::Long(*value)),
            _ => None,
        }
    }

    pub fn string(&self) -> Option<&str> {
        match self {
            Self::Arrow { array, row } => string_value(array.as_ref(), *row),
            Self::Kernel(view) => view.string(),
            Self::Scalar(Scalar::String(value)) => Some(value),
            _ => None,
        }
    }

    pub fn integer(&self) -> Option<i64> {
        match self {
            Self::Arrow { array, row } if !array.is_null(*row) => {
                if let Some(array) = array.as_any().downcast_ref::<Int64Array>() {
                    Some(array.value(*row))
                } else {
                    array
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .map(|a| i64::from(a.value(*row)))
                }
            }
            Self::Kernel(view) => view.integer(),
            Self::Clock(value) => Some(*value),
            Self::Scalar(Scalar::Long(value)) => Some(*value),
            Self::Scalar(Scalar::Integer(value)) => Some(i64::from(*value)),
            Self::Scalar(Scalar::Short(value)) => Some(i64::from(*value)),
            Self::Scalar(Scalar::Byte(value)) => Some(i64::from(*value)),
            _ => None,
        }
    }

    pub fn boolean(&self) -> Option<bool> {
        match self {
            Self::Arrow { array, row } if !array.is_null(*row) => array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .map(|a| a.value(*row)),
            Self::Kernel(view) => view.boolean(),
            Self::Scalar(Scalar::Boolean(value)) => Some(*value),
            _ => None,
        }
    }

    pub fn kind(&self, expected: Kind) -> bool {
        if self.null() {
            return false;
        }
        match self {
            Self::Arrow { array, .. }
                if expected == Kind::Object && matches!(array.data_type(), DataType::Map(_, _)) =>
            {
                array
                    .as_any()
                    .downcast_ref::<MapArray>()
                    .is_some_and(|map| {
                        matches!(
                            map.keys().data_type(),
                            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                        )
                    })
            }
            Self::Arrow { array, .. } => matches!(
                (expected, array.data_type()),
                (
                    Kind::String,
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                ) | (Kind::Integer, DataType::Int32 | DataType::Int64)
                    | (Kind::Boolean, DataType::Boolean)
                    | (Kind::Object, DataType::Struct(_) | DataType::Map(_, _))
                    | (Kind::Array, DataType::List(_) | DataType::LargeList(_))
            ),
            Self::Kernel(view) => view.kind() == Some(expected),
            Self::Clock(_) => expected == Kind::Integer,
            Self::Scalar(value) => matches!(
                (expected, value),
                (Kind::String, Scalar::String(_))
                    | (
                        Kind::Integer,
                        Scalar::Byte(_) | Scalar::Short(_) | Scalar::Integer(_) | Scalar::Long(_)
                    )
                    | (Kind::Boolean, Scalar::Boolean(_))
            ),
        }
    }

    pub fn field(&self, key: &str) -> Option<Self> {
        match self {
            Self::Arrow { array, row } if !array.is_null(*row) => {
                if let Some(array) = array.as_any().downcast_ref::<StructArray>() {
                    Self::arrow(array.column_by_name(key)?.clone(), *row)
                } else if let Some(array) = array.as_any().downcast_ref::<MapArray>() {
                    let entries = array.value(*row);
                    let mut matching = (0..entries.len())
                        .filter(|row| string_value(entries.column(0).as_ref(), *row) == Some(key));
                    let first = matching.next()?;
                    if matching.next().is_some() {
                        return None;
                    }
                    Self::arrow(entries.column(1).clone(), first)
                } else {
                    None
                }
            }
            Self::Kernel(view) => view.field(key).map(Self::Kernel),
            _ => None,
        }
    }

    pub fn members(&self) -> Vec<(String, Self)> {
        match self {
            Self::Arrow { array, row } if !array.is_null(*row) => {
                if let Some(array) = array.as_any().downcast_ref::<StructArray>() {
                    array
                        .fields()
                        .iter()
                        .zip(array.columns())
                        .map(|(field, array)| {
                            (
                                field.name().clone(),
                                Self::Arrow {
                                    array: array.clone(),
                                    row: *row,
                                },
                            )
                        })
                        .collect()
                } else if let Some(array) = array.as_any().downcast_ref::<MapArray>() {
                    let entries = array.value(*row);
                    (0..entries.len())
                        .filter_map(|row| {
                            string_value(entries.column(0).as_ref(), row).map(|key| {
                                (
                                    key.into(),
                                    Self::Arrow {
                                        array: entries.column(1).clone(),
                                        row,
                                    },
                                )
                            })
                        })
                        .collect()
                } else {
                    Vec::new()
                }
            }
            Self::Kernel(view) => view
                .members()
                .into_iter()
                .map(|(key, view)| (key, Self::Kernel(view)))
                .collect(),
            _ => Vec::new(),
        }
    }

    pub fn elements(&self) -> Vec<Self> {
        let values = match self {
            Self::Arrow { array, row } if !array.is_null(*row) => {
                if let Some(array) = array.as_any().downcast_ref::<ListArray>() {
                    array.value(*row)
                } else if let Some(array) = array.as_any().downcast_ref::<LargeListArray>() {
                    array.value(*row)
                } else {
                    return Vec::new();
                }
            }
            Self::Kernel(view) => return view.elements().into_iter().map(Self::Kernel).collect(),
            _ => return Vec::new(),
        };
        (0..values.len())
            .map(|row| Self::Arrow {
                array: Arc::clone(&values),
                row,
            })
            .collect()
    }
}

fn string_value(array: &dyn Array, row: usize) -> Option<&str> {
    if row >= array.len() || array.is_null(row) {
        return None;
    }
    if let Some(array) = array.as_any().downcast_ref::<StringArray>() {
        Some(array.value(row))
    } else if let Some(array) = array.as_any().downcast_ref::<LargeStringArray>() {
        Some(array.value(row))
    } else {
        array
            .as_any()
            .downcast_ref::<StringViewArray>()
            .map(|array| array.value(row))
    }
}
