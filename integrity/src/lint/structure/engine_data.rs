//! Copies declarative EngineData columns into Arrow while retaining conversion evidence.

use std::sync::{Arc, LazyLock};

use delta_kernel::arrow::array::{
    ArrayRef, BooleanArray, Float32Array, Float64Array, Int32Array, Int64Array, ListBuilder,
    MapBuilder, MapFieldNames, RecordBatch, StringArray, StringBuilder, StructArray,
};
use delta_kernel::arrow::buffer::NullBuffer;
use delta_kernel::arrow::datatypes::{DataType, Field, Schema};
use delta_kernel::engine_data::{EngineData, GetData, RowVisitor};
use delta_kernel::expressions::ColumnName;
use delta_kernel::schema::DataType as KernelDataType;
use delta_kernel::{KernelError, KernelResult};

use super::{SourceIssue, child, issue, nullable_schema, type_name};
use crate::lint::{DiagnosticKind, EvidenceRef, PathSegment};

#[derive(Debug)]
pub(super) enum ConversionFailure {
    Unsupported(String),
    Operational(KernelError),
}

impl From<KernelError> for ConversionFailure {
    fn from(error: KernelError) -> Self {
        Self::Operational(error)
    }
}

/// Copies supported action columns through EngineData's typed visitors, preserving nulls.
pub(super) fn to_arrow(
    data: &dyn EngineData,
    schema: &Schema,
    origin: &EvidenceRef,
    issues: &mut Vec<SourceIssue>,
) -> Result<RecordBatch, ConversionFailure> {
    copy_to_arrow(
        data,
        Arc::new(nullable_schema(schema)),
        Some(origin),
        issues,
    )
}

/// Copies query output through the existing typed bridge while preserving its declared schema.
pub(in crate::lint) fn query_to_arrow(
    data: &dyn EngineData,
    schema: Arc<Schema>,
) -> KernelResult<RecordBatch> {
    let mut issues = Vec::new();
    let batch = copy_to_arrow(data, schema, None, &mut issues).map_err(|error| match error {
        ConversionFailure::Unsupported(reason) => KernelError::unsupported(reason),
        ConversionFailure::Operational(error) => error,
    })?;
    if let Some(issue) = issues.first() {
        return Err(KernelError::generic(format!(
            "query result conversion: {}",
            issue.observed
        )));
    }
    Ok(batch)
}

/// Checks schema-only export support using the same leaf selection as the runtime visitor.
pub(in crate::lint) fn validate_query_schema(schema: &Schema) -> KernelResult<()> {
    schema
        .fields()
        .iter()
        .try_for_each(|field| validate_query_field(field))
}

fn validate_query_field(field: &Field) -> KernelResult<()> {
    match field.data_type() {
        DataType::Struct(fields) => fields
            .iter()
            .try_for_each(|field| validate_query_field(field)),
        data_type if leaf_types(data_type).is_empty() => Err(KernelError::unsupported(format!(
            "plan visitor cannot export {}",
            type_name(data_type)
        ))),
        _ => Ok(()),
    }
}

fn copy_to_arrow(
    data: &dyn EngineData,
    schema: Arc<Schema>,
    origin: Option<&EvidenceRef>,
    issues: &mut Vec<SourceIssue>,
) -> Result<RecordBatch, ConversionFailure> {
    let active = vec![true; data.len()];
    let columns = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            let evidence = origin
                .map(|origin| child(origin, PathSegment::Key(field.name().clone()), index, true));
            bridge_field(data, field, &[], evidence.as_ref(), &active, issues)
        })
        .collect::<Result<Vec<_>, _>>()?;
    RecordBatch::try_new_with_options(
        schema,
        columns,
        &delta_kernel::arrow::array::RecordBatchOptions::new().with_row_count(Some(data.len())),
    )
    .map_err(KernelError::from)
    .map_err(ConversionFailure::Operational)
}

fn bridge_field(
    data: &dyn EngineData,
    field: &Field,
    parent: &[String],
    evidence: Option<&EvidenceRef>,
    active: &[bool],
    issues: &mut Vec<SourceIssue>,
) -> Result<ArrayRef, ConversionFailure> {
    let mut path = parent.to_vec();
    path.push(field.name().clone());
    let name = ColumnName::new(path.clone());
    if let DataType::Struct(fields) = field.data_type() {
        let nulls = data.is_null(&name)?;
        if nulls.len() != data.len() {
            return Err(
                KernelError::generic("struct null mask has an unexpected row count").into(),
            );
        }
        let child_active: Vec<_> = active
            .iter()
            .zip(&nulls)
            .map(|(active, null)| *active && !null)
            .collect();
        let columns = fields
            .iter()
            .enumerate()
            .map(|(index, field)| {
                let nested = evidence.map(|evidence| {
                    child(
                        evidence,
                        PathSegment::Key(field.name().clone()),
                        index,
                        true,
                    )
                });
                bridge_field(data, field, &path, nested.as_ref(), &child_active, issues)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let nulls = NullBuffer::from(nulls.into_iter().map(|null| !null).collect::<Vec<_>>());
        return StructArray::try_new_with_length(fields.clone(), columns, Some(nulls), data.len())
            .map(|array| Arc::new(array) as ArrayRef)
            .map_err(KernelError::from)
            .map_err(ConversionFailure::Operational);
    }
    let mut visitor = LeafVisitor {
        field: field.clone(),
        array: None,
        evidence: evidence.cloned(),
        active,
        issues: Vec::new(),
        unrepresentable: false,
    };
    if visitor.selected_column_names_and_types().1.is_empty() {
        return Err(ConversionFailure::Unsupported(format!(
            "plan visitor cannot export {}",
            type_name(field.data_type())
        )));
    }
    let result = data.visit_rows(&[name], &mut visitor);
    issues.append(&mut visitor.issues);
    if visitor.unrepresentable {
        return Err(ConversionFailure::Unsupported(
            "null map key cannot be represented by valid Arrow".into(),
        ));
    }
    result?;
    visitor
        .array
        .ok_or_else(|| KernelError::generic("plan visitor did not produce a leaf array").into())
}

struct LeafVisitor<'a> {
    field: Field,
    array: Option<ArrayRef>,
    evidence: Option<EvidenceRef>,
    active: &'a [bool],
    issues: Vec<SourceIssue>,
    unrepresentable: bool,
}

impl RowVisitor for LeafVisitor<'_> {
    fn selected_column_names_and_types(
        &self,
    ) -> (&'static [ColumnName], &'static [KernelDataType]) {
        let types = leaf_types(self.field.data_type());
        (&[], types)
    }

    fn visit<'a>(&mut self, rows: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        if rows != self.active.len() || getters.len() != 1 || self.array.is_some() {
            return Err(KernelError::generic(
                "plan visitor returned an unexpected row/getter population",
            ));
        }
        let getter = getters
            .first()
            .ok_or_else(|| KernelError::generic("missing plan column getter"))?;
        let name = self.field.name();
        let array: ArrayRef = match self.field.data_type() {
            DataType::Boolean => Arc::new(BooleanArray::from(
                (0..rows)
                    .map(|row| {
                        if self.active[row] {
                            getter.get_bool(row, name)
                        } else {
                            Ok(None)
                        }
                    })
                    .collect::<KernelResult<Vec<_>>>()?,
            )),
            DataType::Int32 => Arc::new(Int32Array::from(
                (0..rows)
                    .map(|row| {
                        if self.active[row] {
                            getter.get_int(row, name)
                        } else {
                            Ok(None)
                        }
                    })
                    .collect::<KernelResult<Vec<_>>>()?,
            )),
            DataType::Int64 => Arc::new(Int64Array::from(
                (0..rows)
                    .map(|row| {
                        if self.active[row] {
                            getter.get_long(row, name)
                        } else {
                            Ok(None)
                        }
                    })
                    .collect::<KernelResult<Vec<_>>>()?,
            )),
            DataType::Float32 => Arc::new(Float32Array::from(
                (0..rows)
                    .map(|row| {
                        if self.active[row] {
                            getter.get_float(row, name)
                        } else {
                            Ok(None)
                        }
                    })
                    .collect::<KernelResult<Vec<_>>>()?,
            )),
            DataType::Float64 => Arc::new(Float64Array::from(
                (0..rows)
                    .map(|row| {
                        if self.active[row] {
                            getter.get_double(row, name)
                        } else {
                            Ok(None)
                        }
                    })
                    .collect::<KernelResult<Vec<_>>>()?,
            )),
            DataType::Utf8 => Arc::new(StringArray::from(
                (0..rows)
                    .map(|row| {
                        if self.active[row] {
                            getter.get_str(row, name)
                        } else {
                            Ok(None)
                        }
                    })
                    .collect::<KernelResult<Vec<_>>>()?,
            )),
            DataType::List(element) => {
                let mut builder =
                    ListBuilder::new(StringBuilder::new()).with_field(element.clone());
                for row in 0..rows {
                    if !self.active[row] {
                        builder.append(false);
                        continue;
                    }
                    if let Some(list) = getter.get_list(row, name)? {
                        for value in list.iter() {
                            builder.values().append_option(value);
                        }
                        builder.append(true);
                    } else {
                        builder.append(false);
                    }
                }
                Arc::new(builder.finish())
            }
            DataType::Map(entries, _) => {
                let DataType::Struct(fields) = entries.data_type() else {
                    return Err(KernelError::generic("map entries are not a struct"));
                };
                let key = fields
                    .first()
                    .ok_or_else(|| KernelError::generic("map key field absent"))?;
                let value = fields
                    .get(1)
                    .ok_or_else(|| KernelError::generic("map value field absent"))?;
                let names = MapFieldNames {
                    entry: entries.name().clone(),
                    key: key.name().clone(),
                    value: value.name().clone(),
                };
                let mut builder =
                    MapBuilder::new(Some(names), StringBuilder::new(), StringBuilder::new())
                        .with_keys_field(key.clone())
                        .with_values_field(value.clone());
                for row in 0..rows {
                    if !self.active[row] {
                        builder.append(false).map_err(KernelError::from)?;
                        continue;
                    }
                    if let Some(map) = getter.get_map(row, name)? {
                        for (index, (key, value)) in map.iter_nullable().enumerate() {
                            if key.is_none() {
                                let Some(evidence) = &self.evidence else {
                                    return Err(KernelError::generic(
                                        "query result contains a null map key",
                                    ));
                                };
                                let mut origin =
                                    child(evidence, PathSegment::Index(index), index, true);
                                origin.origin.source.first_line = row + 1;
                                self.issues.push(issue(
                                    &origin,
                                    DiagnosticKind::Violation,
                                    "non-null map key",
                                    "null key".into(),
                                ));
                                self.unrepresentable = true;
                            }
                            builder.keys().append_option(key);
                            builder.values().append_option(value);
                        }
                        builder.append(true).map_err(KernelError::from)?;
                    } else {
                        builder.append(false).map_err(KernelError::from)?;
                    }
                }
                // Arrow forbids null keys; retain their observations before rejecting conversion.
                if self.unrepresentable {
                    return Err(KernelError::Unsupported("null map key".into()));
                }
                Arc::new(builder.finish())
            }
            other => {
                return Err(KernelError::Unsupported(format!(
                    "plan action leaf {other}"
                )));
            }
        };
        self.array = Some(array);
        Ok(())
    }
}

fn leaf_types(data_type: &DataType) -> &'static [KernelDataType] {
    static LIST: LazyLock<KernelDataType> =
        LazyLock::new(|| delta_kernel::schema::ArrayType::new(KernelDataType::STRING, true).into());
    static MAP: LazyLock<KernelDataType> = LazyLock::new(|| {
        delta_kernel::schema::MapType::new(KernelDataType::STRING, KernelDataType::STRING, true)
            .into()
    });
    match data_type {
        DataType::Boolean => &[KernelDataType::BOOLEAN][..],
        DataType::Int32 => &[KernelDataType::INTEGER][..],
        DataType::Int64 => &[KernelDataType::LONG][..],
        DataType::Float32 => &[KernelDataType::FLOAT][..],
        DataType::Float64 => &[KernelDataType::DOUBLE][..],
        DataType::Utf8 => &[KernelDataType::STRING][..],
        DataType::List(element) if element.data_type() == &DataType::Utf8 => {
            std::slice::from_ref(&*LIST)
        }
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(fields)
                if fields.len() == 2
                    && fields
                        .iter()
                        .all(|field| field.data_type() == &DataType::Utf8) =>
            {
                std::slice::from_ref(&*MAP)
            }
            _ => &[],
        },
        _ => &[],
    }
}
