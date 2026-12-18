//! Arrow decoding support for exact Parquet reads.

use std::borrow::Cow;
use std::collections::HashSet;
use std::sync::Arc;

use bytes::Bytes;
use delta_kernel_derive::internal_api;

use crate::arrow::array::{Array, Int64Array, RecordBatch};
use crate::arrow::buffer::{BooleanBuffer, Buffer};
use crate::arrow::datatypes::{DataType, Field};
use crate::arrow::error::ArrowError;
use crate::engine::arrow_conversion::TryIntoArrow as _;
use crate::engine::arrow_data::ArrowEngineData;
use crate::engine::arrow_expression::evaluate_expression::evaluate_predicate;
use crate::engine::arrow_utils::{
    ReorderIndex, fixup_parquet_batch, ordering_needs_row_indexes, parquet_projection,
};
use crate::engine::reader_options;
use crate::expressions::ColumnName;
use crate::parquet::arrow::arrow_reader::{
    ArrowPredicateFn, ArrowReaderBuilder, ArrowReaderMetadata, ParquetRecordBatchReaderBuilder,
    RowFilter, RowSelection,
};
use crate::parquet::arrow::{ProjectionMask, RowNumber};
use crate::parquet::errors::ParquetError;
use crate::schema::{DataType as KernelDataType, SchemaRef, StructField, StructType};
use crate::transforms::{SchemaTransform, transform_output_type};
use crate::utils::FoldWithOption as _;
use crate::{
    EngineData, FileDataReadResultIterator, FileRowSelection, KernelError, KernelResult,
    ParquetReadOptions, PredicateRef,
};

/// An exact read whose projection and predicate references have been checked against its schema.
#[internal_api]
pub(crate) struct ParquetReadRequest {
    read_schema: SchemaRef,
    options: ParquetReadOptions,
}

impl ParquetReadRequest {
    /// Validates the requested output and filter references before the handler opens the file.
    #[internal_api]
    pub(crate) fn try_new(
        read_schema: SchemaRef,
        options: ParquetReadOptions,
    ) -> KernelResult<Self> {
        options.validate(&read_schema)?;
        Ok(Self {
            read_schema,
            options,
        })
    }

    /// Decodes an in-memory file, including files downloaded from presigned URLs.
    #[internal_api]
    pub(crate) fn read_bytes(
        self,
        bytes: Bytes,
        file_location: String,
        batch_size: Option<usize>,
    ) -> KernelResult<FileDataReadResultIterator> {
        let metadata = ArrowReaderMetadata::load(&bytes, reader_options())?;
        let (builder, finish) = self.configure(metadata, file_location, |metadata| {
            ParquetRecordBatchReaderBuilder::new_with_metadata(bytes, metadata)
        })?;
        let reader = builder
            .fold_with(batch_size, ParquetRecordBatchReaderBuilder::with_batch_size)
            .build()
            .map_err(parquet_read_error)?;
        Ok(Box::new(reader.map(move |batch| {
            Ok(Box::new(finish(batch?)?) as Box<dyn EngineData>)
        })))
    }

    /// Configures a reader from the file footer and returns the function that reconciles
    /// each decoded batch with the output schema.
    #[internal_api]
    pub(crate) fn configure<T>(
        self,
        metadata: ArrowReaderMetadata,
        file_location: String,
        make_builder: impl FnOnce(ArrowReaderMetadata) -> ArrowReaderBuilder<T>,
    ) -> KernelResult<(
        ArrowReaderBuilder<T>,
        impl Fn(RecordBatch) -> KernelResult<ArrowEngineData> + 'static,
    )> {
        let Self {
            read_schema,
            options,
        } = self;
        let output_schema = options.output_schema().unwrap_or(&read_schema).clone();
        for field in output_schema.fields() {
            NonEmptyStructs.transform_struct_field(field)?;
        }
        let (output_ordering, projection) =
            parquet_projection(&read_schema, &output_schema, &metadata)?;
        let total_rows = validated_row_count(
            metadata.metadata().file_metadata().num_rows(),
            metadata
                .metadata()
                .row_groups()
                .iter()
                .map(|group| group.num_rows()),
        )?;
        let selection = options
            .row_selection()
            .map(|selection| plan_selection(selection, total_rows))
            .transpose()?;

        let output_needs_indexes = ordering_needs_row_indexes(&output_ordering);
        let (filter, virtual_row_indexes) = match options.row_filter() {
            Some(predicate) => {
                let (filter, needs_indexes) = plan_row_filter(
                    &metadata,
                    &read_schema,
                    predicate.clone(),
                    output_needs_indexes,
                    file_location.clone(),
                )?;
                (Some(filter), needs_indexes)
            }
            None => (None, output_needs_indexes),
        };
        let metadata = if virtual_row_indexes {
            with_row_numbers(metadata)?
        } else {
            metadata
        };
        let offset = usize::try_from(options.result_offset()).map_err(KernelError::generic_err)?;
        let limit = options
            .result_limit()
            .map(usize::try_from)
            .transpose()
            .map_err(KernelError::generic_err)?;
        let builder = make_builder(metadata)
            .fold_with(selection, ArrowReaderBuilder::with_row_selection)
            .fold_with(filter, ArrowReaderBuilder::with_row_filter)
            .with_offset(offset)
            .fold_with(limit, ArrowReaderBuilder::with_limit)
            .fold_with(projection, ArrowReaderBuilder::with_projection);
        Ok((builder, move |batch| {
            reconcile(
                batch,
                &output_ordering,
                &output_schema,
                virtual_row_indexes,
                &file_location,
            )
        }))
    }
}

/// Recovers the original kernel error when Parquet propagates an Arrow row filter failure.
#[internal_api]
pub(crate) fn parquet_read_error(error: ParquetError) -> KernelError {
    // The synchronous reader evaluates filters in build(), the async reader while polling.
    let ParquetError::External(source) = error else {
        return error.into();
    };
    let arrow = match source.downcast::<ArrowError>() {
        Ok(error) => *error,
        Err(source) => return ParquetError::External(source).into(),
    };
    let ArrowError::ExternalError(source) = arrow else {
        return ParquetError::from(arrow).into();
    };
    match source.downcast::<KernelError>() {
        Ok(error) => *error,
        Err(source) => ParquetError::from(ArrowError::ExternalError(source)).into(),
    }
}

fn plan_selection(selection: &FileRowSelection, rows: usize) -> KernelResult<RowSelection> {
    if let Some((bytes, _)) = selection.as_keep_mask() {
        selection.validate(rows as u64)?;
        let bits = BooleanBuffer::new(Buffer::from_slice_ref(bytes), 0, rows);
        return Ok(RowSelection::from_boolean_buffer(bits));
    }

    // Validating against the footer bounds both endpoints by a representable usize.
    let ranges = selection.ranges(rows as u64)?;
    Ok(RowSelection::from_consecutive_ranges(
        ranges.map(|range| range.start as usize..range.end as usize),
        rows,
    ))
}

fn plan_row_filter(
    metadata: &ArrowReaderMetadata,
    read_schema: &StructType,
    predicate: PredicateRef,
    output_needs_indexes: bool,
    location: String,
) -> KernelResult<(RowFilter, bool)> {
    let mut projection = PredicateProjection {
        references: predicate.references(),
        path: Vec::new(),
    };
    let predicate_schema = Arc::new(match projection.transform_struct(read_schema) {
        Some(schema) => schema.into_owned(),
        None => StructType::try_new([])?,
    });
    for field in predicate_schema.fields() {
        NonEmptyStructs.transform_struct_field(field)?;
    }
    let empty = RecordBatch::new_empty(Arc::new(predicate_schema.as_ref().try_into_arrow()?));
    // Catch unsupported predicates before reading pages. Conditional branches can still fail
    // when evaluated on actual rows.
    evaluate_predicate(&predicate, &empty, false)?;
    let (ordering, mask) = parquet_projection(read_schema, &predicate_schema, metadata)?;
    let row_indexes = output_needs_indexes || ordering_needs_row_indexes(&ordering);

    let callback = ArrowPredicateFn::new(mask.unwrap_or_else(ProjectionMask::all), move |batch| {
        reconcile(batch, &ordering, &predicate_schema, row_indexes, &location)
            .and_then(|batch| evaluate_predicate(&predicate, batch.record_batch(), false))
            .map_err(|error| ArrowError::ExternalError(Box::new(error)))
    });
    Ok((RowFilter::new(vec![Box::new(callback)]), row_indexes))
}

fn with_row_numbers(metadata: ArrowReaderMetadata) -> KernelResult<ArrowReaderMetadata> {
    // TODO(#3966): Support Arrow 59 row indexes without the i16 row-group ordinal limit.
    #[cfg(all(feature = "arrow-59", not(feature = "arrow-60")))]
    if metadata.metadata().num_row_groups() > i16::MAX as usize + 1 {
        return Err(KernelError::unsupported(
            "Exact Parquet reads with Arrow 59 do not support row indexes in files \
             with more than 32,768 row groups",
        ));
    }
    // RowNumber requires unique ordinals in footer order. Writers may omit them.
    let footer = metadata.metadata();
    let footer = if footer
        .row_groups()
        .iter()
        .enumerate()
        .all(|(index, group)| {
            group
                .ordinal()
                .is_some_and(|ordinal| usize::try_from(ordinal) == Ok(index))
        }) {
        Arc::clone(footer)
    } else {
        let mut footer = footer.as_ref().clone().into_builder();
        let groups = footer
            .take_row_groups()
            .into_iter()
            .enumerate()
            .map(|(index, group)| {
                let ordinal = index.try_into().map_err(KernelError::generic_err)?;
                Ok(group.into_builder().set_ordinal(ordinal).build()?)
            })
            .collect::<KernelResult<Vec<_>>>()?;
        Arc::new(footer.set_row_groups(groups).build())
    };
    let field =
        Field::new("__kernel_row_number", DataType::Int64, false).with_extension_type(RowNumber);
    Ok(ArrowReaderMetadata::try_new(
        footer,
        reader_options().with_virtual_columns(vec![Arc::new(field)])?,
    )?)
}

fn validated_row_count(
    file_rows: i64,
    group_rows: impl IntoIterator<Item = i64>,
) -> KernelResult<usize> {
    let total_rows = usize::try_from(file_rows).map_err(KernelError::generic_err)?;
    let mut sum = 0usize;
    for rows in group_rows {
        let rows = usize::try_from(rows).map_err(KernelError::generic_err)?;
        sum = sum
            .checked_add(rows)
            .ok_or_else(|| KernelError::generic("Parquet row-group counts overflow"))?;
    }
    if sum != total_rows {
        return Err(KernelError::generic(
            "Parquet row-group counts do not match the file row count",
        ));
    }
    Ok(total_rows)
}

struct NonEmptyStructs;

impl<'a> SchemaTransform<'a> for NonEmptyStructs {
    transform_output_type!(|'a, T| KernelResult<()>);

    fn transform_struct(&mut self, schema: &'a StructType) -> KernelResult<()> {
        if schema.num_fields() == 0 {
            return Err(KernelError::unsupported(
                "Empty nested structs in Parquet reads",
            ));
        }
        self.recurse_into_struct(schema)
    }
}

struct PredicateProjection<'a> {
    references: HashSet<&'a ColumnName>,
    path: Vec<String>,
}

impl<'a> SchemaTransform<'a> for PredicateProjection<'_> {
    transform_output_type!(|'a, T| Option<Cow<'a, T>>);

    fn transform_struct_field(&mut self, field: &'a StructField) -> Option<Cow<'a, StructField>> {
        self.path.push(field.name().clone());
        let projected = if self
            .references
            .iter()
            .any(|column| column.path() == self.path)
        {
            Some(Cow::Borrowed(field))
        } else if self
            .references
            .iter()
            .any(|column| column.path().starts_with(&self.path))
        {
            if matches!(field.data_type(), KernelDataType::File(_)) {
                // FILE locator validation depends on siblings of the referenced leaf.
                Some(Cow::Borrowed(field))
            } else {
                self.recurse_into_struct_field(field)
            }
        } else {
            None
        };
        self.path.pop();
        projected
    }
}

fn reconcile(
    mut batch: RecordBatch,
    ordering: &[ReorderIndex],
    schema: &SchemaRef,
    virtual_row_indexes: bool,
    file_location: &str,
) -> KernelResult<ArrowEngineData> {
    let row_numbers = if virtual_row_indexes {
        let column = batch
            .num_columns()
            .checked_sub(1)
            .ok_or_else(|| KernelError::generic("Missing virtual row indexes"))?;
        let array = batch.remove_column(column);
        Some(
            array
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| KernelError::generic("Invalid virtual row indexes"))?
                .clone(),
        )
    } else {
        None
    };
    fixup_parquet_batch(
        batch,
        ordering,
        row_numbers,
        Some(file_location),
        Some(schema),
    )
}

#[cfg(test)]
mod tests;
