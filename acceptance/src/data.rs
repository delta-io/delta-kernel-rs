use std::slice;
use std::sync::Arc;

use delta_kernel::arrow::array::RecordBatch;
use delta_kernel::arrow::compute::concat_batches;
use delta_kernel::arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef};
use delta_kernel::arrow::util::pretty::pretty_format_batches;
use delta_kernel::{KernelError, KernelResult};
use itertools::Itertools;

fn assert_schema_fields_match(schema: &Schema, golden: &Schema) -> KernelResult<()> {
    let schema_stripped = strip_metadata(schema);
    let golden_stripped = strip_metadata(golden);
    if schema_stripped.fields() != golden_stripped.fields() {
        return Err(KernelError::generic(format!(
            "Schema mismatch:\nActual: {:?}\nExpected: {:?}",
            schema_stripped.fields(),
            golden_stripped.fields()
        )));
    }
    Ok(())
}

/// Recursively strip metadata from schema and all nested fields.
fn strip_metadata(schema: &Schema) -> Schema {
    fn strip_field(field: &Field) -> Field {
        Field::new(
            field.name(),
            strip_type(field.data_type()),
            field.is_nullable(),
        )
    }

    fn strip_type(dt: &DataType) -> DataType {
        match dt {
            DataType::Struct(fields) => DataType::Struct(Fields::from(
                fields.iter().map(|f| strip_field(f)).collect_vec(),
            )),
            DataType::List(f) => DataType::List(Arc::new(strip_field(f))),
            DataType::LargeList(f) => DataType::LargeList(Arc::new(strip_field(f))),
            DataType::FixedSizeList(f, n) => DataType::FixedSizeList(Arc::new(strip_field(f)), *n),
            DataType::Map(f, sorted) => DataType::Map(Arc::new(strip_field(f)), *sorted),
            other => other.clone(),
        }
    }
    Schema::new(schema.fields().iter().map(|f| strip_field(f)).collect_vec())
}

pub fn assert_data_matches(
    result: Vec<RecordBatch>,
    result_schema: &SchemaRef,
    expected: RecordBatch,
) -> KernelResult<()> {
    let all_data = concat_batches(result_schema, result.iter())?;

    // Validate schemas match
    assert_schema_fields_match(all_data.schema().as_ref(), expected.schema().as_ref())?;

    // Format both batches as strings for order-independent comparison
    let actual_str = pretty_format_batches(slice::from_ref(&all_data))
        .map_err(|e| KernelError::generic(format!("Failed to format actual: {}", e)))?
        .to_string();
    let expected_str = pretty_format_batches(slice::from_ref(&expected))
        .map_err(|e| KernelError::generic(format!("Failed to format expected: {}", e)))?
        .to_string();

    let mut actual_lines: Vec<&str> = actual_str.trim().lines().collect();
    let mut expected_lines: Vec<&str> = expected_str.trim().lines().collect();

    // Sort data lines (skip header at indices 0-1 and footer at last index)
    let num_actual = actual_lines.len();
    let num_expected = expected_lines.len();
    if num_actual > 3 {
        actual_lines[2..num_actual - 1].sort_unstable();
    }
    if num_expected > 3 {
        expected_lines[2..num_expected - 1].sort_unstable();
    }

    // Compare sorted lines
    if actual_lines != expected_lines {
        return Err(KernelError::generic(format!(
            "Data mismatch:\nExpected:\n{}\nActual:\n{}",
            expected_lines.join("\n"),
            actual_lines.join("\n")
        )));
    }

    Ok(())
}
