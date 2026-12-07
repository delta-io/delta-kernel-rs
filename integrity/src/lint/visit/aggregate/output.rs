//! Project shared result columns into each consumer's exact field order without copying arrays.
//!
//! The standard decoder receives the projected schema with declared nullability and metadata.
//! Root coverage distinguishes a completed result from unsupported or incomplete contributions.

use std::sync::Arc;

use delta_kernel::arrow::array::RecordBatch;
use delta_kernel::arrow::datatypes::{Field, Schema};
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use delta_kernel::schema::SchemaRef;
use delta_kernel::{KernelError, KernelResult};

use crate::lint::Location;
use crate::lint::visit::typed::{Diagnostics, Root};

/// Shared materialized output, with each consumer's declared columns mapped into the wider batch.
pub(in crate::lint) struct Output {
    pub(super) provider: Result<(), String>,
    pub(super) batches: Vec<(RecordBatch, ColumnMapping, Vec<Location>)>,
    pub(super) unknown: Vec<Location>,
    pub(super) incomplete: bool,
    pub(super) unsupported: Option<String>,
    pub(super) closed: bool,
    pub(super) action_input: bool,
}

impl Output {
    pub(super) fn project(
        &self,
        batch: &RecordBatch,
        mapping: &[(String, String)],
        expected: &SchemaRef,
    ) -> KernelResult<RecordBatch> {
        let mut columns = Vec::new();
        for field in expected.fields() {
            let actual_name = mapping
                .iter()
                .find_map(|(declared, actual)| (declared == field.name()).then_some(actual))
                .ok_or_else(|| {
                    KernelError::internal_error("aggregate output field was not mapped")
                })?;
            let index = batch.schema().index_of(actual_name)?;
            let actual = batch.schema().field(index).clone().with_name(field.name());
            let expected: Field = field.try_into_arrow()?;
            if actual != expected {
                return Err(KernelError::invalid_struct_data(format!(
                    "aggregate field {} does not exactly match its derived schema",
                    field.name()
                )));
            }
            columns.push(batch.column(index).clone());
        }
        let schema: Schema = expected.as_ref().try_into_arrow()?;
        Ok(RecordBatch::try_new_with_options(
            Arc::new(schema),
            columns,
            &delta_kernel::arrow::array::RecordBatchOptions::new()
                .with_row_count(Some(batch.num_rows())),
        )?)
    }

    pub(super) fn finish<K: Root>(&self, _: &K::Frame<'_>, d: &mut Diagnostics<'_, '_>) {
        if self.action_input && !self.closed {
            d.gap_here("original action enumeration is incomplete or ambiguous");
        } else if !self.incomplete && self.unsupported.is_none() {
            d.evaluated_here();
        }
    }
}

pub(super) type ColumnMapping = Vec<(String, String)>;
