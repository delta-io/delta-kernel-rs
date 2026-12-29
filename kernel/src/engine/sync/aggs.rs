//! Aggregate evaluation for the synchronous plan executor.

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;

use itertools::Itertools;

use super::plan::encode_keys_as_rows;
use crate::arrow::array::{
    Array, ArrayRef, Int64Array, ListArray, RecordBatch, new_empty_array, new_null_array,
};
use crate::arrow::buffer::OffsetBuffer;
use crate::arrow::compute::interleave;
use crate::arrow::datatypes::{DataType as ArrowDataType, Field};
use crate::arrow::row::OwnedRow;
use crate::engine::arrow_conversion::TryIntoArrow as _;
use crate::engine::arrow_expression::evaluate_expression::{extract_column, extract_column_ref};
use crate::expressions::ColumnName;
use crate::plans::ir::nodes::{Agg, Aggregate, CollectListOperands, NonNullByOperands};
use crate::schema::DataType;
use crate::{KernelError, KernelResult};

/// A specific row of input: `(batch index, row index)`.
type InputRow = (usize, usize);

/// Batch-scoped row updater produced by [`BoundAggregate::prepare`].
trait AggUpdater {
    /// Applies `row` to the agg's `state`
    fn update(&self, state: &mut dyn Any, row: InputRow) -> KernelResult<()>;
}

/// Bound aggregate operator: init/prepare/materialize with type-erased per-group state.
trait BoundAggregate {
    /// Creates a new agg state (i.e. NULL for MIN, 0 for COUNT)
    fn init_state(&self) -> Box<dyn Any>;
    /// Creates an `AggUpdater` for processing the rows of `batch`
    fn prepare<'a>(&'a self, batch: &'a RecordBatch) -> KernelResult<Box<dyn AggUpdater + 'a>>;
    /// Finalize agg states and write them to a single output column
    fn finalize(&self, states: &[&dyn Any], input: &[RecordBatch]) -> KernelResult<ArrayRef>;
}

/// Evaluates an [`Aggregate`].
/// `MIN`, `MAX`, and `SUM` require LONG operands. `MIN_NON_NULL_BY` and `MAX_NON_NULL_BY`
/// require LONG keys, but accept any value and sentinel type. `COUNT`, `FIRST_NON_NULL`, and
/// `COLLECT_LIST` accept any operand type, including structs.
pub(super) fn eval_aggregate(
    aggregate: &Aggregate,
    input: &[RecordBatch],
) -> KernelResult<Vec<RecordBatch>> {
    let ops: Vec<Box<dyn BoundAggregate>> = aggregate
        .aggs
        .iter()
        .zip(aggregate.schema.fields().skip(aggregate.group_by.len()))
        .map(|(agg, field)| bind_aggregate(agg, field.data_type()))
        .try_collect()?;

    // Each group tracks a representative input row and per-agg states as we route rows to it.
    let mut groups = HashMap::<OwnedRow, (InputRow, Vec<Box<dyn Any>>)>::new();
    let initial_aggs = || ops.iter().map(|op| op.init_state()).collect();
    for (batch_idx, batch) in input.iter().enumerate() {
        let updaters: Vec<_> = ops.iter().map(|op| op.prepare(batch)).try_collect()?;
        let group_keys = encode_keys_as_rows(batch, &aggregate.group_by)?;
        for (row_idx, group_key) in group_keys.into_iter().enumerate() {
            let row = (batch_idx, row_idx);
            let (_, aggs) = groups
                .entry(group_key)
                .or_insert_with(|| (row, initial_aggs()));
            for (updater, agg_state) in updaters.iter().zip(aggs) {
                updater.update(agg_state.as_mut(), row)?;
            }
        }
    }

    // Handle empty input. Grouped: no rows. Ungrouped: one synthetic group of initial agg states.
    let output_schema = Arc::new(aggregate.schema.as_ref().try_into_arrow()?);
    let (reps, mut aggs_by_group): (Vec<_>, Vec<_>) = groups.into_values().unzip();
    if aggs_by_group.is_empty() {
        if !aggregate.group_by.is_empty() {
            return Ok(vec![]);
        }
        aggs_by_group.push(initial_aggs());
    }

    // Materialize the grouping key columns, followed by agg columns
    let mut output_arrays = Vec::with_capacity(aggregate.schema.fields().len());
    for group_by in &aggregate.group_by {
        let arrays = extract_column_values(input, group_by)?;
        output_arrays.push(interleave_column_values(&arrays, &reps)?);
    }
    for (agg_idx, op) in ops.iter().enumerate() {
        let states = Vec::from_iter(aggs_by_group.iter().map(|aggs| aggs[agg_idx].as_ref()));
        output_arrays.push(op.finalize(&states, input)?);
    }

    Ok(vec![RecordBatch::try_new(output_schema, output_arrays)?])
}

// Extracts the named column from each of the input batches
fn extract_column_values(input: &[RecordBatch], name: &ColumnName) -> KernelResult<Vec<ArrayRef>> {
    input
        .iter()
        .map(|batch| extract_column(batch, name))
        .try_collect()
}

// Thin wrapper around arrow `interleave` that converts our `&[ArrayRef]` into `&[&dyn Array]`
fn interleave_column_values(arrays: &[ArrayRef], indices: &[InputRow]) -> KernelResult<ArrayRef> {
    let refs = Vec::from_iter(arrays.iter().map(|c| c.as_ref()));
    Ok(interleave(&refs, indices)?)
}

fn bind_aggregate(agg: &Agg, output_type: &DataType) -> KernelResult<Box<dyn BoundAggregate>> {
    match agg {
        Agg::Min(value) => {
            let op = LongAccumulator::MinMax(Comparison::Min);
            LongAccumulatorAgg::try_new(value, output_type, op)
        }
        Agg::Max(value) => {
            let op = LongAccumulator::MinMax(Comparison::Max);
            LongAccumulatorAgg::try_new(value, output_type, op)
        }
        Agg::Sum(value) => LongAccumulatorAgg::try_new(value, output_type, LongAccumulator::Sum),
        Agg::Count(value) => CountAgg::try_new(Some(value), output_type),
        Agg::CountStar => CountAgg::try_new(None, output_type),
        Agg::FirstNonNull(column) => Ok(Box::new(FirstNonNullAgg::try_new(column, output_type)?)),
        Agg::MinNonNullBy(ops) => NonNullByAgg::try_new(ops, output_type, Comparison::Min),
        Agg::MaxNonNullBy(ops) => NonNullByAgg::try_new(ops, output_type, Comparison::Max),
        Agg::CollectList(ops) => CollectListAgg::try_new(ops, output_type),
    }
}

struct FirstNonNullAgg {
    column: ColumnName,
    output_type: ArrowDataType,
}

impl FirstNonNullAgg {
    fn try_new(column: &ColumnName, output_type: &DataType) -> KernelResult<Self> {
        Ok(Self {
            column: column.clone(),
            output_type: output_type.try_into_arrow()?,
        })
    }
}

struct FirstNonNullState(Option<InputRow>);

impl BoundAggregate for FirstNonNullAgg {
    fn init_state(&self) -> Box<dyn Any> {
        Box::new(FirstNonNullState(None))
    }

    fn prepare<'a>(&'a self, batch: &'a RecordBatch) -> KernelResult<Box<dyn AggUpdater + 'a>> {
        Ok(Box::new(FirstNonNullUpdater(extract_column(
            batch,
            &self.column,
        )?)))
    }

    fn finalize(&self, states: &[&dyn Any], input: &[RecordBatch]) -> KernelResult<ArrayRef> {
        let mut arrays = extract_column_values(input, &self.column)?;
        arrays.push(new_null_array(&self.output_type, 1));
        let null_row = (input.len(), 0);
        let rows: Vec<_> = states
            .iter()
            .map(|state| -> KernelResult<_> {
                let state = downcast_state::<FirstNonNullState>(*state)?;
                Ok(state.0.unwrap_or(null_row))
            })
            .try_collect()?;
        interleave_column_values(&arrays, &rows)
    }
}

struct FirstNonNullUpdater(ArrayRef);

impl AggUpdater for FirstNonNullUpdater {
    fn update(&self, state: &mut dyn Any, row: InputRow) -> KernelResult<()> {
        let state = downcast_state_mut::<FirstNonNullState>(state)?;
        if state.0.is_none() && self.0.is_valid(row.1) {
            state.0 = Some(row);
        }
        Ok(())
    }
}

/// Collects up to `limit` non-null `value` rows per group into one list, in input order.
struct CollectListAgg {
    value: ColumnName,
    limit: usize,
    element_field: Arc<Field>,
}

impl CollectListAgg {
    fn try_new(
        operands: &CollectListOperands,
        output_type: &DataType,
    ) -> KernelResult<Box<dyn BoundAggregate>> {
        let ArrowDataType::List(element_field) = output_type.try_into_arrow()? else {
            return Err(KernelError::unsupported(format!(
                "SyncPlanExecutor COLLECT_LIST aggregate with non-ARRAY output type {output_type}"
            )));
        };
        Ok(Box::new(Self {
            value: operands.value.clone(),
            limit: operands.limit as usize,
            element_field,
        }))
    }
}

struct CollectListUpdater<'a> {
    values: &'a ArrayRef,
    limit: usize,
}

impl AggUpdater for CollectListUpdater<'_> {
    fn update(&self, state: &mut dyn Any, row: InputRow) -> KernelResult<()> {
        let rows = downcast_state_mut::<Vec<InputRow>>(state)?;
        if rows.len() < self.limit && self.values.is_valid(row.1) {
            rows.push(row);
        }
        Ok(())
    }
}

impl BoundAggregate for CollectListAgg {
    fn init_state(&self) -> Box<dyn Any> {
        Box::new(Vec::<InputRow>::new())
    }

    fn prepare<'a>(&'a self, batch: &'a RecordBatch) -> KernelResult<Box<dyn AggUpdater + 'a>> {
        Ok(Box::new(CollectListUpdater {
            values: extract_column_ref(batch, &self.value)?,
            limit: self.limit,
        }))
    }

    fn finalize(&self, states: &[&dyn Any], input: &[RecordBatch]) -> KernelResult<ArrayRef> {
        let mut rows = Vec::new();
        let mut lengths = Vec::with_capacity(states.len());
        for state in states {
            let state = downcast_state::<Vec<InputRow>>(*state)?;
            lengths.push(state.len());
            rows.extend_from_slice(state);
        }
        // `OffsetBuffer::from_lengths` panics if the total overflows i32 offsets
        if i32::try_from(rows.len()).is_err() {
            return Err(KernelError::generic(
                "SyncPlanExecutor COLLECT_LIST aggregate overflowed i32 list offsets",
            ));
        }
        let values = if rows.is_empty() {
            new_empty_array(self.element_field.data_type())
        } else {
            interleave_column_values(&extract_column_values(input, &self.value)?, &rows)?
        };
        Ok(Arc::new(ListArray::try_new(
            Arc::clone(&self.element_field),
            OffsetBuffer::from_lengths(lengths),
            values,
            None,
        )?))
    }
}

// Used by both Min/Max and Min/MaxNonNullBy
#[derive(Clone, Copy)]
enum Comparison {
    Min,
    Max,
}

impl Comparison {
    fn replaces(self, winner: Option<i64>, candidate: i64) -> bool {
        match self {
            Self::Min => winner.is_none_or(|best| candidate < best),
            Self::Max => winner.is_none_or(|best| candidate > best),
        }
    }
}

#[derive(Clone, Copy)]
enum LongAccumulator {
    MinMax(Comparison),
    Sum,
}

struct LongAccumulatorAgg {
    value: ColumnName,
    op: LongAccumulator,
}

impl LongAccumulatorAgg {
    fn try_new(
        value: &ColumnName,
        output_type: &DataType,
        op: LongAccumulator,
    ) -> KernelResult<Box<dyn BoundAggregate>> {
        if output_type != &DataType::LONG {
            return Err(KernelError::unsupported(
                "SyncPlanExecutor min/max/sum aggregate with non-LONG value",
            ));
        }
        Ok(Box::new(Self {
            value: value.clone(),
            op,
        }))
    }
}

struct LongAccumulatorState(Option<i64>);

impl BoundAggregate for LongAccumulatorAgg {
    fn init_state(&self) -> Box<dyn Any> {
        Box::new(LongAccumulatorState(None))
    }

    fn prepare<'a>(&'a self, batch: &'a RecordBatch) -> KernelResult<Box<dyn AggUpdater + 'a>> {
        Ok(Box::new(LongAccumulatorUpdater {
            values: super::extract_long_column(batch, &self.value)?,
            op: self.op,
        }))
    }

    fn finalize(&self, states: &[&dyn Any], _input: &[RecordBatch]) -> KernelResult<ArrayRef> {
        let values = states
            .iter()
            .map(|state| Ok(downcast_state::<LongAccumulatorState>(*state)?.0))
            .collect::<KernelResult<Vec<_>>>()?;
        Ok(Arc::new(Int64Array::from(values)))
    }
}

struct LongAccumulatorUpdater<'a> {
    values: &'a Int64Array,
    op: LongAccumulator,
}

impl AggUpdater for LongAccumulatorUpdater<'_> {
    fn update(&self, state: &mut dyn Any, (_, row_idx): InputRow) -> KernelResult<()> {
        if self.values.is_valid(row_idx) {
            let state = downcast_state_mut::<LongAccumulatorState>(state)?;
            let candidate = self.values.value(row_idx);
            match self.op {
                LongAccumulator::MinMax(cmp) => {
                    if cmp.replaces(state.0, candidate) {
                        state.0 = Some(candidate);
                    }
                }
                LongAccumulator::Sum => {
                    state.0 = Some(match state.0 {
                        None => candidate,
                        Some(sum) => i64::checked_add(sum, candidate).ok_or_else(|| {
                            KernelError::generic("SyncPlanExecutor SUM aggregate overflowed i64")
                        })?,
                    });
                }
            }
        }
        Ok(())
    }
}

/// COUNT non-null values of Some column, else count rows as COUNT(*)
struct CountAgg(Option<ColumnName>);

impl CountAgg {
    fn try_new(
        value: Option<&ColumnName>,
        output_type: &DataType,
    ) -> KernelResult<Box<dyn BoundAggregate>> {
        if output_type != &DataType::LONG {
            return Err(KernelError::unsupported(
                "SyncPlanExecutor count aggregate with non-LONG output",
            ));
        }
        Ok(Box::new(Self(value.cloned())))
    }
}

struct CountState(i64);

impl BoundAggregate for CountAgg {
    fn init_state(&self) -> Box<dyn Any> {
        Box::new(CountState(0))
    }

    fn prepare<'a>(&'a self, batch: &'a RecordBatch) -> KernelResult<Box<dyn AggUpdater + 'a>> {
        Ok(Box::new(CountUpdater(match &self.0 {
            Some(name) => Some(extract_column_ref(batch, name)?),
            None => None,
        })))
    }

    fn finalize(&self, states: &[&dyn Any], _input: &[RecordBatch]) -> KernelResult<ArrayRef> {
        let values = states
            .iter()
            .map(|state| Ok(downcast_state::<CountState>(*state)?.0))
            .collect::<KernelResult<Vec<_>>>()?;
        Ok(Arc::new(Int64Array::from(values)))
    }
}

struct CountUpdater<'a>(Option<&'a ArrayRef>);

impl AggUpdater for CountUpdater<'_> {
    fn update(&self, state: &mut dyn Any, (_, row_idx): InputRow) -> KernelResult<()> {
        if self.0.is_none_or(|values| values.is_valid(row_idx)) {
            let state = downcast_state_mut::<CountState>(state)?;
            state.0 = i64::checked_add(state.0, 1).ok_or_else(|| {
                KernelError::generic("SyncPlanExecutor COUNT aggregate overflowed i64")
            })?;
        }
        Ok(())
    }
}

/// Min/max-by selector: compare LONG keys among rows with a non-null sentinel, gather `value`.
struct NonNullByAgg {
    value: ColumnName,
    null_sentinel: ColumnName,
    key: ColumnName,
    comparison: Comparison,
    output_type: ArrowDataType,
}

impl NonNullByAgg {
    fn try_new(
        operands: &NonNullByOperands,
        output_type: &DataType,
        comparison: Comparison,
    ) -> KernelResult<Box<dyn BoundAggregate>> {
        Ok(Box::new(Self {
            value: operands.value.clone(),
            null_sentinel: operands.null_sentinel.clone(),
            key: operands.key.clone(),
            comparison,
            output_type: output_type.try_into_arrow()?,
        }))
    }
}

struct NonNullByState(Option<(InputRow, i64)>);

impl BoundAggregate for NonNullByAgg {
    fn init_state(&self) -> Box<dyn Any> {
        Box::new(NonNullByState(None))
    }

    fn prepare<'a>(&'a self, batch: &'a RecordBatch) -> KernelResult<Box<dyn AggUpdater + 'a>> {
        Ok(Box::new(NonNullByUpdater {
            null_sentinels: extract_column_ref(batch, &self.null_sentinel)?,
            keys: super::extract_long_column(batch, &self.key)?,
            comparison: self.comparison,
        }))
    }

    fn finalize(&self, states: &[&dyn Any], input: &[RecordBatch]) -> KernelResult<ArrayRef> {
        let mut arrays = extract_column_values(input, &self.value)?;
        arrays.push(new_null_array(&self.output_type, 1));

        // Groups with no winner interleave from the one-row null array we appended above.
        let initial_row = (input.len(), 0);
        let rows: Vec<_> = states
            .iter()
            .map(|state| -> KernelResult<_> {
                let winner = downcast_state::<NonNullByState>(*state)?.0;
                Ok(winner.map_or(initial_row, |(row, _)| row))
            })
            .try_collect()?;

        interleave_column_values(&arrays, &rows)
    }
}

struct NonNullByUpdater<'a> {
    null_sentinels: &'a ArrayRef,
    keys: &'a Int64Array,
    comparison: Comparison,
}

impl AggUpdater for NonNullByUpdater<'_> {
    fn update(&self, state: &mut dyn Any, (batch_idx, row_idx): InputRow) -> KernelResult<()> {
        if self.null_sentinels.is_valid(row_idx) && self.keys.is_valid(row_idx) {
            let state = downcast_state_mut::<NonNullByState>(state)?;
            let best = state.0.map(|(_, best)| best);
            let candidate = self.keys.value(row_idx);
            if self.comparison.replaces(best, candidate) {
                state.0 = Some(((batch_idx, row_idx), candidate));
            }
        }
        Ok(())
    }
}

fn downcast_state<T: 'static>(state: &dyn Any) -> KernelResult<&T> {
    state.downcast_ref().ok_or_else(|| {
        KernelError::generic(format!(
            "Aggregate state is not a {}",
            std::any::type_name::<T>()
        ))
    })
}

fn downcast_state_mut<T: 'static>(state: &mut dyn Any) -> KernelResult<&mut T> {
    state.downcast_mut().ok_or_else(|| {
        KernelError::generic(format!(
            "Aggregate state is not a {}",
            std::any::type_name::<T>()
        ))
    })
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use test_utils::{assert_batches_sorted_eq, sort_lines};

    use super::*;
    use crate::arrow::array::{BooleanArray, StringArray, StructArray};
    use crate::arrow::buffer::NullBuffer;
    use crate::arrow::datatypes::Fields;
    use crate::expressions::column_name;
    use crate::schema::{ArrayType, schema_ref};

    #[rstest]
    #[case(vec![], None)]
    #[case(vec![None, None], None)]
    #[case(vec![None, Some("first"), Some("later")], Some("first"))]
    fn first_non_null_scalar(
        #[case] values: Vec<Option<&str>>,
        #[case] expected: Option<&str>,
    ) -> KernelResult<()> {
        let input = RecordBatch::try_from_iter([(
            "value",
            Arc::new(StringArray::from(values)) as ArrayRef,
        )])?;
        let aggregate = Aggregate::ungrouped(schema_ref! { nullable "value": STRING })
            .first_non_null(column_name!("value"))
            .build()?;
        assert!(
            aggregate
                .schema
                .field_at(&column_name!("value"))?
                .is_nullable()
        );
        let output = eval_aggregate(&aggregate, &[input])?;
        let values = output[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(values.iter().collect::<Vec<_>>(), [expected]);
        Ok(())
    }

    // Test that first_non_null works on structs (and preserves nested child fields' nullability).
    //
    // Input:
    //     - batch 1: [NULL struct] (child buffers contain "hidden" value)
    //     - batch 2: [{path: NULL or "missing-size", size: NULL}, {path: "later", size: 10}]
    // Expected Output:
    //     - [{path: NULL or "missing-size", size: NULL}]
    #[rstest]
    fn first_non_null_on_struct_field(
        #[values(false, true)] all_children_null: bool,
    ) -> KernelResult<()> {
        let fields: crate::arrow::datatypes::Fields = vec![
            Arc::new(Field::new("path", ArrowDataType::Utf8, true)),
            Arc::new(Field::new("size", ArrowDataType::Int64, true)),
        ]
        .into();
        let make_batch =
            |paths: Vec<Option<&str>>, sizes: Vec<Option<i64>>, validity: Vec<bool>| {
                let sample = StructArray::new(
                    fields.clone(),
                    vec![
                        Arc::new(StringArray::from(paths)),
                        Arc::new(Int64Array::from(sizes)),
                    ],
                    Some(NullBuffer::from(validity)),
                );
                RecordBatch::try_from_iter([("sample", Arc::new(sample) as ArrayRef)])
            };
        let aggregate = Aggregate::ungrouped(schema_ref! {
            nullable "sample": { nullable "path": STRING, nullable "size": LONG },
        })
        .first_non_null(column_name!("sample"))
        .build()?;
        let output = {
            let inputs = vec![
                make_batch(vec![Some("hidden")], vec![Some(100)], vec![false])?,
                make_batch(
                    vec![
                        if all_children_null {
                            None
                        } else {
                            Some("missing-size")
                        },
                        Some("later"),
                    ],
                    vec![None, Some(10)],
                    vec![true, true],
                )?,
            ];
            eval_aggregate(&aggregate, &inputs)?
        };
        let expected = if all_children_null {
            "\
+------------------+
| sample           |
+------------------+
| {path: , size: } |
+------------------+"
        } else {
            "\
+------------------------------+
| sample                       |
+------------------------------+
| {path: missing-size, size: } |
+------------------------------+"
        };
        assert_batches_eq(&output, expected);
        Ok(())
    }

    // Test that first_non_null keeps separate group states across batches.
    //
    // Input:
    //     - batch 1: [(a, NULL), (b, NULL)]
    //     - batch 2: [(a, NULL), (b, "later")]
    // Expected Output:
    //     - [(a, NULL), (b, "later")]
    #[test]
    fn grouped_first_non_null_selects_across_batches() -> KernelResult<()> {
        let batch = |groups: Vec<&str>, values: Vec<Option<&str>>| {
            RecordBatch::try_from_iter([
                ("group", Arc::new(StringArray::from(groups)) as ArrayRef),
                ("value", Arc::new(StringArray::from(values)) as ArrayRef),
            ])
        };
        let input = [
            batch(vec!["a", "b"], vec![None, None])?,
            batch(vec!["a", "b"], vec![None, Some("later")])?,
        ];
        let aggregate = Aggregate::group_by(
            schema_ref! { not_null "group": STRING, nullable "value": STRING },
            [column_name!("group")],
        )
        .first_non_null(column_name!("value"))
        .build()?;

        assert_batches_eq(
            &eval_aggregate(&aggregate, &input)?,
            "\
+-------+-------+
| group | value |
+-------+-------+
| a     |       |
| b     | later |
+-------+-------+",
        );
        Ok(())
    }

    // Test that collect_list skips NULLs, keeps at most `limit` values per group across batches,
    // and yields an empty list for a group without non-NULL values.
    #[test]
    fn collect_list_skips_nulls_and_caps_each_group() -> KernelResult<()> {
        // GIVEN: three batches where group "a" has three non-NULL values, "b" only NULLs, and
        // "c" one value, collected with limit 2
        let batch = |groups: Vec<&str>, values: Vec<Option<i64>>| {
            RecordBatch::try_from_iter([
                ("group", Arc::new(StringArray::from(groups)) as ArrayRef),
                ("value", Arc::new(Int64Array::from(values)) as ArrayRef),
            ])
        };
        let input = [
            batch(vec!["a", "b", "c"], vec![Some(1), None, Some(7)])?,
            batch(vec!["a", "a", "b"], vec![None, Some(2), None])?,
            batch(vec!["a"], vec![Some(3)])?,
        ];
        let aggregate = Aggregate::group_by(
            schema_ref! { not_null "group": STRING, nullable "value": LONG },
            [column_name!("group")],
        )
        .aggregate_as(Agg::collect_list(column_name!("value"), 2), "values")
        .build()?;
        assert_eq!(
            aggregate.schema.field("values").unwrap().data_type(),
            &DataType::from(ArrayType::new(DataType::LONG, false))
        );
        assert!(!aggregate.schema.field("values").unwrap().is_nullable());

        // WHEN
        let output = eval_aggregate(&aggregate, &input)?;

        // THEN: no NULL lists or elements, and "a" keeps two distinct values out of three
        let mut collected = HashMap::new();
        for batch in &output {
            let groups = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let lists = batch
                .column(1)
                .as_any()
                .downcast_ref::<ListArray>()
                .unwrap();
            assert_eq!(lists.null_count(), 0);
            for row in 0..batch.num_rows() {
                let values = lists.value(row);
                let values = values.as_any().downcast_ref::<Int64Array>().unwrap();
                assert_eq!(values.null_count(), 0);
                collected.insert(groups.value(row).to_owned(), values.values().to_vec());
            }
        }
        let kept: std::collections::HashSet<i64> = collected["a"].iter().copied().collect();
        assert_eq!(collected["a"].len(), 2);
        assert_eq!(kept.len(), 2);
        assert!(kept.is_subset(&[1, 2, 3].into()));
        assert_eq!(collected["b"], Vec::<i64>::new());
        assert_eq!(collected["c"], vec![7]);
        Ok(())
    }

    // Test that a zero limit yields a valid empty list for every group.
    #[test]
    fn collect_list_with_zero_limit_yields_empty_lists() -> KernelResult<()> {
        let input = RecordBatch::try_from_iter([
            (
                "group",
                Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef,
            ),
            ("value", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
        ])?;
        let aggregate = Aggregate::group_by(
            schema_ref! { not_null "group": STRING, nullable "value": LONG },
            [column_name!("group")],
        )
        .aggregate_as(Agg::collect_list(column_name!("value"), 0), "values")
        .build()?;
        assert_batches_eq(
            &eval_aggregate(&aggregate, &[input])?,
            "\
+-------+--------+
| group | values |
+-------+--------+
| a     | []     |
| b     | []     |
+-------+--------+",
        );
        Ok(())
    }

    // Test that collect_list skips NULL struct rows (even with non-null hidden child values) but
    // keeps valid structs whose children are all NULL.
    #[test]
    fn collect_list_of_structs_skips_null_rows_keeps_null_children() -> KernelResult<()> {
        // GIVEN: a NULL struct whose child buffers hold values, then a struct with only NULL
        // children and a fully populated struct
        let fields: Fields = vec![
            Arc::new(Field::new("appId", ArrowDataType::Utf8, true)),
            Arc::new(Field::new("version", ArrowDataType::Int64, true)),
        ]
        .into();
        let make_batch =
            |app_ids: Vec<Option<&str>>, versions: Vec<Option<i64>>, validity: Vec<bool>| {
                let txn = StructArray::new(
                    fields.clone(),
                    vec![
                        Arc::new(StringArray::from(app_ids)),
                        Arc::new(Int64Array::from(versions)),
                    ],
                    Some(NullBuffer::from(validity)),
                );
                RecordBatch::try_from_iter([("txn", Arc::new(txn) as ArrayRef)])
            };
        let aggregate = Aggregate::ungrouped(schema_ref! {
            nullable "txn": { nullable "appId": STRING, nullable "version": LONG },
        })
        .aggregate_as(Agg::collect_list(column_name!("txn"), 5), "txns")
        .build()?;
        let inputs = [
            make_batch(vec![Some("hidden")], vec![Some(100)], vec![false])?,
            make_batch(
                vec![None, Some("later")],
                vec![None, Some(10)],
                vec![true, true],
            )?,
        ];

        // WHEN
        let output = eval_aggregate(&aggregate, &inputs)?;

        // THEN
        assert_batches_eq(
            &output,
            "\
+-----------------------------------------------------+
| txns                                                |
+-----------------------------------------------------+
| [{appId: , version: }, {appId: later, version: 10}] |
+-----------------------------------------------------+",
        );
        Ok(())
    }

    // Test that an ungrouped collect_list over empty input returns one empty list.
    #[test]
    fn collect_list_of_empty_input_yields_one_empty_list() -> KernelResult<()> {
        let schema = schema_ref! {
            nullable "txn": { nullable "appId": STRING, nullable "version": LONG },
        };
        let aggregate = Aggregate::ungrouped(schema.clone())
            .aggregate_as(Agg::collect_list(column_name!("txn"), 5), "txns")
            .build()?;
        let empty = RecordBatch::new_empty(Arc::new(schema.as_ref().try_into_arrow()?));
        let output = eval_aggregate(&aggregate, &[empty])?;
        assert_eq!(output.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        let lists = output[0]
            .column(0)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        assert_eq!(lists.value_length(0), 0);
        assert!(lists.is_valid(0));
        Ok(())
    }

    /// Checks a table-formatted expectation without depending on HashMap group order.
    fn assert_batches_eq(batches: &[RecordBatch], expected: &str) {
        let mut expected_lines: Vec<_> = expected.trim().lines().collect();
        sort_lines!(expected_lines);
        assert_batches_sorted_eq!(expected_lines, batches);
    }

    #[test]
    fn grouped_aggregate_routes_rows_to_every_agg() -> KernelResult<()> {
        let input = RecordBatch::try_from_iter([
            (
                "group",
                Arc::new(StringArray::from(vec!["a", "a", "b"])) as ArrayRef,
            ),
            (
                "value",
                Arc::new(StringArray::from(vec!["low", "high", "none"])),
            ),
            (
                "sentinel",
                Arc::new(BooleanArray::from(vec![Some(true), Some(true), None])),
            ),
            (
                "key",
                Arc::new(Int64Array::from(vec![Some(1), Some(3), None])),
            ),
        ])?;
        let aggregate = Aggregate {
            group_by: vec![column_name!("group")],
            aggs: vec![
                Agg::max_non_null_by(
                    column_name!("value"),
                    column_name!("sentinel"),
                    column_name!("key"),
                ),
                Agg::min_non_null_by(
                    column_name!("value"),
                    column_name!("sentinel"),
                    column_name!("key"),
                ),
                Agg::max(column_name!("key")),
                Agg::min(column_name!("key")),
                Agg::sum(column_name!("key")),
                Agg::count(column_name!("sentinel")),
                Agg::count_star(),
            ],
            schema: schema_ref! {
                not_null "group": STRING,
                nullable "maximum": STRING,
                nullable "minimum": STRING,
                nullable "max_key": LONG,
                nullable "min_key": LONG,
                nullable "sum_key": LONG,
                not_null "qualified": LONG,
                not_null "rows": LONG,
            },
        };

        assert_batches_eq(
            &eval_aggregate(&aggregate, &[input])?,
            "\
+-------+---------+---------+---------+---------+---------+-----------+------+
| group | maximum | minimum | max_key | min_key | sum_key | qualified | rows |
+-------+---------+---------+---------+---------+---------+-----------+------+
| a     | high    | low     | 3       | 1       | 4       | 2         | 2    |
| b     |         |         |         |         |         | 0         | 1    |
+-------+---------+---------+---------+---------+---------+-----------+------+",
        );
        Ok(())
    }

    #[test]
    fn non_null_by_selects_across_batches() -> KernelResult<()> {
        let aggregate = Aggregate {
            group_by: vec![],
            aggs: vec![
                Agg::min_non_null_by(
                    column_name!("value"),
                    column_name!("sentinel"),
                    column_name!("key"),
                ),
                Agg::max_non_null_by(
                    column_name!("value"),
                    column_name!("sentinel"),
                    column_name!("key"),
                ),
            ],
            schema: schema_ref! {
                nullable "minimum": STRING,
                nullable "maximum": STRING,
            },
        };
        let first = RecordBatch::try_from_iter([
            (
                "value",
                Arc::new(StringArray::from(vec!["low"])) as ArrayRef,
            ),
            ("sentinel", Arc::new(BooleanArray::from(vec![true]))),
            ("key", Arc::new(Int64Array::from(vec![1]))),
        ])?;
        let second = RecordBatch::try_from_iter([
            (
                "value",
                Arc::new(StringArray::from(vec!["high"])) as ArrayRef,
            ),
            ("sentinel", Arc::new(BooleanArray::from(vec![true]))),
            ("key", Arc::new(Int64Array::from(vec![2]))),
        ])?;

        assert_batches_eq(
            &eval_aggregate(&aggregate, &[first, second])?,
            "\
+---------+---------+
| minimum | maximum |
+---------+---------+
| low     | high    |
+---------+---------+",
        );
        Ok(())
    }

    #[test]
    fn empty_input_distinguishes_grouped_and_ungrouped_aggregates() -> KernelResult<()> {
        let ungrouped = Aggregate {
            group_by: vec![],
            aggs: vec![
                Agg::min(column_name!("key")),
                Agg::max(column_name!("key")),
                Agg::sum(column_name!("key")),
                Agg::count(column_name!("sentinel")),
                Agg::count_star(),
                Agg::min_non_null_by(
                    column_name!("value"),
                    column_name!("sentinel"),
                    column_name!("key"),
                ),
                Agg::max_non_null_by(
                    column_name!("value"),
                    column_name!("sentinel"),
                    column_name!("key"),
                ),
            ],
            schema: schema_ref! {
                nullable "minimum": LONG,
                nullable "maximum": LONG,
                nullable "total": LONG,
                not_null "qualified": LONG,
                not_null "rows": LONG,
                nullable "first": STRING,
                nullable "last": STRING,
            },
        };
        assert_batches_eq(
            &eval_aggregate(&ungrouped, &[])?,
            "\
+---------+---------+-------+-----------+------+-------+------+
| minimum | maximum | total | qualified | rows | first | last |
+---------+---------+-------+-----------+------+-------+------+
|         |         |       | 0         | 0    |       |      |
+---------+---------+-------+-----------+------+-------+------+",
        );

        let grouped = Aggregate {
            group_by: vec![column_name!("group")],
            aggs: vec![Agg::max(column_name!("key"))],
            schema: schema_ref! {
                not_null "group": STRING,
                nullable "max_key": LONG,
            },
        };
        assert!(eval_aggregate(&grouped, &[])?.is_empty());
        Ok(())
    }

    #[rstest::rstest]
    #[case::all_null(
        &[None, None],
        "\
+-------+-----------+------+
| total | non_nulls | rows |
+-------+-----------+------+
|       | 0         | 2    |
+-------+-----------+------+"
    )]
    #[case::some_null(
        &[None, Some(3), Some(1)],
        "\
+-------+-----------+------+
| total | non_nulls | rows |
+-------+-----------+------+
| 4     | 2         | 3    |
+-------+-----------+------+"
    )]
    #[case::all_non_null(
        &[Some(3), Some(1), Some(2)],
        "\
+-------+-----------+------+
| total | non_nulls | rows |
+-------+-----------+------+
| 6     | 3         | 3    |
+-------+-----------+------+"
    )]
    fn sum_and_count_null_patterns(
        #[case] values: &[Option<i64>],
        #[case] expected: &str,
    ) -> KernelResult<()> {
        let input = RecordBatch::try_from_iter([(
            "value",
            Arc::new(Int64Array::from(values.to_vec())) as ArrayRef,
        )])?;
        let aggregate = Aggregate {
            group_by: vec![],
            aggs: vec![
                Agg::sum(column_name!("value")),
                Agg::count(column_name!("value")),
                Agg::count_star(),
            ],
            schema: schema_ref! {
                nullable "total": LONG,
                not_null "non_nulls": LONG,
                not_null "rows": LONG,
            },
        };
        assert_batches_eq(&eval_aggregate(&aggregate, &[input])?, expected);
        Ok(())
    }

    #[test]
    fn count_over_struct_counts_non_null_structs() -> KernelResult<()> {
        let nested = Arc::new(StructArray::from(vec![(
            Arc::new(Field::new("x", ArrowDataType::Int64, true)),
            Arc::new(Int64Array::from(vec![Some(1), None, Some(3)])) as ArrayRef,
        )]));
        // Make the middle struct itself NULL while keeping child arrays aligned.
        let validity = crate::arrow::buffer::BooleanBuffer::from(vec![true, false, true]);
        let structs = Arc::new(StructArray::new(
            nested.fields().clone(),
            nested.columns().to_vec(),
            Some(crate::arrow::buffer::NullBuffer::new(validity)),
        ));
        let input = RecordBatch::try_from_iter([("payload", structs as ArrayRef)])?;
        let aggregate = Aggregate {
            group_by: vec![],
            aggs: vec![Agg::count(column_name!("payload")), Agg::count_star()],
            schema: schema_ref! {
                not_null "payloads": LONG,
                not_null "rows": LONG,
            },
        };

        assert_batches_eq(
            &eval_aggregate(&aggregate, &[input])?,
            "\
+----------+------+
| payloads | rows |
+----------+------+
| 2        | 3    |
+----------+------+",
        );
        Ok(())
    }

    #[test]
    fn aggregate_resolves_nested_columns_over_top_level_traps() -> KernelResult<()> {
        let outer = StructArray::from(vec![
            (
                Arc::new(Field::new("group", ArrowDataType::Utf8, false)),
                Arc::new(StringArray::from(vec!["nested_group"])) as ArrayRef,
            ),
            (
                Arc::new(Field::new("value", ArrowDataType::Utf8, false)),
                Arc::new(StringArray::from(vec!["nested_value"])) as ArrayRef,
            ),
            (
                Arc::new(Field::new("sentinel", ArrowDataType::Boolean, true)),
                Arc::new(BooleanArray::from(vec![Some(true)])) as ArrayRef,
            ),
            (
                Arc::new(Field::new("key", ArrowDataType::Int64, true)),
                Arc::new(Int64Array::from(vec![Some(7)])) as ArrayRef,
            ),
        ]);
        let input = RecordBatch::try_from_iter([
            (
                "group",
                Arc::new(StringArray::from(vec!["trap_group"])) as ArrayRef,
            ),
            ("value", Arc::new(StringArray::from(vec!["trap_value"]))),
            ("sentinel", Arc::new(BooleanArray::from(vec![None]))),
            ("key", Arc::new(Int64Array::from(vec![Some(99)]))),
            ("outer", Arc::new(outer)),
        ])?;
        let aggregate = Aggregate {
            group_by: vec![column_name!("outer.group")],
            aggs: vec![
                Agg::min(column_name!("outer.key")),
                Agg::count(column_name!("outer.sentinel")),
                Agg::max_non_null_by(
                    column_name!("outer.value"),
                    column_name!("outer.sentinel"),
                    column_name!("outer.key"),
                ),
            ],
            schema: schema_ref! {
                not_null "group": STRING,
                nullable "minimum": LONG,
                not_null "qualified": LONG,
                nullable "winner": STRING,
            },
        };

        assert_batches_eq(
            &eval_aggregate(&aggregate, &[input])?,
            "\
+--------------+---------+-----------+--------------+
| group        | minimum | qualified | winner       |
+--------------+---------+-----------+--------------+
| nested_group | 7       | 1         | nested_value |
+--------------+---------+-----------+--------------+",
        );
        Ok(())
    }

    #[test]
    fn non_null_by_can_select_a_null_value() -> KernelResult<()> {
        let input = RecordBatch::try_from_iter([
            (
                "value",
                Arc::new(StringArray::from(vec![Some("fallback"), None])) as ArrayRef,
            ),
            ("sentinel", Arc::new(BooleanArray::from(vec![true, true]))),
            ("key", Arc::new(Int64Array::from(vec![1, 2]))),
        ])?;
        let aggregate = Aggregate {
            group_by: vec![],
            aggs: vec![Agg::max_non_null_by(
                column_name!("value"),
                column_name!("sentinel"),
                column_name!("key"),
            )],
            schema: schema_ref! {
                nullable "winner": STRING,
            },
        };

        assert_batches_eq(
            &eval_aggregate(&aggregate, &[input])?,
            "\
+--------+
| winner |
+--------+
|        |
+--------+",
        );
        Ok(())
    }
}
