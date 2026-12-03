//! Inner join evaluation for the synchronous plan executor.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use super::plan::encode_arrays_as_rows;
use crate::arrow::array::{Array as _, ArrayRef, AsArray as _, RecordBatch, UInt32Array};
use crate::arrow::buffer::NullBuffer;
use crate::arrow::compute::{
    CastOptions, cast_with_options, interleave_record_batch, take_record_batch,
};
use crate::arrow::datatypes::{
    DataType as ArrowDataType, Float32Type, Float64Type, Schema as ArrowSchema,
};
use crate::arrow::row::OwnedRow;
use crate::engine::arrow_conversion::TryFromKernel as _;
use crate::engine::arrow_expression::extract_column;
use crate::engine::arrow_utils::coerce_columns_to_schema;
use crate::expressions::ColumnName;
use crate::plans::ir::nodes::InnerJoin;
use crate::schema::StructType;
use crate::{KernelError, KernelResult};

/// Position of a row as `(batch index, row index)`.
type RowPosition = (usize, usize);

/// Evaluates an [`InnerJoin`] as a hash join that builds on `right` and probes with `left`.
///
/// Emits one batch per left batch with at least one match, in left row order. Rows with a NULL key
/// part never match. Returns an error if either input has a duplicate non-NULL key.
pub(super) fn eval_inner_join(
    join: &InnerJoin,
    left: &[RecordBatch],
    right: &[RecordBatch],
) -> KernelResult<Vec<RecordBatch>> {
    let right_index = index_rows_by_key(right, &join.right_keys, &join.schema)?;
    let right_batches = Vec::from_iter(right);
    let output_schema = Arc::new(ArrowSchema::try_from_kernel(&join.schema)?);
    let mut left_keys_seen = HashSet::new();
    let mut output = Vec::with_capacity(left.len());
    for batch in left {
        let mut left_matches = Vec::new();
        let mut right_matches = Vec::new();
        let keys = encode_non_null_keys(batch, &join.left_keys, &join.schema)?;
        for (row_idx, key) in keys.into_iter().enumerate() {
            let Some(key) = key else {
                continue;
            };
            if let Some(&right_row) = right_index.get(&key) {
                left_matches.push(u32::try_from(row_idx).map_err(KernelError::internal_error)?);
                right_matches.push(right_row);
            }
            if !left_keys_seen.insert(key) {
                return Err(duplicate_key_error("left", &join.left_keys));
            }
        }
        if left_matches.is_empty() {
            continue;
        }
        let left_rows = take_record_batch(batch, &UInt32Array::from(left_matches))?;
        let right_rows = interleave_record_batch(&right_batches, &right_matches)?;
        // Inputs may use another Arrow layout of a declared type, such as `Utf8View` for STRING.
        let columns = [left_rows.columns(), right_rows.columns()].concat();
        let columns = coerce_columns_to_schema(columns, &output_schema)?;
        output.push(RecordBatch::try_new(Arc::clone(&output_schema), columns)?);
    }
    Ok(output)
}

/// Maps each non-NULL key of `input` to the position of its row. Returns an error on a duplicate
/// key.
fn index_rows_by_key(
    input: &[RecordBatch],
    keys: &[ColumnName],
    join_schema: &StructType,
) -> KernelResult<HashMap<OwnedRow, RowPosition>> {
    let mut rows = HashMap::new();
    for (batch_idx, batch) in input.iter().enumerate() {
        for (row_idx, key) in encode_non_null_keys(batch, keys, join_schema)?
            .into_iter()
            .enumerate()
        {
            let Some(key) = key else {
                continue;
            };
            if rows.insert(key, (batch_idx, row_idx)).is_some() {
                return Err(duplicate_key_error("right", keys));
            }
        }
    }
    Ok(rows)
}

/// Encodes the `keys` of each row of `batch`, or `None` for a row with a NULL key part.
///
/// A nested key is NULL when its leaf or any struct on its path is NULL. Arrow does not fold a
/// parent struct's NULLs into its children, so every level of the path is checked.
///
/// Each key is cast to its type in `join_schema`, so both inputs encode keys with the same Arrow
/// layout. Float keys are then normalized so that SQL-equal values encode equally.
fn encode_non_null_keys(
    batch: &RecordBatch,
    keys: &[ColumnName],
    join_schema: &StructType,
) -> KernelResult<Vec<Option<OwnedRow>>> {
    let mut key_nulls: Option<NullBuffer> = None;
    let mut key_arrays = Vec::with_capacity(keys.len());
    for key in keys {
        for depth in 1..=key.path().len() {
            let array = extract_column(batch, &key.path()[..depth])?;
            key_nulls = NullBuffer::union(key_nulls.as_ref(), array.logical_nulls().as_ref());
            if depth == key.path().len() {
                let key_type =
                    ArrowDataType::try_from_kernel(join_schema.field_at(key)?.data_type())?;
                let options = CastOptions {
                    safe: false,
                    ..Default::default()
                };
                let array = cast_with_options(&array, &key_type, &options)?;
                key_arrays.push(normalize_floats(array));
            }
        }
    }
    let encoded = encode_arrays_as_rows(&key_arrays)?;
    let is_valid = |row_idx| {
        key_nulls
            .as_ref()
            .is_none_or(|nulls| nulls.is_valid(row_idx))
    };
    let keys = encoded.into_iter().enumerate();
    Ok(keys
        .map(|(row_idx, key)| is_valid(row_idx).then_some(key))
        .collect())
}

/// Maps `-0.0` to `0.0` and every NaN to one canonical NaN, the way Spark normalizes float join
/// keys. Other arrays are returned unchanged.
fn normalize_floats(array: ArrayRef) -> ArrayRef {
    // IEEE addition gives `-0.0 + 0.0 == +0.0` and leaves every other non-NaN value unchanged.
    match array.data_type() {
        ArrowDataType::Float32 => {
            let normalize = |v: f32| if v.is_nan() { f32::NAN } else { v + 0.0 };
            Arc::new(
                array
                    .as_primitive::<Float32Type>()
                    .unary::<_, Float32Type>(normalize),
            )
        }
        ArrowDataType::Float64 => {
            let normalize = |v: f64| if v.is_nan() { f64::NAN } else { v + 0.0 };
            Arc::new(
                array
                    .as_primitive::<Float64Type>()
                    .unary::<_, Float64Type>(normalize),
            )
        }
        _ => array,
    }
}

fn duplicate_key_error(side: &str, keys: &[ColumnName]) -> KernelError {
    KernelError::internal_error(format!(
        "InnerJoin requires unique keys, but the {side} input has a duplicate key on {keys:?}"
    ))
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::arrow::array::{Float32Array, Float64Array, Int64Array, StringArray, StructArray};
    use crate::arrow::buffer::NullBuffer;
    use crate::arrow::compute::cast;
    use crate::arrow::util::pretty::pretty_format_batches;
    use crate::engine::arrow_data::EngineDataArrowExt as _;
    use crate::engine::sync::plan::SyncPlanExecutor;
    use crate::expressions::column_name;
    use crate::plans::{Operation, PlanBuilder, PlanExecutor as _};
    use crate::schema::{DataType, SchemaRef, schema, schema_ref};
    use crate::unit_test_utils::assert_result_error_with_message;

    fn left_schema() -> SchemaRef {
        schema_ref! { nullable "path": STRING, not_null "size": LONG }
    }

    fn right_schema() -> SchemaRef {
        schema_ref! { nullable "file": STRING, not_null "dv": STRING }
    }

    fn batch(schema: &SchemaRef, columns: Vec<ArrayRef>) -> RecordBatch {
        let schema = Arc::new(ArrowSchema::try_from_kernel(schema.as_ref()).unwrap());
        RecordBatch::try_new(schema, columns).unwrap()
    }

    fn left(paths: &[Option<&str>], sizes: &[i64]) -> RecordBatch {
        let paths = Arc::new(StringArray::from(paths.to_vec()));
        let sizes = Arc::new(Int64Array::from(sizes.to_vec()));
        batch(&left_schema(), vec![paths, sizes])
    }

    fn right(files: &[Option<&str>], dvs: &[&str]) -> RecordBatch {
        let files = Arc::new(StringArray::from(files.to_vec()));
        let dvs = Arc::new(StringArray::from(dvs.to_vec()));
        batch(&right_schema(), vec![files, dvs])
    }

    fn join_path_with_file(
        left: &[RecordBatch],
        right: &[RecordBatch],
    ) -> KernelResult<Vec<RecordBatch>> {
        let join = InnerJoin::try_new(
            &left_schema(),
            &right_schema(),
            [column_name!("path")],
            [column_name!("file")],
        )?;
        eval_inner_join(&join, left, right)
    }

    fn pretty(batches: &[RecordBatch]) -> String {
        pretty_format_batches(batches).unwrap().to_string()
    }

    #[rstest]
    #[case::non_matching_keys_on_both_sides(
        vec![left(&[Some("a"), Some("b"), Some("d")], &[10, 20, 40])],
        vec![right(&[Some("b"), Some("c"), Some("e")], &["x", "y", "z"])],
        "\
+------+------+------+----+
| path | size | file | dv |
+------+------+------+----+
| b    | 20   | b    | x  |
+------+------+------+----+"
    )]
    #[case::repeated_null_keys_never_match(
        vec![left(&[None, Some("a"), None], &[10, 20, 30])],
        vec![right(&[None, None, Some("a")], &["x", "y", "z"])],
        "\
+------+------+------+----+
| path | size | file | dv |
+------+------+------+----+
| a    | 20   | a    | z  |
+------+------+------+----+"
    )]
    #[case::multiple_batches_on_both_sides(
        vec![
            left(&[Some("a")], &[10]),
            left(&[Some("b"), Some("c")], &[20, 30]),
        ],
        vec![
            right(&[Some("c")], &["x"]),
            right(&[Some("d"), Some("a")], &["y", "z"]),
        ],
        "\
+------+------+------+----+
| path | size | file | dv |
+------+------+------+----+
| a    | 10   | a    | z  |
| c    | 30   | c    | x  |
+------+------+------+----+"
    )]
    fn inner_join_emits_rows_with_keys_on_both_sides(
        #[case] left: Vec<RecordBatch>,
        #[case] right: Vec<RecordBatch>,
        #[case] expected: &str,
    ) -> KernelResult<()> {
        let output = join_path_with_file(&left, &right)?;
        assert_eq!(pretty(&output), expected);
        Ok(())
    }

    #[rstest]
    #[case::no_left_batches(vec![], vec![right(&[Some("a")], &["x"])])]
    #[case::no_right_batches(vec![left(&[Some("a")], &[10])], vec![])]
    #[case::empty_left_batch(vec![left(&[], &[])], vec![right(&[Some("a")], &["x"])])]
    #[case::empty_right_batch(vec![left(&[Some("a")], &[10])], vec![right(&[], &[])])]
    fn inner_join_with_empty_input_emits_no_rows(
        #[case] left: Vec<RecordBatch>,
        #[case] right: Vec<RecordBatch>,
    ) -> KernelResult<()> {
        let output = join_path_with_file(&left, &right)?;
        let rows: usize = output.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(rows, 0);
        Ok(())
    }

    #[test]
    fn inner_join_matches_all_key_columns() -> KernelResult<()> {
        // GIVEN: two-column keys where `(a, NULL)` appears on both sides.
        let left_schema = schema_ref! { not_null "path": STRING, nullable "version": LONG };
        let right_schema = schema_ref! { not_null "file": STRING, nullable "commit": LONG };
        let path_version = |schema: &SchemaRef, paths: &[&str], versions: &[Option<i64>]| {
            let paths = Arc::new(StringArray::from(paths.to_vec()));
            let versions = Arc::new(Int64Array::from(versions.to_vec()));
            batch(schema, vec![paths, versions])
        };
        let left = path_version(
            &left_schema,
            &["a", "a", "b", "a"],
            &[Some(1), Some(2), Some(1), None],
        );
        let right = path_version(&right_schema, &["a", "b", "a"], &[Some(2), Some(2), None]);
        let join = InnerJoin::try_new(
            &left_schema,
            &right_schema,
            [column_name!("path"), column_name!("version")],
            [column_name!("file"), column_name!("commit")],
        )?;

        // WHEN: the join runs.
        let output = eval_inner_join(&join, &[left], &[right])?;

        // THEN: only `(a, 2)` matches. A key with a NULL part never matches.
        let expected = "\
+------+---------+------+--------+
| path | version | file | commit |
+------+---------+------+--------+
| a    | 2       | a    | 2      |
+------+---------+------+--------+";
        assert_eq!(pretty(&output), expected);
        Ok(())
    }

    #[test]
    fn inner_join_matches_nested_key() -> KernelResult<()> {
        // GIVEN: a left input keyed by the nested `add.path`, where the NULL third `add` struct
        // hides the child path `c`, and a right input keyed by `file`.
        let add_schema = schema! { not_null "path": STRING };
        let left_schema = schema_ref! { nullable "add": (add_schema.clone()) };
        let add_fields = ArrowSchema::try_from_kernel(&add_schema)?.fields().clone();
        let paths = Arc::new(StringArray::from(vec!["a", "b", "c"])) as ArrayRef;
        let add_validity = Some(NullBuffer::from(vec![true, true, false]));
        let add = StructArray::try_new(add_fields, vec![paths], add_validity)?;
        let left_batch = batch(&left_schema, vec![Arc::new(add)]);
        let right_batch = right(&[Some("b"), Some("c")], &["x", "y"]);
        let join = InnerJoin::try_new(
            &left_schema,
            &right_schema(),
            [column_name!("add.path")],
            [column_name!("file")],
        )?;

        // WHEN: the join runs.
        let output = eval_inner_join(&join, &[left_batch], &[right_batch])?;

        // THEN: only the row with a non-NULL nested path that matches is emitted.
        let expected = "\
+-----------+------+----+
| add       | file | dv |
+-----------+------+----+
| {path: b} | b    | x  |
+-----------+------+----+";
        assert_eq!(pretty(&output), expected);
        Ok(())
    }

    /// Builds a FLOAT or DOUBLE array. A NaN other than `f64::NAN` maps to a FLOAT NaN with other
    /// bits than `f32::NAN`.
    fn float_array(data_type: &DataType, values: &[f64]) -> ArrayRef {
        if data_type == &DataType::DOUBLE {
            return Arc::new(Float64Array::from(values.to_vec()));
        }
        let to_f32 = |v: f64| match v {
            v if v.is_nan() && v.to_bits() != f64::NAN.to_bits() => {
                f32::from_bits(f32::NAN.to_bits() ^ 1)
            }
            v => v as f32,
        };
        Arc::new(Float32Array::from_iter_values(
            values.iter().copied().map(to_f32),
        ))
    }

    #[rstest]
    fn inner_join_matches_sql_equal_float_keys(
        #[values(DataType::FLOAT, DataType::DOUBLE)] data_type: DataType,
    ) -> KernelResult<()> {
        // GIVEN: float keys where `-0.0` and `0.0` are equal, and NaNs with different bits.
        let left_schema = schema_ref! { not_null "x": (data_type.clone()) };
        let right_schema =
            schema_ref! { not_null "y": (data_type.clone()), not_null "tag": STRING };
        let other_nan = f64::from_bits(f64::NAN.to_bits() ^ 1);
        let left_batch = batch(
            &left_schema,
            vec![float_array(&data_type, &[-0.0, other_nan])],
        );
        let right_keys = float_array(&data_type, &[0.0, f64::NAN]);
        let tags = Arc::new(StringArray::from(vec!["zero", "nan"]));
        let right_batch = batch(&right_schema, vec![right_keys, tags]);
        let join = InnerJoin::try_new(
            &left_schema,
            &right_schema,
            [column_name!("x")],
            [column_name!("y")],
        )?;

        // WHEN: the join runs.
        let output = eval_inner_join(&join, &[left_batch], &[right_batch])?;

        // THEN: both left rows match, and the left key values are emitted unchanged.
        let tags = Vec::from_iter(output[0].column(2).as_string::<i32>().iter().flatten());
        let left_values = cast(output[0].column(0), &ArrowDataType::Float64)?;
        let left_values = left_values.as_primitive::<Float64Type>();
        assert_eq!(tags, ["zero", "nan"]);
        assert!(left_values.value(0).is_sign_negative());
        assert!(left_values.value(1).is_nan());
        Ok(())
    }

    #[rstest]
    fn inner_join_rejects_sql_equal_float_keys_as_duplicates(
        #[values(DataType::FLOAT, DataType::DOUBLE)] data_type: DataType,
    ) {
        let left_schema = schema_ref! { not_null "x": (data_type.clone()) };
        let right_schema = schema_ref! { not_null "y": (data_type.clone()) };
        let left_batch = batch(&left_schema, vec![float_array(&data_type, &[0.0, -0.0])]);
        let join = InnerJoin::try_new(
            &left_schema,
            &right_schema,
            [column_name!("x")],
            [column_name!("y")],
        )
        .unwrap();

        let result = eval_inner_join(&join, &[left_batch], &[]);

        assert_result_error_with_message(result, "left input has a duplicate key");
    }

    /// Casts every `Utf8` column of `batch` to `Utf8View`.
    fn with_string_views(batch: RecordBatch) -> RecordBatch {
        let columns = Vec::from_iter(batch.columns().iter().map(
            |column| match column.data_type() {
                ArrowDataType::Utf8 => cast(column, &ArrowDataType::Utf8View).unwrap(),
                _ => Arc::clone(column),
            },
        ));
        let fields = Vec::from_iter(batch.schema().fields().iter().zip(&columns).map(
            |(field, column)| {
                field
                    .as_ref()
                    .clone()
                    .with_data_type(column.data_type().clone())
            },
        ));
        RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).unwrap()
    }

    #[rstest]
    fn inner_join_accepts_string_view_inputs(
        #[values(false, true)] left_views: bool,
        #[values(false, true)] right_views: bool,
    ) -> KernelResult<()> {
        // GIVEN: inputs whose STRING key and payload columns may use the `Utf8View` layout.
        let mut left_batch = left(&[Some("a"), Some("b")], &[10, 20]);
        let mut right_batch = right(&[Some("b"), Some("c")], &["x", "y"]);
        if left_views {
            left_batch = with_string_views(left_batch);
        }
        if right_views {
            right_batch = with_string_views(right_batch);
        }

        // WHEN: the join runs.
        let output = join_path_with_file(&[left_batch], &[right_batch])?;

        // THEN: keys match across layouts and the output uses the declared `Utf8` layout.
        let expected = "\
+------+------+------+----+
| path | size | file | dv |
+------+------+------+----+
| b    | 20   | b    | x  |
+------+------+------+----+";
        assert_eq!(pretty(&output), expected);
        assert_eq!(output[0].column(0).data_type(), &ArrowDataType::Utf8);
        assert_eq!(output[0].column(3).data_type(), &ArrowDataType::Utf8);
        Ok(())
    }

    #[rstest]
    #[case::left_in_one_batch(
        vec![left(&[Some("a"), Some("a")], &[10, 20])],
        vec![right(&[Some("a")], &["x"])],
        "left input has a duplicate key"
    )]
    #[case::left_across_batches(
        vec![left(&[Some("a")], &[10]), left(&[Some("a")], &[20])],
        vec![right(&[Some("b")], &["x"])],
        "left input has a duplicate key"
    )]
    #[case::right_in_one_batch(
        vec![left(&[Some("a")], &[10])],
        vec![right(&[Some("a"), Some("a")], &["x", "y"])],
        "right input has a duplicate key"
    )]
    #[case::right_across_batches(
        vec![left(&[Some("b")], &[10])],
        vec![right(&[Some("a")], &["x"]), right(&[Some("a")], &["y"])],
        "right input has a duplicate key"
    )]
    fn inner_join_rejects_duplicate_keys(
        #[case] left: Vec<RecordBatch>,
        #[case] right: Vec<RecordBatch>,
        #[case] expected_error: &str,
    ) {
        let result = join_path_with_file(&left, &right);
        assert_result_error_with_message(result, expected_error);
    }

    #[test]
    fn sync_plan_executor_runs_inner_join_plan() -> KernelResult<()> {
        // GIVEN: two retained relations per side, so each join input spans two batches.
        let scoped = SyncPlanExecutor::default().get_scoped();
        let source = |name: &str, schema: SchemaRef, batch: RecordBatch| {
            Ok::<_, KernelError>(PlanBuilder::relation_source(
                scoped.create_ref(name, schema, batch)?,
            ))
        };
        let left_input = PlanBuilder::union_all([
            source("left-0", left_schema(), left(&[Some("a")], &[10]))?,
            source("left-1", left_schema(), left(&[Some("b")], &[20]))?,
        ])?;
        let right_input = PlanBuilder::union_all([
            source("right-0", right_schema(), right(&[Some("b")], &["x"]))?,
            source("right-1", right_schema(), right(&[Some("c")], &["y"]))?,
        ])?;
        let plan = left_input
            .inner_join(right_input, [column_name!("path")], [column_name!("file")])?
            .build()?;

        // WHEN: the executor runs the plan.
        let output = scoped
            .execute_op(Operation::QueryPlan(plan))?
            .into_data()?
            .map(|data| data.try_into_record_batch())
            .collect::<KernelResult<Vec<_>>>()?;

        // THEN: only the key present on both sides is emitted, with left then right columns.
        let expected = "\
+------+------+------+----+
| path | size | file | dv |
+------+------+------+----+
| b    | 20   | b    | x  |
+------+------+------+----+";
        assert_eq!(pretty(&output), expected);
        Ok(())
    }
}
