//! Inner join evaluation for the synchronous plan executor.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use super::plan::encode_keys_as_rows;
use crate::arrow::array::{ArrayRef, RecordBatch, UInt32Array};
use crate::arrow::compute::{interleave, take};
use crate::arrow::datatypes::Schema as ArrowSchema;
use crate::arrow::row::OwnedRow;
use crate::engine::arrow_conversion::TryFromKernel as _;
use crate::expressions::ColumnName;
use crate::plans::ir::nodes::InnerJoin;
use crate::{KernelError, KernelResult};

/// Position of a row as `(batch index, row index)`.
type RowPosition = (usize, usize);

/// Evaluates an [`InnerJoin`] as a hash join that builds on `right` and probes with `left`.
///
/// Emits one batch per left batch with at least one match, in left row order. Returns an error if
/// either input has a duplicate key, including a second NULL key.
pub(super) fn eval_inner_join(
    join: &InnerJoin,
    left: &[RecordBatch],
    right: &[RecordBatch],
) -> KernelResult<Vec<RecordBatch>> {
    let right_rows = index_rows_by_key(right, &join.right_keys)?;
    let output_schema = Arc::new(ArrowSchema::try_from_kernel(&join.schema)?);
    let mut left_keys_seen = HashSet::new();
    let mut output = Vec::with_capacity(left.len());
    for batch in left {
        let mut left_matches = Vec::new();
        let mut right_matches = Vec::new();
        let keys = encode_keys_as_rows(batch, &join.left_keys)?;
        for (row_idx, key) in keys.into_iter().enumerate() {
            if let Some(&right_row) = right_rows.get(&key) {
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
        let left_matches = UInt32Array::from(left_matches);
        let mut columns = Vec::with_capacity(output_schema.fields().len());
        for column in batch.columns() {
            columns.push(take(column, &left_matches, None)?);
        }
        let right_columns = right.first().map_or(0, RecordBatch::num_columns);
        for column_idx in 0..right_columns {
            columns.push(interleave_right_column(right, column_idx, &right_matches)?);
        }
        output.push(RecordBatch::try_new(Arc::clone(&output_schema), columns)?);
    }
    Ok(output)
}

/// Maps each key of `input` to the position of its row. Returns an error on a duplicate key.
fn index_rows_by_key(
    input: &[RecordBatch],
    keys: &[ColumnName],
) -> KernelResult<HashMap<OwnedRow, RowPosition>> {
    let mut rows = HashMap::new();
    for (batch_idx, batch) in input.iter().enumerate() {
        for (row_idx, key) in encode_keys_as_rows(batch, keys)?.into_iter().enumerate() {
            if rows.insert(key, (batch_idx, row_idx)).is_some() {
                return Err(duplicate_key_error("right", keys));
            }
        }
    }
    Ok(rows)
}

/// Gathers column `column_idx` of `batches` at `positions`, in `positions` order.
fn interleave_right_column(
    batches: &[RecordBatch],
    column_idx: usize,
    positions: &[RowPosition],
) -> KernelResult<ArrayRef> {
    let arrays = Vec::from_iter(
        batches
            .iter()
            .map(|batch| batch.column(column_idx).as_ref()),
    );
    Ok(interleave(&arrays, positions)?)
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
    use crate::arrow::array::{Int64Array, StringArray, StructArray};
    use crate::arrow::util::pretty::pretty_format_batches;
    use crate::engine::arrow_data::EngineDataArrowExt as _;
    use crate::engine::sync::plan::SyncPlanExecutor;
    use crate::expressions::column_name;
    use crate::plans::{Operation, PlanBuilder, PlanExecutor as _};
    use crate::schema::{SchemaRef, schema, schema_ref};
    use crate::unit_test_utils::assert_result_error_with_message;

    fn left_schema() -> SchemaRef {
        schema_ref! { nullable "path": STRING, not_null "size": LONG }
    }

    fn right_schema() -> SchemaRef {
        schema_ref! { nullable "file": STRING, not_null "dv": STRING }
    }

    fn left(paths: &[Option<&str>], sizes: &[i64]) -> RecordBatch {
        let paths = Arc::new(StringArray::from(paths.to_vec())) as ArrayRef;
        let sizes = Arc::new(Int64Array::from(sizes.to_vec())) as ArrayRef;
        let schema = Arc::new(ArrowSchema::try_from_kernel(left_schema().as_ref()).unwrap());
        RecordBatch::try_new(schema, vec![paths, sizes]).unwrap()
    }

    fn right(files: &[Option<&str>], dvs: &[&str]) -> RecordBatch {
        let files = Arc::new(StringArray::from(files.to_vec())) as ArrayRef;
        let dvs = Arc::new(StringArray::from(dvs.to_vec())) as ArrayRef;
        let schema = Arc::new(ArrowSchema::try_from_kernel(right_schema().as_ref()).unwrap());
        RecordBatch::try_new(schema, vec![files, dvs]).unwrap()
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
    #[case::null_keys_match_each_other(
        vec![left(&[None, Some("a")], &[10, 20])],
        vec![right(&[Some("b"), None], &["x", "y"])],
        "\
+------+------+------+----+
| path | size | file | dv |
+------+------+------+----+
|      | 10   |      | y  |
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
        let left_schema = schema_ref! { not_null "path": STRING, not_null "version": LONG };
        let right_schema = schema_ref! { not_null "file": STRING, not_null "commit": LONG };
        let batch = |schema: &SchemaRef, paths: &[&str], versions: &[i64]| {
            let paths = Arc::new(StringArray::from(paths.to_vec())) as ArrayRef;
            let versions = Arc::new(Int64Array::from(versions.to_vec())) as ArrayRef;
            let schema = Arc::new(ArrowSchema::try_from_kernel(schema.as_ref()).unwrap());
            RecordBatch::try_new(schema, vec![paths, versions]).unwrap()
        };
        let left = batch(&left_schema, &["a", "a", "b"], &[1, 2, 1]);
        let right = batch(&right_schema, &["a", "b"], &[2, 2]);
        let join = InnerJoin::try_new(
            &left_schema,
            &right_schema,
            [column_name!("path"), column_name!("version")],
            [column_name!("file"), column_name!("commit")],
        )?;

        let output = eval_inner_join(&join, &[left], &[right])?;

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
        // GIVEN: a left input keyed by the nested `add.path` and a right input keyed by `file`.
        let add_schema = schema! { not_null "path": STRING };
        let left_schema = schema_ref! { not_null "add": (add_schema.clone()) };
        let add_fields = ArrowSchema::try_from_kernel(&add_schema)?.fields().clone();
        let paths = Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef;
        let add = Arc::new(StructArray::try_new(add_fields, vec![paths], None)?) as ArrayRef;
        let left_batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::try_from_kernel(left_schema.as_ref())?),
            vec![add],
        )?;
        let right_batch = right(&[Some("b")], &["x"]);
        let join = InnerJoin::try_new(
            &left_schema,
            &right_schema(),
            [column_name!("add.path")],
            [column_name!("file")],
        )?;

        // WHEN: the join runs.
        let output = eval_inner_join(&join, &[left_batch], &[right_batch])?;

        // THEN: only the left row whose nested path matches is emitted.
        let expected = "\
+-----------+------+----+
| add       | file | dv |
+-----------+------+----+
| {path: b} | b    | x  |
+-----------+------+----+";
        assert_eq!(pretty(&output), expected);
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
    #[case::left_null_keys(
        vec![left(&[None, None], &[10, 20])],
        vec![right(&[Some("a")], &["x"])],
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
    #[case::right_null_keys(
        vec![left(&[Some("a")], &[10])],
        vec![right(&[None, None], &["x", "y"])],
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
