//! Inner join evaluation for the synchronous plan executor.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use super::plan::encode_arrays_as_rows;
use crate::arrow::array::{Array as _, ArrayRef, AsArray as _, RecordBatch, UInt32Array};
use crate::arrow::buffer::NullBuffer;
use crate::arrow::compute::{
    CastOptions, cast_with_options, interleave_record_batch, take_record_batch,
};
use crate::arrow::datatypes::{DataType as ArrowDataType, Schema as ArrowSchema};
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

/// Evaluates an [`InnerJoin`] as a hash join that indexes `build` and looks up each `probe` row.
///
/// Emits one batch per probe batch with at least one match, in probe row order. Rows with a NULL
/// key part never match. Returns an error if either input has a duplicate non-NULL key.
pub(super) fn eval_inner_join(
    join: &InnerJoin,
    probe: &[RecordBatch],
    build: &[RecordBatch],
) -> KernelResult<Vec<RecordBatch>> {
    let probe_keys = Vec::from_iter(join.keys.iter().map(|key| key.probe().clone()));
    let build_keys = Vec::from_iter(join.keys.iter().map(|key| key.build().clone()));
    let build_index = index_rows_by_key(build, &build_keys, &join.schema)?;
    let build_batches = Vec::from_iter(build);
    let output_schema = Arc::new(ArrowSchema::try_from_kernel(&join.schema)?);
    let mut probe_keys_seen = HashSet::new();
    let mut output = Vec::with_capacity(probe.len());
    for batch in probe {
        let mut probe_matches = Vec::new();
        let mut build_matches = Vec::new();
        let keys = encode_non_null_keys(batch, &probe_keys, &join.schema)?;
        for (row_idx, key) in keys.into_iter().enumerate() {
            let Some(key) = key else {
                continue;
            };
            if let Some(&build_row) = build_index.get(&key) {
                probe_matches.push(u32::try_from(row_idx).map_err(KernelError::internal_error)?);
                build_matches.push(build_row);
            }
            if !probe_keys_seen.insert(key) {
                return Err(duplicate_key_error("probe", &probe_keys));
            }
        }
        if probe_matches.is_empty() {
            continue;
        }
        let probe_rows = take_record_batch(batch, &UInt32Array::from(probe_matches))?;
        let build_rows = interleave_record_batch(&build_batches, &build_matches)?;
        // Inputs may use another Arrow layout of a declared type, such as `Utf8View` for STRING.
        let columns = [probe_rows.columns(), build_rows.columns()].concat();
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
        let encoded = encode_non_null_keys(batch, keys, join_schema)?;
        for (row_idx, key) in encoded.into_iter().enumerate() {
            let Some(key) = key else {
                continue;
            };
            if rows.insert(key, (batch_idx, row_idx)).is_some() {
                return Err(duplicate_key_error("build", keys));
            }
        }
    }
    Ok(rows)
}

/// Encodes the `keys` of each row of `batch`, or `None` for a row with a NULL key part.
///
/// A key has a NULL part when its column, any struct on its path, or any field within a struct key
/// is NULL. Arrow does not fold a struct's NULLs into its children, so every level is checked.
///
/// Each key is cast to its type in `join_schema`, so both inputs encode keys with the same Arrow
/// layout.
fn encode_non_null_keys(
    batch: &RecordBatch,
    keys: &[ColumnName],
    join_schema: &StructType,
) -> KernelResult<Vec<Option<OwnedRow>>> {
    let mut key_nulls: Option<NullBuffer> = None;
    let mut key_arrays = Vec::with_capacity(keys.len());
    for key in keys {
        for depth in 1..key.path().len() {
            let parent = extract_column(batch, &key.path()[..depth])?;
            key_nulls = NullBuffer::union(key_nulls.as_ref(), parent.logical_nulls().as_ref());
        }
        let array = extract_column(batch, key.path())?;
        key_nulls = NullBuffer::union(key_nulls.as_ref(), nulls_within(&array).as_ref());
        let key_type = ArrowDataType::try_from_kernel(join_schema.field_at(key)?.data_type())?;
        let options = CastOptions {
            safe: false,
            ..Default::default()
        };
        key_arrays.push(cast_with_options(&array, &key_type, &options)?);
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

/// Returns the rows where `array` or any field nested within it is NULL.
fn nulls_within(array: &ArrayRef) -> Option<NullBuffer> {
    let nulls = array.logical_nulls();
    let Some(fields) = array.as_struct_opt() else {
        return nulls;
    };
    fields.columns().iter().fold(nulls, |nulls, field| {
        NullBuffer::union(nulls.as_ref(), nulls_within(field).as_ref())
    })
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
    use crate::arrow::buffer::NullBuffer;
    use crate::arrow::compute::cast;
    use crate::arrow::util::pretty::pretty_format_batches;
    use crate::engine::arrow_data::EngineDataArrowExt as _;
    use crate::engine::sync::plan::SyncPlanExecutor;
    use crate::expressions::column_name;
    use crate::plans::{Operation, PlanBuilder, PlanExecutor as _};
    use crate::schema::{SchemaRef, schema, schema_ref};
    use crate::unit_test_utils::assert_result_error_with_message;

    fn probe_schema() -> SchemaRef {
        schema_ref! { nullable "path": STRING, not_null "size": LONG }
    }

    fn build_schema() -> SchemaRef {
        schema_ref! { nullable "file": STRING, not_null "dv": STRING }
    }

    fn batch(schema: &SchemaRef, columns: Vec<ArrayRef>) -> RecordBatch {
        let schema = Arc::new(ArrowSchema::try_from_kernel(schema.as_ref()).unwrap());
        RecordBatch::try_new(schema, columns).unwrap()
    }

    fn probe(paths: &[Option<&str>], sizes: &[i64]) -> RecordBatch {
        let paths = Arc::new(StringArray::from(paths.to_vec()));
        let sizes = Arc::new(Int64Array::from(sizes.to_vec()));
        batch(&probe_schema(), vec![paths, sizes])
    }

    fn build(files: &[Option<&str>], dvs: &[&str]) -> RecordBatch {
        let files = Arc::new(StringArray::from(files.to_vec()));
        let dvs = Arc::new(StringArray::from(dvs.to_vec()));
        batch(&build_schema(), vec![files, dvs])
    }

    fn join_path_with_file(
        probe: &[RecordBatch],
        build: &[RecordBatch],
    ) -> KernelResult<Vec<RecordBatch>> {
        let join = InnerJoin::try_new(
            &probe_schema(),
            &build_schema(),
            [column_name!("path")],
            [column_name!("file")],
        )?;
        eval_inner_join(&join, probe, build)
    }

    fn pretty(batches: &[RecordBatch]) -> String {
        pretty_format_batches(batches).unwrap().to_string()
    }

    #[rstest]
    #[case::non_matching_keys_on_both_sides(
        vec![probe(&[Some("a"), Some("b"), Some("d")], &[10, 20, 40])],
        vec![build(&[Some("b"), Some("c"), Some("e")], &["x", "y", "z"])],
        "\
+------+------+------+----+
| path | size | file | dv |
+------+------+------+----+
| b    | 20   | b    | x  |
+------+------+------+----+"
    )]
    #[case::repeated_null_keys_never_match(
        vec![probe(&[None, Some("a"), None], &[10, 20, 30])],
        vec![build(&[None, None, Some("a")], &["x", "y", "z"])],
        "\
+------+------+------+----+
| path | size | file | dv |
+------+------+------+----+
| a    | 20   | a    | z  |
+------+------+------+----+"
    )]
    #[case::multiple_batches_on_both_sides(
        vec![
            probe(&[Some("a")], &[10]),
            probe(&[Some("b"), Some("c")], &[20, 30]),
        ],
        vec![
            build(&[Some("c")], &["x"]),
            build(&[Some("d"), Some("a")], &["y", "z"]),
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
        #[case] probe: Vec<RecordBatch>,
        #[case] build: Vec<RecordBatch>,
        #[case] expected: &str,
    ) -> KernelResult<()> {
        let output = join_path_with_file(&probe, &build)?;
        assert_eq!(pretty(&output), expected);
        Ok(())
    }

    #[rstest]
    #[case::no_probe_batches(vec![], vec![build(&[Some("a")], &["x"])])]
    #[case::no_build_batches(vec![probe(&[Some("a")], &[10])], vec![])]
    #[case::empty_probe_batch(vec![probe(&[], &[])], vec![build(&[Some("a")], &["x"])])]
    #[case::empty_build_batch(vec![probe(&[Some("a")], &[10])], vec![build(&[], &[])])]
    fn inner_join_with_empty_input_emits_no_rows(
        #[case] probe: Vec<RecordBatch>,
        #[case] build: Vec<RecordBatch>,
    ) -> KernelResult<()> {
        let output = join_path_with_file(&probe, &build)?;
        let rows: usize = output.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(rows, 0);
        Ok(())
    }

    #[test]
    fn inner_join_matches_all_key_columns() -> KernelResult<()> {
        // GIVEN: two-column keys where `(a, NULL)` appears on both sides.
        let probe_schema = schema_ref! { not_null "path": STRING, nullable "version": LONG };
        let build_schema = schema_ref! { not_null "file": STRING, nullable "commit": LONG };
        let path_version = |schema: &SchemaRef, paths: &[&str], versions: &[Option<i64>]| {
            let paths = Arc::new(StringArray::from(paths.to_vec()));
            let versions = Arc::new(Int64Array::from(versions.to_vec()));
            batch(schema, vec![paths, versions])
        };
        let probe = path_version(
            &probe_schema,
            &["a", "a", "b", "a"],
            &[Some(1), Some(2), Some(1), None],
        );
        let build = path_version(&build_schema, &["a", "b", "a"], &[Some(2), Some(2), None]);
        let join = InnerJoin::try_new(
            &probe_schema,
            &build_schema,
            [column_name!("path"), column_name!("version")],
            [column_name!("file"), column_name!("commit")],
        )?;

        // WHEN: the join runs.
        let output = eval_inner_join(&join, &[probe], &[build])?;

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
        // GIVEN: a probe input keyed by the nested `add.path`, where the NULL third `add` struct
        // hides the child path `c`, and a build input keyed by `file`.
        let add_schema = schema! { not_null "path": STRING };
        let probe_schema = schema_ref! { nullable "add": (add_schema.clone()) };
        let add_fields = ArrowSchema::try_from_kernel(&add_schema)?.fields().clone();
        let paths = Arc::new(StringArray::from(vec!["a", "b", "c"])) as ArrayRef;
        let add_validity = Some(NullBuffer::from(vec![true, true, false]));
        let add = StructArray::try_new(add_fields, vec![paths], add_validity)?;
        let probe_batch = batch(&probe_schema, vec![Arc::new(add)]);
        let build_batch = build(&[Some("b"), Some("c")], &["x", "y"]);
        let join = InnerJoin::try_new(
            &probe_schema,
            &build_schema(),
            [column_name!("add.path")],
            [column_name!("file")],
        )?;

        // WHEN: the join runs.
        let output = eval_inner_join(&join, &[probe_batch], &[build_batch])?;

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

    #[test]
    fn inner_join_on_struct_key_skips_keys_with_null_fields() -> KernelResult<()> {
        // GIVEN: struct keys `{a, b}` where some rows have a NULL field or a NULL struct, and the
        // build side repeats `{1, NULL}`.
        let key_schema = schema! { nullable "a": LONG, nullable "b": STRING };
        let probe_schema =
            schema_ref! { nullable "k": (key_schema.clone()), not_null "size": LONG };
        let build_schema =
            schema_ref! { nullable "j": (key_schema.clone()), not_null "tag": STRING };
        let key_fields = ArrowSchema::try_from_kernel(&key_schema)?.fields().clone();
        let struct_key = |a: Vec<Option<i64>>, b: Vec<Option<&str>>, valid: Vec<bool>| {
            let columns: Vec<ArrayRef> = vec![
                Arc::new(Int64Array::from(a)),
                Arc::new(StringArray::from(b)),
            ];
            let validity = Some(NullBuffer::from(valid));
            Arc::new(StructArray::try_new(key_fields.clone(), columns, validity).unwrap())
        };
        let probe_keys = struct_key(
            vec![Some(1), Some(1), Some(2)],
            vec![Some("x"), None, Some("y")],
            vec![true, true, false],
        );
        let probe_batch = batch(
            &probe_schema,
            vec![probe_keys, Arc::new(Int64Array::from(vec![10, 20, 30]))],
        );
        let build_keys = struct_key(
            vec![Some(1), Some(1), Some(1)],
            vec![Some("x"), None, None],
            vec![true, true, true],
        );
        let tags = Arc::new(StringArray::from(vec!["match", "null-a", "null-b"]));
        let build_batch = batch(&build_schema, vec![build_keys, tags]);
        let join = InnerJoin::try_new(
            &probe_schema,
            &build_schema,
            [column_name!("k")],
            [column_name!("j")],
        )?;

        // WHEN: the join runs.
        let output = eval_inner_join(&join, &[probe_batch], &[build_batch])?;

        // THEN: only `{1, x}` matches, and the repeated `{1, NULL}` key is not a duplicate.
        let expected = "\
+--------------+------+--------------+-------+
| k            | size | j            | tag   |
+--------------+------+--------------+-------+
| {a: 1, b: x} | 10   | {a: 1, b: x} | match |
+--------------+------+--------------+-------+";
        assert_eq!(pretty(&output), expected);
        Ok(())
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
        #[values(false, true)] probe_views: bool,
        #[values(false, true)] build_views: bool,
    ) -> KernelResult<()> {
        // GIVEN: inputs whose STRING key and payload columns may use the `Utf8View` layout.
        let mut probe_batch = probe(&[Some("a"), Some("b")], &[10, 20]);
        let mut build_batch = build(&[Some("b"), Some("c")], &["x", "y"]);
        if probe_views {
            probe_batch = with_string_views(probe_batch);
        }
        if build_views {
            build_batch = with_string_views(build_batch);
        }

        // WHEN: the join runs.
        let output = join_path_with_file(&[probe_batch], &[build_batch])?;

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
    #[case::probe_in_one_batch(
        vec![probe(&[Some("a"), Some("a")], &[10, 20])],
        vec![build(&[Some("a")], &["x"])],
        "probe input has a duplicate key"
    )]
    #[case::probe_across_batches(
        vec![probe(&[Some("a")], &[10]), probe(&[Some("a")], &[20])],
        vec![build(&[Some("b")], &["x"])],
        "probe input has a duplicate key"
    )]
    #[case::build_in_one_batch(
        vec![probe(&[Some("a")], &[10])],
        vec![build(&[Some("a"), Some("a")], &["x", "y"])],
        "build input has a duplicate key"
    )]
    #[case::build_across_batches(
        vec![probe(&[Some("b")], &[10])],
        vec![build(&[Some("a")], &["x"]), build(&[Some("a")], &["y"])],
        "build input has a duplicate key"
    )]
    fn inner_join_rejects_duplicate_keys(
        #[case] probe: Vec<RecordBatch>,
        #[case] build: Vec<RecordBatch>,
        #[case] expected_error: &str,
    ) {
        let result = join_path_with_file(&probe, &build);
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
        let probe_input = PlanBuilder::union_all([
            source("probe-0", probe_schema(), probe(&[Some("a")], &[10]))?,
            source("probe-1", probe_schema(), probe(&[Some("b")], &[20]))?,
        ])?;
        let build_input = PlanBuilder::union_all([
            source("build-0", build_schema(), build(&[Some("b")], &["x"]))?,
            source("build-1", build_schema(), build(&[Some("c")], &["y"]))?,
        ])?;
        let plan = probe_input
            .inner_join(build_input, [column_name!("path")], [column_name!("file")])?
            .build()?;

        // WHEN: the executor runs the plan.
        let output = scoped
            .execute_op(Operation::QueryPlan(plan))?
            .into_data()?
            .map(|data| data.try_into_record_batch())
            .collect::<KernelResult<Vec<_>>>()?;

        // THEN: only the key present on both sides is emitted, with probe then build columns.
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
