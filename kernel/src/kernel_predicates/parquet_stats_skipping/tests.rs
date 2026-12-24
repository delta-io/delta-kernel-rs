use derive_more::Constructor;
use rstest::rstest;

use super::*;
use crate::DataType;
use crate::expressions::{ArrayData, Expression as Expr, Predicate as Pred, col, expr};
use crate::kernel_predicates::KernelPredicateEvaluator as _;
use crate::schema::ArrayType;

const TRUE: Option<bool> = Some(true);
const FALSE: Option<bool> = Some(false);
const NULL: Option<bool> = None;

macro_rules! expect_eq {
    ( $expr: expr, $expect: expr, $fmt: literal ) => {
        let expect = ($expect);
        let result = ($expr);
        assert!(
            result == expect,
            "Expected {} = {:?}, got {:?}",
            format!($fmt),
            expect,
            result
        );
    };
}

struct UnimplementedTestFilter;
impl ParquetStatsProvider for UnimplementedTestFilter {
    fn get_parquet_min_stat(&self, _col: &ColumnName, _data_type: &DataType) -> Option<Scalar> {
        unimplemented!()
    }

    fn get_parquet_max_stat(&self, _col: &ColumnName, _data_type: &DataType) -> Option<Scalar> {
        unimplemented!()
    }

    fn get_parquet_nullcount_stat(&self, _col: &ColumnName) -> Option<i64> {
        unimplemented!()
    }

    fn get_parquet_rowcount_stat(&self) -> Option<i64> {
        unimplemented!()
    }
}

#[test]
fn test_cast_stays_unknown_for_parquet_stats() {
    let filter = UnimplementedTestFilter;
    let pred = Pred::eq(Expr::cast(col!("x"), DataType::DATE), Scalar::Date(19_723));

    expect_eq!(filter.eval(&pred), NULL, "{pred:#?}");
}

/// Tests apply_junction and apply_scalar
#[test]
fn test_junctions() {
    use JunctionPredicateOp::*;

    let test_cases = &[
        // Every combo of 0, 1 and 2 inputs
        (&[] as &[Option<bool>], TRUE, FALSE),
        (&[TRUE], TRUE, TRUE),
        (&[FALSE], FALSE, FALSE),
        (&[NULL], NULL, NULL),
        (&[TRUE, TRUE], TRUE, TRUE),
        (&[TRUE, FALSE], FALSE, TRUE),
        (&[TRUE, NULL], NULL, TRUE),
        (&[FALSE, TRUE], FALSE, TRUE),
        (&[FALSE, FALSE], FALSE, FALSE),
        (&[FALSE, NULL], FALSE, NULL),
        (&[NULL, TRUE], NULL, TRUE),
        (&[NULL, FALSE], FALSE, NULL),
        (&[NULL, NULL], NULL, NULL),
        // Every combo of 1:2
        (&[TRUE, FALSE, FALSE], FALSE, TRUE),
        (&[FALSE, TRUE, FALSE], FALSE, TRUE),
        (&[FALSE, FALSE, TRUE], FALSE, TRUE),
        (&[TRUE, NULL, NULL], NULL, TRUE),
        (&[NULL, TRUE, NULL], NULL, TRUE),
        (&[NULL, NULL, TRUE], NULL, TRUE),
        (&[FALSE, TRUE, TRUE], FALSE, TRUE),
        (&[TRUE, FALSE, TRUE], FALSE, TRUE),
        (&[TRUE, TRUE, FALSE], FALSE, TRUE),
        (&[FALSE, NULL, NULL], FALSE, NULL),
        (&[NULL, FALSE, NULL], FALSE, NULL),
        (&[NULL, NULL, FALSE], FALSE, NULL),
        (&[NULL, TRUE, TRUE], NULL, TRUE),
        (&[TRUE, NULL, TRUE], NULL, TRUE),
        (&[TRUE, TRUE, NULL], NULL, TRUE),
        (&[NULL, FALSE, FALSE], FALSE, NULL),
        (&[FALSE, NULL, FALSE], FALSE, NULL),
        (&[FALSE, FALSE, NULL], FALSE, NULL),
        // Every unique ordering of 3
        (&[TRUE, FALSE, NULL], FALSE, TRUE),
        (&[TRUE, NULL, FALSE], FALSE, TRUE),
        (&[FALSE, TRUE, NULL], FALSE, TRUE),
        (&[FALSE, NULL, TRUE], FALSE, TRUE),
        (&[NULL, TRUE, FALSE], FALSE, TRUE),
        (&[NULL, FALSE, TRUE], FALSE, TRUE),
    ];

    let filter = UnimplementedTestFilter;
    for (inputs, expect_and, expect_or) in test_cases {
        let inputs: Vec<_> = inputs
            .iter()
            .map(|val| match val {
                Some(v) => Pred::literal(*v),
                None => Pred::NULL,
            })
            .collect();

        expect_eq!(
            filter.eval_pred_junction(And, &inputs, false),
            *expect_and,
            "AND({inputs:?})"
        );
        expect_eq!(
            filter.eval_pred_junction(Or, &inputs, false),
            *expect_or,
            "OR({inputs:?})"
        );
        expect_eq!(
            filter.eval_pred_junction(And, &inputs, true),
            expect_and.map(|val| !val),
            "NOT(AND({inputs:?}))"
        );
        expect_eq!(
            filter.eval_pred_junction(Or, &inputs, true),
            expect_or.map(|val| !val),
            "NOT(OR({inputs:?}))"
        );
    }
}

#[derive(Constructor)]
struct MinMaxTestFilter {
    min: Option<Scalar>,
    max: Option<Scalar>,
    nullcount: Option<i64>,
    rowcount: Option<i64>,
}
impl MinMaxTestFilter {
    /// A filter with only min/max bounds; null-count and row-count stats are absent.
    fn with_bounds(min: Option<Scalar>, max: Option<Scalar>) -> Self {
        Self::new(min, max, None, None)
    }

    fn get_stat_value(stat: &Option<Scalar>, data_type: &DataType) -> Option<Scalar> {
        stat.as_ref()
            .filter(|v| v.data_type() == *data_type)
            .cloned()
    }
}
impl ParquetStatsProvider for MinMaxTestFilter {
    fn get_parquet_min_stat(&self, _col: &ColumnName, data_type: &DataType) -> Option<Scalar> {
        Self::get_stat_value(&self.min, data_type)
    }

    fn get_parquet_max_stat(&self, _col: &ColumnName, data_type: &DataType) -> Option<Scalar> {
        Self::get_stat_value(&self.max, data_type)
    }

    fn get_parquet_nullcount_stat(&self, _col: &ColumnName) -> Option<i64> {
        self.nullcount
    }

    fn get_parquet_rowcount_stat(&self) -> Option<i64> {
        self.rowcount
    }
}

#[test]
fn in_list_type_mismatch_keeps_parquet_row_group() {
    let stats = MinMaxTestFilter::with_bounds(Some(Scalar::Long(1)), Some(Scalar::Long(2)));
    let array = crate::expressions::ArrayData::try_new(
        crate::schema::ArrayType::new(DataType::INTEGER, false),
        [Scalar::Integer(1)],
    )
    .unwrap();
    let pred = Pred::binary(BinaryPredicateOp::In, col!("x"), Scalar::Array(array));
    assert_eq!(stats.eval(&pred), None);
}

// Exercises the production row-group skipping path (`eval_sql_where`, as used by
// `RowGroupFilter`): the SQL-WHERE rewrite prepends a `<col> IS NOT NULL` guard, so an
// all-null row group is prunable even when its bounds cannot exclude the list.
#[rstest]
#[case::in_bounds_exclude_list(
    Some(Scalar::Integer(1)),
    Some(Scalar::Integer(2)),
    Some(0),
    Some(10),
    false,
    vec![Some(3), Some(5)],
    FALSE
)]
#[case::in_bounds_overlap_list(
    Some(Scalar::Integer(2)),
    Some(Scalar::Integer(4)),
    Some(0),
    Some(10),
    false,
    vec![Some(3), Some(5)],
    TRUE
)]
#[case::in_all_null(None, None, Some(10), Some(10), false, vec![Some(3)], FALSE)]
#[case::not_in_single_possible_value(
    Some(Scalar::Integer(3)),
    Some(Scalar::Integer(3)),
    Some(0),
    Some(10),
    true,
    vec![Some(3)],
    FALSE
)]
#[case::not_in_bounds_admit_other_values(
    Some(Scalar::Integer(3)),
    Some(Scalar::Integer(4)),
    Some(0),
    Some(10),
    true,
    vec![Some(3)],
    TRUE
)]
#[case::not_in_null_member(
    Some(Scalar::Integer(3)),
    Some(Scalar::Integer(4)),
    Some(0),
    Some(10),
    true,
    vec![Some(3), None],
    NULL
)]
#[case::in_max_len_list(
    Some(Scalar::Integer(1)),
    Some(Scalar::Integer(2)),
    Some(0),
    Some(10),
    false,
    (3..13).map(Some).collect(),
    FALSE
)]
#[case::in_too_long_list(
    Some(Scalar::Integer(1)),
    Some(Scalar::Integer(2)),
    Some(0),
    Some(10),
    false,
    (3..14).map(Some).collect(),
    NULL
)]
fn in_list_row_group_skipping(
    #[case] min: Option<Scalar>,
    #[case] max: Option<Scalar>,
    #[case] nullcount: Option<i64>,
    #[case] rowcount: Option<i64>,
    #[case] inverted: bool,
    #[case] values: Vec<Option<i32>>,
    #[case] expected: Option<bool>,
) {
    // GIVEN: a row group with optional bounds, null count, and row count stats.
    let filter = MinMaxTestFilter::new(min, max, nullcount, rowcount);

    // WHEN: evaluating `[NOT] x IN <list>` with SQL WHERE semantics.
    let pred = int_in_list(values, inverted);

    // THEN: FALSE proves no row can satisfy the predicate and skips the row group; NULL
    // keeps it.
    assert_eq!(filter.eval_sql_where(&pred), expected);
}

fn int_in_list(values: Vec<Option<i32>>, inverted: bool) -> Pred {
    let values = values
        .into_iter()
        .map(|v| v.map_or(Scalar::Null(DataType::INTEGER), Scalar::Integer));
    let array = ArrayData::try_new(ArrayType::new(DataType::INTEGER, true), values).unwrap();
    let pred = Pred::binary(BinaryPredicateOp::In, col!("x"), Scalar::Array(array));
    if inverted { Pred::not(pred) } else { pred }
}

#[test]
fn test_eval_binary_comparisons() {
    const FIVE: Scalar = Scalar::Integer(5);
    const TEN: Scalar = Scalar::Integer(10);
    const FIFTEEN: Scalar = Scalar::Integer(15);
    const NULL_VAL: Scalar = Scalar::Null(DataType::INTEGER);

    let predicates = [
        Pred::from_expr(expr!(col("x") < 10)),
        Pred::from_expr(expr!(col("x") <= 10)),
        Pred::from_expr(expr!(col("x") == 10)),
        Pred::from_expr(expr!(col("x") != 10)),
        Pred::from_expr(expr!(col("x") > 10)),
        Pred::from_expr(expr!(col("x") >= 10)),
    ];

    let do_test = |min: Scalar, max: Scalar, expected: &[Option<bool>]| {
        let filter = MinMaxTestFilter::with_bounds(Some(min.clone()), Some(max.clone()));
        for (pred, expect) in predicates.iter().zip(expected.iter()) {
            expect_eq!(filter.eval(pred), *expect, "{pred:#?} with [{min}..{max}]");
        }
    };

    // value < min = max (15..15 = 10, 15..15 <= 10, etc)
    do_test(FIFTEEN, FIFTEEN, &[FALSE, FALSE, FALSE, TRUE, TRUE, TRUE]);

    // min = max = value (10..10 = 10, 10..10 <= 10, etc)
    //
    // NOTE: missing min or max stat produces NULL output if the expression needed it.
    do_test(TEN, TEN, &[FALSE, TRUE, TRUE, FALSE, FALSE, TRUE]);
    do_test(NULL_VAL, TEN, &[NULL, NULL, NULL, NULL, FALSE, TRUE]);
    do_test(TEN, NULL_VAL, &[FALSE, TRUE, NULL, NULL, NULL, NULL]);

    // min = max < value (5..5 = 10, 5..5 <= 10, etc)
    do_test(FIVE, FIVE, &[TRUE, TRUE, FALSE, TRUE, FALSE, FALSE]);

    // value = min < max (5..15 = 10, 5..15 <= 10, etc)
    do_test(TEN, FIFTEEN, &[FALSE, TRUE, TRUE, TRUE, TRUE, TRUE]);

    // min < value < max (5..15 = 10, 5..15 <= 10, etc)
    do_test(FIVE, FIFTEEN, &[TRUE, TRUE, TRUE, TRUE, TRUE, TRUE]);
}

#[derive(Constructor)]
struct NullCountTestFilter {
    nullcount: Option<i64>,
    rowcount: i64,
}
impl ParquetStatsProvider for NullCountTestFilter {
    fn get_parquet_min_stat(&self, _col: &ColumnName, _data_type: &DataType) -> Option<Scalar> {
        unimplemented!()
    }

    fn get_parquet_max_stat(&self, _col: &ColumnName, _data_type: &DataType) -> Option<Scalar> {
        unimplemented!()
    }

    fn get_parquet_nullcount_stat(&self, _col: &ColumnName) -> Option<i64> {
        self.nullcount
    }

    fn get_parquet_rowcount_stat(&self) -> Option<i64> {
        Some(self.rowcount)
    }
}

#[test]
fn test_eval_is_null() {
    let expressions = [
        Pred::from_expr(expr!(is_null(col("x")))),
        Pred::from_expr(expr!(is_not_null(col("x")))),
    ];

    let do_test = |nullcount: i64, expected: &[Option<bool>]| {
        let filter = NullCountTestFilter::new(Some(nullcount), 2);
        for (expr, expect) in expressions.iter().zip(expected) {
            expect_eq!(filter.eval(expr), *expect, "{expr:#?} ({nullcount} nulls)");
        }
    };

    // no nulls
    do_test(0, &[FALSE, TRUE]);

    // some nulls
    do_test(1, &[TRUE, TRUE]);

    // all nulls
    do_test(2, &[TRUE, FALSE]);
}
