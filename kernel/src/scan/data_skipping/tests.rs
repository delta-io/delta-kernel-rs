use std::collections::HashMap;

use rstest::rstest;

use super::*;
use crate::expressions::{ArrayData, col, column_expr_ref, column_name, expr, lit, null_lit};
use crate::kernel_predicates::{
    DefaultKernelPredicateEvaluator, EmptyColumnResolver, UnimplementedColumnResolver,
};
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

#[test]
fn test_eval_is_null() {
    let predicates = [
        Pred::from_expr(expr!(is_null(col("x")))),
        Pred::from_expr(expr!(is_not_null(col("x")))),
    ];

    let do_test = |nullcount: i64, expected: &[Option<bool>]| {
        let resolver = HashMap::from_iter([
            (column_name!("stats_parsed.numRecords"), Scalar::from(2i64)),
            (
                column_name!("stats_parsed.nullCount.x"),
                Scalar::from(nullcount),
            ),
        ]);
        let filter = DefaultKernelPredicateEvaluator::from(resolver);
        for (pred, expect) in predicates.iter().zip(expected) {
            let skipping_pred = as_data_skipping_predicate(pred).unwrap();
            expect_eq!(
                filter.eval(&skipping_pred),
                *expect,
                "{pred:#?} became {skipping_pred:#?} ({nullcount} nulls)"
            );
        }
    };

    // no nulls
    do_test(0, &[FALSE, TRUE]);

    // some nulls
    do_test(1, &[TRUE, TRUE]);

    // all nulls
    do_test(2, &[TRUE, FALSE]);
}

#[test]
fn test_eval_binary_comparisons() {
    let five = &Scalar::from(5);
    let ten = &Scalar::from(10);
    let fifteen = &Scalar::from(15);
    let null = &Scalar::Null(DataType::INTEGER);

    let predicates = [
        Pred::from_expr(expr!(col("x") < lit(ten.clone()))),
        Pred::from_expr(expr!(col("x") <= lit(ten.clone()))),
        Pred::from_expr(expr!(col("x") == lit(ten.clone()))),
        Pred::from_expr(expr!(col("x") != lit(ten.clone()))),
        Pred::from_expr(expr!(col("x") > lit(ten.clone()))),
        Pred::from_expr(expr!(col("x") >= lit(ten.clone()))),
    ];

    let do_test = |min: &Scalar, max: &Scalar, expected: &[Option<bool>]| {
        let resolver = HashMap::from_iter([
            (column_name!("stats_parsed.minValues.x"), min.clone()),
            (column_name!("stats_parsed.maxValues.x"), max.clone()),
        ]);
        let filter = DefaultKernelPredicateEvaluator::from(resolver);
        for (pred, expect) in predicates.iter().zip(expected.iter()) {
            let skipping_pred = as_data_skipping_predicate(pred).unwrap();
            expect_eq!(
                filter.eval(&skipping_pred),
                *expect,
                "{pred:#?} became {skipping_pred:#?} with [{min}..{max}]"
            );
        }
    };

    // value < min = max (15..15 = 10, 15..15 <= 10, etc)
    do_test(fifteen, fifteen, &[FALSE, FALSE, FALSE, TRUE, TRUE, TRUE]);

    // min = max = value (10..10 = 10, 10..10 <= 10, etc)
    //
    // NOTE: missing min or max stat produces NULL output if the expression needed it.
    do_test(ten, ten, &[FALSE, TRUE, TRUE, FALSE, FALSE, TRUE]);
    do_test(null, ten, &[NULL, NULL, NULL, NULL, FALSE, TRUE]);
    do_test(ten, null, &[FALSE, TRUE, NULL, NULL, NULL, NULL]);

    // min = max < value (5..5 = 10, 5..5 <= 10, etc)
    do_test(five, five, &[TRUE, TRUE, FALSE, TRUE, FALSE, FALSE]);

    // value = min < max (5..15 = 10, 5..15 <= 10, etc)
    do_test(ten, fifteen, &[FALSE, TRUE, TRUE, TRUE, TRUE, TRUE]);

    // min < value < max (5..15 = 10, 5..15 <= 10, etc)
    do_test(five, fifteen, &[TRUE, TRUE, TRUE, TRUE, TRUE, TRUE]);
}

fn int_in_list(column: &str, values: Vec<Option<i32>>, inverted: bool) -> Pred {
    let values = values
        .into_iter()
        .map(|v| v.map_or(Scalar::Null(DataType::INTEGER), Scalar::Integer));
    let array = ArrayData::try_new(ArrayType::new(DataType::INTEGER, true), values).unwrap();
    let pred = Pred::binary(
        BinaryPredicateOp::In,
        Expr::column([column]),
        lit(Scalar::Array(array)),
    );
    if inverted { Pred::not(pred) } else { pred }
}

#[rstest]
#[case::outside(Some(1), Some(2), Some(0), vec![Some(3), Some(5)], false, FALSE)]
#[case::inside(Some(2), Some(4), Some(0), vec![Some(3), Some(5)], false, TRUE)]
#[case::null_member_miss(Some(1), Some(2), Some(0), vec![Some(3), None], false, FALSE)]
#[case::null_member_match(Some(1), Some(3), Some(0), vec![Some(3), None], false, TRUE)]
#[case::all_null(None, None, Some(10), vec![Some(3)], false, FALSE)]
#[case::missing_bounds(None, Some(5), Some(0), vec![Some(3)], false, NULL)]
#[case::missing_null_count(Some(1), Some(3), None, vec![Some(3)], false, NULL)]
#[case::not_single_value(Some(3), Some(3), Some(0), vec![Some(3), Some(5)], true, FALSE)]
#[case::not_single_value_with_nulls(Some(3), Some(3), Some(2), vec![Some(3)], true, FALSE)]
#[case::not_mixed_values(Some(3), Some(4), Some(0), vec![Some(3)], true, TRUE)]
#[case::not_with_null(Some(3), Some(4), Some(0), vec![Some(3), None], true, NULL)]
#[case::not_all_null(None, None, Some(10), vec![Some(3)], true, FALSE)]
#[case::max_len_list(Some(1), Some(2), Some(0), (3..13).map(Some).collect(), false, FALSE)]
#[case::too_long_list(Some(1), Some(2), Some(0), (3..14).map(Some).collect(), false, NULL)]
#[case::too_long_list_all_null(None, None, Some(10), (3..14).map(Some).collect(), false, FALSE)]
fn in_list_skipping_stats(
    #[case] min: Option<i32>,
    #[case] max: Option<i32>,
    #[case] null_count: Option<i64>,
    #[case] values: Vec<Option<i32>>,
    #[case] inverted: bool,
    #[case] expected: Option<bool>,
) {
    // GIVEN: a file with optional bounds and null-count statistics.
    let mut stats = HashMap::from([(column_name!("stats_parsed.numRecords"), Scalar::Long(10))]);
    if let Some(min) = min {
        stats.insert(
            column_name!("stats_parsed.minValues.x"),
            Scalar::Integer(min),
        );
    }
    if let Some(max) = max {
        stats.insert(
            column_name!("stats_parsed.maxValues.x"),
            Scalar::Integer(max),
        );
    }
    if let Some(count) = null_count {
        stats.insert(
            column_name!("stats_parsed.nullCount.x"),
            Scalar::Long(count),
        );
    }
    let evaluator = DefaultKernelPredicateEvaluator::from(stats);

    // WHEN: converting the membership test to the scan's SQL-WHERE skipping predicate.
    let pred = int_in_list("x", values, inverted);
    let skip = as_sql_data_skipping_predicate(&pred, &HashSet::new()).unwrap();

    // THEN: a false result proves that no row can satisfy the predicate; NULL keeps the file.
    assert_eq!(evaluator.eval(&skip), expected);
}

#[rstest]
#[case::empty_list(vec![], false)]
#[case::empty_list_not(vec![], true)]
#[case::null_only(vec![None], false)]
fn in_list_skipping_empty_and_null_only_are_conservative(
    #[case] values: Vec<Option<i32>>,
    #[case] inverted: bool,
) {
    // With no comparable element, the rewrite cannot validate the column's type, so it must
    // stay unsupported rather than prune.
    let pred = int_in_list("x", values, inverted);
    assert!(as_data_skipping_predicate(&pred).is_none());
}

#[rstest]
#[case::double_zero(vec![Scalar::Double(0.0)], false)]
#[case::double_negative_zero(vec![Scalar::Double(-0.0)], false)]
#[case::double_nan(vec![Scalar::Double(f64::NAN)], false)]
#[case::double_not_in(vec![Scalar::Double(1.0)], true)]
#[case::float_zero(vec![Scalar::Float(0.0)], false)]
#[case::float_nan(vec![Scalar::Float(f32::NAN)], false)]
#[case::float_not_in(vec![Scalar::Float(1.0)], true)]
#[case::double_zero_with_other(vec![Scalar::Double(1.0), Scalar::Double(0.0)], false)]
#[case::double_nan_with_other(vec![Scalar::Double(2.0), Scalar::Double(f64::NAN)], false)]
#[case::float_negative_zero_with_other(vec![Scalar::Float(1.0), Scalar::Float(-0.0)], false)]
fn in_list_floating_point_ambiguous_values_are_conservative(
    #[case] values: Vec<Scalar>,
    #[case] inverted: bool,
) {
    // Signed-zero comparisons and NaNs in bounds cannot safely decide these cases.
    let ty = values[0].data_type();
    let array = ArrayData::try_new(ArrayType::new(ty, false), values).unwrap();
    let pred = Pred::binary(BinaryPredicateOp::In, col!("x"), lit(Scalar::Array(array)));
    let pred = if inverted { Pred::not(pred) } else { pred };
    assert!(as_data_skipping_predicate(&pred).is_none());
}

#[rstest]
#[case::bounds_exclude_list(3.0, 4.0, FALSE)]
#[case::bounds_overlap_list(1.0, 4.0, TRUE)]
fn in_list_double_bounds_prune_and_keep(
    #[case] min: f64,
    #[case] max: f64,
    #[case] expected: Option<bool>,
) {
    // GIVEN: a Double column with no nulls and the given [min, max] bounds.
    let stats = HashMap::from([
        (column_name!("stats_parsed.numRecords"), Scalar::Long(10)),
        (column_name!("stats_parsed.nullCount.x"), Scalar::Long(0)),
        (
            column_name!("stats_parsed.minValues.x"),
            Scalar::Double(min),
        ),
        (
            column_name!("stats_parsed.maxValues.x"),
            Scalar::Double(max),
        ),
    ]);
    let evaluator = DefaultKernelPredicateEvaluator::from(stats);

    // WHEN: converting `x IN [1.0, 2.5]` to the scan's SQL-WHERE skipping predicate.
    let array = ArrayData::try_new(
        ArrayType::new(DataType::DOUBLE, false),
        [Scalar::Double(1.0), Scalar::Double(2.5)],
    )
    .unwrap();
    let pred = Pred::binary(BinaryPredicateOp::In, col!("x"), lit(Scalar::Array(array)));
    let skip = as_sql_data_skipping_predicate(&pred, &HashSet::new()).unwrap();

    // THEN: bounds that exclude every list element prune the file; overlapping bounds keep it.
    assert_eq!(evaluator.eval(&skip), expected);
}

#[rstest]
#[case::match_add(Some(1), true, false, TRUE)]
#[case::miss_add(Some(3), true, false, FALSE)]
#[case::null_add(None, true, false, FALSE)]
#[case::match_not_in(Some(1), true, true, FALSE)]
#[case::miss_not_in(Some(3), true, true, TRUE)]
#[case::null_not_in(None, true, true, FALSE)]
#[case::removed_miss(Some(3), false, false, TRUE)]
#[case::removed_null(None, false, false, TRUE)]
fn in_list_partition_and_remove_guard(
    #[case] value: Option<i32>,
    #[case] is_add: bool,
    #[case] inverted: bool,
    #[case] expected: Option<bool>,
) {
    // GIVEN: an Add or Remove row whose partition value is 1 (matches), 3 (misses), or NULL.
    let part = value.map_or(Scalar::Null(DataType::INTEGER), Scalar::Integer);
    let evaluator = DefaultKernelPredicateEvaluator::from(HashMap::from([
        (column_name!("partitionValues_parsed.part_col"), part),
        (column_name!("is_add"), Scalar::Boolean(is_add)),
    ]));
    let partitions = HashSet::from([column_name!("part_col")]);

    // WHEN: rewriting `part_col [NOT] IN [1, 2]` through the partition-aware SQL-WHERE path.
    let pred = int_in_list("part_col", vec![Some(1), Some(2)], inverted);
    let skip = as_sql_data_skipping_predicate(&pred, &partitions).unwrap();

    // THEN: an Add is pruned only when its value provably matches no list element, and a NULL
    // value satisfies neither IN nor NOT IN. A Remove always survives: the is_add guard ORs
    // `NOT is_add` in front of every partition comparison, so `removed_null` keeps the row
    // while the matching Add case `null_not_in` prunes it.
    assert_eq!(evaluator.eval(&skip), expected);
}

#[test]
fn test_eval_junction() {
    let test_cases = &[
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
    let filter = DefaultKernelPredicateEvaluator::from(UnimplementedColumnResolver);

    // Helper: evaluate a skipping predicate, treating None (can't create skipping predicate)
    // as NULL (unknown/can't skip) -- both mean "keep all files".
    let eval_skipping = |pred: &Pred| -> Option<bool> {
        let skipping_pred = as_data_skipping_predicate(pred)?;
        filter.eval(&skipping_pred)
    };

    for (inputs, expect_and, expect_or) in test_cases {
        let inputs: Vec<_> = inputs
            .iter()
            .map(|val| match val {
                Some(v) => Pred::literal(*v),
                None => Pred::NULL,
            })
            .collect();

        let pred = Pred::and_from(inputs.clone());
        expect_eq!(eval_skipping(&pred), *expect_and, "AND({inputs:?})");

        let pred = Pred::or_from(inputs.clone());
        expect_eq!(eval_skipping(&pred), *expect_or, "OR({inputs:?})");

        let pred = Pred::not(Pred::and_from(inputs.clone()));
        expect_eq!(
            eval_skipping(&pred),
            expect_and.map(|val| !val),
            "NOT AND({inputs:?})"
        );

        let pred = Pred::not(Pred::or_from(inputs.clone()));
        expect_eq!(
            eval_skipping(&pred),
            expect_or.map(|val| !val),
            "NOT OR({inputs:?})"
        );
    }
}

// DISTINCT is actually quite complex internally. It indirectly exercises IS [NOT] NULL and
// AND/OR. A different test validates min/max comparisons, so here we're mostly worried about NULL
// vs. non-NULL literals and nullcount/rowcount stats.
#[test]
fn test_eval_distinct() {
    let five = &Scalar::from(5);
    let ten = &Scalar::from(10);
    let fifteen = &Scalar::from(15);
    let null = &Scalar::Null(DataType::INTEGER);

    let predicates = [
        Pred::from_expr(expr!(distinct(col("x"), lit(ten.clone())))),
        Pred::from_expr(expr!(not(distinct(col("x"), lit(ten.clone()))))),
        Pred::from_expr(expr!(distinct(col("x"), lit(null.clone())))),
        Pred::from_expr(expr!(not(distinct(col("x"), lit(null.clone()))))),
    ];

    let do_test = |min: &Scalar, max: &Scalar, nullcount: i64, expected: &[Option<bool>]| {
        let resolver = HashMap::from_iter([
            (column_name!("stats_parsed.numRecords"), Scalar::from(2i64)),
            (
                column_name!("stats_parsed.nullCount.x"),
                Scalar::from(nullcount),
            ),
            (column_name!("stats_parsed.minValues.x"), min.clone()),
            (column_name!("stats_parsed.maxValues.x"), max.clone()),
        ]);
        let filter = DefaultKernelPredicateEvaluator::from(resolver);
        for (pred, expect) in predicates.iter().zip(expected) {
            let skipping_pred = as_data_skipping_predicate(pred).unwrap();
            expect_eq!(
                filter.eval(&skipping_pred),
                *expect,
                "{pred:#?} became {skipping_pred:#?} ({min}..{max}, {nullcount} nulls)"
            );
        }
    };

    // min = max = value, no nulls
    do_test(ten, ten, 0, &[FALSE, TRUE, TRUE, FALSE]);

    // min = max = value, some nulls
    do_test(ten, ten, 1, &[TRUE, TRUE, TRUE, TRUE]);

    // min = max = value, all nulls
    do_test(ten, ten, 2, &[TRUE, FALSE, FALSE, TRUE]);

    // value < min = max, no nulls
    do_test(fifteen, fifteen, 0, &[TRUE, FALSE, TRUE, FALSE]);

    // value < min = max, some nulls
    do_test(fifteen, fifteen, 1, &[TRUE, FALSE, TRUE, TRUE]);

    // value < min = max, all nulls
    do_test(fifteen, fifteen, 2, &[TRUE, FALSE, FALSE, TRUE]);

    // min < value < max, no nulls
    do_test(five, fifteen, 0, &[TRUE, TRUE, TRUE, FALSE]);

    // min < value < max, some nulls
    do_test(five, fifteen, 1, &[TRUE, TRUE, TRUE, TRUE]);

    // min < value < max, all nulls
    do_test(five, fifteen, 2, &[TRUE, FALSE, FALSE, TRUE]);
}

#[test]
fn test_sql_where() {
    const VAL: Scalar = Scalar::Integer(10);
    const ROWCOUNT: i64 = 2;
    const ALL_NULL: i64 = ROWCOUNT;
    const SOME_NULL: i64 = 1;
    const NO_NULL: i64 = 0;
    let do_test =
        |nulls: i64, pred: &Pred, missing: bool, expect: Option<bool>, expect_sql: Option<bool>| {
            assert!((0..=ROWCOUNT).contains(&nulls));
            let (min, max) = if nulls < ROWCOUNT {
                (Scalar::Integer(5), Scalar::Integer(15))
            } else {
                (
                    Scalar::Null(DataType::INTEGER),
                    Scalar::Null(DataType::INTEGER),
                )
            };
            let resolver = if missing {
                HashMap::new()
            } else {
                HashMap::from_iter([
                    (
                        column_name!("stats_parsed.numRecords"),
                        Scalar::from(ROWCOUNT),
                    ),
                    (
                        column_name!("stats_parsed.nullCount.x"),
                        Scalar::from(nulls),
                    ),
                    (column_name!("stats_parsed.minValues.x"), min.clone()),
                    (column_name!("stats_parsed.maxValues.x"), max.clone()),
                ])
            };
            let filter = DefaultKernelPredicateEvaluator::from(resolver);
            let skipping_pred = as_data_skipping_predicate(pred).unwrap();
            expect_eq!(
                filter.eval(&skipping_pred),
                expect,
                "{pred:#?} became {skipping_pred:#?} ({min}..{max}, {nulls} nulls)"
            );
            let skipping_sql_pred =
                as_sql_data_skipping_predicate(pred, &Default::default()).unwrap();
            expect_eq!(
                filter.eval(&skipping_sql_pred),
                expect_sql,
                "{pred:#?} became {skipping_sql_pred:#?} ({min}..{max}, {nulls} nulls)"
            );
        };

    // Sanity tests -- only all-null columns should behave differently between normal and SQL WHERE.
    const MISSING: bool = true;
    const PRESENT: bool = false;
    let pred = &Pred::from_expr(expr!(true < false));
    do_test(ALL_NULL, pred, MISSING, Some(false), Some(false));

    let pred = &Pred::from_expr(expr!(is_not_null(col("x"))));
    do_test(ALL_NULL, pred, PRESENT, Some(false), Some(false));
    do_test(ALL_NULL, pred, MISSING, None, None);

    // SQL WHERE allows a present-but-all-null column to be pruned, but not a missing column.
    let pred = &Pred::from_expr(expr!(col("x") < lit(VAL)));
    do_test(NO_NULL, pred, PRESENT, Some(true), Some(true));
    do_test(SOME_NULL, pred, PRESENT, Some(true), Some(true));
    do_test(ALL_NULL, pred, PRESENT, None, Some(false));
    do_test(ALL_NULL, pred, MISSING, None, None);

    // Comparison inside AND works
    let pred = &Pred::from_expr(expr!(and(true, lit(VAL) < col("x"))));
    do_test(ALL_NULL, pred, PRESENT, None, Some(false));
    do_test(ALL_NULL, pred, MISSING, None, None);

    // NULL literal is treated as unknown (not false) under eval_sql_where, so it does not
    // force static skipping on its own. With present-but-all-null stats, the comparison arm
    // still evaluates to false (null-safe check fails), so AND(unknown, false) = false.
    // With missing stats, both arms are unknown, so AND(unknown, unknown) = unknown.
    let pred = &Pred::from_expr(expr!(and(null(BOOLEAN), col("x") < lit(VAL))));
    do_test(ALL_NULL, pred, PRESENT, None, Some(false));
    do_test(ALL_NULL, pred, MISSING, None, None);

    // Comparison inside AND inside AND works
    let pred = &Pred::from_expr(expr!(and(true, and(true, col("x") < lit(VAL)))));
    do_test(ALL_NULL, pred, PRESENT, None, Some(false));
    do_test(ALL_NULL, pred, MISSING, None, None);

    // Comparison inside OR works
    let pred = &Pred::from_expr(expr!(or(false, col("x") < lit(VAL))));
    do_test(ALL_NULL, pred, PRESENT, None, Some(false));
    do_test(ALL_NULL, pred, MISSING, None, None);

    // Comparison inside AND inside OR works
    let pred = &Pred::from_expr(expr!(or(false, and(true, col("x") < lit(VAL)))));
    do_test(ALL_NULL, pred, PRESENT, None, Some(false));
    do_test(ALL_NULL, pred, MISSING, None, None);
}

/// Validates that the production data-skipping path (the `eval_sql_where` rewrite used by
/// `DataSkippingFilter::new`) prunes a present-but-all-null file for every null-intolerant
/// comparison operator. The bare `eval` rewrite (test-only callers) lacks the not-all-null
/// guard and keeps the file. Each operator's predicate evaluates over stats for a file with
/// `nullCount == numRecords` (all-null) and null min/max -- the `<col> IS NOT NULL` guard that
/// `eval_sql_where` prepends rewrites to `nullCount != numRecords`, which is FALSE here and
/// forces the comparison to skip.
#[rstest]
#[case::eq(Pred::from_expr(expr!(col("x") == 10)))]
#[case::ne(Pred::from_expr(expr!(col("x") != 10)))]
#[case::lt(Pred::from_expr(expr!(col("x") < 10)))]
#[case::gt(Pred::from_expr(expr!(col("x") > 10)))]
#[case::le(Pred::from_expr(expr!(col("x") <= 10)))]
#[case::ge(Pred::from_expr(expr!(col("x") >= 10)))]
fn test_all_null_pruning_all_comparison_ops(#[case] pred: Pred) {
    // All-null file: nullCount == numRecords, and min/max are NULL.
    let resolver = HashMap::from_iter([
        (column_name!("stats_parsed.numRecords"), Scalar::from(2i64)),
        (column_name!("stats_parsed.nullCount.x"), Scalar::from(2i64)),
        (
            column_name!("stats_parsed.minValues.x"),
            Scalar::Null(DataType::INTEGER),
        ),
        (
            column_name!("stats_parsed.maxValues.x"),
            Scalar::Null(DataType::INTEGER),
        ),
    ]);
    let filter = DefaultKernelPredicateEvaluator::from(resolver);
    let stats_columns: HashSet<ColumnName> = [column_name!("x")].into_iter().collect();

    // Production path (eval_sql_where): the IS NOT NULL guard prunes the all-null file.
    let sql_pred = as_sql_data_skipping_predicate_with_stats_columns(
        &pred,
        &Default::default(),
        &stats_columns,
    )
    .unwrap();
    expect_eq!(
        filter.eval(&sql_pred),
        FALSE,
        "{pred:#?} became {sql_pred:#?} (production eval_sql_where -> skip)"
    );

    // Bare path (eval, test-only): no not-all-null guard, so the file is kept.
    let bare_pred = as_data_skipping_predicate(&pred).unwrap();
    expect_eq!(
        filter.eval(&bare_pred),
        NULL,
        "{pred:#?} became {bare_pred:#?} (bare eval -> keep)"
    );
}

#[rstest]
#[case::all_null_maps(lit("a"), Some(2), FALSE)]
#[case::some_null_maps(lit("a"), Some(1), NULL)]
#[case::missing_null_count(lit("a"), None, NULL)]
#[case::null_key(null_lit(DataType::STRING), Some(0), FALSE)]
fn test_map_has_key_pruning_by_null_count(
    #[case] key: Expr,
    #[case] null_count: Option<i64>,
    #[case] expected: Option<bool>,
    #[values(false, true)] inverted: bool,
) {
    let mut resolver =
        HashMap::from_iter([(column_name!("stats_parsed.numRecords"), Scalar::from(2i64))]);
    if let Some(null_count) = null_count {
        resolver.insert(
            column_name!("stats_parsed.nullCount.m"),
            Scalar::from(null_count),
        );
    }
    let filter = DefaultKernelPredicateEvaluator::from(resolver);
    let stats_columns = stats_cols(&["m"]);
    let pred = Pred::map_has_key(col!("m"), key);
    let pred = if inverted { Pred::not(pred) } else { pred };

    let sql_pred = as_sql_data_skipping_predicate_with_stats_columns(
        &pred,
        &Default::default(),
        &stats_columns,
    )
    .unwrap();
    let result = filter.eval(&sql_pred);
    assert_eq!(result, expected, "{sql_pred}");
}

#[test]
fn test_timestamp_stats_enabled() {
    let empty = HashSet::new();
    let stats_columns: HashSet<ColumnName> = [column_name!("timestamp_col")].into_iter().collect();
    let creator = DataSkippingPredicateCreator::new(&empty, &stats_columns);
    let col = &column_name!("timestamp_col");

    assert!(
        creator.get_min_stat(col, &DataType::TIMESTAMP).is_some(),
        "get_min_stat should return Some for timestamp minValues"
    );
    assert!(
        creator.get_max_stat(col, &DataType::TIMESTAMP).is_some(),
        "get_max_stat should return Some for timestamp maxValues"
    );
    assert!(
        creator
            .get_min_stat(col, &DataType::TIMESTAMP_NTZ)
            .is_some(),
        "get_min_stat should return Some for timestamp_ntz minValues"
    );
    assert!(
        creator
            .get_max_stat(col, &DataType::TIMESTAMP_NTZ)
            .is_some(),
        "get_max_stat should return Some for timestamp_ntz maxValues"
    );
}

#[test]
fn test_adjust_scalar_for_max_stat_truncation() {
    // Timestamp: subtracts 999us
    assert_eq!(
        adjust_scalar_for_max_stat_truncation(&Scalar::Timestamp(1_000_000)),
        Scalar::Timestamp(999_001)
    );
    // TimestampNtz: subtracts 999us
    assert_eq!(
        adjust_scalar_for_max_stat_truncation(&Scalar::TimestampNtz(1_000_000)),
        Scalar::TimestampNtz(999_001)
    );
    // Non-timestamp: unchanged
    assert_eq!(
        adjust_scalar_for_max_stat_truncation(&Scalar::from(42i64)),
        Scalar::from(42i64)
    );
    // Saturating at i64::MIN
    assert_eq!(
        adjust_scalar_for_max_stat_truncation(&Scalar::Timestamp(i64::MIN)),
        Scalar::Timestamp(i64::MIN)
    );
    // Near-zero: goes negative
    assert_eq!(
        adjust_scalar_for_max_stat_truncation(&Scalar::Timestamp(500)),
        Scalar::Timestamp(-499)
    );
}

// Verifies the guarded checkpoint skipping predicate:
// - Prunes when stats are present and below threshold
// - Keeps when stats are present and above threshold
// - Conservatively keeps when stats are null (IS NULL guard fires)
#[rstest]
#[case::stats_below_threshold(Scalar::from(50), FALSE, "max=50, col>100 should skip")]
#[case::stats_above_threshold(Scalar::from(150), TRUE, "max=150, col>100 should keep")]
#[case::stats_null(
    Scalar::Null(DataType::INTEGER),
    TRUE,
    "null max should keep (IS NULL guard)"
)]
fn test_checkpoint_skipping_semantic(
    #[case] max_val: Scalar,
    #[case] expected: Option<bool>,
    #[case] description: &str,
) {
    let pred = Pred::from_expr(expr!(col("x") > 100));
    let stats = all_referenced_columns(&pred);
    let skipping_pred =
        as_checkpoint_skipping_predicate(&pred, &HashSet::new(), &HashSet::new(), &stats).unwrap();
    let resolver = HashMap::from_iter([(column_name!("stats_parsed.maxValues.x"), max_val)]);
    let filter = DefaultKernelPredicateEvaluator::from(resolver);
    expect_eq!(filter.eval(&skipping_pred), expected, "{description}");
}

// These values model the partition footer aggregate for `part_col = "B"`. A Remove-only group has
// no min/max and is kept as unknown. When a non-matching Add with value "A" shares a group with a
// Remove, parquet ignores the Remove's null and reports "A", allowing the whole group to be pruned.
#[rstest]
#[case::remove_only(Scalar::Null(DataType::STRING), NULL)]
#[case::remove_with_non_matching_add(Scalar::from("A"), FALSE)]
fn test_checkpoint_skipping_partition_comparison_with_remove(
    #[case] footer_value: Scalar,
    #[case] expected: Option<bool>,
) {
    let partition_columns = HashSet::from([column_name!("part_col")]);
    let pred = Pred::from_expr(expr!(col("part_col") == "B"));
    let skipping_pred = as_checkpoint_skipping_predicate(
        &pred,
        &partition_columns,
        &HashSet::new(),
        &HashSet::new(),
    )
    .unwrap();
    let resolver = HashMap::from_iter([(
        column_name!("partitionValues_parsed.part_col"),
        footer_value,
    )]);
    let filter = DefaultKernelPredicateEvaluator::from(resolver);
    expect_eq!(filter.eval(&skipping_pred), expected, "{pred:?}");
}

#[rstest]
#[case::eq_lit_above(Pred::from_expr(expr!(col("part_col") == "m")), "b", FALSE)]
#[case::eq_hit(Pred::from_expr(expr!(col("part_col") == "b")), "b", TRUE)]
#[case::eq_lit_below(Pred::from_expr(expr!(col("part_col") == "a")), "b", FALSE)]
#[case::neq_miss(Pred::from_expr(expr!(col("part_col") != "b")), "b", FALSE)]
#[case::neq_hit(Pred::from_expr(expr!(col("part_col") != "m")), "b", TRUE)]
#[case::lt_miss(Pred::from_expr(expr!(col("part_col") < "a")), "b", FALSE)]
#[case::lt_hit(Pred::from_expr(expr!(col("part_col") < "c")), "b", TRUE)]
#[case::le_boundary(Pred::from_expr(expr!(col("part_col") <= "b")), "b", TRUE)]
#[case::gt_miss(Pred::from_expr(expr!(col("part_col") > "z")), "b", FALSE)]
#[case::gt_hit(Pred::from_expr(expr!(col("part_col") > "a")), "b", TRUE)]
#[case::ge_boundary(Pred::from_expr(expr!(col("part_col") >= "b")), "b", TRUE)]
fn test_checkpoint_skipping_partition_range_ops(
    #[case] pred: Pred,
    #[case] value: &str,
    #[case] expected: Option<bool>,
) {
    let partition_columns = HashSet::from([column_name!("part_col")]);
    let stats = HashSet::new();
    let skipping_pred =
        as_checkpoint_skipping_predicate(&pred, &partition_columns, &HashSet::new(), &stats)
            .unwrap();
    let resolver = DefaultKernelPredicateEvaluator::from(HashMap::from_iter([(
        column_name!("partitionValues_parsed.part_col"),
        Scalar::from(value),
    )]));
    expect_eq!(
        resolver.eval(&skipping_pred),
        expected,
        "value={value} {pred:?}"
    );
}

#[rstest]
#[case::float(Scalar::Float(1.0))]
#[case::double(Scalar::Double(1.0))]
#[case::integer_literal(Scalar::from(1))]
fn test_checkpoint_skipping_floating_partition_comparison_is_disabled(#[case] value: Scalar) {
    let partition_columns = HashSet::from([column_name!("part_col")]);
    let pred = Pred::from_expr(expr!(col("part_col") != lit(value.clone())));
    let skipping_pred = as_checkpoint_skipping_predicate(
        &pred,
        &partition_columns,
        &partition_columns,
        &HashSet::new(),
    )
    .unwrap();
    let resolver = DefaultKernelPredicateEvaluator::from(HashMap::from_iter([(
        column_name!("partitionValues_parsed.part_col"),
        value,
    )]));

    expect_eq!(
        resolver.eval(&skipping_pred),
        NULL,
        "parquet footer min/max exclude NaN partition values"
    );
}

// Partition IN rewrites to exact per-Add partition values, like equality: a row group whose
// partition value cannot be any list element is pruned, while unknown values stay unknown.
#[rstest]
#[case::matches_first(Scalar::Integer(1), TRUE)]
#[case::matches_second(Scalar::Integer(2), TRUE)]
#[case::misses_both(Scalar::Integer(3), FALSE)]
#[case::null_value(Scalar::Null(DataType::INTEGER), NULL)]
fn checkpoint_in_list_partition_column(#[case] value: Scalar, #[case] expected: Option<bool>) {
    // GIVEN: a table partitioned by an integer `part_col`.
    let partition_columns = HashSet::from([column_name!("part_col")]);
    let pred = int_in_list("part_col", vec![Some(1), Some(2)], false);

    // WHEN: converting the IN predicate to the checkpoint skipping predicate.
    let skipping_pred = as_checkpoint_skipping_predicate(
        &pred,
        &partition_columns,
        &HashSet::new(),
        &HashSet::new(),
    )
    .unwrap();
    let resolver = DefaultKernelPredicateEvaluator::from(HashMap::from_iter([(
        column_name!("partitionValues_parsed.part_col"),
        value,
    )]));

    // THEN: only a partition value matching a list element keeps the row group. A NULL value
    // matches no element, but the comparison itself is unknown, so the row group is kept.
    assert_eq!(resolver.eval(&skipping_pred), expected);
}

// Data-column IN rewrites to per-element stat comparisons guarded by IS NULL, so a row group
// is pruned only when its [min, max] bounds exclude every list element.
#[rstest]
#[case::stats_exclude_list(Some(Scalar::Integer(1)), Some(Scalar::Integer(2)), FALSE)]
#[case::stats_overlap_list(Some(Scalar::Integer(4)), Some(Scalar::Integer(6)), TRUE)]
#[case::missing_stats(None, None, NULL)]
fn checkpoint_in_list_data_column(
    #[case] min: Option<Scalar>,
    #[case] max: Option<Scalar>,
    #[case] expected: Option<bool>,
) {
    // GIVEN: a data column `x` with optional [min, max] stats.
    let pred = int_in_list("x", vec![Some(3), Some(5)], false);
    let stats_columns = all_referenced_columns(&pred);

    // WHEN: converting the IN predicate to the checkpoint skipping predicate.
    let skipping_pred =
        as_checkpoint_skipping_predicate(&pred, &HashSet::new(), &HashSet::new(), &stats_columns)
            .unwrap();
    let mut stats = HashMap::new();
    if let Some(min) = min {
        stats.insert(column_name!("stats_parsed.minValues.x"), min);
    }
    if let Some(max) = max {
        stats.insert(column_name!("stats_parsed.maxValues.x"), max);
    }
    let resolver = DefaultKernelPredicateEvaluator::from(stats);

    // THEN: bounds excluding every element prune the row group; missing or overlapping bounds
    // keep it.
    assert_eq!(resolver.eval(&skipping_pred), expected);
}

// Floating partition columns cannot use footer bounds (they may omit NaNs), so every IN leg
// folds to unknown and the rewrite keeps every row group.
#[test]
fn checkpoint_in_list_floating_partition_is_conservative() {
    // GIVEN: a DOUBLE partition column flagged as floating, and `part_col IN [1.0, 2.0]`.
    let partition_columns = HashSet::from([column_name!("part_col")]);
    let array = ArrayData::try_new(
        ArrayType::new(DataType::DOUBLE, false),
        [Scalar::Double(1.0), Scalar::Double(2.0)],
    )
    .unwrap();
    let pred = Pred::binary(
        BinaryPredicateOp::In,
        col!("part_col"),
        lit(Scalar::Array(array)),
    );

    // WHEN: converting the IN predicate to the checkpoint skipping predicate.
    let skipping_pred = as_checkpoint_skipping_predicate(
        &pred,
        &partition_columns,
        &partition_columns,
        &HashSet::new(),
    )
    .unwrap();

    // THEN: no stat can decide membership, so each element's comparison degrades to unknown.
    assert_eq!(skipping_pred.to_string(), "OR(null, null)");
    let resolver = DefaultKernelPredicateEvaluator::from(HashMap::from_iter([(
        column_name!("partitionValues_parsed.part_col"),
        Scalar::Double(1.0),
    )]));
    assert_eq!(resolver.eval(&skipping_pred), NULL);
}

#[test]
fn test_checkpoint_skipping_floating_partition_cast_rewrites_exact_value() {
    let partition_columns = HashSet::from([column_name!("part_col")]);
    let pred = Pred::eq(Expr::cast(col!("part_col"), DataType::INTEGER), lit(42));

    let skipping_pred = as_checkpoint_skipping_predicate(
        &pred,
        &partition_columns,
        &partition_columns,
        &HashSet::new(),
    );

    assert_eq!(
        skipping_pred.map(|pred| pred.to_string()).as_deref(),
        Some("CAST(Column(partitionValues_parsed.part_col) AS integer) = 42")
    );
}

#[rstest]
#[case::range(
    {
        let cast = Expr::cast(col!("part_col"), DataType::DATE);
        Pred::and(
            Pred::ge(cast.clone(), Scalar::Date(20_641)),
            Pred::lt(cast, Scalar::Date(20_644)),
        )
    },
    Some(concat!(
        "AND(NOT(CAST(Column(partitionValues_parsed.part_col) AS date) < 20641), ",
        "CAST(Column(partitionValues_parsed.part_col) AS date) < 20644)"
    )),
)]
#[case::equality(
    Pred::eq(
        Expr::cast(col!("part_col"), DataType::DATE),
        Scalar::Date(20_641),
    ),
    Some("CAST(Column(partitionValues_parsed.part_col) AS date) = 20641"),
)]
#[case::inverted_less(
    Pred::ge(
        Expr::cast(col!("part_col"), DataType::DATE),
        Scalar::Date(20_641),
    ),
    Some("NOT(CAST(Column(partitionValues_parsed.part_col) AS date) < 20641)"),
)]
#[case::inverted_greater(
    Pred::le(
        Expr::cast(col!("part_col"), DataType::DATE),
        Scalar::Date(20_641),
    ),
    Some("NOT(CAST(Column(partitionValues_parsed.part_col) AS date) > 20641)"),
)]
#[case::inverted_equality(
    Pred::ne(
        Expr::cast(col!("part_col"), DataType::DATE),
        Scalar::Date(20_641),
    ),
    Some("NOT(CAST(Column(partitionValues_parsed.part_col) AS date) = 20641)"),
)]
#[case::literal_on_left(
    Pred::lt(
        Scalar::Date(20_641),
        Expr::cast(col!("part_col"), DataType::DATE),
    ),
    Some("CAST(Column(partitionValues_parsed.part_col) AS date) > 20641"),
)]
#[case::distinct(
    Pred::binary(
        BinaryPredicateOp::Distinct,
        Expr::cast(col!("part_col"), DataType::DATE),
        Scalar::Date(20_641),
    ),
    None,
)]
#[case::in_list(
    Pred::binary(
        BinaryPredicateOp::In,
        Expr::cast(col!("part_col"), DataType::DATE),
        Scalar::Date(20_641),
    ),
    None,
)]
#[case::strict_cast(
    Pred::eq(Expr::cast_strict(col!("part_col"), DataType::DATE), Scalar::Date(20_641)),
    None,
)]
#[case::strict_cast_literal_on_left(
    Pred::lt(Scalar::Date(20_641), Expr::cast_strict(col!("part_col"), DataType::DATE)),
    None,
)]
#[case::map_has_key(
    Pred::map_has_key(
        Expr::cast(col!("part_col"), DataType::DATE),
        Scalar::Date(20_641),
    ),
    None,
)]
fn test_checkpoint_skipping_partition_date_cast_comparisons(
    #[case] pred: Pred,
    #[case] expected: Option<&str>,
) {
    let partition_columns = test_partition_columns();
    let actual = as_checkpoint_skipping_predicate(
        &pred,
        &partition_columns,
        &HashSet::new(),
        &HashSet::new(),
    )
    .map(|pred| pred.to_string());

    assert_eq!(actual.as_deref(), expected);
}

fn partition_date_cast() -> Expr {
    Expr::cast(col!("part_col"), DataType::DATE)
}

#[rstest]
#[case::eq_match(
    Pred::eq(partition_date_cast(), Scalar::Date(20_641)),
    "2026-07-07",
    TRUE
)]
#[case::eq_nomatch(
    Pred::eq(partition_date_cast(), Scalar::Date(20_641)),
    "2026-07-08",
    FALSE
)]
#[case::lt_true(
    Pred::lt(partition_date_cast(), Scalar::Date(20_641)),
    "2026-07-06",
    TRUE
)]
#[case::lt_false(
    Pred::lt(partition_date_cast(), Scalar::Date(20_641)),
    "2026-07-07",
    FALSE
)]
#[case::gt_true(
    Pred::gt(partition_date_cast(), Scalar::Date(20_641)),
    "2026-07-08",
    TRUE
)]
#[case::gt_false(
    Pred::gt(partition_date_cast(), Scalar::Date(20_641)),
    "2026-07-07",
    FALSE
)]
#[case::ge_boundary(
    Pred::ge(partition_date_cast(), Scalar::Date(20_641)),
    "2026-07-07",
    TRUE
)]
#[case::le_boundary(
    Pred::le(partition_date_cast(), Scalar::Date(20_641)),
    "2026-07-07",
    TRUE
)]
#[case::ne_match(
    Pred::ne(partition_date_cast(), Scalar::Date(20_641)),
    "2026-07-07",
    FALSE
)]
#[case::ne_nomatch(
    Pred::ne(partition_date_cast(), Scalar::Date(20_641)),
    "2026-07-08",
    TRUE
)]
fn test_checkpoint_partition_cast_eval_discriminates_per_operator(
    #[case] pred: Pred,
    #[case] partition_value: &str,
    #[case] expected: Option<bool>,
) {
    let skipping_pred = as_checkpoint_skipping_predicate(
        &pred,
        &test_partition_columns(),
        &HashSet::new(),
        &HashSet::new(),
    )
    .unwrap();
    let resolver = DefaultKernelPredicateEvaluator::from(HashMap::from_iter([(
        column_name!("partitionValues_parsed.part_col"),
        Scalar::from(partition_value),
    )]));

    expect_eq!(
        resolver.eval(&skipping_pred),
        expected,
        "{pred:#?} @ {partition_value}"
    );
}

#[test]
fn test_partition_date_cast_is_checkpoint_only() {
    let partition_columns = test_partition_columns();
    let partition_cast = Pred::eq(
        Expr::cast(col!("part_col"), DataType::DATE),
        Scalar::Date(20_641),
    );
    let data_cast = Pred::eq(
        Expr::cast(col!("data_col"), DataType::DATE),
        Scalar::Date(20_641),
    );

    assert!(
        as_checkpoint_skipping_predicate(
            &data_cast,
            &partition_columns,
            &HashSet::new(),
            &HashSet::from([column_name!("data_col")]),
        )
        .is_none(),
        "checkpoint CAST pushdown requires an exact partition value"
    );
    assert!(
        as_data_skipping_predicate_with_partitions(&partition_cast, &partition_columns).is_none(),
        "in-memory data skipping must not evaluate partition casts"
    );
}

#[rstest]
#[case::null_value(Scalar::Null(DataType::STRING))]
#[case::invalid_value(Scalar::from("not-a-date"))]
fn test_checkpoint_partition_cast_reference_eval_is_conservative(#[case] partition_value: Scalar) {
    let partition_columns = test_partition_columns();
    let pred = Pred::eq(
        Expr::cast(col!("part_col"), DataType::DATE),
        Scalar::Date(20_641),
    );
    let skipping_pred = as_checkpoint_skipping_predicate(
        &pred,
        &partition_columns,
        &HashSet::new(),
        &HashSet::new(),
    )
    .unwrap();
    let resolver = DefaultKernelPredicateEvaluator::from(HashMap::from_iter([(
        column_name!("partitionValues_parsed.part_col"),
        partition_value,
    )]));

    expect_eq!(
        resolver.eval(&skipping_pred),
        NULL,
        "null and invalid partition values must evaluate to NULL"
    );
}

#[test]
fn partition_cast_preserves_supported_in_memory_conjunct() {
    let partition_columns = test_partition_columns();
    let pred = Pred::and(
        Pred::ge(
            Expr::cast(col!("part_col"), DataType::DATE),
            Scalar::Date(20_641),
        ),
        Pred::from_expr(expr!(col("data_col") > 100)),
    );

    let skipping_pred =
        as_data_skipping_predicate_with_partitions(&pred, &partition_columns).unwrap();

    assert_eq!(
        skipping_pred.to_string(),
        "AND(null, Column(stats_parsed.maxValues.data_col) > 100)"
    );

    let checkpoint_pred = as_checkpoint_skipping_predicate(
        &pred,
        &partition_columns,
        &HashSet::new(),
        &HashSet::from([column_name!("data_col")]),
    )
    .unwrap()
    .to_string();
    assert!(
        checkpoint_pred.contains("CAST(Column(partitionValues_parsed.part_col) AS date)"),
        "{checkpoint_pred}"
    );
    assert!(
        checkpoint_pred.contains("stats_parsed.maxValues.data_col"),
        "{checkpoint_pred}"
    );
}

// Partition null predicates read `partitionValues_parsed.part_col` directly. FALSE is the pruning
// verdict; TRUE keeps the row group.
#[rstest]
#[case::is_null_null(false, Scalar::Null(DataType::STRING), TRUE)]
#[case::is_null_value(false, Scalar::from("x"), FALSE)]
#[case::is_not_null_null(true, Scalar::Null(DataType::STRING), FALSE)]
#[case::is_not_null_value(true, Scalar::from("x"), TRUE)]
fn test_checkpoint_skipping_partition_null_predicates(
    #[case] is_not_null: bool,
    #[case] value: Scalar,
    #[case] expected: Option<bool>,
) {
    let partition_columns = HashSet::from([column_name!("part_col")]);
    let pred = if is_not_null {
        Pred::from_expr(expr!(is_not_null(col("part_col"))))
    } else {
        Pred::from_expr(expr!(is_null(col("part_col"))))
    };
    let skipping_pred = as_checkpoint_skipping_predicate(
        &pred,
        &partition_columns,
        &HashSet::new(),
        &HashSet::new(),
    )
    .unwrap();
    let resolver = DefaultKernelPredicateEvaluator::from(HashMap::from_iter([(
        column_name!("partitionValues_parsed.part_col"),
        value,
    )]));
    expect_eq!(resolver.eval(&skipping_pred), expected, "{pred:?}");
}

// When a checkpoint omits `partitionValues_parsed` (for example, structured checkpoint stats are
// disabled), every referenced stat is unavailable, so the predicate remains unknown and keeps the
// row group. Simulated with a resolver that has no columns.
#[test]
fn test_checkpoint_skipping_partition_missing_stats_keeps_all() {
    let partition_columns = HashSet::from([column_name!("part_col")]);
    let stats = HashSet::new();
    for pred in [
        Pred::from_expr(expr!(col("part_col") == "B")),
        Pred::from_expr(expr!(col("part_col") < "B")),
        Pred::eq(
            Expr::cast(col!("part_col"), DataType::DATE),
            Scalar::Date(20_641),
        ),
        Pred::from_expr(expr!(is_null(col("part_col")))),
        Pred::from_expr(expr!(is_not_null(col("part_col")))),
    ] {
        let skipping_pred =
            as_checkpoint_skipping_predicate(&pred, &partition_columns, &HashSet::new(), &stats)
                .unwrap();
        let filter = DefaultKernelPredicateEvaluator::from(EmptyColumnResolver);
        expect_eq!(
            filter.eval(&skipping_pred),
            NULL,
            "missing partition stats must never prune: {pred:?}"
        );
    }
}

#[rstest]
#[case::and_partition_prunes(true, "z", 500, FALSE)]
#[case::and_data_prunes(true, "b", 40, FALSE)]
#[case::and_both_keep(true, "b", 500, TRUE)]
#[case::or_both_miss(false, "z", 40, FALSE)]
#[case::or_partition_keeps(false, "b", 40, TRUE)]
#[case::or_data_keeps(false, "z", 500, TRUE)]
fn test_checkpoint_skipping_mixed_partition_and_data(
    #[case] is_and: bool,
    #[case] part_val: &str,
    #[case] data_max: i64,
    #[case] expected: Option<bool>,
) {
    let partition_columns = HashSet::from([column_name!("part_col")]);
    let stats: HashSet<ColumnName> = [column_name!("data_col")].into_iter().collect();
    let part = Pred::from_expr(expr!(col("part_col") == "b"));
    let data = Pred::from_expr(expr!(col("data_col") > 100i64));
    let pred = if is_and {
        Pred::and(part, data)
    } else {
        Pred::or(part, data)
    };
    let skipping_pred =
        as_checkpoint_skipping_predicate(&pred, &partition_columns, &HashSet::new(), &stats)
            .unwrap();
    let resolver = DefaultKernelPredicateEvaluator::from(HashMap::from_iter([
        (
            column_name!("partitionValues_parsed.part_col"),
            Scalar::from(part_val),
        ),
        (
            column_name!("stats_parsed.maxValues.data_col"),
            Scalar::from(data_max),
        ),
    ]));
    expect_eq!(resolver.eval(&skipping_pred), expected, "{pred:?}");
}

#[test]
fn test_checkpoint_skipping_partition_timestamp_no_truncation_adjustment() {
    let partition_columns = HashSet::from([column_name!("part_ts")]);
    let stats = HashSet::new();
    let pred = Pred::from_expr(expr!(col("part_ts") > lit(Scalar::Timestamp(1_000_000))));
    let skipping_pred =
        as_checkpoint_skipping_predicate(&pred, &partition_columns, &HashSet::new(), &stats)
            .unwrap();
    assert_eq!(
        skipping_pred.to_string(),
        "Column(partitionValues_parsed.part_ts) > 1000000",
        "partition timestamp must not get the 999us data-column truncation adjustment"
    );
}

#[test]
fn test_checkpoint_skipping_null_guard_vs_regular() {
    let pred = Pred::from_expr(expr!(col("x") > 100));
    let resolver = HashMap::from_iter([(
        column_name!("stats_parsed.maxValues.x"),
        Scalar::Null(DataType::INTEGER),
    )]);
    let filter = DefaultKernelPredicateEvaluator::from(resolver);

    let stats = all_referenced_columns(&pred);
    let guarded =
        as_checkpoint_skipping_predicate(&pred, &HashSet::new(), &HashSet::new(), &stats).unwrap();
    expect_eq!(
        filter.eval(&guarded),
        TRUE,
        "guarded pred with null stats -> TRUE (keep)"
    );

    let regular = as_data_skipping_predicate(&pred).unwrap();
    expect_eq!(
        filter.eval(&regular),
        NULL,
        "regular pred with null stats -> NULL (unknown)"
    );
}

// Verifies that a conjunction can still prune when one column has null stats but the other
// column's stats are sufficient. For `col_a > 100 AND col_b < 50`, the guarded predicate is:
//
//   AND(
//     OR(stats_parsed.maxValues.col_a IS NULL, stats_parsed.maxValues.col_a > 100),
//     OR(stats_parsed.minValues.col_b IS NULL, stats_parsed.minValues.col_b < 50)
//   )
//
// Even if col_a's stats are null, col_b's stats alone can prune the row group.
#[test]
fn test_checkpoint_skipping_conjunction_partial_null_stats() {
    let pred = Pred::from_expr(expr!(and(col("col_a") > 100, col("col_b") < 50)));
    let stats = all_referenced_columns(&pred);
    let skipping_pred =
        as_checkpoint_skipping_predicate(&pred, &HashSet::new(), &HashSet::new(), &stats).unwrap();

    // Both stats present and both allow pruning -> skip
    let resolver = HashMap::from_iter([
        (
            column_name!("stats_parsed.maxValues.col_a"),
            Scalar::from(50),
        ),
        (
            column_name!("stats_parsed.minValues.col_b"),
            Scalar::from(60),
        ),
    ]);
    let filter = DefaultKernelPredicateEvaluator::from(resolver);
    expect_eq!(
        filter.eval(&skipping_pred),
        FALSE,
        "both cols prunable -> skip"
    );

    // col_a stats null, but col_b stats alone are enough to prune -> still skip
    let resolver = HashMap::from_iter([
        (
            column_name!("stats_parsed.maxValues.col_a"),
            Scalar::Null(DataType::INTEGER),
        ),
        (
            column_name!("stats_parsed.minValues.col_b"),
            Scalar::from(60),
        ),
    ]);
    let filter = DefaultKernelPredicateEvaluator::from(resolver);
    expect_eq!(
        filter.eval(&skipping_pred),
        FALSE,
        "col_a null but col_b prunable -> still skip"
    );

    // col_a stats null and col_b doesn't allow pruning -> keep
    let resolver = HashMap::from_iter([
        (
            column_name!("stats_parsed.maxValues.col_a"),
            Scalar::Null(DataType::INTEGER),
        ),
        (
            column_name!("stats_parsed.minValues.col_b"),
            Scalar::from(30),
        ),
    ]);
    let filter = DefaultKernelPredicateEvaluator::from(resolver);
    expect_eq!(
        filter.eval(&skipping_pred),
        TRUE,
        "col_a null and col_b not prunable -> keep"
    );
}

// Verifies the null-guarded checkpoint skipping path also applies the 999us timestamp
// truncation adjustment to max stat comparisons.
#[rstest]
fn test_checkpoint_skipping_timestamp_adjustment(
    #[values(Scalar::Timestamp(1_000_000), Scalar::TimestampNtz(1_000_000))] timestamp: Scalar,
) {
    // GT: should produce OR(maxValues.ts_col IS NULL, maxValues.ts_col > 999001)
    let pred = Pred::from_expr(expr!(col("ts_col") > lit(timestamp.clone())));
    let stats = all_referenced_columns(&pred);
    let skipping_pred =
        as_checkpoint_skipping_predicate(&pred, &HashSet::new(), &HashSet::new(), &stats).unwrap();
    assert_eq!(
        skipping_pred.to_string(),
        "OR(Column(stats_parsed.maxValues.ts_col) IS NULL, \
         Column(stats_parsed.maxValues.ts_col) > 999001)"
    );

    // EQ: max stat leg should use adjusted literal
    let pred = Pred::from_expr(expr!(col("ts_col") == lit(timestamp.clone())));
    let stats = all_referenced_columns(&pred);
    let skipping_pred =
        as_checkpoint_skipping_predicate(&pred, &HashSet::new(), &HashSet::new(), &stats).unwrap();
    assert_eq!(
        skipping_pred.to_string(),
        "AND(OR(Column(stats_parsed.minValues.ts_col) IS NULL, \
         NOT(Column(stats_parsed.minValues.ts_col) > 1000000)), \
         OR(Column(stats_parsed.maxValues.ts_col) IS NULL, \
         NOT(Column(stats_parsed.maxValues.ts_col) < 999001)))"
    );
}

// Timestamp predicates use max stats with a 999us adjustment to account for millisecond
// truncation in Delta JSON stats.
#[rstest]
fn test_timestamp_predicates_use_adjusted_max_stats(
    #[values(Scalar::Timestamp(1_000_000), Scalar::TimestampNtz(1_000_000))] timestamp: Scalar,
) {
    // LT uses minValues (no adjustment needed for min stats)
    let pred = Pred::from_expr(expr!(col("ts_col") < lit(timestamp.clone())));
    assert_eq!(
        as_data_skipping_predicate(&pred).unwrap().to_string(),
        "Column(stats_parsed.minValues.ts_col) < 1000000"
    );

    // GT uses maxValues with adjusted literal (1000000 - 999 = 999001)
    let pred = Pred::from_expr(expr!(col("ts_col") > lit(timestamp.clone())));
    assert_eq!(
        as_data_skipping_predicate(&pred).unwrap().to_string(),
        "Column(stats_parsed.maxValues.ts_col) > 999001"
    );

    // EQ uses both min (unadjusted) and max (adjusted)
    let pred = Pred::from_expr(expr!(col("ts_col") == lit(timestamp.clone())));
    assert_eq!(
        as_data_skipping_predicate(&pred).unwrap().to_string(),
        "AND(NOT(Column(stats_parsed.minValues.ts_col) > 1000000), \
         NOT(Column(stats_parsed.maxValues.ts_col) < 999001))"
    );

    // NE uses both min (unadjusted) and max (adjusted)
    let pred = Pred::from_expr(expr!(col("ts_col") != lit(timestamp.clone())));
    assert_eq!(
        as_data_skipping_predicate(&pred).unwrap().to_string(),
        "OR(NOT(Column(stats_parsed.minValues.ts_col) = 1000000), \
         NOT(Column(stats_parsed.maxValues.ts_col) = 999001))"
    );

    // GE (col >= val) uses maxValues with adjusted literal
    let pred = Pred::from_expr(expr!(col("ts_col") >= lit(timestamp.clone())));
    assert_eq!(
        as_data_skipping_predicate(&pred).unwrap().to_string(),
        "NOT(Column(stats_parsed.maxValues.ts_col) < 999001)"
    );

    // LE (col <= val) uses minValues only (no adjustment needed)
    let pred = Pred::from_expr(expr!(col("ts_col") <= lit(timestamp.clone())));
    assert_eq!(
        as_data_skipping_predicate(&pred).unwrap().to_string(),
        "NOT(Column(stats_parsed.minValues.ts_col) > 1000000)"
    );
}

// Partition timestamp columns use exact values (not truncated), so no adjustment is applied.
#[test]
fn test_partition_timestamp_column_no_adjustment() {
    let partition_columns: HashSet<ColumnName> = [column_name!("ts_part")].into();
    let pred = Pred::from_expr(expr!(col("ts_part") > lit(Scalar::Timestamp(1_000_000))));
    let skipping_pred =
        as_data_skipping_predicate_with_partitions(&pred, &partition_columns).unwrap();
    assert_eq!(
        skipping_pred.to_string(),
        "OR(NOT(Column(is_add)), Column(partitionValues_parsed.ts_part) > 1000000)"
    );
}

#[rstest]
fn test_interval_partition_columns_are_not_pruning_columns(
    #[values(DataType::INTERVAL_YEAR_MONTH, DataType::INTERVAL_DAY_TIME)] interval: DataType,
) {
    let partition_schema = schema_ref! {
        nullable "period": (interval),
    };
    let (_, _, partition_columns) = DataSkippingFilter::build_unified_schema_and_expr(
        None,
        column_expr_ref!("stats_parsed"),
        Some(&partition_schema),
        column_expr_ref!("partitionValues_parsed"),
        Arc::new(lit(true)),
    )
    .unwrap();

    assert!(partition_columns.is_empty());
}

// Tests for partition-aware data skipping

/// Helper to build a partition columns set with a single "part_col" entry.
fn test_partition_columns() -> HashSet<ColumnName> {
    [column_name!("part_col")].into()
}

/// Helper to build a resolver for mixed partition + data stats evaluation.
fn mixed_resolver(
    part_val: &str,
    max_data: i32,
) -> DefaultKernelPredicateEvaluator<HashMap<ColumnName, Scalar>> {
    DefaultKernelPredicateEvaluator::from(HashMap::from_iter([
        (
            column_name!("partitionValues_parsed.part_col"),
            Scalar::from(part_val),
        ),
        (
            column_name!("stats_parsed.maxValues.data_col"),
            Scalar::from(max_data),
        ),
        (column_name!("is_add"), Scalar::from(true)),
    ]))
}

#[test]
fn test_partition_column_rewrite() {
    let partition_columns = test_partition_columns();

    // Partition column equality rewrites to partitionValues (not minValues/maxValues)
    let pred = Pred::from_expr(expr!(col("part_col") == "2025-01-01"));
    let skipping_pred = as_data_skipping_predicate_with_partitions(&pred, &partition_columns);
    let pred_str = skipping_pred.as_ref().map(|p| p.to_string());
    assert!(
        pred_str
            .as_ref()
            .is_some_and(|s| s.contains("partitionValues_parsed.part_col")),
        "Expected partitionValues_parsed.part_col, got {pred_str:?}"
    );
    assert!(
        pred_str
            .as_ref()
            .is_some_and(|s| !s.contains(MIN_VALUES) && !s.contains(MAX_VALUES)),
        "Should not contain minValues/maxValues for partition columns"
    );

    // Data column still rewrites to stats_parsed.minValues/maxValues
    let pred = Pred::from_expr(expr!(col("data_col") > 100));
    let skipping_pred = as_data_skipping_predicate_with_partitions(&pred, &partition_columns);
    let pred_str = skipping_pred.as_ref().map(|p| p.to_string());
    assert!(
        pred_str
            .as_ref()
            .is_some_and(|s| s.contains("stats_parsed.maxValues.data_col")),
        "Expected stats_parsed.maxValues.data_col for data column, got {pred_str:?}"
    );
}

#[rstest]
#[case::is_null(
    Pred::from_expr(expr!(is_null(col("part_col")))),
    "OR(NOT(Column(is_add)), Column(partitionValues_parsed.part_col) IS NULL)"
)]
#[case::is_not_null(
    Pred::from_expr(expr!(is_not_null(col("part_col")))),
    "OR(NOT(Column(is_add)), NOT(Column(partitionValues_parsed.part_col) IS NULL))"
)]
fn test_partition_column_is_null(#[case] pred: Pred, #[case] expected: &str) {
    let partition_columns = test_partition_columns();
    let skipping_pred = as_data_skipping_predicate_with_partitions(&pred, &partition_columns);
    assert_eq!(
        skipping_pred.as_ref().map(|p| p.to_string()).as_deref(),
        Some(expected),
    );
}

#[test]
fn test_mixed_partition_and_data_or_predicate() {
    let partition_columns = test_partition_columns();

    // Mixed OR: partition_col = 'X' OR data_col > 100
    // This should produce a valid skipping predicate (not None) because both
    // operands are now eligible for data skipping.
    let pred = Pred::from_expr(expr!(or(col("part_col") == "X", col("data_col") > 100)));
    let skipping_pred = as_data_skipping_predicate_with_partitions(&pred, &partition_columns);
    assert!(
        skipping_pred.is_some(),
        "Mixed partition+data OR should produce a valid skipping predicate"
    );
    let pred_str = skipping_pred.as_ref().map(|p| p.to_string());
    assert!(
        pred_str
            .as_ref()
            .is_some_and(|s| s.contains("partitionValues_parsed.part_col")),
        "Should reference partitionValues for partition column"
    );
    assert!(
        pred_str
            .as_ref()
            .is_some_and(|s| s.contains("stats_parsed.maxValues.data_col")),
        "Should reference stats_parsed.maxValues for data column"
    );
}

#[rstest]
#[case::both_miss("Y", 50, FALSE)]
#[case::partition_match("X", 50, TRUE)]
#[case::data_match("Y", 200, TRUE)]
fn test_mixed_partition_and_data_or_evaluation(
    #[case] part_val: &str,
    #[case] max_data: i32,
    #[case] expected: Option<bool>,
) {
    let partition_columns = test_partition_columns();

    // WHERE part_col = 'X' OR data_col > 100
    let pred = Pred::from_expr(expr!(or(col("part_col") == "X", col("data_col") > 100)));
    let skipping_pred = as_data_skipping_predicate_with_partitions(&pred, &partition_columns)
        .expect("should exist");

    let filter = mixed_resolver(part_val, max_data);
    assert_eq!(
        filter.eval(&skipping_pred),
        expected,
        "part_col='{part_val}' max(data_col)={max_data}"
    );
}

#[rstest]
#[case::both_match("X", 200, TRUE)]
#[case::partition_miss("Y", 200, FALSE)]
#[case::data_miss("X", 50, FALSE)]
#[case::both_miss("Y", 50, FALSE)]
fn test_mixed_partition_and_data_and_evaluation(
    #[case] part_val: &str,
    #[case] max_data: i32,
    #[case] expected: Option<bool>,
) {
    let partition_columns = test_partition_columns();

    // WHERE part_col = 'X' AND data_col > 100
    let pred = Pred::from_expr(expr!(and(col("part_col") == "X", col("data_col") > 100)));
    let skipping_pred = as_data_skipping_predicate_with_partitions(&pred, &partition_columns)
        .expect("should exist");

    let filter = mixed_resolver(part_val, max_data);
    assert_eq!(
        filter.eval(&skipping_pred),
        expected,
        "part_col='{part_val}' max(data_col)={max_data}"
    );
}

#[test]
fn test_partition_column_comparison_uses_exact_value() {
    let partition_columns = test_partition_columns();

    // part_col > 'B' rewrites both min and max to partitionValues_parsed.part_col
    let pred = Pred::from_expr(expr!(col("part_col") > "B"));
    let skipping_pred = as_data_skipping_predicate_with_partitions(&pred, &partition_columns)
        .expect("should exist");

    // part_col='A': 'A' > 'B' is false -> skip
    let resolver = DefaultKernelPredicateEvaluator::from(HashMap::from_iter([
        (
            column_name!("partitionValues_parsed.part_col"),
            Scalar::from("A"),
        ),
        (column_name!("is_add"), Scalar::from(true)),
    ]));
    assert_eq!(resolver.eval(&skipping_pred), FALSE);

    // part_col='C': 'C' > 'B' is true -> keep
    let resolver = DefaultKernelPredicateEvaluator::from(HashMap::from_iter([
        (
            column_name!("partitionValues_parsed.part_col"),
            Scalar::from("C"),
        ),
        (column_name!("is_add"), Scalar::from(true)),
    ]));
    assert_eq!(resolver.eval(&skipping_pred), TRUE);
}

#[test]
fn test_partition_only_predicate() {
    let partition_columns = test_partition_columns();

    // Partition-only: no data columns involved
    let pred = Pred::from_expr(expr!(col("part_col") == "X"));
    let skipping_pred = as_data_skipping_predicate_with_partitions(&pred, &partition_columns)
        .expect("should exist");
    let pred_str = skipping_pred.to_string();
    assert!(
        pred_str.contains("partitionValues_parsed.part_col"),
        "Should reference partitionValues_parsed"
    );
    assert!(
        !pred_str.contains("stats_parsed"),
        "Partition-only predicate should not reference stats_parsed"
    );
}

#[test]
fn test_sql_where_partition_rewrite() {
    let partition_columns = test_partition_columns();

    // Partition column equality: SQL WHERE should rewrite to partitionValues_parsed
    let pred = Pred::from_expr(expr!(col("part_col") == "X"));
    let sql_pred = as_sql_data_skipping_predicate(&pred, &partition_columns)
        .expect("partition eq should produce SQL skipping pred");
    let pred_str = sql_pred.to_string();
    assert!(
        pred_str.contains("partitionValues_parsed.part_col"),
        "SQL WHERE should reference partitionValues_parsed, got {pred_str}"
    );
}

#[rstest]
#[case::partition_match_data_above("X", 200, TRUE)]
#[case::partition_miss_data_above("Y", 200, FALSE)]
#[case::partition_match_data_below("X", 50, FALSE)]
#[case::both_miss("Y", 50, FALSE)]
fn test_sql_where_mixed_partition_and_data_evaluation(
    #[case] part_val: &str,
    #[case] max_data: i32,
    #[case] expected: Option<bool>,
) {
    let partition_columns = test_partition_columns();

    // WHERE part_col = 'X' AND data_col > 100
    let pred = Pred::from_expr(expr!(and(col("part_col") == "X", col("data_col") > 100)));
    let sql_pred = as_sql_data_skipping_predicate(&pred, &partition_columns)
        .expect("mixed AND should produce SQL skipping pred");

    let resolver = HashMap::from_iter([
        (
            column_name!("partitionValues_parsed.part_col"),
            Scalar::from(part_val),
        ),
        (column_name!("stats_parsed.numRecords"), Scalar::from(2i64)),
        (
            column_name!("stats_parsed.nullCount.data_col"),
            Scalar::from(0i64),
        ),
        (
            column_name!("stats_parsed.maxValues.data_col"),
            Scalar::from(max_data),
        ),
        (column_name!("is_add"), Scalar::from(true)),
    ]);
    let filter = DefaultKernelPredicateEvaluator::from(resolver);
    assert_eq!(
        filter.eval(&sql_pred),
        expected,
        "part_col='{part_val}' max(data_col)={max_data}"
    );
}

// The is_add guard (OR(NOT is_add, pred)) ensures Remove rows are never pruned by
// partition predicates, regardless of whether the partition value matches.
#[rstest]
#[case::non_matching_partition("Y", false, TRUE, "non-matching partition, Remove kept via guard")]
#[case::matching_partition("X", false, TRUE, "matching partition, Remove kept via guard")]
#[case::add_non_matching("Y", true, FALSE, "non-matching partition, Add correctly pruned")]
#[case::add_matching("X", true, TRUE, "matching partition, Add correctly kept")]
fn is_add_guard_keeps_remove_rows(
    #[case] part_val: &str,
    #[case] is_add: bool,
    #[case] expected: Option<bool>,
    #[case] _scenario: &str,
) {
    let partition_columns = test_partition_columns();
    let pred = Pred::from_expr(expr!(col("part_col") == "X"));
    let skipping_pred = as_data_skipping_predicate_with_partitions(&pred, &partition_columns)
        .expect("should exist");

    let resolver = DefaultKernelPredicateEvaluator::from(HashMap::from_iter([
        (
            column_name!("partitionValues_parsed.part_col"),
            Scalar::from(part_val),
        ),
        (column_name!("is_add"), Scalar::from(is_add)),
    ]));
    assert_eq!(
        resolver.eval(&skipping_pred),
        expected,
        "part_col='{part_val}' is_add={is_add}"
    );
}

// Mixed AND with is_add=false and null stats: Remove rows have null data stats, so the data
// arm evaluates to NULL. AND(true_from_guard, NULL) = NULL, which the DISTINCT filter treats
// as "keep". This verifies Removes are not pruned even when the data arm cannot be satisfied.
#[rstest]
#[case::remove_null_stats("Y", false, "Remove: AND(guard=true, stats=NULL) = NULL -> kept")]
#[case::add_null_stats_partition_match("X", true, "Add: AND(true, NULL) = NULL -> kept")]
#[case::add_null_stats_partition_miss("Y", true, "Add: AND(false, NULL) = false -> pruned")]
fn mixed_and_with_null_stats_and_is_add_guard(
    #[case] part_val: &str,
    #[case] is_add: bool,
    #[case] _scenario: &str,
) {
    let partition_columns = test_partition_columns();
    let pred = Pred::from_expr(expr!(and(col("part_col") == "X", col("data_col") > 100)));
    let skipping_pred = as_data_skipping_predicate_with_partitions(&pred, &partition_columns)
        .expect("should exist");

    let resolver = DefaultKernelPredicateEvaluator::from(HashMap::from_iter([
        (
            column_name!("partitionValues_parsed.part_col"),
            Scalar::from(part_val),
        ),
        (
            column_name!("stats_parsed.maxValues.data_col"),
            Scalar::Null(DataType::INTEGER),
        ),
        (column_name!("is_add"), Scalar::from(is_add)),
    ]));
    let result = resolver.eval(&skipping_pred);
    if !is_add {
        assert_ne!(result, FALSE, "Remove rows must never be pruned");
    }
}

// Null partition values: IS NULL / IS NOT NULL predicates on partition columns must
// correctly evaluate against null values in partitionValues_parsed.
#[rstest]
#[case::is_null_with_null_value(
    Pred::from_expr(expr!(is_null(col("part_col")))),
    Scalar::Null(DataType::STRING),
    TRUE,
    "null partition value matches IS NULL"
)]
#[case::is_null_with_non_null_value(
    Pred::from_expr(expr!(is_null(col("part_col")))),
    Scalar::from("X"),
    FALSE,
    "non-null partition value rejected by IS NULL"
)]
#[case::is_not_null_with_null_value(
    Pred::from_expr(expr!(is_not_null(col("part_col")))),
    Scalar::Null(DataType::STRING),
    FALSE,
    "null partition value rejected by IS NOT NULL"
)]
#[case::is_not_null_with_non_null_value(
    Pred::from_expr(expr!(is_not_null(col("part_col")))),
    Scalar::from("X"),
    TRUE,
    "non-null partition value matches IS NOT NULL"
)]
fn null_partition_value_evaluation(
    #[case] pred: Pred,
    #[case] part_val: Scalar,
    #[case] expected: Option<bool>,
    #[case] _scenario: &str,
) {
    let partition_columns = test_partition_columns();
    let skipping_pred = as_data_skipping_predicate_with_partitions(&pred, &partition_columns)
        .expect("should exist");

    let resolver = DefaultKernelPredicateEvaluator::from(HashMap::from_iter([
        (column_name!("partitionValues_parsed.part_col"), part_val),
        (column_name!("is_add"), Scalar::from(true)),
    ]));
    assert_eq!(resolver.eval(&skipping_pred), expected);
}

// Multiple partition columns: predicates referencing two partition columns should both
// rewrite to partitionValues_parsed and both get is_add guards.
#[test]
fn multiple_partition_columns_rewrite_and_evaluation() {
    let partition_columns: HashSet<ColumnName> =
        [column_name!("part_a"), column_name!("part_b")].into();

    let pred = Pred::from_expr(expr!(and(col("part_a") == "X", col("part_b") == "Y")));
    let skipping_pred = as_data_skipping_predicate_with_partitions(&pred, &partition_columns)
        .expect("should exist");
    let pred_str = skipping_pred.to_string();
    assert!(
        pred_str.contains("partitionValues_parsed.part_a"),
        "Should reference partitionValues_parsed.part_a, got {pred_str}"
    );
    assert!(
        pred_str.contains("partitionValues_parsed.part_b"),
        "Should reference partitionValues_parsed.part_b, got {pred_str}"
    );
    assert!(
        !pred_str.contains("stats_parsed"),
        "Should not reference stats_parsed for partition-only pred, got {pred_str}"
    );

    // Both match -> kept
    let resolver = DefaultKernelPredicateEvaluator::from(HashMap::from_iter([
        (
            column_name!("partitionValues_parsed.part_a"),
            Scalar::from("X"),
        ),
        (
            column_name!("partitionValues_parsed.part_b"),
            Scalar::from("Y"),
        ),
        (column_name!("is_add"), Scalar::from(true)),
    ]));
    assert_eq!(resolver.eval(&skipping_pred), TRUE);

    // First misses -> pruned
    let resolver = DefaultKernelPredicateEvaluator::from(HashMap::from_iter([
        (
            column_name!("partitionValues_parsed.part_a"),
            Scalar::from("Z"),
        ),
        (
            column_name!("partitionValues_parsed.part_b"),
            Scalar::from("Y"),
        ),
        (column_name!("is_add"), Scalar::from(true)),
    ]));
    assert_eq!(resolver.eval(&skipping_pred), FALSE);

    // Remove row: both miss but is_add=false -> kept via guard
    let resolver = DefaultKernelPredicateEvaluator::from(HashMap::from_iter([
        (
            column_name!("partitionValues_parsed.part_a"),
            Scalar::from("Z"),
        ),
        (
            column_name!("partitionValues_parsed.part_b"),
            Scalar::from("W"),
        ),
        (column_name!("is_add"), Scalar::from(false)),
    ]));
    assert_ne!(
        resolver.eval(&skipping_pred),
        FALSE,
        "Remove must not be pruned"
    );
}

// Without normalization, `AND([unknown])` would become `AND([NULL])` via
// `collect_junction_preds`, which evaluates to `Some(false)` under `eval_sql_where` and
// incorrectly prunes all row groups. The junction constructor normalizes `AND([unknown])`
// to just `unknown`, which correctly returns `None` (no pushdown).
#[test]
fn single_unsupported_pred_in_junction_disables_checkpoint_pushdown() {
    let pred = Pred::and_from([Pred::unknown("unsupported")]);
    let stats = all_referenced_columns(&pred);
    let skipping_pred =
        as_checkpoint_skipping_predicate(&pred, &HashSet::new(), &HashSet::new(), &stats);
    assert!(
        skipping_pred.is_none(),
        "Single unsupported predicate in a junction should disable pushdown, got: {skipping_pred:?}"
    );
}

// -- Integration tests: end-to-end data skipping with real tables -------------------
//
// Two test tables are used:
//
// `app-txn-checkpoint` (4 files, partitioned by `modified` (string)):
//   - 2 files: modified="2021-02-01", value in [4, 11]
//   - 2 files: modified="2021-02-02", value in [1, 3]
//   - Version 0 (JSON) + version 1 (JSON + checkpoint) exercises both code paths.
//
// `parsed-stats` (6 files, non-partitioned):
//   - File 1-6: id ranges [1,100]..[501,600], ts_col min values 1M..11M microseconds
//   - Version 3 checkpoint + versions 4-5 JSON commits.

use std::path::PathBuf;

use crate::Snapshot;
use crate::engine::sync::SyncEngine;

/// Counts files selected after data skipping for the given predicate and table.
fn count_selected(table_dir: &str, pred: PredicateRef) -> usize {
    let path = std::fs::canonicalize(PathBuf::from(table_dir)).unwrap();
    let url = url::Url::from_directory_path(path).unwrap();
    let engine = Arc::new(SyncEngine::new());
    let scan = Snapshot::builder_for(url)
        .build(engine.as_ref())
        .unwrap()
        .scan_builder()
        .with_predicate(pred)
        .build()
        .unwrap();
    scan.scan_metadata(engine.as_ref())
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
        .iter()
        .flat_map(|sm| sm.scan_files.selection_vector())
        .filter(|&&s| s)
        .count()
}

const PARTITIONED_TABLE: &str = "./tests/data/app-txn-checkpoint/";
const STATS_TABLE: &str = "./tests/data/parsed-stats/";

// -- Partition-only predicates (app-txn-checkpoint) ---------------------------

/// Builds `modified IN <values>` for the app-txn-checkpoint integration table.
fn modified_in_list(values: &[&str]) -> Pred {
    let array = ArrayData::try_new(
        ArrayType::new(DataType::STRING, false),
        values.iter().map(|v| Scalar::String((*v).into())),
    )
    .unwrap();
    Pred::binary(
        BinaryPredicateOp::In,
        col!("modified"),
        lit(Scalar::Array(array)),
    )
}

#[rstest]
#[case::eq_match(Pred::from_expr(expr!(col("modified") == "2021-02-01")), 2)]
#[case::eq_no_match(Pred::from_expr(expr!(col("modified") == "2099-01-01")), 0)]
#[case::neq(Pred::from_expr(expr!(col("modified") != "2021-02-01")), 2)]
#[case::gt(Pred::from_expr(expr!(col("modified") > "2021-02-01")), 2)]
#[case::lt(Pred::from_expr(expr!(col("modified") < "2021-02-02")), 2)]
#[case::gte_all(Pred::from_expr(expr!(col("modified") >= "2021-02-01")), 4)]
#[case::lte_all(Pred::from_expr(expr!(col("modified") <= "2021-02-02")), 4)]
#[case::range_anded(
    Pred::from_expr(expr!(and(col("modified") >= "2021-02-01", col("modified") <= "2021-02-01"))),
    2
)]
#[case::in_list_match(modified_in_list(&["2021-02-01", "2099-01-01"]), 2)]
#[case::in_list_no_match(modified_in_list(&["2099-01-01"]), 0)]
fn partition_only_skipping(#[case] pred: Pred, #[case] expected: usize) {
    assert_eq!(count_selected(PARTITIONED_TABLE, Arc::new(pred)), expected);
}

// -- Data-stats-only predicates (app-txn-checkpoint) --------------------------

#[rstest]
#[case::gt_prunes_low(Pred::from_expr(expr!(col("value") > 9i32)), 2)]
#[case::lt_prunes_high(Pred::from_expr(expr!(col("value") < 4i32)), 2)]
#[case::gt_above_max(Pred::from_expr(expr!(col("value") > 11i32)), 0)]
#[case::le_at_max(Pred::from_expr(expr!(col("value") <= 11i32)), 4)]
#[case::range_anded(
    Pred::from_expr(expr!(and(col("value") >= 1i32, col("value") <= 3i32))),
    2
)]
fn data_stats_only_skipping(#[case] pred: Pred, #[case] expected: usize) {
    assert_eq!(count_selected(PARTITIONED_TABLE, Arc::new(pred)), expected);
}

// -- Mixed AND: both partition and data conditions must hold -------------------

#[rstest]
#[case::partition_match_data_match(
    "2021-02-01",
    3i32,
    2,
    "partition prunes 02-02; data keeps 02-01 (max=11 > 3)"
)]
#[case::partition_match_data_miss(
    "2021-02-02",
    3i32,
    0,
    "partition keeps 02-02 but max=3 NOT >3; partition prunes 02-01"
)]
#[case::partition_miss("2099-01-01", 0i32, 0, "no files match partition")]
fn mixed_and_skipping(
    #[case] partition_val: &str,
    #[case] data_threshold: i32,
    #[case] expected: usize,
    #[case] _scenario: &str,
) {
    let pred = Arc::new(Pred::from_expr(expr!(and(
        col("modified") == lit(partition_val),
        col("value") > lit(data_threshold)
    ))));
    assert_eq!(count_selected(PARTITIONED_TABLE, pred), expected);
}

// -- Mixed OR: a file survives if either leg matches --------------------------

#[rstest]
#[case::both_match("2021-02-02", 9i32, 4, "02-02 matches partition; 02-01 has max=11 > 9")]
#[case::partition_saves_some(
    "2021-02-02",
    11i32,
    2,
    "02-02 matches partition; 02-01 max=11 NOT >11 -> pruned"
)]
#[case::data_saves_some(
    "2099-01-01", -1i32, 4,
    "no partition match; all files have max >= 0 so value > -1 keeps all"
)]
#[case::both_miss(
    "2099-01-01",
    11i32,
    0,
    "no partition match; max=11 NOT >11 -> all pruned"
)]
fn mixed_or_skipping(
    #[case] partition_val: &str,
    #[case] data_threshold: impl Into<Scalar>,
    #[case] expected: usize,
    #[case] _scenario: &str,
) {
    let pred = Arc::new(Pred::from_expr(expr!(or(
        col("modified") == lit(partition_val),
        col("value") > lit(data_threshold.into())
    ))));
    assert_eq!(count_selected(PARTITIONED_TABLE, pred), expected);
}

// -- Nested AND(partition, OR(data, data)) ------------------------------------

#[rstest]
#[case::loose_bound(10i32, 4, "max=11 > 10 keeps 02-01; min=1 < 2 keeps 02-02")]
#[case::strict_bound(11i32, 2, "max=11 NOT >11 prunes 02-01; min=1 < 2 keeps 02-02")]
fn nested_and_or_skipping(
    #[case] upper_bound: i32,
    #[case] expected: usize,
    #[case] _scenario: &str,
) {
    let pred = Arc::new(Pred::from_expr(expr!(and(
        col("modified") >= "2021-02-01",
        or(col("value") < 2i32, col("value") > lit(upper_bound))
    ))));
    assert_eq!(count_selected(PARTITIONED_TABLE, pred), expected);
}

// -- Parsed stats skipping (non-partitioned table) ----------------------------

#[test]
fn parsed_stats_skipping() {
    // id > 400 should skip files 1-4 (max id: 100, 200, 300, 400) and keep files 5-6
    let pred = Arc::new(Pred::from_expr(expr!(col("id") > 400i64)));
    assert_eq!(count_selected(STATS_TABLE, pred), 2);
}

// -- Timestamp predicate skipping (parsed-stats table) ------------------------
// Timestamp predicates now use max stats with a 999us adjustment for truncation.
// Table has 6 files with ts_col ranges: [1M,2M], [3M,4M], [5M,6M], [7M,8M], [9M,10M], [11M,12M]

#[rstest]
#[case::bare_ts_gt_keeps_all(
    // ts_col > 2M -> adjusted: max > 1,999,001 -> all 6 files have max >= 2M -> 6
    Pred::from_expr(expr!(col("ts_col") > lit(Scalar::Timestamp(2_000_000)))),
    6
)]
#[case::bare_ts_lt_skips(
    // ts_col < 3M -> min < 3M -> file 1 (min=1M) -> 1
    Pred::from_expr(expr!(col("ts_col") < lit(Scalar::Timestamp(3_000_000)))),
    1
)]
#[case::and_mixed_id_and_ts(
    // id > 400 keeps files 5-6; ts_col > 2M keeps all 6; AND -> 2
    Pred::from_expr(expr!(and(
        col("id") > 400i64,
        col("ts_col") > lit(Scalar::Timestamp(2_000_000)),
    ))),
    2
)]
#[case::or_mixed_id_and_ts(
    // id > 400 keeps 5-6; ts_col > 2M keeps 1-6; OR -> 6
    Pred::from_expr(expr!(or(
        col("id") > 400i64,
        col("ts_col") > lit(Scalar::Timestamp(2_000_000)),
    ))),
    6
)]
#[case::and_two_ts_predicates(
    // ts_col > 2M (adjusted max > 1,999,001 -> all) AND ts_col > 5M (adjusted max > 4,999,001
    // -> files 3-6) -> 4
    Pred::from_expr(expr!(and(
        col("ts_col") > lit(Scalar::Timestamp(2_000_000)),
        col("ts_col") > lit(Scalar::Timestamp(5_000_000)),
    ))),
    4
)]
#[case::or_two_ts_predicates(
    // ts_col > 2M keeps all; ts_col > 5M keeps files 3-6; OR -> 6
    Pred::from_expr(expr!(or(
        col("ts_col") > lit(Scalar::Timestamp(2_000_000)),
        col("ts_col") > lit(Scalar::Timestamp(5_000_000)),
    ))),
    6
)]
fn timestamp_predicate_skipping(#[case] pred: Pred, #[case] expected: usize) {
    assert_eq!(count_selected(STATS_TABLE, Arc::new(pred)), expected);
}

// -- Unsupported predicate handling (parsed-stats table) ----------------------
// Column-column comparisons are unsupported for data skipping (no literal to infer type).
// Verifies that junctions degrade gracefully when one or both legs can't be evaluated.

#[rstest]
#[case::bare_unsupported_returns_all(
    // col > col is unsupported -> None -> keep all files
    Pred::from_expr(expr!(col("id") > col("salary"))),
    6
)]
#[case::and_supported_with_unsupported(
    // id > 400 keeps files 5-6; id > salary is unsupported; AND -> 2
    Pred::from_expr(expr!(and(col("id") > 400i64, col("id") > col("salary")))),
    2
)]
#[case::or_supported_with_unsupported(
    // id > 400 keeps 5-6; id > salary is unsupported; OR -> all 6
    Pred::from_expr(expr!(or(col("id") > 400i64, col("id") > col("salary")))),
    6
)]
#[case::and_all_unsupported(
    // Both legs unsupported -> None -> keep all 6
    Pred::from_expr(expr!(and(col("id") > col("salary"), col("id") > col("age")))),
    6
)]
#[case::or_all_unsupported(
    // Both legs unsupported -> None -> keep all 6
    Pred::from_expr(expr!(or(col("id") > col("salary"), col("id") > col("age")))),
    6
)]
fn unsupported_predicate_skipping(#[case] pred: Pred, #[case] expected: usize) {
    assert_eq!(count_selected(STATS_TABLE, Arc::new(pred)), expected);
}

// === Stats-columns gate: non-stat refs collapse to NULL ===
//
// Covers the predicate-rewrite half of the gate. The upstream column-selection half
// (numIndexedCols cap, statsColumns, struct prefixes, etc.) is in
// `stats_schema::column_filter::tests`.

/// Builds a stats-column set from leaf paths spelled as dotted strings.
fn stats_cols(cols: &[&str]) -> HashSet<ColumnName> {
    cols.iter().map(|s| ColumnName::new(s.split('.'))).collect()
}

/// Rewrite shape for the production `DataSkippingPredicateCreator` SQL-WHERE path.
///
/// Each case is a `(SQL predicate, partition columns, stats_parsed contents, expected
/// rewrite)` row. `expected` is the exact display form of the rewrite. The SQL-WHERE
/// wrapping adds a per-column not-all-null guard (`NOT(nullCount = numRecords)`) and a
/// `true` filler around each stat comparison; non-stat refs fold to a `null` literal
/// inside a `AND(null, true)` 2-arg group, evaluating to NULL ("keep the file").
///
/// Companion semantic test: `mixed_and_non_stat_arm_still_prunes_via_stat_arm` (below)
/// shows the rewrite from `stat_and_non_stat_folds_non_stat` actually prunes a file
/// when the stat arm's min/max bounds rule it out.
#[rstest]
#[case::non_stat_only_folds_to_trivial_null(
    Pred::from_expr(expr!(col("non_stat") > 1)),
    HashSet::<ColumnName>::new(),
    stats_cols(&["stat"]),
    "AND(null, true)",
)]
#[case::stat_and_non_stat_folds_non_stat(
    Pred::from_expr(expr!(and(col("stat") > 100, col("non_stat") > 50))),
    HashSet::<ColumnName>::new(),
    stats_cols(&["stat"]),
    "AND(AND(NOT(Column(stats_parsed.nullCount.stat) = Column(stats_parsed.numRecords)), \
     true, Column(stats_parsed.maxValues.stat) > 100), AND(null, true))",
)]
#[case::nested_stat_leaf_kept(
    Pred::from_expr(expr!(and(col("user.email") > 100, col("user.password") > 200))),
    HashSet::<ColumnName>::new(),
    stats_cols(&["user.email"]),
    "AND(AND(NOT(Column(stats_parsed.nullCount.user.email) = Column(stats_parsed.numRecords)), \
     true, Column(stats_parsed.maxValues.user.email) > 100), AND(null, true))",
)]
#[case::partition_stat_non_stat_three_way(
    Pred::from_expr(expr!(and(col("part") > "p", and(col("stat") > 100, col("non_stat") > 50)))),
    HashSet::from([column_name!("part")]),
    stats_cols(&["stat"]),
    "AND(AND(OR(NOT(Column(is_add)), NOT(Column(partitionValues_parsed.part) IS NULL)), \
     true, OR(NOT(Column(is_add)), Column(partitionValues_parsed.part) > 'p')), \
     AND(AND(NOT(Column(stats_parsed.nullCount.stat) = Column(stats_parsed.numRecords)), \
     true, Column(stats_parsed.maxValues.stat) > 100), AND(null, true)))",
)]
#[case::both_in_stats_set_keeps_both_arms(
    Pred::from_expr(expr!(and(col("stat") > 100, col("non_stat") > 50))),
    HashSet::<ColumnName>::new(),
    stats_cols(&["stat", "non_stat"]),
    "AND(AND(NOT(Column(stats_parsed.nullCount.stat) = Column(stats_parsed.numRecords)), \
     true, Column(stats_parsed.maxValues.stat) > 100), \
     AND(NOT(Column(stats_parsed.nullCount.non_stat) = Column(stats_parsed.numRecords)), \
     true, Column(stats_parsed.maxValues.non_stat) > 50))",
)]
fn stats_columns_gate_rewrite(
    #[case] pred: Pred,
    #[case] partition_columns: HashSet<ColumnName>,
    #[case] stats: HashSet<ColumnName>,
    #[case] expected: &str,
) {
    let result =
        as_sql_data_skipping_predicate_with_stats_columns(&pred, &partition_columns, &stats)
            .expect("SQL-WHERE rewrite always returns Some for these cases");
    assert_eq!(result.to_string(), expected);
}

/// Semantic companion to `stat_and_non_stat_folds_non_stat`. When `max(stat) < 100` the
/// stat arm evaluates to false, the AND short-circuits, and the file is pruned despite
/// the non-stat NULL fold.
#[test]
fn mixed_and_non_stat_arm_still_prunes_via_stat_arm() {
    let pred = Pred::from_expr(expr!(and(col("stat") > 100, col("non_stat") > 50)));
    let stats = stats_cols(&["stat"]);
    let result =
        as_sql_data_skipping_predicate_with_stats_columns(&pred, &Default::default(), &stats)
            .unwrap();
    let resolver = HashMap::from_iter([(
        column_name!("stats_parsed.maxValues.stat"),
        Scalar::from(50i32),
    )]);
    let filter = DefaultKernelPredicateEvaluator::from(resolver);
    expect_eq!(
        filter.eval(&result),
        FALSE,
        "stat arm prunes despite non-stat NULL fold"
    );
}

/// Same scenario as `stat_and_non_stat_folds_non_stat` but through the checkpoint
/// creator, which adds an `IS NULL` guard on each stat ref for safe parquet
/// row-group filtering. The non-stat arm still folds to NULL.
#[test]
fn checkpoint_pushdown_non_stat_arm_folds_to_null_literal() {
    let pred = Pred::from_expr(expr!(and(col("stat") > 100, col("non_stat") > 50)));
    let stats = stats_cols(&["stat"]);
    let result =
        as_checkpoint_skipping_predicate(&pred, &HashSet::new(), &HashSet::new(), &stats).unwrap();
    assert_eq!(
        result.to_string(),
        "AND(OR(Column(stats_parsed.maxValues.stat) IS NULL, \
         Column(stats_parsed.maxValues.stat) > 100), null)"
    );
}

#[test]
fn collation_bounds_resolve_only_to_string_bounds_that_the_stats_schema_holds() {
    const COLLATION: &str = "test.ASCII_CI.1";
    // GIVEN: a stats schema with the bounds of `name` and `nested.name` under one collation.
    let stats = schema_ref! {
        nullable COLLATION_STATS: {
            nullable COLLATION: {
                nullable MIN_VALUES: {
                    nullable "name": STRING,
                    nullable "nested": { nullable "name": STRING },
                },
                nullable MAX_VALUES: {
                    nullable "name": STRING,
                    nullable "nested": { nullable "name": STRING },
                },
            },
        },
    };
    let (partition_columns, stats_columns) = (HashSet::new(), HashSet::new());
    let creator = DataSkippingPredicateCreator::new(&partition_columns, &stats_columns)
        .with_collation_bounds(Some(stats.as_ref()));
    let bounds = |column: &ColumnName, collation: &str| {
        (
            creator.get_min_stat_with_collation(column, collation),
            creator.get_max_stat_with_collation(column, collation),
        )
    };
    let bound = |stat: &str, column: &ColumnName| {
        let path = ColumnName::new(["stats_parsed", COLLATION_STATS, COLLATION, stat]);
        Some(Expr::from(path.join(column)))
    };

    // WHEN/THEN: those bounds resolve to their path in the parsed stats.
    for column in [column_name!("name"), column_name!("nested.name")] {
        let expected = (bound(MIN_VALUES, &column), bound(MAX_VALUES, &column));
        assert_eq!(bounds(&column, COLLATION), expected);
    }
    // THEN: another version, an unknown column, and a struct of bounds resolve to nothing.
    for (column, collation) in [
        (column_name!("name"), "test.ASCII_CI.2"),
        (column_name!("other"), COLLATION),
        (column_name!("nested"), COLLATION),
    ] {
        assert_eq!(bounds(&column, collation), (None, None), "{column}");
    }
    // THEN: without a stats schema, no bound resolves.
    let without_stats_schema =
        DataSkippingPredicateCreator::new(&partition_columns, &stats_columns);
    let min = without_stats_schema.get_min_stat_with_collation(&column_name!("name"), COLLATION);
    assert_eq!(min, None);
}
