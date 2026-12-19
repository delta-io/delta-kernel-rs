use std::collections::HashMap;

use super::*;
use crate::expressions::{
    ArrayData, Expression as Expr, OpaqueExpressionOp, OpaquePredicateOp, Predicate as Pred,
    ScalarExpressionEvaluator, StructData, col, column_name, column_pred, expr, lit, null_lit,
};
use crate::kernel_predicates::parquet_stats_skipping::ParquetStatsProvider;
use crate::mumbling::tests::encode_positions;
use crate::scan::data_skipping::as_data_skipping_predicate;
use crate::schema::{ArrayType, schema_ref};
use crate::{DataType, KernelResult};

/// Helper trait to allow expect_eq! to work with both Option<Scalar> and Option<bool>
trait LogicalEq {
    fn logical_eq(&self, other: &Self) -> bool;
}

impl LogicalEq for Option<Scalar> {
    fn logical_eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Some(a), Some(b)) => a.logical_eq(b),
            (None, None) => true,
            _ => false,
        }
    }
}

impl LogicalEq for Option<bool> {
    fn logical_eq(&self, other: &Self) -> bool {
        self == other
    }
}

macro_rules! expect_eq {
    ( $expr: expr, $expect: expr, $fmt: literal ) => {
        let expect = ($expect);
        let result = ($expr);
        assert!(
            result.logical_eq(&expect),
            "Expected {} = {:?}, got {:?}",
            format!($fmt),
            expect,
            result
        );
    };
}

impl ResolveColumnAsScalar for Scalar {
    fn resolve_column(&self, _col: &ColumnName) -> Option<Scalar> {
        Some(self.clone())
    }
}

/// Resolves the data-skipping rewrite's `is_add` guard column to a fixed boolean and every other
/// column to the wrapped scalar. Lets opaque-rewrite tests evaluate the guarded predicate
/// (`OR(NOT is_add, ...)`) for Add rows (`is_add = true`) and Remove rows (`is_add = false`).
struct IsAddResolver(Scalar, bool);

impl ResolveColumnAsScalar for IsAddResolver {
    fn resolve_column(&self, col: &ColumnName) -> Option<Scalar> {
        if *col == column_name!("is_add") {
            Some(Scalar::from(self.1))
        } else {
            Some(self.0.clone())
        }
    }
}

#[rstest::rstest]
#[case::matching(Scalar::Integer(1), vec![Some(1), Some(2)], false, Some(true))]
#[case::missing(Scalar::Integer(3), vec![Some(1), Some(2)], false, Some(false))]
#[case::left_null(Scalar::Null(DataType::INTEGER), vec![Some(1)], false, None)]
#[case::null_and_match(Scalar::Integer(1), vec![None, Some(1)], false, Some(true))]
#[case::null_and_miss(Scalar::Integer(2), vec![None, Some(1)], false, None)]
#[case::empty(Scalar::Integer(1), vec![], false, Some(false))]
#[case::null_and_empty(Scalar::Null(DataType::INTEGER), vec![], false, Some(false))]
#[case::not_matching(Scalar::Integer(1), vec![Some(1), Some(2)], true, Some(false))]
#[case::not_missing(Scalar::Integer(3), vec![Some(1), Some(2)], true, Some(true))]
#[case::not_null_list(Scalar::Integer(2), vec![None, Some(1)], true, None)]
#[case::not_empty(Scalar::Null(DataType::INTEGER), vec![], true, Some(true))]
#[case::mismatched_type(Scalar::Long(1), vec![Some(1)], false, None)]
#[case::empty_mismatched_type(Scalar::Long(1), vec![], false, None)]
fn direct_column_in_list(
    #[case] value: Scalar,
    #[case] elements: Vec<Option<i32>>,
    #[case] inverted: bool,
    #[case] expected: Option<bool>,
) {
    let elements = elements
        .into_iter()
        .map(|v| v.map_or(Scalar::Null(DataType::INTEGER), Scalar::Integer));
    let array = ArrayData::try_new(ArrayType::new(DataType::INTEGER, true), elements).unwrap();
    let pred = Pred::binary(
        BinaryPredicateOp::In,
        col!("value"),
        lit(Scalar::Array(array)),
    );
    let pred = if inverted { Pred::not(pred) } else { pred };
    let evaluator = DefaultKernelPredicateEvaluator::from(value);
    assert_eq!(evaluator.eval(&pred), expected);
}

#[test]
fn in_literal_left_and_non_array_right_remain_unsupported() {
    let evaluator = DefaultKernelPredicateEvaluator::from(Scalar::Integer(1));
    let left_literal = Pred::binary(BinaryPredicateOp::In, lit(1), col!("list"));
    let right_scalar = Pred::binary(BinaryPredicateOp::In, col!("value"), lit(1));
    assert_eq!(evaluator.eval(&left_literal), None);
    assert_eq!(evaluator.eval(&right_scalar), None);
}

#[test]
fn in_sql_where_null_and_empty_list() {
    let evaluator = DefaultKernelPredicateEvaluator::from(Scalar::Null(DataType::INTEGER));
    let array = |values| {
        Scalar::Array(ArrayData::try_new(ArrayType::new(DataType::INTEGER, false), values).unwrap())
    };
    let nonempty = Pred::binary(BinaryPredicateOp::In, col!("value"), lit(array(vec![1])));
    let empty = Pred::binary(BinaryPredicateOp::In, col!("value"), lit(array(vec![])));
    assert_eq!(evaluator.eval_sql_where(&nonempty), Some(false));
    assert_eq!(evaluator.eval_sql_where(&Pred::not(nonempty)), Some(false));
    assert_eq!(evaluator.eval_sql_where(&empty), Some(false));
    assert_eq!(evaluator.eval_sql_where(&Pred::not(empty)), Some(true));
}

#[rstest::rstest]
#[case::string_to_integer_succeeds(
    Scalar::String("42".to_string()),
    DataType::INTEGER,
    Some(Scalar::Integer(42))
)]
#[case::string_to_integer_failure_is_null(
    Scalar::String("not an integer".to_string()),
    DataType::INTEGER,
    Some(Scalar::Null(DataType::INTEGER))
)]
#[case::identity_passthrough(Scalar::Long(42), DataType::LONG, Some(Scalar::Long(42)))]
#[case::null_source_uses_target_type(
    Scalar::Null(DataType::STRING),
    DataType::INTEGER,
    Some(Scalar::Null(DataType::INTEGER))
)]
#[case::unsupported_pair(Scalar::Long(42), DataType::INTEGER, None)]
fn test_cast_scalar(
    #[case] value: Scalar,
    #[case] target: DataType,
    #[case] expected: Option<Scalar>,
) {
    assert_eq!(cast_scalar(value, &target), expected);
}

#[rstest::rstest]
#[case::bool_true_not_inverted(Scalar::Boolean(true), false, Some(true))]
#[case::bool_true_inverted(Scalar::Boolean(true), true, Some(false))]
#[case::bool_false_not_inverted(Scalar::Boolean(false), false, Some(false))]
#[case::bool_false_inverted(Scalar::Boolean(false), true, Some(true))]
#[case::long_not_inverted(Scalar::Long(1), false, None)]
#[case::long_inverted(Scalar::Long(1), true, None)]
#[case::null_boolean_not_inverted(Scalar::Null(DataType::BOOLEAN), false, None)]
#[case::null_boolean_inverted(Scalar::Null(DataType::BOOLEAN), true, None)]
#[case::null_long_not_inverted(Scalar::Null(DataType::LONG), false, None)]
#[case::null_long_inverted(Scalar::Null(DataType::LONG), true, None)]
fn test_default_eval_scalar(
    #[case] value: Scalar,
    #[case] inverted: bool,
    #[case] expect: Option<bool>,
) {
    assert_eq!(
        KernelPredicateEvaluatorDefaults::eval_pred_scalar(&value, inverted),
        expect,
        "value: {value:?} inverted: {inverted}"
    );
}

// verifies that partial orderings behave as expected for all Scalar types
#[test]
fn test_default_partial_cmp_scalars() {
    use Ordering::*;
    use Scalar::*;

    let smaller_values = &[
        Integer(1),
        Long(1),
        Short(1),
        Byte(1),
        Float(1.0),
        Double(1.0),
        String("1".into()),
        Boolean(false),
        Timestamp(1),
        TimestampNtz(1),
        Date(1),
        Binary(vec![1]),
        Scalar::decimal(1, 10, 10).unwrap(),
        Null(DataType::LONG),
        Struct(StructData::try_new(schema_ref! {}, vec![]).unwrap()),
        Array(ArrayData::try_new(ArrayType::new(DataType::LONG, false), &[] as &[i64]).unwrap()),
    ];
    let larger_values = &[
        Integer(10),
        Long(10),
        Short(10),
        Byte(10),
        Float(10.0),
        Double(10.0),
        String("10".into()),
        Boolean(true),
        Timestamp(10),
        TimestampNtz(10),
        Date(10),
        Binary(vec![10]),
        Scalar::decimal(10, 10, 10).unwrap(),
        Null(DataType::LONG),
        Struct(StructData::try_new(schema_ref! {}, vec![]).unwrap()),
        Array(ArrayData::try_new(ArrayType::new(DataType::LONG, false), &[] as &[i64]).unwrap()),
    ];

    // scalars of different types are always incomparable
    let compare = KernelPredicateEvaluatorDefaults::partial_cmp_scalars;
    for (i, a) in smaller_values.iter().enumerate() {
        for b in smaller_values.iter().skip(i + 1) {
            for op in [Less, Equal, Greater] {
                for inverted in [true, false] {
                    assert!(
                        compare(op, a, b, inverted).is_none(),
                        "{:?} should not be comparable to {:?}",
                        a.data_type(),
                        b.data_type()
                    );
                }
            }
        }
    }

    let expect_if_comparable_type = |s: &_, expect| match s {
        Null(_) | Struct(_) | Array(_) => None,
        _ => Some(expect),
    };

    // Test same-type comparisons where a == b
    for (a, b) in smaller_values.iter().zip(smaller_values) {
        for inverted in [true, false] {
            expect_eq!(
                compare(Less, a, b, inverted),
                expect_if_comparable_type(a, inverted),
                "{a:?} < {b:?} (inverted: {inverted})"
            );

            expect_eq!(
                compare(Equal, a, b, inverted),
                expect_if_comparable_type(a, !inverted),
                "{a:?} == {b:?} (inverted: {inverted})"
            );

            expect_eq!(
                compare(Greater, a, b, inverted),
                expect_if_comparable_type(a, inverted),
                "{a:?} > {b:?} (inverted: {inverted})"
            );
        }
    }

    // Test same-type comparisons where a < b
    for (a, b) in smaller_values.iter().zip(larger_values) {
        for inverted in [true, false] {
            expect_eq!(
                compare(Less, a, b, inverted),
                expect_if_comparable_type(a, !inverted),
                "{a:?} < {b:?} (inverted: {inverted})"
            );

            expect_eq!(
                compare(Equal, a, b, inverted),
                expect_if_comparable_type(a, inverted),
                "{a:?} == {b:?} (inverted: {inverted})"
            );

            expect_eq!(
                compare(Greater, a, b, inverted),
                expect_if_comparable_type(a, inverted),
                "{a:?} < {b:?} (inverted: {inverted})"
            );

            expect_eq!(
                compare(Less, b, a, inverted),
                expect_if_comparable_type(a, inverted),
                "{b:?} < {a:?} (inverted: {inverted})"
            );

            expect_eq!(
                compare(Equal, b, a, inverted),
                expect_if_comparable_type(a, inverted),
                "{b:?} == {a:?} (inverted: {inverted})"
            );

            expect_eq!(
                compare(Greater, b, a, inverted),
                expect_if_comparable_type(a, !inverted),
                "{b:?} < {a:?} (inverted: {inverted})"
            );
        }
    }
}

#[test]
fn test_default_scalar_arithmetic() {
    use Scalar::*;
    let left = &[Byte(2), Short(200), Integer(20000), Long(2000000)];
    let right = &[Byte(3), Short(30), Integer(3000), Long(300000)];
    let expected = [
        (Byte(5), Byte(-1), Byte(6), Byte(0)),
        (Short(230), Short(170), Short(6000), Short(6)),
        (
            Integer(23000),
            Integer(17000),
            Integer(60000000),
            Integer(6),
        ),
        (Long(2300000), Long(1700000), Long(600000000000), Long(6)),
    ];

    let filter = DefaultKernelPredicateEvaluator::from(Scalar::from(1));
    for ((l, r), (add, sub, mul, div)) in left.iter().zip(right).zip(expected) {
        expect_eq!(
            filter.eval_expr(&(lit(l.clone()) + lit(r.clone()))),
            Some(add),
            "add({l:?}, {r:?})"
        );
        expect_eq!(
            filter.eval_expr(&(lit(l.clone()) - lit(r.clone()))),
            Some(sub),
            "sub({l:?}, {r:?})"
        );
        expect_eq!(
            filter.eval_expr(&(lit(l.clone()) * lit(r.clone()))),
            Some(mul),
            "mul({l:?}, {r:?})"
        );
        expect_eq!(
            filter.eval_expr(&(lit(l.clone()) / lit(r.clone()))),
            Some(div),
            "div({l:?}, {r:?})"
        );
    }

    // Invalid type combinations
    expect_eq!(
        filter.eval_expr(&(lit("hi") + lit("ho"))),
        None,
        "add(string, string)"
    );
    expect_eq!(
        filter.eval_expr(&(lit(1i8) + lit(1i64))),
        None,
        "add(byte, long)"
    );
    expect_eq!(
        filter.eval_expr(&(lit(1i8) - lit(1i64))),
        None,
        "sub(byte, long)"
    );
    expect_eq!(
        filter.eval_expr(&(lit(1i8) * lit(1i64))),
        None,
        "mul(byte, long)"
    );
    expect_eq!(
        filter.eval_expr(&(lit(1i8) / lit(1i64))),
        None,
        "div(byte, long)"
    );

    // Addition overflow
    let args = [
        (Byte(i8::MAX), Byte(1)),
        (Short(i16::MAX), Short(1)),
        (Integer(i32::MAX), Integer(1)),
        (Long(i64::MAX), Long(1)),
    ];
    for (l, r) in args {
        expect_eq!(
            filter.eval_expr(&(lit(l.clone()) + lit(r.clone()))),
            None,
            "add({l:?}, {r:?})"
        );
    }

    // Subtraction overflow
    let args = [
        (Byte(i8::MIN), Byte(1)),
        (Short(i16::MIN), Short(1)),
        (Integer(i32::MIN), Integer(1)),
        (Long(i64::MIN), Long(1)),
    ];
    for (l, r) in args {
        expect_eq!(
            filter.eval_expr(&(lit(l.clone()) - lit(r.clone()))),
            None,
            "sub({l:?}, {r:?})"
        );
    }

    // Multiplication overflow
    let args = [
        Byte(i8::MAX),
        Short(i16::MAX),
        Integer(i32::MAX),
        Long(i64::MAX),
    ];
    for arg in args {
        expect_eq!(
            filter.eval_expr(&(lit(arg.clone()) * lit(arg.clone()))),
            None,
            "mul({arg:?}, {arg:?})"
        );
    }

    // Division overflow
    let args = [
        (Byte(i8::MAX), Byte(0)),
        (Short(i16::MAX), Short(0)),
        (Integer(i32::MAX), Integer(0)),
        (Long(i64::MAX), Long(0)),
    ];
    for (l, r) in args {
        expect_eq!(
            filter.eval_expr(&(lit(l.clone()) / lit(r.clone()))),
            None,
            "div({l:?}, {r:?})"
        );
    }
}

// Verifies that eval_binary_scalars uses partial_cmp_scalars correctly
#[test]
fn test_eval_binary_scalars() {
    use BinaryPredicateOp::*;
    let smaller_value = Scalar::Long(1);
    let larger_value = Scalar::Long(10);
    for inverted in [true, false] {
        let compare = KernelPredicateEvaluatorDefaults::eval_pred_binary_scalars;
        expect_eq!(
            compare(Equal, &smaller_value, &smaller_value, inverted),
            Some(!inverted),
            "{smaller_value} == {smaller_value} (inverted: {inverted})"
        );
        expect_eq!(
            compare(Equal, &smaller_value, &larger_value, inverted),
            Some(inverted),
            "{smaller_value} == {larger_value} (inverted: {inverted})"
        );

        expect_eq!(
            compare(LessThan, &smaller_value, &smaller_value, inverted),
            Some(inverted),
            "{smaller_value} < {smaller_value} (inverted: {inverted})"
        );
        expect_eq!(
            compare(LessThan, &smaller_value, &larger_value, inverted),
            Some(!inverted),
            "{smaller_value} < {larger_value} (inverted: {inverted})"
        );

        expect_eq!(
            compare(GreaterThan, &smaller_value, &smaller_value, inverted),
            Some(inverted),
            "{smaller_value} > {smaller_value} (inverted: {inverted})"
        );
        expect_eq!(
            compare(GreaterThan, &smaller_value, &larger_value, inverted),
            Some(inverted),
            "{smaller_value} > {larger_value} (inverted: {inverted})"
        );
    }
}

// NOTE: We're testing routing here -- the actual comparisons are already validated by
// test_eval_binary_scalars.
#[test]
fn test_eval_binary_columns() {
    let columns = HashMap::from_iter(vec![
        (column_name!("x"), Scalar::from(1)),
        (column_name!("y"), Scalar::from(10)),
    ]);
    let filter = DefaultKernelPredicateEvaluator::from(columns);
    let x = col!("x");
    let y = col!("y");
    for inverted in [true, false] {
        assert_eq!(
            filter.eval_pred_binary(BinaryPredicateOp::Equal, &x, &y, inverted),
            Some(inverted),
            "x = y (inverted: {inverted})"
        );
        assert_eq!(
            filter.eval_pred_binary(BinaryPredicateOp::Equal, &x, &x, inverted),
            Some(!inverted),
            "x = x (inverted: {inverted})"
        );
    }
}

#[test]
fn test_eval_junction() {
    let test_cases: Vec<(&[_], _, _)> = vec![
        // input, AND expect, OR expect
        (&[], Some(true), Some(false)),
        (&[Some(true)], Some(true), Some(true)),
        (&[Some(false)], Some(false), Some(false)),
        (&[None], None, None),
        (&[Some(true), Some(false)], Some(false), Some(true)),
        (&[Some(false), Some(true)], Some(false), Some(true)),
        (&[Some(true), None], None, Some(true)),
        (&[None, Some(true)], None, Some(true)),
        (&[Some(false), None], Some(false), None),
        (&[None, Some(false)], Some(false), None),
        (&[None, Some(false), Some(true)], Some(false), Some(true)),
        (&[None, Some(true), Some(false)], Some(false), Some(true)),
        (&[Some(false), None, Some(true)], Some(false), Some(true)),
        (&[Some(true), None, Some(false)], Some(false), Some(true)),
        (&[Some(false), Some(true), None], Some(false), Some(true)),
        (&[Some(true), Some(false), None], Some(false), Some(true)),
    ];
    let filter = DefaultKernelPredicateEvaluator::from(UnimplementedColumnResolver);
    for (inputs, expect_and, expect_or) in test_cases.iter() {
        let inputs: Vec<_> = inputs
            .iter()
            .cloned()
            .map(|v| match v {
                Some(v) => Pred::literal(v),
                None => Pred::NULL,
            })
            .collect();
        for inverted in [true, false] {
            let invert_if_needed = |v: &Option<_>| v.map(|v| v != inverted);
            expect_eq!(
                filter.eval_pred_junction(JunctionPredicateOp::And, &inputs, inverted),
                invert_if_needed(expect_and),
                "AND({inputs:?}) (inverted: {inverted})"
            );
            expect_eq!(
                filter.eval_pred_junction(JunctionPredicateOp::Or, &inputs, inverted),
                invert_if_needed(expect_or),
                "OR({inputs:?}) (inverted: {inverted})"
            );
        }
    }
}

#[rstest::rstest]
#[case::bool_true(Scalar::from(true), Some(true))]
#[case::bool_false(Scalar::from(false), Some(false))]
#[case::null_boolean(Scalar::Null(DataType::BOOLEAN), None)]
#[case::long(Scalar::from(1), None)]
fn test_eval_column(
    #[case] input: Scalar,
    #[case] expect: Option<bool>,
    #[values(true, false)] inverted: bool,
) {
    let col = &column_name!("x");
    let filter = DefaultKernelPredicateEvaluator::from(input.clone());
    expect_eq!(
        filter.eval_pred_column(col, inverted),
        expect.map(|v| v != inverted),
        "{input:?} (inverted: {inverted})"
    );
}

#[rstest::rstest]
#[case::bool_true(Scalar::Boolean(true), Some(false))]
#[case::bool_false(Scalar::Boolean(false), Some(true))]
#[case::null_boolean(Scalar::Null(DataType::BOOLEAN), None)]
#[case::long(Scalar::Long(1), None)]
fn test_eval_not(
    #[case] input: Scalar,
    #[case] expect: Option<bool>,
    #[values(true, false)] inverted: bool,
) {
    let filter = DefaultKernelPredicateEvaluator::from(UnimplementedColumnResolver);
    let input = Pred::from_expr(input);
    expect_eq!(
        filter.eval_pred_not(&input, inverted),
        expect.map(|v| v != inverted),
        "NOT({input:?}) (inverted: {inverted})"
    );
}

#[test]
fn test_eval_is_null() {
    use crate::expressions::UnaryPredicateOp::IsNull;
    let expr = col!("x");
    let filter = DefaultKernelPredicateEvaluator::from(Scalar::from(1));
    expect_eq!(
        filter.eval_pred_unary(IsNull, &expr, true),
        Some(true),
        "x IS NOT NULL"
    );
    expect_eq!(
        filter.eval_pred_unary(IsNull, &expr, false),
        Some(false),
        "x IS NULL"
    );

    let expr = lit(1);
    expect_eq!(
        filter.eval_pred_unary(IsNull, &expr, true),
        Some(true),
        "1 IS NOT NULL"
    );
    expect_eq!(
        filter.eval_pred_unary(IsNull, &expr, false),
        Some(false),
        "1 IS NULL"
    );
}

#[test]
fn test_eval_distinct() {
    let one = &Scalar::from(1);
    let two = &Scalar::from(2);
    let null = &Scalar::Null(DataType::INTEGER);
    let filter = DefaultKernelPredicateEvaluator::from(one.clone());
    let col = &column_name!("x");
    expect_eq!(
        filter.eval_pred_distinct(col, one, true),
        Some(true),
        "NOT DISTINCT(x, 1) (x = 1)"
    );
    expect_eq!(
        filter.eval_pred_distinct(col, one, false),
        Some(false),
        "DISTINCT(x, 1) (x = 1)"
    );
    expect_eq!(
        filter.eval_pred_distinct(col, two, true),
        Some(false),
        "NOT DISTINCT(x, 2) (x = 1)"
    );
    expect_eq!(
        filter.eval_pred_distinct(col, two, false),
        Some(true),
        "DISTINCT(x, 2) (x = 1)"
    );
    expect_eq!(
        filter.eval_pred_distinct(col, null, true),
        Some(false),
        "NOT DISTINCT(x, NULL) (x = 1)"
    );
    expect_eq!(
        filter.eval_pred_distinct(col, null, false),
        Some(true),
        "DISTINCT(x, NULL) (x = 1)"
    );

    let filter = DefaultKernelPredicateEvaluator::from(null.clone());
    expect_eq!(
        filter.eval_pred_distinct(col, one, true),
        Some(false),
        "NOT DISTINCT(x, 1) (x = NULL)"
    );
    expect_eq!(
        filter.eval_pred_distinct(col, one, false),
        Some(true),
        "DISTINCT(x, 1) (x = NULL)"
    );
    expect_eq!(
        filter.eval_pred_distinct(col, null, true),
        Some(true),
        "NOT DISTINCT(x, NULL) (x = NULL)"
    );
    expect_eq!(
        filter.eval_pred_distinct(col, null, false),
        Some(false),
        "DISTINCT(x, NULL) (x = NULL)"
    );
}

#[test]
fn test_default_evaluator_resolves_column_then_casts_and_compares() {
    let col = column_name!("x");
    let filter = DefaultKernelPredicateEvaluator::from(HashMap::from([(
        col.clone(),
        Scalar::String("10".to_string()),
    )]));

    assert_eq!(
        filter.eval_pred_cast(
            BinaryPredicateOp::LessThan,
            &col,
            &DataType::INTEGER,
            &Scalar::Integer(20),
            false,
        ),
        Some(true)
    );
}

// NOTE: We're testing routing here -- the actual comparisons are already validated by
// test_eval_binary_scalars.
#[test]
fn eval_binary() {
    use crate::expressions::BinaryPredicateOp;

    let col = col!("x");
    let val = lit(10);
    let filter = DefaultKernelPredicateEvaluator::from(Scalar::from(1));

    for inverted in [true, false] {
        expect_eq!(
            filter.eval_pred_binary(BinaryPredicateOp::LessThan, &col, &val, inverted),
            Some(!inverted),
            "x < 10 (inverted: {inverted})"
        );
        expect_eq!(
            filter.eval_pred_binary(BinaryPredicateOp::Equal, &col, &val, inverted),
            Some(inverted),
            "x = 10 (inverted: {inverted})"
        );
        expect_eq!(
            filter.eval_pred_binary(BinaryPredicateOp::GreaterThan, &col, &val, inverted),
            Some(inverted),
            "x > 10 (inverted: {inverted})"
        );
        expect_eq!(
            filter.eval_pred_binary(BinaryPredicateOp::Distinct, &col, &val, inverted),
            Some(!inverted),
            "DISTINCT(x, 10) (inverted: {inverted})"
        );

        expect_eq!(
            filter.eval_pred_binary(BinaryPredicateOp::LessThan, &val, &col, inverted),
            Some(inverted),
            "10 < x (inverted: {inverted})"
        );
        expect_eq!(
            filter.eval_pred_binary(BinaryPredicateOp::Equal, &val, &col, inverted),
            Some(inverted),
            "10 = x (inverted: {inverted})"
        );
        expect_eq!(
            filter.eval_pred_binary(BinaryPredicateOp::GreaterThan, &val, &col, inverted),
            Some(!inverted),
            "10 > x (inverted: {inverted})"
        );
        expect_eq!(
            filter.eval_pred_binary(BinaryPredicateOp::Distinct, &val, &col, inverted),
            Some(!inverted),
            "DISTINCT(10, x) (inverted: {inverted})"
        );
    }
}

#[rstest::rstest]
#[case::less_than(BinaryPredicateOp::LessThan, false)]
#[case::greater_than(BinaryPredicateOp::GreaterThan, true)]
fn test_eval_binary_commutes_literal_and_cast_column(
    #[case] op: BinaryPredicateOp,
    #[case] expected: bool,
    #[values(false, true)] inverted: bool,
) {
    let val = lit(10);
    let cast_col = Expr::cast(col!("x"), DataType::INTEGER);
    let filter = DefaultKernelPredicateEvaluator::from(Scalar::String("1".to_string()));

    assert_eq!(
        filter.eval_pred_binary(op, &val, &cast_col, inverted),
        Some(expected != inverted)
    );
}

#[rstest::rstest]
fn test_has_uri_scheme_is_never_evaluated_for_skipping(
    #[values(lit("s3://b/a"), col!("location"))] expr: Expr,
    #[values(false, true)] inverted: bool,
) {
    let filter = DefaultKernelPredicateEvaluator::from(Scalar::from("s3://b/a"));
    assert_eq!(
        filter.eval_pred(&Pred::has_uri_scheme(expr), inverted),
        None
    );
}

#[rstest::rstest]
fn test_eval_binary_strict_cast_column_is_unknown(
    #[values(true, false)] cast_on_left: bool,
    #[values(
        BinaryPredicateOp::LessThan,
        BinaryPredicateOp::GreaterThan,
        BinaryPredicateOp::Equal
    )]
    op: BinaryPredicateOp,
) {
    let filter = DefaultKernelPredicateEvaluator::from(Scalar::String("1".to_string()));
    let strict = Expr::cast_strict(col!("x"), DataType::INTEGER);
    let val = lit(10);
    let (left, right) = if cast_on_left {
        (&strict, &val)
    } else {
        (&val, &strict)
    };
    assert_eq!(filter.eval_pred_binary(op, left, right, false), None);
}

#[rstest::rstest]
#[case::safe(Expr::cast(col!("x"), DataType::INTEGER), Some(Scalar::Integer(1)))]
#[case::strict(Expr::cast_strict(col!("x"), DataType::INTEGER), None)]
fn test_eval_expr_evaluates_only_safe_casts(#[case] expr: Expr, #[case] expected: Option<Scalar>) {
    let filter = DefaultKernelPredicateEvaluator::from(Scalar::String("1".to_string()));
    assert_eq!(filter.eval_expr(&expr), expected);
}

#[rstest::rstest]
#[case::column_and_literal(col!("m"), lit("a"))]
#[case::literal_and_column(lit("a"), col!("m"))]
#[case::cast_and_literal(Expr::cast(col!("m"), DataType::STRING), lit("a"))]
#[case::literal_and_cast(lit("a"), Expr::cast(col!("m"), DataType::STRING))]
#[case::literals(lit("a"), lit("a"))]
fn test_eval_map_has_key_operand_shapes(
    #[case] left: Expr,
    #[case] right: Expr,
    #[values(false, true)] inverted: bool,
) {
    let filter = DefaultKernelPredicateEvaluator::from(Scalar::String("1".to_string()));
    let result = filter.eval_pred_binary(BinaryPredicateOp::MapHasKey, &left, &right, inverted);
    assert_eq!(result, None);
}

#[test]
fn test_mumbling_bitmap_contains_is_never_evaluated_for_skipping() {
    let filter = DefaultKernelPredicateEvaluator::from(Scalar::Long(1));
    let pred = Pred::try_mumbling_bitmap_contains(encode_positions(&[1]), col!("pos")).unwrap();
    assert_eq!(filter.eval(&pred), None);
}

#[derive(Debug, PartialEq)]
struct OpaqueLessThanOp;
impl OpaqueLessThanOp {
    fn name(&self) -> &str {
        "less_than"
    }

    fn eval_expr_scalar(
        &self,
        eval_expr: &ScalarExpressionEvaluator<'_>,
        exprs: &[Expr],
        inverted: bool,
    ) -> Option<bool> {
        let [a, b] = exprs else {
            return None; // wrong arg count
        };
        KernelPredicateEvaluatorDefaults::eval_pred_binary_scalars(
            BinaryPredicateOp::LessThan,
            &eval_expr(a)?,
            &eval_expr(b)?,
            inverted,
        )
    }
}

impl OpaqueExpressionOp for OpaqueLessThanOp {
    fn name(&self) -> &str {
        self.name()
    }
    fn eval_expr_scalar(
        &self,
        eval_expr: &ScalarExpressionEvaluator<'_>,
        exprs: &[Expr],
    ) -> KernelResult<Scalar> {
        let result = match self.eval_expr_scalar(eval_expr, exprs, false) {
            Some(value) => Scalar::from(value),
            None => Scalar::Null(DataType::BOOLEAN),
        };
        Ok(result)
    }
}

impl OpaquePredicateOp for OpaqueLessThanOp {
    fn name(&self) -> &str {
        self.name()
    }
    fn eval_pred_scalar(
        &self,
        eval_expr: &ScalarExpressionEvaluator<'_>,
        _evaluator: &DirectPredicateEvaluator<'_>,
        exprs: &[Expr],
        inverted: bool,
    ) -> KernelResult<Option<bool>> {
        Ok(self.eval_expr_scalar(eval_expr, exprs, inverted))
    }

    fn eval_as_data_skipping_predicate(
        &self,
        evaluator: &DirectDataSkippingPredicateEvaluator<'_>,
        exprs: &[Expr],
        inverted: bool,
    ) -> Option<bool> {
        let (col, val, ord) = match exprs {
            [Expr::Column(col), Expr::Literal(val)] => (col, val, Ordering::Less),
            [Expr::Literal(val), Expr::Column(col)] => (col, val, Ordering::Greater),
            _ => return None,
        };
        evaluator.partial_cmp_min_stat(col, val, ord, inverted)
    }

    fn as_data_skipping_predicate(
        &self,
        evaluator: &IndirectDataSkippingPredicateEvaluator<'_>,
        exprs: &[Expr],
        inverted: bool,
    ) -> Option<Pred> {
        let (col, val, ord) = match exprs {
            [Expr::Column(col), Expr::Literal(val)] => (col, val, Ordering::Less),
            [Expr::Literal(val), Expr::Column(col)] => (col, val, Ordering::Greater),
            _ => return None,
        };

        // NOTE: `evaluator.partial_cmp_min`_stat returns `Pred::Binary`. That's fine, because we
        // have separate testing for the `eval_pred_scalar` path.
        evaluator.partial_cmp_min_stat(col, val, ord, inverted)
    }
}

struct MinStatsValue(Scalar);

impl ParquetStatsProvider for MinStatsValue {
    fn get_parquet_min_stat(&self, _col: &ColumnName, data_type: &DataType) -> Option<Scalar> {
        (self.0.data_type() == *data_type).then(|| self.0.clone())
    }

    fn get_parquet_max_stat(&self, _col: &ColumnName, _data_type: &DataType) -> Option<Scalar> {
        unimplemented!()
    }

    fn get_parquet_nullcount_stat(&self, _col: &ColumnName) -> Option<i64> {
        Some(0)
    }

    fn get_parquet_rowcount_stat(&self) -> Option<i64> {
        Some(1)
    }
}

#[test]
fn test_eval_opaque_simple() {
    let expr = Expr::opaque(OpaqueLessThanOp, vec![col!("x"), lit(10)]);
    let pred = Pred::opaque(OpaqueLessThanOp, vec![col!("x"), lit(10)]);
    let skipping_pred = as_data_skipping_predicate(&pred).unwrap();

    assert_eq!(expr, expr);
    assert_eq!(pred, pred);

    // Test direct expression and predicate eval, and indirect data skipping. The rewrite wraps
    // opaque predicates with `OR(NOT is_add, ...)`, so skipping assertions resolve `is_add`.
    let filter = DefaultKernelPredicateEvaluator::from(Scalar::from(1));
    assert_eq!(filter.eval_expr(&expr), Some(Scalar::from(true)), "x < 10");
    assert_eq!(filter.eval(&pred), Some(true), "x < 10");
    let filter = DefaultKernelPredicateEvaluator::from(IsAddResolver(Scalar::from(1), true));
    assert_eq!(filter.eval(&skipping_pred), Some(true), "x < 10");

    let filter = DefaultKernelPredicateEvaluator::from(Scalar::from(100));
    assert_eq!(filter.eval_expr(&expr), Some(Scalar::from(false)), "x < 10");
    assert_eq!(filter.eval(&pred), Some(false), "x < 10");
    let filter = DefaultKernelPredicateEvaluator::from(IsAddResolver(Scalar::from(100), true));
    assert_eq!(filter.eval(&skipping_pred), Some(false), "x < 10");

    // Remove-row guard: even when the stats would prune, a non-Add row must be kept -- the
    // opaque rewrite cannot drop Removes from log replay.
    let filter = DefaultKernelPredicateEvaluator::from(IsAddResolver(Scalar::from(100), false));
    assert_eq!(filter.eval(&skipping_pred), Some(true), "remove row kept");

    // Test direct data skipping
    let filter = MinStatsValue(Scalar::from(1));
    assert_eq!(filter.eval(&pred), Some(true), "x < 10");

    let filter = MinStatsValue(Scalar::from(100));
    assert_eq!(filter.eval(&pred), Some(false), "x < 10");

    // Verify round trip evaluation of pred -> expr -> pred
    let filter = DefaultKernelPredicateEvaluator::from(Scalar::from(1));
    let pred = Pred::from_expr(Expr::from(Pred::opaque(
        OpaqueLessThanOp,
        vec![col!("x"), lit(10)],
    )));
    assert_eq!(filter.eval(&pred), Some(true), "pred(expr(x < 10))");
}

#[derive(Debug, PartialEq)]
struct OpaqueAndOp;
impl OpaquePredicateOp for OpaqueAndOp {
    fn name(&self) -> &str {
        "and"
    }

    fn eval_pred_scalar(
        &self,
        _eval_expr: &ScalarExpressionEvaluator<'_>,
        evaluator: &DirectPredicateEvaluator<'_>,
        exprs: &[Expr],
        inverted: bool,
    ) -> KernelResult<Option<bool>> {
        let mut values = exprs
            .iter()
            .map(|expr| evaluator.eval_pred_expr(expr, inverted));
        Ok(evaluator.finish_eval_pred_junction(JunctionPredicateOp::And, &mut values, inverted))
    }

    fn eval_as_data_skipping_predicate(
        &self,
        evaluator: &DirectDataSkippingPredicateEvaluator<'_>,
        exprs: &[Expr],
        inverted: bool,
    ) -> Option<bool> {
        let mut values = exprs
            .iter()
            .map(|expr| evaluator.eval_pred_expr(expr, inverted));
        evaluator.finish_eval_pred_junction(JunctionPredicateOp::And, &mut values, inverted)
    }

    fn as_data_skipping_predicate(
        &self,
        evaluator: &IndirectDataSkippingPredicateEvaluator<'_>,
        exprs: &[Expr],
        inverted: bool,
    ) -> Option<Pred> {
        let mut values = exprs
            .iter()
            .map(|expr| evaluator.eval_pred_expr(expr, inverted));
        evaluator.finish_eval_pred_junction(JunctionPredicateOp::And, &mut values, inverted)
    }
}

struct OneStatsValue(Scalar);

impl ParquetStatsProvider for OneStatsValue {
    fn get_parquet_min_stat(&self, _col: &ColumnName, data_type: &DataType) -> Option<Scalar> {
        (self.0.data_type() == *data_type).then(|| self.0.clone())
    }

    fn get_parquet_max_stat(&self, _col: &ColumnName, data_type: &DataType) -> Option<Scalar> {
        (self.0.data_type() == *data_type).then(|| self.0.clone())
    }

    fn get_parquet_nullcount_stat(&self, _col: &ColumnName) -> Option<i64> {
        let nullcount = match self.0 {
            Scalar::Null(_) => 1,
            _ => 0,
        };
        Some(nullcount)
    }

    fn get_parquet_rowcount_stat(&self) -> Option<i64> {
        Some(1)
    }
}

#[test]
fn test_eval_opaque_predicate() {
    let pred = Pred::opaque(OpaqueAndOp, vec![col!("x"), lit(true)]);
    let skipping_pred = as_data_skipping_predicate(&pred).unwrap();

    // Direct evaluation works for any column type.
    let filter = DefaultKernelPredicateEvaluator::from(Scalar::from(true));
    assert_eq!(filter.eval(&pred), Some(true), "AND(x, TRUE)");

    let filter = DefaultKernelPredicateEvaluator::from(Scalar::from(false));
    assert_eq!(filter.eval(&pred), Some(false), "AND(x, TRUE)");

    let filter = DefaultKernelPredicateEvaluator::from(Scalar::Null(DataType::BOOLEAN));
    assert_eq!(filter.eval(&pred), None, "AND(x, TRUE)");

    // Indirect data skipping: `x` is Boolean and Boolean columns carry no min/max stats
    // per the Delta protocol (see `is_skipping_eligible_datatype`). The rewrite therefore
    // drops the `x` arm, leaving `AND(NULL, TRUE)` which evaluates to NULL for every filter.
    // The rewrite's `OR(NOT is_add, ...)` guard is transparent for Add rows (`is_add = true`).
    for value in [
        Scalar::from(true),
        Scalar::from(false),
        Scalar::Null(DataType::BOOLEAN),
    ] {
        assert_eq!(
            DefaultKernelPredicateEvaluator::from(IsAddResolver(value, true)).eval(&skipping_pred),
            None,
            "AND(x, TRUE) -- Boolean min/max unsupported"
        );
    }

    // Remove-row guard: non-Add rows are always kept by the rewritten predicate.
    assert_eq!(
        DefaultKernelPredicateEvaluator::from(IsAddResolver(Scalar::from(false), false))
            .eval(&skipping_pred),
        Some(true),
        "remove row kept"
    );

    // Direct evaluation through a `ParquetStatsProvider` still works because that path
    // doesn't go through min/max rewriting -- `OpaqueAndOp::eval_pred_scalar` evaluates
    // each arm directly against the provider.
    let filter = OneStatsValue(Scalar::from(true));
    assert_eq!(filter.eval(&pred), Some(true), "AND(x, TRUE)");

    let filter = OneStatsValue(Scalar::from(false));
    assert_eq!(filter.eval(&pred), Some(false), "AND(x, TRUE)");

    let filter = OneStatsValue(Scalar::Null(DataType::BOOLEAN));
    assert_eq!(filter.eval(&pred), None, "AND(x, TRUE)");
}

#[test]
fn test_eval_opaque_complex() {
    // A contrived example that uses an opaque predicate that references an opaque expression
    let complex_pred = Pred::and(
        Pred::from_expr(expr!(col("x") < true)),
        Pred::opaque(
            OpaqueLessThanOp,
            vec![
                col!("x"),
                Expr::opaque(OpaqueLessThanOp, vec![lit(2), lit(5)]),
            ],
        ),
    );

    // NOTE: The opaque expression does not support indirect data skipping for complex expression
    // inputs, so we end up with `AND(NULL, ...)` which is NULL unless another leg is FALSE.
    let complex_skipping_pred = as_data_skipping_predicate(&complex_pred).unwrap();

    let filter = DefaultKernelPredicateEvaluator::from(Scalar::from(false));
    assert_eq!(
        filter.eval(&complex_pred),
        Some(true),
        "AND(x < TRUE, x < (2 < 5))"
    );
    assert_eq!(
        filter.eval(&complex_skipping_pred),
        None,
        "AND(x < TRUE, x < (2 < 5))"
    );

    let filter = DefaultKernelPredicateEvaluator::from(Scalar::from(true));
    assert_eq!(
        filter.eval(&complex_pred),
        Some(false),
        "AND(x < TRUE, x < (2 < 5))"
    );
    // Post-fold, `x < TRUE` no longer produces a stats-based skipping arm because Boolean
    // columns carry no min/max stats per the Delta protocol. Combined with the already-NULL
    // opaque-expression arm, `complex_skipping_pred` evaluates to NULL for every filter.
    assert_eq!(
        filter.eval(&complex_skipping_pred),
        None,
        "AND(x < TRUE, x < (2 < 5)) -- Boolean min/max unsupported"
    );
}

#[test]
fn test_eval_unknown() {
    let filter = DefaultKernelPredicateEvaluator::from(Scalar::from(1));
    expect_eq!(filter.eval_expr(&Expr::unknown("unknown")), None, "UNKNOWN");
    expect_eq!(filter.eval(&Pred::unknown("unknown")), None, "UNKNOWN");
}

// NOTE: `None` is NOT equivalent to `Some(Scalar::Null)`
struct NullColumnResolver;
impl ResolveColumnAsScalar for NullColumnResolver {
    fn resolve_column(&self, _col: &ColumnName) -> Option<Scalar> {
        Some(Scalar::Null(DataType::INTEGER))
    }
}

#[test]
fn test_sql_where() {
    let col_pred = &column_pred!("x");
    const VAL: Scalar = Scalar::Integer(1);
    let null_filter = DefaultKernelPredicateEvaluator::from(NullColumnResolver);
    let empty_filter = DefaultKernelPredicateEvaluator::from(EmptyColumnResolver);

    for sentinel in [Pred::NULL, Pred::not(Pred::NULL)] {
        expect_eq!(empty_filter.eval_sql_where(&sentinel), None, "{sentinel}");
    }

    // Basic sanity check
    expect_eq!(
        null_filter.eval_sql_where(&Pred::from_expr(VAL)),
        None,
        "WHERE {VAL}"
    );
    expect_eq!(
        empty_filter.eval_sql_where(&Pred::from_expr(VAL)),
        None,
        "WHERE {VAL}"
    );

    expect_eq!(
        null_filter.eval_sql_where(col_pred),
        Some(false),
        "WHERE {col_pred}"
    );
    expect_eq!(
        empty_filter.eval_sql_where(col_pred),
        None,
        "WHERE {col_pred}"
    );

    // SQL eval does not modify behavior of IS NULL
    let pred = &Pred::from_expr(expr!(is_null(col("x"))));
    expect_eq!(null_filter.eval_sql_where(pred), Some(true), "{pred}");

    // NOT a gets skipped when NULL but not when missing
    let pred = &Pred::from_expr(expr!(not(col("x"))));
    expect_eq!(null_filter.eval_sql_where(pred), Some(false), "{pred}");
    expect_eq!(empty_filter.eval_sql_where(pred), None, "{pred}");

    // Injected NULL checks only short circuit if inputs are NULL
    let pred = &Pred::from_expr(expr!(false < true));
    expect_eq!(null_filter.eval_sql_where(pred), Some(true), "{pred}");
    expect_eq!(empty_filter.eval_sql_where(pred), Some(true), "{pred}");

    // Contrast normal vs SQL WHERE semantics - comparison
    let pred = &Pred::from_expr(expr!(col("x") < lit(VAL)));
    expect_eq!(null_filter.eval(pred), None, "{pred}");
    expect_eq!(null_filter.eval_sql_where(pred), Some(false), "{pred}");
    // NULL check produces NULL due to missing column
    expect_eq!(empty_filter.eval_sql_where(pred), None, "{pred}");

    let pred = &Pred::from_expr(expr!(lit(VAL) < col("x")));
    expect_eq!(null_filter.eval(pred), None, "{pred}");
    expect_eq!(null_filter.eval_sql_where(pred), Some(false), "{pred}");
    expect_eq!(empty_filter.eval_sql_where(pred), None, "{pred}");

    let pred = &Pred::from_expr(expr!(distinct(lit(VAL), col("x"))));
    expect_eq!(null_filter.eval(pred), Some(true), "{pred}");
    expect_eq!(null_filter.eval_sql_where(pred), Some(true), "{pred}");
    expect_eq!(empty_filter.eval_sql_where(pred), None, "{pred}");

    let pred = &Pred::from_expr(expr!(distinct(null(BOOLEAN), col("x"))));
    expect_eq!(null_filter.eval(pred), Some(false), "{pred}");
    expect_eq!(null_filter.eval_sql_where(pred), Some(false), "{pred}");
    expect_eq!(empty_filter.eval_sql_where(pred), None, "{pred}");

    // Contrast normal vs SQL WHERE semantics - comparison inside AND
    let pred = &Pred::from_expr(expr!(and(true, col("x") < lit(VAL))));
    expect_eq!(null_filter.eval(pred), None, "{pred}");
    expect_eq!(null_filter.eval_sql_where(pred), Some(false), "{pred}");
    expect_eq!(empty_filter.eval_sql_where(pred), None, "{pred}");

    // NULL literal is treated as unknown (not false) under eval_sql_where, so it does not
    // force static skipping. This prevents incorrect pruning when indirect data skipping
    // rewriters use NULL as a sentinel for unsupported predicate arms.
    let pred = &Pred::from_expr(expr!(and(null(BOOLEAN), col("x") < lit(VAL))));
    expect_eq!(null_filter.eval(pred), None, "{pred}");
    expect_eq!(null_filter.eval_sql_where(pred), Some(false), "{pred}");
    expect_eq!(empty_filter.eval_sql_where(pred), None, "{pred}");

    // Contrast normal vs. SQL WHERE semantics - comparison inside AND inside AND
    let pred = &Pred::from_expr(expr!(and(true, and(true, col("x") < lit(VAL)))));
    expect_eq!(null_filter.eval(pred), None, "{pred}");
    expect_eq!(null_filter.eval_sql_where(pred), Some(false), "{pred}");
    expect_eq!(empty_filter.eval_sql_where(pred), None, "{pred}");

    // Ditto for comparison inside OR inside AND
    let pred = &Pred::from_expr(expr!(or(false, and(true, col("x") < lit(VAL)))));
    expect_eq!(null_filter.eval(pred), None, "{pred}");
    expect_eq!(null_filter.eval_sql_where(pred), Some(false), "{pred}");
    expect_eq!(empty_filter.eval_sql_where(pred), None, "{pred}");
}

#[rstest::rstest]
fn test_eval_map_has_key(#[values(false, true)] inverted: bool) {
    let null_filter = DefaultKernelPredicateEvaluator::from(NullColumnResolver);
    let empty_filter = DefaultKernelPredicateEvaluator::from(EmptyColumnResolver);
    let maybe_not = |pred: Pred| if inverted { Pred::not(pred) } else { pred };

    let pred = maybe_not(Pred::map_has_key(col!("m"), lit("a")));
    let null_eval = null_filter.eval(&pred);
    assert_eq!(null_eval, None, "{pred}");
    let null_sql_where = null_filter.eval_sql_where(&pred);
    assert_eq!(null_sql_where, Some(false), "{pred}");
    let empty_sql_where = empty_filter.eval_sql_where(&pred);
    assert_eq!(empty_sql_where, None, "{pred}");

    let pred = maybe_not(Pred::map_has_key(col!("m"), null_lit(DataType::STRING)));
    let empty_sql_where = empty_filter.eval_sql_where(&pred);
    assert_eq!(empty_sql_where, Some(false), "{pred}");
}

// A NULL or unresolved WHEN leaves the whole CASE unknown during pruning.
#[rstest::rstest]
#[case::literal_true(Pred::TRUE, Some(true), Some(true))]
#[case::literal_false(Pred::FALSE, Some(false), Some(false))]
#[case::literal_null(Pred::NULL, None, None)]
#[case::not_null(Pred::not(Pred::NULL), None, None)]
#[case::column(column_pred!("flag"), Some(true), None)]
#[case::null_column(column_pred!("null_flag"), None, None)]
#[case::missing_column(column_pred!("missing"), None, None)]
#[case::non_boolean(column_pred!("a"), None, None)]
#[case::comparison(col!("a").gt(lit(1)), Some(true), None)]
#[case::null_comparison(col!("null_a").eq(lit(1)), None, None)]
#[case::null_and_true(Pred::and(Pred::NULL, Pred::TRUE), None, None)]
#[case::null_or_false(Pred::or(Pred::NULL, Pred::FALSE), None, None)]
#[case::not_null_and_false(Pred::not(Pred::and(Pred::NULL, Pred::FALSE)), Some(true), Some(true))]
#[case::not_null_or_false(Pred::not(Pred::or(Pred::NULL, Pred::FALSE)), None, None)]
#[case::missing_and_false(
    Pred::and(column_pred!("missing"), Pred::FALSE), Some(false), Some(false)
)]
#[case::missing_or_true(Pred::or(column_pred!("missing"), Pred::TRUE), Some(true), Some(true))]
#[case::missing_and_true(Pred::and(column_pred!("missing"), Pred::TRUE), None, None)]
#[case::missing_or_false(Pred::or(column_pred!("missing"), Pred::FALSE), None, None)]
#[case::unknown(Pred::unknown("unsupported"), None, None)]
#[case::nested_null_result(
    Pred::from_expr(Expr::case_when(
        [(Pred::TRUE, Pred::NULL.into())], lit(true),
    )), None, None
)]
#[case::nested_null_predicate(
    Pred::from_expr(Expr::case_when(
        [(Pred::TRUE, Pred::not(Pred::or(Pred::NULL, Pred::FALSE)).into())], lit(true),
    )), None, None
)]
#[case::cast_null_boolean(
    Pred::from_expr(Expr::cast(null_lit(DataType::STRING), DataType::BOOLEAN)),
    None,
    None
)]
#[case::cast_missing_boolean(
    Pred::from_expr(Expr::cast(col!("missing"), DataType::BOOLEAN)), None, None
)]
fn test_eval_case_when_conditions(
    #[case] condition: Pred,
    #[case] expected: Option<bool>,
    #[case] expected_static: Option<bool>,
    #[values(false, true)] inverted: bool,
) {
    let filter = DefaultKernelPredicateEvaluator::from(HashMap::from([
        (column_name!("flag"), Scalar::Boolean(true)),
        (column_name!("null_flag"), Scalar::Null(DataType::BOOLEAN)),
        (column_name!("a"), Scalar::Integer(2)),
        (column_name!("null_a"), Scalar::Null(DataType::INTEGER)),
    ]));
    let expr = Expr::case_when(
        [
            (condition, lit(true)),
            (Pred::TRUE, lit(false)),
            (Pred::unknown("unselected"), lit(true)),
        ],
        lit(false),
    );
    assert_eq!(filter.eval_expr(&expr), expected.map(Scalar::Boolean));
    let expected_pred = expected.map(|v| v != inverted);
    let expected_static = expected_static.map(|v| v != inverted);
    for pred in [
        Pred::from_expr(expr.clone()),
        expr.clone().eq(lit(true)),
        lit(true).eq(expr.clone()),
        expr.clone()
            .eq(Expr::case_when([(Pred::TRUE, lit(true))], lit(false))),
    ] {
        let skipping =
            as_data_skipping_predicate(&pred).and_then(|pred| filter.eval_pred(&pred, inverted));
        assert_eq!(
            (
                filter.eval_pred(&pred, inverted),
                filter.eval_pred_sql_where(&pred, inverted),
                OneStatsValue(Scalar::Integer(2)).eval_pred(&pred, inverted),
                skipping,
            ),
            (
                expected_pred,
                expected_pred,
                expected_static,
                expected_static
            ),
            "{pred}, inverted: {inverted}",
        );
    }
    assert_eq!(
        filter.eval_pred_unary(UnaryPredicateOp::IsNull, &expr, inverted),
        expected.map(|_| inverted),
    );
}

#[rstest::rstest]
#[case::literal(lit(10), Some(Scalar::Integer(10)), Some(false))]
#[case::column(col!("a"), Some(Scalar::Integer(2)), Some(false))]
#[case::null(
    null_lit(DataType::INTEGER),
    Some(Scalar::Null(DataType::INTEGER)),
    Some(true)
)]
#[case::null_boolean(
    null_lit(DataType::BOOLEAN),
    Some(Scalar::Null(DataType::BOOLEAN)),
    Some(true)
)]
#[case::missing_column(col!("missing"), None, None)]
#[case::unknown(Expr::unknown("selected"), None, None)]
#[case::arithmetic(lit(10) / col!("a"), Some(Scalar::Integer(5)), None)]
#[case::null_arithmetic(null_lit(DataType::INTEGER) + lit(1), None, None)]
#[case::invalid_arithmetic(lit(10) / lit(0), None, None)]
#[case::empty(
    Expr::CaseWhen(CaseWhenExpression::new([], lit(20))),
    Some(Scalar::Integer(20)), Some(false)
)]
#[case::nested(
    Expr::case_when(
        [(Pred::FALSE, lit(1) / lit(0))], lit(20),
    ),
    Some(Scalar::Integer(20)), Some(false),
)]
fn test_eval_case_when_results(
    #[case] result: Expr,
    #[case] expected: Option<Scalar>,
    #[case] expected_is_null: Option<bool>,
    #[values(false, true)] use_else: bool,
) {
    let filter = DefaultKernelPredicateEvaluator::from(HashMap::from([(
        column_name!("a"),
        Scalar::Integer(2),
    )]));
    let unselected = lit(1) / lit(0);
    let unselected = match expected.as_ref().map(Scalar::data_type) {
        Some(DataType::BOOLEAN) => unselected.eq(lit(0)).into(),
        _ => unselected,
    };
    let (then_expr, else_expr) = if use_else {
        (unselected, result)
    } else {
        (result, unselected)
    };
    let expr = Expr::case_when([(Pred::literal(!use_else), then_expr)], else_expr);
    assert_eq!(filter.eval_expr(&expr), expected);
    assert_eq!(filter.eval(&Pred::is_null(expr)), expected_is_null);
}
