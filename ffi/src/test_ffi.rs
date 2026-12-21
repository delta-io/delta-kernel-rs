//! Utility functions used for testing ffi code

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;

use delta_kernel::KernelResult;
use delta_kernel::expressions::{
    ArrayData, BinaryExpressionOp, BinaryPredicateOp, Expression as Expr,
    ExpressionStructPatchBuilder, MapData, MapToStructOptions, OpaqueExpressionOp,
    OpaquePredicateOp, Predicate as Pred, Scalar, ScalarExpressionEvaluator, StructData,
    UnaryExpressionOp, col, column_name, column_pred, expr, lit, null_lit,
};
use delta_kernel::kernel_predicates::{
    DirectDataSkippingPredicateEvaluator, DirectPredicateEvaluator,
    IndirectDataSkippingPredicateEvaluator,
};
use delta_kernel::schema::{
    ArrayType, DataType, IntervalDayToSecondType, IntervalYearToMonthType, MapType, schema_ref,
};

use crate::expressions::{SharedExpression, SharedPredicate};
use crate::handle::Handle;

#[derive(Debug, PartialEq)]
struct OpaqueTestOp(String);

impl OpaqueExpressionOp for OpaqueTestOp {
    fn name(&self) -> &str {
        &self.0
    }
    fn eval_expr_scalar(
        &self,
        _eval_expr: &ScalarExpressionEvaluator<'_>,
        _exprs: &[Expr],
    ) -> KernelResult<Scalar> {
        unimplemented!()
    }
}

impl OpaquePredicateOp for OpaqueTestOp {
    fn name(&self) -> &str {
        &self.0
    }

    fn eval_pred_scalar(
        &self,
        _eval_expr: &ScalarExpressionEvaluator<'_>,
        _evaluator: &DirectPredicateEvaluator<'_>,
        _exprs: &[Expr],
        _inverted: bool,
    ) -> KernelResult<Option<bool>> {
        unimplemented!()
    }

    fn eval_as_data_skipping_predicate(
        &self,
        _evaluator: &DirectDataSkippingPredicateEvaluator<'_>,
        _exprs: &[Expr],
        _inverted: bool,
    ) -> Option<bool> {
        unimplemented!()
    }

    fn as_data_skipping_predicate(
        &self,
        _evaluator: &IndirectDataSkippingPredicateEvaluator<'_>,
        _exprs: &[Expr],
        _inverted: bool,
    ) -> Option<Pred> {
        unimplemented!()
    }
}

/// Constructs a kernel expression that is passed back as a [`SharedExpression`] handle. The
/// expected output expression can be found in `ffi/tests/test_expression_visitor/expected.txt`.
///
/// # Safety
/// The caller is responsible for freeing the returned memory, either by calling
/// [`crate::expressions::free_kernel_expression`], or [`crate::handle::Handle::drop_handle`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn get_testing_kernel_expression() -> Handle<SharedExpression> {
    let array_type = ArrayType::new(
        DataType::Primitive(delta_kernel::schema::PrimitiveType::Short),
        false,
    );
    let array_data =
        ArrayData::try_new(array_type.clone(), vec![Scalar::Short(5), Scalar::Short(0)]).unwrap();

    let map_type = MapType::new(DataType::STRING, DataType::STRING, false);
    let map_data = MapData::try_new(
        map_type.clone(),
        [
            ("key1".to_string(), "val1".to_string()),
            ("key2".to_string(), "val2".to_string()),
        ],
    )
    .unwrap();

    let nested_schema = schema_ref! {
        not_null "a": INTEGER,
        not_null "b": (array_type),
    };
    let nested_values = vec![Scalar::Integer(500), Scalar::Array(array_data.clone())];
    let nested_struct = StructData::try_new(Arc::clone(&nested_schema), nested_values).unwrap();

    let top_level_struct = StructData::try_new(
        schema_ref! { nullable "top": (nested_schema) },
        vec![Scalar::Struct(nested_struct)],
    )
    .unwrap();

    // NOTE: This convoluted example cannot directly use nested builder helpers, because the fields
    // of `foo.bar.baz` are hoisted up as the new top-level columns while the original top-level
    // struct becomes a child of `foo.bar.baz`, inserted after `a`. Which means a hypothetical child
    // `t` of `foo.bar.baz` will appear twice in the output (as `foo.bar.baz.t` and also as `t`).
    let nested_patch = ExpressionStructPatchBuilder::new()
        .drop("gone")
        .replace("stub", lit("replaced"))
        .insert_after("x", lit(true))
        .insert_after("y", lit(false));
    let top_level_patch = ExpressionStructPatchBuilder::new_nested(column_name!("foo.bar.baz"))
        .drop("dropme")
        .replace("replaceme", lit(42))
        .prepend(lit("prepended"))
        .insert_after("a", lit("first"))
        .insert_after("a", Expr::struct_patch(nested_patch).unwrap())
        .insert_after("a", lit("third"))
        .append(lit("appended"));
    let empty_nested_patch = ExpressionStructPatchBuilder::new_nested(column_name!("empty.nested"));

    let mut sub_exprs = vec![
        col!("col"),
        lit(i8::MAX),
        lit(i8::MIN),
        lit(f32::MAX),
        lit(f32::MIN),
        lit(f64::MAX),
        lit(f64::MIN),
        lit(i32::MAX),
        lit(i32::MIN),
        lit(i64::MAX),
        lit(i64::MIN),
        lit("hello expressions"),
        lit(true),
        lit(false),
        lit(Scalar::Timestamp(50)),
        lit(Scalar::TimestampNtz(100)),
        lit(Scalar::Date(32)),
        lit(0x0000deadbeefcafeu64.to_be_bytes().to_vec()),
        // Both the most and least significant u64 of the Decimal value will be 1
        lit(Scalar::decimal((1i128 << 64) + 1, 20, 3).unwrap()),
        null_lit(DataType::SHORT),
        lit(top_level_struct),
        Expr::struct_patch(top_level_patch).unwrap(),
        Expr::struct_patch(ExpressionStructPatchBuilder::new()).unwrap(),
        Expr::struct_patch(empty_nested_patch).unwrap(),
        lit(array_data),
        lit(map_data),
        Expr::struct_from([lit(5_i32), lit(20_i64)]),
        Expr::opaque(OpaqueTestOp("foo".to_string()), vec![lit(42), lit(1.111)]),
        Expr::unknown("mystery"),
        Expr::unary(UnaryExpressionOp::UriEncodeFileLocation, col!("location")),
        Expr::cast(col!("c"), DataType::INTEGER),
        Expr::cast_strict(col!("c"), DataType::INTEGER),
        col!("m").map_len(),
        Expr::map_to_struct(col!("pv"), MapToStructOptions::default()),
        Expr::map_to_struct(
            col!("pv"),
            MapToStructOptions::default().with_timestamp_timezone("America/Los_Angeles"),
        ),
        expr!(coalesce(col("col"), 0_i32)),
        Expr::array([lit(1_i32), lit(2_i32)]),
        Expr::case_when(
            [
                (column_pred!("flag"), lit(10_i32)),
                (column_pred!("other_flag"), lit(20_i32)),
            ],
            lit(30_i32),
        ),
        Expr::case_when(
            [(column_pred!("flag"), lit(10_i32))],
            null_lit(DataType::INTEGER),
        ),
        Expr::case_when([], lit(40_i32)),
    ];
    sub_exprs.extend(
        [
            BinaryExpressionOp::Divide,
            BinaryExpressionOp::Multiply,
            BinaryExpressionOp::Plus,
            BinaryExpressionOp::Minus,
        ]
        .into_iter()
        .map(|op| Expr::binary(op, lit(0), lit(0))),
    );

    Arc::new(Expr::struct_from(sub_exprs)).into()
}

/// Constructs a kernel predicate that is passed back as a [`SharedPredicate`] handle. The expected
/// output predicate can be found in `ffi/tests/test_predicate_visitor/expected.txt`.
///
/// # Safety
/// The caller is responsible for freeing the returned memory, either by calling
/// [`crate::expressions::free_kernel_predicate`], or [`crate::handle::Handle::drop_handle`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn get_testing_kernel_predicate() -> Handle<SharedPredicate> {
    let array_type = ArrayType::new(
        DataType::Primitive(delta_kernel::schema::PrimitiveType::Short),
        false,
    );
    let array_data =
        ArrayData::try_new(array_type.clone(), vec![Scalar::Short(5), Scalar::Short(0)]).unwrap();

    let mut sub_exprs = vec![
        column_pred!("col"),
        Pred::TRUE,
        Pred::FALSE,
        Pred::binary(
            BinaryPredicateOp::In,
            lit(10),
            Scalar::Array(array_data.clone()),
        ),
        Pred::not(Pred::binary(
            BinaryPredicateOp::In,
            lit(10),
            Scalar::Array(array_data),
        )),
        Pred::from_expr(expr!(or(5 == 10, 20 != 10))),
        Pred::from_expr(expr!(is_not_null(col("col")))),
        Pred::has_uri_scheme(col!("location")),
        Pred::map_has_key(col!("m"), lit("k")),
        Pred::opaque(OpaqueTestOp("bar".to_string()), vec![lit(42), lit(1.111)]),
        Pred::unknown("intrigue"),
        Pred::from_expr(Expr::case_when(
            [(column_pred!("flag"), lit(true))],
            lit(false),
        )),
    ];
    sub_exprs.extend(
        [
            Pred::eq,
            Pred::ne,
            Pred::lt,
            Pred::le,
            Pred::gt,
            Pred::ge,
            Pred::distinct,
        ]
        .into_iter()
        .map(|op_fn| op_fn(lit(0), lit(0))),
    );

    Arc::new(Pred::and_from(sub_exprs)).into()
}

/// Constructs a simple kernel expression using only primitive types for round-trip testing.
/// This expression only uses types that have full visitor support.
///
/// # Safety
/// The caller is responsible for freeing the returned memory.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn get_simple_testing_kernel_expression() -> Handle<SharedExpression> {
    let sub_exprs = vec![
        col!("simple_col"),
        lit(42i32),
        lit(100i64),
        lit(2.5f64), // Using 2.5 to avoid clippy::approx_constant warning
        lit(true),
        lit(false),
        lit("test string"),
        lit(Scalar::Date(19000)),
        lit(Scalar::Timestamp(1234567890)),
        lit(Scalar::TimestampNtz(9876543210)),
        lit(Scalar::interval_year_month(24, IntervalYearToMonthType::IntervalYear).unwrap()),
        lit(Scalar::interval_year_month(25, IntervalYearToMonthType::IntervalMonth).unwrap()),
        lit(
            Scalar::interval_year_month(-13, IntervalYearToMonthType::IntervalYearToMonth).unwrap(),
        ),
        lit(
            Scalar::interval_day_time(9_876_543_210, IntervalDayToSecondType::IntervalDayToSecond)
                .unwrap(),
        ),
        lit(
            Scalar::interval_day_time(86_400_000_000, IntervalDayToSecondType::IntervalDay)
                .unwrap(),
        ),
        lit(
            Scalar::interval_day_time(3_600_000_000, IntervalDayToSecondType::IntervalHour)
                .unwrap(),
        ),
        lit(
            Scalar::interval_day_time(60_000_000, IntervalDayToSecondType::IntervalMinute).unwrap(),
        ),
        lit(Scalar::interval_day_time(123_456, IntervalDayToSecondType::IntervalSecond).unwrap()),
        lit(
            Scalar::interval_day_time(90_000_000_000, IntervalDayToSecondType::IntervalDayToHour)
                .unwrap(),
        ),
        lit(Scalar::interval_day_time(
            86_460_000_000,
            IntervalDayToSecondType::IntervalDayToMinute,
        )
        .unwrap()),
        lit(Scalar::interval_day_time(
            86_400_000_001,
            IntervalDayToSecondType::IntervalDayToSecond,
        )
        .unwrap()),
        lit(Scalar::interval_day_time(
            3_660_000_000,
            IntervalDayToSecondType::IntervalHourToMinute,
        )
        .unwrap()),
        lit(Scalar::interval_day_time(
            3_600_000_001,
            IntervalDayToSecondType::IntervalHourToSecond,
        )
        .unwrap()),
        lit(
            Scalar::interval_day_time(60_000_001, IntervalDayToSecondType::IntervalMinuteToSecond)
                .unwrap(),
        ),
        null_lit(DataType::INTEGER),
        null_lit(DataType::decimal(10, 5).unwrap()),
        null_lit(DataType::INTERVAL_YEAR),
        null_lit(DataType::INTERVAL_MONTH),
        null_lit(DataType::INTERVAL_YEAR_MONTH),
        null_lit(DataType::INTERVAL_DAY),
        null_lit(DataType::INTERVAL_HOUR),
        null_lit(DataType::INTERVAL_MINUTE),
        null_lit(DataType::INTERVAL_SECOND),
        null_lit(DataType::INTERVAL_DAY_HOUR),
        null_lit(DataType::INTERVAL_DAY_MINUTE),
        null_lit(DataType::INTERVAL_DAY_TIME),
        null_lit(DataType::INTERVAL_HOUR_MINUTE),
        null_lit(DataType::INTERVAL_HOUR_SECOND),
        null_lit(DataType::INTERVAL_MINUTE_SECOND),
        Expr::binary(BinaryExpressionOp::Plus, lit(10), lit(20)),
        Expr::binary(BinaryExpressionOp::Minus, lit(50), lit(30)),
        Expr::binary(BinaryExpressionOp::Multiply, lit(5), lit(6)),
        Expr::binary(BinaryExpressionOp::Divide, lit(100), lit(4)),
        Expr::struct_from([lit(1_i32), lit(2_i64), lit(3.0_f64)]),
        Expr::map_to_struct(col!("partitionValues"), MapToStructOptions::default()),
        Expr::map_to_struct(
            col!("partitionValues"),
            MapToStructOptions::default().with_timestamp_timezone("America/Los_Angeles"),
        ),
    ];
    Arc::new(Expr::struct_from(sub_exprs)).into()
}

/// Constructs a reference column expression whose middle field name contains a literal period
/// (`a`, `b.c`, `d`). The C example builds the same column from a structured parts array and
/// checks it round-trips to this reference.
///
/// # Safety
/// The caller must free the returned handle with
/// [`crate::expressions::free_kernel_expression`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn get_testing_dotted_field_column() -> Handle<SharedExpression> {
    Arc::new(Expr::column(["a", "b.c", "d"])).into()
}

/// Constructs a simple kernel predicate using only primitive types for round-trip testing.
/// This predicate only uses types that have full visitor support.
///
/// # Safety
/// The caller is responsible for freeing the returned memory.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn get_simple_testing_kernel_predicate() -> Handle<SharedPredicate> {
    let sub_preds = vec![
        column_pred!("pred_col"),
        Pred::TRUE,
        Pred::FALSE,
        Pred::from_expr(expr!(10 == 10)),
        Pred::from_expr(expr!(5 != 10)),
        Pred::from_expr(expr!(5 < 10)),
        Pred::from_expr(expr!(10 <= 10)),
        Pred::from_expr(expr!(20 > 10)),
        Pred::from_expr(expr!(10 >= 10)),
        Pred::from_expr(expr!(distinct(1, 2))),
        Pred::from_expr(expr!(is_null(col("nullable_col")))),
        Pred::from_expr(expr!(is_not_null(col("nonnull_col")))),
        Pred::from_expr(expr!(not(false))),
        Pred::from_expr(expr!(or(1 == 1, 2 == 2))),
    ];
    Arc::new(Pred::and_from(sub_preds)).into()
}

/// Compare two kernel expressions for equality. Returns true if they are
/// structurally equal, false otherwise.
///
/// # Safety
/// Both expr1 and expr2 must be valid SharedExpression handles.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn expressions_are_equal(
    expr1: &Handle<SharedExpression>,
    expr2: &Handle<SharedExpression>,
) -> bool {
    let expr1: &Expr = unsafe { expr1.as_ref() };
    let expr2: &Expr = unsafe { expr2.as_ref() };
    expr1 == expr2
}

/// Compare two kernel predicates for equality. Returns true if they are
/// structurally equal, false otherwise.
///
/// # Safety
/// Both pred1 and pred2 must be valid SharedPredicate handles.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn predicates_are_equal(
    pred1: &Handle<SharedPredicate>,
    pred2: &Handle<SharedPredicate>,
) -> bool {
    let pred1: &Pred = unsafe { pred1.as_ref() };
    let pred2: &Pred = unsafe { pred2.as_ref() };
    pred1 == pred2
}
