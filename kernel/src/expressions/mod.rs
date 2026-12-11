//! Definitions and functions to create and manipulate kernel expressions

use std::collections::HashSet;
use std::fmt::{Debug, Display, Formatter};
use std::sync::Arc;

use bytes::Bytes;
use delta_kernel_derive::internal_api;
use derive_more::From;
use itertools::Itertools;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de, ser};

#[doc(hidden)]
pub use self::column_names::{__require_valid_simple_column_segment, column_expr};
pub use self::column_names::{
    ColumnName, col, column_expr_ref, column_name, column_pred, joined_column_expr,
    joined_column_name,
};
#[doc(inline)]
pub use self::macros::expr;
pub(crate) use self::scalars::MONTHS_PER_YEAR;
pub use self::scalars::{
    ArrayData, DecimalData, IntervalDayTimeData, IntervalYearMonthData, MapData, Scalar, StructData,
};
use crate::kernel_predicates::{
    DirectDataSkippingPredicateEvaluator, DirectPredicateEvaluator,
    IndirectDataSkippingPredicateEvaluator,
};
use crate::mumbling::MumblingBitmap;
use crate::schema::{MapType, SchemaRef};
pub use crate::struct_patch::{ExpressionFieldPatch, ExpressionStructPatch};
use crate::transforms::{ExpressionTransform, transform_output_type};
use crate::utils::CollectInto;
use crate::{DataType, DynPartialEq, KernelError, KernelResult};

mod column_names;
mod macros;
mod scalars;
#[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
pub(crate) mod struct_rows;
#[cfg(feature = "internal-api")]
pub use struct_rows::TryFromStructRows;
mod sql;
pub(crate) use self::sql::parse_sql;

pub type ExpressionRef = std::sync::Arc<Expression>;
pub type PredicateRef = std::sync::Arc<Predicate>;

/// Build an [`Expression::Literal`] from anything that converts into a [`Scalar`].
///
/// Concise alternative to [`Expression::literal`] for plan builders. Accepts the same value
/// types [`Scalar`] does (`i32`, `i64`, `&str`, `bool`, ...).
///
/// ```
/// use delta_kernel::expressions::lit;
/// let _zero = lit(0i64);
/// ```
pub fn lit(value: impl Into<Scalar>) -> Expression {
    Expression::literal(value)
}

/// Build a typed NULL [`Expression::Literal`].
///
/// Prefer this over `lit(Scalar::Null(...))`. Accepts anything convertible into a [`DataType`]
/// (including container types like [`StructType`](crate::schema::StructType)), so callers can
/// skip an explicit `DataType::from(...)` wrapper.
///
/// ```
/// # use delta_kernel::expressions::{lit, null_lit, Scalar};
/// # use delta_kernel::schema::DataType;
/// assert_eq!(
///     lit(Scalar::Null(DataType::LONG)),
///     null_lit(DataType::LONG),
/// );
/// ```
pub fn null_lit(data_type: impl Into<DataType>) -> Expression {
    Expression::Literal(Scalar::null(data_type))
}

/// A [`StructPatchBuilder`](crate::struct_patch::StructPatchBuilder) whose emitted items are
/// expressions, lowered into an [`ExpressionStructPatch`] that can be embedded in an
/// [`Expression`].
pub type ExpressionStructPatchBuilder = crate::struct_patch::StructPatchBuilder<ExpressionRef>;

////////////////////////////////////////////////////////////////////////
// Operators
////////////////////////////////////////////////////////////////////////

/// A unary predicate operator.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub enum UnaryPredicateOp {
    /// SQL `expr IS NULL`: `true` when the input is null and `false` otherwise, never null itself.
    /// A wrapping `NOT` inverts it to `IS NOT NULL`.
    IsNull,
    /// `true` when a STRING URI reference begins with a scheme followed by `:`, per
    /// [RFC 3986 section 3.1]: `ALPHA *( ALPHA / DIGIT / "+" / "-" / "." ) ":"`. Equivalent to
    /// `regexp_like(expr, '^[A-Za-z][A-Za-z0-9+.\-]*:')`. A reference without a scheme is
    /// relative. A NULL input yields NULL, and so does its `NOT`. Other input types are an error.
    ///
    /// ```text
    /// HAS_URI_SCHEME('s3://bucket/a b.parquet')  -- true
    /// HAS_URI_SCHEME('C:/data')                  -- true
    /// HAS_URI_SCHEME('data/a:b.parquet')         -- false
    /// HAS_URI_SCHEME('1abc:/a')                  -- false
    /// ```
    ///
    /// [RFC 3986 section 3.1]: https://datatracker.ietf.org/doc/html/rfc3986#section-3.1
    HasUriScheme,
}

/// A binary predicate operator.
///
/// The ordering and equality comparisons follow SQL three-valued logic, so a NULL operand yields
/// NULL rather than `false`. [`MapHasKey`](Self::MapHasKey) also yields NULL for a NULL operand.
/// [`Distinct`](Self::Distinct) and [`In`](Self::In) instead tolerate NULL and always answer
/// `true` or `false`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum BinaryPredicateOp {
    /// `left < right`.
    LessThan,
    /// `left > right`.
    GreaterThan,
    /// `left = right`.
    Equal,
    /// SQL `left IS DISTINCT FROM right`: null-safe inequality, treating NULL as an ordinary
    /// value. `DISTINCT(1, 1)` and `DISTINCT(NULL, NULL)` are `false`; `DISTINCT(NULL, 1)` is
    /// `true`.
    Distinct,
    /// SQL `left IN (elements)`: returns `false` when `left` is NULL. Otherwise, it returns `true`
    /// when `left` equals any element and `false` when none match. NULL elements never match.
    /// `left` must be a literal, and the elements are either a list-typed column or an
    /// [`Expression::Literal`] holding a [`Scalar::Array`], never a list of expressions or a
    /// subquery:
    ///
    /// ```sql
    /// 2 IN (1, 2, 3)         -- literal elements
    /// 2 IN (SELECT ...)      -- unsupported: no subquery form
    /// col IN (1, 2, 3)       -- unsupported: the left operand must be a literal
    /// ```
    ///
    /// Testing a literal against a list column is the shape data skipping uses, and it is the
    /// reason the operands sit this way around rather than the more familiar
    /// column-on-the-left form.
    In,
    /// `MAP_HAS_KEY(map, key)`: `true` when the map contains `key` and `false` otherwise. The
    /// left operand is a map and the right operand is a value of the map's key type. A NULL map or
    /// a NULL key yields NULL. An entry whose value is NULL still counts as present.
    ///
    /// Map keys must have a non-nested type. Keys compare with the same equality as
    /// [`Equal`](Self::Equal). A non-map left operand or a key of a different type is an error.
    MapHasKey,
}

/// A unary expression operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum UnaryExpressionOp {
    /// SQL `to_json(expr)`: encode a struct as a JSON object string, one string per row. The input
    /// must be a struct and the output is STRING. A NULL input row produces a NULL string rather
    /// than `"null"`. This is the inverse of [`ParseJsonExpression`] for every type except
    /// timestamps, whose sub-millisecond precision this operator discards unless
    /// `full_precision_timestamps` is set (see below).
    ///
    /// Nested structs and arrays encode as JSON objects and arrays. Binary encodes as lowercase
    /// hex rather than base64, two digits per byte in the order the bytes appear, so
    /// `{ b: 0xABCD, l: [1, 2], n: { z: 7 } }` becomes:
    ///
    /// ```text
    /// {"b":"abcd","l":[1,2],"n":{"z":7}}
    /// ```
    ///
    /// Timestamps must encode with exactly three fractional digits, truncated toward negative
    /// infinity, because kernel writes `add.stats` with this operator and [Per-file Statistics]
    /// truncates timestamp statistics down to milliseconds. TIMESTAMP takes a literal `Z` suffix
    /// and TIMESTAMP_NTZ takes no offset, so `{ ts: 2026-07-02T15:55:55.298677Z }` becomes
    /// `{"ts":"2026-07-02T15:55:55.298Z"}`. Emitting more digits, or rounding up, makes readers
    /// prune files that hold matching rows.
    ///
    /// When `full_precision_timestamps` is set, timestamps instead encode with exactly six
    /// fractional digits, so the same value becomes `{"ts":"2026-07-02T15:55:55.298677Z"}` and the
    /// operator is the exact inverse of [`ParseJsonExpression`].
    ///
    /// [Per-file Statistics]: https://github.com/delta-io/delta/blob/master/PROTOCOL.md#per-file-statistics
    ToJson {
        /// Encode timestamps with all six microsecond digits instead of three.
        full_precision_timestamps: bool,
    },
    /// Percent-encodes the path of a raw (unencoded) STRING URI reference per [RFC 3986]. Each
    /// character that may not appear literally in a path ([section 3.3]), such as space, `#`, `%`
    /// and `?`, becomes `%XX` ([section 2.1]), and a non-ASCII character becomes one `%XX` per
    /// byte of its UTF-8 encoding. All other characters, including `/`, `.`, `:` and `@`, are kept.
    ///
    /// When the reference begins with a scheme (see [`UnaryPredicateOp::HasUriScheme`]), its
    /// `scheme:` and any `//authority` (up to the next `/`) are kept verbatim. Existing `%XX`
    /// escapes are not recognized, so an already-encoded input is encoded again. The output is
    /// STRING, a NULL input yields NULL, and other input types are an error.
    ///
    /// ```text
    /// URI_ENCODE_FILE_LOCATION('data/a b.parquet')         -- 'data/a%20b.parquet'
    /// URI_ENCODE_FILE_LOCATION('s3://bucket/a#1.parquet')  -- 's3://bucket/a%231.parquet'
    /// URI_ENCODE_FILE_LOCATION('data/München')             -- 'data/M%C3%BCnchen'
    /// URI_ENCODE_FILE_LOCATION('data/a%20b.parquet')       -- 'data/a%2520b.parquet'
    /// ```
    ///
    /// [RFC 3986]: https://datatracker.ietf.org/doc/html/rfc3986
    /// [section 2.1]: https://datatracker.ietf.org/doc/html/rfc3986#section-2.1
    /// [section 3.3]: https://datatracker.ietf.org/doc/html/rfc3986#section-3.3
    // TODO(#2423): decide whether this keeps percent-encoding non-ASCII if `add.path` stops doing
    // so.
    UriEncodeFileLocation,
    /// `MAP_LEN(map)`: the number of entries in a map, as an INTEGER. A NULL map yields NULL. An
    /// empty map yields `0`. A non-map input is an error.
    MapLen,
}

impl UnaryExpressionOp {
    /// [`ToJson`](Self::ToJson) with timestamps truncated to milliseconds.
    pub const TO_JSON: Self = Self::ToJson {
        full_precision_timestamps: false,
    };
}

/// A binary arithmetic operator over two numeric operands.
///
/// Both operands share a numeric type and the result takes that type. Kernel inserts no implicit
/// casts, so widening a result (decimal precision or scale, for instance) needs an explicit
/// [`Expression::cast`] to match a declared output type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum BinaryExpressionOp {
    /// `left + right`.
    Plus,
    /// `left - right`.
    Minus,
    /// `left * right`.
    Multiply,
    /// `left / right`. A zero divisor never yields NULL.
    ///
    /// Integer operands divide truncating toward zero, and a zero divisor fails. Float operands
    /// follow IEEE 754: `+/-inf` for a non-zero numerator, `NaN` for `0.0 / 0.0`. In a dialect
    /// whose `/` is always fractional, the integer case is the other division operator:
    ///
    /// ```sql
    /// 7 DIV 2      -- 3, this operator over integers
    /// 7 / 2        -- 3.5, NOT this operator
    /// ```
    Divide,
}

/// A variadic expression operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum VariadicExpressionOp {
    /// SQL `COALESCE(exprs...)`: the first non-null argument value per row, or NULL when every
    /// argument is NULL. Requires at least one argument.
    ///
    /// For COALESCE expressions generated internally, Kernel guarantees that every argument has
    /// the same logical data type as the result. Engines may translate these expressions to native
    /// ANSI SQL COALESCE, including native type resolution and implicit casts, while preserving
    /// the result type and value semantics.
    ///
    /// Caller-constructed expressions may have different argument types if the evaluator supports
    /// implicit conversion to a common result type. The result has that type regardless of which
    /// argument supplies a value. Supported type combinations and conversions depend on the
    /// engine; an engine may require all arguments to have the same type. Callers that need
    /// portable expressions should use arguments with the same type.
    ///
    /// The Arrow evaluator used by the default engine does not insert implicit COALESCE
    /// conversions and requires evaluated argument arrays to have matching Arrow types.
    Coalesce,
    /// SQL `ARRAY(exprs...)`: an array built by evaluating each input per row, so
    /// `ARRAY(1, 1 + 2, my_int_col)` yields `[1, 3, <my_int_col value>]`. All inputs must share
    /// the same element type. Requires at least one element; the element type is inferred from
    /// the inputs.
    ///
    /// For static array literals whose elements are all compile-time constants, use
    /// [`Scalar::Array`] instead. The difference is that `Array` is evaluated at runtime, while
    /// `Scalar::Array` is evaluated at compile time.
    Array,
}

/// A junction (AND/OR) predicate operator over N child predicates.
///
/// Both use SQL three-valued (Kleene) logic, treating a NULL child as unknown rather than false: a
/// decisive child wins over a NULL sibling, so `AND` is `false` and `OR` is `true` despite the
/// NULL, and only an undecided junction yields NULL. [`Predicate::junction`] folds an empty
/// junction to its operator's identity, `true` for `AND` and `false` for `OR`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub enum JunctionPredicateOp {
    /// SQL `a AND b AND ...`: true when every child is true.
    And,
    /// SQL `a OR b OR ...`: true when any child is true.
    Or,
}

/// A kernel-supplied scalar expression evaluator which in particular can convert column references
/// (i.e. [`Expression::Column`]) to [`Scalar`] values. [`OpaqueExpressionOp::eval_expr_scalar`] and
/// [`OpaquePredicateOp::eval_pred_scalar`] rely on this evaluator.
///
/// If the evaluator produces `None`, it means kernel was unable to evaluate
/// the input expression. Otherwise, `Some(Scalar)` is the result of that evaluation (possibly
/// `Scalar::Null` if the output was NULL).
pub type ScalarExpressionEvaluator<'a> = dyn Fn(&Expression) -> Option<Scalar> + 'a;

/// An opaque expression operation (ie defined and implemented by the engine).
pub trait OpaqueExpressionOp: DynPartialEq + std::fmt::Debug {
    /// Succinctly identifies this op
    fn name(&self) -> &str;

    /// Attempts scalar evaluation of this opaque expression, e.g. for partition pruning.
    ///
    /// Implementations can evaluate the child expressions however they see fit, possibly by
    /// calling back to the provided [`ScalarExpressionEvaluator`],
    ///
    /// An output of `Err` indicates that this operation does not support scalar evaluation, or was
    /// invoked incorrectly (e.g. with the wrong number and/or types of arguments, None input,
    /// etc); the operation is disqualified from participating in partition pruning.
    ///
    /// `Ok(Scalar::Null)` means the operation actually produced a legitimately NULL result.
    fn eval_expr_scalar(
        &self,
        eval_expr: &ScalarExpressionEvaluator<'_>,
        exprs: &[Expression],
    ) -> KernelResult<Scalar>;
}

/// An opaque predicate operation (ie defined and implemented by the engine).
pub trait OpaquePredicateOp: DynPartialEq + std::fmt::Debug {
    /// Succinctly identifies this op
    fn name(&self) -> &str;

    /// Attempts scalar evaluation of this (possibly inverted) opaque predicate on behalf of a
    /// [`DirectPredicateEvaluator`], e.g. for partition pruning or to evaluate an opaque data
    /// skipping predicate produced previously by an [`IndirectDataSkippingPredicateEvaluator`].
    ///
    /// Implementations can evaluate the child expressions however they see fit, possibly by calling
    /// back to the provided [`ScalarExpressionEvaluator`] and/or [`DirectPredicateEvaluator`].
    ///
    /// An output of `Err` indicates that this operation does not support scalar evaluation, or was
    /// invoked incorrectly (e.g. wrong number and/or types of arguments, None input, etc); the
    /// operation is disqualified from participating in partition pruning and/or data skipping.
    ///
    /// `Ok(None)` means the operation actually produced a legitimately NULL output.
    fn eval_pred_scalar(
        &self,
        eval_expr: &ScalarExpressionEvaluator<'_>,
        eval_pred: &DirectPredicateEvaluator<'_>,
        exprs: &[Expression],
        inverted: bool,
    ) -> KernelResult<Option<bool>>;

    /// Evaluates this (possibly inverted) opaque predicate for data skipping on behalf of a
    /// [`DirectDataSkippingPredicateEvaluator`], e.g. for parquet row group skipping.
    ///
    /// Implementations can evaluate the child expressions however they see fit, possibly by
    /// calling back to the provided [`DirectDataSkippingPredicateEvaluator`].
    ///
    /// An output of `None` indicates that this operation does not support evaluation as a data
    /// skipping predicate, or was invoked incorrectly (e.g. wrong number and/or types of arguments,
    /// None input, etc.); the operation is disqualified from participating in row group skipping.
    fn eval_as_data_skipping_predicate(
        &self,
        evaluator: &DirectDataSkippingPredicateEvaluator<'_>,
        exprs: &[Expression],
        inverted: bool,
    ) -> Option<bool>;

    /// Converts this (possibly inverted) opaque predicate to a data skipping predicate on behalf of
    /// an [`IndirectDataSkippingPredicateEvaluator`], e.g. for stats-based file pruning.
    ///
    /// Implementations can transform the predicate and its child expressions however they see fit,
    /// possibly by calling back to the owning [`IndirectDataSkippingPredicateEvaluator`].
    ///
    /// An output of `None` indicates that this operation does not support conversion to a data
    /// skipping predicate, or was invoked incorrectly (e.g. wrong number and/or types of arguments,
    /// None input, etc.); the operation is disqualified from participating in file pruning.
    //
    // NOTE: It would be nicer if this method could accept an `Arc<Self>`, in case the data skipping
    // predicate rewrite can reuse the same operation. But sadly, that would not be dyn-compatible.
    fn as_data_skipping_predicate(
        &self,
        evaluator: &IndirectDataSkippingPredicateEvaluator<'_>,
        exprs: &[Expression],
        inverted: bool,
    ) -> Option<Predicate>;
}

/// A shared reference to an [`OpaqueExpressionOp`] instance.
pub type OpaqueExpressionOpRef = Arc<dyn OpaqueExpressionOp>;

/// A shared reference to an [`OpaquePredicateOp`] instance.
pub type OpaquePredicateOpRef = Arc<dyn OpaquePredicateOp>;

////////////////////////////////////////////////////////////////////////
// Expressions and predicates
////////////////////////////////////////////////////////////////////////

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct UnaryPredicate {
    /// The operator.
    pub op: UnaryPredicateOp,
    /// The input expression.
    pub expr: Box<Expression>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BinaryPredicate {
    /// The operator.
    pub op: BinaryPredicateOp,
    /// The left-hand side of the operation.
    pub left: Box<Expression>,
    /// The right-hand side of the operation.
    pub right: Box<Expression>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct UnaryExpression {
    /// The operator.
    pub op: UnaryExpressionOp,
    /// The input expression.
    pub expr: Box<Expression>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BinaryExpression {
    /// The operator.
    pub op: BinaryExpressionOp,
    /// The left-hand side of the operation.
    pub left: Box<Expression>,
    /// The right-hand side of the operation.
    pub right: Box<Expression>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct VariadicExpression {
    /// The operator.
    pub op: VariadicExpressionOp,
    /// The input expressions.
    pub exprs: Vec<Expression>,
}

/// Constructs a present map of the declared type from paired key/value expressions.
///
/// Keys must be non-null and unique within each row. Keys and values must have their declared
/// types without implicit casts, and values must respect the declared nullability. These are
/// producer preconditions; executors may assume valid input. The sync executor checks them and
/// fails on violations. The Arrow evaluator, also used by sync, supports only
/// [`DataType::STRING`] keys and values, including for empty maps. Entry order is not meaningful.
/// Empty entries produce a present empty map.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MapExpression {
    /// The declared key/value types and value nullability, including for empty maps.
    pub map_type: MapType,
    /// Key/value expressions evaluated for each input row.
    pub entries: Vec<(Expression, Expression)>,
}

/// A searched SQL `CASE WHEN` expression.
///
/// Conditions are checked in order. The first TRUE condition selects its result expression;
/// FALSE and NULL conditions fall through to the next branch. Only the selected result is
/// evaluated for each row. If no condition is TRUE, `else_expr` is evaluated.
/// An empty branch list evaluates to `else_expr`.
/// Every THEN result and `else_expr` must have the same logical data type, including typed NULLs.
/// For example, integer results require an integer ELSE or a NULL typed as [`DataType::INTEGER`].
/// No implicit casts or numeric widening are applied. The Arrow evaluator requires evaluated
/// results to have identical Arrow types, including string representations and nested fields.
/// Runtime type validation checks evaluated results; unused branches are not evaluated to check
/// their types.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CaseWhenExpression {
    /// Ordered condition/result pairs.
    pub branches: Vec<(Predicate, Expression)>,
    /// The fallback expression when no condition is TRUE.
    pub else_expr: Box<Expression>,
}

/// An expression that parses a JSON string column into a struct column of `output_schema`, the
/// inverse of [`UnaryExpressionOp::ToJson`] except for the sub-millisecond timestamp precision
/// that operator discards unless `full_precision_timestamps` is set.
///
/// Engines MUST parse conforming input correctly: what the Delta protocol allows and what writers
/// emit, as listed under [Conforming values](#conforming-values). The result for any other input
/// is unspecified, except that the failure rule below still holds. Engine settings such as the
/// session time zone, ANSI mode or JSON options MUST NOT change the result.
///
/// Keys not in `output_schema` MUST be ignored, and a missing key reads as NULL. Field names match
/// exactly; an engine MAY match them ASCII-case-insensitively, since Delta column names are unique
/// regardless of case.
///
/// A SQL NULL input or the JSON literal `null` produces a NULL struct. Required fields are
/// checked only for present objects.
///
/// For `p = ParseJson(input)` with a nullable `a: BIGINT`:
///
/// | Input          | `p`         | `p IS NULL` | `COALESCE(p, {a: 42})` |
/// | -------------- | ----------- | ----------- | ---------------------- |
/// | SQL `NULL`     | `NULL`      | `true`      | `{a: 42}`              |
/// | `'{}'`         | `{a: NULL}` | `false`     | `{a: NULL}`            |
/// | `'{"a":null}'` | `{a: NULL}` | `false`     | `{a: NULL}`            |
/// | `'{"a":1}'`    | `{a: 1}`    | `false`     | `{a: 1}`               |
///
/// A row that fails to parse MUST NOT raise an error or affect other rows, because kernel parses
/// `add.stats` with this operator and data skipping reads null stats as "include the file". The
/// failing row becomes a NULL struct or a struct with NULLs at the failed fields, at the engine's
/// choice, since data skipping treats the two alike.
///
/// An empty string is not valid JSON here, so it is unparseable. This operator does not share
/// [`MapToStructExpression`]'s empty-string-to-NULL behavior. It is SQL `from_json(json_expr,
/// output_schema)` in a dialect whose `from_json` is permissive rather than strict.
///
/// # Conforming values
///
/// These rules apply to leaves reachable through struct fields. Values inside ARRAY, MAP and
/// VARIANT are outside this contract because Delta statistics do not contain those leaves.
///
/// - `FLOAT` and `DOUBLE`: the strings `"NaN"`, `"Infinity"` and `"-Infinity"`, or a number token
///   of at most 9 or 17 significant digits respectively, which reads back as the value it was
///   printed from.
/// - `DECIMAL`: a number token in plain or exponent form, or a numeric string, whose value is
///   exactly representable at the declared precision and scale. `12.3` read as `DECIMAL(10,2)` is
///   `12.30`.
/// - `DATE`: `yyyy-MM-dd`.
/// - `TIMESTAMP`: a date, `T` or a space, `HH:mm:ss`, an optional fraction of 1 to 9 digits whose
///   digits past microseconds are floored, and an offset of `Z`, `+HH:MM`, `-HH:MM`, `+HH:MM:SS` or
///   `-HH:MM:SS`. Writers print session-zone offsets, which have seconds for instants before the
///   zone adopted standard time.
/// - `TIMESTAMP_NTZ`: the same as `TIMESTAMP` without an offset.
/// - `STRING`: any RFC 8259 string, including `\u` escapes and surrogate pairs, read without
///   normalization or trimming.
///
/// Non-conforming input includes duplicate keys, integers that are out of range, fractional or
/// quoted, longer float tokens, other NaN or infinity spellings, decimals that need rounding,
/// unpaired surrogate escapes, and `TIMESTAMP` values without an offset.
///
/// # Default engine behavior
///
/// The default engine decodes timestamp, date and decimal leaves as strings and safe-casts them
/// back, so a bad value in one of those degrades to a NULL for that field alone. A row that fails
/// to decode for any other reason, such as structurally invalid JSON or a type mismatch on another
/// leaf, produces a NULL struct without affecting the other rows.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ParseJsonExpression {
    /// The expression that evaluates to a STRING column containing JSON objects.
    pub json_expr: Box<Expression>,
    /// The schema defining the structure to parse the JSON into.
    pub output_schema: SchemaRef,
}

/// An expression that casts a child expression to a target type.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CastExpression {
    /// The expression whose value is cast.
    pub expr: Box<Expression>,
    /// The type the value is cast to.
    pub target: DataType,
    /// How the cast behaves; see [`CastOptions`].
    // Omitted when default so readers without `options` still accept safe casts.
    #[serde(default, skip_serializing_if = "CastOptions::is_default")]
    pub options: CastOptions,
}

/// Options that control how a [`CastExpression`] casts its input.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct CastOptions {
    #[serde(default, skip_serializing_if = "CastMode::is_safe")]
    mode: CastMode,
}

/// How a [`CastExpression`] handles a value that cannot be represented in the target type, such as
/// an integer that overflows or a string that does not parse.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum CastMode {
    /// The value becomes NULL, like SQL `TRY_CAST`.
    #[default]
    Safe,
    /// Evaluation fails, like ANSI SQL `CAST`. A type pair the evaluator cannot cast also fails.
    /// Nested and dictionary-encoded inputs are checked value by value as stored, so a value under
    /// a NULL struct or list entry, outside an array slice, or unreferenced in a dictionary can
    /// also fail the cast.
    Strict,
}

/// A predicate that is TRUE when a serialized Iceberg Mumbling bitmap contains `value`, a LONG.
///
/// The bitmap (for example an adaptiveMetadata manifest deletion vector) is parsed when the
/// predicate is built. The predicate is NULL when `value` is NULL, and FALSE for a `value` outside
/// 0 to 2,097,151, the values a Mumbling bitmap can hold.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MumblingBitmapContainsPredicate {
    bitmap: ParsedMumblingBitmap,
    value: Box<Expression>,
}

/// A serialized Mumbling bitmap and its parse. Serializes as its bytes and parses them again on
/// deserialization.
#[derive(Clone, Serialize, Deserialize)]
#[serde(try_from = "Vec<u8>", into = "Vec<u8>")]
struct ParsedMumblingBitmap {
    bytes: Bytes,
    #[cfg_attr(not(feature = "default-engine-base"), allow(dead_code))]
    parsed: Arc<MumblingBitmap>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct JunctionPredicate {
    /// The operator.
    pub op: JunctionPredicateOp,
    /// The input predicates.
    pub preds: Vec<Predicate>,
}

// NOTE: We have to use `Arc<dyn OpaquePredicateOp>` instead of `Box<dyn OpaquePredicateOp>` because
// we cannot require `OpaquePredicateOp: Clone` (not a dyn-compatible trait). Instead, we must rely
// on cheap `Arc` clone, which does not duplicate the inner object.
//
// TODO(#1564): OpaquePredicate currently does not support serialization or deserialization. In the
// future, the [`OpaquePredicateOp`] trait can be extended to support ser/de.
#[derive(Clone, Debug)]
pub struct OpaquePredicate {
    pub op: OpaquePredicateOpRef,
    pub exprs: Vec<Expression>,
}
fn fail_serialize_opaque_predicate<S>(
    _value: &OpaquePredicate,
    _serializer: S,
) -> KernelResult<S::Ok, S::Error>
where
    S: Serializer,
{
    Err(ser::Error::custom("Cannot serialize an Opaque Predicate"))
}

fn fail_deserialize_opaque_predicate<'de, D>(
    _deserializer: D,
) -> KernelResult<OpaquePredicate, D::Error>
where
    D: Deserializer<'de>,
{
    Err(de::Error::custom("Cannot deserialize an Opaque Predicate"))
}

impl OpaquePredicate {
    pub(crate) fn new(
        op: OpaquePredicateOpRef,
        exprs: impl IntoIterator<Item = Expression>,
    ) -> Self {
        let exprs = exprs.into_iter().collect();
        Self { op, exprs }
    }
}

// NOTE: We have to use `Arc<dyn OpaqueExpressionOp>` instead of `Box<dyn OpaqueExpressionOp>`
// because we cannot require `OpaqueExpressionOp: Clone` (not a dyn-compatible trait). Instead, we
// must rely on cheap `Arc` clone, which does not duplicate the inner object.
//
// TODO(#1564): OpaqueExpression currently does not support serialization or deserialization. In the
// future, the [`OpaqueExpressionOp`] trait can be extended to support ser/de.
#[derive(Clone, Debug)]
pub struct OpaqueExpression {
    pub op: OpaqueExpressionOpRef,
    pub exprs: Vec<Expression>,
}

impl OpaqueExpression {
    pub(crate) fn new(
        op: OpaqueExpressionOpRef,
        exprs: impl IntoIterator<Item = Expression>,
    ) -> Self {
        let exprs = exprs.into_iter().collect();
        Self { op, exprs }
    }
}

fn fail_serialize_opaque_expression<S>(
    _value: &OpaqueExpression,
    _serializer: S,
) -> KernelResult<S::Ok, S::Error>
where
    S: Serializer,
{
    Err(ser::Error::custom("Cannot serialize an Opaque Expression"))
}

fn fail_deserialize_opaque_expression<'de, D>(
    _deserializer: D,
) -> KernelResult<OpaqueExpression, D::Error>
where
    D: Deserializer<'de>,
{
    Err(de::Error::custom("Cannot deserialize an Opaque Expression"))
}

/// A SQL expression.
///
/// Expression construction does not validate argument types or infer result types. The
/// expression evaluator validates the expression against a schema and the expected result type,
/// and applies supported implicit conversions. Conversion support depends on the engine.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, From)]
pub enum Expression {
    /// A literal value.
    #[from]
    Literal(Scalar),
    /// A column reference by name. A [`ColumnName`] is a path, so a multi-segment name like
    /// `add.stats.numRecords` descends one nested struct field per segment, matching by name.
    #[from]
    Column(ColumnName),
    /// A predicate treated as a boolean expression
    Predicate(Box<Predicate>), // should this be Arc?
    /// A struct computed from one expression per output field, in field order.
    ///
    /// Field names and nullability come from the surrounding output schema (the evaluator's
    /// `result_type`, such as a [`Project`]'s target field), and each field expression's type is
    /// validated against the schema, so building a struct takes both. The expression count must
    /// equal the output field count.
    ///
    /// The optional nullability predicate keeps the struct where it is true and makes the
    /// entire struct null where it is false or null. See
    /// [`ExpressionEvaluator::evaluate`](crate::ExpressionEvaluator::evaluate) for how a null
    /// struct expands into output columns.
    ///
    /// ```sql
    /// CASE WHEN keep_pred THEN struct(expr1, expr2, ...) END
    /// ```
    ///
    /// [`Project`]: crate::plans::ir::nodes::Project
    Struct(Vec<ExpressionRef>, Option<ExpressionRef>),
    /// A sparse patch of a struct. More efficient than `Struct` for wide schemas
    /// where only a few fields change, achieving O(changes) instead of O(schema_width) complexity.
    #[serde(alias = "Transform")]
    StructPatch(ExpressionStructPatch),
    /// An expression that takes one expression as input.
    Unary(UnaryExpression),
    /// An expression that takes two expressions as input.
    Binary(BinaryExpression),
    /// An expression that takes a variable number of expressions as input.
    Variadic(VariadicExpression),
    /// A typed map constructor. See [`MapExpression`] for the input contract.
    Map(MapExpression),
    /// A conditional expression with ordered WHEN branches and a required ELSE.
    CaseWhen(CaseWhenExpression),
    /// An expression that the engine defines and implements. Kernel interacts with the expression
    /// only through methods provided by the [`OpaqueExpressionOp`] trait.
    #[serde(serialize_with = "fail_serialize_opaque_expression")]
    #[serde(deserialize_with = "fail_deserialize_opaque_expression")]
    Opaque(OpaqueExpression),
    /// An unknown expression (i.e. one that neither kernel nor engine attempts to evaluate). For
    /// data skipping purposes, kernel treats unknown expressions as if they were literal NULL
    /// values (which may disable skipping if it "poisons" the predicate), but engines MUST NOT
    /// attempt to interpret them as NULL when evaluating query filters because it could produce
    /// incorrect results. For example, converting `WHERE <fancy-udf-invocation> IS NULL` to `WHERE
    /// <unknown> IS NULL` to `WHERE NULL IS NULL` is equivalent to `WHERE TRUE` and would include
    /// all rows -- almost certainly NOT what the query author intended. Use `Expression::Opaque`
    /// for expressions kernel doesn't understand but which engine can still evaluate.
    Unknown(String),
    /// Parse a JSON string expression into a struct with the given schema. Unparseable input,
    /// which includes an empty string, must yield NULL rather than error; see
    /// [`ParseJsonExpression`].
    ParseJson(ParseJsonExpression),
    /// Parse an Add action's `partitionValues` map into a typed struct. A null map produces a null
    /// struct, and the behavior for duplicate keys is undefined. See [`MapToStructExpression`] for
    /// the complete Delta partition-value contract.
    // TODO: Rename MapToStruct to ParsePartitionValues.
    MapToStruct(MapToStructExpression),
    /// Cast a child expression to a target type. See [`CastExpression`].
    Cast(CastExpression),
}

/// A SQL predicate.
///
/// These predicates do not track or validate data types, other than the type
/// of literals. It is up to the predicate evaluator to validate the
/// predicate against a schema and add appropriate casts as required.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Predicate {
    /// A boolean-valued expression, useful for e.g. `AND(<boolean_col1>, <boolean_col2>)`.
    BooleanExpression(Expression),
    /// Boolean inversion (true <-> false)
    ///
    /// NOTE: NOT is not a normal unary predicate, because it requires a predicate as input (not an
    /// expression), and is never directly evaluated. Instead, observing that all predicates are
    /// invertible, NOT is always pushed down into its child predicate, inverting it. For example,
    /// `NOT (a < b)` pushes down and inverts `<` to `>=`, producing `a >= b`.
    Not(Box<Predicate>),
    /// A unary operation.
    Unary(UnaryPredicate),
    /// A binary operation.
    Binary(BinaryPredicate),
    /// A junction operation (AND/OR).
    Junction(JunctionPredicate),
    /// Whether a serialized Mumbling bitmap contains a value. See
    /// [`MumblingBitmapContainsPredicate`].
    MumblingBitmapContains(MumblingBitmapContainsPredicate),
    /// A predicate that the engine defines and implements. Kernel interacts with the predicate
    /// only through methods provided by the [`OpaquePredicateOp`] trait.
    #[serde(serialize_with = "fail_serialize_opaque_predicate")]
    #[serde(deserialize_with = "fail_deserialize_opaque_predicate")]
    Opaque(OpaquePredicate),
    /// An unknown predicate (i.e. one that neither kernel nor engine attempts to evaluate). For
    /// data skipping purposes, kernel treats unknown predicates as if they were literal NULL
    /// values (which may disable skipping if it "poisons" the predicate), but engines MUST NOT
    /// attempt to interpret them as NULL when evaluating query filters because it could
    /// produce incorrect results. For example, converting `WHERE <fancy-udf-invocation>` to
    /// `WHERE NULL` is equivalent to `WHERE FALSE` and would filter out all rows -- almost
    /// certainly NOT what the query author intended. Use `Predicate::Opaque` for predicates
    /// kernel doesn't understand but which engine can still evaluate.
    Unknown(String),
}

////////////////////////////////////////////////////////////////////////
// Struct/Enum impls
////////////////////////////////////////////////////////////////////////

impl BinaryPredicateOp {
    /// True if this operator always produces NULL output for NULL input.
    pub(crate) fn is_null_intolerant(&self) -> bool {
        use BinaryPredicateOp::*;
        match self {
            LessThan | GreaterThan | Equal | MapHasKey => true,
            Distinct | In => false, // tolerates NULL input
        }
    }
}

impl JunctionPredicateOp {
    pub(crate) fn invert(&self) -> JunctionPredicateOp {
        use JunctionPredicateOp::*;
        match self {
            And => Or,
            Or => And,
        }
    }
}

impl UnaryExpression {
    pub(crate) fn new(op: UnaryExpressionOp, expr: impl Into<Expression>) -> Self {
        let expr = Box::new(expr.into());
        Self { op, expr }
    }
}

impl UnaryPredicate {
    pub(crate) fn new(op: UnaryPredicateOp, expr: impl Into<Expression>) -> Self {
        let expr = Box::new(expr.into());
        Self { op, expr }
    }
}

impl BinaryExpression {
    pub(crate) fn new(
        op: BinaryExpressionOp,
        left: impl Into<Expression>,
        right: impl Into<Expression>,
    ) -> Self {
        let left = Box::new(left.into());
        let right = Box::new(right.into());
        Self { op, left, right }
    }
}

impl BinaryPredicate {
    pub(crate) fn new(
        op: BinaryPredicateOp,
        left: impl Into<Expression>,
        right: impl Into<Expression>,
    ) -> Self {
        let left = Box::new(left.into());
        let right = Box::new(right.into());
        Self { op, left, right }
    }
}

impl VariadicExpression {
    pub(crate) fn new(
        op: VariadicExpressionOp,
        exprs: impl IntoIterator<Item = impl Into<Expression>>,
    ) -> Self {
        let exprs = exprs.into_iter().map(Into::into).collect();
        Self { op, exprs }
    }
}

impl CaseWhenExpression {
    pub(crate) fn new(
        branches: impl IntoIterator<Item = (Predicate, Expression)>,
        else_expr: Expression,
    ) -> Self {
        Self {
            branches: branches.into_iter().collect(),
            else_expr: Box::new(else_expr),
        }
    }
}

impl ParseJsonExpression {
    pub(crate) fn new(json_expr: impl Into<Expression>, output_schema: SchemaRef) -> Self {
        Self {
            json_expr: Box::new(json_expr.into()),
            output_schema,
        }
    }
}

/// Connector-supplied options controlling how a [`MapToStructExpression`] parses map values.
///
/// Kernel does not infer these settings from the host environment or table metadata.
/// Expression producers must use the same `timestamp_timezone` for all partition-value expressions
/// in a scan so materialization and pruning cannot interpret the same value differently.
#[derive(Clone, Debug, Default, Eq, Hash, PartialEq, Serialize, Deserialize)]
pub struct MapToStructOptions {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    timestamp_timezone: Option<String>,
}

impl MapToStructOptions {
    /// Interpret offset-less `TIMESTAMP` values in `timestamp_timezone`.
    ///
    /// Accepts an IANA timezone identifier, a fixed offset in `+HH:MM[:SS]` or `-HH:MM[:SS]` form,
    /// or `Z` for UTC. The exact uppercase IDs `EST`, `MST`, and `HST` use fixed offsets `-05:00`,
    /// `-07:00`, and `-10:00`, respectively. Full IANA region names preserve historical clock
    /// transitions. Use [`MapToStructOptions::default`] for UTC.
    pub fn with_timestamp_timezone(mut self, timestamp_timezone: impl Into<String>) -> Self {
        self.timestamp_timezone = Some(timestamp_timezone.into());
        self
    }

    /// Returns the timezone string as configured, or `None` when UTC applies.
    ///
    /// See [`Self::with_timestamp_timezone`] for accepted IDs and offsets.
    pub fn timestamp_timezone(&self) -> Option<&str> {
        self.timestamp_timezone.as_deref()
    }

    /// Returns whether no parsing options are configured.
    pub fn is_default(&self) -> bool {
        self == &Self::default()
    }
}

/// A Delta-specific expression that parses an Add action's `partitionValues` map into a typed
/// `partitionValues_parsed` struct.
///
/// This is not a generic map-to-struct conversion. The input expression must evaluate to
/// `Map<String, String>`, and the evaluator supplies a target [`StructType`] as this expression's
/// result type. The expression does not carry this type itself and cannot be evaluated from
/// `map_expr` alone. Its evaluation context must provide and propagate the target output type. The
/// target struct is semantic input: field names select partition values, field types determine how
/// they are parsed, and field order and nullability define the result struct. Names are matched
/// exactly and case-sensitively against the map keys. With column mapping, both the map keys and
/// target-schema field names are physical names.
///
/// # Null and Missing Key behavior
///
/// For each input row:
///
/// - A null map produces a null struct, not a non-null struct whose fields are all null.
/// - A non-null map, including an empty map, produces a non-null struct.
/// - A key that is in the target output schema, but missing from the map, produces a null field.
/// - A key that is in the input map, but not in the target output schema, is ignored.
/// - A key with a null value in the input map produces a null field in the output struct.
/// - Fields appear in target-schema order and must have primitive types.
/// - Duplicate keys are not valid `partitionValues` input and their result is undefined. Engines
///   may ignore, reject, or arbitrarily select one; callers must not depend on the behavior.
///
/// # Value parsing
///
/// A literal empty string has special read compatibility behavior: it stays empty for STRING,
/// becomes empty bytes for BINARY, and becomes null for every other primitive type. Delta writers
/// normally encode an empty partition value as JSON null, but readers must preserve this behavior
/// for existing tables that contain a literal empty string.
///
/// Non-empty strings must follow the Delta [protocol] partition value serialization rules. Kernel's
/// reference evaluator implements these rules with [`PrimitiveType::parse_scalar`] and equivalent
/// Arrow parsers for dates and timestamps, establishing this engine-facing behavior:
///
/// - STRING: return the input string unchanged.
/// - BINARY: return the input string's UTF-8 bytes after JSON string unescaping, not hex or base64.
/// - BYTE, SHORT, INTEGER, and LONG: parse a signed base-10 integer in the target type's range.
/// - FLOAT and DOUBLE: parse a floating-point number, including `NaN`, `Infinity`, and `-Infinity`.
/// - DECIMAL(p, s): require an effective scale of exactly `s` and precision that fits `p`; never
///   round or rescale.
/// - BOOLEAN: accept case-insensitive `true` or `false`, with no numeric or yes/no aliases.
/// - DATE: parse `{year}-{month}-{day}`.
/// - TIMESTAMP: accept date-only values and timestamps with a space, `T`, or `t` separator,
///   optional fractional seconds, an optional numeric offset, or a trailing IANA timezone. Parse
///   values with an offset or timezone as absolute instants; parse offset-less values in the reader
///   timezone from [`MapToStructOptions`], or UTC by default.
/// - TIMESTAMP_NTZ: parse a space-separated timestamp without an offset and preserve the local
///   wall-clock value.
/// - Interval types: parse an ANSI interval literal accepted by [`PrimitiveType::parse_scalar`].
/// - VOID: reject every non-empty value.
///
/// The reader timezone does not affect a timestamp carrying its own time zone or offset. Modern
/// writers use the protocol's UTC-adjusted ISO 8601 form, which therefore reads independently of
/// the configured reader timezone.
///
/// Non-empty geometry and geography values are unsupported. Struct, array, map, and variant target
/// fields are not primitive partition types and are rejected. Any other unparseable non-empty value
/// returns [`KernelError::ParseError`] and fails evaluation; it does not silently become null.
///
/// # Implementing this expression
///
/// A connector generally cannot implement this contract as `CAST(map[key] AS target_type)`.
/// Generic casts may accept additional boolean spellings, round or rescale decimals, use a session
/// time zone, or turn malformed values into null. Implement a dedicated parser (or validate before
/// casting), handle the empty-string cases before parsing, and preserve the input map's row-level
/// nulls on the output struct.
///
/// [protocol]: https://github.com/delta-io/delta/blob/master/PROTOCOL.md#partition-value-serialization
/// [`PrimitiveType::parse_scalar`]: crate::schema::PrimitiveType::parse_scalar
/// [`StructType`]: crate::schema::StructType
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MapToStructExpression {
    /// The expression that evaluates to a `Map<String, String>` column.
    pub map_expr: Box<Expression>,
    /// Options controlling value parsing.
    #[serde(default, skip_serializing_if = "MapToStructOptions::is_default")]
    pub options: MapToStructOptions,
}

impl MapToStructExpression {
    pub(crate) fn new(map_expr: impl Into<Expression>, options: MapToStructOptions) -> Self {
        Self {
            map_expr: Box::new(map_expr.into()),
            options,
        }
    }
}

impl CastExpression {
    pub(crate) fn new(expr: impl Into<Expression>, target: DataType, mode: CastMode) -> Self {
        Self {
            expr: Box::new(expr.into()),
            target,
            options: CastOptions::default().with_mode(mode),
        }
    }

    /// The name a cast is lowered to where a boundary has no cast node and must pass it as
    /// [`Expression::Unknown`].
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    pub(crate) fn unknown_name(&self) -> String {
        let prefix = match self.options.mode() {
            CastMode::Safe => "cast_to",
            CastMode::Strict => "strict_cast_to",
        };
        format!("{prefix}_{}", self.target)
    }
}

impl CastOptions {
    /// Sets how the cast handles a value it cannot represent.
    pub fn with_mode(mut self, mode: CastMode) -> Self {
        self.mode = mode;
        self
    }

    /// Returns how the cast handles a value it cannot represent.
    pub fn mode(&self) -> CastMode {
        self.mode
    }

    /// Returns whether no cast options are configured.
    pub fn is_default(&self) -> bool {
        self == &Self::default()
    }
}

impl CastMode {
    fn is_safe(&self) -> bool {
        *self == CastMode::Safe
    }
}

impl MumblingBitmapContainsPredicate {
    pub(crate) fn try_new(
        bitmap: impl Into<Bytes>,
        value: impl Into<Expression>,
    ) -> KernelResult<Self> {
        Ok(Self {
            bitmap: ParsedMumblingBitmap::try_new(bitmap.into())?,
            value: Box::new(value.into()),
        })
    }

    /// The parsed bitmap.
    #[cfg_attr(not(feature = "default-engine-base"), allow(dead_code))]
    pub(crate) fn bitmap(&self) -> &MumblingBitmap {
        &self.bitmap.parsed
    }

    /// The value to look up.
    pub(crate) fn value(&self) -> &Expression {
        &self.value
    }

    /// This lookup with `value` replaced, keeping the parsed bitmap.
    pub(crate) fn with_value(&self, value: impl Into<Expression>) -> Self {
        Self {
            bitmap: self.bitmap.clone(),
            value: Box::new(value.into()),
        }
    }
}

impl ParsedMumblingBitmap {
    fn try_new(bytes: Bytes) -> KernelResult<Self> {
        let parsed = MumblingBitmap::deserialize(bytes.clone()).map_err(|e| {
            KernelError::invalid_expression(format!(
                "MUMBLING_BITMAP_CONTAINS bitmap does not parse: {e}"
            ))
        })?;
        Ok(Self {
            bytes,
            parsed: Arc::new(parsed),
        })
    }
}

impl TryFrom<Vec<u8>> for ParsedMumblingBitmap {
    type Error = KernelError;

    fn try_from(bytes: Vec<u8>) -> KernelResult<Self> {
        Self::try_new(bytes.into())
    }
}

impl From<ParsedMumblingBitmap> for Vec<u8> {
    fn from(bitmap: ParsedMumblingBitmap) -> Self {
        bitmap.bytes.to_vec()
    }
}

impl PartialEq for ParsedMumblingBitmap {
    fn eq(&self, other: &Self) -> bool {
        self.bytes == other.bytes
    }
}

impl Debug for ParsedMumblingBitmap {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "MumblingBitmap({} bytes)", self.bytes.len())
    }
}

/// The name a [`Predicate::MumblingBitmapContains`] is lowered to where a boundary has no node for
/// it and must pass it as [`Predicate::Unknown`].
#[internal_api]
#[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
pub(crate) const MUMBLING_BITMAP_CONTAINS_NAME: &str = "mumbling_bitmap_contains";

impl JunctionPredicate {
    pub(crate) fn new(op: JunctionPredicateOp, preds: Vec<Predicate>) -> Self {
        Self { op, preds }
    }
}

impl Expression {
    /// Returns a set of columns referenced by this expression.
    pub fn references(&self) -> HashSet<&ColumnName> {
        let mut references = GetColumnReferences::default();
        references.transform_expr(self);
        references.0
    }

    /// Create a new column name expression from input satisfying `FromIterator for ColumnName`.
    pub fn column(field_names: impl CollectInto<ColumnName>) -> Expression {
        ColumnName::new(field_names).into()
    }

    /// Create a new expression for a literal value
    pub fn literal(value: impl Into<Scalar>) -> Self {
        Self::Literal(value.into())
    }

    /// Wraps a predicate as a boolean-valued expression
    pub fn from_pred(value: Predicate) -> Self {
        match value {
            Predicate::BooleanExpression(expr) => expr,
            _ => Self::Predicate(Box::new(value)),
        }
    }

    /// Create a new struct expression.
    ///
    /// The field names and types are supplied by the caller at evaluation time via the
    /// `result_type` parameter of the expression evaluator. Use this when the schema is
    /// always available from external context (e.g. the expression is the top-level output
    /// of [`crate::ExpressionEvaluator`]).
    pub fn struct_from(exprs: impl IntoIterator<Item = impl Into<Arc<Self>>>) -> Self {
        Self::Struct(exprs.into_iter().map(Into::into).collect(), None)
    }

    /// Create a new struct expression with a nullability predicate.
    ///
    /// When the predicate evaluates to false or null for a row, the entire struct is null
    /// for that row.
    pub fn struct_with_nullability_from(
        exprs: impl IntoIterator<Item = impl Into<Arc<Self>>>,
        nullability_predicate: impl Into<Arc<Self>>,
    ) -> Self {
        Self::Struct(
            exprs.into_iter().map(Into::into).collect(),
            Some(nullability_predicate.into()),
        )
    }

    /// Creates a new struct patch expression from a raw patch or patch builder.
    ///
    /// Returns an expression that applies the supplied sparse patch to an input struct. Passing a
    /// raw [`ExpressionStructPatch`] is infallible; passing an [`ExpressionStructPatchBuilder`]
    /// validates and lowers the recorded operations before constructing the expression.
    ///
    /// # Errors
    ///
    /// Returns an error if the supplied patch builder contains conflicting operations.
    pub fn struct_patch<P>(patch: P) -> KernelResult<Self>
    where
        P: TryInto<ExpressionStructPatch>,
        KernelError: From<P::Error>,
    {
        Ok(Self::StructPatch(patch.try_into()?))
    }

    /// Create a new predicate `self IS NULL`
    pub fn is_null(self) -> Predicate {
        Predicate::is_null(self)
    }

    /// Create a new predicate `self IS NOT NULL`
    pub fn is_not_null(self) -> Predicate {
        Predicate::is_not_null(self)
    }

    /// Create a new predicate `self == other`
    pub fn eq(self, other: impl Into<Self>) -> Predicate {
        Predicate::eq(self, other)
    }

    /// Create a new predicate `self != other`
    pub fn ne(self, other: impl Into<Self>) -> Predicate {
        Predicate::ne(self, other)
    }

    /// Create a new predicate `self <= other`
    pub fn le(self, other: impl Into<Self>) -> Predicate {
        Predicate::le(self, other)
    }

    /// Create a new predicate `self < other`
    pub fn lt(self, other: impl Into<Self>) -> Predicate {
        Predicate::lt(self, other)
    }

    /// Create a new predicate `self >= other`
    pub fn ge(self, other: impl Into<Self>) -> Predicate {
        Predicate::ge(self, other)
    }

    /// Create a new predicate `self > other`
    pub fn gt(self, other: impl Into<Self>) -> Predicate {
        Predicate::gt(self, other)
    }

    /// Create a new predicate `DISTINCT(self, other)`
    pub fn distinct(self, other: impl Into<Self>) -> Predicate {
        Predicate::distinct(self, other)
    }

    /// Create a new expression `MAP_LEN(self)`, the number of entries in a map.
    /// See [`UnaryExpressionOp::MapLen`].
    pub fn map_len(self) -> Self {
        Self::unary(UnaryExpressionOp::MapLen, self)
    }

    /// Creates a new unary expression
    pub fn unary(op: UnaryExpressionOp, expr: impl Into<Expression>) -> Self {
        Self::Unary(UnaryExpression::new(op, expr))
    }

    /// Creates a new binary expression lhs OP rhs
    pub fn binary(
        op: BinaryExpressionOp,
        lhs: impl Into<Expression>,
        rhs: impl Into<Expression>,
    ) -> Self {
        Self::Binary(BinaryExpression::new(op, lhs, rhs))
    }

    /// Creates a new variadic expression
    pub fn variadic(
        op: VariadicExpressionOp,
        exprs: impl IntoIterator<Item = impl Into<Expression>>,
    ) -> Self {
        Self::Variadic(VariadicExpression::new(op, exprs))
    }

    /// Creates a COALESCE expression from `exprs` that returns the first non-null value.
    ///
    /// If all expressions evaluate to null, the result is null.
    /// See [`VariadicExpressionOp::Coalesce`] for the type contract and engine-specific support.
    pub fn coalesce(exprs: impl IntoIterator<Item = impl Into<Expression>>) -> Self {
        Self::variadic(VariadicExpressionOp::Coalesce, exprs)
    }

    /// Creates a new Array constructor expression. See [`VariadicExpressionOp::Array`].
    pub fn array(exprs: impl IntoIterator<Item = impl Into<Expression>>) -> Self {
        Self::variadic(VariadicExpressionOp::Array, exprs)
    }

    /// Creates a typed map from paired key/value expressions. See [`MapExpression`].
    pub fn map_from_entries(
        map_type: MapType,
        entries: impl IntoIterator<Item = (Expression, Expression)>,
    ) -> Self {
        Self::Map(MapExpression {
            map_type,
            entries: entries.into_iter().collect(),
        })
    }

    /// Creates a searched CASE expression from ordered condition/result `branches` and an
    /// `else_expr` fallback. Empty `branches` return `else_expr` directly.
    /// All branch results and `else_expr` must have the same logical type, including typed NULLs;
    /// no implicit type coercion is performed.
    /// See [`CaseWhenExpression`] for evaluation semantics.
    pub fn case_when(
        branches: impl IntoIterator<Item = (Predicate, Expression)>,
        else_expr: Expression,
    ) -> Self {
        let branches = branches.into_iter().collect::<Vec<_>>();
        match branches.is_empty() {
            true => else_expr,
            false => Self::CaseWhen(CaseWhenExpression::new(branches, else_expr)),
        }
    }

    /// Creates a new opaque expression
    pub fn opaque(
        op: impl OpaqueExpressionOp,
        exprs: impl IntoIterator<Item = Expression>,
    ) -> Self {
        Self::Opaque(OpaqueExpression::new(Arc::new(op), exprs))
    }

    /// Creates a new unknown expression
    pub fn unknown(name: impl Into<String>) -> Self {
        Self::Unknown(name.into())
    }

    /// Creates a new ParseJson expression that parses a JSON string column into a struct.
    /// This is the inverse of [`UnaryExpressionOp::ToJson`] - it converts a JSON-encoded string
    /// into a struct. Sub-millisecond timestamp precision does not survive the round trip, since
    /// `ToJson` truncates it unless `full_precision_timestamps` is set.
    pub fn parse_json(json_expr: impl Into<Expression>, output_schema: SchemaRef) -> Self {
        Self::ParseJson(ParseJsonExpression::new(json_expr, output_schema))
    }

    /// Parses an Add action's `partitionValues` map into a typed struct whose schema comes from the
    /// evaluator's result type. A null map produces a null struct; missing and null values produce
    /// null fields; literal empty strings stay empty only for STRING and BINARY. Duplicate-key
    /// behavior is undefined. `options` controls timestamp parsing. See [`MapToStructExpression`]
    /// for the complete contract.
    pub fn map_to_struct(map_expr: impl Into<Expression>, options: MapToStructOptions) -> Self {
        Self::MapToStruct(MapToStructExpression::new(map_expr, options))
    }

    /// Creates a new cast of `expr` to `target` in which unrepresentable values become NULL. See
    /// [`CastMode::Safe`].
    pub fn cast(expr: impl Into<Expression>, target: DataType) -> Self {
        Self::Cast(CastExpression::new(expr, target, CastMode::Safe))
    }

    /// Creates a new cast of `expr` to `target` that fails evaluation on an unrepresentable value.
    /// See [`CastMode::Strict`].
    pub fn cast_strict(expr: impl Into<Expression>, target: DataType) -> Self {
        Self::Cast(CastExpression::new(expr, target, CastMode::Strict))
    }
}

impl Predicate {
    /// Literal boolean true.
    pub const TRUE: Self = Self::literal(true);
    /// Literal boolean false.
    pub const FALSE: Self = Self::literal(false);
    /// NULL boolean literal.
    pub const NULL: Self =
        Self::BooleanExpression(Expression::Literal(Scalar::Null(DataType::BOOLEAN)));

    /// Returns a set of columns referenced by this predicate.
    pub fn references(&self) -> HashSet<&ColumnName> {
        let mut references = GetColumnReferences::default();
        references.transform_pred(self);
        references.0
    }

    /// Creates a new boolean column reference. See also [`Expression::column`].
    pub fn column(field_names: impl CollectInto<ColumnName>) -> Self {
        Self::from_expr(ColumnName::new(field_names))
    }

    /// Create a boolean literal predicate from a runtime `bool`.
    ///
    /// Prefer [`Self::TRUE`] / [`Self::FALSE`] when the value is statically known.
    pub const fn literal(value: bool) -> Self {
        Self::BooleanExpression(Expression::Literal(Scalar::Boolean(value)))
    }

    /// Converts a boolean-valued expression into a predicate
    pub fn from_expr(expr: impl Into<Expression>) -> Self {
        match expr.into() {
            Expression::Predicate(p) => *p,
            expr => Predicate::BooleanExpression(expr),
        }
    }

    /// Logical NOT (boolean inversion)
    pub fn not(pred: impl Into<Self>) -> Self {
        Self::Not(Box::new(pred.into()))
    }

    /// Create a new predicate `self IS NULL`
    pub fn is_null(expr: impl Into<Expression>) -> Self {
        Self::unary(UnaryPredicateOp::IsNull, expr)
    }

    /// Create a new predicate `self IS NOT NULL`
    pub fn is_not_null(expr: impl Into<Expression>) -> Self {
        Self::not(Self::is_null(expr))
    }

    /// Create a new predicate `HAS_URI_SCHEME(expr)`; see [`UnaryPredicateOp::HasUriScheme`].
    pub fn has_uri_scheme(expr: impl Into<Expression>) -> Self {
        Self::unary(UnaryPredicateOp::HasUriScheme, expr)
    }

    /// Create a new predicate `self == other`
    pub fn eq(a: impl Into<Expression>, b: impl Into<Expression>) -> Self {
        Self::binary(BinaryPredicateOp::Equal, a, b)
    }

    /// Create a new predicate `self != other`
    pub fn ne(a: impl Into<Expression>, b: impl Into<Expression>) -> Self {
        Self::not(Self::binary(BinaryPredicateOp::Equal, a, b))
    }

    /// Create a new predicate `self <= other`
    pub fn le(a: impl Into<Expression>, b: impl Into<Expression>) -> Self {
        Self::not(Self::binary(BinaryPredicateOp::GreaterThan, a, b))
    }

    /// Create a new predicate `self < other`
    pub fn lt(a: impl Into<Expression>, b: impl Into<Expression>) -> Self {
        Self::binary(BinaryPredicateOp::LessThan, a, b)
    }

    /// Create a new predicate `self >= other`
    pub fn ge(a: impl Into<Expression>, b: impl Into<Expression>) -> Self {
        Self::not(Self::binary(BinaryPredicateOp::LessThan, a, b))
    }

    /// Create a new predicate `self > other`
    pub fn gt(a: impl Into<Expression>, b: impl Into<Expression>) -> Self {
        Self::binary(BinaryPredicateOp::GreaterThan, a, b)
    }

    /// Create a new predicate `DISTINCT(self, other)`
    pub fn distinct(a: impl Into<Expression>, b: impl Into<Expression>) -> Self {
        Self::binary(BinaryPredicateOp::Distinct, a, b)
    }

    /// Create a new predicate `MAP_HAS_KEY(map, key)`, true when `map` contains `key`.
    /// See [`BinaryPredicateOp::MapHasKey`].
    pub fn map_has_key(map: impl Into<Expression>, key: impl Into<Expression>) -> Self {
        Self::binary(BinaryPredicateOp::MapHasKey, map, key)
    }

    /// Creates a predicate that is TRUE when the serialized Mumbling bitmap `bitmap` contains
    /// `value`, failing if `bitmap` does not parse. See [`MumblingBitmapContainsPredicate`].
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    pub(crate) fn try_mumbling_bitmap_contains(
        bitmap: impl Into<Bytes>,
        value: impl Into<Expression>,
    ) -> KernelResult<Self> {
        let lookup = MumblingBitmapContainsPredicate::try_new(bitmap, value)?;
        Ok(Self::MumblingBitmapContains(lookup))
    }

    /// Create a new predicate `self AND other`
    pub fn and(a: impl Into<Self>, b: impl Into<Self>) -> Self {
        Self::and_from([a.into(), b.into()])
    }

    /// Create a new predicate `self OR other`
    pub fn or(a: impl Into<Self>, b: impl Into<Self>) -> Self {
        Self::or_from([a.into(), b.into()])
    }

    /// Creates a new predicate AND(preds...). See [`Self::junction`] for normalization of
    /// empty and single-element inputs.
    pub fn and_from(preds: impl IntoIterator<Item = Self>) -> Self {
        Self::junction(JunctionPredicateOp::And, preds)
    }

    /// Creates a new predicate OR(preds...). See [`Self::junction`] for normalization of
    /// empty and single-element inputs.
    pub fn or_from(preds: impl IntoIterator<Item = Self>) -> Self {
        Self::junction(JunctionPredicateOp::Or, preds)
    }

    /// Creates a new unary predicate OP expr
    pub fn unary(op: UnaryPredicateOp, expr: impl Into<Expression>) -> Self {
        let expr = Box::new(expr.into());
        Self::Unary(UnaryPredicate { op, expr })
    }

    /// Creates a new binary predicate lhs OP rhs
    pub fn binary(
        op: BinaryPredicateOp,
        lhs: impl Into<Expression>,
        rhs: impl Into<Expression>,
    ) -> Self {
        Self::Binary(BinaryPredicate {
            op,
            left: Box::new(lhs.into()),
            right: Box::new(rhs.into()),
        })
    }

    /// Creates a new junction predicate OP(preds...). Normalizes degenerate cases:
    ///
    /// - Empty junction returns the identity element (the value that has no effect when combined
    ///   with other predicates under the same operator):
    ///   - `AND()` -> `true`, because `true AND p` == `p` for any predicate `p`.
    ///   - `OR()` -> `false`, because `false OR p` == `p` for any predicate `p`.
    /// - Single-element junction unwraps the element: `AND(p)` / `OR(p)` -> `p`.
    pub fn junction(op: JunctionPredicateOp, preds: impl IntoIterator<Item = Self>) -> Self {
        let mut preds: Vec<_> = preds.into_iter().collect();
        match preds.len() {
            0 => match op {
                JunctionPredicateOp::And => Self::TRUE,
                JunctionPredicateOp::Or => Self::FALSE,
            },
            // A junction of one predicate is just that predicate.
            1 => preds.remove(0),
            _ => Self::Junction(JunctionPredicate { op, preds }),
        }
    }

    /// Creates a new opaque predicate
    pub fn opaque(op: impl OpaquePredicateOp, exprs: impl IntoIterator<Item = Expression>) -> Self {
        Self::Opaque(OpaquePredicate::new(Arc::new(op), exprs))
    }

    /// Creates a new unknown predicate
    pub fn unknown(name: impl Into<String>) -> Self {
        Self::Unknown(name.into())
    }
}

////////////////////////////////////////////////////////////////////////
// Trait impls
////////////////////////////////////////////////////////////////////////

impl PartialEq for OpaquePredicate {
    fn eq(&self, other: &Self) -> bool {
        self.op.dyn_eq(other.op.any_ref()) && self.exprs == other.exprs
    }
}

impl PartialEq for OpaqueExpression {
    fn eq(&self, other: &Self) -> bool {
        self.op.dyn_eq(other.op.any_ref()) && self.exprs == other.exprs
    }
}

impl Display for UnaryExpressionOp {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        use UnaryExpressionOp::*;
        match self {
            ToJson { .. } => write!(f, "TO_JSON"),
            UriEncodeFileLocation => write!(f, "URI_ENCODE_FILE_LOCATION"),
            MapLen => write!(f, "MAP_LEN"),
        }
    }
}

impl Display for BinaryExpressionOp {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        use BinaryExpressionOp::*;
        match self {
            Plus => write!(f, "+"),
            Minus => write!(f, "-"),
            Multiply => write!(f, "*"),
            Divide => write!(f, "/"),
        }
    }
}

impl Display for VariadicExpressionOp {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        use VariadicExpressionOp::*;
        match self {
            Coalesce => write!(f, "COALESCE"),
            Array => write!(f, "ARRAY"),
        }
    }
}

impl Display for BinaryPredicateOp {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        use BinaryPredicateOp::*;
        match self {
            LessThan => write!(f, "<"),
            GreaterThan => write!(f, ">"),
            Equal => write!(f, "="),
            // TODO(roeap): AFAIK DISTINCT does not have a commonly used operator symbol
            // so ideally this would not be used as we use Display for rendering expressions
            // in our code we take care of this, but theirs might not ...
            Distinct => write!(f, "DISTINCT"),
            In => write!(f, "IN"),
            MapHasKey => write!(f, "MAP_HAS_KEY"),
        }
    }
}

// Helper for displaying the children of variadic expressions and predicates
fn format_child_list<T: Display>(children: &[T]) -> String {
    children.iter().map(|c| format!("{c}")).join(", ")
}

impl Display for Expression {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        use Expression::*;
        match self {
            Literal(l) => write!(f, "{l}"),
            Column(name) => write!(f, "Column({name})"),
            Predicate(p) => write!(f, "{p}"),
            Struct(exprs, _) => write!(f, "Struct({})", format_child_list(exprs)),
            StructPatch(patch) => {
                write!(f, "StructPatch(")?;
                let mut sep = "";
                if !patch.prepended_fields.is_empty() {
                    let prepended_fields = format_child_list(&patch.prepended_fields);
                    write!(f, "prepend [{prepended_fields}]")?;
                    sep = ", ";
                }
                for (field_name, field_patch) in &patch.field_patches {
                    if !field_patch.keep_input && field_patch.insertions.is_empty() {
                        write!(f, "{sep}drop {field_name}")?;
                        sep = ", ";
                    }
                    if !field_patch.insertions.is_empty() {
                        let insertions = format_child_list(&field_patch.insertions);
                        let action = if field_patch.keep_input {
                            "after"
                        } else {
                            "replace/after"
                        };
                        write!(f, "{sep}{action} {field_name} insert [{insertions}]")?;
                        sep = ", ";
                    }
                }
                if !patch.appended_fields.is_empty() {
                    let appended_fields = format_child_list(&patch.appended_fields);
                    write!(f, "{sep}append [{appended_fields}]")?;
                }
                write!(f, ")")
            }
            Unary(UnaryExpression {
                op:
                    op @ UnaryExpressionOp::ToJson {
                        full_precision_timestamps: true,
                    },
                expr,
            }) => write!(f, "{op}({expr}, full_precision_timestamps)"),
            Unary(UnaryExpression { op, expr }) => write!(f, "{op}({expr})"),
            Binary(BinaryExpression { op, left, right }) => write!(f, "{left} {op} {right}"),
            Variadic(VariadicExpression { op, exprs }) => {
                write!(f, "{op}({})", format_child_list(exprs))
            }
            Map(map) => {
                write!(
                    f,
                    "MAP<{}, {}>(",
                    map.map_type.key_type(),
                    map.map_type.value_type()
                )?;
                for (index, (key, value)) in map.entries.iter().enumerate() {
                    if index > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{key}: {value}")?;
                }
                write!(f, ")")
            }
            CaseWhen(CaseWhenExpression {
                branches,
                else_expr,
            }) => {
                write!(f, "CASE")?;
                for (condition, result) in branches {
                    write!(f, " WHEN {condition} THEN {result}")?;
                }
                write!(f, " ELSE {else_expr} END")
            }
            Opaque(OpaqueExpression { op, exprs }) => {
                write!(f, "{op:?}({})", format_child_list(exprs))
            }
            Unknown(name) => write!(f, "<unknown: {name}>"),
            ParseJson(p) => {
                write!(
                    f,
                    "PARSE_JSON({}, <schema:{} fields>)",
                    p.json_expr,
                    p.output_schema.fields().len()
                )
            }
            MapToStruct(m) => match m.options.timestamp_timezone() {
                Some(timezone) => {
                    write!(
                        f,
                        "MAP_TO_STRUCT({}, timestamp_timezone={timezone:?})",
                        m.map_expr
                    )
                }
                None => write!(f, "MAP_TO_STRUCT({})", m.map_expr),
            },
            Cast(c) => match c.options.mode() {
                CastMode::Safe => write!(f, "CAST({} AS {})", c.expr, c.target),
                CastMode::Strict => write!(f, "STRICT_CAST({} AS {})", c.expr, c.target),
            },
        }
    }
}

impl Display for Predicate {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        use Predicate::*;
        match self {
            BooleanExpression(expr) => write!(f, "{expr}"),
            Not(pred) => write!(f, "NOT({pred})"),
            Binary(BinaryPredicate {
                op: op @ (BinaryPredicateOp::Distinct | BinaryPredicateOp::MapHasKey),
                left,
                right,
            }) => write!(f, "{op}({left}, {right})"),
            Binary(BinaryPredicate { op, left, right }) => write!(f, "{left} {op} {right}"),
            Unary(UnaryPredicate { op, expr }) => match op {
                UnaryPredicateOp::IsNull => write!(f, "{expr} IS NULL"),
                UnaryPredicateOp::HasUriScheme => write!(f, "HAS_URI_SCHEME({expr})"),
            },
            Junction(JunctionPredicate { op, preds }) => {
                let op = match op {
                    JunctionPredicateOp::And => "AND",
                    JunctionPredicateOp::Or => "OR",
                };
                write!(f, "{op}({})", format_child_list(preds))
            }
            MumblingBitmapContains(MumblingBitmapContainsPredicate { bitmap, value }) => {
                let len = bitmap.bytes.len();
                write!(f, "MUMBLING_BITMAP_CONTAINS(<{len} bytes>, {value})")
            }
            Opaque(OpaquePredicate { op, exprs }) => {
                write!(f, "{op:?}({})", format_child_list(exprs))
            }
            Unknown(name) => write!(f, "<unknown: {name}>"),
        }
    }
}

impl From<Predicate> for Expression {
    fn from(value: Predicate) -> Self {
        Self::from_pred(value)
    }
}

impl From<ColumnName> for Predicate {
    fn from(value: ColumnName) -> Self {
        Self::from_expr(value)
    }
}

impl<R: Into<Expression>> std::ops::Add<R> for Expression {
    type Output = Self;

    fn add(self, rhs: R) -> Self::Output {
        Self::binary(BinaryExpressionOp::Plus, self, rhs)
    }
}

impl<R: Into<Expression>> std::ops::Sub<R> for Expression {
    type Output = Self;

    fn sub(self, rhs: R) -> Self {
        Self::binary(BinaryExpressionOp::Minus, self, rhs)
    }
}

impl<R: Into<Expression>> std::ops::Mul<R> for Expression {
    type Output = Self;

    fn mul(self, rhs: R) -> Self {
        Self::binary(BinaryExpressionOp::Multiply, self, rhs)
    }
}

impl<R: Into<Expression>> std::ops::Div<R> for Expression {
    type Output = Self;

    fn div(self, rhs: R) -> Self {
        Self::binary(BinaryExpressionOp::Divide, self, rhs)
    }
}

/// Retrieves the set of column names referenced by an expression.
#[derive(Default)]
struct GetColumnReferences<'a>(HashSet<&'a ColumnName>);

impl<'a> ExpressionTransform<'a> for GetColumnReferences<'a> {
    transform_output_type!(|'a, T| ());

    fn transform_expr_column(&mut self, name: &'a ColumnName) {
        self.0.insert(name);
    }
}

#[cfg(test)]
mod tests {
    use std::fmt::Debug;

    use serde::Serialize;
    use serde::de::DeserializeOwned;

    use super::{
        DataType, Expression as Expr, MapToStructOptions, Predicate as Pred, UnaryExpressionOp,
        col, column_name, column_pred, expr, lit,
    };
    use crate::schema::MapType;

    /// Helper function to verify roundtrip serialization/deserialization
    fn assert_roundtrip<T: Serialize + DeserializeOwned + PartialEq + Debug>(value: &T) {
        let json = serde_json::to_string(value).expect("serialization should succeed");
        let deserialized: T = serde_json::from_str(&json).expect("deserialization should succeed");
        assert_eq!(value, &deserialized, "roundtrip should preserve value");
    }

    #[test]
    fn typed_map_references_include_both_sides_of_every_entry() {
        let map = Expr::map_from_entries(
            MapType::new(DataType::STRING, DataType::STRING, true),
            [
                (col!("key"), Expr::cast(col!("count"), DataType::STRING)),
                (col!("other_key"), col!("value")),
            ],
        );
        let expected = [
            column_name!("key"),
            column_name!("count"),
            column_name!("other_key"),
            column_name!("value"),
        ];
        assert_eq!(map.references(), expected.iter().collect());
    }

    #[test]
    fn test_expression_format() {
        let cases = [
            (col!("x"), "Column(x)"),
            (
                (col!("x") + lit(4)) / lit(10) * lit(42),
                "Column(x) + 4 / 10 * 42",
            ),
            (
                Expr::struct_from([col!("x"), lit(2), lit(10)]),
                "Struct(Column(x), 2, 10)",
            ),
            (
                Expr::array([col!("x"), col!("y"), lit(0)]),
                "ARRAY(Column(x), Column(y), 0)",
            ),
            (
                Expr::cast(col!("x"), DataType::DATE),
                "CAST(Column(x) AS date)",
            ),
            (
                Expr::unary(UnaryExpressionOp::TO_JSON, col!("x")),
                "TO_JSON(Column(x))",
            ),
            (
                Expr::unary(
                    UnaryExpressionOp::ToJson {
                        full_precision_timestamps: true,
                    },
                    col!("x"),
                ),
                "TO_JSON(Column(x), full_precision_timestamps)",
            ),
            (
                Expr::map_from_entries(
                    MapType::new(DataType::STRING, DataType::STRING, true),
                    [(col!("key"), col!("value")), (col!("key2"), col!("value2"))],
                ),
                "MAP<string, string>(Column(key): Column(value), Column(key2): Column(value2))",
            ),
            (
                Expr::map_from_entries(MapType::new(DataType::STRING, DataType::STRING, false), []),
                "MAP<string, string>()",
            ),
            (Expr::map_len(col!("m")), "MAP_LEN(Column(m))"),
            (
                Expr::unary(UnaryExpressionOp::UriEncodeFileLocation, col!("x")),
                "URI_ENCODE_FILE_LOCATION(Column(x))",
            ),
            (
                Expr::cast_strict(col!("x"), DataType::INTEGER),
                "STRICT_CAST(Column(x) AS integer)",
            ),
            (
                Expr::case_when([(col!("x").is_null(), lit(0))], col!("x")),
                "CASE WHEN Column(x) IS NULL THEN 0 ELSE Column(x) END",
            ),
            (
                Expr::case_when(
                    [
                        (col!("x").is_null(), lit(0)),
                        (col!("x").gt(lit(100)), lit(100)),
                    ],
                    col!("x"),
                ),
                "CASE WHEN Column(x) IS NULL THEN 0 WHEN Column(x) > 100 THEN 100 ELSE Column(x) END",
            ),
        ];

        for (expr, expected) in cases {
            let result = format!("{expr}");
            assert_eq!(result, expected);
        }
    }

    #[test]
    fn test_map_to_struct_options_state_and_format() {
        let default = Expr::map_to_struct(col!("m"), MapToStructOptions::default());
        let Expr::MapToStruct(default_state) = &default else {
            panic!("expected map-to-struct expression");
        };
        assert_eq!(default_state.options.timestamp_timezone(), None);
        assert_eq!(format!("{default}"), "MAP_TO_STRUCT(Column(m))");

        let configured = Expr::map_to_struct(
            col!("m"),
            MapToStructOptions::default().with_timestamp_timezone("America/Los_Angeles"),
        );
        let Expr::MapToStruct(configured_state) = &configured else {
            panic!("expected map-to-struct expression");
        };
        assert_eq!(
            configured_state.options.timestamp_timezone(),
            Some("America/Los_Angeles")
        );
        assert_eq!(
            format!("{configured}"),
            "MAP_TO_STRUCT(Column(m), timestamp_timezone=\"America/Los_Angeles\")"
        );

        let escaped = Expr::map_to_struct(
            col!("m"),
            MapToStructOptions::default().with_timestamp_timezone("bad\"\nzone"),
        );
        assert_eq!(
            format!("{escaped}"),
            "MAP_TO_STRUCT(Column(m), timestamp_timezone=\"bad\\\"\\nzone\")"
        );
    }

    #[test]
    fn test_predicate_format() {
        let cases = [
            (column_pred!("x"), "Column(x)"),
            (Pred::from_expr(expr!(col("x") == 2)), "Column(x) = 2"),
            ((col!("x") - lit(4)).lt(lit(10)), "Column(x) - 4 < 10"),
            (
                Pred::from_expr(expr!(and(col("x") >= 2, col("x") <= 10))),
                "AND(NOT(Column(x) < 2), NOT(Column(x) > 10))",
            ),
            (
                Pred::from_expr(expr!(and(col("x") >= 2, col("x") <= 10, col("x") <= 100))),
                "AND(NOT(Column(x) < 2), NOT(Column(x) > 10), NOT(Column(x) > 100))",
            ),
            (
                Pred::from_expr(expr!(or(col("x") > 2, col("x") < 10))),
                "OR(Column(x) > 2, Column(x) < 10)",
            ),
            (
                Pred::from_expr(expr!(col("x") == "foo")),
                "Column(x) = 'foo'",
            ),
            (
                Pred::not(Pred::has_uri_scheme(col!("x"))),
                "NOT(HAS_URI_SCHEME(Column(x)))",
            ),
            (
                Pred::map_has_key(col!("m"), lit("a")),
                "MAP_HAS_KEY(Column(m), 'a')",
            ),
            (
                Pred::not(Pred::map_has_key(col!("m"), lit("a"))),
                "NOT(MAP_HAS_KEY(Column(m), 'a'))",
            ),
        ];

        for (pred, expected) in cases {
            let result = format!("{pred}");
            assert_eq!(result, expected);
        }
    }

    // ==================== Serde Roundtrip Tests ====================

    mod serde_tests {
        use std::sync::Arc;

        use super::assert_roundtrip;
        use crate::expressions::scalars::{ArrayData, DecimalData, MapData, StructData};
        use crate::expressions::{
            BinaryExpressionOp, BinaryPredicateOp, ColumnName, Expression,
            ExpressionStructPatchBuilder, MapToStructOptions, Predicate, Scalar, UnaryExpressionOp,
            col, column_name, expr, lit, null_lit,
        };
        use crate::mumbling::tests::encode_positions;
        use crate::schema::{ArrayType, DataType, DecimalType, MapType, schema_ref};
        use crate::unit_test_utils::assert_result_error_with_message;

        // ==================== Expression::Literal Tests ====================

        #[test]
        fn test_literal_scalars_roundtrip() {
            // Test all primitive scalar types that have proper PartialEq
            let cases: Vec<Expression> = vec![
                // Numeric types
                lit(42i32),         // Integer
                lit(9999999999i64), // Long
                lit(123i16),        // Short
                lit(42i8),          // Byte
                lit(1.12345677_32), // Float
                lit(1.12345667_64), // Double
                // String and Boolean
                lit("hello world"),
                lit(true),
                lit(false),
                // Temporal types
                Expression::Literal(Scalar::Timestamp(1234567890000000)),
                Expression::Literal(Scalar::TimestampNtz(1234567890000000)),
                Expression::Literal(Scalar::Date(19000)),
                // Binary
                lit(vec![1u8, 2, 3, 4, 5]),
                // Decimal
                Expression::Literal(Scalar::Decimal(
                    DecimalData::try_new(12345i128, DecimalType::try_new(10, 2).unwrap()).unwrap(),
                )),
            ];

            for expr in &cases {
                assert_roundtrip(expr);
            }
        }

        #[test]
        fn test_literal_complex_scalars_roundtrip() {
            // Test complex scalar types that need JSON comparison (partial_cmp returns None)
            let cases: Vec<Expression> = vec![
                // Null with different types
                null_lit(DataType::INTEGER),
                null_lit(DataType::STRING),
                null_lit(DataType::BOOLEAN),
                // Array
                Expression::Literal(Scalar::Array(
                    ArrayData::try_new(
                        ArrayType::new(DataType::INTEGER, false),
                        vec![Scalar::Integer(1), Scalar::Integer(2), Scalar::Integer(3)],
                    )
                    .unwrap(),
                )),
                // Map
                Expression::Literal(Scalar::Map(
                    MapData::try_new(
                        MapType::new(DataType::STRING, DataType::INTEGER, false),
                        vec![
                            (Scalar::String("a".to_string()), Scalar::Integer(1)),
                            (Scalar::String("b".to_string()), Scalar::Integer(2)),
                        ],
                    )
                    .unwrap(),
                )),
                // Struct
                Expression::Literal(Scalar::Struct(
                    StructData::try_new(
                        schema_ref! { nullable "x": INTEGER, nullable "y": STRING },
                        vec![Scalar::Integer(42), Scalar::String("hello".to_string())],
                    )
                    .unwrap(),
                )),
            ];

            for expr in &cases {
                assert_roundtrip(expr);
            }
        }

        // ==================== Expression::Column Tests ====================

        #[test]
        fn test_column_expressions_roundtrip() {
            let cases: Vec<Expression> =
                vec![col!("my_column"), col!("parent.child"), col!("a.b.c.d")];

            for expr in &cases {
                assert_roundtrip(expr);
            }
        }

        #[test]
        fn test_column_names_roundtrip() {
            let cases: Vec<ColumnName> = vec![
                column_name!("simple"),
                column_name!("a.b.c"),
                ColumnName::default(),
            ];

            for col in &cases {
                assert_roundtrip(col);
            }
        }

        // ==================== Expression Operations Tests ====================

        #[rstest::rstest]
        fn test_unary_expression_roundtrip(
            #[values(
                UnaryExpressionOp::TO_JSON,
                UnaryExpressionOp::ToJson { full_precision_timestamps: true },
                UnaryExpressionOp::UriEncodeFileLocation
            )]
            op: UnaryExpressionOp,
        ) {
            assert_roundtrip(&Expression::unary(op, col!("data")));
        }

        #[test]
        fn test_binary_expressions_roundtrip() {
            let ops = [
                BinaryExpressionOp::Plus,
                BinaryExpressionOp::Minus,
                BinaryExpressionOp::Multiply,
                BinaryExpressionOp::Divide,
            ];

            for op in ops {
                let expr = Expression::binary(op, col!("a"), lit(10));
                assert_roundtrip(&expr);
            }
        }

        #[test]
        fn test_mumbling_bitmap_contains_roundtrip_and_display() {
            let bitmap = encode_positions(&[1]);
            let pred =
                Predicate::try_mumbling_bitmap_contains(bitmap.clone(), col!("value")).unwrap();
            assert_roundtrip(&pred);
            assert_eq!(
                pred.to_string(),
                format!(
                    "MUMBLING_BITMAP_CONTAINS(<{} bytes>, Column(value))",
                    bitmap.len()
                )
            );
        }

        #[test]
        fn test_mumbling_bitmap_contains_rejects_unparseable_bitmap() {
            assert_result_error_with_message(
                Predicate::try_mumbling_bitmap_contains(vec![1, 2, 3], col!("value")),
                "Invalid expression evaluation: MUMBLING_BITMAP_CONTAINS bitmap does not parse",
            );
            let pred = Predicate::try_mumbling_bitmap_contains(encode_positions(&[1]), col!("v"));
            let mut json = serde_json::to_value(pred.unwrap()).unwrap();
            json["MumblingBitmapContains"]["bitmap"] = serde_json::json!([1, 2, 3]);
            let err = serde_json::from_value::<Predicate>(json).unwrap_err();
            assert!(err.to_string().contains("bitmap does not parse"), "{err}");
        }

        #[rstest::rstest]
        #[case(expr!(coalesce(col("a"), col("b"), "default")))]
        #[case(Expression::map_from_entries(
            MapType::new(DataType::STRING, DataType::STRING, true),
            [(lit("tag"), Expression::cast(col!("count"), DataType::STRING))]
        ))]
        fn test_composite_expression_roundtrip(#[case] expr: Expression) {
            assert_roundtrip(&expr);
        }

        #[rstest::rstest]
        #[case::column(Expression::cast(col!("part"), DataType::DATE))]
        #[case::literal(Expression::cast(lit("2025-01-01"), DataType::DATE))]
        #[case::nested(Expression::cast(
            Expression::cast(col!("part"), DataType::STRING),
            DataType::INTEGER,
        ))]
        #[case::strict(Expression::cast_strict(col!("n"), DataType::INTEGER))]
        fn test_cast_expression_roundtrip(#[case] expr: Expression) {
            assert_roundtrip(&expr);
        }

        #[test]
        fn test_safe_cast_serializes_without_options() {
            let json =
                serde_json::to_value(Expression::cast(col!("n"), DataType::INTEGER)).unwrap();
            assert_eq!(json["Cast"].get("options"), None);
        }

        #[rstest::rstest]
        #[case::array_single(Expression::array([lit(7i32)]))]
        #[case::array_mixed(Expression::array([
            col!("a"),
            col!("b"),
            lit(42i64),
        ]))]
        fn test_array_expression_roundtrip(#[case] expr: Expression) {
            assert_roundtrip(&expr);
        }

        #[rstest::rstest]
        fn test_case_when_expression_roundtrip(
            #[values(0, 1, 2)] num_branches: i32,
            #[values(Expression::literal(0), null_lit(DataType::INTEGER))] else_expr: Expression,
        ) {
            let branches = (0..num_branches).map(|i| {
                (
                    col!("a").gt(Expression::literal(i)),
                    Expression::case_when(
                        [(col!("flag").is_null(), Expression::literal(i))],
                        col!("value"),
                    ),
                )
            });
            let expr = Expression::case_when(branches, else_expr.clone());
            if num_branches == 0 {
                assert_eq!(expr, else_expr);
            }
            assert_roundtrip(&expr);
        }

        #[test]
        fn test_nested_arithmetic_expression_roundtrip() {
            // (a + b) * (c - d) / 2
            let left = Expression::binary(BinaryExpressionOp::Plus, col!("a"), col!("b"));
            let right = Expression::binary(BinaryExpressionOp::Minus, col!("c"), col!("d"));
            let mul = Expression::binary(BinaryExpressionOp::Multiply, left, right);
            let expr = Expression::binary(BinaryExpressionOp::Divide, mul, lit(2));
            assert_roundtrip(&expr);
        }

        // ==================== Expression::Struct/StructPatch/Other Tests ====================

        #[test]
        fn test_struct_expression_roundtrip() {
            let expr = Expression::struct_from([
                Arc::new(col!("x")),
                Arc::new(lit(42)),
                Arc::new(lit("hello")),
            ]);
            assert_roundtrip(&expr);
        }

        #[test]
        fn test_transform_expressions_roundtrip() {
            let cases: Vec<Expression> = vec![
                // Identity transform
                Expression::struct_patch(ExpressionStructPatchBuilder::new()).unwrap(),
                // Drop field
                Expression::struct_patch(ExpressionStructPatchBuilder::new().drop("old_column"))
                    .unwrap(),
                // Replace field
                Expression::struct_patch(
                    ExpressionStructPatchBuilder::new().replace("original", lit(0)),
                )
                .unwrap(),
                // Insert fields
                Expression::struct_patch(
                    ExpressionStructPatchBuilder::new()
                        .insert_after("after_col", col!("new_col"))
                        .prepend(lit("prepended"))
                        .append(lit("appended")),
                )
                .unwrap(),
                // Nested transform
                Expression::struct_patch(
                    ExpressionStructPatchBuilder::new_nested(["parent", "child"]).drop("to_drop"),
                )
                .unwrap(),
            ];

            for expr in &cases {
                assert_roundtrip(expr);
            }
        }

        #[test]
        fn test_expression_wrapping_predicate_roundtrip() {
            let pred = Predicate::from_expr(expr!(col("x") == 10));
            let expr = Expression::from_pred(pred);
            assert_roundtrip(&expr);
        }

        #[test]
        fn test_expression_unknown_roundtrip() {
            let expr = Expression::unknown("some_unknown_function()");
            assert_roundtrip(&expr);
        }

        #[test]
        fn test_map_to_struct_expression_roundtrip() {
            let cases: Vec<Expression> = vec![
                Expression::map_to_struct(col!("pv"), MapToStructOptions::default()),
                Expression::map_to_struct(lit("ignored"), MapToStructOptions::default()),
                Expression::map_to_struct(
                    col!("pv"),
                    MapToStructOptions::default().with_timestamp_timezone("America/Los_Angeles"),
                ),
            ];

            for expr in &cases {
                assert_roundtrip(expr);
            }
        }

        #[test]
        fn test_map_to_struct_options_wire_defaults() {
            // Default options stay absent from the serialized shape.
            let default = Expression::map_to_struct(col!("pv"), MapToStructOptions::default());
            let default_json = serde_json::to_value(&default).unwrap();
            assert!(default_json.pointer("/MapToStruct/options").is_none());
            assert_eq!(
                serde_json::from_value::<Expression>(default_json).unwrap(),
                default
            );

            // Explicit UTC is configured input and remains on the wire.
            let explicit_utc = Expression::map_to_struct(
                col!("pv"),
                MapToStructOptions::default().with_timestamp_timezone("UTC"),
            );
            let explicit_utc_json = serde_json::to_value(&explicit_utc).unwrap();
            assert_eq!(
                explicit_utc_json.pointer("/MapToStruct/options/timestamp_timezone"),
                Some(&serde_json::json!("UTC"))
            );
        }

        // ==================== Predicate Tests ====================

        #[test]
        fn test_predicate_basics_roundtrip() {
            let cases: Vec<Predicate> = vec![
                // Boolean expression
                Predicate::from_expr(col!("is_active")),
                // Literals
                Predicate::TRUE,
                Predicate::FALSE,
                // NOT
                Predicate::from_expr(expr!(not(col("x")))),
                // Nested NOT
                Predicate::from_expr(expr!(not(not(col("x") > 5)))),
                // Unknown
                Predicate::unknown("some_unknown_predicate()"),
                // Unary predicates
                Predicate::from_expr(expr!(is_null(col("nullable_col")))),
                Predicate::from_expr(expr!(is_not_null(col("nullable_col")))),
                Predicate::has_uri_scheme(col!("location")),
            ];

            for pred in &cases {
                assert_roundtrip(pred);
            }
        }

        #[test]
        fn test_predicate_null_literal_roundtrip() {
            assert_roundtrip(&Predicate::NULL);
        }

        #[test]
        fn test_predicate_comparisons_roundtrip() {
            let cases: Vec<Predicate> = vec![
                Predicate::from_expr(expr!(col("x") == 42)),
                Predicate::from_expr(expr!(col("status") != "active")),
                Predicate::from_expr(expr!(col("age") < 18)),
                Predicate::from_expr(expr!(col("price") <= 100)),
                Predicate::from_expr(expr!(col("score") > 90)),
                Predicate::from_expr(expr!(col("quantity") >= 1)),
                Predicate::from_expr(expr!(distinct(col("a"), col("b")))),
            ];

            for pred in &cases {
                assert_roundtrip(pred);
            }
        }

        #[test]
        fn test_predicate_in_roundtrip() {
            let array_data = ArrayData::try_new(
                ArrayType::new(DataType::INTEGER, false),
                vec![Scalar::Integer(1), Scalar::Integer(2), Scalar::Integer(3)],
            )
            .unwrap();
            let pred = Predicate::binary(
                BinaryPredicateOp::In,
                col!("x"),
                Expression::Literal(Scalar::Array(array_data)),
            );
            assert_roundtrip(&pred);
        }

        #[test]
        fn test_predicate_junctions_roundtrip() {
            let cases: Vec<Predicate> = vec![
                // Simple AND
                Predicate::from_expr(expr!(and(col("x") > 0, col("x") < 100))),
                // Simple OR
                Predicate::from_expr(expr!(or(
                    col("status") == "active",
                    col("status") == "pending"
                ))),
                // Multiple AND
                Predicate::from_expr(expr!(and(
                    col("x") > 0,
                    col("x") < 100,
                    is_not_null(col("x"))
                ))),
                // Multiple OR
                Predicate::from_expr(expr!(or(
                    col("type") == "A",
                    col("type") == "B",
                    col("type") == "C"
                ))),
                // Nested: (a > 0 AND b < 100) OR (c = 'special')
                Predicate::from_expr(expr!(or(
                    and(col("a") > 0, col("b") < 100),
                    col("c") == "special"
                ))),
            ];

            for pred in &cases {
                assert_roundtrip(pred);
            }
        }

        // ==================== Complex Nested Structures ====================

        #[test]
        fn test_deeply_nested_structures_roundtrip() {
            // COALESCE(a + b, c * d, 0) > 100
            let add = Expression::binary(BinaryExpressionOp::Plus, col!("a"), col!("b"));
            let mul = Expression::binary(BinaryExpressionOp::Multiply, col!("c"), col!("d"));
            let coalesce = Expression::coalesce([add, mul, lit(0)]);
            let pred = Predicate::gt(coalesce, lit(100));
            assert_roundtrip(&pred);

            // Expression wrapping a predicate that references expressions
            let inner_pred = Predicate::and(
                Predicate::from_expr(expr!(col("x") == 1)),
                Predicate::gt(
                    Expression::binary(BinaryExpressionOp::Plus, col!("y"), col!("z")),
                    lit(10),
                ),
            );
            let expr = Expression::from_pred(inner_pred);
            assert_roundtrip(&expr);
        }

        // ==================== Opaque Variant Failure Tests ====================

        #[test]
        fn test_opaque_expression_serialize_fails() {
            use crate::KernelResult;
            use crate::expressions::{OpaqueExpressionOp, ScalarExpressionEvaluator};

            #[derive(Debug, PartialEq)]
            struct TestOpaqueExprOp;

            impl OpaqueExpressionOp for TestOpaqueExprOp {
                fn name(&self) -> &str {
                    "test_opaque"
                }
                fn eval_expr_scalar(
                    &self,
                    _eval_expr: &ScalarExpressionEvaluator<'_>,
                    _exprs: &[Expression],
                ) -> KernelResult<Scalar> {
                    Ok(Scalar::Integer(0))
                }
            }

            let expr = Expression::opaque(TestOpaqueExprOp, [lit(1)]);
            let result = serde_json::to_string(&expr);
            assert_result_error_with_message(result, "Cannot serialize an Opaque Expression");
        }

        #[test]
        fn test_opaque_predicate_serialize_fails() {
            use crate::KernelResult;
            use crate::expressions::{OpaquePredicateOp, ScalarExpressionEvaluator};
            use crate::kernel_predicates::{
                DirectDataSkippingPredicateEvaluator, DirectPredicateEvaluator,
                IndirectDataSkippingPredicateEvaluator,
            };

            #[derive(Debug, PartialEq)]
            struct TestOpaquePredOp;

            impl OpaquePredicateOp for TestOpaquePredOp {
                fn name(&self) -> &str {
                    "test_opaque_pred"
                }
                fn eval_pred_scalar(
                    &self,
                    _eval_expr: &ScalarExpressionEvaluator<'_>,
                    _eval_pred: &DirectPredicateEvaluator<'_>,
                    _exprs: &[Expression],
                    _inverted: bool,
                ) -> KernelResult<Option<bool>> {
                    Ok(Some(true))
                }
                fn eval_as_data_skipping_predicate(
                    &self,
                    _evaluator: &DirectDataSkippingPredicateEvaluator<'_>,
                    _exprs: &[Expression],
                    _inverted: bool,
                ) -> Option<bool> {
                    Some(true)
                }
                fn as_data_skipping_predicate(
                    &self,
                    _evaluator: &IndirectDataSkippingPredicateEvaluator<'_>,
                    _exprs: &[Expression],
                    _inverted: bool,
                ) -> Option<Predicate> {
                    None
                }
            }

            let pred = Predicate::opaque(TestOpaquePredOp, [lit(1)]);
            let result = serde_json::to_string(&pred);
            assert_result_error_with_message(result, "Cannot serialize an Opaque Predicate");
        }
    }

    #[test]
    fn single_element_and_from_returns_unwrapped_predicate() {
        let inner = Pred::gt(col!("x"), lit(0));
        let result = Pred::and_from([inner.clone()]);
        assert_eq!(result, inner);
    }

    #[test]
    fn single_element_or_from_returns_unwrapped_predicate() {
        let inner = Pred::gt(col!("x"), lit(0));
        let result = Pred::or_from([inner.clone()]);
        assert_eq!(result, inner);
    }

    #[test]
    fn multi_element_and_from_returns_junction() {
        let p1 = Pred::gt(col!("x"), lit(0));
        let p2 = Pred::lt(col!("x"), lit(100));
        let result = Pred::and_from([p1.clone(), p2.clone()]);
        assert!(matches!(result, Pred::Junction(ref j) if j.preds.len() == 2));
        assert_eq!(result, Pred::and(p1, p2));
    }

    #[test]
    fn empty_and_from_returns_identity_literal() {
        let result = Pred::and_from(std::iter::empty());
        assert_eq!(result, Pred::TRUE);
    }

    #[test]
    fn empty_or_from_returns_identity_literal() {
        let result = Pred::or_from(std::iter::empty());
        assert_eq!(result, Pred::FALSE);
    }
}
