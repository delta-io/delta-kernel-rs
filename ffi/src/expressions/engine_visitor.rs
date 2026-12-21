//! Defines [`EngineExpressionVisitor`]. This is a visitor that can be used to convert the kernel's
//! [`Expression`] or [`Predicate`] to an engine's native expression format.
use std::ffi::c_void;

use delta_kernel::expressions::{
    ArrayData, BinaryExpression, BinaryExpressionOp, BinaryPredicate, BinaryPredicateOp,
    CaseWhenExpression, ColumnName, Expression, ExpressionRef, ExpressionStructPatch,
    JunctionPredicate, JunctionPredicateOp, MUMBLING_BITMAP_CONTAINS_NAME, MapData,
    MapToStructExpression, OpaqueExpression, OpaqueExpressionOpRef, OpaquePredicate,
    OpaquePredicateOpRef, ParseJsonExpression, Predicate, Scalar, StructData, UnaryExpression,
    UnaryExpressionOp, UnaryPredicate, UnaryPredicateOp, VariadicExpression, VariadicExpressionOp,
};

use crate::expressions::{
    FfiMapToStructOptions, SharedExpression, SharedOpaqueExpressionOp, SharedOpaquePredicateOp,
    SharedPredicate,
};
use crate::handle::Handle;
use crate::{
    FfiIntervalDayToSecondType, FfiIntervalYearToMonthType, FfiTypeDescriptor, KernelStringSlice,
    SharedSchema, kernel_string_slice,
};

type VisitLiteralFn<T> = extern "C" fn(data: *mut c_void, sibling_list_id: usize, value: T);
type VisitIntervalYearMonthFn = extern "C" fn(
    data: *mut c_void,
    sibling_list_id: usize,
    value: i32,
    qualifier: FfiIntervalYearToMonthType,
);
type VisitIntervalDayTimeFn = extern "C" fn(
    data: *mut c_void,
    sibling_list_id: usize,
    micros: i64,
    qualifier: FfiIntervalDayToSecondType,
);
type VisitUnaryFn = extern "C" fn(data: *mut c_void, sibling_list_id: usize, child_list_id: usize);
type VisitBinaryFn = extern "C" fn(data: *mut c_void, sibling_list_id: usize, child_list_id: usize);
type VisitVariadicFn =
    extern "C" fn(data: *mut c_void, sibling_list_id: usize, child_list_id: usize);
type VisitJunctionFn =
    extern "C" fn(data: *mut c_void, sibling_list_id: usize, child_list_id: usize);
type VisitToJsonFn = extern "C" fn(
    data: *mut c_void,
    sibling_list_id: usize,
    child_list_id: usize,
    full_precision_timestamps: bool,
);
type VisitParseJsonFn = extern "C" fn(
    data: *mut c_void,
    sibling_list_id: usize,
    child_list_id: usize,
    output_schema: Handle<SharedSchema>,
);
type VisitMapToStructFn = extern "C" fn(
    data: *mut c_void,
    sibling_list_id: usize,
    child_list_id: usize,
    options: *const FfiMapToStructOptions,
);
type VisitColumnFn = extern "C" fn(
    data: *mut c_void,
    sibling_list_id: usize,
    parts: *const KernelStringSlice,
    parts_len: usize,
);

/// The [`EngineExpressionVisitor`] defines a visitor system to allow engines to build their own
/// representation of a kernel expression or predicate.
///
/// The model is list based. When the kernel needs a list, it will ask engine to allocate one of a
/// particular size. Once allocated the engine returns an `id`, which can be any integer identifier
/// ([`usize`]) the engine wants, and will be passed back to the engine to identify the list in the
/// future.
///
/// Every expression the kernel visits belongs to some list of "sibling" elements. The schema
/// itself is a list of schema elements, and every complex type (struct expression, array, junction,
/// etc) contains a list of "child" elements.
///  1. Before visiting any complex expression type, the kernel asks the engine to allocate a list
///     to hold its children
///  2. When visiting any expression element, the kernel passes its parent's "child list" as the
///     "sibling list" the element should be appended to:
///      - For a struct literal, first visit each struct field and visit each value
///      - For a struct expression, visit each sub expression.
///      - For an array literal, visit each of the elements.
///      - For a junction `and` or `or` expression, visit each sub-expression.
///      - For a binary operator expression, visit the left and right operands.
///      - For a unary `is null` or `not` expression, visit the sub-expression.
///  3. When visiting a complex expression, the kernel also passes the "child list" containing that
///     element's (already-visited) children.
///  4. The [`visit_expression`] method returns the id of the list of top-level columns
///
/// WARNING: The visitor MUST NOT retain internal references to string slices or binary data passed
/// to visitor methods
/// TODO: Visit type information in struct field. This will likely involve using the schema visitor.
/// Note that struct literals are currently in flux, and may change significantly. Here is the
/// relevant issue: <https://github.com/delta-io/delta-kernel-rs/issues/412>
#[repr(C)]
pub struct EngineExpressionVisitor {
    /// An opaque engine state pointer
    pub data: *mut c_void,
    /// Creates a new expression list, optionally reserving capacity up front
    pub make_field_list: extern "C" fn(data: *mut c_void, reserve: usize) -> usize,
    /// Visit a 32bit `integer` belonging to the list identified by `sibling_list_id`.
    pub visit_literal_int: VisitLiteralFn<i32>,
    /// Visit a 64bit `long`  belonging to the list identified by `sibling_list_id`.
    pub visit_literal_long: VisitLiteralFn<i64>,
    /// Visit a 16bit `short` belonging to the list identified by `sibling_list_id`.
    pub visit_literal_short: VisitLiteralFn<i16>,
    /// Visit an 8bit `byte` belonging to the list identified by `sibling_list_id`.
    pub visit_literal_byte: VisitLiteralFn<i8>,
    /// Visit a 32bit `float` belonging to the list identified by `sibling_list_id`.
    pub visit_literal_float: VisitLiteralFn<f32>,
    /// Visit a 64bit `double` belonging to the list identified by `sibling_list_id`.
    pub visit_literal_double: VisitLiteralFn<f64>,
    /// Visit a `string` belonging to the list identified by `sibling_list_id`.
    pub visit_literal_string: VisitLiteralFn<KernelStringSlice>,
    /// Visit a `boolean` belonging to the list identified by `sibling_list_id`.
    pub visit_literal_bool: VisitLiteralFn<bool>,
    /// Visit a 64bit timestamp belonging to the list identified by `sibling_list_id`.
    /// The timestamp is microsecond precision and adjusted to UTC.
    pub visit_literal_timestamp: VisitLiteralFn<i64>,
    /// Visit a 64bit timestamp belonging to the list identified by `sibling_list_id`.
    /// The timestamp is microsecond precision with no timezone.
    pub visit_literal_timestamp_ntz: VisitLiteralFn<i64>,
    /// Visit a 32bit integer `date` representing days since UNIX epoch 1970-01-01.  The `date`
    /// belongs to the list identified by `sibling_list_id`.
    pub visit_literal_date: VisitLiteralFn<i32>,
    /// Visit a year-month interval literal as a signed month count with its exact qualifier.
    pub visit_literal_interval_year_month: VisitIntervalYearMonthFn,
    /// Visit a day-time interval literal as a signed microsecond count with its exact qualifier.
    pub visit_literal_interval_day_time: VisitIntervalDayTimeFn,
    /// Visit binary data at the `buffer` with length `len` belonging to the list identified by
    /// `sibling_list_id`.
    pub visit_literal_binary:
        extern "C" fn(data: *mut c_void, sibling_list_id: usize, buffer: *const u8, len: usize),
    /// Visit a 128bit `decimal` value with the given precision and scale. The 128bit integer
    /// is split into the most significant 64 bits in `value_ms`, and the least significant 64
    /// bits in `value_ls`. The `decimal` belongs to the list identified by `sibling_list_id`.
    pub visit_literal_decimal: extern "C" fn(
        data: *mut c_void,
        sibling_list_id: usize,
        value_ms: i64,
        value_ls: u64,
        precision: u8,
        scale: u8,
    ),
    /// Visit a struct literal belonging to the list identified by `sibling_list_id`.
    /// The field names of the struct are in a list identified by `child_field_list_id`.
    /// The values of the struct are in a list identified by `child_value_list_id`.
    pub visit_literal_struct: extern "C" fn(
        data: *mut c_void,
        sibling_list_id: usize,
        child_field_list_id: usize,
        child_value_list_id: usize,
    ),
    /// Visit an array literal belonging to the list identified by `sibling_list_id`.
    /// The values of the array are in a list identified by `child_list_id`.
    pub visit_literal_array:
        extern "C" fn(data: *mut c_void, sibling_list_id: usize, child_list_id: usize),
    /// Visit a map literal belonging to the list identified by `sibling_list_id`.
    /// The keys of the map are in order in a list identified by `key_list_id`. The values of the
    /// map are in order in a list identified by `value_list_id`.
    pub visit_literal_map: extern "C" fn(
        data: *mut c_void,
        sibling_list_id: usize,
        key_list_id: usize,
        value_list_id: usize,
    ),
    /// Visits a typed null value belonging to the list identified by `sibling_list_id`.
    ///
    /// `nullable_type` carries decimal parameters and preserves year-month interval qualifiers.
    /// Day-time interval descriptors carry only the family, without the qualifier.
    /// `FfiTypeDescriptor::NonPrimitive` reports types that require a schema visitor or opaque
    /// expression for reconstruction.
    pub visit_literal_null:
        extern "C" fn(data: *mut c_void, sibling_list_id: usize, nullable_type: FfiTypeDescriptor),
    /// Visits an `and` expression belonging to the list identified by `sibling_list_id`.
    /// The sub-expressions of the array are in a list identified by `child_list_id`
    pub visit_and: VisitJunctionFn,
    /// Visits an `or` expression belonging to the list identified by `sibling_list_id`.
    /// The sub-expressions of the array are in a list identified by `child_list_id`
    pub visit_or: VisitJunctionFn,
    /// Visits a `not` expression belonging to the list identified by `sibling_list_id`.
    /// The sub-expression will be in a _one_ item list identified by `child_list_id`
    pub visit_not: VisitUnaryFn,
    /// Visits a `is_null` expression belonging to the list identified by `sibling_list_id`.
    /// The sub-expression will be in a _one_ item list identified by `child_list_id`
    pub visit_is_null: VisitUnaryFn,
    /// Visits a `has_uri_scheme` predicate belonging to the list identified by `sibling_list_id`.
    /// The sub-expression will be in a _one_ item list identified by `child_list_id`.
    /// See [`UnaryPredicateOp::HasUriScheme`] for the semantics the implementation must follow.
    pub visit_has_uri_scheme: VisitUnaryFn,
    /// Visits the `ToJson` unary operator belonging to the list identified by `sibling_list_id`.
    /// The sub-expression will be in a _one_ item list identified by `child_list_id`.
    /// See [`UnaryExpressionOp::ToJson`] for the encoding the implementation must produce; in
    /// particular, timestamps carry exactly three fractional digits, truncated, unless
    /// `full_precision_timestamps` is set, in which case they carry all six microsecond digits.
    pub visit_to_json: VisitToJsonFn,
    /// Visits the `UriEncodeFileLocation` unary operator belonging to the list identified by
    /// `sibling_list_id`. The sub-expression will be in a _one_ item list identified by
    /// `child_list_id`. See [`UnaryExpressionOp::UriEncodeFileLocation`] for the encoding the
    /// implementation must produce.
    pub visit_uri_encode_file_location: VisitUnaryFn,
    /// Visits the `MapLen` unary operator belonging to the list identified by `sibling_list_id`.
    /// The map sub-expression will be in a _one_ item list identified by `child_list_id`. See
    /// [`UnaryExpressionOp::MapLen`] for the result the implementation must produce.
    pub visit_map_len: VisitUnaryFn,
    /// Visits the `ParseJson` expression belonging to the list identified by `sibling_list_id`.
    /// The sub-expression (JSON string) will be in a _one_ item list identified by
    /// `child_list_id`. The `output_schema` handle specifies the schema to parse the JSON
    /// into. See [`ParseJsonExpression`] for NULL-input and parse-failure semantics.
    pub visit_parse_json: VisitParseJsonFn,
    /// Visits a `MapToStruct` expression. The sub-expression is in the one-item list identified by
    /// `child_list_id`. `options` and its contents are borrowed for the duration of the callback.
    pub visit_map_to_struct: VisitMapToStructFn,
    /// Visits the `LessThan` binary operator belonging to the list identified by
    /// `sibling_list_id`. The operands will be in a _two_ item list identified by
    /// `child_list_id`
    pub visit_lt: VisitBinaryFn,
    /// Visits the `GreaterThan` binary operator belonging to the list identified by
    /// `sibling_list_id`. The operands will be in a _two_ item list identified by
    /// `child_list_id`
    pub visit_gt: VisitBinaryFn,
    /// Visits the `Equal` binary operator belonging to the list identified by `sibling_list_id`.
    /// The operands will be in a _two_ item list identified by `child_list_id`
    pub visit_eq: VisitBinaryFn,
    /// Visits the `Distinct` binary operator belonging to the list identified by
    /// `sibling_list_id`. The operands will be in a _two_ item list identified by
    /// `child_list_id`
    pub visit_distinct: VisitBinaryFn,
    /// Visits the `In` binary operator belonging to the list identified by `sibling_list_id`.
    /// The operands will be in a _two_ item list identified by `child_list_id`
    pub visit_in: VisitBinaryFn,
    /// Visits the `MapHasKey` binary operator belonging to the list identified by
    /// `sibling_list_id`. The map and key operands will be in a _two_ item list identified by
    /// `child_list_id`. See [`BinaryPredicateOp::MapHasKey`] for the result the implementation
    /// must produce.
    pub visit_map_has_key: VisitBinaryFn,
    /// Visits the `Add` binary operator belonging to the list identified by `sibling_list_id`.
    /// The operands will be in a _two_ item list identified by `child_list_id`
    pub visit_add: VisitBinaryFn,
    /// Visits the `Minus` binary operator belonging to the list identified by `sibling_list_id`.
    /// The operands will be in a _two_ item list identified by `child_list_id`
    pub visit_minus: VisitBinaryFn,
    /// Visits the `Multiply` binary operator belonging to the list identified by
    /// `sibling_list_id`. The operands will be in a _two_ item list identified by
    /// `child_list_id`
    pub visit_multiply: VisitBinaryFn,
    /// Visits the `Divide` binary operator belonging to the list identified by `sibling_list_id`.
    /// The operands will be in a _two_ item list identified by `child_list_id`
    pub visit_divide: VisitBinaryFn,
    /// Visits the `Coalesce` variadic operator belonging to the list identified by
    /// `sibling_list_id`. The operands will be in a list identified by `child_list_id`
    pub visit_coalesce: VisitVariadicFn,
    /// Visits the `Array` variadic constructor belonging to the list identified by
    /// `sibling_list_id`. The element expressions will be in a list identified by
    /// `child_list_id`.
    pub visit_array: VisitVariadicFn,
    /// Visits a `column` belonging to the list identified by `sibling_list_id`.
    ///
    /// `parts` contains the ordered field-name parts of the column. Each part is valid only for
    /// the duration of this callback.
    pub visit_column: VisitColumnFn,
    /// Visits a `Struct` expression belonging to the list identified by `sibling_list_id`.
    /// The sub-expressions (fields) of the struct are in a list identified by `child_list_id`
    pub visit_struct_expr:
        extern "C" fn(data: *mut c_void, sibling_list_id: usize, child_list_id: usize),
    /// Visits a `StructPatch` expression belonging to the list identified by `sibling_list_id`.
    /// The `input_path_list_id` is a zero-or-one item list containing the patch's input path as a
    /// column reference. The `prepended_field_list_id` and `appended_field_list_id` identify
    /// expression lists to emit before and after the named input fields. The
    /// `field_patch_list_id` identifies the list of named field patches to apply. See also
    /// [`Self::visit_field_patch`].
    pub visit_struct_patch_expr: extern "C" fn(
        data: *mut c_void,
        sibling_list_id: usize,
        input_path_list_id: usize,
        prepended_field_list_id: usize,
        field_patch_list_id: usize,
        appended_field_list_id: usize,
    ),
    /// Visits one named field patch of a `StructPatch` expression that owns the list identified by
    /// `sibling_list_id`.
    ///
    /// The `insertion_expr_list_id` identifies expressions to emit after this field's output
    /// position. If `keep_input` is true, the original input field is emitted before these
    /// insertions. If `keep_input` is false, the original input field is omitted and the first
    /// insertion, if present, occupies the input field's output position. The `optional` flag
    /// indicates that the patch is silently ignored when the input field does not exist.
    pub visit_field_patch: extern "C" fn(
        data: *mut c_void,
        sibling_list_id: usize,
        field_name: KernelStringSlice,
        insertion_expr_list_id: usize,
        keep_input: bool,
        optional: bool,
    ),
    /// Visits the operator (`op`) and children (`child_list_id`) of an opaque expression belonging
    /// to the list identified by `sibling_list_id`.
    pub visit_opaque_expr: extern "C" fn(
        data: *mut c_void,
        sibling_list_id: usize,
        op: Handle<SharedOpaqueExpressionOp>,
        child_list_id: usize,
    ),
    /// Visits the operator (`op`) and children (`child_list_id`) of an opaque predicate belonging
    /// to the list identified by `sibling_list_id`.
    pub visit_opaque_pred: extern "C" fn(
        data: *mut c_void,
        sibling_list_id: usize,
        op: Handle<SharedOpaquePredicateOp>,
        child_list_id: usize,
    ),
    /// Visits only an expression or predicate name in the list identified by `sibling_list_id`.
    /// Kernel MAP and CAST expressions also use this callback, without operands or structured type
    /// information, so they cannot be reconstructed from it. Engines must reject names they do not
    /// support.
    pub visit_unknown:
        extern "C" fn(data: *mut c_void, sibling_list_id: usize, name: KernelStringSlice),
    /// Visits a CASE WHEN expression belonging to the list identified by `sibling_list_id`.
    /// Conditions (predicates) and results (expressions) are in separate lists identified by
    /// `condition_list_id` and `result_list_id`, with matching order and length.
    /// `else_list_id` identifies a list containing exactly one fallback expression.
    pub visit_case_when: extern "C" fn(
        data: *mut c_void,
        sibling_list_id: usize,
        condition_list_id: usize,
        result_list_id: usize,
        else_list_id: usize,
    ),
}

/// Visit the expression of the passed [`SharedExpression`] Handle using the provided `visitor`.
/// See the documentation of [`EngineExpressionVisitor`] for a description of how this visitor
/// works.
///
/// This method returns the id that the engine generated for the top level expression
///
/// # Safety
///
/// The caller must pass a valid SharedExpression Handle and expression visitor
#[unsafe(no_mangle)]
pub unsafe extern "C" fn visit_expression(
    expression: &Handle<SharedExpression>,
    visitor: &mut EngineExpressionVisitor,
) -> usize {
    let expression = unsafe { expression.as_ref() };
    visit_expression_internal(expression, visitor)
}

/// Visit the expression of the passed [`Expression`] pointer using the provided `visitor`.  See the
/// documentation of [`EngineExpressionVisitor`] for a description of how this visitor works.
///
/// This method returns the id that the engine generated for the top level expression
///
/// # Safety
///
/// The caller must pass a valid Expression pointer and expression visitor
#[unsafe(no_mangle)]
pub unsafe extern "C" fn visit_expression_ref(
    expression: &Expression,
    visitor: &mut EngineExpressionVisitor,
) -> usize {
    visit_expression_internal(expression, visitor)
}

/// Visit the predicate of the passed [`SharedPredicate`] Handle using the provided `visitor`.
/// See the documentation of [`EngineExpressionVisitor`] for a description of how this visitor
/// works.
///
/// This method returns the id that the engine generated for the top level predicate
///
/// # Safety
///
/// The caller must pass a valid SharedPredicate Handle and expression visitor
#[unsafe(no_mangle)]
pub unsafe extern "C" fn visit_predicate(
    predicate: &Handle<SharedPredicate>,
    visitor: &mut EngineExpressionVisitor,
) -> usize {
    let predicate = unsafe { predicate.as_ref() };
    visit_predicate_internal(predicate, visitor)
}

/// Visit the predicate of the passed [`Predicate`] pointer using the provided `visitor`.  See the
/// documentation of [`EngineExpressionVisitor`] for a description of how this visitor works.
///
/// This method returns the id that the engine generated for the top level predicate
///
/// # Safety
///
/// The caller must pass a valid Predicate pointer and expression visitor
#[unsafe(no_mangle)]
pub unsafe extern "C" fn visit_predicate_ref(
    predicate: &Predicate,
    visitor: &mut EngineExpressionVisitor,
) -> usize {
    visit_predicate_internal(predicate, visitor)
}

macro_rules! call {
    ( $visitor:ident, $visitor_fn:ident $(, $extra_args:expr) *) => {
        ($visitor.$visitor_fn)($visitor.data $(, $extra_args) *)
    };
}

fn visit_expression_array(
    visitor: &mut EngineExpressionVisitor,
    array: &ArrayData,
    sibling_list_id: usize,
) {
    let elements = array.array_elements();
    let child_list_id = call!(visitor, make_field_list, elements.len());
    for scalar in elements {
        visit_expression_scalar(visitor, scalar, child_list_id);
    }
    call!(visitor, visit_literal_array, sibling_list_id, child_list_id);
}

fn visit_expression_map(
    visitor: &mut EngineExpressionVisitor,
    map_data: &MapData,
    sibling_list_id: usize,
) {
    let pairs = map_data.pairs();
    let key_list_id = call!(visitor, make_field_list, pairs.len());
    let value_list_id = call!(visitor, make_field_list, pairs.len());
    for (key, val) in pairs {
        visit_expression_scalar(visitor, key, key_list_id);
        visit_expression_scalar(visitor, val, value_list_id);
    }
    call!(
        visitor,
        visit_literal_map,
        sibling_list_id,
        key_list_id,
        value_list_id
    );
}

fn visit_expression_struct_literal(
    visitor: &mut EngineExpressionVisitor,
    struct_data: &StructData,
    sibling_list_id: usize,
) {
    let child_value_list_id = call!(visitor, make_field_list, struct_data.fields().len());
    let child_field_list_id = call!(visitor, make_field_list, struct_data.fields().len());
    for (field, value) in struct_data.fields().zip(struct_data.values()) {
        let field_name = field.name();
        call!(
            visitor,
            visit_literal_string,
            child_field_list_id,
            kernel_string_slice!(field_name)
        );
        visit_expression_scalar(visitor, value, child_value_list_id);
    }
    call!(
        visitor,
        visit_literal_struct,
        sibling_list_id,
        child_field_list_id,
        child_value_list_id
    )
}

fn visit_expression_column(
    visitor: &mut EngineExpressionVisitor,
    name: &ColumnName,
    sibling_list_id: usize,
) {
    let parts: Vec<_> = name
        .path()
        .iter()
        .map(|part| kernel_string_slice!(part))
        .collect();
    call!(
        visitor,
        visit_column,
        sibling_list_id,
        parts.as_ptr(),
        parts.len()
    );
}

fn visit_expression_struct(
    visitor: &mut EngineExpressionVisitor,
    exprs: &[ExpressionRef],
    sibling_list_id: usize,
) {
    let child_list_id = visit_expression_list(visitor, exprs);
    call!(visitor, visit_struct_expr, sibling_list_id, child_list_id)
}

fn visit_expression_list(visitor: &mut EngineExpressionVisitor, exprs: &[ExpressionRef]) -> usize {
    let child_list_id = call!(visitor, make_field_list, exprs.len());
    for expr in exprs {
        visit_expression_impl(visitor, expr, child_list_id);
    }
    child_list_id
}

fn visit_expression_struct_patch(
    visitor: &mut EngineExpressionVisitor,
    patch: &ExpressionStructPatch,
    sibling_list_id: usize,
) {
    // Treat the input path like a zero-or-one column expression list.
    let path_len = usize::from(patch.input_path.is_some());
    let path_list_id = call!(visitor, make_field_list, path_len);
    if let Some(ref column_name) = patch.input_path {
        visit_expression_column(visitor, column_name, path_list_id);
    };

    let prepended_field_list_id = visit_expression_list(visitor, &patch.prepended_fields);
    let appended_field_list_id = visit_expression_list(visitor, &patch.appended_fields);

    // Process each named field patch in turn. Field patch order is not semantically meaningful;
    // engines should apply field patches according to input schema order.
    let field_patch_list_id = call!(visitor, make_field_list, patch.field_patches.len());
    for (field_name, field_patch) in &patch.field_patches {
        let insertion_expr_list_id = visit_expression_list(visitor, &field_patch.insertions);
        call!(
            visitor,
            visit_field_patch,
            field_patch_list_id,
            kernel_string_slice!(field_name),
            insertion_expr_list_id,
            field_patch.keep_input,
            field_patch.optional
        );
    }

    // Attach the field patches to the parent struct patch.
    call!(
        visitor,
        visit_struct_patch_expr,
        sibling_list_id,
        path_list_id,
        prepended_field_list_id,
        field_patch_list_id,
        appended_field_list_id
    );
}

fn visit_expression_opaque(
    visitor: &mut EngineExpressionVisitor,
    op: &OpaqueExpressionOpRef,
    exprs: &[Expression],
    sibling_list_id: usize,
) {
    let child_list_id = call!(visitor, make_field_list, exprs.len());
    for expr in exprs {
        visit_expression_impl(visitor, expr, child_list_id);
    }
    let op = Handle::from(op.clone());
    call!(
        visitor,
        visit_opaque_expr,
        sibling_list_id,
        op,
        child_list_id
    );
}

fn visit_predicate_junction(
    visitor: &mut EngineExpressionVisitor,
    op: &JunctionPredicateOp,
    preds: &[Predicate],
    sibling_list_id: usize,
) {
    let child_list_id = call!(visitor, make_field_list, preds.len());
    for pred in preds {
        visit_predicate_impl(visitor, pred, child_list_id);
    }

    let visit_fn = match op {
        JunctionPredicateOp::And => &visitor.visit_and,
        JunctionPredicateOp::Or => &visitor.visit_or,
    };
    visit_fn(visitor.data, sibling_list_id, child_list_id);
}

fn visit_predicate_opaque(
    visitor: &mut EngineExpressionVisitor,
    op: &OpaquePredicateOpRef,
    exprs: &[Expression],
    sibling_list_id: usize,
) {
    let child_list_id = call!(visitor, make_field_list, exprs.len());
    for expr in exprs {
        visit_expression_impl(visitor, expr, child_list_id);
    }
    let op = Handle::from(op.clone());
    call!(
        visitor,
        visit_opaque_pred,
        sibling_list_id,
        op,
        child_list_id
    );
}

fn visit_unknown(visitor: &mut EngineExpressionVisitor, sibling_list_id: usize, name: &str) {
    call!(
        visitor,
        visit_unknown,
        sibling_list_id,
        kernel_string_slice!(name)
    );
}

fn visit_expression_scalar(
    visitor: &mut EngineExpressionVisitor,
    scalar: &Scalar,
    sibling_list_id: usize,
) {
    match scalar {
        Scalar::Integer(val) => call!(visitor, visit_literal_int, sibling_list_id, *val),
        Scalar::Long(val) => call!(visitor, visit_literal_long, sibling_list_id, *val),
        Scalar::Short(val) => call!(visitor, visit_literal_short, sibling_list_id, *val),
        Scalar::Byte(val) => call!(visitor, visit_literal_byte, sibling_list_id, *val),
        Scalar::Float(val) => call!(visitor, visit_literal_float, sibling_list_id, *val),
        Scalar::Double(val) => {
            call!(visitor, visit_literal_double, sibling_list_id, *val)
        }
        Scalar::String(val) => {
            let val = kernel_string_slice!(val);
            call!(visitor, visit_literal_string, sibling_list_id, val)
        }
        Scalar::Boolean(val) => call!(visitor, visit_literal_bool, sibling_list_id, *val),
        Scalar::Timestamp(val) => {
            call!(visitor, visit_literal_timestamp, sibling_list_id, *val)
        }
        Scalar::TimestampNtz(val) => {
            call!(visitor, visit_literal_timestamp_ntz, sibling_list_id, *val)
        }
        Scalar::Date(val) => call!(visitor, visit_literal_date, sibling_list_id, *val),
        Scalar::Binary(buf) => call!(
            visitor,
            visit_literal_binary,
            sibling_list_id,
            buf.as_ptr(),
            buf.len()
        ),
        Scalar::Decimal(v) => {
            call!(
                visitor,
                visit_literal_decimal,
                sibling_list_id,
                (v.bits() >> 64) as i64,
                v.bits() as u64,
                v.precision(),
                v.scale()
            )
        }
        Scalar::Null(data_type) => {
            let nullable_type = FfiTypeDescriptor::from_data_type(data_type);
            call!(visitor, visit_literal_null, sibling_list_id, nullable_type)
        }
        Scalar::IntervalYearMonth(val) => {
            call!(
                visitor,
                visit_literal_interval_year_month,
                sibling_list_id,
                val.months(),
                (*val.ty()).into()
            )
        }
        Scalar::IntervalDayTime(val) => {
            call!(
                visitor,
                visit_literal_interval_day_time,
                sibling_list_id,
                val.micros(),
                (*val.ty()).into()
            )
        }
        Scalar::Struct(struct_data) => {
            visit_expression_struct_literal(visitor, struct_data, sibling_list_id)
        }
        Scalar::Array(array) => visit_expression_array(visitor, array, sibling_list_id),
        Scalar::Map(map_data) => visit_expression_map(visitor, map_data, sibling_list_id),
    }
}

fn visit_expression_impl(
    visitor: &mut EngineExpressionVisitor,
    expression: &Expression,
    sibling_list_id: usize,
) {
    match expression {
        Expression::Literal(scalar) => visit_expression_scalar(visitor, scalar, sibling_list_id),
        Expression::Column(name) => visit_expression_column(visitor, name, sibling_list_id),
        Expression::Struct(exprs, _) => visit_expression_struct(visitor, exprs, sibling_list_id),
        Expression::StructPatch(patch) => {
            visit_expression_struct_patch(visitor, patch, sibling_list_id)
        }
        Expression::Predicate(pred) => visit_predicate_impl(visitor, pred, sibling_list_id),
        Expression::Unary(UnaryExpression { op, expr }) => {
            let child_list_id = call!(visitor, make_field_list, 1);
            visit_expression_impl(visitor, expr, child_list_id);
            match op {
                UnaryExpressionOp::ToJson {
                    full_precision_timestamps,
                } => (visitor.visit_to_json)(
                    visitor.data,
                    sibling_list_id,
                    child_list_id,
                    *full_precision_timestamps,
                ),
                UnaryExpressionOp::UriEncodeFileLocation => (visitor
                    .visit_uri_encode_file_location)(
                    visitor.data,
                    sibling_list_id,
                    child_list_id,
                ),
                UnaryExpressionOp::MapLen => {
                    (visitor.visit_map_len)(visitor.data, sibling_list_id, child_list_id)
                }
            }
        }
        Expression::Binary(BinaryExpression { op, left, right }) => {
            let child_list_id = call!(visitor, make_field_list, 2);
            visit_expression_impl(visitor, left, child_list_id);
            visit_expression_impl(visitor, right, child_list_id);
            let visit_fn = match op {
                BinaryExpressionOp::Plus => visitor.visit_add,
                BinaryExpressionOp::Minus => visitor.visit_minus,
                BinaryExpressionOp::Multiply => visitor.visit_multiply,
                BinaryExpressionOp::Divide => visitor.visit_divide,
            };
            visit_fn(visitor.data, sibling_list_id, child_list_id);
        }
        Expression::Variadic(VariadicExpression { op, exprs }) => {
            let child_list_id = call!(visitor, make_field_list, exprs.len());
            for expr in exprs {
                visit_expression_impl(visitor, expr, child_list_id);
            }
            let visit_fn = match op {
                VariadicExpressionOp::Coalesce => visitor.visit_coalesce,
                VariadicExpressionOp::Array => visitor.visit_array,
            };
            visit_fn(visitor.data, sibling_list_id, child_list_id);
        }
        Expression::CaseWhen(CaseWhenExpression {
            branches,
            else_expr,
        }) => {
            let condition_list_id = call!(visitor, make_field_list, branches.len());
            let result_list_id = call!(visitor, make_field_list, branches.len());
            let else_list_id = call!(visitor, make_field_list, 1);
            for (condition, result) in branches {
                visit_predicate_impl(visitor, condition, condition_list_id);
                visit_expression_impl(visitor, result, result_list_id);
            }
            visit_expression_impl(visitor, else_expr, else_list_id);
            call!(
                visitor,
                visit_case_when,
                sibling_list_id,
                condition_list_id,
                result_list_id,
                else_list_id
            );
        }
        Expression::Opaque(OpaqueExpression { op, exprs }) => {
            visit_expression_opaque(visitor, op, exprs, sibling_list_id)
        }
        Expression::ParseJson(ParseJsonExpression {
            json_expr,
            output_schema,
        }) => {
            let child_list_id = call!(visitor, make_field_list, 1);
            visit_expression_impl(visitor, json_expr, child_list_id);
            let schema_handle = Handle::from(output_schema.clone());
            call!(
                visitor,
                visit_parse_json,
                sibling_list_id,
                child_list_id,
                schema_handle
            );
        }
        Expression::MapToStruct(MapToStructExpression { map_expr, options }) => {
            let child_list_id = call!(visitor, make_field_list, 1);
            visit_expression_impl(visitor, map_expr, child_list_id);
            let options = FfiMapToStructOptions::from_kernel(options);
            call!(
                visitor,
                visit_map_to_struct,
                sibling_list_id,
                child_list_id,
                &raw const options
            );
        }
        Expression::Map(_) => visit_unknown(visitor, sibling_list_id, "map"),
        // TODO(#2975): Add a dedicated visitor callback for cast expressions.
        Expression::Cast(cast) => visit_unknown(visitor, sibling_list_id, &cast.unknown_name()),
        Expression::Unknown(name) => visit_unknown(visitor, sibling_list_id, name),
    }
}

fn visit_predicate_impl(
    visitor: &mut EngineExpressionVisitor,
    predicate: &Predicate,
    sibling_list_id: usize,
) {
    match predicate {
        Predicate::BooleanExpression(expr) => visit_expression_impl(visitor, expr, sibling_list_id),
        Predicate::Not(pred) => {
            let child_list_id = call!(visitor, make_field_list, 1);
            visit_predicate_impl(visitor, pred, child_list_id);
            call!(visitor, visit_not, sibling_list_id, child_list_id);
        }
        Predicate::Unary(UnaryPredicate { op, expr }) => {
            let child_list_id = call!(visitor, make_field_list, 1);
            visit_expression_impl(visitor, expr, child_list_id);
            let visit_fn = match op {
                UnaryPredicateOp::IsNull => visitor.visit_is_null,
                UnaryPredicateOp::HasUriScheme => visitor.visit_has_uri_scheme,
            };
            visit_fn(visitor.data, sibling_list_id, child_list_id);
        }
        Predicate::Binary(BinaryPredicate { op, left, right }) => {
            let child_list_id = call!(visitor, make_field_list, 2);
            visit_expression_impl(visitor, left, child_list_id);
            visit_expression_impl(visitor, right, child_list_id);
            let visit_fn = match op {
                BinaryPredicateOp::LessThan => visitor.visit_lt,
                BinaryPredicateOp::GreaterThan => visitor.visit_gt,
                BinaryPredicateOp::Equal => visitor.visit_eq,
                BinaryPredicateOp::Distinct => visitor.visit_distinct,
                BinaryPredicateOp::In => visitor.visit_in,
                BinaryPredicateOp::MapHasKey => visitor.visit_map_has_key,
            };
            visit_fn(visitor.data, sibling_list_id, child_list_id);
        }
        Predicate::Junction(JunctionPredicate { op, preds }) => {
            visit_predicate_junction(visitor, op, preds, sibling_list_id)
        }
        Predicate::Opaque(OpaquePredicate { op, exprs }) => {
            visit_predicate_opaque(visitor, op, exprs, sibling_list_id)
        }
        Predicate::MumblingBitmapContains(_) => {
            visit_unknown(visitor, sibling_list_id, MUMBLING_BITMAP_CONTAINS_NAME)
        }
        Predicate::Unknown(name) => visit_unknown(visitor, sibling_list_id, name),
    }
}

fn visit_expression_internal(
    expression: &Expression,
    visitor: &mut EngineExpressionVisitor,
) -> usize {
    let top_level = call!(visitor, make_field_list, 1);
    visit_expression_impl(visitor, expression, top_level);
    top_level
}

fn visit_predicate_internal(predicate: &Predicate, visitor: &mut EngineExpressionVisitor) -> usize {
    let top_level = call!(visitor, make_field_list, 1);
    visit_predicate_impl(visitor, predicate, top_level);
    top_level
}

#[cfg(test)]
mod tests {
    use delta_kernel::expressions::{Expression, MapToStructOptions, Scalar, col, lit, null_lit};
    use delta_kernel::schema::{
        DataType, IntervalDayToSecondType, IntervalYearToMonthType, MapType, PrimitiveType,
    };
    use rstest::rstest;

    use super::*;
    use crate::TryFromStringSlice;
    use crate::expressions::FfiMapToStructOptions;

    #[derive(Debug, PartialEq, Eq)]
    enum LiteralEvent {
        IntervalYearMonth {
            sibling_list_id: usize,
            value: i32,
            qualifier: FfiIntervalYearToMonthType,
        },
        IntervalDayTime {
            sibling_list_id: usize,
            value: i64,
            qualifier: FfiIntervalDayToSecondType,
        },
        Null {
            sibling_list_id: usize,
            nullable_type: FfiTypeDescriptor,
        },
        Column {
            sibling_list_id: usize,
            parts: Vec<String>,
        },
        Unknown {
            sibling_list_id: usize,
            name: String,
        },
        MapToStruct {
            sibling_list_id: usize,
            child_list_id: usize,
            timestamp_timezone: Option<String>,
        },
    }

    #[derive(Default)]
    struct TestExpressionBuilder {
        next_list_id: usize,
        events: Vec<LiteralEvent>,
    }

    extern "C" fn make_field_list(data: *mut c_void, _reserve: usize) -> usize {
        let builder = unsafe { &mut *(data as *mut TestExpressionBuilder) };
        let list_id = builder.next_list_id;
        builder.next_list_id += 1;
        list_id
    }

    extern "C" fn visit_map_to_struct(
        data: *mut c_void,
        sibling_list_id: usize,
        child_list_id: usize,
        options: *const FfiMapToStructOptions,
    ) {
        let builder = unsafe { &mut *(data as *mut TestExpressionBuilder) };
        let options = unsafe { &*options };
        let timestamp_timezone = Option::<&KernelStringSlice>::from(&options.timestamp_timezone)
            .map(|timezone| unsafe { String::try_from_slice(timezone).unwrap() });
        builder.events.push(LiteralEvent::MapToStruct {
            sibling_list_id,
            child_list_id,
            timestamp_timezone,
        });
    }

    extern "C" fn visit_literal_interval_year_month(
        data: *mut c_void,
        sibling_list_id: usize,
        value: i32,
        qualifier: FfiIntervalYearToMonthType,
    ) {
        let builder = unsafe { &mut *(data as *mut TestExpressionBuilder) };
        builder.events.push(LiteralEvent::IntervalYearMonth {
            sibling_list_id,
            value,
            qualifier,
        });
    }

    extern "C" fn visit_literal_interval_day_time(
        data: *mut c_void,
        sibling_list_id: usize,
        value: i64,
        qualifier: FfiIntervalDayToSecondType,
    ) {
        let builder = unsafe { &mut *(data as *mut TestExpressionBuilder) };
        builder.events.push(LiteralEvent::IntervalDayTime {
            sibling_list_id,
            value,
            qualifier,
        });
    }

    extern "C" fn visit_literal_null(
        data: *mut c_void,
        sibling_list_id: usize,
        nullable_type: FfiTypeDescriptor,
    ) {
        let builder = unsafe { &mut *(data as *mut TestExpressionBuilder) };
        builder.events.push(LiteralEvent::Null {
            sibling_list_id,
            nullable_type,
        });
    }

    extern "C" fn visit_column(
        data: *mut c_void,
        sibling_list_id: usize,
        parts: *const KernelStringSlice,
        parts_len: usize,
    ) {
        let builder = unsafe { &mut *(data as *mut TestExpressionBuilder) };
        let parts = unsafe { std::slice::from_raw_parts(parts, parts_len) }
            .iter()
            .map(|part| unsafe { String::try_from_slice(part).unwrap() })
            .collect();
        builder.events.push(LiteralEvent::Column {
            sibling_list_id,
            parts,
        });
    }

    extern "C" fn visit_unknown_name(
        data: *mut c_void,
        sibling_list_id: usize,
        name: KernelStringSlice,
    ) {
        let builder = unsafe { &mut *(data as *mut TestExpressionBuilder) };
        let name = unsafe { String::try_from_slice(&name) }.unwrap();
        builder.events.push(LiteralEvent::Unknown {
            sibling_list_id,
            name,
        });
    }

    macro_rules! ignore_fn {
        ($fn_name:ident $(, $arg_type:ty)*) => {
            extern "C" fn $fn_name(
                _data: *mut c_void,
                _sibling_list_id: usize,
                $(_: $arg_type),*
            ) {
            }
        };
    }

    ignore_fn!(ignore_i32, i32);
    ignore_fn!(ignore_i64, i64);
    ignore_fn!(ignore_i16, i16);
    ignore_fn!(ignore_i8, i8);
    ignore_fn!(ignore_f32, f32);
    ignore_fn!(ignore_f64, f64);
    ignore_fn!(ignore_bool, bool);
    ignore_fn!(ignore_string_slice, KernelStringSlice);
    ignore_fn!(ignore_binary, *const u8, usize);
    ignore_fn!(ignore_decimal, i64, u64, u8, u8);
    ignore_fn!(ignore_struct_literal, usize, usize);
    ignore_fn!(ignore_child_list, usize);
    ignore_fn!(ignore_map_literal, usize, usize);
    ignore_fn!(ignore_case_when, usize, usize, usize);
    ignore_fn!(ignore_to_json, usize, bool);
    ignore_fn!(ignore_parse_json, usize, Handle<SharedSchema>);
    ignore_fn!(ignore_struct_patch, usize, usize, usize, usize);
    ignore_fn!(ignore_field_patch, KernelStringSlice, usize, bool, bool);
    ignore_fn!(ignore_opaque_expr, Handle<SharedOpaqueExpressionOp>, usize);
    ignore_fn!(ignore_opaque_pred, Handle<SharedOpaquePredicateOp>, usize);

    fn test_visitor(builder: &mut TestExpressionBuilder) -> EngineExpressionVisitor {
        EngineExpressionVisitor {
            data: builder as *mut _ as *mut c_void,
            make_field_list,
            visit_literal_int: ignore_i32,
            visit_literal_long: ignore_i64,
            visit_literal_short: ignore_i16,
            visit_literal_byte: ignore_i8,
            visit_literal_float: ignore_f32,
            visit_literal_double: ignore_f64,
            visit_literal_string: ignore_string_slice,
            visit_literal_bool: ignore_bool,
            visit_literal_timestamp: ignore_i64,
            visit_literal_timestamp_ntz: ignore_i64,
            visit_literal_date: ignore_i32,
            visit_literal_interval_year_month,
            visit_literal_interval_day_time,
            visit_literal_binary: ignore_binary,
            visit_literal_decimal: ignore_decimal,
            visit_literal_struct: ignore_struct_literal,
            visit_literal_array: ignore_child_list,
            visit_literal_map: ignore_map_literal,
            visit_literal_null,
            visit_and: ignore_child_list,
            visit_or: ignore_child_list,
            visit_not: ignore_child_list,
            visit_is_null: ignore_child_list,
            visit_has_uri_scheme: ignore_child_list,
            visit_to_json: ignore_to_json,
            visit_uri_encode_file_location: ignore_child_list,
            visit_map_len: ignore_child_list,
            visit_parse_json: ignore_parse_json,
            visit_map_to_struct,
            visit_lt: ignore_child_list,
            visit_gt: ignore_child_list,
            visit_eq: ignore_child_list,
            visit_distinct: ignore_child_list,
            visit_in: ignore_child_list,
            visit_map_has_key: ignore_child_list,
            visit_add: ignore_child_list,
            visit_minus: ignore_child_list,
            visit_multiply: ignore_child_list,
            visit_divide: ignore_child_list,
            visit_coalesce: ignore_child_list,
            visit_array: ignore_child_list,
            visit_column,
            visit_struct_expr: ignore_child_list,
            visit_struct_patch_expr: ignore_struct_patch,
            visit_field_patch: ignore_field_patch,
            visit_opaque_expr: ignore_opaque_expr,
            visit_opaque_pred: ignore_opaque_pred,
            visit_unknown: visit_unknown_name,
            visit_case_when: ignore_case_when,
        }
    }

    #[test]
    fn typed_map_uses_existing_unknown_callback() {
        let expression = Expression::map_from_entries(
            MapType::new(DataType::STRING, DataType::STRING, true),
            [],
        );
        let mut builder = TestExpressionBuilder::default();
        let mut visitor = test_visitor(&mut builder);
        visit_expression_internal(&expression, &mut visitor);
        assert_eq!(
            builder.events,
            vec![LiteralEvent::Unknown {
                sibling_list_id: 0,
                name: "map".into()
            }]
        );
    }

    #[test]
    fn visit_predicate_lowers_mumbling_bitmap_contains_to_unknown() {
        let mut builder = TestExpressionBuilder::default();
        let mut visitor = test_visitor(&mut builder);
        // A serialized empty bitmap is just its header: version 1, no set bits, no containers.
        let empty_bitmap = vec![1, 0, 0, 0, 0, 0];
        let pred = Predicate::try_mumbling_bitmap_contains(empty_bitmap, col!("pos")).unwrap();
        visit_predicate_internal(&pred, &mut visitor);
        assert_eq!(
            builder.events,
            vec![LiteralEvent::Unknown {
                sibling_list_id: 0,
                name: MUMBLING_BITMAP_CONTAINS_NAME.to_string(),
            }]
        );
    }

    #[test]
    fn visit_expression_column_uses_structured_parts() {
        let mut builder = TestExpressionBuilder::default();
        let mut visitor = test_visitor(&mut builder);

        let top_level_id =
            visit_expression_internal(&Expression::column(["a", "b.c", "d"]), &mut visitor);

        assert_eq!(top_level_id, 0);
        assert_eq!(
            builder.events,
            vec![LiteralEvent::Column {
                sibling_list_id: 0,
                parts: vec!["a".to_string(), "b.c".to_string(), "d".to_string()],
            }]
        );
    }

    #[rstest]
    #[case(
        lit(Scalar::interval_year_month(26, IntervalYearToMonthType::IntervalYearToMonth).unwrap()),
        LiteralEvent::IntervalYearMonth {
            sibling_list_id: 0,
            value: 26,
            qualifier: FfiIntervalYearToMonthType::IntervalYearToMonth,
        }
    )]
    #[case(
        lit(Scalar::interval_year_month(24, IntervalYearToMonthType::IntervalYear).unwrap()),
        LiteralEvent::IntervalYearMonth {
            sibling_list_id: 0,
            value: 24,
            qualifier: FfiIntervalYearToMonthType::IntervalYear,
        }
    )]
    #[case(
        lit(Scalar::interval_year_month(26, IntervalYearToMonthType::IntervalMonth).unwrap()),
        LiteralEvent::IntervalYearMonth {
            sibling_list_id: 0,
            value: 26,
            qualifier: FfiIntervalYearToMonthType::IntervalMonth,
        }
    )]
    #[case(
        lit(Scalar::interval_day_time(987_654, IntervalDayToSecondType::IntervalDayToSecond).unwrap()),
        LiteralEvent::IntervalDayTime {
            sibling_list_id: 0,
            value: 987_654,
            qualifier: FfiIntervalDayToSecondType::IntervalDayToSecond,
        }
    )]
    #[case(
        lit(Scalar::interval_day_time(86_400_000_000, IntervalDayToSecondType::IntervalDay).unwrap()),
        LiteralEvent::IntervalDayTime {
            sibling_list_id: 0,
            value: 86_400_000_000,
            qualifier: FfiIntervalDayToSecondType::IntervalDay,
        }
    )]
    #[case(
        lit(Scalar::interval_day_time(93_780_000_000, IntervalDayToSecondType::IntervalHourToMinute).unwrap()),
        LiteralEvent::IntervalDayTime {
            sibling_list_id: 0,
            value: 93_780_000_000,
            qualifier: FfiIntervalDayToSecondType::IntervalHourToMinute,
        }
    )]
    #[case(
        lit(Scalar::interval_day_time(3_600_000_000, IntervalDayToSecondType::IntervalHour).unwrap()),
        LiteralEvent::IntervalDayTime {
            sibling_list_id: 0,
            value: 3_600_000_000,
            qualifier: FfiIntervalDayToSecondType::IntervalHour,
        }
    )]
    #[case(
        lit(Scalar::interval_day_time(60_000_000, IntervalDayToSecondType::IntervalMinute).unwrap()),
        LiteralEvent::IntervalDayTime {
            sibling_list_id: 0,
            value: 60_000_000,
            qualifier: FfiIntervalDayToSecondType::IntervalMinute,
        }
    )]
    #[case(
        lit(Scalar::interval_day_time(123_456, IntervalDayToSecondType::IntervalSecond).unwrap()),
        LiteralEvent::IntervalDayTime {
            sibling_list_id: 0,
            value: 123_456,
            qualifier: FfiIntervalDayToSecondType::IntervalSecond,
        }
    )]
    #[case(
        lit(Scalar::interval_day_time(90_000_000_000, IntervalDayToSecondType::IntervalDayToHour).unwrap()),
        LiteralEvent::IntervalDayTime {
            sibling_list_id: 0,
            value: 90_000_000_000,
            qualifier: FfiIntervalDayToSecondType::IntervalDayToHour,
        }
    )]
    #[case(
        lit(Scalar::interval_day_time(86_460_000_000, IntervalDayToSecondType::IntervalDayToMinute).unwrap()),
        LiteralEvent::IntervalDayTime {
            sibling_list_id: 0,
            value: 86_460_000_000,
            qualifier: FfiIntervalDayToSecondType::IntervalDayToMinute,
        }
    )]
    #[case(
        lit(Scalar::interval_day_time(86_400_000_001, IntervalDayToSecondType::IntervalDayToSecond).unwrap()),
        LiteralEvent::IntervalDayTime {
            sibling_list_id: 0,
            value: 86_400_000_001,
            qualifier: FfiIntervalDayToSecondType::IntervalDayToSecond,
        }
    )]
    #[case(
        lit(Scalar::interval_day_time(3_660_000_000, IntervalDayToSecondType::IntervalHourToMinute).unwrap()),
        LiteralEvent::IntervalDayTime {
            sibling_list_id: 0,
            value: 3_660_000_000,
            qualifier: FfiIntervalDayToSecondType::IntervalHourToMinute,
        }
    )]
    #[case(
        lit(Scalar::interval_day_time(3_600_000_001, IntervalDayToSecondType::IntervalHourToSecond).unwrap()),
        LiteralEvent::IntervalDayTime {
            sibling_list_id: 0,
            value: 3_600_000_001,
            qualifier: FfiIntervalDayToSecondType::IntervalHourToSecond,
        }
    )]
    #[case(
        lit(Scalar::interval_day_time(60_000_001, IntervalDayToSecondType::IntervalMinuteToSecond).unwrap()),
        LiteralEvent::IntervalDayTime {
            sibling_list_id: 0,
            value: 60_000_001,
            qualifier: FfiIntervalDayToSecondType::IntervalMinuteToSecond,
        }
    )]
    #[case(
        lit(Scalar::interval_year_month(-13, IntervalYearToMonthType::IntervalYearToMonth).unwrap()),
        LiteralEvent::IntervalYearMonth {
            sibling_list_id: 0,
            value: -13,
            qualifier: FfiIntervalYearToMonthType::IntervalYearToMonth,
        }
    )]
    #[case(
        lit(Scalar::interval_year_month(i32::MIN, IntervalYearToMonthType::IntervalYearToMonth).unwrap()),
        LiteralEvent::IntervalYearMonth {
            sibling_list_id: 0,
            value: i32::MIN,
            qualifier: FfiIntervalYearToMonthType::IntervalYearToMonth,
        }
    )]
    #[case(
        lit(Scalar::interval_year_month(i32::MAX, IntervalYearToMonthType::IntervalYearToMonth).unwrap()),
        LiteralEvent::IntervalYearMonth {
            sibling_list_id: 0,
            value: i32::MAX,
            qualifier: FfiIntervalYearToMonthType::IntervalYearToMonth,
        }
    )]
    #[case(
        lit(Scalar::interval_day_time(-86_400_000_000, IntervalDayToSecondType::IntervalDayToSecond).unwrap()),
        LiteralEvent::IntervalDayTime {
            sibling_list_id: 0,
            value: -86_400_000_000,
            qualifier: FfiIntervalDayToSecondType::IntervalDayToSecond,
        }
    )]
    #[case(
        lit(Scalar::interval_day_time(i64::MIN, IntervalDayToSecondType::IntervalDayToSecond).unwrap()),
        LiteralEvent::IntervalDayTime {
            sibling_list_id: 0,
            value: i64::MIN,
            qualifier: FfiIntervalDayToSecondType::IntervalDayToSecond,
        }
    )]
    #[case(
        lit(Scalar::interval_day_time(i64::MAX, IntervalDayToSecondType::IntervalDayToSecond).unwrap()),
        LiteralEvent::IntervalDayTime {
            sibling_list_id: 0,
            value: i64::MAX,
            qualifier: FfiIntervalDayToSecondType::IntervalDayToSecond,
        }
    )]
    fn visit_expression_uses_interval_literal_callbacks(
        #[case] expression: Expression,
        #[case] expected: LiteralEvent,
    ) {
        let mut builder = TestExpressionBuilder::default();
        let mut visitor = test_visitor(&mut builder);

        let top_level_id = visit_expression_internal(&expression, &mut visitor);

        assert_eq!(top_level_id, 0);
        assert_eq!(builder.events, vec![expected]);
    }

    #[rstest]
    #[case::integer(null_lit(DataType::INTEGER), FfiTypeDescriptor::Integer)]
    #[case::long(null_lit(DataType::LONG), FfiTypeDescriptor::Long)]
    #[case::decimal(
        null_lit(DataType::decimal(10, 2).unwrap()),
        FfiTypeDescriptor::Decimal { precision: 10, scale: 2 }
    )]
    #[case::year_month_interval(
        null_lit(DataType::Primitive(PrimitiveType::interval_year_month(
            IntervalYearToMonthType::IntervalYear
        ))),
        FfiTypeDescriptor::IntervalYearMonth {
            qualifier: FfiIntervalYearToMonthType::IntervalYear
        }
    )]
    #[case::month_interval(
        null_lit(DataType::Primitive(PrimitiveType::interval_year_month(
            IntervalYearToMonthType::IntervalMonth
        ))),
        FfiTypeDescriptor::IntervalYearMonth {
            qualifier: FfiIntervalYearToMonthType::IntervalMonth
        }
    )]
    #[case::year_to_month_interval(
        null_lit(DataType::Primitive(PrimitiveType::interval_year_month(
            IntervalYearToMonthType::IntervalYearToMonth
        ))),
        FfiTypeDescriptor::IntervalYearMonth {
            qualifier: FfiIntervalYearToMonthType::IntervalYearToMonth
        }
    )]
    #[case::day_time_interval(
        null_lit(DataType::Primitive(PrimitiveType::interval_day_time(
            IntervalDayToSecondType::IntervalHourToMinute
        ))),
        FfiTypeDescriptor::IntervalDayTime {
            qualifier: FfiIntervalDayToSecondType::IntervalHourToMinute
        }
    )]
    #[case::variant(
        null_lit(DataType::unshredded_variant()),
        FfiTypeDescriptor::NonPrimitive
    )]
    fn visit_expression_passes_nullable_type_to_null_callback(
        #[case] expression: Expression,
        #[case] expected: FfiTypeDescriptor,
    ) {
        let mut builder = TestExpressionBuilder::default();
        let mut visitor = test_visitor(&mut builder);

        let top_level_id = visit_expression_internal(&expression, &mut visitor);

        assert_eq!(top_level_id, 0);
        assert_eq!(
            builder.events,
            vec![LiteralEvent::Null {
                sibling_list_id: 0,
                nullable_type: expected,
            }]
        );
    }

    #[rstest]
    #[case::default(None)]
    #[case::configured(Some("America/Los_Angeles"))]
    fn map_to_struct_visits_options(#[case] timestamp_timezone: Option<&str>) {
        let options = timestamp_timezone.map_or_else(MapToStructOptions::default, |timezone| {
            MapToStructOptions::default().with_timestamp_timezone(timezone)
        });
        let expression =
            Expression::map_to_struct(Expression::column(["partitionValues"]), options);
        let mut builder = TestExpressionBuilder::default();
        let mut visitor = test_visitor(&mut builder);

        let top_level_id = visit_expression_internal(&expression, &mut visitor);

        assert_eq!(top_level_id, 0);
        assert_eq!(
            builder.events,
            vec![
                LiteralEvent::Column {
                    sibling_list_id: 1,
                    parts: vec!["partitionValues".to_string()],
                },
                LiteralEvent::MapToStruct {
                    sibling_list_id: 0,
                    child_list_id: 1,
                    timestamp_timezone: timestamp_timezone.map(str::to_string),
                }
            ]
        );
    }
}
