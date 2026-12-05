package delta.io.unified.internal.ffi;

import delta.io.unified.internal.ffi.ExternResult;
import delta.io.unified.internal.ffi.ErrorCallback;

import jnr.ffi.Pointer;
import jnr.ffi.Runtime;

import delta.io.unified.internal.ffi.bindings.DeltaKernelLib;
import delta.io.unified.internal.ffi.bindings.ExternResultUsize;
import delta.io.unified.internal.ffi.bindings.FfiScope;
import delta.io.unified.internal.ffi.bindings.ScopedPointer;
import delta.io.unified.internal.ffi.bindings.KernelStringSlice;
import delta.io.unified.internal.expressions.ExpressionItemVisitor;
import delta.io.unified.schema.DataType;
import delta.io.unified.schema.DataType.Decimal;

/**
 * FFI implementation of {@link ExpressionItemVisitor}: each typed
 * expression node becomes a downcall on the kernel-supplied
 * {@code KernelExpressionVisitorState*}, returning the kernel-allocated
 * expression id.
 *
 * <p>Most kernel symbols return {@code uintptr_t} directly and call directly
 * via FFI (no shim, no error path). The four with {@code ExternResult<usize>}
 * returns ({@code visit_expression_column} / {@code visit_expression_literal_string} /
 * {@code visit_expression_literal_decimal} / {@code visit_expression_literal_null})
 * route through C shims that flatten the by-value return into out-params.
 *
 * <p>Each ExternResult call site opens its own {@link FfiScope} and
 * fresh {@link ErrorCallback} so error memory does not accumulate across
 * visits.
 */
public final class ExpressionItemVisitorAdapter implements ExpressionItemVisitor {

    private final Pointer state;
    private final Runtime runtime;
    private final DeltaKernelLib lib;

    public ExpressionItemVisitorAdapter(Pointer state) {
        this.state = state;
        this.runtime = FfiRuntime.runtime();
        this.lib = FfiRuntime.lib();
    }

    // === Direct-uintptr_t literals (no ExternResult) ============================

    @Override public long visitIntLiteral    (int v)     { return lib.visit_expression_literal_int(state, v); }
    @Override public long visitLongLiteral   (long v)    { return lib.visit_expression_literal_long(state, v); }
    @Override public long visitShortLiteral  (short v)   { return lib.visit_expression_literal_short(state, v); }
    @Override public long visitByteLiteral   (byte v)    { return lib.visit_expression_literal_byte(state, v); }
    @Override public long visitFloatLiteral  (float v)   { return lib.visit_expression_literal_float(state, v); }
    @Override public long visitDoubleLiteral (double v)  { return lib.visit_expression_literal_double(state, v); }
    @Override public long visitBooleanLiteral(boolean v) { return lib.visit_expression_literal_bool(state, v); }
    @Override public long visitDateLiteral   (int days)  { return lib.visit_expression_literal_date(state, days); }
    @Override public long visitTimestampLiteral   (long us) { return lib.visit_expression_literal_timestamp(state, us); }
    @Override public long visitTimestampNtzLiteral(long us) { return lib.visit_expression_literal_timestamp_ntz(state, us); }

    @Override
    public long visitBinaryLiteral(byte[] value) {
        try (FfiScope scope = FfiScope.confined()) {
            ScopedPointer buf = value.length == 0
                ? scope.alloc(1)  // alloc(0) is undefined; the kernel tolerates len=0 + non-null ptr
                : scope.alloc(value.length);
            for (int i = 0; i < value.length; i++) {
                buf.pointer().putByte(i, value[i]);
            }
            return lib.visit_expression_literal_binary(state, buf.pointer(), value.length);
        }
    }

    // === ExternResult literals (need shims + error capture) =====================

    @Override
    public long visitStringLiteral(String value) {
        try (FfiScope scope = FfiScope.confined()) {
            // Empty string literals are valid: pass a non-null (ptr, 0) slice
            // rather than throwing.
            ScopedPointer buf = scope.allocUtf8OrEmpty(value);
            ErrorCallback errCb = new ErrorCallback(scope, runtime);
            ExternResultUsize res = new ExternResultUsize(runtime);
            lib.kernel_visit_expression_literal_string(
                state, buf.pointer(), buf.size(), errCb.allocators(), res);
            return KernelErrors.unwrap("visit_expression_literal_string", res, errCb);
        }
    }

    @Override
    public long visitDecimalLiteral(long valueHi, long valueLo, int precision, int scale) {
        try (FfiScope scope = FfiScope.confined()) {
            ErrorCallback errCb = new ErrorCallback(scope, runtime);
            ExternResultUsize res = new ExternResultUsize(runtime);
            lib.kernel_visit_expression_literal_decimal(
                state, valueHi, valueLo, (byte) precision, (byte) scale, errCb.allocators(), res);
            return KernelErrors.unwrap("visit_expression_literal_decimal", res, errCb);
        }
    }

    @Override
    public long visitNullLiteral(DataType dataType) {
        try (FfiScope scope = FfiScope.confined()) {
            ErrorCallback errCb = new ErrorCallback(scope, runtime);
            ExternResultUsize res = new ExternResultUsize(runtime);
            int typeTag = KernelNullTypeTag.fromDataType(dataType);
            int precision = dataType instanceof Decimal
                ? ((Decimal) dataType).precision()
                : 0;
            int scale = dataType instanceof Decimal ? ((Decimal) dataType).scale() : 0;
            lib.kernel_visit_expression_literal_null(
                state, (byte) typeTag, (byte) precision, (byte) scale, errCb.allocators(), res);
            return KernelErrors.unwrap("visit_expression_literal_null", res, errCb);
        }
    }

    @Override
    public long visitColumnReference(String[] parts) {
        try (FfiScope scope = FfiScope.confined()) {
            ScopedPointer slices = KernelStringSlice.allocArray(scope, parts);
            ErrorCallback errCb = new ErrorCallback(scope, runtime);
            ExternResultUsize res = new ExternResultUsize(runtime);
            lib.kernel_visit_expression_column(
                state, slices.pointer(), parts.length, errCb.allocators(), res);
            return KernelErrors.unwrap("visit_expression_column", res, errCb);
        }
    }

    // === Predicates (all direct-uintptr_t) ======================================

    @Override public long visitEqPredicate (long left, long right) { return lib.visit_predicate_eq(state, left, right); }
    @Override public long visitNePredicate (long left, long right) { return lib.visit_predicate_ne(state, left, right); }
    @Override public long visitLtPredicate (long left, long right) { return lib.visit_predicate_lt(state, left, right); }
    @Override public long visitLePredicate (long left, long right) { return lib.visit_predicate_le(state, left, right); }
    @Override public long visitGtPredicate (long left, long right) { return lib.visit_predicate_gt(state, left, right); }
    @Override public long visitGePredicate (long left, long right) { return lib.visit_predicate_ge(state, left, right); }
    @Override public long visitDistinctPredicate(long left, long right) { return lib.visit_predicate_distinct(state, left, right); }
    @Override public long visitInPredicate (long left, long right) { return lib.visit_predicate_in(state, left, right); }
    @Override public long visitNotPredicate    (long inner) { return lib.visit_predicate_not(state, inner); }
    @Override public long visitIsNullPredicate (long inner) { return lib.visit_predicate_is_null(state, inner); }

    @Override public long visitAnd(long[] children) { return junction(children, /* and = */ true); }
    @Override public long visitOr (long[] children) { return junction(children, /* and = */ false); }

    private long junction(long[] children, boolean and) {
        try (FfiScope scope = FfiScope.confined()) {
            ScopedPointer ids = children.length == 0
                ? scope.alloc(1)  // alloc(0) is undefined; kernel accepts count=0 with non-null ptr
                : scope.alloc((long) children.length * Long.BYTES);
            for (int i = 0; i < children.length; i++) {
                ids.pointer().putLong((long) i * Long.BYTES, children[i]);
            }
            return and
                ? lib.kernel_visit_predicate_and(state, ids.pointer(), children.length)
                : lib.kernel_visit_predicate_or(state, ids.pointer(), children.length);
        }
    }

    @Override
    public long visitOpaquePredicate(String name, long[] childIds) {
        return visitOpaqueImpl(name, childIds, null);
    }

    @Override
    public long visitOpaquePredicate(
            String name, long[] childIds, OpaqueEvalCallbacks evalContext) {
        return visitOpaqueImpl(name, childIds, evalContext);
    }

    private long visitOpaqueImpl(
            String name,
            long[] childIds,
            OpaqueEvalCallbacks evalContext) {
        try (FfiScope scope = FfiScope.confined()) {
            ScopedPointer nameBuf = scope.allocUtf8(name);
            ScopedPointer ids = childIds.length == 0
                ? scope.alloc(1)  // alloc(0) is undefined; kernel accepts count=0 with non-null ptr
                : scope.alloc((long) childIds.length * Long.BYTES);
            for (int i = 0; i < childIds.length; i++) {
                ids.pointer().putLong((long) i * Long.BYTES, childIds[i]);
            }
            ErrorCallback errCb = new ErrorCallback(scope, runtime);
            ExternResultUsize res = new ExternResultUsize(runtime);
            if (evalContext == null) {
                lib.kernel_visit_predicate_opaque(
                    state, nameBuf.pointer(), nameBuf.size(),
                    ids.pointer(), childIds.length, errCb.allocators(), res);
                return KernelErrors.unwrap("visit_predicate_opaque", res, errCb);
            } else {
                OpaqueEvalCallbacks spi = evalContext;
                lib.kernel_visit_predicate_opaque_with_eval(
                    state, nameBuf.pointer(), nameBuf.size(),
                    ids.pointer(), childIds.length,
                    spi.evalRowsCallback(), spi.evalStatsCallback(), spi.freeStateCallback(),
                    errCb.allocators(), res);
                return KernelErrors.unwrap("visit_predicate_opaque_with_eval", res, errCb);
            }
        }
    }
}
