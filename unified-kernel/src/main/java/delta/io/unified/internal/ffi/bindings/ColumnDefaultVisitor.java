package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Pointer;
import jnr.ffi.annotations.Delegate;

/**
 * Callback used by {@code update_table_txn_visit_top_level_column_defaults}. The kernel calls it
 * once for each top-level logical column with a default.
 *
 * <p>The kernel callback takes two {@code KernelStringSlice} values by value, so the C trampoline
 * in {@code native-ffi/kernel_helpers.c} flattens them into {@code (Pointer, long)} pairs.
 */
@FunctionalInterface
public interface ColumnDefaultVisitor {

    @Delegate
    void call(Pointer context,
              Pointer namePtr,   long nameLen,
              Pointer rawSqlPtr, long rawSqlLen);
}
