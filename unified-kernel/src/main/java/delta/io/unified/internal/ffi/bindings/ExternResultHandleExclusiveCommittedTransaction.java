package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Runtime;

/**
 * FFI mapping for the kernel's {@code ExternResultHandleExclusiveCommittedTransaction},
 * returned by {@code update_table_txn_commit} / {@code create_table_txn_commit}. Same flat tag+body
 * layout as the other ExternResult variants; {@code body} is the
 * {@code HandleExclusiveCommittedTransaction} on the OK path or an
 * opaque error pointer on the ERR path. Read the version via
 * {@code kernel_committed_transaction_version} and release with
 * {@code free_committed_transaction}.
 */
public final class ExternResultHandleExclusiveCommittedTransaction extends PointerExternResult {

    public ExternResultHandleExclusiveCommittedTransaction(Runtime runtime) {
        super(runtime);
    }
}
