package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Pointer;
import jnr.ffi.annotations.Delegate;

/**
 * FFI callback for the visitor parameter of the kernel's
 * {@code commit_range_commits_next}:
 * <pre>
 *   void (*engine_visitor)(NullableCvoid engine_context,
 *                          Handle&lt;SharedCommitAction&gt; commit_action);
 * </pre>
 *
 * <p>Invoked once per successful {@code commit_range_commits_next} call, handing
 * over an owned {@code SharedCommitAction} handle the engine must release with
 * {@code free_commit_action}. Opaque pointer, so it crosses as a {@link Pointer}.
 */
@FunctionalInterface
public interface CommitActionVisitor {

    @Delegate
    void call(Pointer context, Pointer commitActionHandle);
}
