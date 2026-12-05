package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Pointer;
import jnr.ffi.annotations.Delegate;

/**
 * Callback used by {@code visit_domain_metadata}. The kernel calls it once for each active
 * user-controlled domain on the snapshot.
 */
@FunctionalInterface
public interface DomainMetadataVisitor {

    @Delegate
    void call(Pointer context,
              Pointer domainPtr,        long domainLen,
              Pointer configurationPtr, long configurationLen);
}
