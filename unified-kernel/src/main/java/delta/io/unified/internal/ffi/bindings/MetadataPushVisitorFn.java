package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Pointer;
import jnr.ffi.annotations.Delegate;

/** Callback matching {@code EngineMetadata.visitor(context, metadataMap)}. */
@FunctionalInterface
public interface MetadataPushVisitorFn {
    @Delegate
    boolean call(Pointer context, Pointer metadataMap);
}
