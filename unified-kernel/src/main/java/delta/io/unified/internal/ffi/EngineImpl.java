package delta.io.unified.internal.ffi;

import java.util.function.Function;
import jnr.ffi.Pointer;
import delta.io.unified.engine.Engine;

/** Internal borrowing and error access for engine implementations. */
public interface EngineImpl extends Engine, HandleAccess, EngineErrorSource {
    <R> R withMaterializedHandle(String tableUrl, Function<Pointer, R> operation);
}
