package delta.io.unified.internal.ffi;

import java.util.Optional;
import delta.io.unified.exceptions.RustException;

/** Supplies a kernel engine's pending error on the calling thread. */
public interface EngineErrorSource {
    Optional<RustException> lastEngineError(String operation);
}
