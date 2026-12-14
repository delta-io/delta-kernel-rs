package delta.io.unified;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import delta.io.unified.engine.Engine;
import delta.io.unified.internal.ffi.EngineImpl;
import delta.io.unified.internal.ffi.EngineDataImpl;
import delta.io.unified.helpers.arrow.ArrowFFIData;

/** Engine data whose ownership can be transferred to kernel operations. */
public interface EngineData extends AutoCloseable {
    static EngineData fromArrow(Engine engine, BufferAllocator allocator, VectorSchemaRoot data) {
        return ((EngineImpl) engine).withHandle(handle -> EngineDataImpl.getEngineData(
            handle, ArrowFFIData.exportFfiBatch(allocator, data)));
    }
    @Override void close();
}
