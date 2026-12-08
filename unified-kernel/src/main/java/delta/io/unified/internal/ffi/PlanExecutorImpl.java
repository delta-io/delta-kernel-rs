package delta.io.unified.internal.ffi;

import com.google.protobuf.CodedInputStream;

import delta.io.unified.internal.ffi.CallbackError;
import delta.io.unified.internal.ffi.EngineCallbackError;
import delta.io.unified.internal.ffi.HandleAccess;
import delta.io.unified.internal.ffi.OwnedHandle;

import jnr.ffi.Pointer;

import java.util.List;
import java.util.Objects;
import java.util.function.Function;

import delta.io.unified.exceptions.MemoryCleanupException;
import delta.io.unified.internal.ffi.bindings.CExecuteOpFn;
import delta.io.unified.internal.ffi.bindings.DeltaKernelLib;
import delta.io.unified.CloseableIterator;
import delta.io.unified.engine.PlanExecutor;
import delta.io.unified.engine.PlanExecutorCapabilities;
import io.delta.kernel.proto.operation.OperationOuterClass.AtomicCopy;
import io.delta.kernel.proto.operation.OperationOuterClass.IoOperation;
import io.delta.kernel.proto.operation.OperationOuterClass.Operation;
import io.delta.kernel.proto.operation.OperationOuterClass.WriteBytes;
import io.delta.kernel.proto.plan.PlanOuterClass.FileMeta;

/**
 * FFI bridge between a Java {@link PlanExecutor} implementation and the kernel's
 * PlanExecutor FFI interfaces.
 *
 * It registers its {@code executeOp} upcall with the kernel (which in turn forwards
 * requests to the given PlanExecutor consumer).
 */
public final class PlanExecutorImpl implements HandleAccess, AutoCloseable {
    private final DeltaKernelLib lib;
    private final PlanExecutor executor;
    private final PlanResultConverter converter;
    private final OwnedHandle<Pointer> executorHandle;

    /**
     * Unused in Java, but we must hold a strong reference to the stub since kernel will invoke via
     * upcalls.
     */
    @SuppressWarnings("unused")
    private final CExecuteOpFn executeOpStub;

    /**
     * Constructs the PlanExecutorImpl by invoking the kernel's get_plan_executor FFI function.
     *
     * @param consumer the Java PlanExecutor implementation to forward requests to
     * @throws NullPointerException if consumer or its declared capabilities are null
     * @throws IllegalArgumentException if the declared capabilities are unrecognized
     */
    public PlanExecutorImpl(PlanExecutor consumer) {
        this.executor = Objects.requireNonNull(consumer, "consumer");
        var capabilities = Objects.requireNonNull(executor.capabilities(), "capabilities");
        if (capabilities == PlanExecutorCapabilities.UNRECOGNIZED) {
            throw new IllegalArgumentException("Unrecognized plan executor capabilities");
        }
        this.lib = FfiRuntime.lib();
        this.converter = new PlanResultConverter();
        this.executeOpStub = this::executeOp;

        Pointer handle = lib.get_plan_executor(
            null, executeOpStub, capabilities.discriminant());
        if (handle == null) {
            throw new IllegalStateException("get_plan_executor returned a null handle");
        }
        this.executorHandle = OwnedHandle.acquire(
            handle, lib::free_plan_executor, "kernel plan-executor handle");
    }

    /** Run the consuming engine-construction downcall without a pre-entry ownership gap. */
    public <R> R consumeHandle(Function<Pointer, R> operation) {
        return executorHandle.consume(operation);
    }

    @Override
    public <R> R withHandle(Function<Pointer, R> operation) {
        return executorHandle.borrow(operation);
    }

    // CExecuteOpFn callback - decodes the Operation and dispatches to the matching consumer method,
    // then maps the result into a PlanResult using the corresponding converter API.
    private void executeOp(Pointer context, Pointer planPtr, long planLen, Pointer out) {
        // A callback that succeeds cannot be the cause of a later kernel error, so drop anything a
        // previous one stashed; otherwise a failure the kernel raises on its own could inherit an
        // unrelated cause from earlier in the same kernel call.
        CallbackError.clear();
        try {
            Operation operation = OperationParser.parse(
                CodedInputStream.newInstance(readBytes(planPtr, planLen)));
            if (operation.hasIo()) {
                dispatchIo(operation.getIo(), out);
            } else {
                converter.convertData(executor.executeQuery(operation.getQueryPlan()), out);
            }
        } catch (Throwable t) {
            yieldError(out, t);
        }
    }

    private void dispatchIo(IoOperation io, Pointer out) throws Exception {
        switch (io.getOpCase()) {
            case FILE_LISTING ->
                converter.convertFileMetas(executor.listFiles(io.getFileListing().getUrl()), out);
            case READ_BYTES ->
                converter.convertBytes(executor.readBytes(io.getReadBytes().getFilesList()), out);
            case HEAD_FILE -> {
                FileMeta file = executor.headFile(io.getHeadFile().getUrl());
                converter.convertFileMetas(CloseableIterator.fromList(List.of(file)), out);
            }
            case WRITE_BYTES -> {
                WriteBytes write = io.getWriteBytes();
                executor.writeBytes(write.getUrl(), write.getData().toByteArray(), write.getOverwrite());
                converter.convertUnit(out);
            }
            case ATOMIC_COPY -> {
                AtomicCopy copy = io.getAtomicCopy();
                executor.atomicCopy(copy.getSource(), copy.getDestination());
                converter.convertUnit(out);
            }
            case PARQUET_FOOTER ->
                converter.convertParquetFooter(
                    executor.parquetFooter(io.getParquetFooter().getFile()), out);
            case OP_NOT_SET ->
                throw new IllegalArgumentException("IoOperation.op oneof is not set");
        }
    }

    private void yieldError(Pointer out, Throwable t) {
        EngineCallbackError err = EngineCallbackError.fromCallbackThrowable(t);
        Pointer msgHandle = err.allocateMessage();
        if (msgHandle != null) {
            lib.kernel_EngineExecResultCPlanResult_set_failure(out, err.errorCode(), msgHandle);
        }
    }

    private static byte[] readBytes(Pointer ptr, long len) {
        if (ptr == null || len <= 0) {
            return new byte[0];
        }
        if (len > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(
                "plan proto length exceeds max Java array size: " + len);
        }
        int n = (int) len;
        byte[] bytes = new byte[n];
        ptr.get(0, bytes, 0, n);
        return bytes;
    }

    /**
     * Frees the executor handle unless the kernel consumed it. Safe to call in either case,
     * and idempotent.
     */
    @Override
    public void close() {
        try {
            executorHandle.close();
        } catch (Throwable t) {
            throw new MemoryCleanupException("PlanExecutorImpl close failed", t);
        }
    }
}
