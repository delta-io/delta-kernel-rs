package delta.io.unified.internal.ffi;

import delta.io.unified.internal.ffi.ResourceCleanup;
import delta.io.unified.internal.ffi.OwnedHandle;

import delta.io.unified.engine.Engine;
import delta.io.unified.schema.StructType;
import delta.io.unified.internal.schema.SchemaVisitor;
import delta.io.unified.internal.schema.StructTypeVisitor;

import jnr.ffi.Pointer;

import java.lang.ref.Reference;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

import delta.io.unified.exceptions.APIException;
import delta.io.unified.exceptions.RustException;
import delta.io.unified.commit.Committer;
import delta.io.unified.CreateTableTransaction;
import delta.io.unified.CreateTableTransactionBuilder;
import delta.io.unified.expressions.Expression.Column;
import delta.io.unified.internal.ffi.bindings.ExternResultHandleExclusiveCreateTableTransaction;

/**
 * FFI implementation of {@link CreateTableTransactionBuilder}. All Rust
 * downcalls go through {@link CreateTableFFI}; this class owns the handle
 * bookkeeping around the consume/replace semantics of every builder mutation and build.
 *
 * <p>The builder handle is mutable: the kernel consumes it on each
 * mutation or build call. The materialized engine is retained and its
 * native handle is borrowed for each downcall.
 */
public final class CreateTableTransactionBuilderImpl
        implements CreateTableTransactionBuilder {

    private final OwnedHandle<Pointer> currentHandle;
    private final EngineImpl engine;

    private volatile boolean built = false;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    public CreateTableTransactionBuilderImpl(
            OwnedHandle<Pointer> builderHandle, EngineImpl engine) {
        this.currentHandle = Objects.requireNonNull(builderHandle, "builderHandle");
        this.engine = Objects.requireNonNull(engine, "engine");
    }

    /**
     * Open a new CREATE TABLE builder against {@code engine}'s borrowed native handle. The engine
     * must implement {@link EngineImpl}; the builder retains it for later calls without owning it.
     */
    public static CreateTableTransactionBuilderImpl create(
            Engine engine, String url, StructType schema, String engineInfo, boolean dataChange) {
        return create((EngineImpl) engine, url, schema, StructTypeVisitor.INSTANCE,
                engineInfo, dataChange);
    }

    public static <S> CreateTableTransactionBuilderImpl create(
            EngineImpl engine, String url, S schema, SchemaVisitor<S> visitor, String engineInfo,
            boolean dataChange) {
        Pointer pointer = engine.withMaterializedHandle(url, handle ->
            CreateTableFFI.createBuilder(url, schema, visitor, engineInfo, dataChange, handle));
        OwnedHandle<Pointer> owner = OwnedHandle.acquire(
            pointer, CreateTableFFI::freeBuilder, "kernel create-table builder handle");
        return ResourceCleanup.wrapOwned(owner,
            () -> new CreateTableTransactionBuilderImpl(owner, engine));
    }

    @Override
    public CreateTableTransactionBuilder withTableProperty(String key, String value) {
        ensureUsable();
        try {
            engine.withHandle(engineHandle -> {
                CreateTableFFI.withTableProperty(
                    currentHandle, engine, engineHandle, key, value);
                return null;
            });
        } catch (RustException e) {
            throw e;
        } catch (Exception t) {
            throw new APIException(t.getMessage(), t);
        }
        return this;
    }

    @Override
    public CreateTableTransactionBuilder withPartitionColumns(List<String> columns) {
        ensureUsable();
        String[] names = List.copyOf(columns).toArray(String[]::new);
        try {
            engine.withHandle(engineHandle -> {
                CreateTableFFI.withPartitionColumns(currentHandle, engine, engineHandle, names);
                return null;
            });
        } catch (RustException e) {
            throw e;
        } catch (Exception e) {
            throw new APIException(e.getMessage(), e);
        }
        return this;
    }

    @Override
    public CreateTableTransactionBuilder withClusteringColumns(List<Column> columns) {
        ensureUsable();
        List<Column> references = List.copyOf(columns);
        try {
            engine.withHandle(engineHandle -> {
                CreateTableFFI.withClusteringColumns(
                    currentHandle, engine, engineHandle, references);
                return null;
            });
        } catch (RustException e) {
            throw e;
        } catch (Exception e) {
            throw new APIException(e.getMessage(), e);
        }
        return this;
    }

    @Override
    public CreateTableTransactionImpl build() {
        return buildInternal(
            (builder, engineHandle) -> builder.consume(pointer ->
                CreateTableFFI.builderBuildRaw(pointer, engineHandle)),
            result -> CreateTableFFI.unwrapBuilderBuild(engine, result));
    }

    @Override
    public CreateTableTransactionImpl buildWithCommitter(Committer committer) {
        return buildWithCommitter(CommitterImpl.handle(committer));
    }

    public CreateTableTransactionImpl buildWithCommitter(OwnedHandle<Pointer> committer) {
        return buildInternal(
            (builder, handle) -> builder.consumeWith(committer,
                (builderPointer, committerPointer) ->
                    CreateTableFFI.builderBuildWithCommitterRaw(
                        builderPointer, committerPointer, handle)),
            result -> CreateTableFFI.unwrapBuilderBuildWithCommitter(engine, result));
    }

    private CreateTableTransactionImpl buildInternal(
            BuildCall buildCall, BuildResultDecoder decoder) {
        ensureUsable();
        // Use the open-time engine handle: kernel builder state is bound to it.
        OwnedHandle<Pointer> txnHandle;
        try {
            txnHandle = engine.withHandle(engineHandle -> {
                var result = buildCall.invoke(currentHandle, engineHandle);
                Pointer transaction = decoder.unwrap(result);
                return OwnedHandle.acquire(transaction, pointer -> {
                    try {
                        CreateTableFFI.freeTransaction(pointer);
                    } finally {
                        Reference.reachabilityFence(buildCall);
                    }
                }, "kernel create-table transaction handle");
            });
        } catch (RustException e) {
            throw e;
        } catch (Exception t) {
            throw new APIException(t.getMessage(), t);
        }
        built = true;
        return ResourceCleanup.wrapOwned(txnHandle,
            () -> new CreateTableTransactionImpl(txnHandle, engine));
    }

    public CreateTableTransactionImpl buildForTest(
            BuildCall buildCall, BuildResultDecoder decoder) {
        return buildInternal(buildCall, decoder);
    }

    @FunctionalInterface
    public interface BuildCall {
        ExternResultHandleExclusiveCreateTableTransaction invoke(
            OwnedHandle<Pointer> builder, Pointer engineHandle);
    }

    @FunctionalInterface
    public interface BuildResultDecoder {
        Pointer unwrap(ExternResultHandleExclusiveCreateTableTransaction result);
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            try {
                currentHandle.close();
            } catch (Throwable ignored) {
                // best-effort close
            }
        }
    }

    private void ensureUsable() {
        if (closed.get()) {
            throw new APIException(
                "CreateTableTransactionBuilder has already been closed");
        }
        if (built) {
            throw new APIException(
                "CreateTableTransactionBuilder has already been built");
        }
        if (!currentHandle.ownsPointer()) {
            throw new APIException(
                "CreateTableTransactionBuilder was invalidated by a prior Rust-side error "
                    + "and cannot be reused");
        }
    }

}
