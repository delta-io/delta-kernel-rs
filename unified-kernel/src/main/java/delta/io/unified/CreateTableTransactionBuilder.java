package delta.io.unified;

import delta.io.unified.commit.Committer;

import delta.io.unified.engine.Engine;
import delta.io.unified.expressions.Expression.Column;
import delta.io.unified.schema.StructType;

import java.util.List;

/** Kernel create-table builder, consumed by build or by a failed kernel mutation. */
public interface CreateTableTransactionBuilder extends AutoCloseable {
    /** Creates a builder with explicit intent for any initial data files. */
    static CreateTableTransactionBuilder create(
            Engine engine, String tableUrl, StructType schema, String engineInfo,
            boolean dataChange) {
        return delta.io.unified.internal.ffi.CreateTableTransactionBuilderImpl.create(
            engine, tableUrl, schema, engineInfo, dataChange);
    }
    CreateTableTransactionBuilder withTableProperty(String key, String value);

    /**
     * Sets ordered, top-level logical partition column names. Replaces any prior layout;
     * the kernel requires at least one column and validates the layout at build.
     */
    CreateTableTransactionBuilder withPartitionColumns(List<String> columns);

    /**
     * Sets ordered logical clustering column references, replacing any prior layout.
     * Paths contain literal field-name segments, including nested fields. The kernel requires
     * at least one column and validates the layout at build.
     */
    CreateTableTransactionBuilder withClusteringColumns(List<Column> columns);

    CreateTableTransaction build();

    /**
     * Builds with a catalog committer, consuming both builder and committer on native success
     * or failure. The returned transaction retains the callback until native cleanup.
     *
     * @throws delta.io.unified.exceptions.RustException if native validation fails
     * @throws IllegalStateException if the committer or engine is closed or consumed
     */
    CreateTableTransaction buildWithCommitter(Committer committer);

    @Override void close();
}
