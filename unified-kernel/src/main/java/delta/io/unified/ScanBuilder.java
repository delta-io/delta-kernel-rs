package delta.io.unified;

import delta.io.unified.schema.StructType;

/** A consuming kernel-rs scan builder. Close it if it is not consumed by build(). */
public interface ScanBuilder extends AutoCloseable {
    /**
     * Copies an opaque correlation ID into scan metrics. Replaces a previous ID; an empty string
     * clears it. The ID is not propagated through serialized parallel scan state.
     *
     * @throws NullPointerException if the ID is null; the builder remains usable
     */
    ScanBuilder withCorrelationId(String correlationId);
    ScanBuilder withSchema(StructType schema);
    ScanBuilder withPredicate(delta.io.unified.expressions.Predicate predicate);
    /** Replace the complete statistics selection. A null value leaves it unchanged. */
    ScanBuilder withStats(StatsOptions options);
    ScanBuilder withPartitionValues(PartitionValuesOptions options);
    Scan build();
    @Override void close();
}
