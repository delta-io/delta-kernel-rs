package delta.io.unified.commit;

import delta.io.unified.internal.ffi.CommitterImpl;

/**
 * An owned, single-use catalog committer. A transaction build or snapshot publication consumes
 * it on native success or failure. Close an unused committer; closing after consumption is safe.
 * The consuming operation retains the callback through all dependent native owners.
 */
public interface Committer extends AutoCloseable {
    /**
     * Creates a Unity Catalog committer for a table identified by its UUID and catalog names.
     * The callback ratifies staged commits and publication watermarks. Metadata and protocol
     * changes are rejected because the native ABI does not provide their new values.
     *
     * @throws IllegalArgumentException if the table ID is not a UUID
     * @throws delta.io.unified.exceptions.RustException if construction fails
     */
    static Committer unityCatalog(String tableId, String catalog, String schema, String tableName,
            CatalogCommitCallback callback) {
        return CommitterImpl.create(tableId, catalog, schema, tableName, callback);
    }

    /** Releases a committer still owned by this wrapper; repeated calls are safe. */
    @Override void close();
}
