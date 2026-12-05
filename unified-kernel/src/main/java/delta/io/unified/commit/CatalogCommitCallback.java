package delta.io.unified.commit;

/** Thread-safe ratification callback; null means success, an error message means failure. */
@FunctionalInterface
public interface CatalogCommitCallback {
    String commit(CatalogCommitRequest request);
}
