package delta.io.unified;

import delta.io.unified.helpers.arrow.ArrowBatch;

/** Actions from one commit. Each actions() call opens an independently owned read iterator. */
public interface CommitActions extends AutoCloseable {
    long version();
    long timestamp();
    CloseableIterator<ArrowBatch> actions();
    @Override void close();
}
