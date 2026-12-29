package delta.io.unified;

import java.util.Iterator;
import java.util.List;

/** A kernel iterator whose resources must be released even when iteration fails. */
public interface CloseableIterator<T> extends Iterator<T>, AutoCloseable {
    static <T> CloseableIterator<T> fromList(List<T> values) {
        var iterator = values.iterator();
        return new CloseableIterator<>() {
            @Override public boolean hasNext() { return iterator.hasNext(); }
            @Override public T next() { return iterator.next(); }
            @Override public void close() {}
        };
    }

    @Override
    void close();
}
