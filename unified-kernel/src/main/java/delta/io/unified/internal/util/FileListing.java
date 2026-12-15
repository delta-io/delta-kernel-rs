package delta.io.unified.internal.util;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Comparator;
import java.util.function.Function;
import java.util.stream.Stream;

/** Filename filtering and ordering shared by filesystem plan executors. */
public final class FileListing {
    private FileListing() {}

    /**
     * Returns entries at or after the marker in unsigned UTF-8 filename order, including equality.
     * Names must be decoded filenames rather than percent-encoded URLs. Closing the returned
     * stream also closes the input stream.
     *
     * @param entries immediate directory entries
     * @param fileNameGetter extracts an entry's decoded filename
     * @param marker decoded filename to list from; empty lists all entries
     * @return entries filtered and sorted by filename
     */
    public static <T> Stream<T> atOrAfter(
            Stream<T> entries, Function<T, String> fileNameGetter, String marker) {
        byte[] markerBytes = marker.getBytes(StandardCharsets.UTF_8);
        return entries
            // Cache each key once rather than encoding it on every sort comparison.
            .map(entry -> new Entry<>(entry,
                fileNameGetter.apply(entry).getBytes(StandardCharsets.UTF_8)))
            .filter(entry -> Arrays.compareUnsigned(entry.name(), markerBytes) >= 0)
            .sorted(Comparator.comparing(Entry<T>::name, Arrays::compareUnsigned))
            .map(Entry::value);
    }

    private record Entry<T>(T value, byte[] name) {}
}
