package delta.io.unified;

import java.util.List;

/**
 * Selects struct statistics, matching kernel-rs {@code StructStats}.
 *
 * <p>Paths contain exact logical field-name segments. A segment containing a dot names a single
 * field; it is not split into a nested path. The kernel resolves logical names to physical names.
 */
public sealed interface StructStats {
    /** No struct statistics. */
    record None() implements StructStats {}

    /** All indexed columns and any additional logical paths. */
    record AllIndexed(List<List<String>> extraIndexed) implements StructStats {
        /** Copy the selection and each path; null lists and segments are rejected. */
        public AllIndexed {
            extraIndexed = copyPaths(extraIndexed);
        }
    }

    /** Only the requested logical paths, including columns outside the indexed set. */
    record Columns(List<List<String>> requested) implements StructStats {
        /** Copy the selection and each path; null lists and segments are rejected. */
        public Columns {
            requested = copyPaths(requested);
        }
    }

    private static List<List<String>> copyPaths(List<List<String>> paths) {
        return paths.stream().map(List::copyOf).toList();
    }
}
