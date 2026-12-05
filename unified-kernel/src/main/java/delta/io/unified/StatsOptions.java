package delta.io.unified;

import java.util.List;

/**
 * Selects per-file scan statistics, matching kernel-rs {@code StatsOptions}. Column paths use
 * exact logical field-name segments; dots within a segment are literal.
 *
 * <p>JSON synthesis controls conversion from struct statistics; existing JSON is still returned
 * unless {@link #none()} is selected. Missing per-file statistics never prune a file.
 */
public final class StatsOptions {
    private final boolean synthesizeJson;
    private final StructStats structStats;

    private StatsOptions(boolean synthesizeJson, StructStats structStats) {
        this.synthesizeJson = synthesizeJson;
        this.structStats = structStats;
    }

    /** Request JSON statistics, synthesizing them when necessary. The kernel default. */
    public static StatsOptions jsonOnly() {
        return new StatsOptions(true, new StructStats.None());
    }

    /** Request all indexed struct statistics without synthesizing JSON. */
    public static StatsOptions allStruct() {
        return allStructWithExtraIndexed(List.of());
    }

    /**
     * Request only these struct-stat columns, without synthesizing JSON.
     * Unresolvable columns fail when the scan is built. An empty list requests no struct stats.
     *
     * @param requested non-null logical paths, each containing non-null field-name segments
     */
    public static StatsOptions structColumns(List<List<String>> requested) {
        return new StatsOptions(false, new StructStats.Columns(requested));
    }

    /**
     * Request all indexed struct statistics plus these columns, without synthesizing JSON.
     * Unresolvable extras are ignored with a warning. Empty extras are equivalent to
     * {@link #allStruct()}.
     *
     * @param extraIndexed non-null logical paths, each containing non-null field-name segments
     */
    public static StatsOptions allStructWithExtraIndexed(List<List<String>> extraIndexed) {
        return new StatsOptions(false, new StructStats.AllIndexed(extraIndexed));
    }

    /** Request JSON and all indexed struct statistics, synthesizing JSON when necessary. */
    public static StatsOptions all() {
        return new StatsOptions(true, new StructStats.AllIndexed(List.of()));
    }

    /** Request no statistics, also disabling kernel data skipping. */
    public static StatsOptions none() {
        return new StatsOptions(false, new StructStats.None());
    }

    /** Whether to synthesize JSON statistics when only struct statistics are available. */
    public boolean synthesizeJson() {
        return synthesizeJson;
    }

    /** The struct statistics selected by this value. */
    public StructStats structStats() {
        return structStats;
    }
}
