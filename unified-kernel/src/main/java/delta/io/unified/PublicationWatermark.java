package delta.io.unified;

import java.util.Objects;
import java.util.OptionalLong;

/**
 * Publication information attached to a snapshot hint.
 *
 * <p>Inference asks reconstruction to derive publication from the supplied paths. Export supplies
 * an explicit observation: no published commits, or published through a version.
 * Retained staged paths can survive publication, so paths alone cannot reconstruct that state.
 */
public final class PublicationWatermark {
    /** The three publication policies supported by Kernel snapshot hints. */
    public enum Kind {
        /** Infer publication from retained log paths when building the snapshot. */
        INFER_FROM_LOG_PATHS,
        /** Explicitly record that no published commits were observed. */
        NO_PUBLISHED_COMMITS,
        /** Explicitly record the highest observed published commit version. */
        PUBLISHED_THROUGH
    }

    private static final PublicationWatermark INFERRED =
        new PublicationWatermark(Kind.INFER_FROM_LOG_PATHS, OptionalLong.empty());
    private static final PublicationWatermark NONE =
        new PublicationWatermark(Kind.NO_PUBLISHED_COMMITS, OptionalLong.empty());

    private final Kind kind;
    private final OptionalLong version;

    private PublicationWatermark(Kind kind, OptionalLong version) {
        this.kind = kind;
        this.version = version;
    }

    /** Infer publication from the hint's retained paths during snapshot construction. */
    public static PublicationWatermark inferFromLogPaths() { return INFERRED; }

    /** Explicitly record that no published commits were observed. */
    public static PublicationWatermark noPublishedCommits() { return NONE; }

    /**
     * Record the highest observed published commit version.
     *
     * @throws IllegalArgumentException if {@code version} is negative
     */
    public static PublicationWatermark publishedThrough(long version) {
        if (version < 0) {
            throw new IllegalArgumentException("published version must be nonnegative");
        }
        return new PublicationWatermark(Kind.PUBLISHED_THROUGH, OptionalLong.of(version));
    }

    /** @return the publication policy, including the distinction between inference and none */
    public Kind getKind() { return kind; }

    /** @return a version only for {@link Kind#PUBLISHED_THROUGH} */
    public OptionalLong getVersion() { return version; }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof PublicationWatermark)) {
            return false;
        }
        PublicationWatermark that = (PublicationWatermark) other;
        return kind == that.kind && version.equals(that.version);
    }

    @Override
    public int hashCode() { return Objects.hash(kind, version); }

    @Override
    public String toString() {
        return version.isPresent() ? kind + "(" + version.getAsLong() + ")" : kind.toString();
    }
}
