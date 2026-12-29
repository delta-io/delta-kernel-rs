package delta.io.unified;

import java.util.List;

import delta.io.unified.engine.Engine;
import delta.io.unified.internal.ffi.CommitRangeBuilderImpl;

/** Version-based kernel-rs commit-range construction. Both terminal operations consume the builder. */
public interface CommitRangeBuilder extends AutoCloseable {
    static CommitRangeBuilder forTable(Engine engine, String tableUrl, long startVersion) {
        return CommitRangeBuilderImpl.create(engine, tableUrl, startVersion);
    }

    CommitRangeBuilder withEndVersion(long version);
    CommitRangeBuilder withMaxCatalogVersion(long version);
    CommitRangeBuilder withLogTail(List<FileMeta> files, long maxCatalogVersion);

    /** Enable or disable build-time start-version and contiguity validation. Defaults to true. */
    CommitRangeBuilder withCommitRangeValidation(boolean enabled);

    /** Configure whether commit-file iteration fails on missing versions. Defaults to true. */
    CommitRangeBuilder withFailOnDataLoss(boolean enabled);

    /**
     * Opens a single ascending pass over commit file metadata and consumes this builder.
     * Call {@link #withCommitRangeValidation(boolean) withCommitRangeValidation(false)} first.
     * With fail-on-data-loss enabled, a gap between observed commits raises
     * {@link delta.io.unified.exceptions.CommitVersionGapException} when advancing the iterator.
     * Listing exhaustion alone ends iteration, even before an explicit end version.
     */
    CloseableIterator<CommitFileStatus> intoCommitFiles();

    CommitRange build();
    @Override void close();
}
