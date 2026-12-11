package delta.io.unified;

import java.util.List;

import delta.io.unified.engine.Engine;
import delta.io.unified.internal.ffi.CommitRangeBuilderImpl;

/** Version-based kernel-rs commit-range construction. build() consumes the builder. */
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

    CommitRange build();
    @Override void close();
}
