package delta.io.unified;

import delta.io.unified.commit.Committer;

/** Configures an existing-table transaction and transfers ownership on explicit build. */
public interface UpdateTableTransactionBuilder extends AutoCloseable {
    /**
     * Adds an application transaction identifier for idempotent writes.
     *
     * @param applicationId application identifier
     * @param transactionVersion application transaction version
     * @return this builder
     */
    UpdateTableTransactionBuilder withTransactionId(String applicationId, long transactionVersion);

    /**
     * Validates configuration and constructs a transaction using the captured engine.
     *
     * @return an owned transaction with the default filesystem committer
     * @throws delta.io.unified.exceptions.RustException if native validation fails;
     *     the builder is consumed even on failure
     * @throws delta.io.unified.exceptions.APIException if this builder is closed or consumed
     * @throws IllegalStateException if the captured engine is closed
     */
    Transaction build();

    /**
     * Builds using the captured engine and consumes the supplied catalog committer on native
     * success or failure. The returned transaction owns its callback lifetime.
     *
     * @throws delta.io.unified.exceptions.RustException if native validation fails
     * @throws IllegalStateException if the committer or engine is closed or consumed
     */
    Transaction buildWithCommitter(Committer committer);

    /** Releases resources still owned by this builder; closing after build is safe. */
    @Override void close();
}
