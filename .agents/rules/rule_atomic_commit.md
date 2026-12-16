### ATOMIC_COMMIT

**Applies when:** A change publishes commits or resolves concurrent conflicts.

**Question:** Does each version become visible atomically without overwriting existing entries?
Check conflicts between transaction changes separately from races for one version.
`FileSystemCommitter` must return `CommitResponse::Conflict` for an occupied version.
Catalog-managed commits follow the catalog's atomic commitment semantics.

**A finding must show:** Reachable writes, the changed Kernel, Engine or committer decision
and a partial visible commit, overwritten version or breach of a transaction or committer
conflict contract.

**Do not flag:** Delegating atomic I/O to `JsonHandler` or a `Committer`, catalog ratification,
returning conflict without retry or concurrent changes the transaction permits. No particular
storage primitive is required. Filesystem rules do not dictate catalog internals.

**Example input (illustrative):** Filesystem writers A and B target version 11 with different
actions. A's complete commit becomes visible first.

**Incorrect:** B overwrites version 11, changing history visible to readers.

**Correct:** Leave A's actions intact and return `CommitResponse::Conflict` to B.

**Basis:** Delta protocol,
[Overview](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#overview)
and [Creation of New Log Entries](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#creation-of-new-log-entries);
Kernel's contracts in `kernel/src/committer/mod.rs`, `kernel/src/committer/commit_types.rs`,
and `kernel/src/lib.rs`.
