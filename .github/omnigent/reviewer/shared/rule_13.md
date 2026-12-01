### rule_13: commits remain atomic under concurrent publication

**Applies when:** Reviewing transaction commit publication or concurrent-commit conflict handling.

**Question:** Does a commit become visible as one complete version, preserving existing log entries
and the transaction's and committer's applicable conflict contracts? Check conflicts between the
transactions' changes as well as competing attempts to publish one version. For a filesystem
commit, the protocol forbids overwriting an existing log entry. `FileSystemCommitter` returns
`CommitResponse::Conflict` when the target version is occupied. Catalog-managed commits must follow
their catalog's atomic commitment semantics.

**A finding must show:** A reachable write sequence or concurrent history, the changed publication
or conflict decision, and a partial visible commit, overwritten version, or violation of the
applicable conflict contract. Identify the responsible Kernel, Engine, or committer operation.

**Do not flag:** Delegating atomic I/O to `JsonHandler` or a `Committer`, using a catalog to ratify
commits, or returning a conflict without an automatic retry. A valid implementation need not use
one particular storage primitive. Concurrent changes permitted by the transaction's contract need
not conflict. Filesystem commit rules do not prescribe catalog internals.

**Example input (illustrative):** Two filesystem writers both attempt version 11. Writer A's
complete commit becomes visible before writer B publishes its different actions.

**Incorrect:** Writer B overwrites version 11, replacing A's committed actions and changing the
history already visible to readers.

**Correct:** A's version 11 remains intact. When B attempts that occupied version,
`FileSystemCommitter` returns `CommitResponse::Conflict`; B leaves A's actions unchanged.

**Basis:** Delta protocol,
[Overview](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#overview)
and [Creation of New Log Entries](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#creation-of-new-log-entries);
Kernel's [Committer contract](../../../../kernel/src/committer/mod.rs),
[commit responses](../../../../kernel/src/committer/commit_types.rs),
and [JsonHandler contract](../../../../kernel/src/lib.rs).
