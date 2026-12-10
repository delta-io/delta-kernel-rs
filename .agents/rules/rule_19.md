### rule_19: fixed-version snapshots preserve observable state

**Applies when:** Reviewing `Snapshot` reuse, lazy state loading, or replay of already-applied
input in a supported snapshot/replay workflow.

**Question:** Does a snapshot retain the table state of its fixed version and frozen log segment
across supported access and replay sequences? Reusing that snapshot or replaying already-applied
input where supported must not change the observable state at that version.

**A finding must show:** The snapshot version, a supported access or replay sequence, the changed
state/loading decision, and the resulting difference in observable table state.
Action precedence and checkpoint completeness are outside this rule's scope when the defect
is solely an action-reconciliation or checkpoint-state error.

**Do not flag:** Building a new snapshot at a later version, or lazy memoization of values valid
for the existing frozen segment. Internal cache contents may differ if observable table state stays
the same. Result ordering may differ where the API leaves the order unspecified. Individual action
functions need not be idempotent for unsupported duplicate input; establish that the replay sequence
is supported before claiming a violation.

**Example input (illustrative):** Snapshot S at version 10 has schema A. Commit 11 changes the
table to schema B after S is built. A caller reads S's schema again.

**Incorrect:** Reuse S's version-10 identity but refresh its schema from the latest commit,
returning schema B.

**Correct:** Keep S's schema A and its version-10 segment. A caller that needs schema B builds
a new snapshot at version 11. Lazy values computed from S's frozen segment may be cached in S.

**Basis:** The fixed-version `Snapshot` contract and frozen-segment memoization in
[`kernel/src/snapshot/mod.rs`](https://github.com/delta-io/delta-kernel-rs/blob/main/kernel/src/snapshot/mod.rs).
