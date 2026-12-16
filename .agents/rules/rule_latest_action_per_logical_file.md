### LATEST_ACTION_PER_LOGICAL_FILE

**Applies when:** A change reconciles file actions or alters their keys or order.

**Question:** Does the newest action by commit version win per `(path, deletionVector.uniqueId)`,
using null without a DV? File modification and deletion timestamps never decide replay order.
In the final snapshot, live Adds have unique paths and Remove tombstones use the full pair.

**A finding must show:** Legal commits, the changed key or ordering decision and the wrong live
file or tombstone. Losing a live file warrants a Blocker.

**Do not flag:** Per-commit path uniqueness within each action type or the required final keys.
Neither permits path-only replay across different DVs.

**Example input (illustrative):** Version 1 adds `(P, oldDV)`. Version 2 removes `(P, oldDV)` and
adds `(P, newDV)`.

**Incorrect:** The Remove suppresses both identities by path.

**Correct:** Keep the old identity removed and the new Add live in either action order in version 2.

**Basis:** Delta protocol,
[Add File and Remove File](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#add-file-and-remove-file)
and [Action Reconciliation](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#action-reconciliation).
