### rule_01: newest action per logical file

**Applies when:** Reviewing file-action reconciliation or its keys and ordering.

**Question:** Does replay retain the newest action by commit version for each logical file,
identified by `(path, deletionVector.uniqueId)` (null when no DV exists)? Does the final snapshot
use unique path keys for live Adds and `(path, deletionVector.uniqueId)` keys for Remove tombstones?
File modification and deletion timestamps do not decide which action wins.

**A finding must show:** A legal commit history, the changed key or ordering decision, and the
incorrect live-file or tombstone result.

**Do not flag:** Protocol-required per-commit path uniqueness within each action type, or the
final snapshot's action-specific keys. These do not permit conflating different logical files
during replay.

**Example input (illustrative):** Version 1 adds `(P, oldDV)`. Version 2 removes `(P, oldDV)` and
adds `(P, newDV)`.

**Incorrect:** A path-only replay key lets the Remove suppress the new Add too, leaving no live
file at P.

**Correct:** Reconcile the two logical identities. Keep the old logical file removed and
`add(P, newDV)` live, regardless of action order within version 2.

**Basis:** Delta protocol,
[Add File and Remove File](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#add-file-and-remove-file)
and [Action Reconciliation](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#action-reconciliation).
