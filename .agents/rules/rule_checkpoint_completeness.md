### CHECKPOINT_COMPLETENESS

**Applies when:** A change selects, writes or reads checkpoints, parts or sidecars.

**Question:** Does the checkpoint contain the reconciled state at its version? Require current
Metadata and Protocol, all live Adds, unexpired Remove tombstones and required transaction and
live domain state. Read every component needed for the requested state. Never use a checkpoint
newer than the requested version.

**A finding must show:** Legal history and selected version, the state or component the change
omits or misapplies and how the result differs from replay.

**Do not flag:** Missing or infrequent checkpoints when retained logs suffice, or an older
complete checkpoint followed by sufficient replay. Exclude `commitInfo`, CDC actions and
removed domains. Expired state, unreconciled history and columns optional under the protocol
and table properties need not appear. V2 file actions may be all inline or all in sidecars.
Readers needing only non-file actions may skip those sidecars.

**Example input (illustrative):** Part 2 of a three-part version 10 checkpoint is missing.
Checkpoint 8 is complete and commits 9 and 10 remain available.

**Incorrect:** Accept parts 1 and 3 as complete, losing part 2's live files.

**Correct:** Load checkpoint 8 and replay commits 9 and 10.

**Basis:** Delta protocol,
[Checkpoints](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#checkpoints),
[Checkpoint Requirements](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#checkpoints-1),
and [Action Reconciliation](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#action-reconciliation).
