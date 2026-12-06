### rule_08: checkpoints contain the complete state at their version

**Applies when:** Reviewing checkpoint selection, checkpoint generation, or reconstruction from
checkpoint parts and sidecars.

**Question:** Does the checkpoint encode the complete reconciled state at its version, including
the current Metadata and Protocol, all live Adds, unexpired Remove tombstones, and the transaction
and live domain state required by the applicable contracts? Read every part or sidecar needed for
the requested state. A checkpoint used for time travel must not be newer than the requested version.

**A finding must show:** A legal table history and selected version, the required state or
checkpoint component the changed code omits or misapplies, and the resulting state difference
from replaying that history.

**Do not flag:** Absence or infrequent creation of checkpoints when the retained log can be
replayed. An older complete checkpoint followed by sufficient commit replay is valid. A checkpoint
intentionally excludes `commitInfo`, CDC actions, and removed domains;
retention rules permit expired state to be omitted. Optional checkpoint columns can be absent
under their protocol and table-property conditions. V2 file actions may all be inline or all
reside in sidecars. Completeness does not require preserving the unreconciled action history.
Readers needing only non-file actions may skip file-action sidecars.

**Example input (illustrative):** Version 10 has a three-part checkpoint, but part 2 is missing.
A complete checkpoint at version 8 and commits 9 and 10 are available.

**Incorrect:** Accept the two visible version-10 parts as a complete checkpoint and return a
snapshot missing the live files stored in part 2.

**Correct:** Ignore the incomplete multipart checkpoint. Load the complete version-8 checkpoint
and replay commits 9 and 10 to reconstruct the full version-10 state.

**Basis:** Delta protocol,
[Checkpoints](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#checkpoints),
[Checkpoint Requirements](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#checkpoints-1),
and [Action Reconciliation](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#action-reconciliation).
