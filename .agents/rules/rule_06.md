### rule_06: remove metadata preserves its protocol meaning

**Applies when:** Reviewing Remove action fields, tombstone retention, or `dataChange` handling.

**Question:** Does replay apply Removes even when `dataChange` is false?
For a Remove with `dataChange = false` in a commit, the removed records must also appear in
Add actions in that same commit. Use `deletionTimestamp` as the deletion time for applicable
retention rules, not replay precedence. Honor the field-presence promise made by
`extendedFileMetadata` and any additional requirements of the table's features.

**A finding must show:** A legal Remove and its surrounding commit or retention state, the
misinterpreted field, and the resulting wrong live-file set, invalid tombstone retention, or
protocol-invalid serialized action.

**Do not flag:** A streaming consumer skipping a data-preserving rearrangement under its change
processing contract. Remove timestamps and extended metadata are optional unless an applicable
feature requires them. When `extendedFileMetadata` is true, `partitionValues` and `size` must be
present; otherwise their absence alone is not a defect. Checkpoint Remove actions omit `stats`
and `tags`. Logical-file identity and replay ordering follow rule_01.

**Example input (illustrative):** A table contains file P. A commit compacts the data by removing P
and adding Q with the same records, setting `dataChange = false` on both actions.

**Incorrect:** Ignore the Remove during snapshot reconstruction because its flag is false. Both
P and Q remain live, duplicating their records.

**Correct:** Apply the Remove and Add to snapshot membership. Only Q remains live; the flag
identifies the commit as a data-preserving rearrangement.

**Basis:** Delta protocol,
[Add File and Remove File](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#add-file-and-remove-file)
and [Checkpoints](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#checkpoints-1).
