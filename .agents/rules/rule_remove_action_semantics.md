### REMOVE_ACTION_SEMANTICS

**Applies when:** A change affects Removes, tombstone retention or `dataChange`.

**Question:** Does snapshot replay apply every Remove? With `dataChange = false`, Adds in the
same commit must preserve the removed records. Use `deletionTimestamp` for applicable retention,
never for replay order. Check feature requirements and extended metadata.

**A finding must show:** Legal Remove and commit or retention context, the misread field and
resulting wrong live files, incorrect retention or invalid serialized action.

**Do not flag:** Streaming consumers skipping permitted rearrangements. Timestamps and extended
metadata are optional unless required by a feature. Require `partitionValues` and `size` when
`extendedFileMetadata` is true. Otherwise absence alone is fine. Checkpoint Removes omit
`stats` and `tags`. For identity and order see `LATEST_ACTION_PER_LOGICAL_FILE`.

**Example input (illustrative):** Compaction removes P and adds Q with the same records in
one commit. Both actions set `dataChange = false`.

**Incorrect:** Skip the Remove, leaving P and Q live and duplicating rows.

**Correct:** Apply both actions. Only Q remains live.

**Basis:** Delta protocol,
[Add File and Remove File](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#add-file-and-remove-file)
and [Checkpoints](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#checkpoints-1).
