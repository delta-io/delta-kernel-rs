### rule_07: log artifacts follow their declared format

**Applies when:** Reviewing discovery, parsing, or writing of commits, checkpoints, sidecars,
log compactions, version checksum files, or `_last_checkpoint`.

**Question:** Do artifact names, encodings, versions/ranges, and action placement follow the
applicable format? Distinguish newline-delimited commit JSON from a CRC's single JSON
object. Distinguish V1/V2 checkpoint content from classic, multipart, and UUID naming.
For V1/V2 formats, keep `sidecar` and `checkpointMetadata` actions in V2 checkpoints, with only
Add/Remove actions in sidecars. Check that `checkpointMetadata.version` equals the checkpoint
version and sidecar references resolve under the table's `_delta_log/_sidecars/` directory.
Other checkpoint formats follow their feature-specific requirements.
A consumed compaction represents its declared commit range; a CRC describes its named version
under the checksum-file schema. Do written `_last_checkpoint` fields describe the checkpoint
identified by the hint?

**A finding must show:** A valid artifact the changed reader misinterprets, or an invalid artifact
the changed writer produces, the applicable protocol clause, and the incorrect read or output.

**Do not flag:** A classic-named checkpoint following either V1 or V2; a classic V1 checkpoint
remains permitted on a V2-enabled table. Readers can choose among complete checkpoints for a
version. Consuming log compactions and validating CRCs are optional; missing CRC files must not
prevent reading an otherwise readable table. Ignoring unrecognized optional fields is legitimate.
A rejection permitted by the existing API's documented feature or format support contract is
legitimate. Hint applicability follows rule_02; checkpoint-state completeness follows rule_08.

**Example input (illustrative):** A V2-enabled table has a classic-named
`00000000000000000010.checkpoint.parquet` containing `checkpointMetadata` and sidecar references.
The reader supports V2 checkpoints.

**Incorrect:** Treat the classic filename as proof of V1 content and skip the sidecars, losing
the checkpoint's live files.

**Correct:** Interpret the checkpoint content as V2 and read its referenced sidecars. The classic
filename does not require Add/Remove actions to be inline.

**Example input (illustrative):** A writer has no checksum for `_last_checkpoint`.

**Incorrect:** Emit `"checksum": null`. Spark attempts MD5 validation and rejects the hint.

**Correct:** Omit the optional `checksum` field when no checksum is present.

**Basis:** Delta protocol,
[Delta Log Entries](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#delta-log-entries),
[Checkpoint Specs](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#checkpoint-specs),
[Checkpoint Naming Scheme](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#checkpoint-naming-scheme),
[Log Compaction Files](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#log-compaction-files),
[Version Checksum File](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#version-checksum-file),
[Checkpoint Metadata](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#checkpoint-metadata),
[Sidecar File Information](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#sidecar-file-information),
and [Last Checkpoint File Schema](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#last-checkpoint-file-schema).
