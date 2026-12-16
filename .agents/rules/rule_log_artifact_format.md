### LOG_ARTIFACT_FORMAT

**Applies when:** A change discovers, reads or writes log artifacts.

**Question:** Do names, encodings, versions or ranges and action placement match the format?

- Commit JSON is newline-delimited. A version checksum (CRC) is one JSON object for the named
  version under the checksum schema. A consumed compaction represents its declared commit range.
- Distinguish classic, multipart and UUID naming from V1/V2 content. Of these two specs, only
  V2 permits `sidecar` and `checkpointMetadata` actions. Match `checkpointMetadata.version` to the
  checkpoint version. Resolve sidecars under `_delta_log/_sidecars/` with only Adds and Removes
  inside. Apply feature-specific requirements to other formats.
- Written `_last_checkpoint` fields must describe the identified checkpoint.

**A finding must show:** Valid input misread or invalid output produced by the change, the
governing clause and the wrong result.

**Do not flag:** Classic names for V1 or V2 content, including V1 on V2-enabled tables. Readers may
choose any complete checkpoint for a version, skip compactions or CRC validation, ignore unknown
optional fields or reject formats and features outside documented support. Missing CRCs must not
prevent reads. Check hint use under `CHECKPOINT_HINT_IDENTITY` and required state under
`CHECKPOINT_COMPLETENESS`.

**Example input (illustrative):** A V2-capable reader encounters a V2-enabled table's
`00000000000000000010.checkpoint.parquet` with `checkpointMetadata` and sidecar references.

**Incorrect:** Infer V1 from the classic name and lose the live files in sidecars.

**Correct:** Recognize V2 content and read the referenced sidecars.

**Basis:** Delta protocol,
[Delta Log Entries](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#delta-log-entries),
[Checkpoint Specs](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#checkpoint-specs),
[Checkpoint Naming Scheme](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#checkpoint-naming-scheme),
[Log Compaction Files](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#log-compaction-files),
[Version Checksum File](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#version-checksum-file),
[Checkpoint Metadata](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#checkpoint-metadata),
[Sidecar File Information](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#sidecar-file-information),
and [Last Checkpoint File Schema](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#last-checkpoint-file-schema).
