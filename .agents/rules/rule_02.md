### rule_02: hints describe the selected checkpoint

**Applies when:** Reviewing use of `_last_checkpoint` schema, sidecars, or other checkpoint-specific
metadata.

**Question:** Before checkpoint-specific hint fields affect reading, do they describe the selected
checkpoint's version and any applicable file identity? Equal-version checkpoints may encode the
same state using different schemas or sidecar lists; use metadata that applies to the chosen file.

**A finding must show:** The hint and selected checkpoint identities, the incompatible field
consumed by changed code, and the resulting incorrect read or failure.

**Do not flag:** Missing hints, optional hint fields, or ignoring an inapplicable hint and reading
the selected checkpoint directly. A newer checkpoint's hint need not apply to a time-travel
snapshot. Choosing either complete checkpoint for one version is valid when its own applicable
metadata and components are used.

**Example input (illustrative):** For a V2-enabled table, `_last_checkpoint` embeds checkpoint
version 20's sidecar references under the V2 spec's optional checkpoint embedding. A snapshot at
version 15 selects checkpoint version 10, which has different sidecars and live files.

**Incorrect:** Use the hint's version-20 sidecar list to reconstruct checkpoint 10, loading the
wrong file state.

**Correct:** Ignore the version-20 hint for checkpoint 10. Read checkpoint 10 and its own sidecars,
then replay commits through version 15.

**Basis:** Delta protocol,
[Last Checkpoint File](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#last-checkpoint-file)
and [V2 Spec](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#v2-spec), which permits
embedding checkpoint content in `_last_checkpoint`.
