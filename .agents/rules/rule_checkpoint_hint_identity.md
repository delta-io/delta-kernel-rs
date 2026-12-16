### CHECKPOINT_HINT_IDENTITY

**Applies when:** A reader uses schema, sidecars or other metadata from `_last_checkpoint`.

**Question:** Does the hint match the selected checkpoint's version and applicable file identity?
Two checkpoints for one version can have different schemas or sidecars.

**A finding must show:** Both identities, the incompatible field the change uses and the resulting
wrong read or failure.

**Do not flag:** Missing hints or optional fields, ignoring an inapplicable hint, or choosing
either complete checkpoint with its own metadata and components. A newer hint need not apply
to a time-travel snapshot.

**Example input (illustrative):** A V2 table's hint embeds version 20's sidecar references.
A snapshot at version 15 selects checkpoint 10 with different sidecars and live files.

**Incorrect:** Use version 20's list for checkpoint 10, loading the wrong files.

**Correct:** Ignore the hint, read checkpoint 10 and its sidecars, then replay through version 15.

**Basis:** Delta protocol,
[Last Checkpoint File](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#last-checkpoint-file)
and [V2 Spec](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#v2-spec), which permits
embedding checkpoint content in `_last_checkpoint`.
