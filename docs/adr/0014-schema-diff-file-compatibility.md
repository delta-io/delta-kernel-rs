# Compare stable field identity and existing-file compatibility

[`SchemaDiff`](../../kernel/src/schema/diff.rs) identifies StructFields by mapping ID so renames
do not become drop/add pairs. Added or removed subtrees are reported at their changed ancestor.
Nested struct changes get their own updates instead of a redundant parent type change. Updates
use the destination path after a rename. Collection `element`, `key`, and `value` path segments
support traversal without pretending those slots have flat StructField IDs; nested container
type changes belong to their owning field when there is no intervening StructField identity.

Here, breaking means incompatibility with existing file data. Required additions and tightened
nullability can demand values that old files do not have; removal alone does not invalidate their
data. Metadata changes remain conservatively breaking because they can carry semantics such as
row tracking. This classification does not promise that queries mentioning a removed field work.
Read-schema compatibility likewise rejects additional required fields and nullability tightening;
see [`compare`](../../kernel/src/schema/compare.rs).

The diff is not a complete cross-version validator: parent continuity and synthetic collection-ID
stability remain follow-ups in the local drafts
[parent continuity](../comment-issues/schema-diff-parent-continuity.md) and
[nested IDs](../comment-issues/schema-diff-nested-ids.md).
