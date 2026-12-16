### TABLE_FEATURE_REQUIREMENTS

**Applies when:** A change affects protocol versions, feature declarations, use or transitions.

**Question:** Does each table version declare the versions and features its content requires?

- Require `readerFeatures` exactly at reader 3 and `writerFeatures` exactly at writer 7. At
  reader 3, list reader-writer features in both and writer-only features only in `writerFeatures`.
  With reader 1 or 2 and writer 7, only `writerFeatures` is present. Legacy reader rules apply.
- Readers must implement every declared reader feature. Writers must implement both sets.
  Distinguish support, enablement and suspension. Supported, unsuspended row tracking requires
  fresh IDs even when `delta.enableRowTracking` is false.
- For removal from either list, require explicit feature-specific permission and all transition
  conditions. Permission to remove a feature does not authorize a version downgrade.

**A finding must show:** Legal state or proposed transition, feature clause, changed declaration
or condition and incorrect read, write or rejection.

**Do not flag:** Inactive supported features or permitted removals. Type Widening permits removal
with `delta.enableTypeWidening` unset and `delta.typeChanges` absent. Removing that metadata
requires all data files to match the schema's field types.

**Example input (illustrative):** Both lists declare `deletionVectors`. An Add has a DV and
`delta.enableDeletionVectors` is false.

**Incorrect:** Return deleted rows because the property is false.

**Correct:** Apply the existing DV. The property gates creation of new DVs.

**Basis:** Delta protocol,
[Table Features](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#table-features),
[Deletion Vectors](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#deletion-vectors),
[Writer Requirements for Row Tracking](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#writer-requirements-for-row-tracking),
and [Writer Requirements for Type Widening](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#writer-requirements-for-type-widening).
