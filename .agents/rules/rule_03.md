### rule_03: feature declarations and requirement applicability

**Applies when:** Reviewing protocol versions, feature declarations, feature-dependent behavior,
or feature transitions.

**Question:** Are `readerFeatures` and `writerFeatures` present only at reader version 3 and
writer version 7 respectively, and required at those versions? At reader version 3, are
reader+writer features in both lists and writer-only features only in `writerFeatures`?
At reader versions 1-2 with writer version 7, only `writerFeatures` is present; reader support
follows the legacy reader version's requirements.
Does feature-dependent content have the required versions and feature declarations in that
same table version? Do readers implement every declared reader feature and writers every reader
and writer feature? Apply each requirement under its actual support, enablement, suspension,
and transition conditions. Removing a feature from either list is prohibited unless its protocol
section permits removal and the transition satisfies its requirements. Feature-removal permission
does not imply a protocol-version downgrade.
For example, row-tracking fresh-ID requirements depend on support and suspension even when
`delta.enableRowTracking` is false.

**A finding must show:** A legal table state or proposed transition, the affected feature and
protocol clause, the changed declaration or condition, and the incorrect read, write, or rejection.

**Do not flag:** A supported feature merely being inactive, or feature-specific removal that
satisfies its stated requirements. Type Widening permits removal once its metadata-removal
requirements are met, `delta.typeChanges` is absent, and `delta.enableTypeWidening` is unset.

**Example input (illustrative):** A table declares `deletionVectors` in both feature lists and has
an Add carrying a DV. `delta.enableDeletionVectors` is false.

**Incorrect:** Gate DV reads on that property and return rows deleted by the existing DV.

**Correct:** Apply the existing DV while reading. Use the property to decide whether a writer may
create new DVs, as required by the feature's writer condition.

**Basis:** Delta protocol,
[Table Features](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#table-features),
[Deletion Vectors](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#deletion-vectors),
[Writer Requirements for Row Tracking](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#writer-requirements-for-row-tracking),
and [Writer Requirements for Type Widening](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#writer-requirements-for-type-widening).
