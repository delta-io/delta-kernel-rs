# Compare implicit collection-slot IDs across schema versions

Status: local, unfiled supplement to existing
[#1070](https://github.com/delta-io/delta-kernel-rs/issues/1070). No new issue has been published.

`collect_fields_from_datatype` in `kernel/src/schema/diff.rs` traverses Array/Map contents but
does not compare their implicit element/key/value IDs. Those IDs are stored on the nearest
StructField in `delta.columnMapping.nested.ids`; the slots are not independently identified
StructFields. Diffs can therefore omit changes in collection identity needed by compatible
Iceberg schema evolution. Flat IDs and nested-ID syntax validation alone do not establish
cross-version stability. The diff subsystem's production reachability is not established here.

Acceptance criteria:

- Define feature-aware cross-version validation for synthetic collection IDs against the
  [IcebergCompatV2 writer requirements](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#writer-requirements-for-icebergcompatv2).
- Test retained, replaced, missing, and newly added slots, including nested arrays/maps and field
  renames, without confusing collection paths with flat StructField IDs.
- Keep input validation distinct from diffing; coordinate with
  [#2551](https://github.com/delta-io/delta-kernel-rs/issues/2551) for bounds and collision checks.

Issue search found #1070 open for nested-ID support/validation and #2551 open for allocator and
read-path validation. Reuse those discussions before proposing a separate issue.
