# Validate parent continuity for stable schema-diff field IDs

Status: local, unfiled draft. Publication is deferred at the user's request.

`compute_schema_diff` in `kernel/src/schema/diff.rs` assumes that a common field ID cannot have
an added or removed ancestor. A leaf ID existing in both schemas does not itself prove continuity
of its parent IDs. Independently valid input schemas can reuse that leaf under a newly identified
parent; the debug assertions can panic, while release behavior lacks an explicit validation error.
This subsystem is crate-private; production reachability is not established by this audit.

Acceptance criteria:

- Define the permitted relationship between a stable field ID and its ancestor IDs across versions.
- Validate violations with `SchemaDiffError` rather than relying only on debug assertions.
- Cover reused leaf IDs under added/replaced ancestors and valid ancestor renames, including
  ancestors reached through arrays and maps, in both debug and release configurations.
- Check removed ancestors against the appropriate before-schema path when validating continuity.

Issue search: `schema diff` and `SchemaDiff`; #1302 is closed and has no dedicated continuity follow-up.
