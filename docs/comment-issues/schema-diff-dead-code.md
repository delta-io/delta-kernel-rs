# Narrow the schema-diff module's dead-code allowance

Status: local, unfiled draft. Publication is deferred at the user's request.

`kernel/src/schema/diff.rs` has `#![allow(dead_code)]` over the entire module. Its explanation
described isolation from the rest of Kernel, but the allowance also hides accidental orphaned
helpers as the subsystem evolves. This is unused-code hygiene for crate-private functionality,
not evidence of an active production failure.

Acceptance criteria:

- Establish the supported integration boundary and remove obsolete private items.
- Remove the module-wide allowance, or narrow allowances to specific intentional entry points.
- Keep schema-diff tests and workspace Clippy green without a broader suppression.

Issue search: `schema diff` and `SchemaDiff`; #1302 is closed and does not track this allowance.
