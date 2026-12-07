# Validate original log evidence independently of writer validation

The integrity checker is a separate Rust crate. It reuses Kernel declarative I/O and representation
facilities where they retain the evidence, but owns its integrity assertions. Writer validation
and snapshot loading cannot be the oracle for tests of those same paths: coercion, permissive
property parsing, projection, and reconciliation can hide malformed output.

Retained JSON commits provide original presence, null, value-kind, and action-location evidence.
Missing JSON history is incomplete until checkpoint evidence can be retained and checked with
the same guarantees. A normal reconciled snapshot, CRC, or checkpoint hint cannot silently fill
that gap. These choices favor a useful failure over an unsupported claim of integrity.
