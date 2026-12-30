### rule_18: missing test coverage for wire and contract boundaries

**Applies when:** Reviewing new or modified cross-boundary serialization formats (`_last_checkpoint`,
commit/checkpoint JSON, FFI wire encodings), FFI C entry points under `ffi/src/`,
Java/native transfers under `unified-kernel/`, or integration tests for changes affecting data
files, stats, or reads.

**Question:** Do the tests assert the wire encoding, C ABI entry point, or data-path contract that
external readers or connectors depend on, rather than only testing an internal Rust round trip or
empty metadata transaction? For FFI exports under `ffi/src/`, does a test invoke the actual C entry
point (not only the underlying Rust helper) and assert distinct field values or callbacks rather
than merely checking `Ok` or non-null? For a changed Java ownership transfer, would the
assertions detect a leak or a second release on the affected success or failure path?

**A finding must show:** The concrete boundary behavior left unverified by the PR's tests and a
failure mode that could slip past the existing assertions.

**Do not flag:** Equivalent wire encodings when the contract permits them (such as harmless JSON
key reordering), intentionally metadata-only protocol or `create_table` tests where no data I/O is
under test, or trivial getters/formatting helpers. Credit existing tests of the same transfer
and failure point, including a shared owner when the caller adds no new behavior.

**Example input (illustrative):** A writer emits a `_last_checkpoint` hint without a checksum.

**Incorrect:** Only deserialize the output in Rust and assert `checksum == None` (emitting
`"checksum": null` passes Rust deserialization but fails Spark's checksum validation).

**Correct:** Assert the serialized JSON object omits the `checksum` key.

For example, a Java builder now consumes an input even on native error. Checking only the
exception class would miss a second free. Verify that closing after the error leaves the
consumed input untouched, while a pre-entry failure still permits exactly one release.

**Basis:** [Unified Kernel ownership](../../unified-kernel/AGENTS.md#kernel-handles),
[Testing guide](../../AGENTS/testing.md), `rule_07`, and Delta protocol
[Last Checkpoint File Schema](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#last-checkpoint-file-schema)
and [JSON checksum](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#json-checksum).
