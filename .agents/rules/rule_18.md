### rule_18: missing test coverage for wire and contract boundaries

**Applies when:** Reviewing new or modified cross-boundary serialization formats (`_last_checkpoint`,
commit/checkpoint JSON, FFI wire encodings), FFI C entry points under `ffi/src/`, or integration
tests for changes affecting data files, stats, or reads.

**Question:** Do the tests assert the wire encoding, C ABI entry point, or data-path contract that
external readers or connectors depend on, rather than only testing an internal Rust round trip or
empty metadata transaction? For FFI exports under `ffi/src/`, does a test invoke the actual C entry
point (not only the underlying Rust helper) and assert distinct field values or callbacks rather
than merely checking `Ok` or non-null?

**A finding must show:** The concrete boundary behavior left unverified by the PR's tests and a
failure mode that could slip past the existing assertions.

**Do not flag:** Equivalent wire encodings when the contract permits them (such as harmless JSON
key reordering), intentionally metadata-only protocol or `create_table` tests where no data I/O is
under test, or trivial getters/formatting helpers.

**Example input (illustrative):** A writer emits a `_last_checkpoint` hint without a checksum.

**Incorrect:** Only deserialize the output in Rust and assert `checksum == None` (emitting
`"checksum": null` passes Rust deserialization but fails Spark's checksum validation).

**Correct:** Assert the serialized JSON object omits the `checksum` key.

**Basis:** [Testing guide](../../AGENTS/testing.md), `rule_07`, and Delta protocol
[Last Checkpoint File Schema](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#last-checkpoint-file-schema)
and [JSON checksum](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#last-checkpoint-file-schema).
