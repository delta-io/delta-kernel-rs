### rule_14: errors preserve required caller-visible meaning

**Applies when:** Reviewing fallible operations, error propagation or classification, or fallback
after a failure.

**Question:** Does the caller receive the failure information or recovery behavior required by
the affected API? Check that suppression, conversion, and `?` propagation preserve the distinction
the caller needs, with enough context to identify the failed operation. Where applicable, follow
Kernel's `Result`/`KernelResult` contract and classify `KernelError` through `without_backtrace()`
while preserving the original error when returning it or attaching it as a source.

**A finding must show:** The failing operation, its error or recovery contract, the changed
handling, and the resulting loss of actionable information or incorrect caller decision.

**Do not flag:** Handling, conversion, or fallback that preserves the failure information and
recovery behavior required by the operation's contract. Errors need not propagate unchanged,
and an optional optimization may fail without failing the enclosing operation.

**Example input (illustrative):** A required JSON read returns an I/O error. Its caller needs to
distinguish a failed read from a successfully read file containing no actions.

**Incorrect:** Replace the read error with an empty successful iterator, making the caller treat
the unread file as empty.

**Correct:** Return the read failure with its source and relevant file context, so the caller
does not accept an empty result for a read that failed.

**Basis:** Kernel's error contracts in
[`kernel/src/error.rs`](https://github.com/delta-io/delta-kernel-rs/blob/main/kernel/src/error.rs)
and the result/error guidance in
[`AGENTS.md`](https://github.com/delta-io/delta-kernel-rs/blob/main/AGENTS.md#code-style),
together with the affected operation's documented contract.
