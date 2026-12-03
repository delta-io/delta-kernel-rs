### rule_15: production paths do not panic

**Applies when:** Reviewing a changed operation that can panic, including `unwrap()`, `expect()`,
`panic!()`, `unreachable!()`, `todo!()`, or `unimplemented!()`.

**Question:** Does production code return errors rather than panic? The project prohibits
production panics, including executable TODOs and panics justified only by an invariant comment.
Distinguish production configurations from test-only code.

**A finding must show:** The changed operation and its production configuration. For a correctness
claim, show a reachable condition that causes the panic and its caller consequence. A
convention-only finding must cite the project rule and establish that configured lint checks do not
already enforce it in the affected crate and configuration, accounting for local allowances.
Apply the existing non-blocking convention policy; the card does not make every panic token a
blocker.

**Do not flag:** Panics in test-only code. Omit convention-only reports already enforced by the
affected code's configured linters. Source TODO comments are assessed under the shared known-issue
policy; they are not executable `todo!()` calls.

**Example input (illustrative):** A production reader receives an empty engine batch and looks up
its first row, although empty batches are permitted by that reader's contract.

**Incorrect:** Call `first().unwrap()`, panicking on the permitted empty batch.

**Correct:** Handle the empty batch according to the reader's contract and continue to subsequent
batches when appropriate. If a required value is absent, return an error instead of unwrapping it.

**Basis:** The production-panic prohibition in
[`AGENTS.md`](https://github.com/delta-io/delta-kernel-rs/blob/main/AGENTS.md#code-style)
and crate-specific lint/test configuration, including
[`kernel/src/lib.rs`](https://github.com/delta-io/delta-kernel-rs/blob/main/kernel/src/lib.rs).
