Remove blanket panic allowances from the default-engine executors

`default-engine/src/executor.rs` allows `clippy::unwrap_used`, `clippy::expect_used`, and
`clippy::panic` for the entire file. Production paths still unwrap runtime construction and
startup-channel operations, panic when the task queue closes, and expect result-channel receives
to succeed. The removed TODO referred to #1112, which is closed.

Audit these paths and make initialization failures recoverable, following the fallible
`TokioMultiThreadExecutor::new_owned_runtime` pattern where possible. Where the public
`TaskExecutor` interface prevents error propagation, decide the API change explicitly and narrow
any unavoidable allowances to the relevant operation. Preserve the nested async-context and
executor-shutdown behavior described in `docs/adr/0001-executor-synchronous-handoff.md`.

Acceptance: initialization and channel failures have an explicit tested outcome, the file-wide
panic/unwrap/expect allowances are removed, and nested `block_on`, small blocking-pool, and
outside-runtime regression tests still pass.
