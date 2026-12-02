# Run synchronous engine calls through spawned async tasks

The default engine must implement synchronous `TaskExecutor::block_on` when its caller is already
in an async context. Tokio's `Runtime::block_on` and `blocking_send` can panic in that context.
Both executors therefore spawn the future and receive its result through an unbounded
`std::sync::mpsc` channel. Sending the result does not wait for capacity or need a blocking-pool
thread. Dropping the Tokio join handle detaches the task so it can still deliver the result.

`TokioMultiThreadExecutor` uses `block_in_place` inside a Tokio runtime so other workers can take
queued work while the caller waits. Outside a runtime it waits directly on the receiver. Tokio
also permits `block_in_place` outside a runtime; the direct wait is the implementation's choice,
not a Tokio prohibition. `TokioBackgroundExecutor` uses `try_send` and yields when its queue is
full, avoiding `blocking_send` in async callers.

The background executor drops its sender before joining its thread so the receive loop can exit
and runtime shutdown finishes before destruction returns. Its join handle is optional so `Drop`
can take ownership. The local proof for the manual sender drop stays beside the unsafe operation.
The multi-thread executor retains an owned runtime when it creates one, while an executor built
from an external handle leaves ownership with its caller.

Source: [`executor.rs`](../../default-engine/src/executor.rs), both executor implementations and
`TokioBackgroundExecutor::drop`.
