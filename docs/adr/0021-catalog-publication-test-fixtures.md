# Verify publication independently of staged-file survival

The [in-memory integration fixtures](../../delta-kernel-unity-catalog/tests/e2e_in_memory.rs)
mix staged and published catalog names and pin actual file metadata. They remove staged files to
ensure that publication refreshes every retained commit reference, including a checkpoint-only
tail whose timestamp still requires its latest commit file. A no-CRC case forces `get_timestamp`
to read published `commitInfo`, instead of succeeding through a cached checksum. Already-published
commits must survive idempotent retries without rereading removed staged files; partial-copy
fixtures retry from the original snapshot. New commits are published before checkpointing the
mixed tail. Row checks sort values because scan output order is unspecified.

Tests that commit use multi-thread Tokio runtimes for the current synchronous-to-async bridge.
The [committer's current-thread fixture](../../delta-kernel-unity-catalog/src/committer.rs) checks
that runtime misuse returns an error. Removing that coupling is tracked in
[#3199](https://github.com/delta-io/delta-kernel-rs/issues/3199).

Live-server tests require an explicit feature and are ignored without deliberate execution;
runtime environment checks provide a further skip boundary. The
[live CREATE fixture](../../delta-kernel-unity-catalog/tests/integration_live_server.rs) uses a
unique staging name to avoid rerun conflicts and creates local filesystem roots because a local
server may allocate their locations without materializing directories. It enables row tracking
and clustering to exercise system domains, then supplies catalog version zero when loading the
post-create snapshot before registration.
