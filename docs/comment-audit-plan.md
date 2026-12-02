# Comment audit PR scopes

Use one cleanup PR per coherent subsystem, with the completed default-engine audit as the size
and cohesion reference. A subsystem can span several Rust modules, related crates, and their
owned tests or examples. Group small utilities together. Audit in smaller working batches, then
assemble the subsystem's PR. Completion requires a reviewed disposition for every implementation
comment in the agreed scope; inventory and baseline membership do not establish semantic review.

## Shared setup

The setup PR owns the checker, initial baseline, CI job, comment policy, and `delete-comment`
skill. Keep source deletions, their ADRs, classifications, and issue drafts in the owning
subsystem's cleanup PR. After setup lands, cleanup PRs can branch independently and shrink their
own baseline entries. If the baseline changes while a PR is open, rerun `--prune` against the
merged baseline.

## Remaining subsystem PRs

There are 13 unaudited subsystem scopes left. Default engine, schema/column mapping, and catalog
integration have completed audits; their cleanup PRs can still be awaiting review or merge. These
are scope boundaries, not limits on the number of files or comments. Keep an existing coherent
subsystem together even when it takes several audit sessions; reconsider a boundary only when the
resulting change lacks reviewable cohesion.

Most kernel source paths below are relative to `kernel/src/`.

| PR scope | Primary coverage |
|---|---|
| Scans and change-data reads | `scan/`, `incremental_scan/`, `table_changes/`, `commit_range/`, `partition/` |
| Snapshots and history | `snapshot/`, `history_manager/`, `last_checkpoint_hint.rs` |
| Log discovery and replay | `log_segment/`, `log_segment_files/`, `log_reader/`, `log_path.rs`, `log_replay/`, `log_compaction/` |
| Transactions and committers | `transaction/`, `committer/`, `row_tracking.rs`, write/create-table integration tests |
| Actions and table configuration | `actions/`, `table_features/`, `table_properties/`, `table_configuration.rs` |
| Checkpoints and reconciliation | `checkpoint/`, `action_reconciliation/`, `crc/` |
| Engine interfaces and Arrow integration | `engine/`, `engine_data.rs` |
| Expressions and declarative plans | `expressions/`, `kernel_predicates/`, `transforms/`, `plans/`, `kernel/proto/` |
| Adaptive metadata | `content_tree/`, `amt_path_util.rs` |
| FFI and C examples | `ffi/`, `ffi-proc-macros/`, their examples and fixtures |
| Core infrastructure and utilities | Errors, cancellation, metrics, parallel helpers, paths/URIs, column tries, struct patches, crate-root/build glue, and `derive-macros/` |
| Shared tests and workload tooling | Shared kernel test helpers, cross-product fixtures, `test-utils/`, `acceptance/`, `workloads/`, `benchmarks/`, `feature-tests/`, `mem-test/`, `integration-tests/` |
| Repository automation and docs | `.github/`, `xtask/`, release scripts, root configuration, and documentation assets |

Feature-specific integration tests, benchmarks, and runnable examples belong to the subsystem
they exercise. Put shared test infrastructure and common example helpers in the shared-testing
scope. Record exact file ownership before auditing a subsystem so overlapping coverage cannot
hide omissions. This plan groups small Rust modules and related crates into the broader scopes
above; individual file, module, or crate boundaries do not automatically create another PR.

The default-engine audit is complete in [PR #4256](https://github.com/delta-io/delta-kernel-rs/pull/4256).
Its ledger records every original comment group's disposition and confirms zero remaining
implementation comments. Caller-facing documentation and the genuine local unsafe proof remain.

The schema/column-mapping audit is complete in
[PR #4258](https://github.com/delta-io/delta-kernel-rs/pull/4258), covering `schema/`,
`table_features/column_mapping.rs`, `clustering.rs`, and their dedicated integration tests. The
[catalog ledger](comment-audits/catalog.json) records the completed audit of all three catalog
crates, including their manifests and tests. Both scopes have zero implementation comments left;
their exact file ownership is pinned in their ledgers.

## Completion for each cleanup PR

- Record every file in scope, including owned tests, examples, and manifests.
- Classify every implementation comment after reading the relevant code and tests. Record why
  any private implementation Rustdoc is migrated and why protected comments are retained.
- Delete tautologies and stale comments, migrate decisions into focused ADRs, and retain exact
  local issue drafts for excuses. The user has requested that issues remain unpublished.
- Keep a ledger under `docs/comment-audits/<subsystem>.json` and shrink the baseline without adding
  allowances. Report partial coverage explicitly throughout the audit.
- Verify that source changes preserve behavior, then run the relevant tests and required checks
  before committing or pushing. Record coverage and retained exceptions before declaring the
  subsystem ready.

Implementation fixes identified during the audit belong in follow-up changes so the cleanup PR's
behavior-preserving scope remains reviewable.
