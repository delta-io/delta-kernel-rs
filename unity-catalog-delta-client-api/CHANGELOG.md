# Changelog

## 0.2.0 (2026-12-16)

Changes since 0.1.0.

### Breaking changes

- `Error::MaxUnpublishedCommitsExceeded` now carries `Option<u16>`. Construct `Some(limit)`
  for known limits and handle `None` as unknown, not zero. Publish pending commits before
  retrying a full unpublished-commit queue. ([#3987])
- The exhaustive public `Error` enum adds `ServiceUnavailable(String)`,
  `CommitVersionConflict { version: i64 }`, and `InvalidRequest(String)`. Update exhaustive
  matches; distinguish a confirmed rejected commit version from an unknown request outcome.
  ([#4450], [#4346])
- The minimum supported Rust version is now 1.95, and this crate uses edition 2024. Upgrade
  your toolchain before updating; consumers need not change their own edition. ([#3805], [#3793])

### Features and fixes

- Add `LoadTableClient: Send + Sync` for name-based table loading. Implement
  `load_table(&self, catalog: &str, schema: &str, table: &str)` with a `Send` future returning
  `Result<LoadTableResponse>`. Implementations own transient retries and return the actual table
  UUID; callers reopening a table must reject a replacement UUID. ([#4450])
- Add `UpdateTableRequest::try_extract_staged_commit()` to reject multiple `AddCommit` entries
  with `InvalidRequest`, including requests assembled through public fields. The constructor
  uses the same error classification; `staged_commit()` remains available. ([#4346])
- Under `test-utils`, the in-memory client implements `LoadTableClient`. Register names with
  `register_table_name(identifier, uuid)` after creating or inserting the table; registration
  requires an existing UUID. `TableIdentifier` also implements `Hash`. ([#4467])
- The in-memory client accepts retained identical filename/version replays and applies backfill;
  a competing proposal returns `CommitVersionConflict`. Other backends may reject identical
  replays with a typed conflict; this is not a transport-wide idempotency guarantee. ([#4346])

[#3987]: https://github.com/delta-io/delta-kernel-rs/pull/3987
[#4450]: https://github.com/delta-io/delta-kernel-rs/pull/4450
[#4346]: https://github.com/delta-io/delta-kernel-rs/pull/4346
[#4467]: https://github.com/delta-io/delta-kernel-rs/pull/4467
[#3805]: https://github.com/delta-io/delta-kernel-rs/pull/3805
[#3793]: https://github.com/delta-io/delta-kernel-rs/pull/3793
