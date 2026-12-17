# Changelog

## 0.3.0 (2026-12-16)

Changes since 0.2.0.

### Breaking changes

- Upgrade direct `delta_kernel` and matching default-engine dependencies to 0.32.0, and
  `unity-catalog-delta-client-api` to 0.2.0. Keep engines, snapshots, and commit types on the
  same Kernel minor version; types from Kernel 0.30 or 0.31 are not interchangeable.
- `UCCommitter<C>` now requires `C: UpdateTableClient + LoadTableClient`, even for callers
  that only commit. Use `Arc<UCDeltaTableClient>` from REST client 0.2.0 or implement the load
  trait on your custom client with a `Send` future. A client without history support may return
  API `Error::UnsupportedOperation` from loading: ordinary commits can still work, but winning
  history discovery is unsupported. Do not fabricate a UUID or empty successful history.
  ([#4467], [#4344])
- `log_tail_from_commits` and `snapshot_builder_from_load_table` now return
  `delta_kernel::Result<T>` instead of `KernelResult<T>`. Update consuming signatures and
  handle both top-level `Error::Kernel` and `Error::Delta` variants. Negative versions report
  `DELTA_VERSION_INVALID`. `build_uc_create_table_request` still returns `KernelResult`.
  ([#3862])
- For direct `Committer::commit` calls, replace the old `KernelResultIterator<'_, T>` alias
  with `Box<dyn KernelResultIterator<T> + '_>` in type annotations. ([#3662])
- The minimum supported Rust version is now 1.95, and this crate uses edition 2024. Upgrade
  your toolchain before updating; consumers need not change their own edition. ([#3805], [#3793])

### Features and fixes

- Implement `Committer::get_winning_commits` to discover published and catalog-ratified
  history. Validate table identity, latest version, paths, and contiguous coverage against one
  catalog response; avoid storage listing when its tail covers the range, otherwise bound
  listing by that response's latest version. Reject version-zero rebases onto another table.
  This discovers history; it does not automatically rebase or retry transactions. ([#4467])
- Add opt-in `declarative-plans` support and implement `commit_declarative`, sharing validation,
  staging, and confirmed-conflict handling with imperative commits. The hook takes `&dyn Engine`;
  its handlers and plan executor must share a storage backend, and repeated executor access must
  preserve retained relations. An engine without an executor fails before staging side effects.
  ([#3676], [#4445], [#4502])
- For versions 1 and above, return `CommitResponse::Conflict` only for a confirmed typed UC
  conflict matching the submitted version; unknown request outcomes remain errors rather than
  safe retry signals. Version-0 creates still return `Conflict { version: 0 }` when the published
  commit file already exists. ([#4346])
- Accept published as well as staged filenames in `log_tail_from_commits`, and validate each
  commit's declared version against its filename. ([#3681])

Commits, winning-history discovery, and declarative commits require a multi-threaded Tokio runtime.

[#4467]: https://github.com/delta-io/delta-kernel-rs/pull/4467
[#4344]: https://github.com/delta-io/delta-kernel-rs/pull/4344
[#3862]: https://github.com/delta-io/delta-kernel-rs/pull/3862
[#3662]: https://github.com/delta-io/delta-kernel-rs/pull/3662
[#3676]: https://github.com/delta-io/delta-kernel-rs/pull/3676
[#4445]: https://github.com/delta-io/delta-kernel-rs/pull/4445
[#4502]: https://github.com/delta-io/delta-kernel-rs/pull/4502
[#4346]: https://github.com/delta-io/delta-kernel-rs/pull/4346
[#3681]: https://github.com/delta-io/delta-kernel-rs/pull/3681
[#3805]: https://github.com/delta-io/delta-kernel-rs/pull/3805
[#3793]: https://github.com/delta-io/delta-kernel-rs/pull/3793

## [v0.2.0_delta-kernel-unity-catalog](https://github.com/delta-io/delta-kernel-rs/tree/v0.2.0_delta-kernel-unity-catalog/) (2026-10-16)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.1.0_delta-kernel-unity-catalog...v0.2.0_delta-kernel-unity-catalog)

### 🏗️ Breaking changes

1. Upgrade to Kernel 0.30.0 ([#3650])
    - Upgrade your direct `delta_kernel` dependency to 0.30.0 so engines, snapshots, and committers
    use the same Kernel types.
    - Replace `DeltaResult`, `DeltaResultIterator`, and `DeltaResultIteratorStatic` with
    `KernelResult`, `KernelResultIterator`, and `KernelResultIteratorStatic`. Replace old `Error`
    imports and variant matches with `KernelError` ([#3420]), ([#3477]), ([#3479]).
    - Public helper functions and `UCCommitter` still return `KernelError` through `KernelResult`.
    Adapt direct Kernel transaction and table-creation calls using the Kernel 0.30.0 migration notes.
2. Default to Arrow 60 and remove Arrow 58 support ([#3403])
    - Remove `arrow-58` feature selections and align shared Arrow types with Arrow 60.
    - To use Arrow 59, disable default features and select `arrow-59`. Configure your engine to use
    Arrow 59 as well.

[#3420]: https://github.com/delta-io/delta-kernel-rs/pull/3420
[#3477]: https://github.com/delta-io/delta-kernel-rs/pull/3477
[#3479]: https://github.com/delta-io/delta-kernel-rs/pull/3479
[#3650]: https://github.com/delta-io/delta-kernel-rs/pull/3650
[#3403]: https://github.com/delta-io/delta-kernel-rs/pull/3403
