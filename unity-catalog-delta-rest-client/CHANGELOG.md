# Changelog

## 0.2.0 (2026-12-16)

Changes since 0.1.0.

### Breaking changes

- Remove `UCUpdateTableRestClient`. Replace it with `UCDeltaTableClient`, using `new(config)`
  or `with_http_client(http_client, config)`, and import `UpdateTableClient` to call
  `update_table`. The consolidated client supports both table loading and updates. ([#4344])
- Move `UCDeltaTableClient::load_table` from an inherent method to `LoadTableClient`. Import
  the trait, borrow owned strings, and call `client.load_table(&catalog, &schema, &table)`.
  Explicit trait calls use `<UCDeltaTableClient as LoadTableClient>::load_table(...)`. ([#4450])
- Table loading now returns `unity_catalog_delta_client_api::Result<LoadTableResponse>`.
  Match API errors directly instead of REST `Error::Api` or transport variants. A wrapper
  retaining a REST `Result` can use `map_err(Error::from)`, but cannot recover the old typed
  transport errors. Constructors and other inherent endpoint methods retain REST errors.
  Upgrade direct `unity-catalog-delta-client-api` dependencies to 0.2.0 as well. ([#4450])
- The minimum supported Rust version is now 1.95, and this crate uses edition 2024. Upgrade
  your toolchain before updating; consumers need not change their own edition. ([#3805], [#3793])

### Features and fixes

- Preserve an update HTTP 429 with a typed `ResourceExhaustedException` body as
  `MaxUnpublishedCommitsExceeded(None)`. Publish pending commits before retrying; ordinary
  throttling is not classified as a full unpublished-commit queue. ([#3987])
- Classify update HTTP 409 as `CommitVersionConflict` only with a validated
  `CommitVersionConflictException` body and a submitted staged commit; report that submitted
  version. Other conflicts and malformed or duplicate-key bodies remain generic errors.
  Reject multiple `AddCommit` entries with `InvalidRequest` before sending HTTP. ([#4346])
- Map HTTP 503 to API `ServiceUnavailable` when converting REST failures to API errors.
  Table loading retains configured retries; update POST remains single-attempt. These changes
  do not add automatic commit retries or guarantee idempotent replay. ([#4450])

[#4344]: https://github.com/delta-io/delta-kernel-rs/pull/4344
[#4450]: https://github.com/delta-io/delta-kernel-rs/pull/4450
[#3987]: https://github.com/delta-io/delta-kernel-rs/pull/3987
[#4346]: https://github.com/delta-io/delta-kernel-rs/pull/4346
[#3805]: https://github.com/delta-io/delta-kernel-rs/pull/3805
[#3793]: https://github.com/delta-io/delta-kernel-rs/pull/3793
