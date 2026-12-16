### SNAPSHOT_ACTION_STATE

**Applies when:** A change processes non-file actions or reconstructs snapshot state.

**Question:** Does the newest commit win for each state key?

- Keep the latest Protocol and replace Metadata in full.
- Select the latest transaction per `appId` before applying documented retention. Expiration
  must never revive an older transaction.
- When retaining domains, use the latest metadata per domain and suppress removed domains.
  Readers may opt out. Writers must preserve even unknown domains.
- Take `commitInfo` only from the selected snapshot version.

**A finding must show:** Legal history, selected version, changed decision and incorrect state
or commit provenance.

**Do not flag:** Decreasing application transaction versions. The latest action wins even then.
Allow absent `commitInfo` unless a feature requires it. Check protocol transitions under
`TABLE_FEATURE_REQUIREMENTS`.

**Example input (illustrative):** Version 1 Metadata has `configuration = {"custom.key": "old"}`.
Version 2 replaces it with valid Metadata containing an empty configuration.

**Incorrect:** Merge the maps, retaining `custom.key`.

**Correct:** Use version 2's complete Metadata with no `custom.key`.

**Basis:** Delta protocol,
[Action Reconciliation](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#action-reconciliation),
[Change Metadata](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#change-metadata),
[Transaction Identifiers](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#transaction-identifiers),
and [Domain Metadata](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#domain-metadata);
Kernel's transaction retention contract in `kernel/src/snapshot/reader.rs`.
