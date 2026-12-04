### rule_05: snapshot state follows each action's contract

**Applies when:** Reviewing non-file action handling or reconstructing snapshot state.

**Question:** Does the snapshot retain only the newest Metadata and Protocol actions by commit
version, the most recent transaction action per `appId`, and, when retained, the newest domain
metadata per domain with removed domains suppressed? A Metadata action replaces the whole prior
action. Apply documented transaction retention after selecting the newest action; expiration must
not restore an older transaction. Any `commitInfo` used for the snapshot must come from the selected
snapshot version.

**A finding must show:** A legal action history, the selected version, the changed reconciliation
or action-handling decision, and the incorrect metadata, protocol, transaction, domain, or
commit-provenance result.

**Do not flag:** An application transaction version decreasing in a later commit; choose the
most recent action, not the largest application version. Readers may opt out of domain metadata;
writers must preserve all domains, including domains they do not understand. Optional `commitInfo`
may be absent unless an applicable feature requires it. Protocol and feature-transition validation
still follows rule_03.

**Example input (illustrative):** Version 1 has Metadata with
`configuration = {"custom.key": "old"}`. Version 2 replaces it with otherwise valid Metadata whose
`configuration` is empty.

**Incorrect:** Merge the configuration maps and retain `custom.key` in the version-2 snapshot.

**Correct:** Use version 2's complete Metadata action, including its empty configuration. The
snapshot contains no `custom.key` entry.

**Basis:** Delta protocol,
[Action Reconciliation](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#action-reconciliation),
[Change Metadata](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#change-metadata),
[Transaction Identifiers](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#transaction-identifiers),
and [Domain Metadata](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#domain-metadata);
Kernel's transaction retention contract in `kernel/src/snapshot/reader.rs`.
