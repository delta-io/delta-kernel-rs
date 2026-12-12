# Protocol invariants across incremental replay

[`invariant_cases.py`](../invariant_cases.py) derives cases from the pinned protocol. The existing
Lean state machine supplies the expected observations. Neither core Lean behavior nor production
Rust code was changed for this campaign.

| Protocol requirement | Tested transformation |
| --- | --- |
| [Action Reconciliation](../protocol/PROTOCOL.md#action-reconciliation) | Reach the same version through a cold load, every earlier cached base, or chains of incremental updates. Compare files, tombstones, protocol, metadata, transactions, domains, and totals. |
| [Transaction Identifiers](../protocol/PROTOCOL.md#transaction-identifiers) | Decrease application versions, including a negative value. The latest committed value wins. |
| [Domain Metadata](../protocol/PROTOCOL.md#domain-metadata) | Remove a domain, restore it later, and independently remove another domain. Removed domains suppress earlier values. |
| [Checkpoints](../protocol/PROTOCOL.md#checkpoints-1) and [Version Checksums](../protocol/PROTOCOL.md#version-checksum-file-schema) | Add independent V1/V2 checkpoints and partial/full CRCs before or after a base is cached. Their representations must preserve the same logical state. |
| [Metadata Cleanup](../protocol/PROTOCOL.md#metadata-cleanup) | Delete older JSON while retaining the covering checkpoint, its anchor JSON, and the contiguous tail. Retained CRC fixture anchors also remain for independent validation. |
| [Commit Provenance Information](../protocol/PROTOCOL.md#commit-provenance-information) | Vary arbitrary JSON provenance without changing its file/metadata actions. These tables enable neither in-commit timestamps nor catalog management. |

The driver tests also compare the Lean observations across transformed cases, validate every
artifact fixture, and assert concrete latest-wins outcomes. There is no second Python
reconciliation algorithm.

## Local finding: provenance can prevent CRC-assisted loading

A protocol-permitted provenance value prevents snapshot construction with the default engine
when incremental CRC replay is enabled:

```text
v0: create an empty table; write and verify its CRC using the public API
v1: {"commitInfo":{"operation":{"name":"custom"}}}
```

The table remains empty. Both cold and incremental ordinary loading succeed at version 1.
CRC-assisted loading rejects with:

```text
Json error: whilst decoding field 'commitInfo': whilst decoding field 'operation':
expected string got {"name": "custom"}
```

Commit Provenance Information permits arbitrary valid JSON. This table enables no feature that
adds constraints on that provenance. The expected result follows from that rule and unchanged
table actions; no particular Delta error condition is assigned to the observed rejection.

The [public-API Rust example](../../test-utils/examples/crc-provenance-replay.rs) reproduces this
on an empty legacy reader-1/writer-2 table. It writes the initial CRC through Kernel rather than
supplying a synthetic checksum. Object and array operation values both reproduce. The independent
[timeline fixture](crc-provenance-replay.json) reproduces cold and cached CRC-assisted rejection
at batch sizes 1, 2, and 1024, with ordinary replay controls passing.

```sh
cargo run --locked -p test_utils --example crc-provenance-replay -- object
cargo run --locked -p test_utils --example crc-provenance-replay -- array
```

Both commands currently exit 1 at the CRC-assisted build. This is a narrow provenance-shape
acceptance failure. Conventional writers usually emit a string operation name. No issue has been
filed for this finding, as requested.

Both modes of the public Rust example were rechecked on 2026-11-09 against
`90400e1d283977758f7015826d799677861b7c61`. Object and array operation values still fail only
with CRC-assisted loading. This minimal recheck does not rerun the full campaign below.

## Bounds and results

The replay-partition family crosses JSON/V1/V2 roots, cleanup, early/delayed CRC arrival, five
optional-field masks, and presence/absence of optional Remove size metadata over six versions.
The provenance family crosses ten provenance shapes, JSON/V1/V2 roots, and file versus metadata
changes. Every query is compared, including queries after a failure.

Tested on 2026-11-08 against Rust base `d03a0d7b97023fec4b0beb5ca2321e4645c1b734`, with engine
batch sizes 1 and 1024:

| Family | Schedules | Queries | Result |
| --- | ---: | ---: | --- |
| Replay partitioning and optional artifacts | 100 | 18,600 | All match. |
| Provenance invariance | 60 | 1,320 | 1,128 match; 192 acceptance failures from the JSON-shape finding. |
| Combined | 160 | 19,920 | 19,728 match; no invalid fixtures. |

Successful comparisons recorded 7,948 at-version CRC uses, including 5,108 CRC advances, and
11,792 checkpoint selections. Counts overlap and describe executed paths, not distinct bugs.
The provenance failures include object/array `operation` values and nonnumeric/object
`inCommitTimestamp` values when the timestamp feature is disabled. They are grouped as one
provenance-shape finding. The separate minimal fixture also reproduces at batch size 2.

Run after building the usual workers:

```sh
python3 formal/state_space.py --families invariants --batch-sizes 1 1024 \
  --failures formal/.harness-failures/protocol-invariants
```

The failure corpus and machine-readable summary are saved in the requested output directory.
An initial campaign omitted retained CRC source JSON from cleanup fixtures and is excluded;
the corrected fixtures pass independent Lean validation before comparison.

These cases cover snapshot metadata and logical file identities. They do not establish complete
Delta conformance, retention expiry, row-level/DV-content correctness, concurrent publication,
or storage-failure handling.
