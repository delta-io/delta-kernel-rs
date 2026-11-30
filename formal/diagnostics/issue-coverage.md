# GitHub coverage of reproduced findings

Checked on 2026-11-08 in `delta-io/delta-kernel-rs`, including open and closed issues. Statuses
below describe the issue at that time. An exact match means the reproduced scenario falls within
the issue's stated scope; it does not mean every scenario in that issue was tested.

| Finding | Existing issue | Coverage |
| --- | --- | --- |
| Newly supplied staged tail omits retained ratified commits, causing `MissingVersion(4)` | [#3851](https://github.com/delta-io/delta-kernel-rs/issues/3851), open | Exact match for the shortened-tail example. The unpublished-downgrade variant remains untested. |
| Equal-version reuse loses supplied publication evidence; checkpointing rejects published version 1 | [#3845](https://github.com/delta-io/delta-kernel-rs/issues/3845), open | Exact match for example 1. Cold construction passes. |
| Cached latest flag remains true under a newer catalog bound | [#3833](https://github.com/delta-io/delta-kernel-rs/issues/3833), open | Exact match for freshness demotion. Promotion is not reproduced under this revision's required catalog inputs. |
| Missing leading replay commit is detected during observation rather than construction | [#3834](https://github.com/delta-io/delta-kernel-rs/issues/3834), open | Exact match for the published-history example. Storage is invalid; this is an error-timing finding. |
| Cold load fails when `_last_checkpoint` names a missing checkpoint despite complete JSON history | [#2579](https://github.com/delta-io/delta-kernel-rs/issues/2579), open | Exact match. [#582](https://github.com/delta-io/delta-kernel-rs/issues/582), closed, is the earlier related request. |
| Requesting `Version::MAX` panics in the backward checkpoint scan | [#3835](https://github.com/delta-io/delta-kernel-rs/issues/3835), open | Exact match; the harness adds a runtime reproduction to the issue's static finding. |
| Recommitting an existing Add overcounts CRC totals and can persist an incorrect checksum | [#3858](https://github.com/delta-io/delta-kernel-rs/issues/3858), open | Filed after independent public-API Rust reproduction with a real Parquet file. Loading, checksum writing, fresh consumption, and the four random-history failures are grouped as one finding. |
| CRC-assisted loading rejects arbitrary JSON in `commitInfo.operation` | No exact issue found | [Local protocol-invariant finding](protocol-invariants.md), independently reproduced in public-API Rust on an empty table. No new issue filed, as requested. |
| A pinned cached handle reads deleted JSON after a valid checkpoint cleanup; cold/refresh paths pass | No exact issue found | Unresolved snapshot-lifetime/API contract question. Keep separate from confirmed protocol defects. |
| V1 checkpoint Parquet preserves non-null Remove statistics after public append/delete writes | [#3936](https://github.com/delta-io/delta-kernel-rs/issues/3936), open | Filed on 2026-11-12 after a standalone public-API Rust reproduction at batch sizes 1 and 1024. [Reduced public-write trace](public-writes.md#v1-checkpoints-preserve-remove-statistics). Row/state controls pass. |

The [issue reproductions](github-issues.md), [CRC report](state-space.md), and
[cached-handle diagnostic](README.md#a-cached-same-version-handle-after-cleanup) contain the
concrete schedules and their observation boundaries. Issue #3858 includes the complete standalone
[Rust reproducer](../../test-utils/examples/crc-refresh-overcount.rs), observed output, and pinned
protocol citations. No comments were added to existing issues.
Issue #3936 includes the complete standalone
[checkpoint Rust reproducer](../../test-utils/examples/checkpoint-remove-statistics.rs), actual
output, and pinned checkpoint-writer requirement. Its reproduced scope is V1 non-null Remove
statistics; it does not claim incorrect scan results, tags retention, or V2 behavior.

## Related CRC issues are distinct

The new CRC finding starts with protocol-consistent history and produces incorrect positive
aggregates: one 101-byte logical file becomes two files / 202 bytes. The emitted CRC is incorrect
even when checksum writing starts from plain JSON history without a prior CRC.
The standalone Rust reproduction uses a real 482-byte Parquet file with ten rows and observes
two files / 964 bytes through both full-history checksum writing and incremental advancement.
Both paths reproduce at batch sizes 1, 2, and 1024. Fresh loads consume the emitted incorrect CRC.

- [#3361](https://github.com/delta-io/delta-kernel-rs/issues/3361), open, tracks advancing,
  producing, and consuming the optional `allFiles` field. It does not describe incorrect required
  `numFiles` or `tableSizeBytes` totals.
- [#3714](https://github.com/delta-io/delta-kernel-rs/issues/3714), open, tracks metadata-only
  custom transactions without file actions making statistics indeterminate. Our case includes
  an Add and successfully writes incorrect totals.
- [#3707](https://github.com/delta-io/delta-kernel-rs/issues/3707) and
  [#3708](https://github.com/delta-io/delta-kernel-rs/issues/3708), closed, concern metadata-only
  commits blocking CRC writes. They are related to operation classification, but are not reports
  of this overcount.
- [#3672](https://github.com/delta-io/delta-kernel-rs/issues/3672), open, extends checkpoint-time
  validation to fields beyond file count and bytes, which its body says are already checked.
  It does not track correcting the replay/counting behavior or incorrect checksum writes.
- [#3309](https://github.com/delta-io/delta-kernel-rs/issues/3309), closed, concerns consistency
  validation of CRC inputs, including optional lists and histograms. Our reduced fixture supplies
  a correct initial CRC, or none; the defect is in deriving the next checksum.
- [#1781](https://github.com/delta-io/delta-kernel-rs/issues/1781), open, is the general CRC support
  tracker. Its broad scope is related, without an explicit entry for this failure.

## Cached cleanup remains a separate question

[#3834](https://github.com/delta-io/delta-kernel-rs/issues/3834) explicitly excludes exact cached
reuse paths that perform no discovery, and its example has no covering checkpoint. The cleanup
diagnostic retains a valid covering checkpoint and its anchor JSON.
[#1000](https://github.com/delta-io/delta-kernel-rs/issues/1000), open, concerns blocking time
travel beyond retention; our target remains reconstructible and cold loading succeeds.
[#2218](https://github.com/delta-io/delta-kernel-rs/issues/2218), closed, concerns unnecessarily
rebuilding when adopting a checkpoint, rather than retaining obsolete references during pinned
reuse. None is an exact match for the observed handle behavior. A documented lifetime contract
may resolve its classification without requiring a protocol change.

## Search scope

The audit read the six matching issues and related issue bodies/comments. Broader searches across
all issue states used `CRC` (67 matches), `checksum` (14), `snapshot cleanup` (10),
`snapshot retention` (6), `snapshot pinned` (3), `checkpoint deleted` (5), and `snapshot cached`
(12). Those sets overlap. Relevant historical validation and checkpoint-reuse issues were also
reviewed. "No exact issue found" is a search result, not proof that no differently worded or
cross-repository report exists.
