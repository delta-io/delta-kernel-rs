# Supported log compaction reads and writes

The branch was rebased onto `upstream/main` at
`1748070c0c84ac203661964f7579317b9c0e8e90`. This revision enables compaction reads (#3869) and
provides `Snapshot::compact_log` behind `declarative-plans` (#3814). The older
`log_compaction_writer` remains disabled. No production gates were changed for this campaign.

Expected behavior comes from the pinned [Log Compaction Files](../protocol/PROTOCOL.md#log-compaction-files),
[Action Reconciliation](../protocol/PROTOCOL.md#action-reconciliation), and
[Metadata Cleanup](../protocol/PROTOCOL.md#metadata-cleanup) sections of `PROTOCOL.md` at
`283a5c547ad1b8f34edb077bf1df5a4fea9ab945`. Rust APIs select observations and supported requests;
they do not define the Lean state machine.

## What is exercised

The [range campaign](../compaction_space.py) supplies six-version histories with adjacent,
overlapping, nested, partial-prefix, and full-prefix compacted ranges. It crosses JSON, V1
checkpoint, V2 sidecar checkpoint, partial CRC, and full CRC roots; metadata changes, decreasing
transaction IDs, domain removal/restoration, same-path Add refreshes, DV replacements, optional
Remove metadata, and normal/null/empty/unusual partition strings. Loads include every eligible
cold target and cached bases advancing to the final version with CRC replay enabled/disabled.
Another sweep tests every one-range and two-range interval choice. The distributed variant
reverses and splits V2 sidecars and performs checkpoint-safe log cleanup.

A focused writer/read sweep adds physical column mapping in `name` and `id` modes, logical
partition-column renames, two partition columns (long/boolean), compound predicates, and parsed
V1/V2 checkpoint partition fields. It compares both sequential and distributed scan results.

Writer requests call the supported `compact_log`, decode its actual persisted JSON, and validate
the resulting range independently. Ranges stay after the discovered checkpoint, as required by
that API. Existing compacted ranges can be reused by later requests. The adapter checks that
canonical commits, existing compactions, and other preexisting log artifacts retain their bytes.
Separate API probes test repeated destinations, invalid interval bounds, and checkpoint-crossing
requests. These API restrictions are not added to the protocol model.

The [real-row campaign](../compacted_write_space.py) writes nullable-long Parquet rows through
public transactions. It reloads compacted history before subsequent append, replacement, removal,
rearrangement (`dataChange=false`), and empty writes. It checks requested row multisets, emitted
actions, physical statistics, transaction/domain state, immutable log/data bytes, CRC output,
and V1/V2 checkpoint output. Each step compares post-commit, cold, latest, previous-base, and
original-base snapshots; final historical reads cover every committed version. Compaction
consumption at each scheduled write base is a required campaign coverage check.

`jsonReads` records handler read requests and JSON scan inputs in executed reference plans.
It does not count directory listing, and it is not a physical byte counter. The synchronous
reference executor runs Kernel-produced compaction plans; other connector executors are outside
this result.

## What Lean proves and checks

The strict `CompactedRange.validForHistory` and its arbitrary-prefix replacement theorem remain
unchanged. Independently generated fixtures use that checker.

Persisted writer outputs also have a projected certificate: `dataChange` describes combined
effects within an atomic version, rather than the table state of an aggregated interval. The
JSON adapter therefore discards only that field when checking range-state conformance. Every
other decoded payload field, every key, and every suppressing file/domain record must agree;
duplicate keys and retained `commitInfo` are rejected. This does not assert preservation of
change-data history or exact original flags.

`CompactedRange.projected_preserves_reconcile` reuses the latest-reference reconciliation proof
to show that an accepted projection preserves reconciliation from **every prior action map**.
The existing snapshot certificates separately check actual observed snapshots, and the real-row
campaign composes those with physical file observations and writer-legality checks. The decoder,
Rust, executor, and storage are not universally verified by these bounded runs.

## Measured coverage

All runs use engine batch sizes 1 and 1,024 unless the row describes fixed minimal probes.
Numbers below count schedules and queries, including repeated histories under different roots.

| Campaign | Schedules/programs | Snapshot loads/comparisons | Result |
| --- | ---: | ---: | --- |
| Independently supplied ranges | 720 | 10,944 loads | No state differences; 240 schedules reproduce raw-control pruning failure. |
| Every one/two-range interval choice | 240 | 3,840 loads | Pass. |
| Supported minor writer | 576 | 8,928 loads | 1,176 accepted outputs, 192 plans reusing compactions; 192 raw-control pruning failures. |
| Expired Remove / removed-domain probes | 16 | 32 loads | All 16 outputs accepted; both cold/cached reads preserve suppression. |
| API rejection boundaries | 4 | 4 loads | Four outputs accepted, six expected rejections; preexisting bytes unchanged. |
| Distributed reads after checkpoint cleanup | 720 | 10,944 loads | No state differences; 240 raw-control pruning failures. |
| Mapped/parsed partition writer and reads | 168 | 1,680 loads | All 168 outputs and sequential/distributed checks pass. |
| Ordinary transactions over compacted history | 288 programs | 11,616 state/row comparisons | All snapshots/rows certified; 176 histories fail the known checkpoint artifact rule. |

The inventory campaigns total **36,372 loads**, of which **17,802 request compacted files**,
plus 7,206 uncompacted-control loads. Distributed reads execute 24,456 worker groups. Including
the ordinary transaction histories, **2,324 persisted compactions** pass the range certificate
and **480 writer plans** actually read existing compacted inputs. Snapshot discovery reads are
drained before counting writer-plan reuse.

The real-row campaign performs 1,728 successful writes, and requires compacted-file read
evidence at 672 transaction bases. All 288 histories pass state/row and selected writer-legality
checks. Artifact validation additionally passes for 112 complete histories; the remaining 176
have the known Remove-statistics discrepancy (88 V1 and 88 V2). These are not passing artifact
conformance cases. The campaign exits nonzero for these known failures, as do pruning campaigns
containing the known raw-control failure.

The Lean build and transitive axiom audit, 144 Python tests, four observer tests, pinned protocol/
catalog/inventory checks, Rust formatting, workspace Clippy and workspace documentation pass.

## Findings

The targeted supported-writer probes preserve expired file Removes and removed-domain records.
The two resurrection defects from the [older disabled writer experiment](log-compaction.md)
do not reproduce on this API.

The empty-string partition `IS NULL` pruning defect still reproduces in uncompacted controls;
it is not compaction-specific. It is related to the symptom in
[#2793](https://github.com/delta-io/delta-kernel-rs/issues/2793); the preserved JSON-only
[reproducer](empty-partition-is-null.json) does not require a checkpoint.

Real-row histories with checkpoint production also exercise the previously reported non-null
Remove-statistics discrepancy, [#3936](https://github.com/delta-io/delta-kernel-rs/issues/3936).
It also reproduces in V2 sidecars: the [public-write request](compacted-writes-v2-remove-statistics.json)
fails the unchanged checkpoint validator both with and without its compactions, after passing all
snapshot and physical-row comparisons. This extends the known discrepancy's observed formats.
Snapshot/row correctness and physical artifact conformance are reported separately.
No issue or comment was published during this campaign.

## Reproduce

```sh
cargo build --locked -p test_utils --example protocol-observer \
  --features declarative-plans,delta_kernel/vendored-protoc,delta_kernel/check-constraints-in-dev
python3 formal/compaction_space.py --kernel-binary target/debug/examples/protocol-observer
python3 formal/compaction_space.py --kernel-binary target/debug/examples/protocol-observer \
  --interval-sweep
python3 formal/compaction_space.py --kernel-binary target/debug/examples/protocol-observer --writer
python3 formal/compaction_space.py --kernel-binary target/debug/examples/protocol-observer --probes-only
python3 formal/compaction_space.py --kernel-binary target/debug/examples/protocol-observer \
  --rejections-only
python3 formal/compaction_space.py --kernel-binary target/debug/examples/protocol-observer \
  --parallel --cleanup
python3 formal/compaction_space.py --kernel-binary target/debug/examples/protocol-observer \
  --partition-sweep --writer --parallel
python3 formal/compacted_write_space.py
```

Campaign summaries and limits are recorded in `log-compaction-upstream-results.json`. Full
requests, observed failures, and per-run summaries remain under `formal/.harness-failures/`.
