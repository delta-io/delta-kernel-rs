# Atomic commit-range history

The snapshot-compaction campaign does not certify raw `CommitRange` observations. This campaign
checks original atomic log entries separately against the pinned
[Delta Log Entries](../protocol/PROTOCOL.md#delta-log-entries),
[Add File and Remove File](../protocol/PROTOCOL.md#add-file-and-remove-file), and
[In-Commit Timestamps](../protocol/PROTOCOL.md#in-commit-timestamps) rules.

A compacted range certifies its reconciled state. It does not generally preserve the version of
an intermediate action, an earlier action overwritten later, `dataChange` flags for each atomic
version, or each version's `commitInfo`. Such a certificate cannot justify a raw history feed.

## Specification and proof

[History.lean](../DeltaProtocol/History.lean) defines faithful atomic-history observations:
each source entry has the same version and provenance and the same action multiset in the
observed entry. Actions may be reordered within a version. Empty projected entries retain
their versions. No snapshot handles, caches, builders, or iteration options appear in this core.

`HistoryResult.replayFrom_eq` uses induction over the observed entries and the existing
within-commit permutation theorem. A faithful history preserves replay from any prior state,
including structural rejection. Adjacent faithful histories compose; version identity and
cardinality are preserved. Prefix and suffix laws preserve history at arbitrary batch/resume
boundaries. The separate [finite checker](../Conformance/History.lean) is proved
equivalent to this relation and supplies the premise to the replay theorem.

The JSON adapter checks each actual observed history against the requested projection of the
independent source commits. It retains atomic file-action flags and provenance. Python checks
caller-selected endpoints, iteration order, and timestamp sources. Unlike the snapshot range
certificate, this checker never discards `dataChange`.

## Bounded Rust observations

The [driver](../commit_range_space.py) checks every inclusive interval of a seven-version history,
plus latest-ended requests. Histories include transient Adds/Removes, same-path metadata refresh,
DV replacement, domain removal/restoration, decreasing transaction versions, metadata changes,
and a version with provenance but no state actions. It crosses:

- Path-based and snapshot-based builders, ascending and descending iteration, and optional
  protocol/metadata seeds at the correct range anchor.
- All modeled action kinds together, file actions alone, and commit provenance alone.
- Full-prefix, overlapping, and nested compacted files.
- JSON, V1/V2 checkpoints, full/partial CRC roots, and checkpoint-safe prefix cleanup.
- Filesystem timestamps, enabled in-commit timestamps, and an enablement boundary. Controlled
  file modification times differ from ICT values to detect choosing the wrong timestamp source.
- Engine batch sizes 1 and 1,024. Uncompacted controls use the same histories and storage roots.

Snapshots supply a client's range handles; their available log segment can be narrower than the
retained filesystem history. A snapshot-based builder can refuse a range at/before its checkpoint
while a path-based builder reads those canonical JSON files. This API restriction is explicitly
expected by the existing `test_build_snapshot_based_reports_start_trimmed_by_checkpoint` test.
The harness records such typed refusals separately; it does not add that client policy to Lean.
A refusal for an available path-based range or a covered post-checkpoint tail remains a failure.
Every successful result must pass the exact atomic-history checker.

JSON read evidence is drained after handle/seed construction, so range-iteration requests are
separate from snapshot setup. Canonical history may be read even when compacted files are present;
that is required whenever the aggregate lacks the requested historical information.

## Results

Kernel revision: `1748070c0c84ac203661964f7579317b9c0e8e90`. Protocol revision:
`283a5c547ad1b8f34edb077bf1df5a4fea9ab945`. The
[machine-readable results](commit-ranges-results.json) preserve bounds and counters.

| Observation | Count |
| --- | ---: |
| Matched storage inventories | 84 |
| Requested ranges | 29,232 |
| Uncompacted-control range queries | 14,616 |
| Successful histories accepted by Lean | 22,248 |
| Individual atomic-entry observations | 62,496 |
| ICT timestamp checks | 34,608 |
| Snapshot-handle boundary refusals with canonical JSON retained | 3,144 |
| History-unavailable refusals after cleanup | 3,840 |
| New correctness failures | 0 |

All successful ranges preserve requested version boundaries, selected action payloads, atomic
flags, and provenance. Their iterations request canonical commits rather than compacted inputs.
The snapshot-based workflow uses an anchor seed; the path-based workflow validates from commit
headers. Refusals are counted separately from certified histories. The checkpoint-handle limit
also appears in uncompacted controls and is not a compaction-specific correctness defect.

The Lean build and transitive axiom audit, 149 Python tests, four Rust observer tests,
workspace/example Clippy, formatting, and workspace documentation with warnings denied pass.
The existing V2 distributed-compaction observer regression also passes.

No issue was created. CDF and incremental-scan row correctness are not covered by these counts.

## Scope

This is a raw-history campaign for the modeled Add, Remove, Protocol, Metadata, transaction,
domain, and commit-provenance fields. It does not materialize CDF rows, test incremental-scan
row semantics, or exercise catalog-managed staged commit tails. Those need separate observation
contracts. Physical JSON decoding, client rejection boundaries, and the fixture-to-protocol
interpretation remain explicit trust boundaries. Passing tests is bounded conformance evidence,
not a universal verification of Rust.

```sh
cargo build --locked -p test_utils --example protocol-observer \
  --features declarative-plans,delta_kernel/vendored-protoc,delta_kernel/check-constraints-in-dev
python3 formal/commit_range_space.py
```
