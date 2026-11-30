# Longer histories and artifact-arrival interactions

This campaign varies action histories as well as replay schedules. The normative sources are the
pinned [PROTOCOL.md](../protocol/PROTOCOL.md): Add File and Remove File, Transaction Identifiers,
Domain Metadata, Action Reconciliation, Version Checksum File Schema, Checkpoints, V2 Checkpoint
Table Feature, and Metadata Cleanup. No Kernel source defines expected behavior.

No new distinct Kernel bug was confirmed. The corrected runs reproduce the existing CRC
refresh overcount and the separate cached-handle cleanup contract question.

## Search and proof boundary

[interaction_space.py](../interaction_space.py) samples enabled words over two immutable physical
paths. Each path can be absent, live without a DV, or live with one of two DV identities. Actions
refresh metadata, remove, restore, replace a DV atomically, replace both paths' DVs, or change
table metadata. Commits also interleave decreasing transaction versions for two applications and
domain removal/restoration. Action ordering, optional refresh statistics, Remove extended
metadata, partitioning, and four provenance operation strings vary.

Every history receives four schedules. Across the campaign they vary V1 classic, V2 JSON with sidecars,
V2 Parquet with sidecars, and V2 Parquet with inline file actions; CRC-first/checkpoint-first
arrival; all eight masks of optional CRC collections; retained/pruned prefixes; stale retained
classic hints; and replay budgets 0, 1, 2, and unlimited. These are sampled combinations, not
the full Cartesian product. Cleanup preserves its checkpoint, anchor JSON and contiguous tail.

Queries retain actual Rust snapshot objects from before maintenance, branch from original and
checkpoint-backed bases, advance across several commits, revisit the same version after cleanup,
and observe delayed at-version CRC arrival without new commits. Required dependency snapshots
use disabled-replay controls. A failing accelerated query does not prevent later queries.

Candidate checkpoint/CRC records are generator bookkeeping, independently validated by Lean
against the authoritative commits. Every matching successful snapshot must additionally pass
the finite checker proved equivalent to `SnapshotOutput.Correct`. The core latest-reference,
representation-uniqueness, reconstruction, and equal-totals theorems remain unchanged. The
generator does not supply the certificate checker's expected snapshot.

## Recorded runs

Recorded on 2026-11-12 at Kernel revision `074aebc7599eb98bd326c2c265e48984912701ad`, with the
uncommitted specification and observer on this branch. Earlier trials are excluded.

| Bounds | Distinct histories | Schedules | Load queries | Certified snapshots | CRC overcount symptoms | Cached-cleanup symptoms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| [Five transitions, seed 0](interactions-depth5-results.json) | 128 | 512 | 17,408 | 16,800 | 96 | 512 |
| [Six transitions, seed 17](interactions-depth6-results.json) | 128 | 512 | 17,408 | 16,772 | 124 | 512 |
| Total | 256 | 1,024 | 34,816 | 33,572 | 220 | 1,024 |

Each schedule runs at batch sizes 1 and 1024. The enabled alphabet has 59,758 five-transition
words and 508,594 six-transition words; the campaign samples 128 of each, including six fixed
boundary motifs. It does not exhaust either word space or all base/target pairs.
Per-run summaries record distinct inventory counts separately; those counts overlap between runs.

Successful comparisons selected a checkpoint 31,524 times and resolved a CRC 13,348 times,
including 3,108 advancements beyond a stored CRC version. These counters overlap. All 33,572
matching snapshots passed the proved checker; failed queries are excluded from certificate counts.
The 1,244 differences form four transport/route symptom groups in two recorded families, with
zero untriaged groups and no invalid generated fixtures or worker errors.

An audit of every journal entry found positive CRC deltas of one to three files. The extra
101/102-byte file multiplicities fit earlier refreshes of the corresponding immutable paths in
each requested history prefix. All 220 CRC discrepancies used `WRITE` or `OPTIMIZE`; none used
`ANALYZE STATS` or `OTHER`. This supports grouping them with the existing refresh defect, without
proving identical internal causes. The JSON reports retain the signed-delta and operation counts.

## Finding classification

The search retains failures. A journal records **every** mismatch, including its requested
target/base, actual outcome, expected observation, action word, schedule, batch size and signed
CRC metric deltas. Summaries group symptoms and preserve a representative complete request.
Classification does not change comparisons or the failing exit status.

- CRC overcounts have the existing [refresh-overcount symptom](state-space.md), tracked by
  [#3858](https://github.com/delta-io/delta-kernel-rs/issues/3858). The assertion compares public
  file statistics with reconciled live-file totals; snapshot construction itself succeeds.
- Missing old checkpoint/sidecar reads on explicit same-version handles after cleanup match the
  [cached-handle lifetime question](README.md#a-cached-same-version-handle-after-cleanup).
  The covering new checkpoint and its anchor remain, and cold controls succeed. This remains
  separate from a confirmed protocol defect.
- Other failures remain untriaged, including CRC undercounts, wrong returned state, and different
  same-version failures. Matching an error string is not proof of a common root cause.

## Fixture corrections and limits

Protocol review found defects in the initial generator: one motif requested an unchanged DV as
a replacement, some DV refreshes omitted mandatory `numRecords`, domain removals lost their
pre-image, and multipart checkpoints used arbitrary splits while declaring `v2Checkpoint`.
The corrected campaign preserves DV statistics and domain pre-images, uses a legal motif, and
replaces multipart checkpoints with V2 inline checkpoints. Classic hints describe their actual
row count and are advanced before deleting the checkpoint they reference. Earlier trial runs
are excluded from the recorded results.

The multipart findings expose fixture-validation limits, not Kernel defects. The protocol
requires Spark-style hash partitioning and forbids multipart checkpoints with `v2Checkpoint`.
Existing decoded-content proofs explicitly leave physical multipart hashing outside their
assumptions. A future faithful materializer is required before claiming valid multipart producer
coverage; the new campaign excludes that representation instead of adding another implementation
to the Lean core.

This is log-metadata conformance coverage. It does not write physical data/DV bytes, exercise
concurrent publication, validate every feature combination, or establish full writer legality.
Each query reports its first discrepancy; a CRC metric assertion prevents snapshot certification
for that query. Later queries and disabled-replay/cold controls still run. Passing cases establish
the modeled decoded-output contract under the existing translation assumptions, not universal
Rust conformance. See [CONFORMANCE.md](../CONFORMANCE.md).

## Reproduction

After building the Lean executable and Rust observer, run from the repository root:

```sh
python3 formal/interaction_space.py --histories 128 --depth 5 --seed 0 \
  --batch-sizes 1 1024 --output formal/.harness-failures/interactions-valid-depth5
python3 formal/interaction_space.py --histories 128 --depth 6 --seed 17 \
  --batch-sizes 1 1024 --output formal/.harness-failures/interactions-valid-depth6
```

These runs intentionally exit 1 while recorded discrepancies remain. Each output directory
contains `summary.json`, `mismatches.jsonl`, and representative requests with their `.result.json`
observations. Exit 2 indicates a worker/fixture/infrastructure failure, not a conformance finding.
[test_interactions.py](../test_interactions.py) checks enabled transitions, immutable physical
metadata, DV statistics, domain pre-images, retained anchors, accurate hints, schedule-axis
coverage, narrow symptom classification and independent rejection of corrupted artifact records.

Validation passes: the full Lean build and transitive axiom audit, 139 Python tests, four Rust
observer tests, pinned protocol/catalog and source-inventory checks, Rust formatting, workspace
Clippy with all features, and workspace documentation. The two research campaigns intentionally
fail with the discrepancies above; they are not added to the passing CI commands. No issue was
created or updated during this campaign.
