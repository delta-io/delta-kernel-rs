# Finite writer-law campaign

The normative reference is pinned [PROTOCOL.md](../protocol/PROTOCOL.md), especially
[Add/Remove](../protocol/PROTOCOL.md#add-file-and-remove-file),
[append-only](../protocol/PROTOCOL.md#append-only-tables),
[CHECK constraints](../protocol/PROTOCOL.md#check-constraints), and
[column invariants](../protocol/PROTOCOL.md#column-invariants).
[The checklist](../REQUIREMENTS.md) links the modeled clauses to definitions and proofs.

## Result and bounds

On Kernel `074aebc7599eb98bd326c2c265e48984912701ad`, the depth-three finite semantic search
and depth-two Rust layout matrix passed. [Machine-readable results](writer-legality-results.json)
record the counts, feature flag, and limits.

| Run | Bounds and result |
| --- | --- |
| Finite legality | All words of length 0–3 over 14 symbols, four row profiles: 11,820 bounded histories plus 67 supplemental cases. 4,390 accepted; 7,497 rejected; no Lean/Python disagreement. |
| Accepted-history Rust reads | Depth 0–2: 844 bounded histories plus the same 67 supplemental cases. 441 bounded histories accepted and compared; supplemental cases remain model-only. |
| Rust layout/batch comparisons | 441 histories × four layouts × two batch sizes = 3,528 passing comparisons. |
| Snapshot observations | 41,562 comparisons across cold, sequential incremental, original-base and latest paths, plus their CRC-enabled counterparts. Checkpoint cleanup restricts comparisons to retained target versions. |

The symbols are: empty commit, true Add A/B, false refresh A, true Remove A/B, false Remove A,
false compaction A→B/B→A, true DV replacement, false DV replacement, mixed false Remove/true Add,
positive CHECK metadata, and append-only metadata. Every word is generated, including invalid
histories; the checker stops at the first rejected version.

Row profiles distinguish identical duplicate rows, lost multiplicity, changed values at the same
count, and nullable rows. Logical contents are fixed by `(path,DV)` independently of metadata
payloads. Per-commit inserted-row meanings represent the fixtures' declared write intentions;
`with_insertions` interprets those specific intentions outside the core. It is not a general
algorithm to recover physical write provenance from arbitrary logs. DV rows are a submultiset of the same immutable physical file's rows; descriptor
cardinality matches the deleted count, and physical size/stats remain stable across incarnations.
A row-preserving transition from no DV uses an empty DV. No actual DV bytes are decoded by this test.

Supplemental cases cover the five named constraint evaluations on NULL/-1/0/1, CHECK versus
invariant metadata, constraint creation while removing invalid old data, system-domain authority,
missing support, duplicate actions, and permitted/forbidden feature transitions. Rejection counters
can overlap when a commit violates more than one obligation.

## What this caught

This pass found **no new distinct Kernel bug**. Protocol review caught a Lean-side overconstraint:
the checker treated a live logical Add refresh as newly inserted rows under column invariants.
The protocol permits metadata-only refreshes of existing `(path,DV)` keys. It also permits
rearrangements and DV-only deletions, neither of which inherently inserts rows. The core now
requires explicit inserted-row meanings for invariants, while CHECK still covers every live row.
Lean and finite full-history regressions distinguish these cases from an actual row insertion.
The Python oracle originally shared this assumption; agreement between two implementations was
insufficient to find it. Reviewing the protocol clauses exposed the defect.

It also closed a specification/harness coverage gap:
`dataChange=false` preservation is now part of legal atomic commits and has an inductive history
law. The executable checker is proved equivalent to the selected modeled relation, and an
independent dictionary/Counter implementation checks its finite outcomes.

Negative cases catch lost duplicates, same-count value changes, false-marked DV row deletion,
and mixed flags that attempt to hide a false-marked loss behind a true-marked Add. They also catch
new CHECK constraints that leave invalid old rows unchecked, including when those rows are removed
by the candidate version. These are deliberately invalid inputs, not reproduced Rust writer bugs.

Fixture review found and fixed inconsistent supplied DV rows/cardinality. A regression checks the
physical/logical consistency of every row profile. The finite adapter also rejects missing or
duplicate meanings, unknown constraints, invalid metadata-version references, and missing flags.
Fault tests confirm that acceptance or duplicate-row corruption produces a comparison failure.

Earlier branch findings remain in their own reports: the
[CRC refresh overcount](state-space.md), [CRC provenance rejection](protocol-invariants.md),
[experimental partial-range compaction defects](log-compaction.md), and
[reader partition pruning failure](reader-state-space.md). Their original revisions and issue
coverage must not be replaced with this campaign's passing revision/counts.

## Reproduce

From the repository root, after `lake -d formal build`:

```sh
python3 formal/legality_space.py --depth 3
cargo build --locked -p test_utils --example protocol-observer \
  --features delta_kernel/check-constraints-in-dev
python3 formal/legality_space.py --depth 2 \
  --kernel target/debug/examples/protocol-observer \
  --layouts json checkpoint crc checkpoint-crc --batch-sizes 1 1024
python3 -m unittest discover -s formal -p 'test_*.py'
```

CHECK support uses Kernel's existing build feature; a default observer rejects these tables as
unsupported. That rejection is not counted as a protocol defect. The CLI preserves the complete
request and diagnostic evidence under `.harness-failures/` on a semantic/read mismatch.

## Evidence limits

The finite semantics interpret nullable integers, per-commit insertions, and five named constraint
results. Faithfulness of those insertion meanings is explicit, just as file/SQL meanings are;
the core does not infer actual insertion provenance from Add actions. They do not
parse SQL, validate every schema contract, or decode Parquet/DVs. Only accepted bounded histories
reach Rust, with the legality transport removed. Rust observations are reconciled files/metadata,
not physical row values or write-validation outcomes. The API performs reads of raw installed
commits, not actual constraint-enforcing write transactions.

The four layouts are JSON, V1 checkpoint with prefix cleanup, CRC, and checkpoint+CRC. Batch sizes
are 1 and 1024. The observer requires checkpoint selection and at-version CRC presence where
applicable. CRC-enabled tail loads may fall back; this campaign does not claim every target used
incremental CRC advancement. Existing independent storage/incremental matrices separately cover
V2 inline/sidecar checkpoints, optional CRC fields, finite replay budgets, and path-use evidence.

All clients in this JSON search have one fixed capability set for the history. The core legal
history relation also permits a different capable client/authority per commit. Storage publication,
crash/retry traces, concurrent writers and complete feature-specific semantics remain outside
this finite campaign.
