# Retained checkpoints and change data reads

These checks use the pinned Delta protocol at `283a5c547ad1b8f34edb077bf1df5a4fea9ab945`.
The Rust observations use Kernel revision `1748070c0c84ac203661964f7579317b9c0e8e90`.

## Retained checkpoints

[Retention.lean](../DeltaProtocol/Retention.lean) connects the
[checkpoint contents](../protocol/PROTOCOL.md#checkpoints-1),
[Remove expiry](../protocol/PROTOCOL.md#add-file-and-remove-file), and
[metadata cleanup](../protocol/PROTOCOL.md#metadata-cleanup) clauses. It requires unexpired
tombstones and transaction identifiers. A Remove expires strictly after its deletion time plus
the retention interval. The validator accepts omission of an expired Remove and checks its
identity and contents if it is retained. It requires undated Removes because the supplied
timestamp evidence establishes no expiry for them.

The proof first reconciles the original history, then projects away expired tombstones. It
proves that a valid checkpoint and a faithful tail, including whole compacted segments, preserve
the records required at a later clock with the same retention interval. The cleanup proof
preserves the cutoff's original commit and shows by induction that removing earlier JSON files
leaves replay starting at or after the cutoff unchanged. A missing required tail entry still
stops the load.

The [driver](../retention_space.py) compared **224 loads across 32 inventories** with the Lean
model. It materialized independent V1 and V2 checkpoints with and without an expired Remove,
deleted the prefix before the cutoff, and exercised cold and cached loads with checkpoint,
compaction, and CRC combinations. The tail re-adds the removed file and removes it again with a
new timestamp. All snapshots passed the time-aware Lean checker. **48 loads requested a
compacted file.** The exact expiry boundary, undated removals, anchor loss, and missing tail
entries were checked with deterministic clocks in adapter tests.

The retention theorem assumes a fixed interval and a clock at or after checkpoint production.
Physical deletion, sidecar reachability, and retention policy changes still need contracts.

## Change data reads

[ChangeData.lean](../DeltaProtocol/ChangeData.lean) models the
[Add CDC File reader rules](../protocol/PROTOCOL.md#reader-requirements-for-addcdcfile) and
the [In-Commit Timestamps rules](../protocol/PROTOCOL.md#in-commit-timestamps). When a version has
an explicit CDC action, its change reader uses only that version's CDC files. Otherwise the model
uses data-changing Add and Remove actions to infer inserts and deletes. Each event carries its
own version and protocol timestamp. The contract preserves the multiplicity of repeated rows.

The model proves that explicit CDC rows are independent of ordinary data file availability and
that correct outputs for adjacent intervals compose. The [Lean checker](../Conformance/ChangeData.lean)
decodes fixtures and accepts exactly the specified event multiset. The Rust observer reads the
physical fixtures via `TableChanges`.

The [driver](../change_data_space.py) certified **6,912 rows from 1,248 ranges across 72
inventories**. It exercised explicit update preimages/postimages, inferred inserts and deletes,
duplicate and null rows, a rearrangement, and a pure insert whose Add and CDC share the same
physical file. It crossed whole and partial ranges, modification timestamps, ICT from creation
and ICT enablement, ranges overlapping a compacted file, and checkpoint cleanup that retains
the anchor JSON. The runs found no mismatch.

The physical fixtures use one nullable long column. Writer CDC obligations, paired DV
replacement in the fallback path, schema evolution, and catalog-ratified version selection are
outside these runs. The Lean core accepts independently interpreted per-file rows and commit
authority.

```sh
(cd formal && lake build)
cargo build --locked -p test_utils --example protocol-observer \
  --features delta_kernel/check-constraints-in-dev
python3 formal/retention_space.py
python3 formal/change_data_space.py
```
