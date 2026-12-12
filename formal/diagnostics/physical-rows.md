# Physical row conformance and output certificates

The core contract in [ReadRows.lean](../DeltaProtocol/ReadRows.lean) describes a full-table read
as a bijective enumeration of live, in-bounds, undeleted occurrences. An occurrence is a logical
file `(path,DV)` plus its zero-based physical row position. Row values need not be distinct.
The normative sources are [Add/Remove](../protocol/PROTOCOL.md#add-file-and-remove-file),
[DV reader requirements](../protocol/PROTOCOL.md#reader-requirements-for-deletion-vectors), and
[DV format](../protocol/PROTOCOL.md#deletion-vector-format).

The core supplies no filtering or traversal algorithm. Its reusable proofs establish read
uniqueness, agreement of duplicate counts, equivalent-snapshot transfer, and composition over
arbitrary disjoint partitions by induction. A second induction proves that a correct output
admits an occurrence witness aligned with its own order, without assuming distinct row values.

[ReadCertificate.lean](../Conformance/ReadCertificate.lean) checks finite uniqueness, membership,
cardinality, and alignment between observed values and claimed occurrences. Soundness derives
completeness from those checks; completeness proves every correct output admits an accepted
certificate. [Physical.lean](../Conformance/Physical.lean) proves the finite inventory enumerates
exactly the core snapshot visibility predicate. The inventory is not an additional semantic
assumption. The Python matcher is untrusted and each actual Rust output is submitted to Lean.
Diagnostic expected-row generation remains in the conformance layer.

The [composed campaign](snapshot-certification.md) additionally checks the actual Rust snapshot
against `SnapshotOutput.Correct` before its row domain can be used. `snapshot_and_rows_sound`
then transfers accepted observed rows to the authoritative history. The earlier read-only reports
below predate this snapshot connection; their counts are kept separate.

## Fixtures and limits

`physical_space.py` independently writes nullable-long Parquet files and portable Roaring DVs.
It covers array/bitset and run containers, inline Z85 and relative-UUID storage, multiple DV
records at nonzero offsets, lengths and CRCs. File values include NULLs and duplicates. The
seven-version history replaces DVs, disables/unsets creation, renames mapped columns, restores
the original file, and removes both files. Cold, incremental, latest and historical reads vary
JSON/V1/V2 roots, optional CRCs, and decoder batch sizes. Independent Python positional checks
remain as an additional boundary check.

The physical interpretation and JSON translation are assumptions of the checked contract.
Parquet and DV codecs are tested rather than formally verified. Nested/arbitrary schemas,
absolute-path DVs, malformed bytes, row tracking and general predicates remain outside this
campaign. No universal refinement proof of Rust is claimed.

The known pre-checkpoint, same-version cached-handle failure after prefix cleanup is excluded
from passing schedules. `--include-known-cleanup` preserves that case's successful-read
expectation; see [the saved diagnostic](incremental-noop-after-cleanup.json). Forward updates
remain covered. No new distinct Rust bug was found by these runs.

## Recorded runs

All reports pin the protocol and record Kernel HEAD; the harness/spec changes are uncommitted.

| Report | Actual bounds | Result |
| --- | --- | --- |
| [Certified small rows](physical-certified-results.json) | Mask 5; both encodings/locations; all four roots; mapping none/name/id; batches 1/1024; 48 scenarios, 96 runs | 1,776 accepted read certificates; 1,296 checkpoint loads; 1,248 checksum resolutions, including 960 advances; no differences |
| [Certified container boundary](physical-certified-boundary-results.json) | First scenario only: mask 5, array/bitset, inline DV, V1, mapping none, 65,539 rows; batch 1024; five selected queries | 5 accepted read certificates; no differences |
| [Earlier small rows](physical-rows-results.json) | All 16 subsets of positions 0/1/3/7; both encodings/locations; four roots; mapping none; batches 1/1024 | 9,472 row comparisons |
| [Earlier mapped rows](physical-rows-mapped-results.json) | Masks 0/5/10/15; both encodings/locations; four roots; mappings name/id; batches 1/1024 | 4,736 row comparisons |
| [Earlier dense rows](physical-rows-dense-results.json) | First four scenarios only: mask 0, both encodings/locations, V1, 5,003 rows; five selected queries, batches 1/1024 | 40 row comparisons |
| [Earlier container boundary](physical-rows-boundary-results.json) | First four scenarios only: mask 0, both encodings/locations, V1, 65,539 rows; five selected queries, batches 1/1024 | 40 row comparisons |

The earlier 14,288 comparisons predate certificate integration and must not be counted as
certified executions. Passing counts describe tested executions; the general Lean theorems have
no fixture-size, batch-size, output-order, or distinct-value assumptions.

Run the certified CI matrix:

```sh
python3 formal/physical_space.py --masks 5 --batch-sizes 1 1024 \
  --kernel target/debug/examples/protocol-observer
```

`test_physical.py` deliberately corrupts outputs, repeats same-valued occurrence witnesses,
forges paths/DVs/indices, drops certificate entries, and omits checker results. These tests
exercise the translation boundary in addition to the universal checker proofs.
