# Typed partition and action-order search

Tested on 2026-11-11 after rebasing onto Kernel
`074aebc7599eb98bd326c2c265e48984912701ad`. The protocol remains pinned to
`283a5c547ad1b8f34edb077bf1df5a4fea9ab945`. No production Kernel code or core Lean semantics
changed for this campaign. [Machine-readable bounds and counts](reader-state-space-results.json)
are recorded separately from ignored process outputs.

## Requirements and oracle boundaries

The Lean reconciliation, commit permutation, and checkpoint/tail laws supply the expected logical
snapshots. The supplemental Python checker follows
[Partition Value Serialization](../protocol/PROTOCOL.md#partition-value-serialization) and
[Column Mapping](../protocol/PROTOCOL.md#column-mapping):

- An empty partition string represents null, including for string columns.
- Partition maps use physical names in both `name` and `id` mapping modes. A logical rename
  preserves the physical name and field id.
- String, integer, long, boolean, and finite double values are decoded according to their schema.
  Compound predicates use three-valued null semantics.
- Every matching live file must survive metadata pruning. Extra live files are permitted;
  duplicates and non-live files are rejected.

The predicate checker is test code outside Lean. These tests do not prove SQL semantics, validate
data-file field ids, read physical data rows, or require optimal pruning. The full unfiltered
snapshot must separately match Lean before its predicate observations are checked.

## Explored dimensions

`reader_cases.py` crosses seven value profiles with mapping modes `none`/`name`/`id`, seven roots,
forward/reversed action order, and batch sizes 1/1024. Profiles include signed 32/64-bit limits,
null and empty values, Unicode/path-like strings, the literal Hive sentinel string, booleans,
finite doubles, and two partition columns with AND/OR predicates.

Each four-version history creates files, atomically replaces a DV identity, changes metadata
(renaming a mapped partition column), then removes/appends files. Ten queries per run cover cold
targets 2/3 and incremental updates 1→2, 1→3, and 2→3, with CRC replay disabled/unlimited.

Roots are plain JSON, V1, V2 sidecars, partial/full CRC, and V1/V2 with typed checkpoint columns.
Checkpoint cases delete creation JSON but retain checkpoint 1's anchor JSON and subsequent tail.
Checkpoint rows and V2 sidecars are reordered independently of replay. The independent Arrow
writer emits `partitionValues_parsed` with physical names and schema-derived primitive types,
plus `stats_parsed.numRecords`, when `delta.checkpoint.writeStatsAsStruct=true`. Raw partition
maps and JSON statistics are retained. The model receives logical actions; physical codec
annotations do not enter its transition system.

The separate `permutation` family exercises all 24 orders of a two-path DV replacement, both
prefix action orders, JSON/V1/V2 roots, four CRC replay policies, and two batch sizes.

The `dv-offset` family tests all six directed transitions between absent, zero, and nonzero DV
offsets, followed by restoration of the original identity. The protocol's
[DV Derived Fields](../protocol/PROTOCOL.md#derived-fields) includes `@0` in the explicit-zero
identity and omits the suffix for an absent offset, despite both locating byte offset zero.
Both action orders, JSON/V1/V2 roots, absent/partial/full CRCs, cold/forward updates, and two batch
sizes are crossed. Live files, retained tombstones, and CRC metrics are compared; DV blobs are
not decoded.

## Results

| Campaign | Schedules | Runs | Load queries | Matching queries | Differences |
| --- | ---: | ---: | ---: | ---: | ---: |
| Reader, first five root forms | 210 | 420 | 4,200 | 3,600 | 600 |
| Reader, parsed V1/V2 forms | 84 | 168 | 1,680 | 1,440 | 240 |
| Atomic action permutations | 144 | 288 | 2,304 | 2,304 | 0 |
| DV offset identity transitions | 108 | 216 | 2,160 | 2,160 | 0 |

All 840 differences are the previously recorded
[empty-string `IS NULL` failure](empty-partition-is-null.json). The expanded cases reproduce it
through cold and forward updates, both mapped modes with logical rename, and each root form.
The parsed-root cases also contain post-checkpoint JSON actions, so these failures do not isolate
the parsed checkpoint reader as their cause. No additional distinct defect was detected.

Matching reader queries completed 18,480 supplemental predicate checks, with 2,880 observed
checkpoint loads and 720 resolved/advanced CRC loads. The permutation campaign observed another
1,536 checkpoint loads and 1,152 resolved/advanced CRC loads. The DV-offset campaign observed
1,440 checkpoint loads and 720 resolved/advanced CRC loads. These counts exclude failing queries
and demonstrate exercised paths, not complete state-space coverage. In total, 10,344 targeted
queries produced 9,504 matches and 840 reproductions of the known empty-string failure.

Issue [#2793](https://github.com/delta-io/delta-kernel-rs/issues/2793) is related to empty string/null
handling in parsed checkpoints; the earlier report preserves the broader plain-JSON reproduction.
This campaign made no issue or comment updates.

## Reproduce

Build the executables as described in the [package README](../README.md#build-and-use), then run:

```sh
python3 formal/state_space.py --families reader --batch-sizes 1 1024
python3 formal/state_space.py --families permutation --batch-sizes 1 1024
python3 formal/state_space.py --families dv-offset --batch-sizes 1 1024
```

The first command includes the known failure and exits 1. The other two passed. To run the smaller
passing reader matrix used by CI:

```sh
python3 formal/state_space.py --families reader --reader-profiles string multi \
  --reader-forms json v1-parsed v2-parsed --batch-sizes 1 1024
```

Remaining dimensions include parsed-only statistics, missing optional checkpoint columns,
dates/timestamps/timezones, decimal and non-finite numeric values, nested schema changes, snapshot
hint round-trips, declarative predicate execution, and actual row/DV decoding. The earlier
[compaction campaign](log-compaction.md) remains pinned to its original experimental revision;
these new counts do not revalidate dormant compaction code on the rebased revision.
