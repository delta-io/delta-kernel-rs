# CCv2 migration read invariants

[`migration_cases.py`](../migration_cases.py) tests snapshot reconstruction across filesystem and
catalog authority changes. Expected table states come from the independent Lean protocol model.
The Rust observer supplies public API results; no production Rust change is included.

## Sources and obligations

The pinned [catalog-managed table protocol](../protocol/PROTOCOL.md#catalog-managed-tables) defines
ratified commit authority, immutable commit contents, and publication order. The maintainer's
migration contract supplies the additional UC staging/finish sequence below. Those RPC names and
locks are not modeled as Delta actions or added to core Lean semantics.

| Boundary | Required history supplied to the reader |
| --- | --- |
| Upgrade intent | The filesystem prefix remains authoritative. A placeholder does not reserve the next filesystem commit path. |
| Filesystem writer wins the candidate version | Its commit extends the prefix; the upgrade boundary moves to a newer version. |
| Upgrade published | A filesystem commit adds `catalogManaged`; later unpublished commits require catalog authority. |
| Ordinary coordinated writes | Ratification can advance while publication lags. Published versions remain a contiguous prefix. |
| Before downgrade | Every earlier ratified commit is published. |
| Downgrade ratified | Catalog authority supplies the staged downgrade, even though its resulting protocol removes `catalogManaged`. |
| Downgrade published | The filesystem prefix includes the downgrade boundary. |
| Subsequent filesystem writes | They extend that published boundary; the downgrade cannot remain unpublished. |

The tests represent legal outcomes of the upgrade race and downgrade serialization point. They
do not invoke UC or establish that its lock and commit APIs enforce those outcomes.

[`Catalog.lean`](../DeltaProtocol/Catalog.lean) also proves that transferring immutable ratified
commits to identical published copies preserves each version lookup, the complete bounded
history, and replay. The helper `find_version_after_filter` uses induction on the reference list.
These results assume identical logical commit contents; they do not prove a physical copier,
publication order, or migration lock implementation.

## Cases and validation

The family crosses an upgrade race or no race, in-commit timestamps active initially or enabled
with upgrade, JSON/V1/V2 replay roots, absent/partial/full CRCs, and five ordinary publication
schedules: deferred, eager, lag-one, catch-up, and burst.

Each phase compares cold reconstruction with updates from multiple earlier snapshots, using
disabled, zero-commit, one-commit, and unlimited CRC replay policies. Cached bases include
filesystem-managed snapshots, catalog-managed snapshots, and the published downgrade. The
ratified-but-unpublished downgrade is queried directly but is not retained as a later cached base.
V1/V2 checkpoints arrive after an earlier base has been cached. CRCs can represent unpublished
ratified versions and include the required in-commit timestamp.

All checkpoint and CRC contents are supplied independently and validated by Lean. Driver tests
also check contiguous publication, checkpoint eligibility, downgrade catalog authority, and the
published boundary before filesystem successors. They compare all load results at each phase
against the same logical state.

Run from the repository root after building the workers:

```sh
python3 formal/state_space.py --families migrations --batch-sizes 1 1024 \
  --failures formal/.harness-failures/ccv2-migrations
```

The output directory contains the measured bounds, path counts, and any differences.

## Measured results

Tested on 2026-11-09 against Kernel `90400e1d283977758f7015826d799677861b7c61`, after rebasing
onto `upstream/main`:

| Measurement | Result |
| --- | ---: |
| Migration schedules | 180 |
| Runs at batch sizes 1 and 1024 | 360 |
| Snapshot comparisons | 69,300 |
| Differences or invalid fixtures | 0 |
| At-version CRC uses | 12,120 |
| CRC advances | 9,480 |
| Checkpoint selections | 34,800 |

Path counts overlap and include controls. They are not distinct states or disjoint coverage.
The machine-readable result is saved at
`formal/.harness-failures/ccv2-migrations-90400e1d/summary.json`.

An interrupted campaign on the earlier base rejected staged downgrades. That result is excluded:
the rebased revision contains merged [#3591](https://github.com/delta-io/delta-kernel-rs/pull/3591),
which permits catalog bounds across management changes. The staged-downgrade queries in the
completed campaign all match. No issue was opened for the historical rejection.

## Measured results

Tested on 2026-11-09 after rebasing to upstream Kernel
`90400e1d283977758f7015826d799677861b7c61`:

| Measure | Result |
| --- | ---: |
| Migration schedules | 180 |
| Timeline/batch runs | 360 |
| Compared snapshot queries | 69,300 |
| Matching queries | 69,300 |
| Invalid fixtures or differences | 0 |
| Resolved checksum loads | 12,120 |
| Advanced checksums | 9,480 |
| Checkpoint selections | 34,800 |

Path counts overlap and include repeated controls. The machine-readable summary is saved at
`formal/.harness-failures/ccv2-migrations-90400e1d/summary.json`.

An interrupted run against the earlier base `d03a0d7b97023fec4b0beb5ca2321e4645c1b734`
rejected unpublished downgrade reads. That behavior is already addressed by merged
[#3591](https://github.com/delta-io/delta-kernel-rs/pull/3591), included in the tested upstream
revision. The earlier run is excluded from these results. No new issue was filed.

## Scope

These are read and representation tests. They do not exercise a live catalog, writer retries,
concurrent lock acquisition, interrupted staging/finish RPCs, crash recovery, or durable
publication. Reader comparisons omit tombstones. Passing this family establishes finite
conformance evidence for the supplied histories, not complete CCv2 correctness.
