# Open snapshot issue reproductions

Tested locally on 2026-11-08 against Rust revision
`d03a0d7b97023fec4b0beb5ca2321e4645c1b734`, with the uncommitted observer and formal package.
The pinned protocol is `283a5c547ad1b8f34edb077bf1df5a4fea9ab945`. Issue reports supply schedules;
they do not define the Lean semantics. No production Rust implementation was changed.

[`github_issue_cases`](../harness.py) contains 17 deterministic schedules and their controls.
Across batch sizes 1, 2, and 1024, 36 comparisons matched and 15 reported differences: five
distinct failing schedules, each reproduced at all three batch sizes. The separate maximum-version
case also reproduced a panic. These results do not establish coverage of every incremental state.

| Issue | Reproduction | Passing controls / interpretation |
| --- | --- | --- |
| [#3851](https://github.com/delta-io/delta-kernel-rs/issues/3851) | Cache 6 with published 0–3 and ratified staged 4–6; update with only newly ratified 7. Default discovery rejects with typed `MissingVersion(4)`. | Supplying 4–7, skipping new checkpoints, or cold-loading with 4–7 succeeds and matches Lean. The retained immutable references provide sufficient logical history. |
| [#3845](https://github.com/delta-io/delta-kernel-rs/issues/3845) | Cache unpublished ratified 1, publish it, then reuse at 1 with its published reference. Reads match Lean, but checkpoint-writer creation rejects with typed `UnpublishedVersion(1)`. | A cold rebuild permits checkpoint creation. The initial unpublished snapshot correctly rejects checkpoint creation. This is a publication-evidence/API eligibility discrepancy. |
| [#3833](https://github.com/delta-io/delta-kernel-rs/issues/3833) | Cache latest 1, then explicitly request 1 with catalog bound 2. `is_built_as_latest()` remains true. | Cold construction reports false. Snapshot contents match Lean. Freshness is a supplemental Rust API assertion, not a Delta table-state observation. |
| [#3834](https://github.com/delta-io/delta-kernel-rs/issues/3834) | Cache 3, remove commit 1 without a covering checkpoint, then refresh. Construction succeeds; observing the files fails reading the missing commit. | An interior gap rejects at construction; intact history and a covering checkpoint succeed. Lean requires rejection of the incomplete history. The discrepancy concerns validation timing on invalid storage, not an incorrect final snapshot. |
| [#2579](https://github.com/delta-io/delta-kernel-rs/issues/2579) | Keep JSON 0–3 and a hint naming missing checkpoint 2. Cold latest construction rejects: `Had a _last_checkpoint hint but didn't find any checkpoints`. | Updating cached 1 to latest succeeds with the same hint. Full JSON history reconstructs 3 in Lean. This tests resilience to a stale auxiliary hint; the protocol does not prescribe a particular retry algorithm. |
| [#3835](https://github.com/delta-io/delta-kernel-rs/issues/3835) | Request `18446744073709551615` from a one-version table. The debug Rust worker panics at `kernel/src/log_segment_files/mod.rs:777`, `attempt to add with overflow`. | Lean finds insufficient history and requires rejection without enumerating versions through the target. This is an arithmetic/API boundary failure, not a real table with that many commits. |

## Protocol basis and observation boundaries

- [Reading Catalog-managed Tables](../protocol/PROTOCOL.md#reading-catalog-managed-tables):
  the catalog supplies authoritative ratified references, which take precedence over published
  copies; files beyond its latest ratified version are ignored.
  [`Catalog.lean`](../DeltaProtocol/Catalog.lean) applies these rules before the existing contiguous
  replay relation. Ratified references retained from an earlier response remain immutable. Staged
  file existence alone does not establish authority.
- [Catalog maintenance][catalog-maintenance]:
  checkpoints and compacted ranges require publication; CRCs may be created before publication.
  The observer probes checkpoint-writer eligibility without writing a checkpoint. A protocol
  permission does not require every implementation to support the operation, so #3845 is reported
  as inconsistent evidence between otherwise supported cold and cached paths.
- [Delta Log Entries](../protocol/PROTOCOL.md#delta-log-entries),
  [Checkpoints](../protocol/PROTOCOL.md#checkpoints-1), and
  [Last Checkpoint File](../protocol/PROTOCOL.md#last-checkpoint-file): complete replay requires
  contiguous history from a valid root; hints are auxiliary. No public catalog error identity or
  mandatory error timing is invented for missing history.

Catalog cases compare reader observations: version, protocol, metadata, active logical files,
transactions, domains, and file metrics. Tombstones are omitted because the observer's complete
reconciliation uses a checkpoint writer, which unpublished versions cannot create. The ordinary
filesystem suites still compare tombstones. `expectLatest` and `expectBuild` are explicit
supplemental assertions; they are not derived from Lean or represented as protocol theorems.

The promotion direction of #3833 is not reproduced here. Its reported initial explicit read has
no catalog bound; this revision rejects that setup because it requires a maximum catalog version.
The suite's narrower published-upgrade control supplies the bound and passes. Complete hints,
#3851's unpublished downgrade case, inline commits, and catalog server concurrency remain untested.
#3269 and #3361 describe optional optimization/support work; their absence alone is not a
logical conformance failure. Predicate-dependent replay such as #2945 requires a statistics and
predicate oracle beyond the current unfiltered file observations.

[catalog-maintenance]: ../protocol/PROTOCOL.md#maintenance-operations-on-catalog-managed-tables

## Run

After building the executables, run from the repository root:

```sh
python3 formal/harness.py --no-build --github-issues-only --batch-sizes 1 2 1024 \
  --keep-going --no-shrink
```

The expected current exit status is 1. Each difference saves the concrete request and result in
`formal/.harness-failures/`; replay any saved request with `--replay <path>`. Controls remain
ordinary comparisons, not hard-coded exemptions for known failures. This suite is separate from
the passing CI matrix and must not be made green by weakening the expected logical state.

Run the panic in a fresh worker:

```sh
python3 formal/harness.py --no-build --batch-sizes 1 --no-shrink \
  --replay formal/diagnostics/version-max.json
```

Its current exit status is 2 because the Rust process terminates before replying. The saved result
includes the panic text. Driver tests independently check Lean's unavailable-history expectation.
