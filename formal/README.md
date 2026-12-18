# Delta protocol specification and conformance harness

This Lean 4 package specifies Delta table-state reconstruction, transaction obligations, and
crash recovery from the pinned [Delta protocol](protocol/PROTOCOL.md). Lean definitions are
independent of Kernel: they import no Rust code, generated Kernel metadata, or implementation rules.
The public Delta error catalog is pinned separately at the same upstream commit as the protocol.

The package proves properties of this specification and checks Rust Kernel observations against
it. Actual snapshot outputs pass a checker proved equivalent to declarative latest-reference
correctness. Physical read certificates compose with accepted snapshots to establish the core
read contract. Structural replay also has a differential oracle.
Finite tests provide conformance evidence, not a proof of the Rust program
or of complete correspondence between Lean and every clause in the prose protocol.

The [clause-to-evidence checklist](REQUIREMENTS.md) links the declared protocol subset to
definitions, reusable proofs, and tests. The [conformance gap audit](CONFORMANCE.md) records
remaining table/load states, feature semantics, and concrete write outcomes.
The [source inventory](PROTOCOL_INVENTORY.md) indexes every nonblank protocol line, with explicit
evidence/gaps attached to selected blocks and unmodeled as the default. It is not a completed
semantic review of every requirement or a percentage-complete measure.
The current run count does not measure complete protocol coverage.

`import DeltaProtocol` exposes the high-level protocol state machine and its proofs. Its modules
describe logical states, atomic transitions, read observations, and protocol obligations.
`Conformance/` supplies the JSON test adapter; Python and Rust track API calls, snapshot handles,
freshness flags, discovery choices, and replay budgets. Those details do not enter the core
transition or acceptance rules. A supplied Lean base state means the complete logical state,
independently of any client's in-memory representation.

The [review guide](REVIEW.md#what-lean-contributes) distinguishes the contribution of proofs from
ordinary differential bug detection. It also gives a dependency order and separates CI scope from
opt-in campaigns and preserved counterexamples. The package has the following boundaries:

| Location | Responsibility |
| --- | --- |
| `DeltaProtocol/` | Protocol definitions and reusable proofs; start with the [proof reading order](#proofs-and-examples). |
| `Conformance/` | Executable JSON translation and independently supplied artifact validation. |
| [`aeneas/`](aeneas/README.md) | Experimental proofs about selected extracted Rust components, with explicit library models and caller obligations. |
| `harness.py`, `test_*.py`, Rust observer | Differential observations, client schedules, and fault tests. |
| `*_cases.py`, `state_space.py`, `compaction_space.py`, `diagnostics/`, `experiments/` | Bounded research campaigns and preserved findings; unsupported paths require an explicit opt-in experiment. |

The Aeneas experiment uses its own pinned toolchain and leaves the protocol definitions independent
of Rust. It includes component contracts, extraction checks, and refactor/mutation demonstrations.
The production caller, decoding, and scheduling gaps documented there prevent a full snapshot
refinement claim. Its commands run separately from the formal conformance CI matrix below.

## Build and use

Install [elan](https://github.com/leanprover/elan#installation), then run:

```sh
cd formal
python3 check_protocol.py
python3 check_error_catalog.py
python3 protocol_inventory.py --check
lake build
```

The toolchain is pinned in `lean-toolchain`. The package uses Lean's standard library and has no
external Lake dependencies. The default build checks the model, proofs, regression examples, and
their transitive axiom dependencies. Warnings are errors. Only Lean's standard `propext`,
`Classical.choice`, and `Quot.sound` axioms are permitted; `sorry`, custom axioms, and native
decision axioms fail the build. The default build also produces `.lake/build/bin/delta-state`,
a persistent JSON-lines interface. CI checks the proofs, source digests, driver, and conformance
matrix.

To build both executables and run the harness, from the repository root:

```sh
python3 formal/harness.py
python3 -m unittest discover -s formal -p 'test_*.py'
```

The driver uses only Python's standard library, Lean/Lake, and the repository's existing Cargo
dependencies. For a larger run, reuse built executables:

```sh
python3 formal/harness.py --no-build --cases 128 --commits 24 --seed 1000
```

Run the independent storage-inventory matrix separately, or add it with `--include-storage-cases`:

```sh
python3 formal/harness.py --no-build --storage-only --progress-every 25
```

Run the [open-issue reproductions](diagnostics/github-issues.md) separately:

```sh
python3 formal/harness.py --no-build --github-issues-only --keep-going --no-shrink
```

This suite currently exits 1 with known differences. The maximum-version panic has a separate
reproducer so that a terminated Rust worker does not interrupt the remaining comparisons.

Run bounded histories and catalog schedules with the [state-space search](diagnostics/state-space.md):

```sh
python3 formal/state_space.py --families short catalog --depth 3 --catalog-versions 5
python3 formal/state_space.py --families logical writer --depth 2 --batch-sizes 1 1024
```

These searches preserve known failing cases separately from CI's passing matrix. They found a
CRC file-count/byte overcount when an existing logical Add is refreshed. Checksum writing can
persist the incorrect totals, including from JSON history without a prior CRC. The linked report
records protocol clauses, measured bounds, and reduced reproducers. Core Lean semantics did not
change to detect this finding. The harness validates emitted CRC bytes with the existing protocol
adapter before comparing the resulting snapshot observations.

The [protocol invariant campaign](diagnostics/protocol-invariants.md) tests replay partitioning,
latest-wins transaction/domain updates, optional artifacts, cleanup, and arbitrary provenance:

```sh
python3 formal/state_space.py --families invariants --batch-sizes 1 1024
```

It preserves a separate CRC-assisted loading failure for protocol-permitted provenance shapes.
The expected current exit status is 1; the report includes a standalone public-API Rust example.

The [CCv2 migration family](diagnostics/ccv2-migrations.md) checks filesystem/catalog authority
boundaries, asynchronously published ordinary commits, and the downgrade publication fence:

```sh
python3 formal/state_space.py --families migrations --batch-sizes 1 1024
```

Its migration sequence follows the maintainer-supplied UC contract. It tests snapshot reads
across legal histories; it does not execute UC RPCs or concurrent writers.

The optional [declarative metadata search](diagnostics/declarative-plans.md) executes Kernel's
metadata plans with its test-only sync reference executor and compares live files with the same
Lean protocol oracle. It pairs every planned case with an imperative control. Plans stay outside
core Lean; native connector execution and predicate pruning need separate validation.

The [current log compaction search](diagnostics/log-compaction-upstream.md) tests supported reads,
minor-compaction writes, recompaction, and ordinary transactions over compacted history, including
CRC roots, V1/V2 checkpoints, partition pruning, and distributed sidecar replay after cleanup.
The [earlier experimental results](diagnostics/log-compaction.md) concern the older disabled writer
and retain their original revision; they do not describe the current supported writer.

The [atomic commit-range campaign](diagnostics/commit-ranges.md) separately checks raw versioned
history through `CommitRange`: exact actions, per-version flags/provenance, iteration boundaries,
and timestamp sources. Its inductive history-fidelity proof is stronger than snapshot equivalence.
Snapshot-handle availability restrictions stay in the Rust/Python adapter.

The [retention and CDF campaigns](diagnostics/retention-cdf.md) cover time-aware checkpoint
loads after cleanup and actual change rows over original commit ranges.

The [reader state-space campaign](diagnostics/reader-state-space.md) adds typed and multi-column
partition checks, column mapping, logical renames, and checkpoint row/sidecar permutations:

```sh
python3 formal/state_space.py --families reader --batch-sizes 1 1024
```

The full campaign includes the known empty-string partition failure and exits 1. Its Python
predicate checker follows the pinned serialization and mapping rules; SQL predicates and physical
checkpoint schemas remain outside core Lean. CI runs a smaller passing subset. Campaign summaries
record explicit dimensions and observed checkpoint/CRC use.

The [interaction search](diagnostics/interactions.md) samples distinct longer action histories
and crosses them with checkpoint/CRC arrival, cleanup, and retained snapshot updates:

```sh
python3 formal/interaction_space.py --histories 128 --depth 5 --batch-sizes 1 1024
```

It retains known CRC and cached-cleanup discrepancies, compares later queries after a failure,
and saves every mismatch for triage. Known symptoms still make the campaign exit 1. V1 classic,
V2 inline and V2 sidecar checkpoints are included; multipart checkpoints require separate
Spark-hash materialization and are excluded. This is an optional diagnostic campaign.

The [whole-range replay campaign](diagnostics/replay-partitions.md) checks every compacted-range
partition in 4,096 bounded storage inventories against an independent interval graph:

```sh
python3 formal/replay_space.py
```

The [public-write campaign](diagnostics/public-writes.md) writes physical Parquet rows, compares
cold/latest/incremental/historical observations and validates emitted checkpoint/CRC bytes:

```sh
python3 formal/write_space.py --depth 2 --batch-sizes 1 1024 \
  --kernel target/debug/examples/protocol-observer
```

Depth three additionally finds a V1 checkpoint producer discrepancy: Remove statistics are
retained although the pinned protocol omits them from checkpoints. Use `--depth 3 --keep-going`
for that separate research run. The reduced trace, passing row controls and issue-search scope
are preserved in the report. [Issue #3936](https://github.com/delta-io/delta-kernel-rs/issues/3936)
includes the standalone public-API Rust reproducer and its actual output.

The [physical-read campaign](diagnostics/physical-rows.md) directly writes Parquet files and
independently encoded DV bytes. An untrusted Python matcher attaches physical occurrence
certificates to the actual Rust rows and attaches the actual Rust snapshot. Lean first certifies
that snapshot, then checks the occurrences against its live files and authored physical meanings,
with a separate positional Python comparison:

```sh
python3 formal/physical_space.py --exhaustive --mappings none --batch-sizes 1 1024 \
  --kernel target/debug/examples/protocol-observer
python3 formal/physical_space.py --mappings name id --batch-sizes 1 1024 \
  --kernel target/debug/examples/protocol-observer
```

The core [read contract](DeltaProtocol/ReadRows.lean) states which occurrences belong in a correct
output, without implementing filtering. It proves multiset uniqueness, duplicate-count agreement,
transfer between equivalent snapshots, and composition over arbitrary disjoint partitions by
induction. The [checker](Conformance/ReadCertificate.lean) has soundness and completeness proofs;
the [physical adapter](Conformance/Physical.lean) proves its inventory matches core visibility.
`snapshot_and_rows_sound` composes history, observed snapshot, and row certificates. These establish
the contract for accepted decoded outputs. Physical codecs, JSON translation,
and untested Rust executions remain outside the proof. Pre-checkpoint same-version handles after cleanup
are an opt-in known failing diagnostic (`--include-known-cleanup`), preserving their expected
successful reads. Forward updates remain in the passing campaign.

The core [snapshot contract](DeltaProtocol/Snapshot.lean) specifies the latest retained action at
every logical key, independent of replay strategy or output order. It derives representation
uniqueness, equal live-file totals for full/incremental builds, and preservation of read semantics.
Existing inductive root/tail laws cover checkpoints, supplied CRC fields, and whole compacted
ranges. Payload projection and retention are explicit policies; an absent CRC field supplies no
evidence for that namespace.

The separate [snapshot checker](Conformance/SnapshotCertificate.lean) checks the finite union of
history and observed keys. Its equivalence proof covers every possible key: outside that union,
both sides are absent. Actual Rust snapshot records, requested version, count and bytes enter the
checker directly; an expected snapshot generated by Lean is not a premise. The harness requires
this check for successful full/incremental/CRC/checkpoint/timeline and public-write observations.
`test_snapshots.py` also corrupts the ordinary expected-output comparison to verify that agreement
cannot bypass certification. [Current evidence](diagnostics/snapshot-certification.md) keeps the
new composed certificates separate from earlier row-only campaigns.

For an executable query, save the following as a Lean file in this directory and run
`lake env lean <filename>.lean`:

```lean
import DeltaProtocol

open DeltaProtocol

def history : List Commit := [
  { version := 0, actions := [
    .protocol { minReaderVersion := 1, minWriterVersion := 2 },
    .metadata "metadata payload"] },
  { version := 1, actions := [.add ⟨"part.parquet", none⟩ "file payload"] }
]

#eval (replay history).map fun state =>
  (state.version, state.metadata, state.activeFile ⟨"part.parquet", none⟩)
-- Except.ok (some 1, some "metadata payload", some "file payload")
```

`replay` starts before creation; an empty history has no table version. `applyCommit` consumes one
atomic commit, and `replayFrom` resumes from a prior state. Versions must start at zero and remain
contiguous. A nonempty successful history has protocol and metadata actions.

The model retains the latest action per reconciliation key. `snapshotActions` enumerates those
actions in key order, including file tombstones and excluding removed domains. `commitInfo` is a
separate field that is replaced on every commit, including being cleared when absent.

## Protocol mapping

[`protocol/source.json`](protocol/source.json) records the upstream repository, commit, license,
and SHA-256 of the unmodified vendored `PROTOCOL.md`. Builds use this local copy without fetching
the current upstream protocol. The upstream source is licensed under Apache-2.0.

| Protocol section | Model rule |
| --- | --- |
| [Delta Table Specification](protocol/PROTOCOL.md#delta-table-specification) | Atomic commits with contiguous versions; creation establishes protocol and metadata. |
| [Action Reconciliation](protocol/PROTOCOL.md#action-reconciliation) | Latest protocol, metadata, application transaction, and domain action wins. |
| [Add File and Remove File](protocol/PROTOCOL.md#add-file-and-remove-file) | Logical identity is `(path, DV unique ID)`; one active file per path; Add and Remove replace each other at the same logical key. |
| [Delta Log Entries](protocol/PROTOCOL.md#delta-log-entries) | No duplicate reconciliation keys within one commit. |
| [Add File and Remove File](protocol/PROTOCOL.md#add-file-and-remove-file) | At most one Add and one Remove per path per commit, including different DV IDs. Changing the active DV requires removing the old logical file. |
| [Transaction Identifiers](protocol/PROTOCOL.md#transaction-identifiers) | Application transaction versions can decrease; latest does not mean maximum. |
| [Domain Metadata](protocol/PROTOCOL.md#domain-metadata) | The model supports domains; a removed domain suppresses its earlier configuration and is absent from snapshot observations. |
| [Commit Provenance Information](protocol/PROTOCOL.md#commit-provenance-information) | Only the target commit's information is retained. |
| [Log Compaction Files](protocol/PROTOCOL.md#log-compaction-files) | `compactActions` retains the last action at each key, including suppressing tombstones. `CompactedRange.validForHistory` checks exact multi-version coverage and independently supplied records; checked ranges preserve replay from any prior map. |
| [Checkpoint Specs](protocol/PROTOCOL.md#checkpoint-specs) | V1 has no sidecars or checkpointMetadata; V2 requires its feature and exactly one matching checkpointMetadata. File actions are all inline or all in sidecars; non-file actions stay inline. |
| [Checkpoints](protocol/PROTOCOL.md#checkpoints-1) | Checkpoint records retain live Adds and unexpired Removes, omit removed domains and commit provenance, and compose with subsequent commits. |
| [Version Checksum File Schema](protocol/PROTOCOL.md#version-checksum-file-schema) | `VersionChecksum.validForHistory` checks reconciled live-file metrics and every supplied protocol, metadata, file, transaction, and domain collection. Omitted collections certify no observations; `field_sound` proves supplied-field reconstruction after arbitrary tails. |
| [Add File and Remove File](protocol/PROTOCOL.md#add-file-and-remove-file) | Expiry uses explicit time and retention, strictly after removal time plus retention. VACUUM eligibility protects every active incarnation of a physical path. |
| [Metadata Cleanup](protocol/PROTOCOL.md#metadata-cleanup) | Preserve the cutoff checkpoint's JSON commit and newer versions; discard compacted ranges starting at or before the cutoff. |
| [Reading Catalog-managed Tables](protocol/PROTOCOL.md#reading-catalog-managed-tables) | Ratified references take precedence over published copies, retained references remain authoritative, and the catalog's latest version bounds replay. Staged file existence alone supplies no authority. |
| [Overview](protocol/PROTOCOL.md#overview) | Stage data before atomic log publication; persisted log prefixes and referenced data survive modeled crashes. Historical reads use a fixed version. |
| [Creation of New Log Entries](protocol/PROTOCOL.md#creation-of-new-log-entries) | Publication cannot replace an existing version; two attempts at the same version cannot both succeed. |
| [Table Features](protocol/PROTOCOL.md#table-features) | `ProtocolLegalCommit` connects reader/writer capabilities, feature-list declarations, explicit feature preservation, and selected inherited legacy writer support to atomic replay. |
| [Writer Requirements for Type Widening](protocol/PROTOCOL.md#writer-requirements-for-type-widening) | The modeled feature-removal exception requires no type-change metadata and an absent enablement property, including no explicitly false property. Full type-change validation remains open. |
| [Append-only Tables](protocol/PROTOCOL.md#append-only-tables) | Active append-only tables reject data-changing Removes; rearrangements require row preservation. |
| [Column Invariants](protocol/PROTOCOL.md#column-invariants), [CHECK Constraints](protocol/PROTOCOL.md#check-constraints) | FALSE and NULL fail row constraints; adding a CHECK requires validation of existing rows. |
| [Domain Metadata](protocol/PROTOCOL.md#domain-metadata) | Overlapping domain writes conflict, including removals; system domains require the implementing feature's authority. |

## Abstractions and checks

Inputs are typed Lean values. Metadata, file payloads (including statistics and removal times),
domain configurations, and commit information are opaque strings. These are uninterpreted tokens,
not JSON parsers or validators. Core replay retains protocol versions and feature lists without
checking compatibility; the transaction model defines reader/writer capability checks separately.
Application transaction values use Lean integers without wire-format bounds.

`FileKey.dvId` is an already-derived deletion-vector identity. Descriptor decoding, path
normalization, and byte decoding remain outside the core. `PhysicalRows` supplies decoded file
values, row counts, and DV membership; `CorrectRead` states the required full-table output from
that interpretation. Paths are compared as supplied. The key namespaces are distinct, so an
application ID cannot collide with a file path or domain name.

`Commit.Unique` enforces per-commit reconciliation-key and file-path uniqueness. `applyCommit`
then reconciles the actions and checks `TableState.WellFormed`: protocol and metadata exist, map
keys match their actions, and active file paths are unique. A rejected commit returns no next
state. These checks cover structural replay requirements; acceptance is not a certificate of
full Delta writer legality. Writer requirements for capabilities, append-only, row constraints,
and domain permissions are connected to replay by `ProtocolLegalCommit` and the inductive
`ProtocolLegalHistory` relation. They are specification-level evidence with explicit semantic
inputs. Default JSON replay checks structural acceptance. Requests with explicit `legality`
meanings invoke `applyLegalCommit`, whose acceptance is equivalent to the modeled legal-commit
relation. That relation includes row-preserving `dataChange=false` writes, but does not certify
full feature activation/dependencies, schema evolution, or the physical interpretation of rows.

Core replay keeps tombstones and transactions without expiry. The separate reconstruction model
accepts explicit time, retention, and removal timestamps for checkpoint projection and VACUUM
eligibility. VACUUM covers known removed data paths with supplied removal times; it does not
implement orphan discovery, directory traversal, DV-blob liveness, catalog authorization, or I/O.
The caller must supply reconciled live actions and the latest removal time for each physical path.
Application transaction retention is not yet modeled.

Checkpoint shapes describe decoded V1/V2 actions. `Loading.lean` adds part/sidecar availability,
retained commits, and explicit version targets; physical Parquet/JSON codecs and filenames belong
to the independent Rust fixture materializer. The JSON adapter accepts the listed commit actions;
it does not parse checkpointMetadata or sidecar rows as ordinary commits. CDC remains outside
the subset. The caller supplies `commitInfo` separately in typed Lean values; the JSON adapter
extracts it from the commit's rows.

## Proofs and examples

To follow the argument in [`DeltaProtocol/Proofs.lean`](DeltaProtocol/Proofs.lean), start with
`reconcile_lookup_latest`: it connects forward replay to the protocol's latest-reference rule.
`latestAction_eq_none_iff` and `latestAction_of_unique` derive missing-key and unique-record
observations by induction. They support read isolation and action reordering without repeating
list reasoning. `reconcile_eq_of_latest_eq` lifts pointwise agreement to replay from any prior map.
`putAction_commute` then explains why independent updates can be reordered, and
`applyCommit_permutation` lifts that result to complete commits. `replayFrom_append` explains how
the same transition composes across a whole history. The remaining results describe accepted
states and individual snapshot observations.

Two invariant rules keep the higher-level proofs small. `replayFrom_preserves` lifts an initial
invariant and its single-commit preservation proof through any successful history.
`applyCommit_preserves_file_property` says that a property of retained and newly added files holds
for every live file after the commit. The latter derives file origins from latest-reference
semantics and isolates map-coherence reasoning; the CHECK proof uses that rule directly.

The proofs establish:

- Forward map replay agrees with a separate definition of the latest matching action at each key.
- Updating a key replaces its earlier value and leaves other keys unchanged.
- Updates at distinct keys commute. Reordering actions preserves both the accepted state and
  rejection, including the per-commit uniqueness checks.
- Every accepted commit satisfies the model's checked invariants, advances one version, and
  replaces commit-local information. Successful nonempty histories create well-formed states.
- Replaying a whole history equals replaying a prefix and then its suffix, including failures.
- A logical file cannot be both live and removed. Add clears its old tombstone, Remove suppresses
  its old Add, and removed domains are absent. Transactions retain the last recorded value.

Invariant preservation is a theorem about the executable structural checks: the transition
validates its candidate state before returning it. It does not prove that every protocol-legal
history is accepted. The replacement, commutativity, permutation, and history-splitting theorems
establish independent algebraic properties of the transition implementation.

[`DeltaProtocol/Reconstruction.lean`](DeltaProtocol/Reconstruction.lean) builds on those results:

- `compactActions_filter_latest` uses induction on history to show that compaction followed by
  projection preserves the latest action. Filtering before compaction would be incorrect.
- `reconcile_compacted_range` lifts that fact to replay from **any** prior action map.
  `compacted_history_matches_replay` connects it to successful atomic commit replay through the
  inductive `replayFrom_entries` lemma. `compactActions_idempotent` supports repeated compaction.
- `checkpoint_then_tail` proves that a compacted, filtered prefix plus raw tail commits preserves
  every retained observation. This includes domain tombstone suppression and expired Removes.
- `retention_preserves_live_add` and `vacuum_protects_live_path` establish live-data preservation,
  including a physical path shared by a live and a removed DV incarnation.
- `fileSizeTotals_append` proves CRC count/byte aggregation across arbitrary batches by induction.

[`DeltaProtocol/Loading.lean`](DeltaProtocol/Loading.lean) connects available storage to replay:

- `loadTail_replays_available` uses induction on the required version count to recover a sequence
  of whole available commits. `loadTail_advances_exactly` proves its exact ending cursor, and
  `loadTail_cannot_skip_gap` excludes filling a gap with a later version.
- `checkpoint_load_matches_history` and `checkpoint_load_sound` connect a checkpoint representing
  the reconciled prefix to the canonical history plus an available tail. The representation
  premise uses map equality, allowing checkpoint records and sidecar records to be reordered.
- `loadPaths` enumerates successful creation, complete checkpoint, and fully retained state roots.
  It leaves root selection to the client. Hints and CRCs do not establish authoritative history.

[`DeltaProtocol/Catalog.lean`](DeltaProtocol/Catalog.lean) supplies a small authority layer before
the same replay relation. `catalog_reference_has_precedence` and
`retained_ratification_survives_publication` show that publication cannot replace a retained
catalog reference; `catalog_ignores_later_versions` enforces the catalog's bound. These definitions
assume immutable ratified references and do not model a catalog server or its concurrency.
`catalog_publication_preserves_commit`, `catalog_publication_preserves_history`, and
`catalog_publication_preserves_replay` also show that moving those references to identical
published copies, then retiring the catalog references, preserves reconstruction.

[`DeltaProtocol/Transactions.lean`](DeltaProtocol/Transactions.lean) connects replay to
transactions.
Start with `historical_read_isolation`, then `reconcile_preserves_reads` and
`transactions_preserve_reads`: the inductive frame rule preserves every observation outside
intervening writes, including an abstract predicate footprint. This is a law about action-key
observations, not an implementation of SQL predicate analysis or a complete serializable conflict
validator. A single serial log alone would not rule out transactions prepared from stale reads.

The storage model distinguishes staged files, persisted files, visible unacknowledged entries,
and a persisted log prefix. `publish` requires complete persisted content for each Add, validates
the whole resulting history, and installs one next-version entry. `publication_is_atomic` and
`concurrent_version_has_one_winner` establish whole-batch visibility and version exclusion.
Atomic application transaction markers share that batch with the data changes.

`StorageExecution` describes arbitrary finite traces of staging, file persistence, publication,
acknowledgment, and repeated crashes. The central durability argument is induction on these traces:

`StorageExecution.preserves` performs this induction once. Durability, persisted references, and
consistency each supply their initial invariant and a proof for one storage event. Publication
validation is unpacked once into named facts shared by the atomicity, data-readiness, and consistency
proofs. The event proofs use prefix/subset laws for recovery rather than unfolding lost log suffixes.

- `acknowledged_prefix_survives` proves that persisted history only extends.
- `acknowledged_publication_survives` uses that prefix result and historical read isolation to
  recover the exact acknowledged snapshot after any trace, despite later publications and crashes.
- `committed_data_survives` proves that every visible Add still references persisted content.
- `recovery_retains_complete_prefix` excludes fabricated or partially retained log entries;
  `recovery_preserves_consistency` uses prefix replayability to preserve structural consistency.

Publication, persistence, and recovery are **explicit storage contracts**. Publication is assumed
to install a whole entry atomically; acknowledgment means the complete visible prefix has
persisted; crashes preserve persisted log entries and immutable file content. Recovery may retain
any complete prefix of unacknowledged publications. Thus an interrupted acknowledgment cannot be
interpreted as proof that a commit failed. The model proves consequences of these contracts;
it does not prove that a filesystem, object store, or catalog implements them.

The ACID trace model has no physical-deletion or log-cleanup events. Historical read durability
therefore applies while the required history and data remain retained. Checkpoint reconstruction
and VACUUM eligibility have separate proofs above; the model does not promise indefinite time
travel after retention cleanup or prove crash-safe physical garbage collection.

[`DeltaProtocol/WriteRequirements.lean`](DeltaProtocol/WriteRequirements.lean) adds semantic writer
obligations. `write_preserves_constraints` combines validated old and new rows; CHECK creation
requires validating existing rows as well. `compaction_preserves_rows` preserves the full row
multiset, including duplicates, and `rearrangement_preserves_constraints` transports constraint
validity across a layout change. These proofs take logical rows and SQL evaluations as inputs.
Relating them to opaque action payloads, actual file contents, and expression evaluation remains
a refinement obligation.

[`DeltaProtocol/Legality.lean`](DeltaProtocol/Legality.lean) connects the modeled obligations to
whole atomic commits. `ProtocolSemantics` supplies metadata facts, logical rows after DV application,
file-action flags, and actually inserted rows without prescribing a decoder or SQL engine.
A legal commit needs a capable writer, a permitted protocol transition, supported constraint metadata, append-only compliance,
domain support/authority, valid existing/new rows, and multiset preservation by false-marked
actions. CHECK covers every live Add; invariants cover the explicitly interpreted inserted rows.
Refreshes, rearrangements, and deletion-only DV changes do not become insertions merely because
they contain an Add action. Faithful insertion provenance is a refinement obligation. `checks_hold` derives CHECK validity from
the origin of each surviving Add: it was retained from the prior state or written by this commit.
`ProtocolLegalHistory.preserves_checks` then uses induction over commits to preserve consistency;
`append` composes legal prefixes and suffixes. Unchanged metadata lets the previous CHECK invariant
discharge existing-row validation, without asserting that writers must rescan unchanged files.
`ProtocolLegalHistory.preserves_rows` proves preservation by induction for all-false histories.
The projection reconciles the false-marked actions against the prior state; metadata refreshes
replace the old Add instead of adding a second copy of its rows.

[`DeltaProtocol/Validation.lean`](DeltaProtocol/Validation.lean) supplies executable checks for
each modeled obligation. `Commit.checks_iff_legal` proves their equivalence with legal commits
after structural application; `applyLegalCommit_sound` and `applyLegalCommit_complete` connect
acceptance in both directions. `replayLegalFrom_sound` certifies checked histories by induction.
Rejections identify modeled obligations, not mandatory public Delta error codes.

[`DeltaProtocol/Identity.lean`](DeltaProtocol/Identity.lean) checks unordered identity proposals
against the committed threshold. Induction proves uniqueness, long bounds, arithmetic-sequence
membership, final directional bounds, and watermark origin. The old watermark never moves
backwards. A separate freshness lemma derives absence from older values when that watermark
bounds them. [`ColumnWrites.lean`](DeltaProtocol/ColumnWrites.lean) connects these laws to atomic
commits and checks live-column freshness directly. It also models NULL-safe generated cells,
omitted/DEFAULT versus explicit NULL, and column-addition/default metadata requirements.
[`ColumnValidation.lean`](DeltaProtocol/ColumnValidation.lean) bridges the additional executable
checks to `ColumnLegalCommit`, given base legality. Actual written rows include rewrites;
metadata-only Add refreshes write no rows. Faithful SQL/schema/write meanings remain explicit.

[`DeltaProtocol/Artifacts.lean`](DeltaProtocol/Artifacts.lean) checks candidate representations
against the independent source history. `representsProjection_sound` connects its executable map
comparison to latest-reference semantics. `ReplayWitness.preserves_reconcile` uses induction over
individual commits and validated compacted ranges, preserving replay from any prior action map.
`RootWitness` covers creation, a complete checkpoint, or an actually supplied CRC field.
`ReconstructionWitness.matches_legal_history` composes that root and tail into the observations of
legal atomic replay. A partial CRC proves only its supplied namespaces; it cannot fill an
authoritative history gap. These are decoded content/coverage witnesses, not proofs of discovery,
catalog ratification, codec correctness, CRC publication ordering, or storage availability.
`Loading.lean` continues to check available creation/checkpoint roots separately. The JSON adapter
uses the core checkpoint, compaction, and CRC validators on independently supplied fixtures.
The checkpoint witness currently retains all file tombstones and transactions; expiry projections
have separate reconstruction laws and are not yet accepted by this strict witness validator.

`ReplayPlans.lean` proves soundness and completeness of all available whole-segment partitions,
then connects their decoded content to the existing reconstruction witness. `Histograms.lean`
uses induction over a disjoint interval partition to prove count/byte conservation and equivalence
of incremental batch aggregation. CRC validation checks supplied file-size and deleted-record
histograms plus DV counts/cardinalities against reconciled live files.

`CheckpointProjection.lean` separates retained payload information from its JSON representation.
Its key-preservation law makes projection commute with reconciliation; its checkpoint law then
preserves projected observations through arbitrary tails. The codec uses this for omitted Remove
stats/tags, normalizes absent/NULL optionals, feature order and encoded schema/statistics JSON.
These codec choices have independent regressions and remain outside the core proofs.

`DeltaProtocolTests.lean` and `DeltaProtocolTests/` check concrete histories by kernel reduction
(`decide`) and apply the universal laws to composed examples. Cases include
creation, version gaps, empty commits, replacement, add/remove/re-add, DV changes in both action
orders, multiple historical tombstones, decreasing transaction versions, domain removal and
recreation, conflicting actions, capability mismatches, append-only writes, SQL NULL constraints,
atomic file/transaction updates, and both possible outcomes of an unacknowledged commit at a
crash. Further examples prove a nonempty constrained history is legal, distinguish structural
acceptance from illegal append-only/CHECK/domain writes, reject malformed artifact candidates and
CRC refresh overcounts, and compose checkpoint/CRC roots with replay tails. These are proofs of
concrete examples, not randomized tests.

## Executable writer-law coverage

[`legality_space.py`](legality_space.py) exhaustively enumerates short histories over an explicit
14-symbol alphabet and four logical-row profiles. It checks Lean against a separate Python oracle
using row Counters. Supplemental cases exercise constraints, capabilities, feature removal, domain
authority, and atomic rejection. [The report](diagnostics/writer-legality.md) records precise bounds
and distinguishes model tests from Rust observations.

The JSON `legality` field requires explicit client capabilities, metadata meanings associated with
metadata-action versions, logical-file rows keyed by `(path,DV)`, and inserted rows for every
commit (including explicit empty lists for refreshes/rearrangements/deletion-only changes).
The `insertions` field is an array of `{ "version": 0, "rows": [] }` records. The finite row vocabulary is
nullable integers; constraint names are `true`, `false`, `null`, `positive`, and `nonnegative`.
These fixtures specify semantic evaluations, not a SQL or Parquet implementation. Missing or
ambiguous meanings and unknown constraint names are input errors. The normal replay interface
remains available without those meanings.

```sh
python3 formal/legality_space.py --depth 3
cargo build --locked -p test_utils --example protocol-observer \
  --features delta_kernel/check-constraints-in-dev
python3 formal/legality_space.py --depth 2 \
  --kernel target/debug/examples/protocol-observer --layouts json checkpoint crc checkpoint-crc
```

The Rust observer requires the existing CHECK-support build flag for these tables. Only accepted
bounded histories reach Rust, with the semantic transport removed. Comparisons cover snapshot
metadata/files across cold, incremental, original-base, and latest paths. They do not compare
physical row contents or claim that Rust transactions reject the invalid semantic histories.

The optional `legality.columnWrites` object adds `metadata` and `commits` arrays. Metadata entries
name a metadata-action `version` and explicitly supply `generated`, `defaults`,
`variantDefaultsNull`, and `identities`. Commit entries supply `version`, actual written `rows`,
default assignments, `addedColumns`, and identity writes, including explicit empty lists. Every
current identity column must be named once per commit. Nullable integer cells interpret generated
expressions `identity`, `null`, `zero`, and `negate`; default assignments separately supply
`request` (`omitted`, `default`, or `explicit`), `explicit`, `evaluated`, and `written` values.
Identity metadata supplies `name`, `start`, `step`, `allowExplicitInsert`, and `highWaterMark`;
each identity write supplies `name`, `generated` (`index`/`value` pairs), and `explicitValues`.
The scalar row is also the finite identity-column projection. These meanings are not recovered
from physical schema, Add actions, or a client's API.

```sh
python3 formal/column_space.py --depth 3
```

This [column campaign](diagnostics/column-writes.md) compares Lean with an independent
set/arithmetical oracle and exercises signed overflow, arbitrary batch order, skipped sequence
indices, atomic metadata, generated cells, and defaults. It does not invoke a Rust writer.

## Differential coverage

[`harness.py`](harness.py) sends identical raw Delta JSON actions to Lean and the Rust
[`protocol-observer`](../test-utils/examples/protocol-observer.rs). The seeded generator tracks
identities to select valid transitions; it computes no expected observations and uses no Kernel
transaction builder. Curated fixtures include legacy/modern protocols, DV replacements in both
action orders, metadata updates, decreasing transactions, removed/recreated domains, partition
null/empty strings, data compaction with `dataChange=false`, and compacted log ranges.

Each history runs with batch sizes 1, 2, and 1024 across these storage layouts:

| Layout | Reconstruction exercised |
| --- | --- |
| `json` | Full, sequential incremental, updates from the original version-zero snapshot, and latest loading. |
| `checkpoint` | Write a checkpoint midway, remove older JSON commits, then repeat full/incremental loading. This forces checkpoint reconstruction. V1, V2 inline, and V2 sidecars have fixtures. |
| `crc` | CRCs at zero and latest; full and incremental loads with stale-CRC advancement disabled and unlimited, including updates from a snapshot created before the CRC existed. |
| `checkpoint-crc` | CRCs at the checkpoint and latest, cleanup before the checkpoint, then the same full/incremental paths and policies. |

Checksums are written through Kernel from temporary reconciled checkpoints, which are removed
again in the CRC-only layout. At-version CRC use and checkpoint selection are checked explicitly.
Stale CRCs may fall back to log replay for unsupported operations; `coverage.crcResolvedVersions`
records where a CRC was resolved. These writer round trips are separate from the independent
artifact matrix below.

With `--storage-only`, the materializer writes checkpoint and CRC artifacts directly from supplied
records using Arrow/Parquet codecs and a protocol-derived schema. It uses neither the production
checkpoint/CRC writer nor Kernel's action schemas. Lean validates complete fixtures against the
canonical history before evaluating storage availability. The matrix contains:

- 88 checkpoint configurations: all eight commit-presence masks over a three-version history,
  crossed with 11 checkpoint/hint forms. These include V1 classic and multipart checkpoints,
  incomplete multipart candidates, older-complete/newer-incomplete candidates, stale/future
  hints, and V2 UUID JSON/Parquet checkpoints with inline files or sidecars.
- 75 checksum configurations over a four-version history: JSON, V1, or V2-sidecar roots; CRCs
  absent, at the root, at latest, or both; and all eight optional-field combinations for live
  files, transactions, and domains. Queries use disabled, 0/1/2-commit, and unlimited CRC replay,
  with cold loads and updates from preexisting snapshots.

The combined matrix passed 9,864 explicit load queries across batch sizes 1, 2, and 1024:
7,755 required successes, 1,728 required rejections, and 381 missing-anchor cases. Checksum
resolution occurred in 3,672 loads, including 1,032 at targets without a stored at-version CRC.
No Kernel conformance defect was identified in that run. These are bounded fixture dimensions,
not every table state. CI runs this matrix separately from the writer round trips.

Selected checkpoint versions and checksum resolution are observed explicitly. A preexisting Rust
snapshot is a metadata handle, so the wire oracle still requires storage sufficient to reconcile
the complete observed file state. Missing checkpoint-anchor JSON violates the protocol's cleanup
contract; those cases accept a typed rejection or a correct projected snapshot. The oracle does
not prescribe client behavior for such invalid storage. CRCs are auxiliary: omission must not
prevent loading, and use of a particular CRC acceleration strategy is optional.

The evolving-log suite retains actual Rust snapshot objects while publishing later commits:

```sh
python3 formal/harness.py --no-build --incremental-only --cases 4 --commits 12 \
  --batch-sizes 1 2 1024 --progress-every 4
```

It includes 27 nine-version checkpoint/CRC timelines, one legacy-to-feature-protocol upgrade,
and the requested number of seeded histories. Each nine-version timeline covers all 45
base/target pairs, persistent update chains, branching from old snapshots, explicit and latest
targets, skipped versions, finite CRC budgets, and unavailable future targets. Historical no-op
reads also check retained snapshot observations after subsequent commits. Updates compare the
same complete observations as cold loads, including protocol/metadata, logical file identities,
tombstones, decreasing transaction versions, domains, and file metrics.

Checkpoints arrive after an intermediate snapshot already exists, including maintenance-only
stages that publish no new commits. Variants prune old commits, introduce partial or full CRCs
with delayed arrival, and vary V1 classic/multipart and V2 JSON-sidecar/Parquet-inline forms.
Python resolves scheduling references and sends each storage stage to the existing Lean inventory
oracle; it computes no expected table states. The observer reports the actual base snapshot
version, selected checkpoint, and checksum resolution. The driver checks stage and query identity
and reports separate incremental coverage counters. CI runs this suite at batch sizes 1 and 1024.

The corrected nine-version/upgrade fixtures matched 28 timelines at batch size 1024: 10,540 load
queries, including 10,042 successful incremental updates and 249 expected future-version
rejections. Overlapping counters recorded 2,512 chained updates, 3,740 no-op updates, 1,407 latest
queries, 2,544 queries after cleanup, and 243 maintenance-only queries. DV creation is enabled in
the fixture metadata, and different DV incarnations retain the same physical file size and
partition values. These counts describe the tested schedules; they do not establish coverage
of every incremental table state.

The [cleanup/no-op diagnostic](diagnostics/README.md) preserves a discovered cached-handle read
failure. The passing matrix scopes historical no-op reuse to handles whose original storage
remains available; advancing and unpinned refreshes of older handles still run across cleanup.
The diagnostic retains Lean's successful-load expectation and is run separately because it
currently reports a difference. This cached-object lifetime question remains open.

The separate [issue suite](diagnostics/github-issues.md) covers staged ratified tails, publication
after caching, catalog bounds, freshness metadata, leading/interior replay gaps, and a missing
checkpoint referenced by a hint. Logical load states still come from Lean. Freshness flags and
early validation timing are supplemental API assertions, not new Delta protocol rules. Catalog
queries use reader observations without tombstones, because unpublished versions cannot create
checkpoint writers; version, protocol, metadata, active files, transactions, domains, and metrics
remain compared. Checkpoint eligibility is probed separately against physical publication.

Observations compare version, protocol, metadata (including parsed schema), active logical files
and selected payload fields, tombstones, application transaction versions, active domains, and
file counts/bytes. The Rust observer uses scan metadata, checkpoint reconciliation, and snapshot
getters, checking that they agree. Any exposed CRC file metrics must match reconciled live files.
Only unordered file/tombstone lists and feature lists are sorted; duplicates remain visible,
and schema/partition-column ordering is preserved.

`commitInfo` is proved in Lean but excluded from snapshot-getter comparisons because there is no
suitable getter. The separate public-write campaign inspects actual commit order and enabled ICT
values. The raw-log fixture matrix does not compare row contents, complete file/DV descriptors,
tombstone tags or physical data reads; the public-write campaign adds actual nullable-long rows.
Fixed future removal timestamps avoid wall-clock expiry during raw-log fixture
tests; retention boundary behavior is proved and tested separately in Lean. VACUUM eligibility is
currently specification-only; this is not a test of a Kernel VACUUM implementation.
Public transaction traces now check ordinary successful/rejected writes and immutable persisted
bytes. Publication/crash guarantees remain specification-only; no real storage durability or
concurrent service refinement is established.

Supplied `compactedCommits` are independently validated by Lean against their source range and
materialized as `.compacted.json` files. Original commits remain: consuming log compactions is
optional in the protocol. The [compaction campaign](diagnostics/log-compaction-upstream.md) records
actual handler/plan JSON scan requests, rather than counting directory inventory as consumption.
It also validates persisted `Snapshot::compact_log` output and writes real rows after reloading
compacted history. Its `compactionCertificates` retain all decoded payload fields except
`dataChange`, which describes effects within one atomic version. The key-preserving projection
theorem proves replacement from every prior map at that stated information boundary. Strict
`compactedCommits` validation remains available for exact payload preservation. Neither checker
certifies the effects of treating an aggregated range as an individual change-data commit.

## Errors and diagnostics

[`DeltaProtocol/Errors.lean`](DeltaProtocol/Errors.lean) keeps protocol violations separate from
catalog-defined Delta failures. `PROTOCOL.md` does not mandate error class names or SQLSTATEs.
[`protocol/error-source.json`](protocol/error-source.json) pins the unmodified public Delta error
catalog at the protocol commit; [`protocol/selected-errors.json`](protocol/selected-errors.json)
selects the modeled condition, `DELTA_VERSIONS_NOT_CONTIGUOUS`. The typed failure preserves `KD00C`
and the exact named parameter shape, with a machine-checked catalog correspondence lemma.
The catalog is not generated from, or read from, Kernel's error catalog.

Negative snapshot fixtures compare protocol rejection reasons for missing metadata, missing
protocol, both missing, and a version gap. The Rust adapter translates legacy typed errors
to these semantic reasons; `reportedError` preserves the actual implementation variant. The
driver also recognizes the selected public gap condition through its SQLSTATE and coherent
version diagnostics. These fixtures check semantic rejection reasons for the supplied inputs.
For catalog-backed expectations, the driver compares code, SQLSTATE, and named parameters
exactly and ignores rendered message text. Failure selection for additional catalog conditions
remains to be specified from public sources.

A Lean input/model rejection is reported as `invalid`, a conformance difference as `mismatch`,
and malformed worker responses, crashes, or timeouts as a harness error (exit 2). Mismatches and
requests causing worker errors are saved in `.harness-failures/`. A bounded deletion shrinker
keeps only candidates accepted by Lean that preserve the failing observation path. It saves a
`.min.json` request beside the original and diagnostics. Replay either file directly:

```sh
python3 formal/harness.py --no-build --replay formal/.harness-failures/<case>.min.json
```

Use `--layouts json crc`, `--batch-sizes 1 1024`, or `--no-shrink` to narrow investigations.
`--progress-every N` prints comparison/query counts to stderr; zero disables progress reports.
Fault-injection tests check missing/duplicate state, schema ordering, every loading path, typed
error differences, shrink budgets, malformed output, crashes, and timeouts.

## Extending the specification

Full feature activation/dependencies, complete schema evolution, row/file correspondence,
serializable read validation, transaction expiry, cloud storage behavior, and full checkpoint/CRC
wire validation remain outside the current proofs. Add each rule from the pinned protocol before
extending the observer.
Keep client-specific translation in the Rust adapter, separate from Lean's normative definitions.

To update the pinned protocol, vendor the exact file from the chosen upstream commit, update
`protocol/source.json`, and review the mapped clauses, examples, and proofs together. Changing
the digest alone does not establish that the model implements changes to the protocol.
Update the public error catalog's source metadata and selection separately, then regenerate its
Lean view with `python3 formal/check_error_catalog.py --write`.
