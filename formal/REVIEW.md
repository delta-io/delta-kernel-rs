# Review scope and order

The proposed PR adds a pinned, executable protocol specification and a conformance test boundary.
It also includes experimental Aeneas component proofs, internal Rust factoring for extraction,
and a verification-only logging configuration. Public APIs are unchanged. Start with the
[clause-to-evidence checklist](REQUIREMENTS.md), then follow the dependency order below. The
[gap audit](CONFORMANCE.md) is part of the scope statement, not a future completeness promise.

## 1. Protocol and proofs

Review `protocol/source.json` and `protocol/PROTOCOL.md` before the semantics. The public error
catalog is separately pinned in `protocol/error-source.json`; it is not taken from Kernel.

1. `DeltaProtocol/Model.lean`: actions, logical keys, atomic commits, structural replay.
2. `Proofs.lean`: latest-reference rule, origin, permutation and reusable induction rules.
3. `Reconstruction.lean`, `Loading.lean`, `Catalog.lean`: representations, availability, authority.
4. `Transactions.lean`: read footprints and storage contracts; one induction rule supports
   durability, persisted references and consistency.
5. `WriteRequirements.lean`, `Legality.lean`: abstract rows/constraints, connected writer obligations,
   CHECK preservation and row-multiset preservation through legal histories.
6. `Artifacts.lean`, `Validation.lean`: checked representation witnesses and executable legality,
   with bridges to those semantic relations.
   `ReplayPlans.lean` proves complete whole-interval enumeration; `Histograms.lean` proves
   conservation and batch combination; `CheckpointProjection.lean` proves payload-view composition.
7. `Identity.lean`, `ColumnWrites.lean`, `ColumnValidation.lean`: unordered identity generation,
   directional watermark induction, and connected generated/default/identity writer checks.
8. `ReadRows.lean`: declarative occurrence membership and exact read-output relation; uniqueness,
   duplicate counts, equivalent-snapshot transfer, and partition composition by induction.
   `Conformance/ReadCertificate.lean` proves checker soundness/completeness;
   `Conformance/Physical.lean` proves finite inventories agree with core visibility.
9. `Snapshot.lean`: declarative latest-reference output contract, unordered representation
   uniqueness, root/tail transfer, equal full/incremental totals and correct history reads.
   `Conformance/SnapshotCertificate.lean` proves the finite checker equivalent to that contract;
   `Conformance/Physical.lean` composes accepted actual snapshots with row certificates.
10. `DeltaProtocolTests*`, `DeltaProtocolAudit.lean`: non-vacuity/rejection examples and transitive
   axiom audit. `lake build` includes every declaration, adapter, example, and the audit.

The core imports only its own specification modules and Lean libraries. It has no API handles,
JSON transport, discovery budgets, caches, Rust definitions, or plan operators. Physical-file/SQL
interpretations and atomic durable storage remain explicit refinement obligations.

The separate [Aeneas proof package](aeneas/README.md) translates selected production Rust methods
and proves their component contracts. Review its abstraction maps, library models, caller
assumptions, and extraction-related Rust edits together. Its mutation and maintenance checks hold
the protocol contract fixed, but establish resilience only for the documented edits. The
unverified callers and extraction blockers remain explicit; this package does not establish
end-to-end snapshot refinement. Its [design notes](aeneas/DESIGN.md) explain that boundary.

## What Lean contributes

The reproduced Rust bugs do not demonstrate that a theorem was necessary to find them. Most
discoveries come from protocol review, generated inputs, and comparing executions against an
independent specification. An executable declarative oracle in another language could perform
those comparisons too. Lean adds machine-checked, universally quantified relationships within
the model, conditional on the supplied interpretations and storage assumptions.

| Finding | Detection mechanism | Contribution of proof |
| --- | --- | --- |
| CRC refresh overcount | Compare emitted required totals with reconciled live files. | The metric/replay laws support the model; checking this concrete counterexample requires no theorem. |
| V1 Remove statistics | Enforce the explicit checkpoint field-omission clause on physical output. | Payload-projection composition justifies accepting permitted omission through arbitrary tails. The violation itself is a representation check. |
| Empty-partition predicate failure | Independent protocol-derived predicate checker outside Lean. | No Lean predicate-pruning proof is supplied. |
| CRC provenance rejection | Change permitted provenance while preserving table actions; compare load outcomes. | Reconciliation provides unchanged state. A metamorphic test could expose the rejection without Lean. |
| Writer invariant overconstraint in the specification | Reread the protocol and distinguish insertion from refresh/rearrangement. | The Lean and Python models shared the mistake. Proof checking did not identify the wrong interpretation. |

Useful proof obligations are relationships that callers reuse: checkpoint/tail equivalence,
whole-range replay composition, constraint preservation over legal histories, and exact read
composition over arbitrary occurrence partitions. `ReadRows.lean` now states a declarative read
contract, with no filtering evaluator. Its uniqueness theorem derives equality of every duplicate
count; induction lifts correctness of disjoint parts to a full read. An aligned-witness theorem
proves every correct output admits a certificate without assuming distinct values or an order.

The separate checker uses uniqueness, membership, cardinality, and value alignment. Its soundness
proof derives completeness by induction over a finite inventory. The physical adapter proves the
inventory enumerates exactly the core visibility predicate, and the harness submits actual Rust
outputs to this checker. Completeness is proved too: every output satisfying the core contract
has an accepted certificate. Certificate generation is untrusted.

The snapshot contract independently quantifies over every reconciliation key. A finite checker
checks source and output keys; a proof excludes missing values outside that support. Acceptance
therefore establishes latest-reference correctness, rather than agreement with a second generated
snapshot. Representation uniqueness derives equal live-file totals for full and incremental builds.
Root/tail transfer reuses the inductive artifact proofs. The composed theorem carries an accepted
observed snapshot and its accepted physical rows back to the authoritative history. These prove
interpreted output obligations for tested executions, conditional on faithful translation and
physical meanings. They are not a universal proof of Rust. The physical codecs remain tested refinements.
Merely proving that a checker accepts its own predicate or counting passing model examples does
not establish an independent protocol rule.

Review the prose-to-definition boundary separately. Neither a Lean proof nor agreement between
two agent-written models establishes that the definitions faithfully capture the Delta protocol.

## 2. Passing conformance boundary

Review `Conformance/` as a codec/fixture boundary separate from the core. Its legality mode requires
explicit finite meanings; ordinary replay remains structural. Review `harness.py`, `legality_space.py`,
`column_space.py`, `replay_space.py`, `write_space.py`,
the shared case generators, and `test_*.py` together with
`test-utils/examples/protocol-observer*`. Rust observes public APIs; Python compares independently
supplied expectations and preserves failures. Fault tests deliberately corrupt responses and
exercise malformed transport.

`protocol_inventory.py` checks complete source indexing, source-bound annotations, and named local
evidence. Review `protocol/coverage.json` for semantic adequacy; existence of a declaration does
not establish that its interpretation matches every obligation in a source block. Most blocks
still have no semantic evidence annotation.

`.github/workflows/formal.yml` builds/audits Lean, verifies pinned sources, runs Python and observer
tests, and executes passing deterministic matrices. It enables Kernel's existing CHECK-support
feature for the finite legality tables. Accepted bounded histories exercise Rust reads; rejected
semantic histories do not claim Rust write rejection. Checkpoint and CRC round trips are distinct
from independently materialized artifacts.
The public-write campaign separately checks physical NULL/long rows, append-only rejections,
clock bounds and emitted artifacts. CI uses depth two; the depth-three research run finds non-null
Remove statistics in V1 checkpoint bytes and remains a failing diagnostic campaign.

Search modules share generators and comparator tests with CI; importing them does not execute a
campaign. Some diagnostic JSON files are unit-test fixtures, so they must remain with those tests
if commits or PRs are split. The core Lean library does not depend on this Python/Rust boundary.

## 3. Optional campaigns and preserved findings

`state_space.py`, `interaction_space.py`, and `compaction_space.py` provide opt-in campaign commands.
The interaction search retains every mismatch in a journal, including recognized symptoms;
grouping never turns a failure into a pass. Its candidate artifact records are independently
validated by Lean. `diagnostics/` records
revision-specific measurements and reduced counterexamples; `experiments/enable-log-compaction.patch`
targets the revision recorded in its report. Supported compaction reads and writes are covered in
[log-compaction-upstream.md](diagnostics/log-compaction-upstream.md).
Known differences are outside the passing differential CI commands, while unit tests
may use their inputs to verify the oracle/comparator.

Preserve this work when preparing commits. A sensible review sequence is specification/pins/proofs,
then adapters/fixtures/tests/CI, then campaign reports and the optional activation experiment.
Splitting a later PR requires keeping the shared generators and diagnostic unit-test fixtures with
the harness; simply removing every research-looking file would break its tests.

The [PR description](PR_DESCRIPTION.md) summarizes the review scope. The
[snapshot certification report](diagnostics/snapshot-certification.md) records the current checks.
