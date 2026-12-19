# Maintaining a Rust-to-protocol proof boundary

The goal is a stable protocol contract with replaceable implementation proofs. Regenerating Lean
from Rust closes the handwritten-translation gap, but it does not establish that the chosen
abstraction or protocol interpretation is adequate.

## Evidence from Aeneas projects

Primary sources consulted for this experiment:

- [Aeneas overview](https://github.com/AeneasVerif/aeneas/blob/main/documentation/aeneas-overview.md):
  functions are translated modularly. Proved `@[step]` contracts let caller proofs use a callee's
  postcondition rather than its body. Loop invariants have their own lemmas.
- [Aeneas verification methodology](https://github.com/AeneasVerif/aeneas/blob/main/documentation/crypto-verification.md):
  the SymCrypt example separates mathematical specifications, optional implementation-oriented
  auxiliary specifications, and generated code. Each adjacent connection is proved. Auxiliary
  specifications make local proofs manageable; they are not another authoritative protocol.
- [Aeneas hash-map proofs](https://github.com/AeneasVerif/aeneas/blob/main/tests/lean/Hashmap/Properties.lean):
  insertion specifies one updated lookup, preservation of every other lookup, and the appropriate
  cardinality change. Resizing preserves every lookup. Representation invariants about buckets and
  load factors remain inside the implementation proof.
- [Aeneas standard-library models](https://github.com/AeneasVerif/aeneas/blob/main/documentation/std-models.md):
  external calls use models with their own specifications and tests. A transparent, axiom-free
  library model still requires trust that it describes Rust correctly.
- [Lease-client refinement](https://github.com/marcbrooker/lease-client/blob/main/docs/refinement.md):
  `step_sim` connects extracted Rust to generated Veil transitions, allowing several model actions
  per Rust step. Its forgetting-a-timed-out-write mutant passes local core properties but fails
  refinement. Local invariants must compose into the externally intended property.
- [Lease-client regeneration gate](https://github.com/marcbrooker/lease-client/blob/main/scripts/extract-lean.sh):
  fresh extraction is compared with the checked-in translation before proofs are accepted.

These sources support the architecture below; they do not establish compatibility of every Kernel
component with Aeneas. This pilot uses the pinned versions in `toolchain.lock.json`, not upstream
main. Aeneas/rustc/Charon translation and standard-library semantics remain trusted boundaries.

The [toolchain experiment](tooling/README.md) implements a restricted static trait-object
extension and measures proof failures, local repairs, unsupported refactors, and uncovered
callers with fixed contracts.

## Layers and ownership

1. **Protocol contracts:** relations over accepted histories, logical file identities, versions,
   and observable outputs. Derived from the pinned `PROTOCOL.md`. No Rust fields or execution
   strategy. Reuse the existing protocol semantics and their inductive laws.
2. **Component contracts:** abstract views of a component's inputs and outputs, with representation
   invariants kept private to its implementation proof. These can describe gross accounting,
   source coverage, or reconciliation, but must say which one they establish.
3. **Implementation proofs:** only this layer unfolds Aeneas-generated bodies. It proves the
   component contracts; higher proofs compose those contracts. Helpers, field layouts, and loop
   structure may change without changing the protocol contract.
4. **Composition:** prove that the actual caller supplies the component's preconditions and that
   its result meets the protocol contract. An unproved caller obligation remains a gap, even when
   the component is fully proved. Tests provide evidence across that gap, not a refinement theorem.

For a future snapshot component, a suitable contract is pointwise equality to the protocol's
latest-action interpretation at every logical key, with the exact target version. Totals follow
from that relation. The relation must not demand a particular cache, checkpoint choice, map layout,
physical batching, or traversal algorithm. Discovery and decoding need their own contracts.

## Snapshot as a module boundary

The target is an invariant for the Snapshot API, established by actual Rust construction and
preserved by its operations. This is not established by the component proofs in this directory.
The protocol's [table-state definition](../protocol/PROTOCOL.md#delta-table-specification),
[Action Reconciliation](../protocol/PROTOCOL.md#action-reconciliation),
[checkpoint rules](../protocol/PROTOCOL.md#checkpoints), and
[checksum requirements](../protocol/PROTOCOL.md#version-checksum-file-schema) determine the
semantic obligations. `DeltaProtocol/Snapshot.lean` supplies the
existing latest-reference, version, and live-total contract; it is not a complete specification
of every Snapshot operation or Delta feature.

The natural external boundary is Kernel's Engine interface. Its contract should describe the
contents of a requested physical path, listing results, field access for the requested schema,
and the semantics of explicitly requested computation. It must not promise that Kernel selected
the right paths, constructed the right expressions, replayed every Remove, or used the right
version. Those are Kernel obligations. Engine fidelity also does not imply that an executor
enforces schema nullability; Kernel's required-value handling must remain in the proof.

A Snapshot is lazy. A relation between its fields and an eagerly materialized file map would
choose an implementation strategy and omit later reads. The relation can instead use a ghost
history and storage interpretation:

```text
Represents(environment, rust_snapshot, protocol_snapshot)
```

The environment fixes the authoritative history and admissible storage guarantees independently
of Rust output. The relation describes what the handle denotes and what its operations return;
it need not materialize that state at construction. Storage changes need explicit conditions:
commit immutability, concurrent publication, and retention determine which later reads must
remain available. A relation to one successful present observation is insufficient for
incremental updates or lazy reads.

The representation invariant must account for deferred work. A replay plan must denote the
requested history interval, even before it is read. A populated cache must agree with that
version's protocol observation; an empty cache means unknown, not an absent logical record.
Alternative checkpoints, compacted commits, batch boundaries, and cache layouts may represent the
same state. Their different representations must not change later observations. This avoids
making a materialized map or one chosen replay algorithm part of the public contract.

The proof should separate a fixed API contract from an implementation representation invariant:

1. Every Rust constructor establishes the representation invariant from the API/environment
   preconditions. This includes ordinary, hinted, incremental, and post-commit construction.
2. Each observable operation proves its API postcondition and preserves the representation
   invariant. Induction over API calls then establishes the object-level guarantee.
3. A soundness theorem connects those API observations to the independent protocol contract.
   Internal loop invariants and representations may change during refactors; this observable
   contract and its environmental assumptions remain fixed.

For explicit targets, every observed namespace must describe that target: protocol/metadata,
active file identities and payloads, transactions, domains, and available file metrics. Full
loads and incremental updates must satisfy the same contract. Optional CRCs and checkpoints
must remain optional, while observations derived from them must be correct. Version coverage
and payload reconciliation are separate obligations. Writer operations exposed by Snapshot,
including checkpoints and checksums, need their own artifact/publication contracts; construction
alone does not verify them. Client freshness flags and memory estimates belong in API contracts,
not in Delta's normative state machine.

These obligations include distinctions that aggregate equality alone would miss: the latest
transaction action wins even when its application version decreases; a removed domain suppresses
its earlier value; and file reconciliation uses logical identity, including deletion-vector
identity. Checkpoint projections may omit permitted payload fields, so equality is with the
protocol observation for that operation, not with every byte of the original commit. A reader
may trust conforming stored artifacts under an explicit environment assumption; a validation
operation must instead prove its comparison and discrepancy behavior. The protocol permits
missing CRCs and does not require every reader to detect arbitrary artifact corruption.

An implementation invariant can mention concrete fields and caches. It may be repaired after a
Rust refactor if constructors and every operation still prove the same API contract. An
abstraction map is not free to discard an observable error or rewrite output into expected state.
For example, a domain lookup is related to the actual Rust lookup result; a mapper must not
replay the history to manufacture a correct replacement result.

This is the same modular pattern illustrated by the Aeneas hash-map proofs: insertion establishes
one lookup and preserves the others; resizing preserves every lookup. SymCrypt's optional
auxiliary specifications and proved fold lemmas also let large extracted bodies be decomposed
on the Lean side without restructuring production Rust. A future Snapshot proof can compose
such contracts, but must prove that the actual caller supplies their preconditions. A Lean driver
that calls a helper over a supplied complete key list does not establish that a Rust visitor
produces that list.

The acceptance criteria for a whole-Snapshot gate are stronger than the existing demos:

- Fresh extraction and compilation of the actual constructor/operation closure, with no
  handwritten replacement for Kernel's protocol algorithms.
- Constructor and operation proofs establishing the same protocol/API contract, including
  successful behavior under sufficient conditions and distinct rejection/I/O/cancellation cases.
- A check that new constructors and observable methods have proof coverage. A new helper reached
  by an existing root must enter extraction rather than become an unnoticed external model.
- Semantic proof failures for actual Snapshot-path faults, such as dropping a Remove, using a
  future checkpoint/CRC, or returning incorrect present totals. Rust extraction and generated
  Lean compilation must succeed before such a rejection counts.
- A structural Rust refactor whose repair changes only implementation proofs while preserving
  the API contract, observation meanings, Engine contract, and trusted library models.

The gate would run fresh Rust extraction, compile the generated Lean, and compile the fixed API
proofs. A regression violates a theorem obligation and fails the proof build in CI; it does not
become a native `rustc` type error. Changes to extraction roots, features, and external model
interfaces require explicit coverage review. An extraction error also blocks the build, but it
does not demonstrate that a semantic invariant caught a bug.

The pinned-tool probe of committed Snapshot entry points does not meet that first criterion.
Version and file-stat getter bodies translate with external model obligations. The builder,
constructors, and transaction/domain readers do not produce complete Charon artifacts: observed
failures include schema-transform associated-type mismatches and region/compiler errors. These
are extraction failures before a refinement theorem can be attempted. They require translation
support, a justified change of interface, or production factoring; a better invariant alone
cannot make those paths extractable. Hiding schema transformation or replay behind a model that
already promises the correct snapshot would leave the central obligation unproved.

Upstream source inspection also identifies explicit rejections of
[generic associated types and dynamic trait types](https://github.com/AeneasVerif/aeneas/blob/ab0f2177190919e93e9ad19ede397c239ab229eb/src/symbolic/SymbolicToPureTypes.ml#L131).
Snapshot's construction path reaches the generic associated type in `SchemaTransform`, and its
Engine, iterator, and error interfaces use dynamic traits. The source inspection is not a run of
the newer translator, but it provides no basis for assuming a tool upgrade resolves the pinned
probe failures. Monomorphization is not an automatic substitute: the pinned Charon option
explicitly excludes `dyn Trait`.

The next whole-Snapshot milestone is therefore a complete extraction of the real builder and one
lazy reader, followed by a composed proof of that constructor/reader pair. It should keep Engine
contracts at the I/O, value-access, and requested-computation boundaries. Translator fixes or
justified interface
changes must be evaluated before another production refactor. Extending isolated helper proofs
does not resolve this extraction milestone, and replacing the builder or replay with a trusted
correct-output model would bypass it.

## Choose an abstraction that survives future operations

An observation suitable for checking one result is not necessarily a state abstraction suitable
for induction. `AbstractionChecks.no_totals_only_snapshot_refinement` proves a concrete obstruction:
Alternative A-only and B-only histories of the same table have identical counts/bytes, but the
same next Add A requires different results. Therefore a universal incremental updater needs
additional identity information, or must explicitly decline results when it cannot establish them.
An operation name is not a protocol proof of file freshness.

The pilot's `Accounting.view` intentionally describes gross contributions, not a snapshot. Its
inductive theorem cannot be promoted to Delta conformance by calling the counters live files.
A missing identity/reconciliation proof is not repaired by adding an `AccountsFor` hypothesis
that already asserts the desired conclusion.

## Maintenance rules

- Regenerate from the actual production Cargo package. Reject partial Charon artifacts and
  unexpected opaque/external application bodies. Generated files are not hand-edited.
- Pin tools, features, source inputs, and dependencies. Input pins are review triggers, not a
  semantic proof. New unrelated functions are not automatically covered.
- Keep specifications, abstraction maps, assumptions, and library models fixed during mutation
  checks. A semantic mutation must fail a proof after extraction succeeds. A harmless refactor
  should pass, or require only a local proof repair without changing its contract.
- Audit transitive axioms. Also review transparent definitions: a bad mapping can be axiom-free.
- Prove successful behavior under stated conditions, not only "if success, output is correct";
  otherwise an always-failing implementation can satisfy a vacuous partial-correctness statement.
- Keep errors, optional unavailability, and panics distinct. Preconditions on decoded values,
  arithmetic representability, and storage guarantees are explicit and separately owned.
- Observe frame conditions: unchanged keys/fields matter for composition and future operations.
- State-machine work should allow unobservable implementation steps and multiple implementation
  steps per abstract action. Concurrent I/O additionally needs a justified serialization point;
  it cannot be inferred from a proof of a pure helper.

## Scope of this experiment

`KernelContracts` proves the extracted signed arithmetic. `Accounting` proves extracted Add/Remove
updates and composes Add calls by induction. `CrcRefinement` checks a protocol-level observation
against actual helper results, and `AbstractionChecks` rejects an insufficient state abstraction.
These are component results. The production decoder, operation policy, commit accumulation,
call scheduling, CRC application/persistence, and full snapshot API remain outside extraction.

The existing `experiment/aeneas-protocol-refinement` worktree was inspected read-only. Its stronger
identity-aware results accompany changes to the production algorithm and an older replay policy.
They are not evidence about this branch's algorithm. Only the small extraction/arithmetic and
abstraction-checking infrastructure is reused here; its proofs are rebuilt against this branch.

## LogSegment as a connection point

LogSegment is an implementation boundary, not a protocol concept to duplicate in Lean. Existing
protocol relations provide the goals: `PlanCovers` for exact interval coverage,
`PlanWitness.preserves_reconcile` for permitted compaction replacement, and
`checkpoint_then_tail` for checkpoint-plus-incremental reconstruction. These are separate
obligations: correct version labels do not establish correct actions.

The continuity experiment proves a complete production loop and derives `PlanCovers` for accepted
original commits. The loop invariant records only checked adjacency; induction on positions then
derives exact coverage. `PlanCovers.append` composes ranges without unfolding generated Rust.
This demonstrates adding a protocol consequence above an implementation contract, but not
production caller composition. Accessor/decoder fidelity and requested endpoints remain explicit.

The extraction boundary required production changes: pure check/error-formatting separation and
indexed iteration. Such changes have maintenance cost and must not be hidden by calling this
verification of the original implementation. The next decision is whether this small boundary is
acceptable, or whether to invest in extracting the unchanged caller first. No additional
LogSegment restructuring is justified by the current evidence alone.

## Evidence for the next proof boundary

The unchanged-code probes separate compiler compatibility from theorem failures. Charon produces
complete artifacts for the original validator, constructor, and compaction selector. Aeneas rejects
their dynamic traits or mixed recursive tracing declarations. Evaluating constants gets past the
mixed declarations and exposes dynamic traits in both remaining entry points. No application model
or disabled-logging configuration is introduced to call these successful extractions.

The shared constructor also serves commit-range consumers. A future constructor contract must
parameterize the intended base and target and account for the caller that establishes the start
version; it cannot assume every successful shared-constructor call reconstructs from version zero.
Checkpoint filtering, first-version validation, continuity, target validation, and consuming the
validation result all belong in that composition proof. Assuming those properties would leave the
caller gap intact.

The isolated remaining-counter refactor tests a change of loop state and termination measure.
Repair is restricted to the implementation proof body, with higher statements and mappings fixed.
A semantic mutation of that refactor must still fail. This is evidence of localized maintenance
for this component; it does not prove that newly introduced callers or alternative constructors
will automatically be covered by the extraction roots.

Further constructor/compaction work requires choosing between translation support for unchanged
production code and additional production factoring. The current probes do not justify a claim
that either larger Rust path has been proved.
