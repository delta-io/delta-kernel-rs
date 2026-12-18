# A protocol invariant proved about production Rust

The demo proves the domain-metadata reconciliation rule from the pinned
[Delta protocol, Action Reconciliation](../../../protocol/PROTOCOL.md#action-reconciliation):
the latest update for a domain wins, tombstones suppress earlier values, and unrelated domains
remain unchanged. It also proves that two incremental merges give the same domain observations
as one full merge of the same ordered actions.

Aeneas extracts the existing `merge_domain_metadata` and `DomainMetadata::is_removed` from the
production Cargo package. Neither function needs a production edit for this demo. The proof uses
the independent `DeltaProtocol` specification; no Kernel concepts are added to that specification.

## Run the demo

Configure the pinned tools using [the parent setup instructions](../../README.md#reproduce), then,
from the repository root, run:

```sh
python3 formal/aeneas/scripts/domain_demo.py
```

`CHARON` selects the pinned Charon binary; `LAKE` selects Lean 4.35's `lake`. The runner uses the
parent package's `toolchain/aeneas` installation and dependency cache. It creates and removes a
disposable git worktree; all Rust mutations stay there. No GitHub access is required once tools
and dependencies are installed.

The checked cases are:

| Rust version | Extracted program | Fixed proof |
| --- | --- | --- |
| Production baseline | Baseline | Passes |
| Negate condition and swap branches | Identical after normalization | Passes |
| Replace `if/else` with two guarded updates | Different control flow | Passes |
| Negate tombstone condition without swapping branches | Incorrect behavior | Rejected |

The guarded-update case required making tuple handling in the proof script independent of the
extracted continuation's shape. The runner checks the resulting single proof against every case;
it does not install a case-specific repair. Refactors beyond these examples may need local repairs.

The terminal reports each extraction and proof outcome. Inspect `../../build/domain_metadata/report.json`
for source and proof hashes, and each case directory for the Rust diff, extracted Lean, compiler
log, and proof log. The generated translations must compile before a negative proof result counts.
For the seeded bug, Lean reaches the impossible requirement that a queried domain be both
`some configuration` and `none` when its last action is a tombstone. The failure is in
`merge_refines_protocol`, rather than a source hash, extraction error, or missing symbol.

Baseline extraction must match the checked-in translation byte-for-byte. Use `--refresh-generated`
only when intentionally updating that translation, then review the diff and rerun all cases.

## What to show

For example, start with `owner = old` and `unrelated = keep`. Apply these domain actions in order:

| Action | Expected `owner` |
| --- | --- |
| Set `owner = first` | `first` |
| Set `owner = second` | `second` |
| Remove `owner` | absent |
| Set `owner = restored` | `restored` |

`unrelated` remains `keep` throughout. Any split between those actions gives the same final
observations. This table illustrates the contract; the theorem quantifies over every input vector
and initial state satisfying its assumptions, without enumerating histories or choosing a search
bound.

The runner compares production Rust with equivalent refactors and an intentionally incorrect
condition. It holds the protocol, abstraction, library model, theorem statements, and proof bodies
byte-for-byte fixed throughout. An incorrect condition must fail the semantic proof after Rust
extraction and generated-Lean compilation succeed. This is a seeded bug, not a discovered Kernel bug.

## Reading the proof

Start with [DomainProof.lean](DomainProof.lean):

- `merge_refines_protocol` proves total correctness of the extracted loop against protocol
  reconciliation, including repeated keys and removals.
- `latest_domain_wins` derives the latest-value and tombstone consequences.
- `unrelated_domain_preserved` derives the frame property for untouched domains.
- `incremental_matches_full` composes three calls to the proved function and reuses the protocol's
  `reconcile_append` theorem. It does not unfold the generated loop.

The loop invariant says that the current map represents a protocol state and replaying the
remaining actions from that state reaches the desired final action map. Each iteration preserves
that statement. The remaining vector length decreases, establishing termination. At exit there
are no actions left, so the current map already has the final protocol observation.

The abstraction observes a map's lookup directly. It does not filter removed records, replay
inputs, or otherwise repair a wrong output. Protocol decoding uses each action's own domain;
`WellKeyed` requires the separately supplied map key to match it. `Represents` relates only the
initial map to the initial protocol state. Neither assumption asserts correctness of the output.

## Trust and scope

`DomainGenerated/Types.lean` and `Funs.lean` are generated, never hand-edited. The external interface
hashes in `demo.lock.json` reject dependency changes until the library boundary is reviewed. The
Aeneas template files contain placeholders and are retained only in ignored extraction artifacts;
the proof package imports the explicit models instead.

`DomainGenerated/TypesExternal.lean` and `FunsExternal.lean` model the logical contents of String-key
`HashMap`s. String equality is imported from the shared [StdEquality.lean](../../models/StdEquality.lean). The representation is an association list;
insert replaces a key and remove erases it. Hash-table layout, hashing, allocation failures, and
arbitrary user-defined key equality are outside this model. The shared [StdHashing.lean](../../models/StdHashing.lean) makes unsupported direct hashing calls fail
closed. No Delta function is replaced by a model.

These transparent library definitions are a trusted semantic boundary. An axiom audit cannot
establish their agreement with Rust's standard library. `DemoAudit.lean` checks the refinement's
transitive dependencies and allows only Lean's standard `propext`, `Classical.choice`, and
`Quot.sound`; placeholders and extra axioms fail the build. rustc, Charon, Aeneas, their standard
library models, and the Lean kernel remain trusted.

The extracted generic function is proved with Aeneas's standard `Vec` iterator instance. The
input sequence must be in protocol replay order and keyed consistently; the initial map must
represent the initial domain view. Proving production callers establish those conditions is
separate work. This result covers domain configurations and absence, not other table state,
version selection, decoding, arbitrary iterator implementations, I/O, or the full snapshot API.

## Refactor expectations

Source pin changes require review and fresh extraction. They are drift detection, not a proof.
Equivalent Rust may normalize to identical extracted Lean; that demonstrates extraction stability
but does not test proof resilience to a changed Lean term. The report records generated hashes so
these cases can be distinguished.

A structural rewrite can require a local implementation-proof repair while preserving the
protocol contract. The separate [LogSegment maintenance experiment](../../README.md#unchanged-code-extraction-and-maintenance-checks)
measures that case. No experiment here establishes automatic resilience to arbitrary Rust changes.
