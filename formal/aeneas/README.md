# Direct Rust invariant proofs

This package regenerates Lean from production Rust and proves contracts about the translated
functions. It is an experiment in keeping implementation proofs separate from protocol semantics.
Read [DESIGN.md](DESIGN.md) for the research, abstraction choices, and maintenance rules.
The [toolchain experiment](tooling/README.md) adds a source patch for static trait-object fields
and an executable audit of supported mutations, proof maintenance, and uncovered callers.

## Layout

Each component owns its Lean package, generated bindings, contracts, and axiom audit.

| Location | Verified boundary |
| --- | --- |
| [`components/accounting/`](components/accounting/Accounting.lean) | Gross Add/Remove counters and their signed observations. |
| [`components/log_segment/`](components/log_segment/LogSegmentContracts.lean) | Version continuity and its conditional connection to protocol coverage. |
| [`components/domain_metadata/`](components/domain_metadata/README.md) | The production domain merge loop and lookup semantics. |
| [`components/file_replay/`](components/file_replay/README.md) | File identity, mutable key recording, and checkpoint membership. |
| `models/` | Shared standard-library equality and hashing models. Component-specific collection models are in the external binding files. |
| `scripts/` | Extraction, proof checks, mutations, and capability probes. |
| `fixtures/log_segment/` | Rust refactors and a local proof repair used by the maintenance and mutation audits. |
| [`tooling/`](tooling/README.md) | A pinned experimental translator patch and OCaml package versions. |

`Types.lean` and `Funs.lean` are generated. `TypesExternal.lean` and `FunsExternal.lean` are
handwritten library models, not additional Rust extraction. The packages share pinned dependency
downloads while keeping their generated code and build outputs separate.

## Working protocol demo

See [the domain reconciliation demo](components/domain_metadata/README.md) for a proof of the
unchanged production merge loop, including latest-update semantics, tombstones, preservation of
unrelated domains, and incremental/full equivalence. `python3 scripts/domain_demo.py` regenerates
Rust translations and checks fixed proofs against equivalent refactors and an intentional bug.
Its explicit String-key HashMap library boundary and caller assumptions are documented with the
demo.

The [replay extension](components/file_replay/README.md) proves production file-key equality,
mutable recording, and checkpoint suppression. Induction over calls to the extracted mutable
method establishes the seen-set invariant used by checkpoint decisions, assuming complete
decoded inputs and a correct phase handoff. Extraction compiles the mutable method's trace
calls out with an explicit cfg; logging effects are outside the proof.
`python3 scripts/replay_demo.py` checks fixed proofs against
comparison/recording refactors and incorrect identity/recording/selection mutations. The production
visitor loop remains outside extraction. Both demos share standard-library models in `models/`.

## What is established

- `KernelContracts` proves signed count/byte subtraction, with explicit machine-range assumptions.
- `Accounting` proves the production Add/Remove helpers update gross counters correctly and leave
  unrelated fields unchanged. An induction theorem composes arbitrary finite bounded Add calls.
  Its proof uses the helper contract without unfolding generated Rust.
- `CrcRefinement.CorrectDelta` specifies output correctness using differences of protocol live-file
  totals. It contains no Rust fields or implementation-correctness premise. The extracted Add
  helper's result meets an append obligation but not a same-identity refresh obligation.
- `AbstractionChecks` proves that aggregate totals alone cannot represent all incremental table
  transitions. The witness uses alternative histories of the same table, not table renaming.

The last two results identify the limits of gross accounting; they are not a newly reproduced
public-API bug. The production policy, decoder, commit aggregation, callers, persistence, and
`SnapshotBuilder::build` are not extracted. No full CRC or snapshot refinement theorem is claimed.
The zero-counter state in the witness is explicit input, not a proved production constructor.
Only Add-call composition is proved for CRC accounting; Remove has a single-call contract.

## LogSegment experiment

`LogSegmentContracts` adds a total-correctness proof of the production version-continuity loop.
It terminates for every finite input with a total immutable version accessor, accepts exactly the
consecutive sequences, and otherwise reports the first broken adjacency. The error witness
separates a missing representable successor from overflow. Empty and singleton lists are accepted;
continuity alone does not establish that a requested snapshot exists.

`accepted_commits_cover` connects acceptance to the existing protocol `PlanCovers` relation.
Its assumptions are explicit: decoding preserves version labels, the accessor returns those
labels, and the first version is the specified start. The endpoint is start plus input length;
checking the caller's requested endpoint is a separate obligation. No action payload correctness
is inferred from version coverage. `PlanCovers.append` proves that exact intervals compose at a
shared boundary, independently of a client's representation or replay strategy.

**Production cost:** direct extraction of `validate_commit_files_contiguous` fails on dynamic
trait fields in `KernelError`. The experiment factors its checks into `commit_versions::first_gap`
and leaves error formatting in the caller. It also replaces adjacent-window iteration with an
indexed loop. This is a refactoring of the code being proved, not a proof of the untouched
validator. No external application function is stubbed. The error adapter, version-accessor
closure, constructor, checkpoint/CRC boundaries, compaction selector, and storage discovery are
not proved. This is not end-to-end `LogSegment` or snapshot verification.

The refactoring is an experiment, not a prerequisite established by the protocol. Keeping the
original code would require resolving the extraction obstacle or separately justifying external
models. Further production restructuring should be evaluated against that maintenance cost.

## Unchanged-code extraction and maintenance checks

With the `CHARON` and `LAKE` tool locations configured, run:

```sh
python3 scripts/probe_boundaries.py
python3 scripts/probe_boundaries.py --constants values
python3 scripts/check_maintenance.py
```

The probes use an unmodified detached checkout of the pinned production revision. They attempt
extraction of the original continuity validator, shared constructor, and compaction selector,
without opaque application bodies or logging changes. Reports are written under
`build/boundaries/log_segment/{initializers,values}`; completing the probe is not proof success.
With constant initializers, the validator encounters unsupported dynamic traits and the other
entry points encounter mixed recursive tracing declarations. Evaluating constants gets past the
recursive-declaration error, but dynamic traits still block the constructor (`KernelError`) and
selector (tracing callsites). These are the first encountered failures, not an exhaustive list of
required translator work. No end-to-end constructor or selector proof is claimed.

The maintenance check replaces the increasing cursor with a remaining-record counter in a
disposable checkout. The original implementation proof must fail. The script then replaces only
the body of `first_gap_spec` using `fixtures/log_segment/countdown.proof`; it preserves the
statement, version projection, output predicate, protocol sources, and downstream proofs
byte-for-byte. Those proofs and the axiom audit must pass after the local repair. Finally,
changing the loop to skip its last adjacency must fail the repaired proof after successful
extraction. The report is
`build/maintenance/report.json`. `--keep-worktree` retains a debugging checkout when requested;
normal runs remove it. The alternative Rust fixture is not used by the production crate.

This measures one nontrivial loop refactor, not arbitrary refactor robustness. It demonstrates
that implementation proof repair can be contained below a stable protocol connection. The
unverified production caller remains a separate source of possible drift.

## Proof boundary

The Rust change moves the existing Add/Remove counter increments into two internal helpers in
`FileStatsDelta`. The actual CRC replay caller uses them. Operation policy, histogram updates,
negative/missing-size handling, and source selection stay with the caller. Existing caller tests
check the factoring. This is not a separate Rust implementation written for verification.

The observation layer projects actual output integers. It does not reconcile actions or repair
results. No application functions are replaced by handwritten models. Generated types include an
optional histogram, whose operations are outside extraction. Aeneas's machine arithmetic and Vec
models, rustc/Charon/Aeneas translation, and Lean's kernel are trusted.

The independent Delta definitions are reused. Proof-only compatibility adjustments explicitly
unfold `Option.filter` and CHECK predicates and avoid deprecated tactic lemma names. Existing
definitions and theorem statements are unchanged. The verification command copies protocol
sources byte-for-byte into ignored `build/protocol`; this isolates the newer toolchain's build
cache from the main package.

## Reproduce

Tools and source inputs are pinned in `toolchain.lock.json`; Lean dependencies are pinned in
each component's `lake-manifest.json`. Use:

- Aeneas release `nightly-2026.11.09-5a392f4` from
  <https://github.com/AeneasVerif/aeneas/releases/tag/nightly-2026.11.09-5a392f4>.
- Charon revision `454586e9b770231e66d2062993e632dfc06463e2`, built using
  `nightly-2026-09-17`, with `rustc-dev` and `rust-src`. From its `charon/` directory:
  `cargo +nightly-2026-09-17 build --release --locked --no-default-features --features rustc --bin charon --bin charon-driver`.
  Keep the binaries together. On macOS, linking may need `LIBRARY_PATH` set to that Rust
  toolchain's `lib` directory.
- Lean 4.35.0, matching the Aeneas Lean backend.

From this directory, configure the local tool locations:

```sh
mkdir -p toolchain
ln -s /path/to/aeneas-bundle toolchain/aeneas
export CHARON=/path/to/charon/target/release/charon
export LAKE=/path/to/lean-4.35.0/bin/lake
python3 scripts/verify.py --mutations
```

`verify.py` checks source pins, freshly extracts the production Cargo package, compares generated
Lean, builds the accounting and log-segment proofs, and audits transitive axioms. Use
`--component accounting` or `--component log_segment` to check one package. It fails on partial
Charon artifacts or unexpected external templates. Only Lean's `propext`, `Classical.choice`, and
`Quot.sound` axioms are allowed. It records evidence in ignored `build/verification.json`;
extraction/proof logs live under `build/accounting/` and `build/log_segment/`.

The domain and file-replay checks use their own source/interface pins:

```sh
python3 scripts/domain_demo.py
python3 scripts/replay_demo.py
```

`--mutations` creates and removes a disposable detached worktree under
`~/.worktrees/delta-kernel-rs/`. It never patches the current or original experiment worktree.
It checks that a local-variable refactor preserves the fixed proofs, while omitting the Add count
fails the fixed accounting contract after successful extraction. A further mutation skips the
first adjacency in the continuity loop and must fail its fixed contract. All source edits must
first fail the stale-source gate. Protocol definitions, mappings, and theorem files stay fixed.

After an intentional production edit, review and update the affected `source_sha256` entries,
run `python3 scripts/extract.py` to regenerate, then run
`python3 scripts/verify.py --mutations`. A pin update does not establish correctness: the unchanged
contracts must still prove. New functions outside the listed extraction roots remain unverified;
the input pins are change-review triggers, not proof coverage. Do not weaken a contract just to
restore a green build.

## Snapshot target

Whole-Snapshot correctness is a larger goal than the component contracts above. The intended
boundary is the actual Snapshot constructors, incremental updates, and observable operations,
under explicit Engine/storage contracts. A constructor must establish the invariant and every
operation must preserve it or return observations allowed by the protocol. See the
[Snapshot module boundary](DESIGN.md#snapshot-as-a-module-boundary) for the proposed proof cut.

Probe the current committed Snapshot implementation without replacing Kernel functions:

```sh
python3 scripts/probe_boundaries.py --area snapshot --revision current --constants values
```

The pinned tools translate the version and file-stat getter bodies, with external type/model
obligations. They do not produce complete Charon artifacts for the builder, constructors, or
transaction/domain readers. Diagnostics include schema-transform associated-type mismatches and
region/compiler failures. Partial artifacts are rejected. These are extraction results, not
Snapshot proofs; changing the abstraction relation alone does not resolve these failures.

The intended correctness gate is a Lean proof-build failure after fresh Rust extraction, run as
part of CI. Ordinary `cargo check` does not check these proofs. Complete extraction of the builder
and a lazy reader is the next prerequisite; no whole-Snapshot gate exists in this package.

## Reuse audit

The older Aeneas worktree contains a larger, identity-aware accounting implementation and proofs
about it. Its replay policy differs from this branch. Those production changes and their positive
refinement claims were not ported. The small extraction/arithmetic infrastructure and abstraction
counterexample were inspected and rebuilt against this branch; broader results were not
reproduced. The earlier `AccountsFor` premise was removed from this pilot's protocol contract:
supplying correct input accounting would assume the central missing obligation instead of
proving it.

## Verification results

On the branch baseline plus the helper factoring:

- Fresh extraction, Lean proofs, and the transitive axiom audit pass.
- The local-variable refactor passes the unchanged contracts; omission of the Add count fails
  `record_add_spec`. Both edits fail the stale-source gate before explicit regeneration.
- The original Lean 4.24 build/audit passes, as does the separate Lean 4.35 proof package.
- The focused Rust CRC replay/file-statistics suite passes, along with formatting, workspace
  Clippy, and warnings-denied documentation.
- A direct extraction probe of `CrcReplayAccumulator::on_add` and `on_remove` reaches Aeneas but
  fails on mixed mutually recursive declarations generated by tracing callsites. No opaque
  replacement or altered logging configuration was used to turn that failure into proof evidence.
  The isolated arithmetic helpers avoid that dependency. Reproduce with
  `python3 scripts/probe_producer.py`; its nonzero exit is an extraction failure, not a proof result.

The mutation report is generated locally rather than checked in. The experiment establishes a
small working proof boundary and a concrete limit to broader extraction. It does not establish
maintenance cost for a complete snapshot refinement. The LogSegment experiment adds a full loop
proof, but its caller obligations remain explicit.

The existing public-API example also reproduces the known refresh overcount on this branch:

```sh
cargo run -p test_utils --example crc-refresh-overcount -- incremental
```

The scan observes one 482-byte file and ten rows; the written and reloaded CRC reports two files
and 964 bytes. The example exits nonzero for that mismatch. This is runtime evidence across the
unproved caller boundary, separate from the helper theorem. The experiment does not fix it or
claim a new bug. File byte sizes can vary with the Parquet writer version.
