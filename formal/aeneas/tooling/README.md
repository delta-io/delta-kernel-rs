# Experimental Aeneas support

The [patch](aeneas-static-dyn-fields.patch) extends the Aeneas revision pinned in
[`../toolchain.lock.json`](../toolchain.lock.json). It translates static trait-object fields
using Aeneas's existing existential value and trait dictionary, preserves the dictionary's type
arguments, and supplies the Lean annotations required by generic containers. It changes no
Kernel algorithm or protocol definition. The normal verification command retains its released
translator pin.

The supported cases include struct fields, enum payloads, ownership transfer, marker traits,
and generic trait arguments. The generated existential carrier is in Lean's `Type`; this is not
general support for higher-universe or recursively nested existential carriers. Non-static
trait-object fields are rejected because hidden-region analysis is incomplete. Dynamic calls
remain unsupported. The patch includes positive compiler tests, generated Lean assertions, and
negative tests for borrowed fields and dispatch.
Marker traits follow upstream's erasure policy; these checks do not prove thread safety.

[`patch.lock.json`](patch.lock.json) records hashes of the patch and the OCaml package-version
export. The patch is checked against a pristine upstream checkout and reproduces the development
files byte-for-byte. No translator binary is vendored.

## Build and test

Use an Aeneas checkout at the base lock's revision, with its Charon source dependency at the
matching revision. Follow Aeneas's development instructions for system dependencies. Apply the
patch from that checkout:

```sh
git apply /path/to/kernel/formal/aeneas/tooling/aeneas-static-dyn-fields.patch
opam switch import /path/to/kernel/formal/aeneas/tooling/opam-switch.export \
  --switch=aeneas-tooling --yes
opam exec --switch=aeneas-tooling -- dune build --root src main.exe
```

An explicit `OPAMROOT` can isolate the switch from other OCaml projects. The compiler is
`src/_build/default/main.exe`. The package export pins package versions, not system libraries.

The compiler patch is tested with Aeneas's full `gmake test` command and the default Lean test
build. The focused targets are `test-dyn.rs`, `test-dyn-field-borrowed.rs`, and
`test-dyn-field-dispatch.rs`. Both negative targets must reject their inputs; they do not count
as supported programs. Constant evaluation and template generation are separate from proof
compilation.

From `formal/aeneas`, with the released tools configured as in the parent README, compare real
Kernel entry points using the experimental compiler:

```sh
python3 scripts/probe_boundaries.py --target original-continuity --constants initializers \
  --translator /path/to/aeneas/src/_build/default/main.exe
python3 scripts/probe_boundaries.py --area log_segment --constants values \
  --translator /path/to/aeneas/src/_build/default/main.exe
python3 scripts/check_mutation_boundaries.py \
  --translator /path/to/aeneas/src/_build/default/main.exe
```

Experimental probe reports live in a translator-hash directory. The mutation audit records the
actual binary hash and version. It holds protocol definitions, observation maps, theorem
statements, and library models fixed. Only the designated local implementation proof body may
change for the countdown refactor. Generated Lean must compile before a proof rejection counts.

## Mutation boundary

The executable case inventory is [`CASES`](../scripts/check_mutation_boundaries.py). It exercises
the existing universally quantified continuity theorem, rather than replacing it with example
assertions. The observed outcomes are:

| Rust change | Outcome |
| --- | --- |
| Swap comparison operands | Unchanged proof passes. |
| Skip first or alternating adjacencies | Contract proof fails after extraction and generated-code compilation. |
| Report the wrong gap index or accept overflow | Contract proof fails after extraction and generated-code compilation. |
| Replace the cursor with a remaining-record counter | Local proof repair passes with its statement and downstream proofs unchanged. |
| Use overlapping-window iteration | New standard-library interfaces stop extraction pending model review. |
| Bypass continuity validation in the LogSegment constructor | Helper extraction is unchanged and its proof passes. The caller is outside the proved boundary. |

The last row is an intentional coverage-gap demonstration. A successful audit does not certify
LogSegment. Source pins reject that edit before regeneration, but refreshing a source pin does
not turn the helper theorem into a caller proof. The audit distinguishes proof rejection,
maintenance, unsupported extraction, and uncovered code; its report is
`build/mutation-boundaries/report.json`.

## Work needed for LogSegment

The unchanged original continuity validator reaches code generation with the patch and constant
initializers. Its external interfaces include overlapping-window iteration and formatting.
Those require audited library models before a correctness proof can be claimed. A typing-only
check with interface placeholders also encounters recursive JSON/schema types through opaque
containers; positive container representations are needed. No correctness proof uses those
placeholders.

The tested constructor additionally encounters associated-type projections with lifetime
arguments. Evaluated constants expose missing aggregate-constant handling, while the selector
encounters globals containing static references from tracing. The static-field patch does not
resolve these. Dynamic dispatch, hidden lifetimes, and Snapshot's generic associated types
remain separate translator work.

After extraction and library modeling, the actual constructor and selection paths must prove
their contracts: requested endpoints, exact source coverage, checkpoint boundaries, permitted
compaction replacement, and errors. The caller must establish every helper precondition and
consume its result. Covering construction and mutation entry points is necessary for an
object-level invariant; a proved loop cannot establish that coverage.

The intended CI gate freshly extracts those roots, rejects new opaque application bodies and
unreviewed library interfaces, and compiles fixed protocol contracts and implementation proofs.
Refactors may require local proof repairs. They must preserve the observable contract and its
environment assumptions. The [Snapshot design](../DESIGN.md#snapshot-as-a-module-boundary)
describes that modular proof cut. No whole-LogSegment or whole-Snapshot gate is implemented by
this toolchain experiment.
