# Upstream Dylint audits

Run selected Trail of Bits example libraries directly from the immutable source in
[`libraries.json`](libraries.json). Dylint fetches and builds those packages; no upstream lint
source is copied into Kernel. These are advisory audits with compiler warnings, not automatic
edits or merge requirements. Review every suggestion, including those upstream marks machine
applicable.

`libraries.json` is authoritative for the enabled libraries. The runner accepts partial advisory
sets and an empty optional-effects set. The catalog below explains audited candidates; a library
runs only when its entry is present in the selected configuration.

The upstream libraries require `nightly-2026-08-20`. They run in their own compiler process and
target cache. Kernel's custom July compiler, lint workspace, root manifest and MSRV are unchanged.
Matching Dylint version numbers do not make compiler-private libraries interchangeable between
nightlies.

Install the compiler and CLI:

```sh
rustup toolchain install nightly-2026-08-20 --profile minimal \
  --component rustc-dev --component llvm-tools --component rustfmt
cargo install cargo-dylint dylint-link --version 6.4.0 --locked
```

From the repository root:

```sh
python3 tools/upstream-dylint/run.py fixture --effects
python3 tools/upstream-dylint/run.py audit --tests
```

The fixture command checks exact diagnostic locations, rejects unexpected warnings in negative
examples, and runs the fixture's value assertions. Its independent workspace and committed
lockfile do not affect Kernel dependencies. Expected diagnostics are checked only for selected
libraries. `--effects` includes the optional entries listed in the configuration.
The runner rejects mismatched catalog names/paths, missing positive fixture coverage, and unknown
compiler lint diagnostics. Run its configuration regressions with
`python3 -m unittest discover -s tools/upstream-dylint -p 'test_*.py'`.

The audit defaults to `delta_kernel --lib --all-features --locked`. `--tests` includes unit and
integration test targets and is necessary to audit unwrap chains in tests. Compilation failures
fail the command; advisory findings leave it successful. `CARGO_BUILD_JOBS` defaults to four.
`CARGO_TARGET_DIR` can select an external cache; its default is `target/upstream-dylint`.
`--output /path/inventory.json` selects the result destination. JSON includes pinned source,
checked repository commit, command, per-rule counts and primary diagnostic locations. Raw Cargo
JSON and stderr are saved beside it. Duplicate diagnostics from multiple checked targets are
counted once by location and message.

| Library | Review before changing code |
|---|---|
| `unnecessary_conversion_for_trait` | Generic call conversions beyond Clippy's coverage. Removing `values.iter()` can consume an owned vector still needed later. Passing a `TempDir` instead of its `.path()` can delete the directory early when the callee drops it. |
| `collapsible_unwrap` | Test chains only under Kernel's panic policy. Preserve useful `expect` context, panic semantics and Result error information. |
| `redundant_reference` | Private references used only to read a copyable subfield. Keep lifetimes that enforce a useful contract; the unique-lifetime check stays enabled. |
| `unnecessary_borrow_mut` | Read-only RefCell access. Verify the narrower shared guard still expresses the intended dynamic borrowing contract. |
| `commented_out_code` (manual only) | This heuristic often flags prose, schemas, equations and diagrams. It is excluded from recurring selection; inspect each proposed deletion explicitly. |
| `wrong_serialize_struct_arg` | Constant Serde field/element counts. This is a correctness check with no promised LOC saving. |

`unnecessary_conversion_for_trait` overlaps some Clippy ownership/conversion checks. Its array
iterator and `Path::new` generic-argument cases cover a remaining gap. The other selected rules
likewise reuse upstream behavior rather than reimplementing Clippy.

The comment heuristic remains in the audited catalog and its positive fixtures, but is absent
from the default selection. To run it explicitly with the pinned upstream source:

```sh
DYLINT_RUSTFLAGS='-Wcommented_out_code' cargo dylint \
  --git https://github.com/trailofbits/dylint \
  --rev 703f588db3e50ca3519bc9abea2eac2a9308a70d \
  --pattern examples/supplementary/commented_out_code --fail-on-no-libraries \
  -p delta_kernel -- --tests --all-features --locked
```

The opt-in effect audit is:

```sh
python3 tools/upstream-dylint/run.py audit --effects
```

`non_local_effect_before_unhandled_error` explores current-crate MIR and flags discarded errors
after non-local mutation. [`dylint.toml`](dylint.toml) limits exploration to 10,000 steps per body.
The search is exponential, loops are not modeled correctly, and `?` counts as handling an error.
Work-limit warnings are recorded separately in the JSON `analysis_limits` array and set
`work_limit_reached` to true. It does not prove rollback or transactional safety even when the
budget is sufficient. The fixture explicitly propagates an error
with `?` and verifies that prior mutation remains. Keep this a bounded manual investigation.

[`source-inventory.json`](source-inventory.json) records a disposition for every individual
upstream example package. In particular, the v6.4 test-concurrency rule broadly flags filesystem
changes under temporary directories. A later upstream revision improves tempfile analysis but
requires a separate October compiler/ABI validation. It is excluded here. Tracing guards held
across await belong to configured `clippy::await_holding_invalid_type`; importing a second
upstream implementation would duplicate stock functionality.

For CI, the fixture command can be a blocking tooling check. Keep the Kernel audit on a manual
or scheduled job, upload the inventory and adjacent logs, and retain warning severity. A clean
inventory means no findings within these libraries' scopes, not that Kernel satisfies every
safety policy. Do not run `cargo dylint --fix` for this bundle.
