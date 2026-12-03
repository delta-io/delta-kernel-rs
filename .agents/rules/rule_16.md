### rule_16: supported builds expose the intended implementation and API

**Applies when:** Reviewing Cargo features, conditional compilation, dependencies, visibility,
or public re-exports affected by a change.

**Question:** Does each affected supported configuration provide the intended implementation and
API visibility? Check manifest dependencies and feature relationships against uses and exports,
including `--all-features` where supported. For opt-in Kernel internals, `#[internal_api]` makes
eligible items public with `internal-api` enabled. Without the feature, it preserves non-macro
items' declared visibility and gives `macro_rules!` declarations a crate-visible re-export.
The attribute does not support modules; they use explicit conditional visibility.

**A finding must show:** The crate, supported feature configuration, affected use or export, and
the concrete compilation, implementation-selection, or visibility mismatch with its contract.

**Do not flag:** Deliberate stable public APIs, supported opt-in exports, or features that validly
coexist. New functionality does not universally require a new feature flag, and conditional
implementations do not universally need mutually exclusive guards. Assess the actual configuration.
Public API design is outside this rule's scope; this check establishes concrete build or exposure
mismatches.

**Example input (illustrative):** A helper is declared `pub(crate)` and is intended to be available
to downstream crates only when `internal-api` is enabled. Its containing module is accessible in
that configuration.

**Incorrect:** Change the helper to unconditional `pub`, exposing it without the opt-in feature.

**Correct:** Keep the helper declared `pub(crate)` and apply `#[internal_api]`, making it public
only with `internal-api` enabled. Control module visibility separately if needed.

**Basis:** Feature definitions in
[`kernel/Cargo.toml`](https://github.com/delta-io/delta-kernel-rs/blob/main/kernel/Cargo.toml)
and the `internal_api` contract in
[`derive-macros/src/lib.rs`](https://github.com/delta-io/delta-kernel-rs/blob/main/derive-macros/src/lib.rs),
together with the affected crate's manifest and intended API.
