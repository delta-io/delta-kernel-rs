Proposed title: test: add lean protocol specification and conformance harness

## What changes are proposed in this pull request?

Add an independently pinned Delta protocol specification, reusable Lean proofs, and a conformance
harness for public Kernel observations. The core derives semantics from `formal/protocol/PROTOCOL.md`;
Rust APIs, JSON codecs, file formats, fixture generation and discovery schedules remain in adapters.
Production Kernel behavior and public Kernel APIs are unchanged. Test utilities add an ordered
local-commit reader and an opt-in declarative-plan feature for the observer.

Snapshot correctness is a declarative relation: every key has exactly its latest retained action.
The proofs derive representation uniqueness, equal full/incremental file totals, and composition
of certified checkpoint/CRC roots with arbitrary represented tails. Reads enumerate exactly the
live undeleted physical occurrences, preserving duplicate values and allowing arbitrary order.
Inductive laws also cover replay, selected writer obligations, partitioned reads and modeled
durability under explicit storage contracts.

Separate finite checkers are proved against those core relations. Actual Rust snapshots must pass
the latest-reference checker; physical row certificates use the accepted observed snapshot and
compose back to the authoritative history. Certificate generation is untrusted. Regression tests
also corrupt both sides of an ordinary differential comparison to ensure agreement cannot bypass
the proved checker.

This is bounded conformance evidence and conditional specification proofs. It does not prove the
Rust program, codecs, SQL semantics, storage services, or all protocol features correct. The
[review guide](REVIEW.md), [clause checklist](REQUIREMENTS.md), and [gap audit](CONFORMANCE.md)
make the review boundary and remaining assumptions explicit. Optional research reports preserve
known failures without adding production fixes or counting them as passing CI evidence.

Previously reproduced findings include the CRC refresh overcount (#3858), non-null Remove
statistics in V1 checkpoints (#3936), and CRC-assisted rejection of permitted JSON provenance
(local diagnostic). The dormant log-compaction experiment preserves file/domain resurrection
findings separately. No new distinct Kernel bug was found during the snapshot-checker campaign.
See [finding classification](diagnostics/issue-coverage.md) and
[current campaign evidence](diagnostics/snapshot-certification.md).
The subsequent [interaction campaign](diagnostics/interactions.md) checks 256 distinct longer
histories and 34,816 load queries while retaining known failures. It confirms no new distinct
Kernel bug and corrects generator defects found by consulting the protocol, including invalid
multipart checkpoint fixtures. It changes no core Lean semantics.

The [rebased compaction campaign](diagnostics/log-compaction-upstream.md) exercises the supported
reader and minor-compaction writer at `1748070c`, including recompaction and real transactions
over compacted history. A projected range certificate proves preservation from any prior map,
retaining all decoded fields except atomic-version `dataChange` flags. Existing strict range
checking is unchanged. V1/V2 checkpoint production and immutable byte checks remain in adapters.

## How was this change tested?

- Full Lean build, regression examples and transitive axiom audit; only standard Lean logical
  axioms are permitted. No proof placeholders or native decision axioms.
- Python semantic and transport fault tests; pinned protocol/catalog verification and complete
  source-inventory consistency checks.
- Actual Rust snapshot certification across ordinary replay, independent V1/V2/checksum storage,
  evolving-log incremental updates, and public writes. Physical reads additionally pass composed
  snapshot/occurrence checks, including a 65,539-row container-boundary probe.
- Rust formatting, observer-target and workspace Clippy with all features, four observer tests,
  and workspace documentation pass in the latest recheck.

Exact commands, bounds, counts, and reports are in
[snapshot-certification.md](diagnostics/snapshot-certification.md) and
[interactions.md](diagnostics/interactions.md), with the rebased compaction results in
[log-compaction-upstream.md](diagnostics/log-compaction-upstream.md). Known failing research cases
remain opt-in and are documented separately from the passing CI matrices.
