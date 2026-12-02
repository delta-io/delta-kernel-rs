# Comment audit PR scopes

Use one cleanup PR per module or crate. Audit large modules in smaller working batches, then
combine those batches into the module's PR. A module is complete only when every implementation
comment in its agreed scope has a reviewed classification and disposition. Inventory and baseline
membership do not count as semantic review.

## Shared setup

Prepare one setup PR for the checker, initial baseline, CI job, comment policy, and
`delete-comment` skill. Snapshot the baseline before module deletions. Keep module source edits,
their ADRs, classifications, and issue drafts in the owning module's cleanup PR.

After the setup lands, module cleanup PRs can branch independently from the common base and
shrink their own baseline entries. They do not need to form a dependency chain. If the shared
baseline changes while a PR is open, rerun `--prune` against the merged baseline.

## Initial module PRs

Counts describe remaining implementation-comment groups in the primary paths at the setup
inventory snapshot (`b548fd2796a2d7f81b75026aba4cc099e8965846`). They are sizing information, not completed audits. Relevant integration
tests can add to a PR's scope; record their ownership before starting so files are not missed or
claimed by two PRs.

| PR scope | Primary paths | Remaining groups | Audit status |
|---|---|---:|---|
| Default engine | `default-engine/`, including its test utilities | 398 | Sample review prepared separately; module pending |
| Schema | `kernel/src/schema/` | 416 | Pending |
| Scan | `kernel/src/scan/` | 604 | Pending |
| Snapshot | `kernel/src/snapshot/` | 436 | Pending |
| Log segment | `kernel/src/log_segment/` | 648 | Pending |
| Transactions | `kernel/src/transaction/` | 521 | Pending |
| Engine interfaces and evaluation | `kernel/src/engine/` | 884 | Pending |
| Expressions | `kernel/src/expressions/` | 287 | Pending |
| Action reconciliation | `kernel/src/action_reconciliation/` | 290 | Pending |
| Actions | `kernel/src/actions/` | 253 | Pending |
| Content tree | `kernel/src/content_tree/` | 265 | Pending |
| Checkpoints | `kernel/src/checkpoint/` | 178 | Pending |
| FFI | `ffi/`, including examples | 898 | Pending |

Apply the same boundary to the remaining modules and smaller crates. Assign feature-specific
integration tests to their owning module PR. Review shared integration helpers, cross-product
tests, tooling, and repository configuration in separate scopes. The complete remaining inventory
is available through `python3 tools/comments/check.py --inventory`; the table is an initial
sequence, not an exhaustive list of paths.

Each cleanup PR owns its ledger under `docs/comment-audits/`, along with its ADRs and issue
drafts. Prior sample edits are preserved separately for their owning module PR; the setup PR
contains no module source deletions. No module-wide audit is complete in the setup snapshot.

## Completion for each cleanup PR

- Record every file in scope, including owned tests and examples.
- Classify every implementation comment after reading the relevant code and tests. Record why
  any private implementation Rustdoc is migrated and why protected comments are retained.
- Delete tautologies and stale comments, migrate decisions into focused ADRs, and retain exact
  local issue drafts for excuses. The user has requested that issues remain unpublished.
- Update the audit ledger and shrink the baseline without adding allowances.
- Verify that source changes preserve non-comment code, then run the relevant tests and checks.
- Record reviewed coverage and remaining exceptions explicitly before marking the module ready.

Implementation fixes identified during the audit belong in follow-up changes so the cleanup PR's
behavior-preserving scope remains reviewable.
