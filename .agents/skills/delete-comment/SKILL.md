---
name: delete-comment
description: Review and remove implementation comments in delta-kernel-rs, migrate decisions to ADRs, track workarounds in issues, and shrink the comment lint baseline. Use for a requested comment-cleanup pass or /delete-comment.
---

Read [the comment policy](../../../tools/comments/README.md) and
[PR scopes](../../../docs/comment-audit-plan.md). The optional argument is a file or directory.
Without one, choose the next pending subsystem from the plan. Use one cleanup PR per coherent
subsystem, using default-engine as the size and cohesion reference. A scope can include several
Rust modules and related crates, plus owned tests, examples, ADRs, issue drafts, and baseline
changes. Group small utilities together. Audit large scopes in smaller working batches, then
assemble the subsystem's PR. Track partial coverage explicitly and mark it ready only after every
implementation comment in the agreed scope is reviewed. Honor an explicitly narrower user scope
without treating it as a completed subsystem audit.

Run `python3 tools/comments/check.py --inventory` to locate comment groups, then read their
surrounding code and relevant callers. Inventory is mechanical; classification requires review.
Do not assign categories from keywords alone.

For each reviewed implementation comment, record its original path, pinned base/location and text
fingerprint, category, reason, and destination in `docs/comment-audits/<subsystem>.json`. Include
the original text when useful:

- **Tautology:** delete text that repeats names, calls, branches, assertions, or signatures.
- **Stale:** confirm the mismatch with current code, then delete it.
- **Excuse:** delete it and track the concrete workaround in an issue. Search existing issues
  first. Include the affected symbol, failure mode, and acceptance criteria; follow the
  repository's AI contribution policy before publishing. Keep an exact local issue draft when
  publication is pending, and report it as unfiled. Do not fix the implementation in this pass
  unless asked.
- **Decision Record:** move the rationale and trade-off to a focused `docs/adr/NNNN-slug.md` and
  link to stable source symbols. Reuse an ADR for the same decision. Do not invent history or
  rejected alternatives that the source does not establish.

Keep API contracts, runnable doctests, local unsafe proofs, legal notices, and tool directives.
Review private implementation rustdoc when it duplicates code or contains a decision; preserve
documentation that callers need. Never convert implementation comments into rustdoc, strings,
or exempt markers to bypass the lint. Change generated comments in their generator.

Run `python3 tools/comments/check.py --prune` after removing comments. It refuses additions;
never hand-expand or regenerate `baseline.json`. Do not mark unreviewed entries as classified.
Run the lint's unit tests and the checks appropriate to the changed source, including rustfmt
for Rust edits. Compare non-comment code before and after to catch accidental behavior changes.

Report the categories processed, ADRs, filed versus pending issues, checks, and remaining scope.
Use `--stats` for gross removable physical lines; inline comments do not remove their code line,
and ADRs, issue drafts, and baseline data affect net repository size separately.
