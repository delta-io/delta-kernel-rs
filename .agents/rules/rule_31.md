### rule_31: documentation explains useful contracts or rationale

**Applies when:** Reviewing the clarity, relevance, or duplication of documentation and comments.

**Question:** Does the explanation give readers useful information beyond the signature or
self-explanatory code? Rustdoc explains purpose, caller contracts, and relationships between
APIs; source comments explain intent, hidden invariants, constraints, and non-obvious rationale.
Keep each explanation in the location appropriate to the reader's task.

**A finding must show:** Quote the confusing, redundant, misplaced, or duplicated text. Explain
how the text could confuse readers or make updates harder. Propose clearer wording, removal,
consolidation, or a different location that preserves useful information. Follow the project's
documentation-ownership guidance when moving an explanation.

**Do not flag:** Necessary safety, ownership, lifetime, or invariant detail because it is long.
Preserve useful test phase comments, accurate cross-references (including test references), and
examples that clarify usage. Do not impose word or length bans. A type or module explanation may
discuss several APIs without belonging in the guide.

**Example input (illustrative):** An ordinary local counter increments with `count += 1;`.
There is no hidden constraint or invariant to explain at that statement.

**Incorrect:** Add `// Increment count by one.` immediately above the statement; the comment
only repeats the operation.

**Correct:** Omit that comment and let `count += 1;` express the increment. Retain a comment if
it explains a non-obvious reason for counting at that point.

**Basis:** Kernel's
[doc comments](https://github.com/delta-io/delta-kernel-rs/blob/main/AGENTS.md#doc-comments),
[code comments](https://github.com/delta-io/delta-kernel-rs/blob/main/AGENTS.md#code-comments),
[shared conventions](https://github.com/delta-io/delta-kernel-rs/blob/main/AGENTS.md#shared-conventions),
and [documentation ownership](https://github.com/delta-io/delta-kernel-rs/blob/main/AGENTS.md#documentation-ownership).
