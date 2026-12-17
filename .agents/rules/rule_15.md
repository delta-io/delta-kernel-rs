### rule_15: comment clarity and misleading inferences

**Applies when:** Reviewing doc comments (`///`, `//!`), inline comments (`//`), or markdown
documentation added or modified in the selected diff.

**Question:** Could a reader infer the wrong operation, destination, owner, or type from a
comment's wording or dangling reference?

**A finding must show:** What a reader could infer from the comment wording and which concrete
operation, type, or invariant in the surrounding code contradicts that inference.

**Do not flag:** Concise comments that intentionally refer to a type or invariant defined outside
the enclosing function when the referent is clear in context, or minor phrasing preferences that do
not cause a misleading inference.

**Example input (illustrative):** A helper builds a `TableConfiguration` in memory without
performing storage I/O.

**Incorrect:** `/// Writes the evolved schema.` (suggests disk or storage I/O).

**Correct:** `/// Returns a new table configuration with the evolved schema.`

**Basis:** `AGENTS.md` (Comment & Doc Style: doc comments describe the contract accurately and
avoid misleading or copy-pasted references).
