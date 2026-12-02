# Implementation-comment ratchet

New implementation comments are banned in the source languages covered by `check.py`. Existing
comments are grandfathered by file, SHA-256 of comment-group text, and occurrence count in
`baseline.json`. Removing a comment cannot pay for a new one, a changed one, a duplicate, or a
comment in a new file. Moving code without changing the comment text within a file is allowed;
moving a legacy comment to another file requires reviewing and removing or migrating it.

Install the pinned tooling in a virtual environment, then run:

```sh
python3 -m pip install -r tools/comments/requirements.txt
python3 -m unittest discover -s tools/comments -p 'test_*.py'
python3 tools/comments/check.py
python3 tools/comments/check.py --prune
```

The default check also rejects obsolete baseline entries. `--prune` removes them and refuses to
write if any new comments exist. There is deliberately no command to grow the baseline. The
initial snapshot is generated once; future cleanup PRs shrink it. Baseline edits are reviewable
data changes, not an authorization to add comments.
CI also passes `--base-ref HEAD^` to reject manual baseline expansion relative to the PR merge
commit's base parent (or the previous commit on a push). The first introduction is bootstrapped
when that revision does not contain a baseline; invalid base revisions fail the check.

`--inventory` emits each comment group's source location, kind, text, byte span, and removable
physical lines as JSON. `--stats` reports group and line counts by kind. Line counts exclude lines
that also contain executable code and deduplicate lines shared by comments. Per-kind savings
exclude lines shared with another kind; `total` counts their combined removal once. They count source
lines removed, not changes to executable logic or net savings after adding ADRs.

## Scope and exceptions

The scan includes tracked and nonignored untracked Rust, C/C++, Python, shell, TOML, YAML,
Protocol Buffers, JavaScript, CSS, HTML template files, Makefiles, CMake files, and the Justfile.
Git-ignored build output and non-source fixtures are excluded. Comments are parsed with Tree-sitter
instead of searching for punctuation, so strings, raw strings, URLs, shell heredocs, and YAML
block scalars do not become false comment matches. Adjacent comments of the same kind form one
review unit. The Justfile uses the Bash parser for its shell recipes and hash comments; template
files use the HTML parser for markup comments.

Rustdoc, runnable documentation examples, `SAFETY` proofs, license notices, shebangs, and recognized
tool directives are retained. The generated error-condition source, its golden fixture, and
vendored Mermaid JavaScript are explicitly listed in `EXCLUDED`; adding a generated-file header
to arbitrary source does not exempt it. Change generated content through its generator. Other
files retain their existing comments until reviewed.

Embedded languages are not recursively parsed: shell scripts inside YAML strings, JavaScript
inside HTML templates, Python docstrings, Markdown code fences, and Handlebars-specific comments
are outside the ratchet. Data/output fixtures, dependency lockfiles, and ignore/editor config
files are also outside it. Extend the language mapping and parser tests when adding a new source
language. No inference about comment quality is made by the scanner.

## Cleanup workflow

Use `/delete-comment [path]` in Claude Code, or the repository's `delete-comment` skill in Codex.
The shared instructions live in [SKILL.md](../../.agents/skills/delete-comment/SKILL.md).
Use [one cleanup PR per coherent subsystem](../../docs/comment-audit-plan.md), following a shared
setup PR for the lint and skill. Use default-engine as the size and cohesion reference; related
Rust modules and crates can share a PR. Smaller working batches contribute to the subsystem PR.

Delete tautologies and stale text. Delete excuses after recording an issue with concrete
acceptance criteria. Move non-obvious decisions into `docs/adr/`; retain local unsafe proofs and
caller-facing API contracts. Record reviewed classifications in a per-subsystem ledger under
`docs/comment-audits/`. Baseline entries await semantic review until their subsystem ledger explicitly
records a classification or a protected-comment disposition.

Issue drafts in `docs/comment-issues/` are local, unfiled proposals until a GitHub URL is recorded.
The repository's [AI policy](../../AI_POLICY.md) requires human review of AI-generated published
content. After reviewing and filing a draft, replace its ledger destination with the issue URL.
