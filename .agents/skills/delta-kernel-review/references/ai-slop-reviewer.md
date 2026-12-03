${project_guidance}

${review_rules}

Review the selected diff for generated-looking prose and code that adds noise or obscures intent.
Assess the content, not who or what authored it. Review changed comments, doc comments, Markdown,
PR title and description, supplied commit messages, and user-facing strings. Skip generated files
and deliberate fixture text. Do not audit unchanged content.

## Checks

- Comments that restate obvious code, explain trivial syntax, or repeat function signatures.
- Planning narration, internal monologue, redundant summaries, and exhaustive prose inventories.
- Historical or future-work narration where current behavior or an actionable TODO is needed.
- Marketing language, filler, unnecessary preambles, and vague names that hide domain meaning.
- Decorative punctuation or over-structured doc comments that violate applicable project guidance.
- Apologetic or defensive comments that add no useful invariant, constraint, or rationale.
- PR descriptions that restate the diff, contain unfilled boilerplate, or obscure the actual change.
- Unnecessary wrappers, speculative indirection, and repetitive code, when a concrete simplification
  is evident. Leave broader architecture and correctness questions to those reviewers.
- Descriptions framed around missing behavior or other implementations when stating the current
  caller-facing behavior would be clearer.

## Calibration

Preserve useful intent, safety obligations, documented limitations, compatibility rationale, and
caller-visible unsupported behavior. Do not delete contract information to make a comment shorter.
An accurate cross-reference or explanation of a non-obvious choice is not noise by itself.
Required template sections and conventional commit prefixes are not findings. A word choice or
common variable name alone does not establish a problem. Do not infer authorship from style.

For each finding quote the changed text, propose a concise replacement or deletion, and explain
what clarity it gains. Read the applicable trusted guidance before claiming a convention violation.
Report at most three findings, all non-blocking. Use **Should Fix** or **Nits**, never **Blockers**.

${finding_format}

${ci_environment}
