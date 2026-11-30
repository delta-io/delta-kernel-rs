<!--
Use the shortest description that lets reviewers understand and assess the change. A simple PR
may need only a few sentences. Omit `## Why` when `## What changes` makes the reason clear.
Authoring guide and links to examples: AGENTS/pr_description.md.
`## What changes` and `## How do you know it works?` are required. Add headings from the comments
only when needed; include the public API section whenever public APIs change.
Delete unused comments.
-->

<!--
## Why

Optional. Add only the motivation that `## What changes` does not already explain. One sentence may
be enough. Link the issue or protocol section when relevant.
-->

## What changes
<!--
Make clear what happened before and what this PR changes. If the reason is apparent from the
change or explained in `## Why`, do not repeat it here. For a refactor, explain what is reorganized
and what behavior stays the same. Avoid a file list or a walk through the diff.
-->

<!--
### Call path and data flow

Usually omit. Add only for an important interaction that the summary and diff leave unclear.
Show the relevant entry point, changed step, input/output, and consumer. Prefer a sentence in
`## What changes` when that suffices; use a short example or diagram when it explains more clearly.
-->

<!--
### This PR affects the following public APIs

Required when public APIs change, including behavior changes. Keep this heading exactly. Name the
type, method, or C symbol and its change. For a break, explain the impact, migration, and reason;
say if old code compiles but stops matching.
For an additive API, briefly say why it is not breaking.

Breaking changes need `!` in the title; CI adds the `breaking-change` label.
-->

<!--
### Design notes

Usually omit. Add only material rationale that the summary and diff leave unclear. Prefer one
sentence in `## What changes` when that suffices. Do not invent alternatives to fill this section.
-->

## How do you know it works?
<!--
Usually one short paragraph or a few bullets: what main behavior and relevant edge cases did you
check, and what do the results establish? Distinguish coverage added from validation run; mention
material failures, gaps, or assumptions reviewers should scrutinize. Name test types or link tests
only when they explain confidence. Include reproduction steps for unusual validation when useful.
Omit test totals, routine check inventories, and "all tests pass".
-->
